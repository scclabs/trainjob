/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package render

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

const (
	testFeatureImage   = "pytorch:latest"
	testTopologyRack   = "cloud.provider.com/rack"
	testCheckpointRoot = "/data"
)

func TestTopologyKueueAndFallback(t *testing.T) {
	task := &trainjobv1alpha1.TrainTask{
		Name:      "topo-job",
		Namespace: "ml",
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Image:   testFeatureImage,
			Command: []string{"echo ok"},
			Workers: 2,
			Topology: &trainjobv1alpha1.TopologySpec{
				Required: testTopologyRack,
			},
		},
	}

	// With Kueue enabled, TAS annotation is injected and PodAffinity is omitted.
	rtKueue := TrainingRuntime(task, Round{RunID: 1, Round: 1}, Options{DefaultQueueName: "gpu-q"})
	podMeta := rtKueue.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.ObjectMeta
	podSpec := rtKueue.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if got := podMeta.Annotations[KueueRequiredTopologyAnnotation]; got != testTopologyRack {
		t.Fatalf("expected required topology annotation, got %q", got)
	}
	if podSpec.Affinity != nil && podSpec.Affinity.PodAffinity != nil {
		t.Fatalf("expected no PodAffinity when Kueue TAS is active")
	}

	// Without Kueue, falls back to required PodAffinity.
	rtNoKueue := TrainingRuntime(task, Round{RunID: 1, Round: 1}, Options{})
	podSpecNoQ := rtNoKueue.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	if podSpecNoQ.Affinity == nil || podSpecNoQ.Affinity.PodAffinity == nil ||
		len(podSpecNoQ.Affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution) != 1 ||
		podSpecNoQ.Affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution[0].TopologyKey != testTopologyRack {
		t.Fatalf("expected required PodAffinity fallback, got %+v", podSpecNoQ.Affinity)
	}
}

func TestCheckpointEnvPreStopAndGrace(t *testing.T) {
	task := &trainjobv1alpha1.TrainTask{
		Name:      "ckpt-job",
		Namespace: "ml",
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Image:   testFeatureImage,
			Command: []string{"train.py"},
			Workers: 1,
			SharedStorage: []trainjobv1alpha1.StorageMount{
				{ClaimName: "data", MountPath: testCheckpointRoot},
			},
			Checkpoint: &trainjobv1alpha1.CheckpointSpec{
				Dir:            testCheckpointRoot + "/ckpt",
				PreStopCommand: "kill -USR1 1 && sleep 10",
			},
		},
	}
	spec := WorkerPodSpec(task, Round{RunID: 1, Round: 1}, Options{})
	if spec.TerminationGracePeriodSeconds == nil || *spec.TerminationGracePeriodSeconds != DefaultCheckpointGraceSeconds {
		t.Fatalf("expected grace %d, got %v", DefaultCheckpointGraceSeconds, spec.TerminationGracePeriodSeconds)
	}
	c := spec.Containers[0]
	foundEnv := false
	for _, e := range c.Env {
		if e.Name == "CHECKPOINT_DIR" && e.Value == "/data/ckpt" {
			foundEnv = true
		}
	}
	if !foundEnv {
		t.Fatalf("CHECKPOINT_DIR not injected into env: %+v", c.Env)
	}
	if c.Lifecycle == nil || c.Lifecycle.PreStop == nil || c.Lifecycle.PreStop.Exec == nil {
		t.Fatalf("expected preStop exec hook on worker container")
	}
}

func TestConfigScratchInitAndServiceAccount(t *testing.T) {
	limit := resource.MustParse("10Gi")
	task := &trainjobv1alpha1.TrainTask{
		Name:      "ext-job",
		Namespace: "ml",
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Image:   testFeatureImage,
			Command: []string{"train.py"},
			Workers: 1,
			ConfigMounts: []trainjobv1alpha1.ConfigMount{
				{ConfigMapName: "train-cfg", MountPath: "/etc/train"},
				{SecretName: "ssh-key", MountPath: "/etc/ssh-key"},
			},
			ScratchMounts: []trainjobv1alpha1.ScratchMount{
				{MountPath: "/scratch", SizeLimit: &limit},
			},
			InitContainers: []trainjobv1alpha1.InitContainerSpec{
				{Name: "fetch-code", Image: "alpine/git:latest", Command: []string{"git clone ..."}},
			},
			ServiceAccountName: "custom-sa",
			RuntimeClassName:   "nvidia",
		},
	}

	// Custom SA ignored when AllowCustomServiceAccount=false.
	specDisallowed := WorkerPodSpec(task, Round{RunID: 1, Round: 1}, Options{})
	if specDisallowed.ServiceAccountName != "" {
		t.Fatalf("expected empty SA when disallowed, got %q", specDisallowed.ServiceAccountName)
	}

	// Custom SA honored when AllowCustomServiceAccount=true.
	spec := WorkerPodSpec(task, Round{RunID: 1, Round: 1}, Options{
		AllowCustomServiceAccount: true,
		GPUResourceName:           "amd.com/gpu",
	})
	if spec.ServiceAccountName != "custom-sa" {
		t.Fatalf("expected custom-sa, got %q", spec.ServiceAccountName)
	}
	if spec.RuntimeClassName == nil || *spec.RuntimeClassName != "nvidia" {
		t.Fatalf("expected runtimeClassName=nvidia, got %v", spec.RuntimeClassName)
	}
	if len(spec.InitContainers) != 1 || spec.InitContainers[0].Name != "fetch-code" {
		t.Fatalf("expected 1 initContainer, got %+v", spec.InitContainers)
	}
	if spec.InitContainers[0].SecurityContext == nil || *spec.InitContainers[0].SecurityContext.AllowPrivilegeEscalation {
		t.Fatalf("expected strict security context on initContainer")
	}
	if len(spec.InitContainers[0].VolumeMounts) < 4 {
		t.Fatalf("expected initContainer to inherit mounts, got %d", len(spec.InitContainers[0].VolumeMounts))
	}

	// Verify Secret defaultMode=0400 and readOnly mount.
	var foundSecretVol bool
	for _, v := range spec.Volumes {
		if v.Secret != nil && v.Secret.SecretName == "ssh-key" {
			foundSecretVol = true
			if v.Secret.DefaultMode == nil || *v.Secret.DefaultMode != 0o400 {
				t.Fatalf("expected secret defaultMode 0400, got %v", v.Secret.DefaultMode)
			}
		}
	}
	if !foundSecretVol {
		t.Fatalf("expected ssh-key secret volume")
	}

	// Verify parameterized GPU resource name.
	task.Spec.Resources.GPUsPerWorker = 2
	specGPU := WorkerPodSpec(task, Round{RunID: 1, Round: 1}, Options{GPUResourceName: "amd.com/gpu"})
	if _, ok := specGPU.Containers[0].Resources.Limits[corev1.ResourceName("amd.com/gpu")]; !ok {
		t.Fatalf("expected amd.com/gpu limit, got %+v", specGPU.Containers[0].Resources.Limits)
	}

	// Verify TaskNetworkPolicy.
	np := TaskNetworkPolicy(task)
	if np.Namespace != "ml" || np.Spec.PodSelector.MatchLabels[TaskLabel] != "ext-job" {
		t.Fatalf("unexpected network policy: %+v", np)
	}
}
