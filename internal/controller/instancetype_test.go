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

package controller

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

const (
	testFlavorName = "h100-8x"
	testGPUKey     = "nvidia.com/gpu"
	testNameKey    = "name"
)

// freshTask is a TrainTask that has not started a round yet.
func freshTask(name string, workers, gpus int32) *trainjobv1alpha1.TrainTask {
	tk := task(name, workers, gpus)
	tk.Status = trainjobv1alpha1.TrainTaskStatus{RunID: 1, Round: 1}
	return tk
}

// flavor builds the cluster-scoped workspace InstanceType the tests reference.
func flavor(name string) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "workspace.scclabs.dev/v1alpha1",
		"kind":       "InstanceType",
		"metadata":   map[string]any{testNameKey: name},
		"spec": map[string]any{
			"cpu":          int64(64),
			"memory":       "512Gi",
			"gpu":          int64(8),
			"gpuType":      "h100",
			"rdma":         true,
			"nodeSelector": map[string]any{"scclabs.dev/pool": "bare-metal"},
			"toleration": map[string]any{
				"key": testGPUKey, "operator": "Exists", "effect": "NoSchedule",
			},
		},
	}}
	obj.SetGroupVersionKind(render.InstanceTypeGVK)
	return obj
}

// The flavor seeds the rendered worker pod and is recorded in status, while the
// stored spec keeps the user's bytes.
func TestInstanceTypeRefSeedsWorkerShape(t *testing.T) {
	tk := freshTask("flavored", 2, 1)
	tk.Spec.InstanceTypeRef = testFlavorName
	tk.Spec.NodeSelector = map[string]string{"topology.kubernetes.io/zone": "z1"}
	r, c := newReconciler(t, tk, flavor(testFlavorName))

	reconcileOnce(t, r, tk.Name)

	var rt trainerv1alpha1.TrainingRuntime
	err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNamespace, Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}),
	}, &rt)
	if err != nil {
		t.Fatalf("get training runtime: %v", err)
	}
	pod := rt.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	container := pod.Containers[0]
	if got := container.Resources.Requests.Cpu().String(); got != "64" {
		t.Fatalf("cpu request = %q, want the flavor's 64", got)
	}
	if got := container.Resources.Requests.Memory().String(); got != "512Gi" {
		t.Fatalf("memory request = %q", got)
	}
	if gpu := container.Resources.Requests[corev1.ResourceName(testGPUKey)]; gpu.Value() != 8 {
		t.Fatalf("gpu request = %d, want 8", gpu.Value())
	}
	if pod.NodeSelector["scclabs.dev/pool"] != "bare-metal" || pod.NodeSelector["topology.kubernetes.io/zone"] != "z1" {
		t.Fatalf("nodeSelector = %v", pod.NodeSelector)
	}
	if pod.NodeSelector["nvidia.com/gpu.product"] != "h100" {
		t.Fatalf("nodeSelector = %v, want the flavor gpuType", pod.NodeSelector)
	}
	if len(pod.Tolerations) == 0 || pod.Tolerations[0].Key != testGPUKey {
		t.Fatalf("tolerations = %+v", pod.Tolerations)
	}
	podMeta := rt.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.ObjectMeta
	if podMeta.Labels[render.LabelInstanceType] != testFlavorName {
		t.Fatalf("labels = %v", podMeta.Labels)
	}

	got := getTask(t, c, tk.Name)
	if got.Status.InstanceType != testFlavorName {
		t.Fatalf("status.instanceType = %q", got.Status.InstanceType)
	}
	if got.Spec.Resources.CPU != "4" || got.Spec.Resources.GPUsPerWorker != 1 {
		t.Fatalf("stored spec = %+v, want the user's bytes untouched", got.Spec.Resources)
	}
	if got.Status.Phase != trainjobv1alpha1.PhaseStarting && got.Status.Phase != trainjobv1alpha1.PhaseQueued {
		t.Fatalf("phase = %q, want the task to start", got.Status.Phase)
	}
}

// A reference that does not resolve holds the task instead of starting workers
// with the wrong hardware, and resumes once the flavor exists.
func TestInstanceTypeRefMissingHoldsTask(t *testing.T) {
	tk := freshTask("unflavored", 1, 1)
	tk.Spec.InstanceTypeRef = testFlavorName
	r, c := newReconciler(t, tk)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase == trainjobv1alpha1.PhaseStarting || got.Status.StartedRound != 0 {
		t.Fatalf("phase = %q startedRound = %d, want the task held", got.Status.Phase, got.Status.StartedRound)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, ConditionInstanceTypeReady)
	if cond == nil || cond.Reason != "InstanceTypeUnavailable" {
		t.Fatalf("condition = %+v", cond)
	}
	var rt trainerv1alpha1.TrainingRuntime
	err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNamespace, Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}),
	}, &rt)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("training runtime exists (%v), want none", err)
	}

	if err := c.Create(context.Background(), flavor(testFlavorName)); err != nil {
		t.Fatalf("create flavor: %v", err)
	}
	reconcileOnce(t, r, tk.Name)

	if err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNamespace, Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}),
	}, &rt); err != nil {
		t.Fatalf("training runtime not created after the flavor appeared: %v", err)
	}
	got = getTask(t, c, tk.Name)
	if got.Status.InstanceType != testFlavorName || got.Status.StartedRound != 1 {
		t.Fatalf("status = %+v", got.Status)
	}
	if cond := meta.FindStatusCondition(got.Status.Conditions, ConditionInstanceTypeReady); cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("condition = %+v", cond)
	}
}

// The cluster-wide mapping only enqueues tasks that reference the changed flavor.
func TestTasksForInstanceType(t *testing.T) {
	tk := freshTask("mapped", 1, 1)
	tk.Spec.InstanceTypeRef = testFlavorName
	r, c := newReconciler(t, tk)

	reqs := r.tasksForInstanceType(context.Background(), flavor(testFlavorName))
	if len(reqs) != 1 || reqs[0].Name != tk.Name || reqs[0].Namespace != testNamespace {
		t.Fatalf("requests = %+v", reqs)
	}
	if reqs := r.tasksForInstanceType(context.Background(), flavor("other")); len(reqs) != 0 {
		t.Fatalf("requests = %+v, want none for an unreferenced flavor", reqs)
	}
	_ = c
}
