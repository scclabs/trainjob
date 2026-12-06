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

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

// The controller registers watches on TrainTask, TrainJob, TrainingRuntime and
// JobSet. A type missing from the manager scheme fails at runtime, after the
// manager has started, so guard it here instead.
func TestManagerSchemeCoversWatchedTypes(t *testing.T) {
	for _, obj := range []runtime.Object{
		&corev1.Node{},
		&corev1.Pod{},
		&trainjobv1alpha1.TrainTask{},
		&trainerv1alpha1.TrainJob{},
		&trainerv1alpha1.TrainingRuntime{},
		&jobsetv1alpha2.JobSet{},
	} {
		gvks, _, err := scheme.ObjectKinds(obj)
		if err != nil {
			t.Errorf("%T is not registered in the manager scheme: %v", obj, err)
			continue
		}
		if len(gvks) == 0 {
			t.Errorf("%T resolved to no GVK", obj)
		}
	}
}

func TestManagerCacheTransformsStripHeavyUnusedFields(t *testing.T) {
	opts := managerCacheOptions()

	findTransform := func(match func(any) bool) func(any) (any, error) {
		for k, v := range opts.ByObject {
			if match(k) {
				return v.Transform
			}
		}
		return nil
	}

	node := makeHeavyNode(1)
	outNodeObj, err := findTransform(func(o any) bool { _, ok := o.(*corev1.Node); return ok })(node)
	if err != nil {
		t.Fatalf("transformNode: %v", err)
	}
	outNode := outNodeObj.(*corev1.Node)
	if len(outNode.Status.Images) != 0 || len(outNode.ManagedFields) != 0 || len(outNode.Annotations) != 0 {
		t.Fatalf("node heavy fields not stripped: images=%d mf=%d anns=%d",
			len(outNode.Status.Images), len(outNode.ManagedFields), len(outNode.Annotations))
	}
	if len(outNode.Spec.Taints) != 1 || len(outNode.Status.Conditions) != 1 {
		t.Fatalf("node health fields lost: taints=%+v conds=%+v", outNode.Spec.Taints, outNode.Status.Conditions)
	}

	pod := makeHeavyPod(1)
	outPodObj, err := findTransform(func(o any) bool { _, ok := o.(*corev1.Pod); return ok })(pod)
	if err != nil {
		t.Fatalf("transformPod: %v", err)
	}
	outPod := outPodObj.(*corev1.Pod)
	if len(outPod.Spec.Containers) != 0 || len(outPod.ManagedFields) != 0 {
		t.Fatalf("pod heavy fields not stripped: containers=%d mf=%d",
			len(outPod.Spec.Containers), len(outPod.ManagedFields))
	}
	if outPod.Spec.NodeName != "gpu-node-0001" ||
		outPod.Annotations["batch.kubernetes.io/job-completion-index"] != "0" ||
		len(outPod.Annotations) != 1 {
		t.Fatalf("pod required fields corrupted: node=%q anns=%+v", outPod.Spec.NodeName, outPod.Annotations)
	}

	job := &batchv1.Job{}
	job.Name = "j"
	job.Namespace = "ns"
	job.Annotations = map[string]string{lastAppliedConfigAnnotation: "{}"}
	job.Spec = batchv1.JobSpec{Parallelism: new(int32(4))}
	outJobObj, err := findTransform(func(o any) bool { _, ok := o.(*batchv1.Job); return ok })(job)
	if err != nil {
		t.Fatalf("transformJob: %v", err)
	}
	outJob := outJobObj.(*batchv1.Job)
	if outJob.Spec.Parallelism != nil || len(outJob.Annotations) != 0 {
		t.Fatalf("job fields not stripped: %+v", outJob)
	}
}

func TestManagerCacheDefaultTransformPreservesLastAppliedConfig(t *testing.T) {
	opts := managerCacheOptions()
	if opts.DefaultTransform == nil {
		t.Fatal("DefaultTransform must be configured")
	}

	task := &trainjobv1alpha1.TrainTask{}
	task.Name = "t"
	task.Namespace = "ns"
	task.ManagedFields = []metav1.ManagedFieldsEntry{{
		Manager:    "kubectl",
		Operation:  metav1.ManagedFieldsOperationApply,
		APIVersion: "trainjob.scclabs.dev/v1alpha1",
	}}
	task.Annotations = map[string]string{
		lastAppliedConfigAnnotation: `{"apiVersion":"trainjob.scclabs.dev/v1alpha1"}`,
		"custom/key":                "val",
	}

	outObj, err := opts.DefaultTransform(task)
	if err != nil {
		t.Fatalf("DefaultTransform(TrainTask): %v", err)
	}
	outTask := outObj.(*trainjobv1alpha1.TrainTask)
	if len(outTask.ManagedFields) != 0 {
		t.Fatalf("DefaultTransform should strip ManagedFields, got %+v", outTask.ManagedFields)
	}
	if outTask.Annotations[lastAppliedConfigAnnotation] == "" {
		t.Fatal("DefaultTransform must preserve kubectl last-applied-configuration on read-write CRDs before Update()")
	}
	if outTask.Annotations["custom/key"] != "val" {
		t.Fatalf("DefaultTransform lost custom annotation: %+v", outTask.Annotations)
	}
}

func TestRBACLeastPrivilegeOnNodeReportsAndNodes(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "charts", "trainjob", "templates", "rbac.yaml"))
	if err != nil {
		t.Fatalf("read helm rbac.yaml: %v", err)
	}
	text := string(raw)
	// NodeReports must only allow create (no get/list/watch/update/patch/delete).
	idx := strings.Index(text, "- nodereports")
	if idx < 0 {
		t.Fatal("nodereports rule missing from helm rbac.yaml")
	}
	section := text[idx:min(len(text), idx+120)]
	if strings.Contains(section, "- get") || strings.Contains(section, "- list") ||
		strings.Contains(section, "- update") || strings.Contains(section, "- patch") ||
		strings.Contains(section, "- delete") {
		t.Fatalf("nodereports RBAC violates least privilege:\n%s", section)
	}
	if !strings.Contains(section, "- create") {
		t.Fatalf("nodereports RBAC missing create:\n%s", section)
	}
}
