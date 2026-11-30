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
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

const (
	testCacheName = "qwen2-cache"
	testCachePath = "/models/qwen2-cache"
)

// modelCache builds a ModelCache with the given phase and mountSpec.
func modelCache(name string, phase, claimName, subPath string) *unstructured.Unstructured {
	spec := map[string]any{"artifactRef": map[string]any{testNameKey: "qwen2"}}
	status := map[string]any{"phase": phase}
	if claimName != "" {
		status["mountSpec"] = map[string]any{
			"mode": "ReadOnlyManyPVC", "claimName": claimName, "subPath": subPath,
		}
	}
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "modelhub.scclabs.dev/v1alpha1",
		"kind":       "ModelCache",
		"metadata":   map[string]any{testNameKey: name, "namespace": testNamespace},
		"spec":       spec,
		"status":     status,
	}}
	obj.SetGroupVersionKind(ModelCacheGVK)
	return obj
}

// A warmed cache becomes a read-only shared mount and is reported in status.
func TestModelMountsBindReadyCache(t *testing.T) {
	tk := freshTask("mounted", 2, 8)
	tk.Spec.ModelMounts = []trainjobv1alpha1.ModelMountSpec{{ModelCache: testCacheName}}
	r, c := newReconciler(t, tk, modelCache(testCacheName, "Ready", "mcache-qwen2-rwx", "sha256/abc"))

	reconcileOnce(t, r, tk.Name)

	var rt trainerv1alpha1.TrainingRuntime
	if err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNamespace, Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}),
	}, &rt); err != nil {
		t.Fatalf("get training runtime: %v", err)
	}
	pod := rt.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.Spec
	var found *corev1.VolumeMount
	for i := range pod.Containers[0].VolumeMounts {
		if pod.Containers[0].VolumeMounts[i].MountPath == testCachePath {
			found = &pod.Containers[0].VolumeMounts[i]
		}
	}
	if found == nil {
		t.Fatalf("volume mounts = %+v, want the cache mounted", pod.Containers[0].VolumeMounts)
	}
	if !found.ReadOnly || found.SubPath != "sha256/abc" {
		t.Fatalf("mount = %+v, want read-only at the digest subpath", found)
	}

	got := getTask(t, c, tk.Name)
	if len(got.Status.ModelMounts) != 1 {
		t.Fatalf("status.modelMounts = %+v", got.Status.ModelMounts)
	}
	if m := got.Status.ModelMounts[0]; m.ClaimName != "mcache-qwen2-rwx" || m.MountPath != testCachePath {
		t.Fatalf("status.modelMounts = %+v", got.Status.ModelMounts)
	}
	if len(got.Spec.ModelMounts) != 1 || len(got.Spec.SharedStorage) != 0 {
		t.Fatalf("stored spec = %+v / %+v, want the user's bytes untouched", got.Spec.ModelMounts, got.Spec.SharedStorage)
	}
	if cond := meta.FindStatusCondition(got.Status.Conditions, ConditionModelMountsReady); cond == nil || cond.Status != "True" {
		t.Fatalf("condition = %+v", cond)
	}
}

// A cache without a resolved claim holds the task and starts nothing.
func TestModelMountsWaitForUnresolvedCache(t *testing.T) {
	tk := freshTask("unmounted", 1, 1)
	tk.Spec.ModelMounts = []trainjobv1alpha1.ModelMountSpec{{ModelCache: testCacheName}}
	r, c := newReconciler(t, tk, modelCache(testCacheName, "WarmingUp", "", ""))

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, ConditionModelMountsReady)
	if cond == nil || cond.Reason != "ModelCacheNotReady" {
		t.Fatalf("condition = %+v", cond)
	}
	var rt trainerv1alpha1.TrainingRuntime
	err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNamespace, Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}),
	}, &rt)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("training runtime exists (%v), want none while the cache warms", err)
	}

	// The cache becomes ready: the next reconcile starts the round.
	cache := &unstructured.Unstructured{}
	cache.SetGroupVersionKind(ModelCacheGVK)
	if err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNamespace, Name: testCacheName,
	}, cache); err != nil {
		t.Fatalf("get cache: %v", err)
	}
	_ = unstructured.SetNestedField(cache.Object, "Ready", "status", "phase")
	_ = unstructured.SetNestedMap(cache.Object, map[string]any{
		"mode": "ReadOnlyManyPVC", "claimName": "mcwx", "subPath": "sha256/def",
	}, "status", "mountSpec")
	if err := c.Update(context.Background(), cache); err != nil {
		t.Fatalf("update cache: %v", err)
	}
	reconcileOnce(t, r, tk.Name)
	if err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNamespace, Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}),
	}, &rt); err != nil {
		t.Fatalf("training runtime not created after the cache warmed: %v", err)
	}
}

// A cache path that collides with an explicit mount is rejected.
func TestModelMountsRejectPathConflict(t *testing.T) {
	tk := freshTask("conflicted", 1, 1)
	tk.Spec.SharedStorage = []trainjobv1alpha1.StorageMount{
		{ClaimName: "datasets", MountPath: testCachePath},
	}
	tk.Spec.ModelMounts = []trainjobv1alpha1.ModelMountSpec{{ModelCache: testCacheName}}
	r, c := newReconciler(t, tk, modelCache(testCacheName, "Ready", "mcache-qwen2-rwx", ""))

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, ConditionModelMountsReady)
	if cond == nil || cond.Reason != "MountPathConflict" {
		t.Fatalf("condition = %+v", cond)
	}
}

// The cache mapping only enqueues tasks that mount it in that namespace.
func TestTasksForModelCache(t *testing.T) {
	tk := freshTask("mapped", 1, 1)
	tk.Spec.ModelMounts = []trainjobv1alpha1.ModelMountSpec{{ModelCache: testCacheName}}
	r, _ := newReconciler(t, tk)

	reqs := r.tasksForModelCache(context.Background(), modelCache(testCacheName, "Ready", "c", ""))
	if len(reqs) != 1 || reqs[0].Name != tk.Name {
		t.Fatalf("requests = %+v", reqs)
	}
	other := modelCache("other-cache", "Ready", "c", "")
	if reqs := r.tasksForModelCache(context.Background(), other); len(reqs) != 0 {
		t.Fatalf("requests = %+v, want none for an unmounted cache", reqs)
	}
}
