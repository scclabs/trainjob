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
	"fmt"
	"path"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

// ConditionModelMountsReady reports whether spec.modelMounts resolved.
const ConditionModelMountsReady = "ModelMountsReady"

// ModelCacheGVK identifies the namespaced ModelHub cache read by
// spec.modelMounts.
var ModelCacheGVK = schema.GroupVersionKind{
	Group: "modelhub.scclabs.dev", Version: "v1alpha1", Kind: "ModelCache",
}

// defaultModelMountRoot is where a cache mounts when the entry names no path.
const defaultModelMountRoot = "/models/"

// resolveModelMounts turns each spec.modelMounts entry into the read-only PVC
// coordinates the renderer already understands. The mounts are appended to
// effective.Spec only: task.Spec keeps the user's entry, and task.Status
// records what was mounted.
// It reports false when the mounts are not usable yet; the condition says why.
func (r *TrainTaskReconciler) resolveModelMounts(ctx context.Context, task, effective *trainjobv1alpha1.TrainTask) bool {
	if len(task.Spec.ModelMounts) == 0 {
		task.Status.ModelMounts = nil
		meta.RemoveStatusCondition(&task.Status.Conditions, ConditionModelMountsReady)
		return true
	}
	// taken holds every cleaned path already mounted into the worker. Paths
	// overlap when equal or nested, as the webhook checks for sharedStorage and
	// publicData; the claim does not matter.
	var taken []string
	for _, mount := range effective.Spec.SharedStorage {
		taken = append(taken, path.Clean(mount.MountPath))
	}
	if effective.Spec.PublicData != nil {
		taken = append(taken, path.Clean(effective.Spec.PublicData.MountPath))
	}

	resolved := make([]trainjobv1alpha1.ResolvedModelMount, 0, len(task.Spec.ModelMounts))
	for _, mount := range task.Spec.ModelMounts {
		ns := mount.Namespace
		if ns == "" {
			ns = task.Namespace
		}
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(ModelCacheGVK)
		err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: mount.ModelCache}, obj)
		if meta.IsNoMatchError(err) {
			return r.markModelMountsPending(task, "ModelCacheUnavailable",
				"modelhub.scclabs.dev/v1alpha1 is not installed; install ModelHub or drop spec.modelMounts")
		}
		if err != nil {
			return r.markModelMountsPending(task, "ModelCacheUnavailable",
				fmt.Sprintf("read ModelCache %s/%s: %v", ns, mount.ModelCache, err))
		}

		phase, _, _ := unstructured.NestedString(obj.Object, "status", "phase")
		claim, _, _ := unstructured.NestedString(obj.Object, "status", "mountSpec", "claimName")
		subPath, _, _ := unstructured.NestedString(obj.Object, "status", "mountSpec", "subPath")
		if claim == "" {
			// A shared-filesystem cache names its PVC in the spec until the
			// mount spec is rendered.
			claim, _, _ = unstructured.NestedString(obj.Object, "spec", "sharedFilesystem", "pvcName")
		}
		if claim == "" {
			return r.markModelMountsPending(task, "ModelCacheNotReady",
				fmt.Sprintf("ModelCache %s/%s has no resolved PVC claim (phase %q)", ns, mount.ModelCache, phase))
		}

		mountPath := strings.TrimSpace(mount.MountPath)
		if mountPath == "" {
			mountPath = defaultModelMountRoot + mount.ModelCache
		}
		cleaned := path.Clean(mountPath)
		if !strings.HasPrefix(cleaned, "/") || cleaned == "/" {
			return r.markModelMountsPending(task, "InvalidMountPath",
				fmt.Sprintf("mountPath %q of ModelCache %s must be an absolute non-root path", mountPath, mount.ModelCache))
		}
		if overlapsPlatformMount(cleaned) {
			return r.markModelMountsPending(task, "InvalidMountPath",
				fmt.Sprintf("mountPath %s of ModelCache %s overlaps the platform mount %s", cleaned, mount.ModelCache, platformShmPath))
		}
		if other, clash := firstOverlap(cleaned, taken); clash {
			return r.markModelMountsPending(task, "MountPathConflict",
				fmt.Sprintf("mountPath %s of ModelCache %s overlaps %s", cleaned, mount.ModelCache, other))
		}
		taken = append(taken, cleaned)

		resolved = append(resolved, trainjobv1alpha1.ResolvedModelMount{
			ModelCache: mount.ModelCache, ClaimName: claim, MountPath: cleaned, SubPath: subPath,
		})
		effective.Spec.SharedStorage = append(effective.Spec.SharedStorage, trainjobv1alpha1.StorageMount{
			ClaimName: claim, MountPath: cleaned, ReadOnly: true, SubPath: subPath,
		})
	}

	task.Status.ModelMounts = resolved
	r.setCondition(task, ConditionModelMountsReady, metav1.ConditionTrue,
		"ModelCachesBound", fmt.Sprintf("%d ModelCache mount(s) bound", len(resolved)))
	return true
}

// markModelMountsPending reports why the mounts are not usable yet and stops
// the task from starting workers without its model.
func (r *TrainTaskReconciler) markModelMountsPending(task *trainjobv1alpha1.TrainTask, reason, message string) bool {
	task.Status.ModelMounts = nil
	task.Status.Message = "模型缓存不可用：" + message
	r.setCondition(task, ConditionModelMountsReady, metav1.ConditionFalse, reason, message)
	return false
}

// platformShmPath is the /dev/shm volume the renderer mounts into every worker.
const platformShmPath = "/dev/shm"

// overlapsPlatformMount reports whether p equals or nests under /dev/shm.
func overlapsPlatformMount(p string) bool {
	return pathOverlaps(p, platformShmPath)
}

// firstOverlap returns the first taken path that overlaps p.
func firstOverlap(p string, taken []string) (string, bool) {
	for _, t := range taken {
		if pathOverlaps(p, t) {
			return t, true
		}
	}
	return "", false
}

// pathOverlaps reports whether two cleaned absolute paths are equal or one
// nests under the other.
func pathOverlaps(a, b string) bool {
	return a == b || strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

// tasksForModelCache maps a cache change to the TrainTasks mounting it.
func (r *TrainTaskReconciler) tasksForModelCache(ctx context.Context, obj client.Object) []reconcile.Request {
	list := &trainjobv1alpha1.TrainTaskList{}
	if err := r.List(ctx, list, client.InNamespace(obj.GetNamespace())); err != nil {
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		task := &list.Items[i]
		for _, mount := range task.Spec.ModelMounts {
			ns := mount.Namespace
			if ns == "" {
				ns = task.Namespace
			}
			if ns != obj.GetNamespace() || mount.ModelCache != obj.GetName() {
				continue
			}
			key := types.NamespacedName{Namespace: task.Namespace, Name: task.Name}
			out = append(out, reconcile.Request{NamespacedName: key})
			break
		}
	}
	return out
}
