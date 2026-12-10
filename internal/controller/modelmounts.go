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
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/pkg/naming"
)

// ConditionModelMountsReady reports whether spec.modelMounts resolved.
const ConditionModelMountsReady = "ModelMountsReady"

// ModelCacheGVK identifies the namespaced ModelHub cache read by spec.modelMounts.
var ModelCacheGVK = schema.GroupVersionKind{
	Group: "modelhub.scclabs.dev", Version: "v1alpha1", Kind: "ModelCache",
}

const defaultModelMountRoot = "/models/"

// resolveModelMounts turns each spec.modelMounts entry into read-only PVC
// coordinates on effective.Spec without mutating task.Spec.
func (r *TrainTaskReconciler) resolveModelMounts(ctx context.Context, task, effective *trainjobv1alpha1.TrainTask) bool {
	if len(task.Spec.ModelMounts) == 0 {
		task.Status.ModelMounts = nil
		meta.RemoveStatusCondition(&task.Status.Conditions, ConditionModelMountsReady)
		return true
	}
	if r.DisableModelHubIntegration {
		return r.markModelMountsPending(task, "ModelHubDisabled",
			"modelhub integration is disabled by operator configuration")
	}
	taken := make([]string, 0, len(effective.Spec.SharedStorage)+len(task.Spec.ModelMounts))
	for _, mount := range effective.Spec.SharedStorage {
		taken = append(taken, path.Clean(mount.MountPath))
	}

	resolved := make([]trainjobv1alpha1.ResolvedModelMount, 0, len(task.Spec.ModelMounts))
	for _, mount := range task.Spec.ModelMounts {
		if err := naming.ValidateResourceName(mount.ModelCache); err != nil {
			return r.markModelMountsPending(task, "InvalidModelCache", err.Error())
		}
		ns := mount.Namespace
		if ns == "" {
			ns = task.Namespace
		} else {
			if err := naming.ValidateResourceName(ns); err != nil {
				return r.markModelMountsPending(task, "InvalidModelCache", err.Error())
			}
			if !r.isModelNamespaceAllowed(ns, task.Namespace) {
				return r.markModelMountsPending(task, "CrossNamespaceModelMountForbidden",
					fmt.Sprintf("cross-namespace ModelCache reference %s/%s is not permitted from namespace %s",
						ns, mount.ModelCache, task.Namespace))
			}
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
			claim, _, _ = unstructured.NestedString(obj.Object, "spec", "sharedFilesystem", "pvcName")
		}
		if claim == "" {
			return r.markModelMountsPending(task, "ModelCacheNotReady",
				fmt.Sprintf("ModelCache %s/%s has no resolved PVC claim (phase %q)", ns, mount.ModelCache, phase))
		}
		if err := naming.ValidateSubPath(subPath); err != nil {
			return r.markModelMountsPending(task, "InvalidModelCacheMount",
				fmt.Sprintf("ModelCache %s/%s has unsafe subPath: %v", ns, mount.ModelCache, err))
		}

		mountPath := strings.TrimSpace(mount.MountPath)
		if mountPath == "" {
			mountPath = defaultModelMountRoot + mount.ModelCache
		}
		if err := naming.ValidateMountPath(mountPath); err != nil {
			return r.markModelMountsPending(task, "InvalidMountPath",
				fmt.Sprintf("mountPath %q of ModelCache %s: %v", mountPath, mount.ModelCache, err))
		}
		cleaned := path.Clean(mountPath)
		if naming.PathOverlaps(cleaned, naming.PlatformShmPath) {
			return r.markModelMountsPending(task, "InvalidMountPath",
				fmt.Sprintf("mountPath %s of ModelCache %s overlaps the platform mount %s", cleaned, mount.ModelCache, naming.PlatformShmPath))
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

func (r *TrainTaskReconciler) isModelNamespaceAllowed(ns, taskNS string) bool {
	if ns == "" || ns == taskNS {
		return true
	}
	return slices.Contains(r.AllowedModelNamespaces, "*") || slices.Contains(r.AllowedModelNamespaces, ns)
}

func (r *TrainTaskReconciler) markModelMountsPending(task *trainjobv1alpha1.TrainTask, reason, message string) bool {
	task.Status.ModelMounts = nil
	task.Status.Message = "模型缓存不可用：" + message
	r.setCondition(task, ConditionModelMountsReady, metav1.ConditionFalse, reason, message)
	return false
}

func firstOverlap(p string, taken []string) (string, bool) {
	for _, t := range taken {
		if naming.PathOverlaps(p, t) {
			return t, true
		}
	}
	return "", false
}

// tasksForModelCache maps a ModelCache change to every TrainTask mounting it,
// using O(1) FieldIndexer lookups when registered on the Manager.
func (r *TrainTaskReconciler) tasksForModelCache(ctx context.Context, obj client.Object) []reconcile.Request {
	list := &trainjobv1alpha1.TrainTaskList{}
	if r.UseFieldIndex {
		key := obj.GetNamespace() + "/" + obj.GetName()
		if err := r.List(ctx, list, client.MatchingFields{ModelCacheIndexField: key}); err != nil {
			return nil
		}
		out := make([]reconcile.Request, 0, len(list.Items))
		for i := range list.Items {
			out = append(out, reconcile.Request{
				NamespacedName: client.ObjectKeyFromObject(&list.Items[i]),
			})
		}
		return out
	}

	if err := r.List(ctx, list); err != nil {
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
			out = append(out, reconcile.Request{
				NamespacedName: client.ObjectKeyFromObject(task),
			})
			break
		}
	}
	return out
}
