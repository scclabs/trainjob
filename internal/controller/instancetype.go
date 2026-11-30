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
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

// ConditionInstanceTypeReady reports whether spec.instanceTypeRef resolved.
const ConditionInstanceTypeReady = "InstanceTypeReady"

// resolveInstanceType seeds the worker shape and scheduling from
// spec.instanceTypeRef. The spec is mutated in memory only: the stored object
// keeps the user's bytes, and status.instanceType records the applied flavor.
func (r *TrainTaskReconciler) resolveInstanceType(ctx context.Context, task *trainjobv1alpha1.TrainTask) error {
	ref := strings.TrimSpace(task.Spec.InstanceTypeRef)
	if ref == "" {
		task.Status.InstanceType = ""
		meta.RemoveStatusCondition(&task.Status.Conditions, ConditionInstanceTypeReady)
		return nil
	}
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(render.InstanceTypeGVK)
	err := r.Get(ctx, types.NamespacedName{Name: ref}, obj)
	if meta.IsNoMatchError(err) {
		return fmt.Errorf("InstanceType API (workspace.scclabs.dev/v1alpha1) is not installed; "+
			"install the workspace operator or clear spec.instanceTypeRef for %s", ref)
	}
	if err != nil {
		return fmt.Errorf("read InstanceType %s: %w", ref, err)
	}
	shape, err := render.ParseInstanceType(obj)
	if err != nil {
		return err
	}
	render.ApplyInstanceTypeShape(task, shape)
	task.Status.InstanceType = ref
	r.setCondition(task, ConditionInstanceTypeReady, metav1.ConditionTrue,
		"InstanceTypeResolved", "InstanceType "+ref+" applied")
	return nil
}

// markInstanceTypeFailed records an unresolvable reference so the task stalls
// visibly instead of starting workers with the wrong hardware.
func (r *TrainTaskReconciler) markInstanceTypeFailed(task *trainjobv1alpha1.TrainTask, err error) {
	task.Status.Message = "机型不可用：" + err.Error()
	r.setCondition(task, ConditionInstanceTypeReady, metav1.ConditionFalse,
		"InstanceTypeUnavailable", err.Error())
}

// tasksForInstanceType maps a flavor change to the TrainTasks referencing it.
// Flavor changes are rare, so a cluster-wide list is cheap.
func (r *TrainTaskReconciler) tasksForInstanceType(ctx context.Context, obj client.Object) []reconcile.Request {
	list := &trainjobv1alpha1.TrainTaskList{}
	if err := r.List(ctx, list); err != nil {
		return nil
	}
	var out []reconcile.Request
	for i := range list.Items {
		task := &list.Items[i]
		if strings.TrimSpace(task.Spec.InstanceTypeRef) != obj.GetName() {
			continue
		}
		key := types.NamespacedName{Namespace: task.Namespace, Name: task.Name}
		out = append(out, reconcile.Request{NamespacedName: key})
	}
	return out
}
