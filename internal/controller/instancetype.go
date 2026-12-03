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

// resolveInstanceType resolves spec.instanceTypeRef into an immutable
// effective copy of task without mutating task.Spec. It records the resolved
// flavor name and effective compute shape in task.Status.
func (r *TrainTaskReconciler) resolveInstanceType(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
) (*trainjobv1alpha1.TrainTask, *render.InstanceTypeShape, error) {
	ref := strings.TrimSpace(task.Spec.InstanceTypeRef)
	if ref == "" {
		task.Status.InstanceType = ""
		task.Status.Resources = task.Spec.Resources.DeepCopy()
		task.Status.GPUType = task.Spec.GPUType
		meta.RemoveStatusCondition(&task.Status.Conditions, ConditionInstanceTypeReady)
		return task.DeepCopy(), nil, nil
	}
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(render.InstanceTypeGVK)
	err := r.Get(ctx, types.NamespacedName{Name: ref}, obj)
	if meta.IsNoMatchError(err) {
		return nil, nil, fmt.Errorf("InstanceType API (workspace.scclabs.dev/v1alpha1) is not installed; "+
			"install the workspace operator or clear spec.instanceTypeRef for %s", ref)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("read InstanceType %s: %w", ref, err)
	}
	shape, err := render.ParseInstanceType(obj)
	if err != nil {
		return nil, nil, err
	}
	if err := render.ValidateFlavorRDMA(task, &shape); err != nil {
		return nil, nil, err
	}
	effective := render.ApplyInstanceTypeShape(task, shape)
	task.Status.InstanceType = ref
	task.Status.Resources = effective.Spec.Resources.DeepCopy()
	task.Status.GPUType = effective.Spec.GPUType
	r.setCondition(task, ConditionInstanceTypeReady, metav1.ConditionTrue,
		"InstanceTypeResolved", "InstanceType "+ref+" applied")
	return effective, &shape, nil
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
