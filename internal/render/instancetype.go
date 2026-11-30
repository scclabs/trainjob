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
	"fmt"
	"maps"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

// InstanceTypeGVK identifies the cluster-scoped workspace flavor read by
// spec.instanceTypeRef.
var InstanceTypeGVK = schema.GroupVersionKind{
	Group: "workspace.scclabs.dev", Version: "v1alpha1", Kind: "InstanceType",
}

// InstanceTypeShape is the subset of a workspace InstanceType a TrainTask
// inherits. A zero field means the flavor does not constrain it.
type InstanceTypeShape struct {
	CPU          int64
	Memory       string
	GPUs         int32
	GPUType      string
	RDMA         bool
	NodeSelector map[string]string
	Toleration   *corev1.Toleration
}

// ParseInstanceType maps a workspace InstanceType object onto the shape a
// TrainTask can apply.
func ParseInstanceType(obj *unstructured.Unstructured) (InstanceTypeShape, error) {
	if obj == nil {
		return InstanceTypeShape{}, fmt.Errorf("instanceType is required")
	}
	spec, _, _ := unstructured.NestedMap(obj.Object, "spec")
	shape := InstanceTypeShape{}
	shape.CPU, _, _ = unstructured.NestedInt64(spec, "cpu")
	shape.Memory, _, _ = unstructured.NestedString(spec, "memory")
	if gpus, found, _ := unstructured.NestedInt64(spec, "gpu"); found {
		shape.GPUs = int32(gpus)
	}
	shape.GPUType, _, _ = unstructured.NestedString(spec, "gpuType")
	shape.RDMA, _, _ = unstructured.NestedBool(spec, "rdma")
	if sel, _, _ := unstructured.NestedStringMap(spec, "nodeSelector"); len(sel) > 0 {
		shape.NodeSelector = sel
	}
	if tol, found, _ := unstructured.NestedMap(spec, "toleration"); found {
		shape.Toleration = parseToleration(tol)
	}
	if shape.Memory != "" {
		if _, err := resource.ParseQuantity(shape.Memory); err != nil {
			return InstanceTypeShape{}, fmt.Errorf(
				"InstanceType %s has invalid spec.memory %q: %w", obj.GetName(), shape.Memory, err)
		}
	}
	return shape, nil
}

// parseToleration converts the InstanceType toleration object.
func parseToleration(raw map[string]any) *corev1.Toleration {
	key, _ := raw["key"].(string)
	if strings.TrimSpace(key) == "" {
		return nil
	}
	tol := &corev1.Toleration{Key: key}
	if op, ok := raw["operator"].(string); ok {
		tol.Operator = corev1.TolerationOperator(op)
	}
	tol.Value, _ = raw["value"].(string)
	if effect, ok := raw["effect"].(string); ok {
		tol.Effect = corev1.TaintEffect(effect)
	}
	return tol
}

// ApplyInstanceTypeShape writes the flavor into task's worker shape and
// scheduling in memory. The flavor wins for worker resources and gpuType,
// explicit scheduling entries win over the flavor's, and extra entries from
// both are kept. It reports whether anything changed.
func ApplyInstanceTypeShape(task *trainjobv1alpha1.TrainTask, shape InstanceTypeShape) bool {
	changed := false
	res := &task.Spec.Resources
	if shape.CPU > 0 {
		if cpu := strconv.FormatInt(shape.CPU, 10); res.CPU != cpu {
			res.CPU = cpu
			changed = true
		}
	}
	if shape.Memory != "" && res.Memory != shape.Memory {
		res.Memory = shape.Memory
		changed = true
	}
	if shape.GPUs > 0 && res.GPUsPerWorker != shape.GPUs {
		res.GPUsPerWorker = shape.GPUs
		changed = true
	}
	if shape.GPUType != "" && task.Spec.GPUType != shape.GPUType {
		task.Spec.GPUType = shape.GPUType
		changed = true
	}
	// Nil lets the operator's auto rule decide; only a flavor that asks for
	// RDMA overrides it, and an explicit user value always wins.
	if shape.RDMA && task.Spec.RDMA == nil {
		task.Spec.RDMA = new(true)
		changed = true
	}
	if len(shape.NodeSelector) > 0 {
		merged := make(map[string]string, len(shape.NodeSelector)+len(task.Spec.NodeSelector))
		maps.Copy(merged, shape.NodeSelector)
		maps.Copy(merged, task.Spec.NodeSelector)
		if !maps.Equal(merged, task.Spec.NodeSelector) {
			task.Spec.NodeSelector = merged
			changed = true
		}
	}
	if shape.Toleration != nil && !containsToleration(task.Spec.Tolerations, shape.Toleration) {
		inherited := *shape.Toleration.DeepCopy()
		task.Spec.Tolerations = append([]corev1.Toleration{inherited}, task.Spec.Tolerations...)
		changed = true
	}
	return changed
}

func containsToleration(existing []corev1.Toleration, want *corev1.Toleration) bool {
	for i := range existing {
		got := &existing[i]
		if got.Key == want.Key && got.Operator == want.Operator && got.Value == want.Value && got.Effect == want.Effect {
			return true
		}
	}
	return false
}
