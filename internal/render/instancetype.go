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
	"encoding/json"
	"fmt"
	"maps"
	"math"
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

const (
	// RDMAModeHostNetwork injects RDMA resources and enables hostNetwork.
	RDMAModeHostNetwork = "HostNetwork"
	// RDMAModeMultus injects RDMA resources and Multus CNI pod annotations.
	RDMAModeMultus = "Multus"
	// RDMAModeIB injects RDMA resources only.
	RDMAModeIB = "IB"
)

// InstanceTypeRDMA mirrors workspace.scclabs.dev/v1alpha1 InstanceTypeRDMASpec.
type InstanceTypeRDMA struct {
	Mode        string
	Resources   corev1.ResourceList
	Annotations map[string]string
}

// InstanceTypeShape is the subset of a workspace.scclabs.dev/v1alpha1
// InstanceTypeSpec a TrainTask inherits.
type InstanceTypeShape struct {
	CPU              string
	Memory           string
	GPUs             int32
	GPUModel         string
	EphemeralStorage string
	RDMA             *InstanceTypeRDMA
	NodeSelector     map[string]string
	Tolerations      []corev1.Toleration
}

// ParseInstanceType maps a workspace.scclabs.dev/v1alpha1 InstanceType object
// onto the shape a TrainTask can apply. Malformed or missing required fields
// return an explicit error instead of silently falling back to defaults.
func ParseInstanceType(obj *unstructured.Unstructured) (InstanceTypeShape, error) {
	if obj == nil {
		return InstanceTypeShape{}, fmt.Errorf("instanceType is required")
	}
	name := obj.GetName()
	spec, found, err := unstructured.NestedMap(obj.Object, "spec")
	if err != nil {
		return InstanceTypeShape{}, fmt.Errorf("InstanceType %s has invalid spec: %w", name, err)
	}
	if !found {
		return InstanceTypeShape{}, fmt.Errorf("InstanceType %s is missing spec", name)
	}

	shape := InstanceTypeShape{}

	cpuStr, err := parsePositiveQuantityField(spec, "cpu", name, true)
	if err != nil {
		return InstanceTypeShape{}, err
	}
	shape.CPU = cpuStr

	memStr, err := parsePositiveQuantityField(spec, "memory", name, true)
	if err != nil {
		return InstanceTypeShape{}, err
	}
	shape.Memory = memStr

	if rawGPU, exists := spec["gpu"]; exists && rawGPU != nil {
		gpus, err := parseInt32Field(rawGPU)
		if err != nil || gpus < 0 {
			return InstanceTypeShape{}, fmt.Errorf("InstanceType %s has invalid spec.gpu %v", name, rawGPU)
		}
		shape.GPUs = gpus
	}

	gpuModel, _, err := unstructured.NestedString(spec, "gpuModel")
	if err != nil {
		return InstanceTypeShape{}, fmt.Errorf("InstanceType %s has invalid spec.gpuModel: %w", name, err)
	}
	shape.GPUModel = gpuModel

	ephemeralStr, err := parsePositiveQuantityField(spec, "ephemeralStorage", name, false)
	if err != nil {
		return InstanceTypeShape{}, err
	}
	shape.EphemeralStorage = ephemeralStr

	if rawRDMA, exists := spec["rdma"]; exists && rawRDMA != nil {
		rdmaMap, ok := rawRDMA.(map[string]any)
		if !ok {
			return InstanceTypeShape{}, fmt.Errorf("InstanceType %s has invalid spec.rdma: expected object, got %T", name, rawRDMA)
		}
		rdmaSpec, err := parseRDMASpec(rdmaMap, name)
		if err != nil {
			return InstanceTypeShape{}, err
		}
		shape.RDMA = rdmaSpec
	}

	if _, exists := spec["nodeSelector"]; exists {
		sel, _, err := unstructured.NestedStringMap(spec, "nodeSelector")
		if err != nil {
			return InstanceTypeShape{}, fmt.Errorf("InstanceType %s has invalid spec.nodeSelector: %w", name, err)
		}
		if len(sel) > 0 {
			shape.NodeSelector = sel
		}
	}

	if _, exists := spec["tolerations"]; exists {
		rawTols, _, err := unstructured.NestedSlice(spec, "tolerations")
		if err != nil {
			return InstanceTypeShape{}, fmt.Errorf("InstanceType %s has invalid spec.tolerations: %w", name, err)
		}
		tols, err := parseTolerations(rawTols, name)
		if err != nil {
			return InstanceTypeShape{}, err
		}
		shape.Tolerations = tols
	}

	return shape, nil
}

func parsePositiveQuantityField(spec map[string]any, field, objName string, required bool) (string, error) {
	raw, exists := spec[field]
	if !exists || raw == nil {
		if required {
			return "", fmt.Errorf("InstanceType %s is missing spec.%s", objName, field)
		}
		return "", nil
	}
	s, err := quantityToString(raw)
	if err != nil {
		return "", fmt.Errorf("InstanceType %s has invalid spec.%s: %w", objName, field, err)
	}
	qty, err := resource.ParseQuantity(s)
	if err != nil {
		return "", fmt.Errorf("InstanceType %s has invalid spec.%s %q: %w", objName, field, s, err)
	}
	if qty.Sign() <= 0 {
		return "", fmt.Errorf("InstanceType %s spec.%s %q must be greater than zero", objName, field, s)
	}
	return s, nil
}

func quantityToString(raw any) (string, error) {
	switch v := raw.(type) {
	case string:
		if strings.TrimSpace(v) == "" {
			return "", fmt.Errorf("empty quantity")
		}
		return v, nil
	case int64:
		return strconv.FormatInt(v, 10), nil
	case int:
		return strconv.Itoa(v), nil
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return "", fmt.Errorf("non-finite number")
		}
		return strconv.FormatFloat(v, 'f', -1, 64), nil
	case json.Number:
		return v.String(), nil
	default:
		return "", fmt.Errorf("unexpected type %T", raw)
	}
}

func parseInt32Field(raw any) (int32, error) {
	switch v := raw.(type) {
	case int64:
		if v < math.MinInt32 || v > math.MaxInt32 {
			return 0, fmt.Errorf("out of int32 range")
		}
		return int32(v), nil
	case int:
		if v < math.MinInt32 || v > math.MaxInt32 {
			return 0, fmt.Errorf("out of int32 range")
		}
		return int32(v), nil
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v {
			return 0, fmt.Errorf("not an integer")
		}
		if v < math.MinInt32 || v > math.MaxInt32 {
			return 0, fmt.Errorf("out of int32 range")
		}
		return int32(v), nil
	case json.Number:
		i, err := v.Int64()
		if err != nil {
			return 0, err
		}
		if i < math.MinInt32 || i > math.MaxInt32 {
			return 0, fmt.Errorf("out of int32 range")
		}
		return int32(i), nil
	default:
		return 0, fmt.Errorf("unexpected type %T", raw)
	}
}

func parseRDMASpec(raw map[string]any, objName string) (*InstanceTypeRDMA, error) {
	mode, _, err := unstructured.NestedString(raw, "mode")
	if err != nil {
		return nil, fmt.Errorf("InstanceType %s has invalid spec.rdma.mode: %w", objName, err)
	}
	if mode == "" {
		mode = RDMAModeHostNetwork
	}
	switch mode {
	case RDMAModeHostNetwork, RDMAModeMultus, RDMAModeIB:
	default:
		return nil, fmt.Errorf("InstanceType %s has unsupported spec.rdma.mode %q", objName, mode)
	}

	rawRes, found, err := unstructured.NestedMap(raw, "resources")
	if err != nil || !found || len(rawRes) == 0 {
		return nil, fmt.Errorf("InstanceType %s spec.rdma.resources must be a non-empty map", objName)
	}
	resList := make(corev1.ResourceList, len(rawRes))
	for k, v := range rawRes {
		s, err := quantityToString(v)
		if err != nil {
			return nil, fmt.Errorf("InstanceType %s spec.rdma.resources[%q]: %w", objName, k, err)
		}
		qty, err := resource.ParseQuantity(s)
		if err != nil || qty.Sign() <= 0 {
			return nil, fmt.Errorf("InstanceType %s spec.rdma.resources[%q] %q must be a positive quantity", objName, k, s)
		}
		resList[corev1.ResourceName(k)] = qty
	}

	var annotations map[string]string
	if _, exists := raw["annotations"]; exists {
		ann, _, err := unstructured.NestedStringMap(raw, "annotations")
		if err != nil {
			return nil, fmt.Errorf("InstanceType %s has invalid spec.rdma.annotations: %w", objName, err)
		}
		if len(ann) > 0 {
			annotations = ann
		}
	}

	return &InstanceTypeRDMA{
		Mode:        mode,
		Resources:   resList,
		Annotations: annotations,
	}, nil
}

func parseTolerations(raw []any, objName string) ([]corev1.Toleration, error) {
	out := make([]corev1.Toleration, 0, len(raw))
	for i, item := range raw {
		m, ok := item.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("InstanceType %s spec.tolerations[%d]: expected object, got %T", objName, i, item)
		}
		tol := corev1.Toleration{}
		if v, ok := m["key"].(string); ok {
			tol.Key = v
		}
		if v, ok := m["operator"].(string); ok {
			tol.Operator = corev1.TolerationOperator(v)
		}
		if v, ok := m["value"].(string); ok {
			tol.Value = v
		}
		if v, ok := m["effect"].(string); ok {
			tol.Effect = corev1.TaintEffect(v)
		}
		if rawSecs, exists := m["tolerationSeconds"]; exists && rawSecs != nil {
			secs, err := parseInt32Field(rawSecs)
			if err != nil {
				return nil, fmt.Errorf("InstanceType %s spec.tolerations[%d].tolerationSeconds: %w", objName, i, err)
			}
			v := int64(secs)
			tol.TolerationSeconds = &v
		}
		if strings.TrimSpace(tol.Key) == "" && tol.Operator != corev1.TolerationOpExists {
			continue
		}
		out = append(out, tol)
	}
	return out, nil
}

// ApplyInstanceTypeShape returns a deep copy of task with the flavor applied
// to its worker compute shape and scheduling fields. The input task is never
// mutated. The flavor wins for worker resources (including gpu=0 for CPU-only
// flavors) and gpuType, while explicit user scheduling entries win over the
// flavor's and extra entries from both are kept.
func ApplyInstanceTypeShape(task *trainjobv1alpha1.TrainTask, shape InstanceTypeShape) *trainjobv1alpha1.TrainTask {
	out := task.DeepCopy()
	res := &out.Spec.Resources
	if shape.CPU != "" {
		res.CPU = shape.CPU
	}
	if shape.Memory != "" {
		res.Memory = shape.Memory
	}
	// Always apply shape.GPUs so a CPU-only flavor (gpu=0) overrides the CRD
	// default of 1 GPU per worker.
	res.GPUsPerWorker = shape.GPUs
	out.Spec.GPUType = shape.GPUModel

	if len(shape.NodeSelector) > 0 {
		merged := make(map[string]string, len(shape.NodeSelector)+len(out.Spec.NodeSelector))
		maps.Copy(merged, shape.NodeSelector)
		maps.Copy(merged, out.Spec.NodeSelector)
		out.Spec.NodeSelector = merged
	}
	if len(shape.Tolerations) > 0 {
		var toPrepend []corev1.Toleration
		for i := range shape.Tolerations {
			tol := &shape.Tolerations[i]
			if !containsToleration(out.Spec.Tolerations, tol) {
				toPrepend = append(toPrepend, *tol.DeepCopy())
			}
		}
		if len(toPrepend) > 0 {
			out.Spec.Tolerations = append(toPrepend, out.Spec.Tolerations...)
		}
	}
	return out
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
