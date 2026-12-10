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
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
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
	GPUResourceName  string
	TopologyDomain   string
	EphemeralStorage string
	RDMA             *InstanceTypeRDMA
	NodeSelector     map[string]string
	Tolerations      []corev1.Toleration
}

type rawInstanceType struct {
	Spec *struct {
		CPU              *resource.Quantity `json:"cpu"`
		Memory           *resource.Quantity `json:"memory"`
		GPU              *int32             `json:"gpu"`
		GPUModel         string             `json:"gpuModel"`
		GPUResourceName  string             `json:"gpuResourceName"`
		TopologyDomain   string             `json:"topologyDomain"`
		EphemeralStorage *resource.Quantity `json:"ephemeralStorage"`
		RDMA             *struct {
			Mode        string              `json:"mode"`
			Resources   corev1.ResourceList `json:"resources"`
			Annotations map[string]string   `json:"annotations"`
		} `json:"rdma"`
		NodeSelector map[string]string   `json:"nodeSelector"`
		Tolerations  []corev1.Toleration `json:"tolerations"`
	} `json:"spec"`
}

// ParseInstanceType maps a workspace.scclabs.dev/v1alpha1 InstanceType object
// onto the shape a TrainTask can apply using DefaultUnstructuredConverter.
func ParseInstanceType(obj *unstructured.Unstructured) (InstanceTypeShape, error) {
	if obj == nil {
		return InstanceTypeShape{}, fmt.Errorf("instanceType is required")
	}
	name := obj.GetName()

	var raw rawInstanceType
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &raw); err != nil {
		return InstanceTypeShape{}, fmt.Errorf("InstanceType %s has invalid spec: %w", name, err)
	}
	if raw.Spec == nil {
		return InstanceTypeShape{}, fmt.Errorf("InstanceType %s is missing spec", name)
	}
	if raw.Spec.CPU == nil || raw.Spec.CPU.Sign() <= 0 {
		return InstanceTypeShape{}, fmt.Errorf("InstanceType %s requires positive spec.cpu", name)
	}
	if raw.Spec.Memory == nil || raw.Spec.Memory.Sign() <= 0 {
		return InstanceTypeShape{}, fmt.Errorf("InstanceType %s requires positive spec.memory", name)
	}

	shape := InstanceTypeShape{
		CPU:             raw.Spec.CPU.String(),
		Memory:          raw.Spec.Memory.String(),
		GPUModel:        raw.Spec.GPUModel,
		GPUResourceName: strings.TrimSpace(raw.Spec.GPUResourceName),
		TopologyDomain:  strings.TrimSpace(raw.Spec.TopologyDomain),
	}
	if raw.Spec.GPU != nil {
		if *raw.Spec.GPU < 0 {
			return InstanceTypeShape{}, fmt.Errorf("InstanceType %s has invalid spec.gpu %d", name, *raw.Spec.GPU)
		}
		shape.GPUs = *raw.Spec.GPU
	}
	if raw.Spec.EphemeralStorage != nil {
		if raw.Spec.EphemeralStorage.Sign() <= 0 {
			return InstanceTypeShape{}, fmt.Errorf("InstanceType %s spec.ephemeralStorage must be greater than zero", name)
		}
		shape.EphemeralStorage = raw.Spec.EphemeralStorage.String()
	}
	if raw.Spec.RDMA != nil {
		mode := raw.Spec.RDMA.Mode
		if mode == "" {
			mode = RDMAModeHostNetwork
		}
		switch mode {
		case RDMAModeHostNetwork, RDMAModeMultus, RDMAModeIB:
		default:
			return InstanceTypeShape{}, fmt.Errorf("InstanceType %s has unsupported spec.rdma.mode %q", name, mode)
		}
		if len(raw.Spec.RDMA.Resources) == 0 {
			return InstanceTypeShape{}, fmt.Errorf("InstanceType %s spec.rdma.resources must be a non-empty map", name)
		}
		for k, qty := range raw.Spec.RDMA.Resources {
			if qty.Sign() <= 0 {
				return InstanceTypeShape{}, fmt.Errorf("InstanceType %s spec.rdma.resources[%q] must be positive", name, k)
			}
		}
		var ann map[string]string
		if len(raw.Spec.RDMA.Annotations) > 0 {
			ann = raw.Spec.RDMA.Annotations
		}
		shape.RDMA = &InstanceTypeRDMA{
			Mode:        mode,
			Resources:   raw.Spec.RDMA.Resources,
			Annotations: ann,
		}
	}
	if len(raw.Spec.NodeSelector) > 0 {
		shape.NodeSelector = raw.Spec.NodeSelector
	}
	for _, tol := range raw.Spec.Tolerations {
		if strings.TrimSpace(tol.Key) == "" && tol.Operator != corev1.TolerationOpExists {
			continue
		}
		shape.Tolerations = append(shape.Tolerations, tol)
	}
	return shape, nil
}

// ApplyInstanceTypeShape returns a deep copy of task with the flavor applied
// to its worker compute shape and scheduling fields. The input task is never
// mutated.
func ApplyInstanceTypeShape(task *trainjobv1alpha1.TrainTask, shape InstanceTypeShape) *trainjobv1alpha1.TrainTask {
	out := task.DeepCopy()
	res := &out.Spec.Resources
	if shape.CPU != "" {
		res.CPU = shape.CPU
	}
	if shape.Memory != "" {
		res.Memory = shape.Memory
	}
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
