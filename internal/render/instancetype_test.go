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
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const (
	testFlavorName   = "h100-8x"
	testFlavorMemory = "512Gi"
	testFlavorPool   = "bare-metal"
	testGPUType      = "h100"
	testGPUKey       = "gpu"
	testPoolKey      = "scclabs.dev/pool"
)

func flavorObject(spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "workspace.scclabs.dev/v1alpha1",
		"kind":       "InstanceType",
		"metadata":   map[string]any{"name": testFlavorName},
		"spec":       spec,
	}}
}

func TestParseInstanceType(t *testing.T) {
	shape, err := ParseInstanceType(flavorObject(map[string]any{
		"cpu":          int64(64),
		"memory":       testFlavorMemory,
		testGPUKey:     int64(8),
		"gpuType":      testGPUType,
		"rdma":         true,
		"nodeSelector": map[string]any{testPoolKey: testFlavorPool},
		"toleration": map[string]any{
			"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule",
		},
	}))
	if err != nil {
		t.Fatalf("ParseInstanceType: %v", err)
	}
	if shape.CPU != 64 || shape.GPUs != 8 || shape.GPUType != testGPUType || !shape.RDMA {
		t.Fatalf("shape = %+v", shape)
	}
	if shape.Memory != testFlavorMemory || shape.NodeSelector[testPoolKey] != testFlavorPool {
		t.Fatalf("memory = %q selector = %v", shape.Memory, shape.NodeSelector)
	}
	if shape.Toleration == nil || shape.Toleration.Key != "nvidia.com/gpu" ||
		shape.Toleration.Operator != corev1.TolerationOpExists ||
		shape.Toleration.Effect != corev1.TaintEffectNoSchedule {
		t.Fatalf("toleration = %+v", shape.Toleration)
	}
}

func TestParseInstanceTypeRejectsInvalidMemory(t *testing.T) {
	if _, err := ParseInstanceType(flavorObject(map[string]any{"memory": "lots"})); err == nil {
		t.Fatal("invalid spec.memory accepted")
	}
	if _, err := ParseInstanceType(nil); err == nil {
		t.Fatal("nil object accepted")
	}
}

func TestApplyInstanceTypeShape(t *testing.T) {
	tk := task(4, 1)
	tk.Spec.NodeSelector = map[string]string{testPoolKey: "explicit", "zone": "z1"}
	tk.Spec.Tolerations = []corev1.Toleration{{Key: "maintenance", Operator: corev1.TolerationOpExists}}

	changed := ApplyInstanceTypeShape(tk, InstanceTypeShape{
		CPU:          64,
		Memory:       testFlavorMemory,
		GPUs:         8,
		GPUType:      testGPUType,
		RDMA:         true,
		NodeSelector: map[string]string{testPoolKey: testFlavorPool, "gpu-class": testGPUType},
		Toleration:   &corev1.Toleration{Key: testGPUKey, Operator: corev1.TolerationOpExists},
	})
	if !changed {
		t.Fatal("shape application reported no change")
	}
	if tk.Spec.Resources.CPU != "64" || tk.Spec.Resources.Memory != testFlavorMemory ||
		tk.Spec.Resources.GPUsPerWorker != 8 {
		t.Fatalf("resources = %+v", tk.Spec.Resources)
	}
	if tk.Spec.GPUType != testGPUType {
		t.Fatalf("gpuType = %q", tk.Spec.GPUType)
	}
	if tk.Spec.RDMA == nil || !*tk.Spec.RDMA {
		t.Fatalf("rdma = %v, want true", tk.Spec.RDMA)
	}
	// Explicit scheduling entries win; flavor-only keys are added.
	if tk.Spec.NodeSelector[testPoolKey] != "explicit" ||
		tk.Spec.NodeSelector["gpu-class"] != testGPUType {
		t.Fatalf("nodeSelector = %v", tk.Spec.NodeSelector)
	}
	if len(tk.Spec.Tolerations) != 2 || tk.Spec.Tolerations[0].Key != testGPUKey {
		t.Fatalf("tolerations = %+v", tk.Spec.Tolerations)
	}
}

func TestApplyInstanceTypeShapeKeepsExplicitRDMA(t *testing.T) {
	off := false
	tk := task(2, 1)
	tk.Spec.RDMA = &off
	ApplyInstanceTypeShape(tk, InstanceTypeShape{RDMA: true})
	if tk.Spec.RDMA == nil || *tk.Spec.RDMA {
		t.Fatalf("rdma = %v, want the explicit false kept", tk.Spec.RDMA)
	}
}

func TestApplyInstanceTypeShapeIsIdempotent(t *testing.T) {
	tk := task(2, 1)
	shape := InstanceTypeShape{
		CPU: 32, Memory: "256Gi", GPUs: 4, GPUType: testGPUType,
		NodeSelector: map[string]string{"pool": "a"},
		Toleration:   &corev1.Toleration{Key: testGPUKey, Operator: corev1.TolerationOpExists},
	}
	if !ApplyInstanceTypeShape(tk, shape) {
		t.Fatal("first application reported no change")
	}
	if ApplyInstanceTypeShape(tk, shape) {
		t.Fatal("second application reported a change")
	}
	if len(tk.Spec.Tolerations) != 1 {
		t.Fatalf("tolerations = %+v, want the flavor entry once", tk.Spec.Tolerations)
	}
}

func TestInstanceTypeRefLabelsWorkers(t *testing.T) {
	tk := task(2, 4)
	tk.Spec.InstanceTypeRef = testFlavorName
	round := Round{RunID: 1, Round: 1}

	rt := TrainingRuntime(tk, round, Options{})
	podMeta := rt.Spec.Template.Spec.ReplicatedJobs[0].Template.Spec.Template.ObjectMeta
	if rt.Labels[LabelInstanceType] != testFlavorName || podMeta.Labels[LabelInstanceType] != testFlavorName {
		t.Fatalf("labels = %v / %v", rt.Labels, podMeta.Labels)
	}

	// An explicit spec.instanceType still wins over the reference.
	tk.Spec.InstanceType = "gpu.h100.4x"
	rt = TrainingRuntime(tk, round, Options{})
	if rt.Labels[LabelInstanceType] != "gpu.h100.4x" {
		t.Fatalf("labels = %v", rt.Labels)
	}
}
