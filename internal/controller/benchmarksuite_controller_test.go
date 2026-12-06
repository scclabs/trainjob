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

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	ctrl "sigs.k8s.io/controller-runtime/pkg/reconcile"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
	"github.com/scclabs/trainjob/pkg/benchmark"
)

const suiteImage = "ghcr.io/scclabs/nccl-bench:v1"

func newSuiteReconciler(
	t *testing.T,
	logs map[string]string,
	objs ...client.Object,
) (*BenchmarkSuiteReconciler, client.Client) {
	t.Helper()
	s := testScheme(t)
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&trainjobv1alpha1.BenchmarkSuite{}, &trainjobv1alpha1.TrainTask{}).
		WithObjects(objs...).
		Build()
	r := &BenchmarkSuiteReconciler{
		Client: c,
		Scheme: s,
		LogReader: func(_ context.Context, _ string, podName, _ string) (string, error) {
			return logs[podName], nil
		},
	}
	return r, c
}

func TestBenchmarkSuiteLadderAndScalingEfficiency(t *testing.T) {
	const (
		suiteName    = "nccl-ladder"
		instanceType = "gpu.h100.8x"
	)
	suite := &trainjobv1alpha1.BenchmarkSuite{
		Name:      suiteName,
		Namespace: testNamespace,
		Labels:    map[string]string{"workspace.scclabs.dev/name": "ws-bench"},
		Spec: trainjobv1alpha1.BenchmarkSuiteSpec{
			Template: trainjobv1alpha1.TrainTaskSpec{
				Image:           suiteImage,
				InstanceTypeRef: instanceType,
			},
			WorkerCounts: []int32{4, 1},
		},
	}

	step1 := benchmark.StepTaskName(suiteName, 1)
	step4 := benchmark.StepTaskName(suiteName, 4)
	pod1 := workerPod(step1, 1, "gn-1")
	pod4 := workerPod(step4, 1, "gn-4")
	logs := map[string]string{
		pod1.Name: "# Avg bus bandwidth    : 100.00 OK\n",
		pod4.Name: "# Avg bus bandwidth    : 360.00 OK\n",
	}

	r, c := newSuiteReconciler(t, logs, suite, pod1, pod4)
	ctx := context.Background()
	req := ctrl.Request{Namespace: testNamespace, Name: suiteName}

	// Reconcile 1 starts the smallest worker count first (1 worker).
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile step 1 create: %v", err)
	}
	t1 := getTask(t, c, step1)
	if t1.Spec.Workers != 1 || t1.Spec.InstanceTypeRef != instanceType {
		t.Fatalf("step 1 task unexpected: %+v", t1.Spec)
	}
	t1.Labels[render.TaskLabel] = step1
	t1.Status.Phase = trainjobv1alpha1.PhaseSucceeded
	t1.Status.Workers = []trainjobv1alpha1.WorkerPod{{Name: pod1.Name, WorkerIndex: 0}}
	if err := c.Status().Update(ctx, t1); err != nil {
		t.Fatalf("update step 1 status: %v", err)
	}

	// Reconcile 2 records step 1 and requeues for step 4.
	if res, err := r.Reconcile(ctx, req); err != nil || res.RequeueAfter <= 0 {
		t.Fatalf("reconcile step 1 done: res=%+v err=%v", res, err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile step 4 create: %v", err)
	}

	t4 := getTask(t, c, step4)
	t4.Status.Phase = trainjobv1alpha1.PhaseSucceeded
	t4.Status.Workers = []trainjobv1alpha1.WorkerPod{{Name: pod4.Name, WorkerIndex: 0}}
	if err := c.Status().Update(ctx, t4); err != nil {
		t.Fatalf("update step 4 status: %v", err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile step 4 done: %v", err)
	}

	var finalSuite trainjobv1alpha1.BenchmarkSuite
	if err := c.Get(ctx, req.NamespacedName, &finalSuite); err != nil {
		t.Fatalf("get suite: %v", err)
	}
	if finalSuite.Status.Phase != trainjobv1alpha1.BenchmarkPhaseSucceeded {
		t.Fatalf("phase = %q, want Succeeded", finalSuite.Status.Phase)
	}
	if len(finalSuite.Status.Results) != 2 {
		t.Fatalf("results len = %d, want 2", len(finalSuite.Status.Results))
	}
	if finalSuite.Status.Results[1].ScalingEfficiencyPercent != "90.00" {
		t.Fatalf("scaling efficiency = %q, want 90.00",
			finalSuite.Status.Results[1].ScalingEfficiencyPercent)
	}
	if finalSuite.Status.BestMetric == nil || finalSuite.Status.BestMetric.Metric.Value != "360" {
		t.Fatalf("bestMetric = %+v, want 360", finalSuite.Status.BestMetric)
	}
}

func TestBenchmarkSuiteChildTasksCarryInstanceTypeRef(t *testing.T) {
	const (
		suiteName    = "nccl-ref"
		instanceType = "gpu.h100.8x"
	)
	suite := &trainjobv1alpha1.BenchmarkSuite{
		Name:      suiteName,
		Namespace: testNamespace,
		Spec: trainjobv1alpha1.BenchmarkSuiteSpec{
			Template: trainjobv1alpha1.TrainTaskSpec{
				Image:           suiteImage,
				InstanceTypeRef: instanceType,
			},
			WorkerCounts: []int32{1},
		},
	}

	r, c := newSuiteReconciler(t, nil, suite)
	ctx := context.Background()
	req := ctrl.Request{Namespace: testNamespace, Name: suiteName}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile create: %v", err)
	}

	task := getTask(t, c, benchmark.StepTaskName(suiteName, 1))
	if task.Spec.InstanceTypeRef != instanceType {
		t.Fatalf("child instanceTypeRef = %q, want %q", task.Spec.InstanceTypeRef, instanceType)
	}
}
