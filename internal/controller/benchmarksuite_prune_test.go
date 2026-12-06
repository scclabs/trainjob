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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
	"github.com/scclabs/trainjob/pkg/benchmark"
)

func setStepSucceeded(t *testing.T, c client.Client, taskName, podName string) {
	t.Helper()
	tk := getTask(t, c, taskName)
	tk.Labels[render.TaskLabel] = taskName
	tk.Status.Phase = trainjobv1alpha1.PhaseSucceeded
	tk.Status.Workers = []trainjobv1alpha1.WorkerPod{{Name: podName, WorkerIndex: 0}}
	if err := c.Status().Update(context.Background(), tk); err != nil {
		t.Fatalf("mark %s succeeded: %v", taskName, err)
	}
}

func expectTaskGone(t *testing.T, c client.Client, taskName string) {
	t.Helper()
	var tk trainjobv1alpha1.TrainTask
	err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: taskName}, &tk)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("stale step task %s still exists (err=%v)", taskName, err)
	}
}

func TestBenchmarkSuitePrunesStepsOutsideWorkerCounts(t *testing.T) {
	const name = "prune-running"
	suite := &trainjobv1alpha1.BenchmarkSuite{
		Name: name, Namespace: testNamespace,
		Spec: trainjobv1alpha1.BenchmarkSuiteSpec{
			Template:     trainjobv1alpha1.TrainTaskSpec{Image: suiteImage},
			WorkerCounts: []int32{1, 2, 4},
		},
	}
	step1 := benchmark.StepTaskName(name, 1)
	step2 := benchmark.StepTaskName(name, 2)
	step4 := benchmark.StepTaskName(name, 4)
	pod1 := step1 + "-node-0-0"
	pod2 := step2 + "-node-0-0"
	logs := map[string]string{
		pod1: "# Avg bus bandwidth    : 100.00 OK\n",
		pod2: "# Avg bus bandwidth    : 360.00 OK\n",
	}
	r, c := newSuiteReconciler(t, logs, suite)
	ctx := context.Background()

	// A same-named suite from an earlier incarnation still owns its own child.
	foreign := &trainjobv1alpha1.TrainTask{
		Name:      name + "-old-w9",
		Namespace: testNamespace,
		Labels:    map[string]string{BenchmarkSuiteLabel: name},
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: trainjobv1alpha1.GroupVersion.String(),
			Kind:       "BenchmarkSuite",
			Name:       name,
			UID:        "old-suite-uid",
		}},
		Spec: trainjobv1alpha1.TrainTaskSpec{Image: suiteImage},
	}
	if err := c.Create(ctx, foreign); err != nil {
		t.Fatalf("create foreign child: %v", err)
	}

	reconcileSuite(t, r, name)
	setStepSucceeded(t, c, step1, pod1)
	reconcileSuite(t, r, name) // records w1 and requeues
	reconcileSuite(t, r, name) // creates w2
	setStepSucceeded(t, c, step2, pod2)
	reconcileSuite(t, r, name) // records w2 and requeues
	reconcileSuite(t, r, name) // creates w4, suite stays Running

	if before := getSuite(t, c, name); before.Status.BestMetric == nil || before.Status.BestMetric.Workers != 2 {
		t.Fatalf("precondition: bestMetric = %+v, want workers 2", before.Status.BestMetric)
	}
	if tk := getTask(t, c, step4); tk.Status.Phase.IsTerminal() {
		t.Fatalf("precondition: step %s unexpectedly terminal", step4)
	}

	// Shrink the ladder below the recorded rung.
	s := getSuite(t, c, name)
	s.Spec.WorkerCounts = []int32{1}
	if err := c.Update(ctx, s); err != nil {
		t.Fatalf("shrink workerCounts: %v", err)
	}
	reconcileSuite(t, r, name)

	expectTaskGone(t, c, step2)
	expectTaskGone(t, c, step4)

	got := getSuite(t, c, name)
	if len(got.Status.Results) != 1 || got.Status.Results[0].Workers != 1 {
		t.Fatalf("results = %+v, want only the workers=1 rung", got.Status.Results)
	}
	if got.Status.BestMetric == nil || got.Status.BestMetric.Workers != 1 || got.Status.BestMetric.TaskName != step1 {
		t.Fatalf("bestMetric = %+v, want workers=1 rung %s", got.Status.BestMetric, step1)
	}
	if got.Status.Phase != trainjobv1alpha1.BenchmarkPhaseSucceeded {
		t.Fatalf("phase = %q, want Succeeded for the shrunk ladder", got.Status.Phase)
	}
	if tk := getTask(t, c, step1); tk.Status.Phase != trainjobv1alpha1.PhaseSucceeded {
		t.Fatalf("retained rung %s was disturbed: %+v", step1, tk.Status.Phase)
	}
	// The foreign child is labelled as ours but controlled by another UID.
	_ = getTask(t, c, foreign.Name)
	if tk := getTask(t, c, foreign.Name); tk.Status.Phase.IsTerminal() {
		t.Fatalf("foreign child %s was disturbed", foreign.Name)
	}
}

func TestBenchmarkSuitePrunesStaleStepsAfterSuccess(t *testing.T) {
	const name = "prune-succeeded"
	suite := &trainjobv1alpha1.BenchmarkSuite{
		Name: name, Namespace: testNamespace,
		Spec: trainjobv1alpha1.BenchmarkSuiteSpec{
			Template:     trainjobv1alpha1.TrainTaskSpec{Image: suiteImage},
			WorkerCounts: []int32{1, 2},
		},
	}
	step1 := benchmark.StepTaskName(name, 1)
	step2 := benchmark.StepTaskName(name, 2)
	r, c := newSuiteReconciler(t, nil, suite)
	ctx := context.Background()

	reconcileSuite(t, r, name)
	setStepSucceeded(t, c, step1, step1+"-node-0-0")
	reconcileSuite(t, r, name) // records w1 and requeues
	reconcileSuite(t, r, name) // creates w2
	setStepSucceeded(t, c, step2, step2+"-node-0-0")
	reconcileSuite(t, r, name) // records w2 and completes the suite

	if s := getSuite(t, c, name); s.Status.Phase != trainjobv1alpha1.BenchmarkPhaseSucceeded {
		t.Fatalf("precondition: phase = %q, want Succeeded", s.Status.Phase)
	}

	// Shrinking a succeeded suite must still prune the dropped rung and persist it.
	s := getSuite(t, c, name)
	s.Spec.WorkerCounts = []int32{1}
	if err := c.Update(ctx, s); err != nil {
		t.Fatalf("shrink workerCounts: %v", err)
	}
	reconcileSuite(t, r, name)

	expectTaskGone(t, c, step2)
	got := getSuite(t, c, name)
	if len(got.Status.Results) != 1 || got.Status.Results[0].Workers != 1 {
		t.Fatalf("results = %+v, want only the workers=1 rung", got.Status.Results)
	}
	if got.Status.Phase != trainjobv1alpha1.BenchmarkPhaseSucceeded {
		t.Fatalf("phase = %q, want Succeeded", got.Status.Phase)
	}
}
