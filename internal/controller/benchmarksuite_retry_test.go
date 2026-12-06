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

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/pkg/benchmark"
)

const retriedAnnotation = "retry-test/old-object"

// markOld tags a step so a delete-and-recreate is observable after resume.
func markOld(t *testing.T, c client.Client, taskName string) {
	t.Helper()
	tk := getTask(t, c, taskName)
	if tk.Annotations == nil {
		tk.Annotations = map[string]string{}
	}
	tk.Annotations[retriedAnnotation] = "true"
	if err := c.Update(context.Background(), tk); err != nil {
		t.Fatalf("annotate step %s: %v", taskName, err)
	}
}

func setSuiteSuspend(t *testing.T, c client.Client, name string, suspend bool) {
	t.Helper()
	s := getSuite(t, c, name)
	s.Spec.Suspend = suspend
	if err := c.Update(context.Background(), s); err != nil {
		t.Fatalf("set suspend=%v: %v", suspend, err)
	}
}

func TestBenchmarkSuiteRetriesFailedStepOnResume(t *testing.T) {
	const name = "retry-single"
	suite := &trainjobv1alpha1.BenchmarkSuite{
		Name: name, Namespace: testNamespace,
		Spec: trainjobv1alpha1.BenchmarkSuiteSpec{
			Template:     trainjobv1alpha1.TrainTaskSpec{Image: suiteImage},
			WorkerCounts: []int32{1},
		},
	}
	r, c := newSuiteReconciler(t, nil, suite)
	step1 := benchmark.StepTaskName(name, 1)

	reconcileSuite(t, r, name)
	setStepPhase(t, c, step1, trainjobv1alpha1.PhaseFailed)
	reconcileSuite(t, r, name)

	got := getSuite(t, c, name)
	if got.Status.Phase != trainjobv1alpha1.BenchmarkPhaseFailed {
		t.Fatalf("phase after failure = %q, want Failed", got.Status.Phase)
	}
	markOld(t, c, step1)

	// Suspend, then resume: the failed rung must be retried, not skipped.
	setSuiteSuspend(t, c, name, true)
	reconcileSuite(t, r, name)
	setSuiteSuspend(t, c, name, false)
	reconcileSuite(t, r, name)

	// First resume reconcile deletes the stale task and requeues; the next
	// reconcile rebuilds it.
	reconcileSuite(t, r, name)

	if got := getSuite(t, c, name); got.Status.Phase != trainjobv1alpha1.BenchmarkPhaseRunning {
		t.Fatalf("phase after retry restart = %q, want Running", got.Status.Phase)
	}
	fresh := getTask(t, c, step1)
	if _, old := fresh.Annotations[retriedAnnotation]; old {
		t.Fatalf("step %s was not rebuilt: old annotations %+v", step1, fresh.Annotations)
	}
	if fresh.Status.Phase.IsTerminal() {
		t.Fatalf("rebuilt step %s is terminal: %q", step1, fresh.Status.Phase)
	}

	// A successful retry completes the suite with a single succeeded result.
	setStepPhase(t, c, step1, trainjobv1alpha1.PhaseSucceeded)
	reconcileSuite(t, r, name)

	got = getSuite(t, c, name)
	if got.Status.Phase != trainjobv1alpha1.BenchmarkPhaseSucceeded {
		t.Fatalf("phase after success = %q, want Succeeded", got.Status.Phase)
	}
	if len(got.Status.Results) != 1 || got.Status.Results[0].Phase != trainjobv1alpha1.PhaseSucceeded {
		t.Fatalf("results = %+v, want one succeeded result", got.Status.Results)
	}
	if got.Status.Results[0].Workers != 1 {
		t.Fatalf("results workers = %d, want 1", got.Status.Results[0].Workers)
	}
}

func TestBenchmarkSuiteRetriesFailedRungInPlace(t *testing.T) {
	const name = "retry-ladder"
	suite := &trainjobv1alpha1.BenchmarkSuite{
		Name: name, Namespace: testNamespace,
		Spec: trainjobv1alpha1.BenchmarkSuiteSpec{
			Template:     trainjobv1alpha1.TrainTaskSpec{Image: suiteImage},
			WorkerCounts: []int32{1, 4},
		},
	}
	r, c := newSuiteReconciler(t, nil, suite)
	step1 := benchmark.StepTaskName(name, 1)
	step4 := benchmark.StepTaskName(name, 4)

	reconcileSuite(t, r, name)
	setStepPhase(t, c, step1, trainjobv1alpha1.PhaseSucceeded)
	reconcileSuite(t, r, name) // records w1 and requeues
	reconcileSuite(t, r, name) // creates w4

	setStepPhase(t, c, step4, trainjobv1alpha1.PhaseFailed)
	reconcileSuite(t, r, name)
	if got := getSuite(t, c, name); got.Status.Phase != trainjobv1alpha1.BenchmarkPhaseFailed {
		t.Fatalf("phase after failure = %q, want Failed", got.Status.Phase)
	}
	markOld(t, c, step4)

	setSuiteSuspend(t, c, name, true)
	reconcileSuite(t, r, name)
	setSuiteSuspend(t, c, name, false)
	reconcileSuite(t, r, name)
	reconcileSuite(t, r, name)

	if got := getSuite(t, c, name); got.Status.Phase != trainjobv1alpha1.BenchmarkPhaseRunning {
		t.Fatalf("phase after retry restart = %q, want Running", got.Status.Phase)
	}
	fresh := getTask(t, c, step4)
	if _, old := fresh.Annotations[retriedAnnotation]; old {
		t.Fatalf("step %s was not rebuilt: old annotations %+v", step4, fresh.Annotations)
	}

	setStepPhase(t, c, step4, trainjobv1alpha1.PhaseSucceeded)
	reconcileSuite(t, r, name)

	got := getSuite(t, c, name)
	if got.Status.Phase != trainjobv1alpha1.BenchmarkPhaseSucceeded {
		t.Fatalf("phase after success = %q, want Succeeded", got.Status.Phase)
	}
	if len(got.Status.Results) != 2 {
		t.Fatalf("results = %+v, want exactly two rungs", got.Status.Results)
	}
	if got.Status.Results[0].Workers != 1 || got.Status.Results[0].Phase != trainjobv1alpha1.PhaseSucceeded ||
		got.Status.Results[1].Workers != 4 || got.Status.Results[1].Phase != trainjobv1alpha1.PhaseSucceeded {
		t.Fatalf("results = %+v, want [1(Succeeded), 4(Succeeded)]", got.Status.Results)
	}
}
