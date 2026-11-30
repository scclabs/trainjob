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
	"errors"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrl "sigs.k8s.io/controller-runtime/pkg/reconcile"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
	"github.com/scclabs/trainjob/pkg/benchmark"
)

func reconcileSuite(t *testing.T, r *BenchmarkSuiteReconciler, name string) {
	t.Helper()
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Namespace: testNamespace, Name: name}); err != nil {
		t.Fatalf("reconcile suite %s: %v", name, err)
	}
}

func getSuite(t *testing.T, c client.Client, name string) *trainjobv1alpha1.BenchmarkSuite {
	t.Helper()
	var s trainjobv1alpha1.BenchmarkSuite
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: name}, &s); err != nil {
		t.Fatalf("get suite: %v", err)
	}
	return &s
}

func setStepPhase(t *testing.T, c client.Client, taskName string, phase trainjobv1alpha1.TrainTaskPhase) {
	t.Helper()
	tk := getTask(t, c, taskName)
	tk.Status.Phase = phase
	if err := c.Status().Update(context.Background(), tk); err != nil {
		t.Fatalf("set phase %s on %s: %v", phase, taskName, err)
	}
}

func TestBenchmarkSuiteStepFailureStopsLadder(t *testing.T) {
	suite := &trainjobv1alpha1.BenchmarkSuite{
		ObjectMeta: metav1.ObjectMeta{Name: "fail-ladder", Namespace: testNamespace},
		Spec: trainjobv1alpha1.BenchmarkSuiteSpec{
			Image:        suiteImage,
			WorkerCounts: []int32{1, 4},
		},
	}
	r, c := newSuiteReconciler(t, nil, suite)
	reconcileSuite(t, r, "fail-ladder")

	step1 := benchmark.StepTaskName("fail-ladder", 1)
	step4 := benchmark.StepTaskName("fail-ladder", 4)
	setStepPhase(t, c, step1, trainjobv1alpha1.PhaseFailed)
	reconcileSuite(t, r, "fail-ladder")

	got := getSuite(t, c, "fail-ladder")
	if got.Status.Phase != trainjobv1alpha1.BenchmarkPhaseFailed {
		t.Fatalf("phase = %q, want Failed", got.Status.Phase)
	}
	if len(got.Status.Results) != 1 || got.Status.Results[0].Phase != trainjobv1alpha1.PhaseFailed ||
		got.Status.Results[0].Metric != nil {
		t.Fatalf("results = %+v, want one failed result without metric", got.Status.Results)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, condBenchmarkReady)
	if cond == nil || cond.Reason != "StepFailed" {
		t.Fatalf("Ready condition = %+v, want reason StepFailed", cond)
	}

	// A failed suite is terminal: the next reconcile must not start the 4-worker step.
	reconcileSuite(t, r, "fail-ladder")
	var child trainjobv1alpha1.TrainTask
	err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: step4}, &child)
	if err == nil {
		t.Fatalf("step %s was created after a failed step", step4)
	}
}

func TestBenchmarkSuiteMetricReadFailureStillSucceeds(t *testing.T) {
	tests := []struct {
		name   string
		reader PodLogReader
	}{
		{
			name: "log read error",
			reader: func(context.Context, string, string, string) (string, error) {
				return "", errors.New("pod logs unavailable")
			},
		},
		{
			name: "empty log output",
			reader: func(context.Context, string, string, string) (string, error) {
				return "", nil
			},
		},
		{
			name: "output without a metric line",
			reader: func(context.Context, string, string, string) (string, error) {
				return "starting warmup...\nno numbers here\n", nil
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			suite := &trainjobv1alpha1.BenchmarkSuite{
				ObjectMeta: metav1.ObjectMeta{Name: "metric-miss", Namespace: testNamespace},
				Spec: trainjobv1alpha1.BenchmarkSuiteSpec{
					Image:        suiteImage,
					WorkerCounts: []int32{2},
				},
			}
			r, c := newSuiteReconciler(t, nil, suite)
			r.LogReader = tt.reader

			step := benchmark.StepTaskName("metric-miss", 2)
			reconcileSuite(t, r, "metric-miss")
			// Give the step a rank-0 pod so the reader is actually consulted.
			tk := getTask(t, c, step)
			tk.Labels[render.TaskLabel] = step
			tk.Status.Phase = trainjobv1alpha1.PhaseSucceeded
			tk.Status.Workers = []trainjobv1alpha1.WorkerPod{{Name: step + "-node-0-0", WorkerIndex: 0}}
			if err := c.Status().Update(context.Background(), tk); err != nil {
				t.Fatalf("update step status: %v", err)
			}
			reconcileSuite(t, r, "metric-miss")

			got := getSuite(t, c, "metric-miss")
			if got.Status.Phase != trainjobv1alpha1.BenchmarkPhaseSucceeded {
				t.Fatalf("phase = %q, want Succeeded despite metric miss", got.Status.Phase)
			}
			if len(got.Status.Results) != 1 || got.Status.Results[0].Metric != nil {
				t.Fatalf("results = %+v, want one result with nil metric", got.Status.Results)
			}
			if got.Status.BestMetric != nil {
				t.Fatalf("bestMetric = %+v, want nil", got.Status.BestMetric)
			}
		})
	}
}

func TestBenchmarkSuiteSuspendPausesAndResumesStep(t *testing.T) {
	suite := &trainjobv1alpha1.BenchmarkSuite{
		ObjectMeta: metav1.ObjectMeta{Name: "pause-ladder", Namespace: testNamespace},
		Spec: trainjobv1alpha1.BenchmarkSuiteSpec{
			Image:        suiteImage,
			WorkerCounts: []int32{1, 4},
		},
	}
	r, c := newSuiteReconciler(t, nil, suite)
	ctx := context.Background()
	step1 := benchmark.StepTaskName("pause-ladder", 1)

	reconcileSuite(t, r, "pause-ladder")
	if child := getTask(t, c, step1); child.Spec.Suspend {
		t.Fatalf("step created already suspended: %+v", child.Spec)
	}

	// Suspend the suite: the active step must be paused and the phase reported as Suspended.
	s := getSuite(t, c, "pause-ladder")
	s.Spec.Suspend = true
	if err := c.Update(ctx, s); err != nil {
		t.Fatalf("suspend suite: %v", err)
	}
	reconcileSuite(t, r, "pause-ladder")

	paused := getTask(t, c, step1)
	if !paused.Spec.Suspend || paused.Spec.DesiredState != trainjobv1alpha1.DesiredStateStopped {
		t.Fatalf("active step not paused: %+v", paused.Spec)
	}
	got := getSuite(t, c, "pause-ladder")
	if got.Status.Phase != trainjobv1alpha1.BenchmarkPhaseSuspended {
		t.Fatalf("phase = %q, want Suspended", got.Status.Phase)
	}
	if cond := meta.FindStatusCondition(got.Status.Conditions, condBenchmarkReady); cond == nil || cond.Reason != "Suspended" {
		t.Fatalf("Ready condition = %+v, want reason Suspended", cond)
	}

	// Simulate the TrainTask controller acknowledging the stop, then resume the suite.
	setStepPhase(t, c, step1, trainjobv1alpha1.PhaseStopped)
	s = getSuite(t, c, "pause-ladder")
	s.Spec.Suspend = false
	if err := c.Update(ctx, s); err != nil {
		t.Fatalf("resume suite: %v", err)
	}
	reconcileSuite(t, r, "pause-ladder")

	resumed := getTask(t, c, step1)
	if resumed.Spec.Suspend || resumed.Spec.DesiredState != trainjobv1alpha1.DesiredStateRunning {
		t.Fatalf("step not resumed: %+v", resumed.Spec)
	}
	if got := getSuite(t, c, "pause-ladder"); got.Status.Phase != trainjobv1alpha1.BenchmarkPhaseRunning {
		t.Fatalf("phase after resume = %q, want Running", got.Status.Phase)
	}
}

func TestBenchmarkSuiteSuspendedWithoutStepsIsQuiet(t *testing.T) {
	suite := &trainjobv1alpha1.BenchmarkSuite{
		ObjectMeta: metav1.ObjectMeta{Name: "idle-suspended", Namespace: testNamespace},
		Spec: trainjobv1alpha1.BenchmarkSuiteSpec{
			Image:        suiteImage,
			WorkerCounts: []int32{1},
			Suspend:      true,
		},
	}
	r, c := newSuiteReconciler(t, nil, suite)
	reconcileSuite(t, r, "idle-suspended")

	if got := getSuite(t, c, "idle-suspended"); got.Status.Phase != trainjobv1alpha1.BenchmarkPhaseSuspended {
		t.Fatalf("phase = %q, want Suspended", got.Status.Phase)
	}
	if n := len(listGroupTasks(t, c)); n != 0 {
		t.Fatalf("suspended suite created %d tasks, want 0", n)
	}
}

func TestBenchmarkSuiteEmptyWorkerCountsFails(t *testing.T) {
	suite := &trainjobv1alpha1.BenchmarkSuite{
		ObjectMeta: metav1.ObjectMeta{Name: "no-counts", Namespace: testNamespace},
		Spec:       trainjobv1alpha1.BenchmarkSuiteSpec{Image: suiteImage},
	}
	r, c := newSuiteReconciler(t, nil, suite)
	reconcileSuite(t, r, "no-counts")

	got := getSuite(t, c, "no-counts")
	if got.Status.Phase != trainjobv1alpha1.BenchmarkPhaseFailed {
		t.Fatalf("phase = %q, want Failed", got.Status.Phase)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, condBenchmarkReady)
	if cond == nil || cond.Reason != "InvalidSpec" {
		t.Fatalf("Ready condition = %+v, want reason InvalidSpec", cond)
	}
	if n := len(listGroupTasks(t, c)); n != 0 {
		t.Fatalf("invalid suite created %d tasks, want 0", n)
	}
}
