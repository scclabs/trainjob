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
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

// drainEvents returns every event recorded so far without blocking.
func drainEvents(rec *events.FakeRecorder) []string {
	var out []string
	for {
		select {
		case e := <-rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

// countEvents counts recorded events whose reason token equals reason.
func countEvents(evts []string, reason string) int {
	n := 0
	for _, e := range evts {
		if strings.Contains(e, " "+reason+" ") {
			n++
		}
	}
	return n
}

// A freshly created, suspended round seen while the task is still Recovering
// (the status write of the previous reconcile was lost) must queue, not be
// classified as preempted.
func TestSuspendedRoundWhileRecoveringQueuesWithoutPreemption(t *testing.T) {
	tk := task("recover-suspended", 1, 0)
	tk.Spec.RunID = 1
	tk.Status.RunID = 1
	tk.Status.Phase = trainjobv1alpha1.PhaseRecovering
	tk.Status.Round = 2
	tk.Status.RestartCount = 1
	tk.Status.StartedRound = 1
	tj := &trainerv1alpha1.TrainJob{
		Name:      render.Names(tk.Name, render.Round{RunID: 1, Round: 2}),
		Namespace: tk.Namespace,
		Spec:      trainerv1alpha1.TrainJobSpec{Suspend: new(true)},
	}
	r, c := newReconciler(t, tk, tj)
	rec := events.NewFakeRecorder(16)
	r.Recorder = rec

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if got.Status.Phase != trainjobv1alpha1.PhaseQueued {
		t.Fatalf("phase = %q, want Queued", got.Status.Phase)
	}
	if got.Status.PreemptionCount != 0 || got.Status.RestartCount != 1 {
		t.Fatalf("preemptionCount=%d restartCount=%d, want 0/1",
			got.Status.PreemptionCount, got.Status.RestartCount)
	}
	if n := countEvents(drainEvents(rec), "Preempted"); n != 0 {
		t.Fatalf("Preempted events = %d, want 0", n)
	}
}

// A failed round whose status write conflicts must not delete its TrainJob or
// emit events. The next reconcile persists and settles the round exactly once.
func TestFailedRoundStatusConflictDoesNotSettleTwice(t *testing.T) {
	tk := task("conflict-round", 1, 0)
	tk.Spec.RunID = 1
	tk.Status.RunID = 1
	tk.Status.Phase = trainjobv1alpha1.PhaseRunning
	tk.Status.Round = 2
	tk.Status.StartedRound = 2
	pod := workerPod(tk.Name, 2, "gn-a")
	pod.Status = corev1.PodStatus{
		Phase: corev1.PodRunning,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  render.NodeContainerName,
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}},
		}},
	}
	tj := &trainerv1alpha1.TrainJob{
		Name:      render.Names(tk.Name, render.Round{RunID: 1, Round: 2}),
		Namespace: tk.Namespace,
	}

	s := testScheme(t)
	conflicted := false
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&trainjobv1alpha1.TrainTask{}).
		WithObjects(tk, pod, tj).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if _, ok := obj.(*trainjobv1alpha1.TrainTask); ok && !conflicted {
					conflicted = true
					return apierrors.NewConflict(
						schema.GroupResource{Group: trainjobv1alpha1.GroupVersion.Group, Resource: "traintasks"},
						obj.GetName(), errors.New("injected conflict"))
				}
				return cl.SubResource(sub).Update(ctx, obj, opts...)
			},
		}).
		Build()
	r, _ := newReconciler(t)
	r.Client = c
	r.Scheme = s
	rec := events.NewFakeRecorder(16)
	r.Recorder = rec
	tjKey := types.NamespacedName{Namespace: tk.Namespace, Name: tj.Name}

	// Reconcile 1: the status write conflicts, so the round must stay intact.
	reconcileOnce(t, r, tk.Name)
	if !conflicted {
		t.Fatal("expected the injected conflict to be hit")
	}
	var still trainerv1alpha1.TrainJob
	if err := c.Get(context.Background(), tjKey, &still); err != nil {
		t.Fatalf("TrainJob must still exist after a lost status write: %v", err)
	}
	if n := countEvents(drainEvents(rec), "RoundFailed"); n != 0 {
		t.Fatalf("RoundFailed events after lost status write = %d, want 0", n)
	}

	// Reconcile 2: the outcome is persisted and the round is settled once.
	reconcileOnce(t, r, tk.Name)
	got := getTask(t, c, tk.Name)
	if got.Status.RestartCount != 1 || got.Status.PreemptionCount != 0 {
		t.Fatalf("restartCount=%d preemptionCount=%d, want 1/0",
			got.Status.RestartCount, got.Status.PreemptionCount)
	}
	if got.Status.Phase != trainjobv1alpha1.PhaseRecovering || got.Status.Reason != trainjobv1alpha1.ReasonExitCode {
		t.Fatalf("phase=%q reason=%q, want Recovering/ExitCode", got.Status.Phase, got.Status.Reason)
	}
	if err := c.Get(context.Background(), tjKey, &still); !apierrors.IsNotFound(err) {
		t.Fatalf("TrainJob should be deleted after the outcome is persisted, err=%v", err)
	}
	if n := countEvents(drainEvents(rec), "RoundFailed"); n != 1 {
		t.Fatalf("RoundFailed events = %d, want 1", n)
	}
}
