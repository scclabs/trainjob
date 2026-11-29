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

	trainpilotv1alpha1 "github.com/wutz/trainpilot/api/v1alpha1"
)

const sweepImage = "pytorch/pytorch:2.4.0"

func newGroupReconciler(t *testing.T, objs ...client.Object) (*TrainTaskGroupReconciler, client.Client) {
	t.Helper()
	s := testScheme(t)
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&trainpilotv1alpha1.TrainTaskGroup{}, &trainpilotv1alpha1.TrainTask{}).
		WithObjects(objs...).
		Build()
	return &TrainTaskGroupReconciler{Client: c, Scheme: s}, c
}

func TestTrainTaskGroupMaxParallelismAndSuspend(t *testing.T) {
	maxParallel := int32(2)
	const (
		grpName      = "grid-exp"
		instanceType = "gpu.h100.8x"
	)
	grp := &trainpilotv1alpha1.TrainTaskGroup{
		Name:      grpName,
		Namespace: testNamespace,
		Labels:    map[string]string{"workspace.wutz.dev/name": "ws-alpha"},
		Spec: trainpilotv1alpha1.TrainTaskGroupSpec{
			MaxParallelism: &maxParallel,
			Template: trainpilotv1alpha1.TrainTaskSpec{
				Image:        sweepImage,
				Command:      []string{"python train.py"},
				InstanceType: instanceType,
			},
			Sweep: &trainpilotv1alpha1.TrainSweepSpec{
				Strategy: trainpilotv1alpha1.SweepStrategyGrid,
				EnvKeys:  []string{"LR"},
				Values:   map[string][]string{"LR": {"1e-4", "3e-4", "1e-3"}},
			},
		},
	}

	r, c := newGroupReconciler(t, grp)
	ctx := context.Background()
	req := ctrl.Request{Namespace: testNamespace, Name: grpName}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}

	var tasks trainpilotv1alpha1.TrainTaskList
	if err := c.List(ctx, &tasks, client.InNamespace(testNamespace)); err != nil {
		t.Fatalf("list tasks: %v", err)
	}
	if len(tasks.Items) != 3 {
		t.Fatalf("created %d TrainTasks, want 3", len(tasks.Items))
	}
	var runningCount, stoppedCount int
	for i := range tasks.Items {
		tk := &tasks.Items[i]
		if tk.Labels["workspace.wutz.dev/name"] != "ws-alpha" {
			t.Fatalf("child missing workspace label: %+v", tk.Labels)
		}
		if tk.Spec.DesiredState == trainpilotv1alpha1.DesiredStateRunning {
			runningCount++
		} else {
			stoppedCount++
		}
	}
	if runningCount != 2 || stoppedCount != 1 {
		t.Fatalf("running=%d stopped=%d, want 2/1 with maxParallelism=2", runningCount, stoppedCount)
	}

	// Mark the first trial Succeeded and verify the third trial is promoted to Running.
	tasks.Items[0].Status.Phase = trainpilotv1alpha1.PhaseSucceeded
	if err := c.Status().Update(ctx, &tasks.Items[0]); err != nil {
		t.Fatalf("update status: %v", err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile 2: %v", err)
	}
	if err := c.List(ctx, &tasks, client.InNamespace(testNamespace)); err != nil {
		t.Fatalf("list tasks 2: %v", err)
	}
	for i := range tasks.Items {
		if tasks.Items[i].Spec.DesiredState != trainpilotv1alpha1.DesiredStateRunning {
			t.Fatalf("expected task %s to be promoted to Running", tasks.Items[i].Name)
		}
	}

	// Suspend pauses active children and reports Suspended phase.
	var latest trainpilotv1alpha1.TrainTaskGroup
	if err := c.Get(ctx, req.NamespacedName, &latest); err != nil {
		t.Fatalf("get group: %v", err)
	}
	latest.Spec.Suspend = true
	if err := c.Update(ctx, &latest); err != nil {
		t.Fatalf("suspend update: %v", err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile suspend: %v", err)
	}
	if err := c.Get(ctx, req.NamespacedName, &latest); err != nil {
		t.Fatalf("get group after suspend: %v", err)
	}
	if latest.Status.Phase != trainpilotv1alpha1.GroupPhaseSuspended {
		t.Fatalf("phase = %q, want Suspended", latest.Status.Phase)
	}
}
