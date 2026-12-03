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

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrl "sigs.k8s.io/controller-runtime/pkg/reconcile"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/pkg/sweep"
)

func reconcileGroup(t *testing.T, r *TrainTaskGroupReconciler, name string) {
	t.Helper()
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Namespace: testNamespace, Name: name}); err != nil {
		t.Fatalf("reconcile group %s: %v", name, err)
	}
}

func getGroup(t *testing.T, c client.Client, name string) *trainjobv1alpha1.TrainTaskGroup {
	t.Helper()
	var g trainjobv1alpha1.TrainTaskGroup
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: testNamespace, Name: name}, &g); err != nil {
		t.Fatalf("get group: %v", err)
	}
	return &g
}

func listGroupTasks(t *testing.T, c client.Client) []trainjobv1alpha1.TrainTask {
	t.Helper()
	var list trainjobv1alpha1.TrainTaskList
	if err := c.List(context.Background(), &list, client.InNamespace(testNamespace)); err != nil {
		t.Fatalf("list tasks: %v", err)
	}
	return list.Items
}

func TestTrainTaskGroupExplicitMembers(t *testing.T) {
	grp := &trainjobv1alpha1.TrainTaskGroup{
		ObjectMeta: metaObj("members-grp"),
		Spec: trainjobv1alpha1.TrainTaskGroupSpec{
			Template: trainjobv1alpha1.TrainTaskSpec{
				Image:           sweepImage,
				Command:         []string{testTrainCommand},
				InstanceTypeRef: testInstanceType,
			},
			Members: []trainjobv1alpha1.TrainTaskGroupMember{
				{Name: "baseline", Spec: trainjobv1alpha1.TrainTaskSpec{Command: []string{"python train.py --arch base"}}},
				{Name: "large", Spec: trainjobv1alpha1.TrainTaskSpec{Image: "pytorch/pytorch:2.5.0", Command: []string{"python train.py --arch large"}}},
			},
		},
	}
	r, c := newGroupReconciler(t, grp)
	reconcileGroup(t, r, "members-grp")

	tasks := listGroupTasks(t, c)
	if len(tasks) != 2 {
		t.Fatalf("created %d TrainTasks, want 2", len(tasks))
	}
	byName := map[string]trainjobv1alpha1.TrainTask{}
	for _, tk := range tasks {
		byName[tk.Name] = tk
	}
	baseline, ok := byName[sweep.MemberName("members-grp", "baseline")]
	if !ok {
		t.Fatalf("missing child for member baseline, have %v", byName)
	}
	if baseline.Spec.Image != sweepImage || baseline.Spec.InstanceTypeRef != testInstanceType {
		t.Fatalf("baseline did not inherit template: %+v", baseline.Spec)
	}
	if baseline.Spec.Command[0] != "python train.py --arch base" {
		t.Fatalf("baseline command = %v, want member override", baseline.Spec.Command)
	}
	large, ok := byName[sweep.MemberName("members-grp", "large")]
	if !ok {
		t.Fatalf("missing child for member large")
	}
	if large.Spec.Image != "pytorch/pytorch:2.5.0" {
		t.Fatalf("large image = %q, want member override", large.Spec.Image)
	}
	if baseline.Labels[GroupLabel] != "members-grp" {
		t.Fatalf("child missing group label: %+v", baseline.Labels)
	}
	if !metav1IsControlledBy(&baseline, grp) {
		t.Fatalf("child %s has no controller reference to group", baseline.Name)
	}

	g := getGroup(t, c, "members-grp")
	if g.Status.TotalTasks != 2 || g.Status.QueuedTasks != 2 || g.Status.Phase != trainjobv1alpha1.GroupPhasePending {
		t.Fatalf("status = %+v, want total=2 queued=2 phase=Pending", g.Status)
	}
}

func TestTrainTaskGroupInvalidSpecFailsWithoutChildren(t *testing.T) {
	validTemplate := trainjobv1alpha1.TrainTaskSpec{Image: sweepImage, Command: []string{testTrainCommand}}
	tests := []struct {
		name string
		spec trainjobv1alpha1.TrainTaskGroupSpec
	}{
		{
			name: "neither members nor sweep",
			spec: trainjobv1alpha1.TrainTaskGroupSpec{Template: validTemplate},
		},
		{
			name: "members and sweep both set",
			spec: trainjobv1alpha1.TrainTaskGroupSpec{
				Template: validTemplate,
				Members:  []trainjobv1alpha1.TrainTaskGroupMember{{Name: "a", Spec: validTemplate}},
				Sweep: &trainjobv1alpha1.TrainSweepSpec{
					EnvKeys: []string{"LR"}, Values: map[string][]string{"LR": {testLR1e4}},
				},
			},
		},
		{
			name: "duplicate member names",
			spec: trainjobv1alpha1.TrainTaskGroupSpec{
				Template: validTemplate,
				Members: []trainjobv1alpha1.TrainTaskGroupMember{
					{Name: "dup", Spec: validTemplate},
					{Name: "dup", Spec: validTemplate},
				},
			},
		},
		{
			name: "sweep key without values",
			spec: trainjobv1alpha1.TrainTaskGroupSpec{
				Template: validTemplate,
				Sweep:    &trainjobv1alpha1.TrainSweepSpec{EnvKeys: []string{"LR"}, Values: map[string][]string{}},
			},
		},
		{
			name: "template without command",
			spec: trainjobv1alpha1.TrainTaskGroupSpec{
				Template: trainjobv1alpha1.TrainTaskSpec{Image: sweepImage},
				Sweep: &trainjobv1alpha1.TrainSweepSpec{
					EnvKeys: []string{"LR"}, Values: map[string][]string{"LR": {testLR1e4}},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			grp := &trainjobv1alpha1.TrainTaskGroup{ObjectMeta: metaObj("bad-grp"), Spec: tt.spec}
			r, c := newGroupReconciler(t, grp)
			reconcileGroup(t, r, "bad-grp")

			if n := len(listGroupTasks(t, c)); n != 0 {
				t.Fatalf("created %d children for invalid spec, want 0", n)
			}
			g := getGroup(t, c, "bad-grp")
			if g.Status.Phase != trainjobv1alpha1.GroupPhaseFailed {
				t.Fatalf("phase = %q, want Failed", g.Status.Phase)
			}
			cond := meta.FindStatusCondition(g.Status.Conditions, condGroupReady)
			if cond == nil || cond.Reason != "InvalidSpec" || cond.Status != "False" {
				t.Fatalf("Ready condition = %+v, want False/InvalidSpec", cond)
			}
		})
	}
}

func TestTrainTaskGroupRandomSweepDeterministicAndCapped(t *testing.T) {
	maxTrials := int32(3)
	newGrp := func(name string) *trainjobv1alpha1.TrainTaskGroup {
		return &trainjobv1alpha1.TrainTaskGroup{
			ObjectMeta: metaObj(name),
			Spec: trainjobv1alpha1.TrainTaskGroupSpec{
				Template: trainjobv1alpha1.TrainTaskSpec{Image: sweepImage, Command: []string{testTrainCommand}},
				Sweep: &trainjobv1alpha1.TrainSweepSpec{
					Strategy:  trainjobv1alpha1.SweepStrategyRandom,
					EnvKeys:   []string{"LR", "WD"},
					Values:    map[string][]string{"LR": {testLR1e4, testLR3e4, testLR1e3}, "WD": {"0.0", "0.01", "0.1"}},
					MaxTrials: &maxTrials,
					Seed:      7,
				},
			},
		}
	}

	envByName := func(name string) map[string]string {
		r, c := newGroupReconciler(t, newGrp(name))
		reconcileGroup(t, r, name)
		out := map[string]string{}
		for _, tk := range listGroupTasks(t, c) {
			env := map[string]string{}
			for _, e := range tk.Spec.Env {
				env[e.Name] = e.Value
			}
			out[tk.Name] = env["LR"] + "|" + env["WD"]
		}
		return out
	}

	first := envByName("rand-a")
	second := envByName("rand-a")
	if len(first) != int(maxTrials) {
		t.Fatalf("created %d children, want capped at %d", len(first), maxTrials)
	}
	for name := range first {
		if _, ok := second[name]; !ok || first[name] != second[name] {
			t.Fatalf("child %s env differs across identical seeded reconciles: %q vs %q", name, first[name], second[name])
		}
	}
	for i := range maxTrials {
		name := sweep.TrialName("rand-a", int(i))
		if _, ok := first[name]; !ok {
			t.Fatalf("missing expected trial child %s", name)
		}
	}
}

func TestTrainTaskGroupChildFailureSummary(t *testing.T) {
	grp := &trainjobv1alpha1.TrainTaskGroup{
		ObjectMeta: metaObj("fail-grp"),
		Spec: trainjobv1alpha1.TrainTaskGroupSpec{
			Template: trainjobv1alpha1.TrainTaskSpec{Image: sweepImage, Command: []string{testTrainCommand}},
			Sweep: &trainjobv1alpha1.TrainSweepSpec{
				Strategy: trainjobv1alpha1.SweepStrategyGrid,
				EnvKeys:  []string{"LR"},
				Values:   map[string][]string{"LR": {testLR1e4, testLR3e4, testLR1e3}},
			},
		},
	}
	r, c := newGroupReconciler(t, grp)
	reconcileGroup(t, r, "fail-grp")

	setChildPhase := func(idx int, phase trainjobv1alpha1.TrainTaskPhase) {
		t.Helper()
		name := sweep.TrialName("fail-grp", idx)
		tk := getTask(t, c, name)
		tk.Status.Phase = phase
		if err := c.Status().Update(context.Background(), tk); err != nil {
			t.Fatalf("set phase on %s: %v", name, err)
		}
	}

	// One child interrupted, one succeeded, one still running: group stays Running.
	setChildPhase(0, trainjobv1alpha1.PhaseInterrupted)
	setChildPhase(1, trainjobv1alpha1.PhaseSucceeded)
	setChildPhase(2, trainjobv1alpha1.PhaseRunning)
	reconcileGroup(t, r, "fail-grp")
	g := getGroup(t, c, "fail-grp")
	if g.Status.Phase != trainjobv1alpha1.GroupPhaseRunning {
		t.Fatalf("phase = %q, want Running while a sibling runs", g.Status.Phase)
	}
	if g.Status.FailedTasks != 1 || g.Status.SucceededTasks != 1 || g.Status.RunningTasks != 1 || g.Status.QueuedTasks != 0 {
		t.Fatalf("counts = %+v, want failed=1 succeeded=1 running=1 queued=0", g.Status)
	}

	// Once the last child fails, all trials are terminal and the group is Failed.
	setChildPhase(2, trainjobv1alpha1.PhaseFailed)
	reconcileGroup(t, r, "fail-grp")
	g = getGroup(t, c, "fail-grp")
	if g.Status.Phase != trainjobv1alpha1.GroupPhaseFailed {
		t.Fatalf("phase = %q, want Failed once all trials are terminal with a failure", g.Status.Phase)
	}
	if g.Status.FailedTasks != 2 || g.Status.SucceededTasks != 1 || g.Status.TotalTasks != 3 {
		t.Fatalf("counts = %+v, want failed=2 succeeded=1 total=3", g.Status)
	}
	cond := meta.FindStatusCondition(g.Status.Conditions, condGroupReady)
	if cond == nil || cond.Reason != string(trainjobv1alpha1.GroupPhaseFailed) {
		t.Fatalf("Ready condition = %+v, want reason Failed", cond)
	}
}

func TestTrainTaskGroupPruneRemovedMembers(t *testing.T) {
	keepSpec := trainjobv1alpha1.TrainTaskSpec{Command: []string{"python train.py --arch keep"}}
	dropSpec := trainjobv1alpha1.TrainTaskSpec{Command: []string{"python train.py --arch drop"}}
	grp := &trainjobv1alpha1.TrainTaskGroup{
		ObjectMeta: metaObj("prune-members"),
		Spec: trainjobv1alpha1.TrainTaskGroupSpec{
			Template: trainjobv1alpha1.TrainTaskSpec{
				Image:           sweepImage,
				Command:         []string{testTrainCommand},
				InstanceTypeRef: testInstanceType,
			},
			Members: []trainjobv1alpha1.TrainTaskGroupMember{
				{Name: "keep", Spec: keepSpec},
				{Name: "drop", Spec: dropSpec},
			},
		},
	}
	r, c := newGroupReconciler(t, grp)
	reconcileGroup(t, r, "prune-members")
	if n := len(listGroupTasks(t, c)); n != 2 {
		t.Fatalf("created %d TrainTasks, want 2", n)
	}

	g := getGroup(t, c, "prune-members")
	g.Spec.Members = []trainjobv1alpha1.TrainTaskGroupMember{{Name: "keep", Spec: keepSpec}}
	if err := c.Update(context.Background(), g); err != nil {
		t.Fatalf("update group members: %v", err)
	}
	reconcileGroup(t, r, "prune-members")

	names := map[string]bool{}
	for _, tk := range listGroupTasks(t, c) {
		names[tk.Name] = true
	}
	keepName := sweep.MemberName("prune-members", "keep")
	dropName := sweep.MemberName("prune-members", "drop")
	if !names[keepName] {
		t.Fatalf("kept member child %s was pruned", keepName)
	}
	if names[dropName] {
		t.Fatalf("removed member child %s still exists", dropName)
	}
	if n := len(names); n != 1 {
		t.Fatalf("have %d children after prune, want 1", n)
	}
}

func TestTrainTaskGroupPruneShrunkSweep(t *testing.T) {
	grp := &trainjobv1alpha1.TrainTaskGroup{
		ObjectMeta: metaObj("prune-sweep"),
		Spec: trainjobv1alpha1.TrainTaskGroupSpec{
			Template: trainjobv1alpha1.TrainTaskSpec{Image: sweepImage, Command: []string{testTrainCommand}},
			Sweep: &trainjobv1alpha1.TrainSweepSpec{
				Strategy: trainjobv1alpha1.SweepStrategyGrid,
				EnvKeys:  []string{"LR"},
				Values:   map[string][]string{"LR": {testLR1e4, testLR3e4}},
			},
		},
	}
	r, c := newGroupReconciler(t, grp)
	reconcileGroup(t, r, "prune-sweep")
	if n := len(listGroupTasks(t, c)); n != 2 {
		t.Fatalf("created %d TrainTasks, want 2", n)
	}

	one := int32(1)
	g := getGroup(t, c, "prune-sweep")
	g.Spec.Sweep.MaxTrials = &one
	if err := c.Update(context.Background(), g); err != nil {
		t.Fatalf("shrink sweep maxTrials: %v", err)
	}
	reconcileGroup(t, r, "prune-sweep")

	names := map[string]bool{}
	for _, tk := range listGroupTasks(t, c) {
		names[tk.Name] = true
	}
	if !names[sweep.TrialName("prune-sweep", 0)] {
		t.Fatalf("retained trial t-0 was pruned")
	}
	if names[sweep.TrialName("prune-sweep", 1)] {
		t.Fatalf("trial t-1 still exists after shrinking the sweep")
	}
	if n := len(names); n != 1 {
		t.Fatalf("have %d children after shrink, want 1", n)
	}
	if gg := getGroup(t, c, "prune-sweep"); gg.Status.TotalTasks != 1 {
		t.Fatalf("status.totalTasks = %d, want 1", gg.Status.TotalTasks)
	}
}

func metaObj(name string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name, Namespace: testNamespace}
}

func metav1IsControlledBy(child metav1.Object, owner metav1.Object) bool {
	return metav1.IsControlledBy(child, owner)
}
