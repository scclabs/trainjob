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

package sweep

import (
	"slices"
	"strings"
	"testing"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/pkg/naming"
)

const (
	testImage    = "pytorch/pytorch:2.4.0"
	testTrainCmd = "python train.py"
	lrLow        = "1e-4"
)

func TestExpandGridSweepAndTemplateEnv(t *testing.T) {
	maxTrials := int32(4)
	grp := &trainjobv1alpha1.TrainTaskGroup{
		Name:      "lr-sweep",
		Namespace: "team-a",
		Spec: trainjobv1alpha1.TrainTaskGroupSpec{
			Template: trainjobv1alpha1.TrainTaskSpec{
				Image:           testImage,
				Command:         []string{testTrainCmd},
				Workers:         2,
				InstanceTypeRef: "gpu.h100.8x",
			},
			Sweep: &trainjobv1alpha1.TrainSweepSpec{
				Strategy: trainjobv1alpha1.SweepStrategyGrid,
				EnvKeys:  []string{"LR", "BS"},
				Values: map[string][]string{
					"LR": {lrLow, "3e-4", "1e-3"},
					"BS": {"32", "64"},
				},
				MaxTrials: &maxTrials,
			},
		},
	}

	trials, err := ExpandGroup(grp)
	if err != nil {
		t.Fatalf("ExpandGroup() error = %v", err)
	}
	if len(trials) != 4 {
		t.Fatalf("len(trials) = %d, want 4", len(trials))
	}
	if trials[0].Name != "lr-sweep-t-0" || trials[3].Name != "lr-sweep-t-3" {
		t.Fatalf("unexpected names: %s, %s", trials[0].Name, trials[3].Name)
	}
	if trials[0].Spec.InstanceTypeRef != "gpu.h100.8x" {
		t.Fatalf("instanceTypeRef = %q", trials[0].Spec.InstanceTypeRef)
	}
	if trials[1].Spec.Env[0].Value != lrLow || trials[1].Spec.Env[1].Value != "64" {
		t.Fatalf("trial[1] env = %+v", trials[1].Spec.Env)
	}
}

func TestExpandRandomSweepDeterministic(t *testing.T) {
	maxTrials := int32(3)
	mk := func(seed int64) *trainjobv1alpha1.TrainTaskGroup {
		return &trainjobv1alpha1.TrainTaskGroup{
			Name: "rand-grp",
			Spec: trainjobv1alpha1.TrainTaskGroupSpec{
				Template: trainjobv1alpha1.TrainTaskSpec{
					Image:   testImage,
					Command: []string{"echo run"},
				},
				Sweep: &trainjobv1alpha1.TrainSweepSpec{
					Strategy:  trainjobv1alpha1.SweepStrategyRandom,
					EnvKeys:   []string{"LR", "WD"},
					Values:    map[string][]string{"LR": {lrLow, "5e-4", "1e-3"}, "WD": {"0.0", "0.01", "0.1"}},
					MaxTrials: &maxTrials,
					Seed:      seed,
				},
			},
		}
	}
	a, err := ExpandGroup(mk(42))
	if err != nil {
		t.Fatalf("ExpandGroup(42) error = %v", err)
	}
	b, err := ExpandGroup(mk(42))
	if err != nil {
		t.Fatalf("ExpandGroup(42) second error = %v", err)
	}
	for i := range a {
		if !slices.Equal(a[i].Spec.Env, b[i].Spec.Env) {
			t.Fatalf("trial %d mismatch for same seed: %+v vs %+v", i, a[i].Spec.Env, b[i].Spec.Env)
		}
	}
}

func TestExpandMembersAndLongNames(t *testing.T) {
	longGroup := strings.Repeat("group-", 12)
	grp := &trainjobv1alpha1.TrainTaskGroup{
		Name: longGroup,
		Spec: trainjobv1alpha1.TrainTaskGroupSpec{
			Template: trainjobv1alpha1.TrainTaskSpec{
				Image:   testImage,
				Command: []string{"echo member"},
				Workers: 1,
			},
			Members: []trainjobv1alpha1.TrainTaskGroupMember{
				{Name: "stage-alpha", Spec: trainjobv1alpha1.TrainTaskSpec{Workers: 2}},
				{Name: "stage-beta", Spec: trainjobv1alpha1.TrainTaskSpec{WorkingDir: "/fast"}},
			},
		},
	}
	trials, err := ExpandGroup(grp)
	if err != nil {
		t.Fatalf("ExpandGroup(members) error = %v", err)
	}
	if len(trials) != 2 {
		t.Fatalf("len(trials) = %d, want 2", len(trials))
	}
	if len(trials[0].Name) > naming.MaxDNSLabelLen || len(trials[1].Name) > naming.MaxDNSLabelLen {
		t.Fatalf("names exceed 63 chars: %d, %d", len(trials[0].Name), len(trials[1].Name))
	}
	if trials[0].Name == trials[1].Name {
		t.Fatalf("collision on truncated member names: %q", trials[0].Name)
	}
	if trials[0].Spec.Workers != 2 || trials[1].Spec.Workers != 1 || trials[1].Spec.WorkingDir != "/fast" {
		t.Fatalf("unexpected merged member specs: %+v", trials)
	}
}

func TestMergeTemplateCoversFlavorModelMountsAndFaultTolerance(t *testing.T) {
	maxP := int32(12)
	maxNF := int32(7)
	grp := &trainjobv1alpha1.TrainTaskGroup{
		Name: "merge-extra",
		Spec: trainjobv1alpha1.TrainTaskGroupSpec{
			Template: trainjobv1alpha1.TrainTaskSpec{
				Image:           testImage,
				Command:         []string{"echo run"},
				InstanceTypeRef: "gpu-5090-1x",
				FaultTolerance:  trainjobv1alpha1.FaultTolerance{MaxRestarts: 5},
			},
			Members: []trainjobv1alpha1.TrainTaskGroupMember{
				{
					Name: "override",
					Spec: trainjobv1alpha1.TrainTaskSpec{
						InstanceTypeRef: "gpu-5090-8x",
						ModelMounts:     []trainjobv1alpha1.ModelMountSpec{{ModelCache: "qwen-7b"}},
						FaultTolerance: trainjobv1alpha1.FaultTolerance{
							AutoRestart:     true,
							MaxRestarts:     9,
							MaxPreemptions:  &maxP,
							MaxNodeFailures: &maxNF,
						},
					},
				},
			},
		},
	}
	trials, err := ExpandGroup(grp)
	if err != nil {
		t.Fatalf("ExpandGroup: %v", err)
	}
	got := trials[0].Spec
	if got.InstanceTypeRef != "gpu-5090-8x" {
		t.Fatalf("instanceTypeRef = %q, want gpu-5090-8x", got.InstanceTypeRef)
	}
	if len(got.ModelMounts) != 1 || got.ModelMounts[0].ModelCache != "qwen-7b" {
		t.Fatalf("modelMounts = %+v", got.ModelMounts)
	}
	if !got.FaultTolerance.AutoRestart || got.FaultTolerance.MaxRestarts != 9 ||
		got.FaultTolerance.MaxPreemptions == nil || *got.FaultTolerance.MaxPreemptions != 12 ||
		got.FaultTolerance.MaxNodeFailures == nil || *got.FaultTolerance.MaxNodeFailures != 7 {
		t.Fatalf("faultTolerance = %+v", got.FaultTolerance)
	}
}

func TestExpandSweepThreeKeysExceedingCapDoesNotPanic(t *testing.T) {
	vals := make([]string, 40)
	for i := range vals {
		vals[i] = string(rune('a'+(i%26))) + string(rune('0'+(i/26)))
	}
	maxTrials := int32(10)
	grp := &trainjobv1alpha1.TrainTaskGroup{
		Name: "big-sweep",
		Spec: trainjobv1alpha1.TrainTaskGroupSpec{
			Template: trainjobv1alpha1.TrainTaskSpec{
				Image:   testImage,
				Command: []string{testTrainCmd},
			},
			Sweep: &trainjobv1alpha1.TrainSweepSpec{
				EnvKeys:   []string{"A", "B", "C"},
				Values:    map[string][]string{"A": vals, "B": vals, "C": {"1", "2"}},
				MaxTrials: &maxTrials,
			},
		},
	}
	trials, err := ExpandGroup(grp)
	if err != nil {
		t.Fatalf("ExpandGroup failed: %v", err)
	}
	if len(trials) != 10 {
		t.Fatalf("len(trials) = %d, want 10", len(trials))
	}
	for i, tr := range trials {
		if len(tr.Spec.Env) != 3 {
			t.Fatalf("trial[%d] env len = %d, want 3 (%+v)", i, len(tr.Spec.Env), tr.Spec.Env)
		}
	}
}
