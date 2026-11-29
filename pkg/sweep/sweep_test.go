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

	trainpilotv1alpha1 "github.com/wutz/trainpilot/api/v1alpha1"
)

const (
	testImage = "pytorch/pytorch:2.4.0"
	lrLow     = "1e-4"
)

func TestExpandGridSweepAndTemplateEnv(t *testing.T) {
	maxTrials := int32(4)
	grp := &trainpilotv1alpha1.TrainTaskGroup{
		Name:      "lr-sweep",
		Namespace: "team-a",
		Spec: trainpilotv1alpha1.TrainTaskGroupSpec{
			Template: trainpilotv1alpha1.TrainTaskSpec{
				Image:        testImage,
				Command:      []string{"python train.py"},
				Workers:      2,
				InstanceType: "gpu.h100.8x",
			},
			Sweep: &trainpilotv1alpha1.TrainSweepSpec{
				Strategy: trainpilotv1alpha1.SweepStrategyGrid,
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
	if trials[0].Spec.InstanceType != "gpu.h100.8x" {
		t.Fatalf("instanceType = %q", trials[0].Spec.InstanceType)
	}
	if trials[1].Spec.Env[0].Value != lrLow || trials[1].Spec.Env[1].Value != "64" {
		t.Fatalf("trial[1] env = %+v", trials[1].Spec.Env)
	}
}

func TestExpandRandomSweepDeterministic(t *testing.T) {
	maxTrials := int32(3)
	mk := func(seed int64) *trainpilotv1alpha1.TrainTaskGroup {
		return &trainpilotv1alpha1.TrainTaskGroup{
			Name: "rand-grp",
			Spec: trainpilotv1alpha1.TrainTaskGroupSpec{
				Template: trainpilotv1alpha1.TrainTaskSpec{
					Image:   testImage,
					Command: []string{"echo run"},
				},
				Sweep: &trainpilotv1alpha1.TrainSweepSpec{
					Strategy:  trainpilotv1alpha1.SweepStrategyRandom,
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
	grp := &trainpilotv1alpha1.TrainTaskGroup{
		Name: longGroup,
		Spec: trainpilotv1alpha1.TrainTaskGroupSpec{
			Template: trainpilotv1alpha1.TrainTaskSpec{
				Image:   testImage,
				Command: []string{"echo member"},
				Workers: 1,
			},
			Members: []trainpilotv1alpha1.TrainTaskGroupMember{
				{Name: "stage-alpha", Spec: trainpilotv1alpha1.TrainTaskSpec{Workers: 2}},
				{Name: "stage-beta", Spec: trainpilotv1alpha1.TrainTaskSpec{QueueName: "fast"}},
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
	if len(trials[0].Name) > maxName || len(trials[1].Name) > maxName {
		t.Fatalf("names exceed 63 chars: %d, %d", len(trials[0].Name), len(trials[1].Name))
	}
	if trials[0].Name == trials[1].Name {
		t.Fatalf("collision on truncated member names: %q", trials[0].Name)
	}
	if trials[0].Spec.Workers != 2 || trials[1].Spec.Workers != 1 || trials[1].Spec.QueueName != "fast" {
		t.Fatalf("unexpected merged member specs: %+v", trials)
	}
}
