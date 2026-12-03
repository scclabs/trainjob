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

// Package sweep expands TrainTaskGroup specs (explicit members or grid/random
// sweeps) into deterministic child TrainTask specs without performing I/O.
package sweep

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

const (
	// MaxTrials caps the number of child TrainTasks created per group.
	MaxTrials = 256
	maxName   = 63
)

// TrialSpec describes one child TrainTask emitted by ExpandGroup.
type TrialSpec struct {
	Name string
	Spec trainjobv1alpha1.TrainTaskSpec
}

// ExpandGroup validates group and returns the ordered deterministic child tasks.
func ExpandGroup(group *trainjobv1alpha1.TrainTaskGroup) ([]TrialSpec, error) {
	hasMembers := len(group.Spec.Members) > 0
	hasSweep := group.Spec.Sweep != nil
	if hasMembers && hasSweep {
		return nil, fmt.Errorf("spec.members and spec.sweep are mutually exclusive")
	}
	if !hasMembers && !hasSweep {
		return nil, fmt.Errorf("either spec.members or spec.sweep is required")
	}
	if hasMembers {
		return expandMembers(group)
	}
	return expandSweep(group)
}

func expandMembers(group *trainjobv1alpha1.TrainTaskGroup) ([]TrialSpec, error) {
	if len(group.Spec.Members) > MaxTrials {
		return nil, fmt.Errorf("spec.members exceeds max %d", MaxTrials)
	}
	trials := make([]TrialSpec, 0, len(group.Spec.Members))
	seen := make(map[string]bool, len(group.Spec.Members))
	for _, m := range group.Spec.Members {
		spec := mergeTemplate(&group.Spec.Template, &m.Spec)
		if err := validateTrialSpec(spec); err != nil {
			return nil, fmt.Errorf("member %q: %w", m.Name, err)
		}
		name := MemberName(group.Name, m.Name)
		if seen[name] {
			return nil, fmt.Errorf("duplicate member task name %q", name)
		}
		seen[name] = true
		trials = append(trials, TrialSpec{Name: name, Spec: spec})
	}
	return trials, nil
}

func expandSweep(group *trainjobv1alpha1.TrainTaskGroup) ([]TrialSpec, error) {
	sw := group.Spec.Sweep
	if len(sw.EnvKeys) == 0 {
		return nil, fmt.Errorf("sweep.envKeys must not be empty")
	}
	for _, k := range sw.EnvKeys {
		if len(sw.Values[k]) == 0 {
			return nil, fmt.Errorf("sweep.values[%q] must have at least one value", k)
		}
	}
	if err := validateTrialSpec(group.Spec.Template); err != nil {
		return nil, fmt.Errorf("spec.template: %w", err)
	}

	limit := MaxTrials
	if sw.MaxTrials != nil && *sw.MaxTrials > 0 && int(*sw.MaxTrials) < limit {
		limit = int(*sw.MaxTrials)
	}

	combos := cartesianProduct(sw.EnvKeys, sw.Values, MaxTrials*4)
	if sw.Strategy == trainjobv1alpha1.SweepStrategyRandom && len(combos) > 1 {
		rng := rand.New(rand.NewPCG(uint64(sw.Seed), 0))
		rng.Shuffle(len(combos), func(i, j int) {
			combos[i], combos[j] = combos[j], combos[i]
		})
	}
	if len(combos) > limit {
		combos = combos[:limit]
	}

	trials := make([]TrialSpec, 0, len(combos))
	for idx, combo := range combos {
		spec := group.Spec.Template.DeepCopy()
		overrideEnv := make([]corev1.EnvVar, 0, len(sw.EnvKeys))
		for i, k := range sw.EnvKeys {
			overrideEnv = append(overrideEnv, corev1.EnvVar{Name: k, Value: combo[i]})
		}
		spec.Env = mergeEnvVars(spec.Env, overrideEnv)
		trials = append(trials, TrialSpec{
			Name: TrialName(group.Name, idx),
			Spec: *spec,
		})
	}
	return trials, nil
}

func cartesianProduct(keys []string, values map[string][]string, capSize int) [][]string {
	cur := [][]string{{}}
	for _, k := range keys {
		vals := values[k]
		next := make([][]string, 0, min(len(cur)*len(vals), capSize))
		for _, prefix := range cur {
			for _, v := range vals {
				if len(next) >= capSize {
					return next
				}
				row := make([]string, len(prefix)+1)
				copy(row, prefix)
				row[len(prefix)] = v
				next = append(next, row)
			}
		}
		cur = next
	}
	return cur
}

func mergeTemplate(tmpl, override *trainjobv1alpha1.TrainTaskSpec) trainjobv1alpha1.TrainTaskSpec {
	out := tmpl.DeepCopy()
	ov := override.DeepCopy()
	if ov.Description != "" {
		out.Description = ov.Description
	}
	if ov.Image != "" {
		out.Image = ov.Image
	}
	if len(ov.Command) > 0 {
		out.Command = ov.Command
	}
	if ov.Workers > 0 {
		out.Workers = ov.Workers
	}
	if ov.Resources.GPUsPerWorker > 0 {
		out.Resources.GPUsPerWorker = ov.Resources.GPUsPerWorker
	}
	if ov.Resources.CPU != "" {
		out.Resources.CPU = ov.Resources.CPU
	}
	if ov.Resources.Memory != "" {
		out.Resources.Memory = ov.Resources.Memory
	}
	if ov.GPUType != "" {
		out.GPUType = ov.GPUType
	}
	if ov.InstanceTypeRef != "" {
		out.InstanceTypeRef = ov.InstanceTypeRef
	}
	if ov.WorkingDir != "" {
		out.WorkingDir = ov.WorkingDir
	}
	if len(ov.ImagePullSecrets) > 0 {
		out.ImagePullSecrets = ov.ImagePullSecrets
	}
	if len(ov.NodeSelector) > 0 {
		out.NodeSelector = ov.NodeSelector
	}
	if len(ov.Tolerations) > 0 {
		out.Tolerations = ov.Tolerations
	}
	out.Env = mergeEnvVars(out.Env, ov.Env)
	if len(ov.EnvFrom) > 0 {
		out.EnvFrom = ov.EnvFrom
	}
	if len(ov.SharedStorage) > 0 {
		out.SharedStorage = ov.SharedStorage
	}
	if len(ov.ModelMounts) > 0 {
		out.ModelMounts = ov.ModelMounts
	}
	if ov.PublicData != nil {
		out.PublicData = ov.PublicData
	}
	if ov.RDMA != nil {
		out.RDMA = ov.RDMA
	}
	if ov.MasterPort != nil {
		out.MasterPort = ov.MasterPort
	}
	if ov.TerminationGracePeriodSeconds != nil {
		out.TerminationGracePeriodSeconds = ov.TerminationGracePeriodSeconds
	}
	if ov.TTLSecondsAfterFinished != nil {
		out.TTLSecondsAfterFinished = ov.TTLSecondsAfterFinished
	}
	mergeFaultTolerance(&out.FaultTolerance, &ov.FaultTolerance)
	if ov.QueueName != "" {
		out.QueueName = ov.QueueName
	}
	return *out
}

func mergeFaultTolerance(dst, src *trainjobv1alpha1.FaultTolerance) {
	if src.AutoRestart {
		dst.AutoRestart = true
	}
	if src.MaxRestarts > 0 {
		dst.MaxRestarts = src.MaxRestarts
	}
	if src.MaxPreemptions != nil {
		v := *src.MaxPreemptions
		dst.MaxPreemptions = &v
	}
	if src.QueueTimeoutSeconds > 0 {
		dst.QueueTimeoutSeconds = src.QueueTimeoutSeconds
	}
	if src.MaxRuntimeSeconds > 0 {
		dst.MaxRuntimeSeconds = src.MaxRuntimeSeconds
	}
}

func mergeEnvVars(base, overrides []corev1.EnvVar) []corev1.EnvVar {
	out := slices.Clone(base)
	for _, e := range overrides {
		idx := slices.IndexFunc(out, func(existing corev1.EnvVar) bool {
			return existing.Name == e.Name
		})
		if idx >= 0 {
			out[idx] = e
		} else {
			out = append(out, e)
		}
	}
	return out
}

func validateTrialSpec(spec trainjobv1alpha1.TrainTaskSpec) error {
	if strings.TrimSpace(spec.Image) == "" {
		return fmt.Errorf("image is required")
	}
	if len(spec.Command) == 0 || strings.TrimSpace(strings.Join(spec.Command, "")) == "" {
		return fmt.Errorf("command is required")
	}
	return nil
}

// TrialName returns a deterministic <=63 char child TrainTask name for sweep index idx.
func TrialName(groupName string, idx int) string {
	return qualifiedChildName(groupName, "t-"+strconv.Itoa(idx))
}

// MemberName returns a deterministic <=63 char child TrainTask name for a named member.
func MemberName(groupName, memberName string) string {
	return qualifiedChildName(groupName, memberName)
}

func qualifiedChildName(prefix, suffix string) string {
	full := sanitize(prefix) + "-" + sanitize(suffix)
	if len(full) <= maxName && full != "-" {
		return strings.Trim(full, "-")
	}
	sum := sha256.Sum256([]byte(prefix + "/" + suffix))
	hash := hex.EncodeToString(sum[:4])
	safeSuffix := sanitize(suffix)
	if len(safeSuffix) > 24 {
		safeSuffix = safeSuffix[:24]
	}
	tail := "-" + hash + "-" + strings.Trim(safeSuffix, "-")
	headMax := max(maxName-len(tail), 1)
	head := sanitize(prefix)
	if len(head) > headMax {
		head = strings.Trim(head[:headMax], "-")
	}
	if head == "" {
		head = "g"
	}
	return head + tail
}

func sanitize(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastDash := false
	for _, r := range strings.ToLower(s) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			lastDash = false
			continue
		}
		if !lastDash && b.Len() > 0 {
			b.WriteByte('-')
			lastDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}
