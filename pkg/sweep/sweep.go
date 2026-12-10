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
	"fmt"
	"math/rand/v2"
	"path"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/pkg/naming"
)

// MaxTrials caps the number of child TrainTasks created per group.
const MaxTrials = 256

// TrialSpec describes one child TrainTask emitted by ExpandGroup.
type TrialSpec struct {
	Name string
	Spec trainjobv1alpha1.TrainTaskSpec
}

// ExpandGroup validates group and returns the ordered deterministic child tasks.
func ExpandGroup(group *trainjobv1alpha1.TrainTaskGroup) ([]TrialSpec, error) {
	return ExpandGroupFiltered(group, nil)
}

// ExpandGroupFiltered validates group and returns ordered trial entries,
// materializing full deep-copied specs only when includeSpec is nil or returns true.
// Callers that already have existing child objects pass a predicate returning true
// only for missing names to avoid redundant DeepCopy allocations in steady state.
func ExpandGroupFiltered(
	group *trainjobv1alpha1.TrainTaskGroup,
	includeSpec func(name string) bool,
) ([]TrialSpec, error) {
	hasMembers := len(group.Spec.Members) > 0
	hasSweep := group.Spec.Sweep != nil
	if hasMembers && hasSweep {
		return nil, fmt.Errorf("spec.members and spec.sweep are mutually exclusive")
	}
	if !hasMembers && !hasSweep {
		return nil, fmt.Errorf("either spec.members or spec.sweep is required")
	}
	if hasMembers {
		return expandMembers(group, includeSpec)
	}
	return expandSweep(group, includeSpec)
}

func expandMembers(group *trainjobv1alpha1.TrainTaskGroup, includeSpec func(name string) bool) ([]TrialSpec, error) {
	if len(group.Spec.Members) > MaxTrials {
		return nil, fmt.Errorf("spec.members exceeds max %d", MaxTrials)
	}
	trials := make([]TrialSpec, 0, len(group.Spec.Members))
	seen := make(map[string]bool, len(group.Spec.Members))
	for _, m := range group.Spec.Members {
		name := MemberName(group.Name, m.Name)
		if seen[name] {
			return nil, fmt.Errorf("duplicate member task name %q", name)
		}
		seen[name] = true
		spec := mergeTemplate(&group.Spec.Template, &m.Spec)
		if err := ValidateTrialSpec(spec); err != nil {
			return nil, fmt.Errorf("member %q: %w", m.Name, err)
		}
		var outSpec trainjobv1alpha1.TrainTaskSpec
		if includeSpec == nil || includeSpec(name) {
			outSpec = spec
		}
		trials = append(trials, TrialSpec{Name: name, Spec: outSpec})
	}
	return trials, nil
}

func expandSweep(group *trainjobv1alpha1.TrainTaskGroup, includeSpec func(name string) bool) ([]TrialSpec, error) {
	sw := group.Spec.Sweep
	if len(sw.EnvKeys) == 0 {
		return nil, fmt.Errorf("sweep.envKeys must not be empty")
	}
	seenKeys := make(map[string]bool, len(sw.EnvKeys))
	for _, k := range sw.EnvKeys {
		if err := naming.ValidateEnvName(k); err != nil {
			return nil, fmt.Errorf("sweep.envKeys: %w", err)
		}
		if seenKeys[k] {
			return nil, fmt.Errorf("sweep.envKeys: duplicate key %q", k)
		}
		seenKeys[k] = true
		if len(sw.Values[k]) == 0 {
			return nil, fmt.Errorf("sweep.values[%q] must have at least one value", k)
		}
	}
	if err := ValidateTrialSpec(group.Spec.Template); err != nil {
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
		name := TrialName(group.Name, idx)
		if includeSpec != nil && !includeSpec(name) {
			trials = append(trials, TrialSpec{Name: name})
			continue
		}
		spec := group.Spec.Template.DeepCopy()
		overrideEnv := make([]corev1.EnvVar, 0, len(sw.EnvKeys))
		for i, k := range sw.EnvKeys {
			overrideEnv = append(overrideEnv, corev1.EnvVar{Name: k, Value: combo[i]})
		}
		spec.Env = mergeEnvVars(spec.Env, overrideEnv)
		trials = append(trials, TrialSpec{
			Name: name,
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
	expand:
		for _, prefix := range cur {
			for _, v := range vals {
				if len(next) >= capSize {
					break expand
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
	if len(ov.ConfigMounts) > 0 {
		out.ConfigMounts = ov.ConfigMounts
	}
	if len(ov.ScratchMounts) > 0 {
		out.ScratchMounts = ov.ScratchMounts
	}
	if len(ov.InitContainers) > 0 {
		out.InitContainers = ov.InitContainers
	}
	if ov.Topology != nil {
		out.Topology = ov.Topology.DeepCopy()
	}
	if ov.Checkpoint != nil {
		out.Checkpoint = ov.Checkpoint.DeepCopy()
	}
	if ov.ServiceAccountName != "" {
		out.ServiceAccountName = ov.ServiceAccountName
	}
	if ov.RuntimeClassName != "" {
		out.RuntimeClassName = ov.RuntimeClassName
	}
	if ov.Notifications != nil {
		out.Notifications = ov.Notifications.DeepCopy()
	}
	mergeFaultTolerance(&out.FaultTolerance, &ov.FaultTolerance)
	return *out
}

func isDefaultFaultTolerance(ft *trainjobv1alpha1.FaultTolerance) bool {
	if ft == nil {
		return true
	}
	defaultPreempt := ft.MaxPreemptions == nil || *ft.MaxPreemptions == 40
	defaultNodeFail := ft.MaxNodeFailures == nil || *ft.MaxNodeFailures == 20
	return ft.AutoRestart &&
		(ft.MaxRestarts == 0 || ft.MaxRestarts == 10) &&
		defaultPreempt &&
		defaultNodeFail &&
		(ft.QueueTimeoutSeconds == 0 || ft.QueueTimeoutSeconds == 86400) &&
		(ft.MaxRuntimeSeconds == 0 || ft.MaxRuntimeSeconds == 604800) &&
		ft.StallDetection == nil
}

func mergeFaultTolerance(dst, src *trainjobv1alpha1.FaultTolerance) {
	// Guard against Kubernetes CRD defaulting on member.spec overwriting an explicit
	// template faultTolerance (e.g. template.faultTolerance.autoRestart=false).
	if !dst.AutoRestart && isDefaultFaultTolerance(src) {
		return
	}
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
	if src.MaxNodeFailures != nil {
		v := *src.MaxNodeFailures
		dst.MaxNodeFailures = &v
	}
	if src.QueueTimeoutSeconds > 0 {
		dst.QueueTimeoutSeconds = src.QueueTimeoutSeconds
	}
	if src.MaxRuntimeSeconds > 0 {
		dst.MaxRuntimeSeconds = src.MaxRuntimeSeconds
	}
	if src.StallDetection != nil {
		dst.StallDetection = src.StallDetection.DeepCopy()
	}
}

func mergeEnvVars(base, overrides []corev1.EnvVar) []corev1.EnvVar {
	out := make([]corev1.EnvVar, len(base), len(base)+len(overrides))
	copy(out, base)
	if len(overrides) == 0 {
		return out
	}
	idxByName := make(map[string]int, len(out))
	for i := range out {
		idxByName[out[i].Name] = i
	}
	for _, e := range overrides {
		if idx, exists := idxByName[e.Name]; exists {
			out[idx] = e
			continue
		}
		idxByName[e.Name] = len(out)
		out = append(out, e)
	}
	return out
}

// ValidateTrialSpec verifies required and security-sensitive fields on a trial or
// suite template TrainTaskSpec before creating child TrainTasks.
func ValidateTrialSpec(spec trainjobv1alpha1.TrainTaskSpec) error {
	if strings.TrimSpace(spec.Image) == "" {
		return fmt.Errorf("image is required")
	}
	if len(spec.Command) == 0 || strings.TrimSpace(strings.Join(spec.Command, "")) == "" {
		return fmt.Errorf("command is required")
	}
	if err := naming.ValidateWorkingDir(spec.WorkingDir); err != nil {
		return err
	}
	if spec.InstanceTypeRef != "" {
		if err := naming.ValidateResourceName(spec.InstanceTypeRef); err != nil {
			return err
		}
	}
	seenEnv := make(map[string]bool, len(spec.Env))
	for _, e := range spec.Env {
		if err := naming.ValidateEnvName(e.Name); err != nil {
			return err
		}
		if seenEnv[e.Name] {
			return fmt.Errorf("duplicate env name %q", e.Name)
		}
		seenEnv[e.Name] = true
	}
	taken := make([]string, 0, len(spec.SharedStorage)+len(spec.ModelMounts))
	for _, m := range spec.SharedStorage {
		if strings.TrimSpace(m.ClaimName) == "" {
			return fmt.Errorf("sharedStorage claimName is required")
		}
		if err := naming.ValidateSubPath(m.SubPath); err != nil {
			return err
		}
		if err := naming.ValidateMountPath(m.MountPath); err != nil {
			return err
		}
		if naming.PathOverlaps(m.MountPath, naming.PlatformShmPath) {
			return fmt.Errorf("sharedStorage mountPath %q overlaps %s", m.MountPath, naming.PlatformShmPath)
		}
		cleaned := path.Clean(m.MountPath)
		for _, prev := range taken {
			if naming.PathOverlaps(cleaned, prev) {
				return fmt.Errorf("sharedStorage mountPath %q overlaps %s", m.MountPath, prev)
			}
		}
		taken = append(taken, cleaned)
	}
	for _, m := range spec.ModelMounts {
		if err := naming.ValidateResourceName(m.ModelCache); err != nil {
			return err
		}
		if m.Namespace != "" {
			if err := naming.ValidateResourceName(m.Namespace); err != nil {
				return err
			}
		}
		mp := strings.TrimSpace(m.MountPath)
		if mp == "" {
			mp = "/models/" + m.ModelCache
		}
		if err := naming.ValidateMountPath(mp); err != nil {
			return err
		}
		if naming.PathOverlaps(mp, naming.PlatformShmPath) {
			return fmt.Errorf("modelMounts mountPath %q overlaps %s", mp, naming.PlatformShmPath)
		}
		cleaned := path.Clean(mp)
		for _, prev := range taken {
			if naming.PathOverlaps(cleaned, prev) {
				return fmt.Errorf("modelMounts mountPath %q overlaps %s", mp, prev)
			}
		}
		taken = append(taken, cleaned)
	}
	return nil
}

// TrialName returns a deterministic <=63 char child TrainTask name for sweep index idx.
func TrialName(groupName string, idx int) string {
	return naming.QualifiedName(groupName, "t-"+strconv.Itoa(idx))
}

// MemberName returns a deterministic <=63 char child TrainTask name for a named member.
func MemberName(groupName, memberName string) string {
	return naming.QualifiedName(groupName, memberName)
}
