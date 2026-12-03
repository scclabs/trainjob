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
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
)

const maxFailureSummaryLen = 2048

// NodeConditionRule matches a NodeCondition that marks a node unhealthy.
//
// Flag syntax: "ConditionType" (unhealthy when status is True, matching
// node-problem-detector style problem conditions) or "ConditionType=False" /
// "ConditionType=True" (explicit unhealthy status, e.g. "GPUHealthy=False").
type NodeConditionRule struct {
	Type            corev1.NodeConditionType
	UnhealthyStatus corev1.ConditionStatus
}

// NodeTaintRule matches a Node taint that marks a node unhealthy/quarantined.
//
// Flag syntax: "key" (matches any value) or "key=value" (matches exact value).
type NodeTaintRule struct {
	Key      string
	Value    string
	HasValue bool
}

// ParseNodeConditionRules parses flag entries into NodeConditionRules. An
// unrecognised status is an error rather than a silent default, so a typo in
// the flag cannot turn a health rule into its opposite.
func ParseNodeConditionRules(entries []string) ([]NodeConditionRule, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	rules := make([]NodeConditionRule, 0, len(entries))
	for _, raw := range entries {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		condType, statusStr, hasEq := strings.Cut(s, "=")
		condType = strings.TrimSpace(condType)
		if condType == "" {
			return nil, fmt.Errorf("node condition rule %q has an empty type", raw)
		}
		status := corev1.ConditionTrue
		if hasEq {
			switch strings.ToLower(strings.TrimSpace(statusStr)) {
			case "true":
				status = corev1.ConditionTrue
			case "false":
				status = corev1.ConditionFalse
			case "unknown":
				status = corev1.ConditionUnknown
			default:
				return nil, fmt.Errorf("node condition rule %q: status must be True, False or Unknown", raw)
			}
		}
		rules = append(rules, NodeConditionRule{
			Type:            corev1.NodeConditionType(condType),
			UnhealthyStatus: status,
		})
	}
	return rules, nil
}

// ParseNodeTaintRules parses flag entries into NodeTaintRules.
func ParseNodeTaintRules(entries []string) ([]NodeTaintRule, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	rules := make([]NodeTaintRule, 0, len(entries))
	for _, raw := range entries {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		key, val, hasEq := strings.Cut(s, "=")
		key = strings.TrimSpace(key)
		if key == "" {
			return nil, fmt.Errorf("node taint rule %q has an empty key", raw)
		}
		rules = append(rules, NodeTaintRule{
			Key:      key,
			Value:    strings.TrimSpace(val),
			HasValue: hasEq,
		})
	}
	return rules, nil
}

// isNodeUnhealthy reports whether the node fails the standard NodeReady check
// or matches any operator-configured unhealthy condition or taint rule.
func (r *TrainTaskReconciler) isNodeUnhealthy(n *corev1.Node, now time.Time) bool {
	if nodeUnhealthy(n, now) {
		return true
	}
	for _, rule := range r.UnhealthyNodeConditions {
		for _, c := range n.Status.Conditions {
			if c.Type == rule.Type && c.Status == rule.UnhealthyStatus {
				return true
			}
		}
	}
	for _, rule := range r.UnhealthyNodeTaints {
		for _, t := range n.Spec.Taints {
			if t.Key == rule.Key && (!rule.HasValue || t.Value == rule.Value) {
				return true
			}
		}
	}
	return false
}

// extractFailureSummary returns the termination message of the container that
// failed first in the round, trimmed and bounded in size. Picking the earliest
// failure matters for collective jobs: once one rank dies, its peers abort with
// NCCL/teardown noise (often exit 137/143), which would bury the root cause.
func extractFailureSummary(pods []corev1.Pod) string {
	var (
		best     string
		bestTime time.Time
		found    bool
	)
	for i := range pods {
		for _, cs := range pods[i].Status.ContainerStatuses {
			term := cs.State.Terminated
			if term == nil {
				continue
			}
			if term.ExitCode == 0 && pods[i].Status.Phase != corev1.PodFailed {
				continue
			}
			msg := strings.TrimSpace(term.Message)
			if msg == "" {
				continue
			}
			finished := term.FinishedAt.Time
			// Zero timestamps sort last so a dated failure always wins.
			if found && (finished.IsZero() || (!bestTime.IsZero() && !finished.Before(bestTime))) {
				continue
			}
			best, bestTime, found = msg, finished, true
		}
	}
	return truncateSummary(best)
}

// truncateSummary keeps the tail of msg within maxFailureSummaryLen bytes,
// starting at a line boundary when possible and never splitting a UTF-8 rune.
func truncateSummary(msg string) string {
	if len(msg) <= maxFailureSummaryLen {
		return msg
	}
	cut := len(msg) - maxFailureSummaryLen
	for cut < len(msg) && !utf8.RuneStart(msg[cut]) {
		cut++
	}
	msg = msg[cut:]
	if idx := strings.IndexByte(msg, '\n'); idx >= 0 && idx < len(msg)-1 {
		msg = msg[idx+1:]
	}
	return "..." + msg
}
