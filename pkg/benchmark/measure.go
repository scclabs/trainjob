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

// Package benchmark parses benchmark output (nccl-tests and structured JSON
// metric lines), generates child task names, and computes scaling efficiency.
package benchmark

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	trainpilotv1alpha1 "github.com/wutz/trainpilot/api/v1alpha1"
)

const (
	ncclSummaryLabel = "Avg bus bandwidth"
	defaultNCCLUnit  = "GB/s"
	maxName          = 63
)

// DefaultCommand returns the default launcher command when BenchmarkSuite.Spec.Command is unset.
func DefaultCommand() []string {
	return []string{"all_reduce_perf -b 8M -e 256M -f 2 -g 1"}
}

// StepTaskName returns a deterministic <=63 char TrainTask name for a worker count rung.
func StepTaskName(suiteName string, workers int32) string {
	suffix := "-w" + strconv.Itoa(int(workers))
	full := suiteName + suffix
	if len(full) <= maxName {
		return full
	}
	sum := sha256.Sum256([]byte(suiteName + "/" + suffix))
	hash := hex.EncodeToString(sum[:4])
	tail := "-" + hash + suffix
	headLen := max(maxName-len(tail), 1)
	head := strings.TrimRight(suiteName[:headLen], "-")
	if head == "" {
		head = "b"
	}
	return head + tail
}

// ParseMetric extracts the last reported benchmark measurement from container output.
func ParseMetric(output string) (*trainpilotv1alpha1.BenchmarkMetric, bool) {
	for _, raw := range slices.Backward(strings.Split(output, "\n")) {
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "{") {
			if m, ok := parseJSONMarker(line); ok {
				return m, true
			}
			continue
		}
		if m, ok := parseNCCLSummary(line); ok {
			return m, true
		}
	}
	return nil, false
}

func parseJSONMarker(line string) (*trainpilotv1alpha1.BenchmarkMetric, bool) {
	var envelope struct {
		Metric *struct {
			Name  string `json:"name"`
			Value any    `json:"value"`
			Unit  string `json:"unit"`
		} `json:"metric"`
	}
	if err := json.Unmarshal([]byte(line), &envelope); err != nil || envelope.Metric == nil {
		return nil, false
	}
	if strings.TrimSpace(envelope.Metric.Name) == "" {
		return nil, false
	}
	var valStr string
	switch v := envelope.Metric.Value.(type) {
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, false
		}
		valStr = strconv.FormatFloat(v, 'f', -1, 64)
	case string:
		parsed, ok := ParseFloat(v)
		if !ok {
			return nil, false
		}
		valStr = strconv.FormatFloat(parsed, 'f', -1, 64)
	default:
		return nil, false
	}
	return &trainpilotv1alpha1.BenchmarkMetric{
		Name:  strings.TrimSpace(envelope.Metric.Name),
		Value: valStr,
		Unit:  strings.TrimSpace(envelope.Metric.Unit),
	}, true
}

func parseNCCLSummary(line string) (*trainpilotv1alpha1.BenchmarkMetric, bool) {
	trimmed := strings.TrimSpace(strings.TrimPrefix(line, "#"))
	_, rest, found := strings.Cut(trimmed, ncclSummaryLabel)
	if !found {
		return nil, false
	}
	_, afterColon, ok := strings.Cut(rest, ":")
	if !ok {
		return nil, false
	}
	fields := strings.Fields(afterColon)
	if len(fields) == 0 {
		return nil, false
	}
	val, ok := ParseFloat(fields[0])
	if !ok {
		return nil, false
	}
	return &trainpilotv1alpha1.BenchmarkMetric{
		Name:  "avg-bus-bandwidth",
		Value: strconv.FormatFloat(val, 'f', -1, 64),
		Unit:  defaultNCCLUnit,
	}, true
}

// ParseFloat parses a finite floating-point metric string.
func ParseFloat(s string) (float64, bool) {
	v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	return v, true
}

// ComputeScalingEfficiency computes per-worker normalized scaling efficiency
// percent as ((currentValue / currentWorkers) / (baselineValue / baselineWorkers)) * 100.
func ComputeScalingEfficiency(
	baselineValue float64,
	baselineWorkers int32,
	currentValue float64,
	currentWorkers int32,
) string {
	if baselineWorkers <= 0 || currentWorkers <= 0 || baselineValue <= 0 || currentValue < 0 {
		return ""
	}
	basePerWorker := baselineValue / float64(baselineWorkers)
	curPerWorker := currentValue / float64(currentWorkers)
	eff := (curPerWorker / basePerWorker) * 100
	if math.IsNaN(eff) || math.IsInf(eff, 0) {
		return ""
	}
	return fmt.Sprintf("%.2f", eff)
}
