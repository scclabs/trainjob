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

package benchmark

import "testing"

func TestParseMetricNCCLAndJSON(t *testing.T) {
	ncclOut := `
# nThread 1 nGpus 8 minBytes 8388608 maxBytes 268435456
# Out of bounds values : 0 OK
# Avg bus bandwidth    : 312.45 OK
`
	m, ok := ParseMetric(ncclOut)
	if !ok || m.Name != "avg-bus-bandwidth" || m.Value != "312.45" || m.Unit != "GB/s" {
		t.Fatalf("ParseMetric(nccl) = %+v, ok=%v", m, ok)
	}

	jsonOut := `
starting warmup...
{"metric":{"name":"tokens-per-second","value":1024.5,"unit":"tok/s"}}
{"metric":{"name":"tokens-per-second","value":1450.25,"unit":"tok/s"}}
`
	jm, ok := ParseMetric(jsonOut)
	if !ok || jm.Name != "tokens-per-second" || jm.Value != "1450.25" || jm.Unit != "tok/s" {
		t.Fatalf("ParseMetric(json) = %+v, ok=%v", jm, ok)
	}

	if _, ok := ParseMetric("no measurements printed\n"); ok {
		t.Fatal("expected ParseMetric to return false when no metric present")
	}
}

func TestComputeScalingEfficiencyAndNames(t *testing.T) {
	if got := ComputeScalingEfficiency(100, 1, 360, 4); got != "90.00" {
		t.Fatalf("ComputeScalingEfficiency = %q, want 90.00", got)
	}
	if got := ComputeScalingEfficiency(0, 1, 100, 2); got != "" {
		t.Fatalf("expected empty efficiency on zero baseline, got %q", got)
	}
	name := StepTaskName("very-long-cluster-nccl-benchmark-suite-with-many-chars-alpha", 64)
	if len(name) > maxName {
		t.Fatalf("StepTaskName exceeds 63 chars: %d (%q)", len(name), name)
	}
}
