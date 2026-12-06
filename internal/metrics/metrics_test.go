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

package metrics

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

const testMetricsNS = "ns-a"

func TestTaskCollectorEmitsExpectedGauges(t *testing.T) {
	s := runtime.NewScheme()
	_ = trainjobv1alpha1.AddToScheme(s)

	running := &trainjobv1alpha1.TrainTask{
		Name: "run-1", Namespace: testMetricsNS,
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Workers:   2,
			Resources: trainjobv1alpha1.WorkerResources{GPUsPerWorker: 8},
			RunID:     1,
		},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:             trainjobv1alpha1.PhaseRunning,
			RunID:             1,
			ExcludedNodes:     []string{"bad-1"},
			MeteredSeconds:    60,
			MeteredGPUSeconds: 960,
		},
	}
	failed := &trainjobv1alpha1.TrainTask{
		Name: "fail-1", Namespace: testMetricsNS,
		Spec: trainjobv1alpha1.TrainTaskSpec{Workers: 1, RunID: 1},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:         trainjobv1alpha1.PhaseFailed,
			RunID:         1,
			ExcludedNodes: []string{"bad-2"},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(running, failed).Build()
	reg := prometheus.NewRegistry()
	reg.MustRegister(&TaskCollector{reader: c})

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	got := map[string]float64{}
	for _, mf := range mfs {
		for _, m := range mf.GetMetric() {
			key := mf.GetName()
			for _, lp := range m.GetLabel() {
				key += "|" + lp.GetName() + "=" + lp.GetValue()
			}
			if m.GetGauge() != nil {
				got[key] = m.GetGauge().GetValue()
			} else if mf.GetType() == dto.MetricType_GAUGE {
				got[key] = m.GetGauge().GetValue()
			}
		}
	}

	if got["trainjob_active_gpus"] != 16 {
		t.Fatalf("active_gpus = %v, want 16", got["trainjob_active_gpus"])
	}
	if got["trainjob_excluded_nodes"] != 1 {
		t.Fatalf("excluded_nodes = %v, want 1 (only non-terminal)", got["trainjob_excluded_nodes"])
	}
	if got["trainjob_tasks|phase=Running"] != 1 || got["trainjob_tasks|phase=Failed"] != 1 {
		t.Fatalf("unexpected phase counts: %+v", got)
	}
	if got["trainjob_task_metered_gpu_seconds|name=run-1|namespace=ns-a|run_id=1"] != 960 {
		t.Fatalf("metered gpu seconds = %v, want 960", got["trainjob_task_metered_gpu_seconds|name=run-1|namespace=ns-a|run_id=1"])
	}
}

func TestTaskCollectorUsesEffectiveStatusResources(t *testing.T) {
	s := runtime.NewScheme()
	_ = trainjobv1alpha1.AddToScheme(s)

	// Spec keeps default 1 GPU, while resolved InstanceType has 8 GPUs.
	flavored := &trainjobv1alpha1.TrainTask{
		Name: "flavored-run", Namespace: testMetricsNS,
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Workers:         2,
			InstanceTypeRef: "gpu-5090-8x",
			Resources:       trainjobv1alpha1.WorkerResources{GPUsPerWorker: 1},
			RunID:           1,
		},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:     trainjobv1alpha1.PhaseRunning,
			RunID:     1,
			Resources: &trainjobv1alpha1.WorkerResources{GPUsPerWorker: 8, CPU: "125", Memory: "990Gi"},
		},
	}
	// Pure CPU flavor resolves to 0 GPUs even though spec defaults to 1.
	cpuOnly := &trainjobv1alpha1.TrainTask{
		Name: "cpu-run", Namespace: testMetricsNS,
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Workers:         4,
			InstanceTypeRef: "cpu-16c61g",
			Resources:       trainjobv1alpha1.WorkerResources{GPUsPerWorker: 1},
			RunID:           1,
		},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:     trainjobv1alpha1.PhaseRunning,
			RunID:     1,
			Resources: &trainjobv1alpha1.WorkerResources{GPUsPerWorker: 0, CPU: "16", Memory: "61Gi"},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(flavored, cpuOnly).Build()
	reg := prometheus.NewRegistry()
	reg.MustRegister(&TaskCollector{reader: c})

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() == "trainjob_active_gpus" {
			if got := mf.GetMetric()[0].GetGauge().GetValue(); got != 16 {
				t.Fatalf("active_gpus = %v, want 16 (2*8 + 4*0)", got)
			}
			return
		}
	}
	t.Fatal("trainjob_active_gpus metric not found")
}

func TestTaskCollectorLiveOpenSegmentAndTerminalPruning(t *testing.T) {
	s := runtime.NewScheme()
	_ = trainjobv1alpha1.AddToScheme(s)

	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	segStart := metav1.NewTime(now.Add(-100 * time.Second))
	oldDone := metav1.NewTime(now.Add(-2 * time.Hour))
	recentDone := metav1.NewTime(now.Add(-10 * time.Minute))

	live := &trainjobv1alpha1.TrainTask{
		Name: "live-open", Namespace: testMetricsNS,
		Spec: trainjobv1alpha1.TrainTaskSpec{Workers: 2, RunID: 1},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:            trainjobv1alpha1.PhaseRunning,
			RunID:            1,
			SegmentStartedAt: &segStart,
			Segments: []trainjobv1alpha1.RunSegment{{
				RunID: 1, Round: 1, StartedAt: &segStart, Workers: 2, GPUsPerWorker: 4,
			}},
		},
	}
	expiredTerminal := &trainjobv1alpha1.TrainTask{
		Name: "old-done", Namespace: testMetricsNS,
		Spec: trainjobv1alpha1.TrainTaskSpec{Workers: 1, RunID: 1},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:             trainjobv1alpha1.PhaseSucceeded,
			RunID:             1,
			CompletionTime:    &oldDone,
			MeteredSeconds:    300,
			MeteredGPUSeconds: 300,
		},
	}
	freshTerminal := &trainjobv1alpha1.TrainTask{
		Name: "recent-done", Namespace: testMetricsNS,
		Spec: trainjobv1alpha1.TrainTaskSpec{Workers: 1, RunID: 1},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:             trainjobv1alpha1.PhaseSucceeded,
			RunID:             1,
			CompletionTime:    &recentDone,
			MeteredSeconds:    50,
			MeteredGPUSeconds: 200,
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(live, expiredTerminal, freshTerminal).Build()
	reg := prometheus.NewRegistry()
	reg.MustRegister(&TaskCollector{reader: c, Now: func() time.Time { return now }})

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	got := map[string]float64{}
	for _, mf := range mfs {
		for _, m := range mf.GetMetric() {
			key := mf.GetName()
			for _, lp := range m.GetLabel() {
				key += "|" + lp.GetName() + "=" + lp.GetValue()
			}
			if m.GetGauge() != nil {
				got[key] = m.GetGauge().GetValue()
			}
		}
	}

	// Live open segment: 100s active wall-clock, 100s * 2 * 4 GPUs = 800 GPU-s.
	if got["trainjob_task_metered_seconds|name=live-open|namespace=ns-a|run_id=1"] != 100 {
		t.Fatalf("live metered_seconds = %v, want 100", got["trainjob_task_metered_seconds|name=live-open|namespace=ns-a|run_id=1"])
	}
	if got["trainjob_task_metered_gpu_seconds|name=live-open|namespace=ns-a|run_id=1"] != 800 {
		t.Fatalf("live metered_gpu_seconds = %v, want 800", got["trainjob_task_metered_gpu_seconds|name=live-open|namespace=ns-a|run_id=1"])
	}
	// Terminal task older than 1h is pruned from per-task series, while recent terminal remains.
	if _, exists := got["trainjob_task_metered_gpu_seconds|name=old-done|namespace=ns-a|run_id=1"]; exists {
		t.Fatal("expired terminal task (>1h) should be pruned from per-task metered series")
	}
	if got["trainjob_task_metered_gpu_seconds|name=recent-done|namespace=ns-a|run_id=1"] != 200 {
		t.Fatalf("recent terminal metered_gpu_seconds = %v, want 200", got["trainjob_task_metered_gpu_seconds|name=recent-done|namespace=ns-a|run_id=1"])
	}
	// Namespace aggregate includes all retained CRs (800 + 300 + 200 = 1300).
	if got["trainjob_namespace_metered_gpu_seconds|namespace=ns-a"] != 1300 {
		t.Fatalf("namespace_metered_gpu_seconds = %v, want 1300", got["trainjob_namespace_metered_gpu_seconds|namespace=ns-a"])
	}
}
