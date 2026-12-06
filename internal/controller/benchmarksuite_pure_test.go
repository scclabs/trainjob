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
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
	"github.com/scclabs/trainjob/pkg/benchmark"
)

func TestSortedUniqueCounts(t *testing.T) {
	tests := []struct {
		name string
		in   []int32
		want []int32
	}{
		{"nil input", nil, nil},
		{"single value", []int32{8}, []int32{8}},
		{"sorted and deduplicated", []int32{4, 1, 4, 2, 1}, []int32{1, 2, 4}},
		{"already ascending unique", []int32{1, 2, 4, 8}, []int32{1, 2, 4, 8}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in := slices.Clone(tt.in)
			got := sortedUniqueCounts(in)
			if !slices.Equal(got, tt.want) {
				t.Fatalf("sortedUniqueCounts(%v) = %v, want %v", tt.in, got, tt.want)
			}
			if !slices.Equal(in, tt.in) {
				t.Fatalf("sortedUniqueCounts mutated its input: %v -> %v", tt.in, in)
			}
		})
	}
}

func metric(value string) *trainjobv1alpha1.BenchmarkMetric {
	return &trainjobv1alpha1.BenchmarkMetric{Name: "avg-bus-bandwidth", Value: value, Unit: "GB/s"}
}

func TestRecomputeBenchmarkAggregates(t *testing.T) {
	tests := []struct {
		name       string
		results    []trainjobv1alpha1.BenchmarkScaleResult
		wantEff    []string
		wantBest   *int32 // worker count of BestMetric, nil means no best
		wantBestVl string
	}{
		{
			name: "linear scaling yields 90 percent and best is largest value",
			results: []trainjobv1alpha1.BenchmarkScaleResult{
				{Workers: 1, Metric: metric("100")},
				{Workers: 2, Metric: metric("180")},
				{Workers: 4, Metric: metric("360")},
			},
			wantEff:    []string{testEffBase, testEff90, testEff90},
			wantBest:   new(int32(4)),
			wantBestVl: "360",
		},
		{
			name: "results without metric are skipped and do not become baseline",
			results: []trainjobv1alpha1.BenchmarkScaleResult{
				{Workers: 1},
				{Workers: 2, Metric: metric("180")},
				{Workers: 4, Metric: metric("300")},
			},
			wantEff:    []string{"", testEffBase, "83.33"},
			wantBest:   new(int32(4)),
			wantBestVl: "300",
		},
		{
			name: "unparseable metric value is skipped",
			results: []trainjobv1alpha1.BenchmarkScaleResult{
				{Workers: 1, Metric: metric("NaN-ish")},
				{Workers: 2, Metric: metric("50")},
			},
			wantEff:    []string{"", testEffBase},
			wantBest:   new(int32(2)),
			wantBestVl: "50",
		},
		{
			name: "tie keeps the earliest result as best",
			results: []trainjobv1alpha1.BenchmarkScaleResult{
				{Workers: 1, Metric: metric("100")},
				{Workers: 2, Metric: metric("100")},
			},
			wantEff:    []string{testEffBase, "50.00"},
			wantBest:   new(int32(1)),
			wantBestVl: "100",
		},
		{
			name: "no metrics at all leaves best nil",
			results: []trainjobv1alpha1.BenchmarkScaleResult{
				{Workers: 1, Phase: trainjobv1alpha1.PhaseFailed},
			},
			wantEff:  []string{""},
			wantBest: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			suite := &trainjobv1alpha1.BenchmarkSuite{
				Status: trainjobv1alpha1.BenchmarkSuiteStatus{Results: tt.results},
			}
			recomputeBenchmarkAggregates(suite)
			for i, want := range tt.wantEff {
				if got := suite.Status.Results[i].ScalingEfficiencyPercent; got != want {
					t.Fatalf("results[%d] efficiency = %q, want %q", i, got, want)
				}
			}
			if tt.wantBest == nil {
				if suite.Status.BestMetric != nil {
					t.Fatalf("bestMetric = %+v, want nil", suite.Status.BestMetric)
				}
				return
			}
			best := suite.Status.BestMetric
			if best == nil || best.Workers != *tt.wantBest || best.Metric == nil || best.Metric.Value != tt.wantBestVl {
				t.Fatalf("bestMetric = %+v, want workers=%d value=%s", best, *tt.wantBest, tt.wantBestVl)
			}
		})
	}
}

func TestBuildStepTrainTask(t *testing.T) {
	suite := &trainjobv1alpha1.BenchmarkSuite{
		Name:        testSuiteName,
		Namespace:   testNamespace,
		Labels:      map[string]string{testWorkspaceLabel: "ws-1", "team": "infra", "kueue.x-k8s.io/queue-name": testQueueName},
		Annotations: map[string]string{testPriorityKey: testPriorityHigh, testNoteKey: "drop-me"},
		Spec: trainjobv1alpha1.BenchmarkSuiteSpec{
			Template: trainjobv1alpha1.TrainTaskSpec{
				Image:            "ghcr.io/scclabs/nccl-bench:v1",
				Command:          []string{testBenchCommand},
				InstanceTypeRef:  testInstanceType,
				ImagePullSecrets: []corev1.LocalObjectReference{{Name: "regcred"}},
				NodeSelector:     map[string]string{"pool": "bench-pool"},
				Tolerations:      []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpExists}},
				ModelMounts:      []trainjobv1alpha1.ModelMountSpec{{ModelCache: "qwen-7b"}},
				Env:              []corev1.EnvVar{{Name: "NCCL_DEBUG", Value: "INFO"}},
				EnvFrom:          []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{Name: "bench-env"}}},
			},
			WorkerCounts: []int32{4},
		},
	}
	const taskName = "nccl-w4"
	task := buildStepTrainTask(suite, 4, taskName)

	if task.Name != taskName || task.Namespace != testNamespace {
		t.Fatalf("name/namespace = %s/%s", task.Namespace, task.Name)
	}
	if task.Labels[BenchmarkSuiteLabel] != testSuiteName {
		t.Fatalf("missing benchmark-suite label: %+v", task.Labels)
	}
	if task.Labels[testWorkspaceLabel] != "ws-1" || task.Labels["kueue.x-k8s.io/queue-name"] != testQueueName {
		t.Fatalf("workspace/kueue labels not propagated: %+v", task.Labels)
	}
	if _, ok := task.Labels["team"]; ok {
		t.Fatalf("unrelated label leaked into child: %+v", task.Labels)
	}
	if task.Annotations[testPriorityKey] != testPriorityHigh {
		t.Fatalf("kueue annotation not propagated: %+v", task.Annotations)
	}
	if _, ok := task.Annotations[testNoteKey]; ok {
		t.Fatalf("non-kueue annotation leaked into child: %+v", task.Annotations)
	}
	if task.Spec.Workers != 4 || task.Spec.Image != suite.Spec.Template.Image || task.Spec.InstanceTypeRef != testInstanceType {
		t.Fatalf("spec not copied: %+v", task.Spec)
	}
	if task.Spec.TTLSecondsAfterFinished == nil || *task.Spec.TTLSecondsAfterFinished <= 0 {
		t.Fatalf("benchmark step task must set a positive TTLSecondsAfterFinished, got %v", task.Spec.TTLSecondsAfterFinished)
	}
	if !slices.Equal(task.Spec.Command, []string{testBenchCommand}) {
		t.Fatalf("command = %v", task.Spec.Command)
	}
	if len(task.Spec.Env) != 1 || task.Spec.Env[0].Name != "NCCL_DEBUG" {
		t.Fatalf("env = %+v", task.Spec.Env)
	}
	if len(task.Spec.ImagePullSecrets) != 1 || task.Spec.ImagePullSecrets[0].Name != "regcred" {
		t.Fatalf("imagePullSecrets = %+v", task.Spec.ImagePullSecrets)
	}
	if task.Spec.NodeSelector["pool"] != "bench-pool" || len(task.Spec.Tolerations) != 1 {
		t.Fatalf("scheduling not copied: nodeSelector=%v tolerations=%+v", task.Spec.NodeSelector, task.Spec.Tolerations)
	}
	if len(task.Spec.ModelMounts) != 1 || task.Spec.ModelMounts[0].ModelCache != "qwen-7b" || len(task.Spec.EnvFrom) != 1 {
		t.Fatalf("modelMounts/envFrom not copied: %+v / %+v", task.Spec.ModelMounts, task.Spec.EnvFrom)
	}

	// Slices must be cloned, not aliased to the suite spec.
	suite.Spec.Template.Command[0] = "mutated"
	suite.Spec.Template.Env[0].Value = "mutated"
	if task.Spec.Command[0] != testBenchCommand || task.Spec.Env[0].Value != "INFO" {
		t.Fatalf("child spec aliases suite slices: %+v", task.Spec)
	}
}

func TestBuildStepTrainTaskDefaultCommand(t *testing.T) {
	suite := &trainjobv1alpha1.BenchmarkSuite{
		Name: testSuiteName, Namespace: testNamespace,
		Spec: trainjobv1alpha1.BenchmarkSuiteSpec{
			Template:     trainjobv1alpha1.TrainTaskSpec{Image: "img"},
			WorkerCounts: []int32{1},
		},
	}
	task := buildStepTrainTask(suite, 1, "nccl-w1")
	if !slices.Equal(task.Spec.Command, benchmark.DefaultCommand()) {
		t.Fatalf("command = %v, want default %v", task.Spec.Command, benchmark.DefaultCommand())
	}
	if task.Annotations != nil {
		t.Fatalf("annotations = %+v, want nil when no kueue annotations", task.Annotations)
	}
	if _, ok := task.Labels[render.WorkspaceLabelPrefix+"name"]; ok {
		t.Fatalf("unexpected workspace label on bare suite: %+v", task.Labels)
	}
}

func TestEqualSuiteStatus(t *testing.T) {
	base := func() *trainjobv1alpha1.BenchmarkSuiteStatus {
		return &trainjobv1alpha1.BenchmarkSuiteStatus{
			Phase:              trainjobv1alpha1.BenchmarkPhaseRunning,
			CurrentWorkers:     2,
			ObservedGeneration: 1,
			Results:            []trainjobv1alpha1.BenchmarkScaleResult{{Workers: 1, TaskName: testStepTaskW1, Metric: metric("100")}},
			BestMetric:         &trainjobv1alpha1.BenchmarkScaleResult{TaskName: testStepTaskW1, Metric: metric("100")},
		}
	}
	withCond := func(f func(c *metav1.Condition)) *trainjobv1alpha1.BenchmarkSuiteStatus {
		s := base()
		c := metav1.Condition{
			Type: condBenchmarkReady, Status: metav1.ConditionFalse, Reason: "RunningStep",
			Message: "Running benchmark step", ObservedGeneration: 1,
		}
		f(&c)
		s.Conditions = []metav1.Condition{c}
		return s
	}
	withTime := func(t metav1.Time) *trainjobv1alpha1.BenchmarkSuiteStatus {
		s := base()
		s.Conditions = []metav1.Condition{{Type: condBenchmarkReady, Status: metav1.ConditionFalse, LastTransitionTime: t}}
		return s
	}
	tests := []struct {
		name string
		mut  func(s *trainjobv1alpha1.BenchmarkSuiteStatus)
		a, b *trainjobv1alpha1.BenchmarkSuiteStatus
		nilB bool
		want bool
	}{
		{name: "identical", mut: func(*trainjobv1alpha1.BenchmarkSuiteStatus) {}, want: true},
		{name: "phase differs", mut: func(s *trainjobv1alpha1.BenchmarkSuiteStatus) { s.Phase = trainjobv1alpha1.BenchmarkPhaseFailed }},
		{name: "current workers differ", mut: func(s *trainjobv1alpha1.BenchmarkSuiteStatus) { s.CurrentWorkers = 4 }},
		{name: "observed generation differs", mut: func(s *trainjobv1alpha1.BenchmarkSuiteStatus) { s.ObservedGeneration = 2 }},
		{name: "result appended", mut: func(s *trainjobv1alpha1.BenchmarkSuiteStatus) {
			s.Results = append(s.Results, trainjobv1alpha1.BenchmarkScaleResult{Workers: 4})
		}},
		{name: "best metric value differs", mut: func(s *trainjobv1alpha1.BenchmarkSuiteStatus) {
			s.BestMetric = &trainjobv1alpha1.BenchmarkScaleResult{TaskName: testStepTaskW1, Metric: metric("120")}
		}},
		{name: "best metric cleared", mut: func(s *trainjobv1alpha1.BenchmarkSuiteStatus) { s.BestMetric = nil }},
		{name: "result content differs same count", a: base(), b: func() *trainjobv1alpha1.BenchmarkSuiteStatus {
			s := base()
			s.Results[0].Metric = metric("120")
			return s
		}(), want: false},
		{name: "condition reason differs", a: withCond(func(c *metav1.Condition) { c.Reason = "RunningStep" }), b: withCond(func(c *metav1.Condition) { c.Reason = "StepFailed" }), want: false},
		{name: "condition message differs", a: withCond(func(c *metav1.Condition) { c.Message = "a" }), b: withCond(func(c *metav1.Condition) { c.Message = "b" }), want: false},
		{name: "condition status differs", a: withCond(func(c *metav1.Condition) { c.Status = metav1.ConditionFalse }), b: withCond(func(c *metav1.Condition) { c.Status = metav1.ConditionTrue }), want: false},
		{name: "only last transition time differs", a: withTime(metav1.NewTime(time.Unix(100, 0))), b: withTime(metav1.NewTime(time.Unix(200, 0))), want: true},
		{name: "nil on one side", mut: func(*trainjobv1alpha1.BenchmarkSuiteStatus) {}, nilB: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := base()
			b := base()
			if tt.a != nil {
				a = tt.a
			}
			if tt.b != nil {
				b = tt.b
			} else {
				tt.mut(b)
			}
			if tt.nilB {
				b = nil
			}
			if got := equalSuiteStatus(a, b); got != tt.want {
				t.Fatalf("equalSuiteStatus = %v, want %v", got, tt.want)
			}
		})
	}
	if !equalSuiteStatus(nil, nil) {
		t.Fatal("two nil statuses should be equal")
	}
}

func TestFindRankZeroPodName(t *testing.T) {
	const taskName = "rank-task"
	ptask := func(workers ...trainjobv1alpha1.WorkerPod) *trainjobv1alpha1.TrainTask {
		return &trainjobv1alpha1.TrainTask{
			Name: taskName, Namespace: testNamespace,
			Status: trainjobv1alpha1.TrainTaskStatus{Workers: workers},
		}
	}
	pod := func(name, index string) *corev1.Pod {
		return &corev1.Pod{
			Name: name, Namespace: testNamespace,
			Labels:      map[string]string{render.TaskLabel: taskName},
			Annotations: map[string]string{"batch.kubernetes.io/job-completion-index": index},
		}
	}
	tests := []struct {
		name string
		task *trainjobv1alpha1.TrainTask
		pods []client.Object
		want string
	}{
		{
			name: "status worker index zero wins without listing pods",
			task: ptask(trainjobv1alpha1.WorkerPod{Name: "from-status", WorkerIndex: 0}),
			want: "from-status",
		},
		{
			name: "pod with completion index zero is chosen",
			task: ptask(),
			pods: []client.Object{pod("p-1", "1"), pod("p-0", "0")},
			want: "p-0",
		},
		{
			name: "falls back to first pod when no index zero exists",
			task: ptask(),
			pods: []client.Object{pod("p-only", "3")},
			want: "p-only",
		},
		{
			name: "no pods yields empty name",
			task: ptask(),
			want: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := testScheme(t)
			c := fake.NewClientBuilder().WithScheme(s).WithObjects(tt.pods...).Build()
			if got := findRankZeroPodName(context.Background(), c, tt.task); got != tt.want {
				t.Fatalf("findRankZeroPodName = %q, want %q", got, tt.want)
			}
		})
	}
}
