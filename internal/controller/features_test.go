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
	"fmt"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/metering"
	"github.com/scclabs/trainjob/internal/render"
)

type fakeLogTimestampReader struct {
	timestamps map[string]time.Time
	err        error
}

func (f *fakeLogTimestampReader) LastLogTimestamp(_ context.Context, _, podName, _ string) (time.Time, bool, error) {
	if f.err != nil {
		return time.Time{}, false, f.err
	}
	ts, ok := f.timestamps[podName]
	return ts, ok, nil
}

type captureMeteringSink struct {
	mu      sync.Mutex
	records []metering.Record
}

func (c *captureMeteringSink) Emit(_ context.Context, rec metering.Record) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.records = append(c.records, rec)
	return nil
}

const (
	testJobCompletionIndexAnn = "batch.kubernetes.io/job-completion-index"
	testIsoJobName            = "iso-job"
	testFailFastGroupName     = "exp-ff"
	testMetricGroupName       = "exp-metric"
	testFeatureBusybox        = "busybox:1.36"
	testFeatureEchoCmd        = "echo hi"
)

func TestStallDetectionLogic(t *testing.T) {
	base := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	segStart := metav1.NewTime(base)
	task := &trainjobv1alpha1.TrainTask{
		Name:      "stall-job",
		Namespace: "ml",
		Spec: trainjobv1alpha1.TrainTaskSpec{
			RunID:   1,
			Workers: 2,
			FaultTolerance: trainjobv1alpha1.FaultTolerance{
				StallDetection: &trainjobv1alpha1.StallDetectionSpec{
					Enabled:              true,
					LogInactivitySeconds: 120,
				},
			},
		},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:            trainjobv1alpha1.PhaseRunning,
			Round:            1,
			SegmentStartedAt: &segStart,
		},
	}
	const (
		pod0 = "stall-pod-0"
		pod1 = "stall-pod-1"
	)
	pods := []corev1.Pod{
		{Name: pod0, Annotations: map[string]string{testJobCompletionIndexAnn: "0"}},
		{Name: pod1, Annotations: map[string]string{testJobCompletionIndexAnn: "1"}},
	}

	// 1. Peer worker active prevents false positive even when rank-0 is quiet.
	r := &TrainTaskReconciler{
		LogTimestampReader: &fakeLogTimestampReader{
			timestamps: map[string]time.Time{
				pod0: base.Add(10 * time.Second),
				pod1: base.Add(170 * time.Second),
			},
		},
	}
	stalled, _, requeue := r.checkStall(context.Background(), task, pods, base.Add(180*time.Second))
	if stalled || requeue <= 0 {
		t.Fatalf("expected peer activity to prevent stall, got stalled=%v requeue=%v", stalled, requeue)
	}

	// 2. Both workers silent past threshold triggers stall detection.
	r2 := &TrainTaskReconciler{
		LogTimestampReader: &fakeLogTimestampReader{
			timestamps: map[string]time.Time{
				pod0: base.Add(10 * time.Second),
				pod1: base.Add(20 * time.Second),
			},
		},
	}
	stalled, summary, _ := r2.checkStall(context.Background(), task, pods, base.Add(200*time.Second))
	if !stalled || summary == "" {
		t.Fatalf("expected stall detection to trigger, got stalled=%v summary=%q", stalled, summary)
	}
}

func TestTaskNetworkPolicyAndMeteringFinalizer(t *testing.T) {
	scheme := testScheme(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	task := &trainjobv1alpha1.TrainTask{
		Name:      testIsoJobName,
		Namespace: "ml",
		UID:       "uid-iso",
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Image:   testFeatureBusybox,
			Command: []string{testFeatureEchoCmd},
			Workers: 1,
			RunID:   1,
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(task).WithObjects(task).Build()
	sink := &captureMeteringSink{}
	r := &TrainTaskReconciler{
		Client:                  c,
		Scheme:                  scheme,
		EnableTaskNetworkPolicy: true,
		MeteringSink:            sink,
		Now:                     func() time.Time { return now },
	}
	key := types.NamespacedName{Namespace: "ml", Name: testIsoJobName}

	// First reconcile adds metering finalizer.
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}
	// Second reconcile creates TrainingRuntime, TrainJob, and NetworkPolicy.
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("reconcile 2: %v", err)
	}
	var npList networkingv1.NetworkPolicyList
	if err := c.List(context.Background(), &npList, client.InNamespace("ml")); err != nil {
		t.Fatalf("list netpols: %v", err)
	}
	if len(npList.Items) != 1 || npList.Items[0].Spec.PodSelector.MatchLabels[render.TaskLabel] != testIsoJobName {
		t.Fatalf("expected 1 task NetworkPolicy, got %+v", npList.Items)
	}

	// Simulate an open segment, then delete task and verify finalizer flushes metering record.
	var cur trainjobv1alpha1.TrainTask
	if err := c.Get(context.Background(), key, &cur); err != nil {
		t.Fatalf("get task: %v", err)
	}
	segStart := metav1.NewTime(now)
	cur.Status.SegmentStartedAt = &segStart
	cur.Status.Segments = []trainjobv1alpha1.RunSegment{{
		RunID: 1, Round: 1, StartedAt: &segStart, Workers: 1, GPUsPerWorker: 2,
	}}
	if err := c.Status().Update(context.Background(), &cur); err != nil {
		t.Fatalf("status update: %v", err)
	}
	now = now.Add(45 * time.Second)
	if err := c.Delete(context.Background(), &cur); err != nil {
		t.Fatalf("delete task: %v", err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatalf("reconcile deletion: %v", err)
	}
	if len(sink.records) != 1 || sink.records[0].MeteredSeconds != 45 || sink.records[0].MeteredGPUSeconds != 90 {
		t.Fatalf("expected flushed metering record (45s/90gpu-s), got %+v", sink.records)
	}
}

func TestTrainTaskGroupFailFastAndMetrics(t *testing.T) {
	scheme := testScheme(t)
	maxPar := int32(1)
	grp := &trainjobv1alpha1.TrainTaskGroup{
		Name:      testFailFastGroupName,
		Namespace: "ml",
		UID:       "uid-grp",
		Spec: trainjobv1alpha1.TrainTaskGroupSpec{
			Template: trainjobv1alpha1.TrainTaskSpec{
				Image:   testFeatureBusybox,
				Command: []string{testFeatureEchoCmd},
				Workers: 1,
				RunID:   1,
			},
			Members: []trainjobv1alpha1.TrainTaskGroupMember{
				{Name: "m1"},
				{Name: "m2"},
				{Name: "m3"},
			},
			MaxParallelism: &maxPar,
			FailurePolicy:  &trainjobv1alpha1.GroupFailurePolicy{FailFast: true},
		},
	}
	failedChild := &trainjobv1alpha1.TrainTask{
		Name:      testFailFastGroupName + "-m1",
		Namespace: "ml",
		Labels:    map[string]string{GroupLabel: testFailFastGroupName},
		Spec:      grp.Spec.Template,
		Status:    trainjobv1alpha1.TrainTaskStatus{Phase: trainjobv1alpha1.PhaseFailed},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(grp, failedChild).
		WithObjects(grp, failedChild).Build()
	r := &TrainTaskGroupReconciler{Client: c, Scheme: scheme}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		Namespace: "ml", Name: testFailFastGroupName,
	}); err != nil {
		t.Fatalf("reconcile fail-fast group: %v", err)
	}
	var updated trainjobv1alpha1.TrainTaskGroup
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ml", Name: testFailFastGroupName}, &updated); err != nil {
		t.Fatalf("get group: %v", err)
	}
	if updated.Status.Phase != trainjobv1alpha1.GroupPhaseFailed {
		t.Fatalf("expected Failed phase after failFast, got %s", updated.Status.Phase)
	}
	var children trainjobv1alpha1.TrainTaskList
	if err := c.List(context.Background(), &children, client.InNamespace("ml")); err != nil {
		t.Fatalf("list children: %v", err)
	}
	if len(children.Items) != 1 {
		t.Fatalf("expected failFast to prevent creating remaining members, got %d children", len(children.Items))
	}

	// Metric ranking (Minimize loss).
	grpM := &trainjobv1alpha1.TrainTaskGroup{
		Name:      testMetricGroupName,
		Namespace: "ml",
		UID:       "uid-gm",
		Spec: trainjobv1alpha1.TrainTaskGroupSpec{
			Template: grp.Spec.Template,
			Members:  []trainjobv1alpha1.TrainTaskGroupMember{{Name: "a"}, {Name: "b"}},
			Metric:   &trainjobv1alpha1.GroupMetricSpec{Name: "val_loss", Direction: "Minimize"},
		},
	}
	tA := &trainjobv1alpha1.TrainTask{
		Name:      testMetricGroupName + "-a",
		Namespace: "ml",
		Labels:    map[string]string{GroupLabel: testMetricGroupName},
		Spec:      grp.Spec.Template,
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:   trainjobv1alpha1.PhaseSucceeded,
			Workers: []trainjobv1alpha1.WorkerPod{{Name: "pod-a", WorkerIndex: 0}},
		},
	}
	tB := &trainjobv1alpha1.TrainTask{
		Name:      testMetricGroupName + "-b",
		Namespace: "ml",
		Labels:    map[string]string{GroupLabel: testMetricGroupName},
		Spec:      grp.Spec.Template,
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:   trainjobv1alpha1.PhaseSucceeded,
			Workers: []trainjobv1alpha1.WorkerPod{{Name: "pod-b", WorkerIndex: 0}},
		},
	}
	c2 := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(grpM, tA, tB).WithObjects(grpM, tA, tB).Build()
	r2 := &TrainTaskGroupReconciler{
		Client: c2,
		Scheme: scheme,
		LogReader: func(_ context.Context, _, podName, _ string) (string, error) {
			if podName == "pod-a" {
				return `{"metric":{"name":"val_loss","value":0.42}}`, nil
			}
			if podName == "pod-b" {
				return `{"metric":{"name":"val_loss","value":0.18}}`, nil
			}
			return "", fmt.Errorf("unknown pod")
		},
	}
	if _, err := r2.Reconcile(context.Background(), ctrl.Request{
		Namespace: "ml", Name: testMetricGroupName,
	}); err != nil {
		t.Fatalf("reconcile metric group: %v", err)
	}
	var updatedM trainjobv1alpha1.TrainTaskGroup
	if err := c2.Get(context.Background(), types.NamespacedName{Namespace: "ml", Name: testMetricGroupName}, &updatedM); err != nil {
		t.Fatalf("get metric group: %v", err)
	}
	if updatedM.Status.BestTrial == nil || updatedM.Status.BestTrial.TaskName != testMetricGroupName+"-b" || updatedM.Status.BestTrial.Metric.Value != "0.18" {
		t.Fatalf("expected bestTrial %s-b (0.18), got %+v", testMetricGroupName, updatedM.Status.BestTrial)
	}
}
