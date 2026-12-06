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

package ui

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

const (
	testTrainImage = "pytorch:2.5"
	testTrainCmd   = "python train.py"
)

func TestHealthzAndIndex(t *testing.T) {
	s := runtime.NewScheme()
	_ = trainjobv1alpha1.AddToScheme(s)
	h := Handler(fake.NewClientBuilder().WithScheme(s).Build())

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
		t.Fatalf("/healthz unexpected response: %d %q", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodGet, "/", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "TrainJob") {
		t.Fatalf("/ unexpected response: %d", rec.Code)
	}
	if rec.Header().Get("X-Content-Type-Options") != "nosniff" || rec.Header().Get("X-Frame-Options") != "DENY" {
		t.Fatalf("missing security headers: %+v", rec.Header())
	}

	req = httptest.NewRequest(http.MethodPost, "/api/tasks", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /api/tasks = %d, want 405", rec.Code)
	}
}

func TestAPITasksLiveMeteringAndDefaultQueue(t *testing.T) {
	s := runtime.NewScheme()
	_ = trainjobv1alpha1.AddToScheme(s)
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	segStart := metav1.NewTime(now.Add(-120 * time.Second))

	t1 := &trainjobv1alpha1.TrainTask{
		Name:              "older-job",
		Namespace:         "ns-a",
		Labels:            map[string]string{render.QueueNameLabel: "gpu"},
		CreationTimestamp: metav1.NewTime(time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)),
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Image:     testTrainImage,
			Command:   []string{testTrainCmd},
			Workers:   2,
			Resources: trainjobv1alpha1.WorkerResources{GPUsPerWorker: 8},
			RunID:     1,
		},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:            trainjobv1alpha1.PhaseRunning,
			Round:            1,
			SegmentStartedAt: &segStart,
			Segments: []trainjobv1alpha1.RunSegment{{
				RunID: 1, Round: 1, StartedAt: &segStart, Workers: 2, GPUsPerWorker: 8,
			}},
			Workers: []trainjobv1alpha1.WorkerPod{
				{Name: "p0", Node: "n0", Phase: "Running", Ready: true},
				{Name: "p1", Node: "n1", Phase: "Running", Ready: false},
			},
		},
	}
	t2 := &trainjobv1alpha1.TrainTask{
		Name:              "newer-job",
		Namespace:         "ns-b",
		CreationTimestamp: metav1.NewTime(time.Date(2026, 4, 1, 11, 0, 0, 0, time.UTC)),
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Image:   "busybox:1.36",
			Command: []string{"echo hi"},
			Workers: 1,
			RunID:   1,
		},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase:         trainjobv1alpha1.PhaseFailed,
			Reason:        trainjobv1alpha1.ReasonExitCode,
			ExcludedNodes: []string{"bad-node"},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(t1, t2).Build()
	h := HandlerWithConfig(c, Config{
		DefaultQueueName: "default-queue",
		Now:              func() time.Time { return now },
	})

	req := httptest.NewRequest(http.MethodGet, "/api/tasks", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/tasks status = %d", rec.Code)
	}

	var resp struct {
		GeneratedAt string     `json:"generatedAt"`
		Tasks       []taskView `json:"tasks"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(resp.Tasks) != 2 {
		t.Fatalf("got %d tasks, want 2", len(resp.Tasks))
	}
	// Newer task had no queue label -> inherits DefaultQueueName.
	if resp.Tasks[0].Name != "newer-job" || resp.Tasks[0].QueueName != "default-queue" {
		t.Fatalf("first task mismatch: %+v", resp.Tasks[0])
	}
	// Older task has an open segment of 120s on 2x8 GPUs = 1920 GPU-s computed live!
	if resp.Tasks[1].Name != "older-job" ||
		resp.Tasks[1].ReadyWorkers != 1 ||
		resp.Tasks[1].MeteredSeconds != 120 ||
		resp.Tasks[1].MeteredGPUSeconds != 1920 ||
		resp.Tasks[1].QueueName != "gpu" {
		t.Fatalf("second task mismatch: %+v", resp.Tasks[1])
	}
}

func TestAPITasksEnforceDefaultQueue(t *testing.T) {
	s := runtime.NewScheme()
	_ = trainjobv1alpha1.AddToScheme(s)
	optOutTask := &trainjobv1alpha1.TrainTask{
		Name:      "opt-out",
		Namespace: "ns-a",
		Labels:    map[string]string{render.QueueNameLabel: render.NoQueue},
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Image:   testTrainImage,
			Command: []string{testTrainCmd},
			Workers: 1,
			RunID:   1,
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(optOutTask).Build()
	h := HandlerWithConfig(c, Config{
		DefaultQueueName:    "enforced-q",
		EnforceDefaultQueue: true,
	})

	req := httptest.NewRequest(http.MethodGet, "/api/tasks", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/tasks status = %d", rec.Code)
	}
	var resp struct {
		Tasks []taskView `json:"tasks"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(resp.Tasks) != 1 || resp.Tasks[0].QueueName != "enforced-q" {
		t.Fatalf("EnforceDefaultQueue not reflected in dashboard view: %+v", resp.Tasks)
	}
}
