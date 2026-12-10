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
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

func TestDashboardExtendedEndpoints(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = trainjobv1alpha1.AddToScheme(scheme)

	const (
		job1Name = "job-1"
		teamA    = "team-a"
	)
	t1 := &trainjobv1alpha1.TrainTask{
		Name:      job1Name,
		Namespace: teamA,
		Spec:      trainjobv1alpha1.TrainTaskSpec{Image: "img", Command: []string{"echo"}, Workers: 1, RunID: 1},
		Status:    trainjobv1alpha1.TrainTaskStatus{Phase: trainjobv1alpha1.PhaseRunning, InstanceType: "h100-8x"},
	}
	t2 := &trainjobv1alpha1.TrainTask{
		Name:      "job-2",
		Namespace: "team-b",
		Spec:      trainjobv1alpha1.TrainTaskSpec{Image: "img", Command: []string{"echo"}, Workers: 1, RunID: 1},
		Status:    trainjobv1alpha1.TrainTaskStatus{Phase: trainjobv1alpha1.PhaseSucceeded},
	}
	grp := &trainjobv1alpha1.TrainTaskGroup{
		Name:      "grp-1",
		Namespace: teamA,
		Status:    trainjobv1alpha1.TrainTaskGroupStatus{Phase: trainjobv1alpha1.GroupPhaseRunning, TotalTasks: 4},
	}
	bench := &trainjobv1alpha1.BenchmarkSuite{
		Name:      "bench-1",
		Namespace: teamA,
		Spec:      trainjobv1alpha1.BenchmarkSuiteSpec{WorkerCounts: []int32{1, 2}},
		Status:    trainjobv1alpha1.BenchmarkSuiteStatus{Phase: trainjobv1alpha1.BenchmarkPhaseSucceeded},
	}

	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(t1, t2, grp, bench).Build()
	h := Handler(c)

	// 1. Filter by namespace & phase.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/tasks?namespace=team-a&phase=Running&limit=1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/api/tasks status = %d", rec.Code)
	}
	var tr tasksResponse
	if err := json.NewDecoder(rec.Body).Decode(&tr); err != nil {
		t.Fatalf("decode tasks: %v", err)
	}
	if tr.Total != 1 || len(tr.Tasks) != 1 || tr.Tasks[0].Name != job1Name {
		t.Fatalf("unexpected filtered tasks: %+v", tr)
	}

	// 2. Task detail endpoint.
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/api/tasks/team-a/"+job1Name, nil))
	if rec2.Code != http.StatusOK {
		t.Fatalf("/api/tasks/team-a/job-1 status = %d", rec2.Code)
	}
	var detail taskDetailResponse
	if err := json.NewDecoder(rec2.Body).Decode(&detail); err != nil {
		t.Fatalf("decode detail: %v", err)
	}
	if detail.InstanceType != "h100-8x" || detail.Task.Name != job1Name {
		t.Fatalf("unexpected detail: %+v", detail)
	}

	// 3. Groups endpoint.
	rec3 := httptest.NewRecorder()
	h.ServeHTTP(rec3, httptest.NewRequest(http.MethodGet, "/api/groups", nil))
	if rec3.Code != http.StatusOK {
		t.Fatalf("/api/groups status = %d", rec3.Code)
	}
	var gr groupsResponse
	if err := json.NewDecoder(rec3.Body).Decode(&gr); err != nil {
		t.Fatalf("decode groups: %v", err)
	}
	if len(gr.Groups) != 1 || gr.Groups[0].Name != "grp-1" {
		t.Fatalf("unexpected groups: %+v", gr)
	}

	// 4. Benchmarks endpoint.
	rec4 := httptest.NewRecorder()
	h.ServeHTTP(rec4, httptest.NewRequest(http.MethodGet, "/api/benchmarks", nil))
	if rec4.Code != http.StatusOK {
		t.Fatalf("/api/benchmarks status = %d", rec4.Code)
	}
	var br benchmarksResponse
	if err := json.NewDecoder(rec4.Body).Decode(&br); err != nil {
		t.Fatalf("decode benchmarks: %v", err)
	}
	if len(br.Benchmarks) != 1 || br.Benchmarks[0].Name != "bench-1" {
		t.Fatalf("unexpected benchmarks: %+v", br)
	}
}
