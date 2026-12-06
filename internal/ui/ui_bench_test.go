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
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

func BenchmarkWriteTasks(b *testing.B) {
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	segStart := metav1.NewTime(now.Add(-time.Minute))

	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			s := runtime.NewScheme()
			_ = trainjobv1alpha1.AddToScheme(s)
			objs := make([]client.Object, 0, n)
			for i := range n {
				tk := &trainjobv1alpha1.TrainTask{
					Spec: trainjobv1alpha1.TrainTaskSpec{
						Image:   "pytorch:2.5",
						Command: []string{"python train.py"},
						Workers: 2,
						RunID:   1,
					},
					Status: trainjobv1alpha1.TrainTaskStatus{
						Phase:            trainjobv1alpha1.PhaseRunning,
						Round:            1,
						SegmentStartedAt: &segStart,
						Segments: []trainjobv1alpha1.RunSegment{{
							RunID: 1, Round: 1, StartedAt: &segStart, Workers: 2, GPUsPerWorker: 8,
						}},
						Workers: []trainjobv1alpha1.WorkerPod{
							{Name: "p0", Node: "n0", Ready: true},
							{Name: "p1", Node: "n1", Ready: true},
						},
					},
				}
				tk.Name = fmt.Sprintf("task-%05d", i)
				tk.Namespace = fmt.Sprintf("ns-%d", i%10)
				tk.CreationTimestamp = metav1.NewTime(now.Add(-time.Duration(i) * time.Second))
				objs = append(objs, tk)
			}
			cl := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).Build()
			h := HandlerWithConfig(cl, Config{DefaultQueueName: "default", Now: func() time.Time { return now }})
			req := httptest.NewRequest(http.MethodGet, "/api/tasks", nil)

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					b.Fatalf("status=%d", rec.Code)
				}
			}
		})
	}
}
