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

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

func TestUIStoreETagAuthAndNamespaceFilter(t *testing.T) {
	const (
		storeTestNS  = "store-ns-a"
		storeTestCmd = "train"
		storeTestImg = "train-img"
	)
	store := NewStore(render.Options{}, nil)
	store.Upsert(&trainjobv1alpha1.TrainTask{
		Name:      "t-a",
		Namespace: storeTestNS,
		Spec:      trainjobv1alpha1.TrainTaskSpec{Image: storeTestImg, Command: []string{storeTestCmd}, Workers: 1, RunID: 1},
		Status:    trainjobv1alpha1.TrainTaskStatus{Phase: trainjobv1alpha1.PhaseRunning},
	})
	store.Upsert(&trainjobv1alpha1.TrainTask{
		Name:      "t-b",
		Namespace: "store-ns-b",
		Spec:      trainjobv1alpha1.TrainTaskSpec{Image: storeTestImg, Command: []string{storeTestCmd}, Workers: 1, RunID: 1},
		Status:    trainjobv1alpha1.TrainTaskStatus{Phase: trainjobv1alpha1.PhaseRunning},
	})

	h := HandlerWithConfig(nil, Config{
		Store:             store,
		AuthToken:         "secret-tok",
		AllowedNamespaces: []string{storeTestNS},
	})

	// Missing token -> 401.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/tasks", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rec.Code)
	}

	// Valid token -> 200 with ETag.
	req := httptest.NewRequest(http.MethodGet, "/api/tasks", nil)
	req.Header.Set("Authorization", "Bearer secret-tok")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req)
	if rec2.Code != http.StatusOK {
		t.Fatalf("expected 200 with token, got %d", rec2.Code)
	}
	etag := rec2.Header().Get("ETag")
	if etag == "" {
		t.Fatalf("expected ETag header")
	}

	// Repeat with If-None-Match -> 304 Not Modified.
	req3 := httptest.NewRequest(http.MethodGet, "/api/tasks", nil)
	req3.Header.Set("Authorization", "Bearer secret-tok")
	req3.Header.Set("If-None-Match", etag)
	rec3 := httptest.NewRecorder()
	h.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusNotModified {
		t.Fatalf("expected 304 Not Modified, got %d", rec3.Code)
	}
}

func BenchmarkUIStore10000Tasks(b *testing.B) {
	store := NewStore(render.Options{}, nil)
	base := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	for i := range 10000 {
		t := &trainjobv1alpha1.TrainTask{
			Name:              fmt.Sprintf("task-%05d", i),
			Namespace:         fmt.Sprintf("ns-%02d", i%10),
			CreationTimestamp: metav1.NewTime(base.Add(time.Duration(i) * time.Second)),
			Spec:              trainjobv1alpha1.TrainTaskSpec{Image: "train-img", Command: []string{"train"}, Workers: 1, RunID: 1},
			Status:            trainjobv1alpha1.TrainTaskStatus{Phase: trainjobv1alpha1.PhaseSucceeded},
		}
		store.Upsert(t)
	}
	now := base.Add(20000 * time.Second)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		views, total, _ := store.Query(now, "ns-01", "Succeeded", "", nil, 0, 50)
		if total != 1000 || len(views) != 50 {
			b.Fatalf("unexpected query result: total=%d len=%d", total, len(views))
		}
	}
}
