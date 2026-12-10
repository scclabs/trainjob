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

package metering

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

func TestMeteringSinks(t *testing.T) {
	var got Record
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	now := time.Now().UTC().Truncate(time.Second)
	st := metav1.NewTime(now.Add(-100 * time.Second))
	en := metav1.NewTime(now)
	task := &trainjobv1alpha1.TrainTask{
		Name:      "bill-job",
		Namespace: "ml",
		UID:       "uid-123",
		Status:    trainjobv1alpha1.TrainTaskStatus{InstanceType: "h100-8x", GPUType: "H100"},
	}
	seg := trainjobv1alpha1.RunSegment{
		RunID:          1,
		Round:          2,
		StartedAt:      &st,
		EndedAt:        &en,
		EndReason:      trainjobv1alpha1.ReasonSucceeded,
		MeteredSeconds: 100,
		Workers:        2,
		GPUsPerWorker:  8,
	}

	sink := MultiSink{
		&AuditLogSink{Log: logr.Discard()},
		&WebhookSink{URL: srv.URL, Log: logr.Discard()},
	}
	rec := NewRecord(task, seg)
	if err := sink.Emit(context.Background(), rec); err != nil {
		t.Fatalf("Emit failed: %v", err)
	}
	if got.Task != "bill-job" || got.MeteredGPUSeconds != 1600 || got.InstanceType != "h100-8x" {
		t.Fatalf("unexpected received metering record: %+v", got)
	}
}
