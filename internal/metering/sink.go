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

// Package metering exports closed TrainTask billing segments to structured audit
// logs or an external HTTP sink so billing data survives TrainTask deletion.
package metering

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/go-logr/logr"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

// Record is an immutable closed run-segment billing record.
type Record struct {
	TaskUID           string    `json:"taskUID"`
	Namespace         string    `json:"namespace"`
	Task              string    `json:"task"`
	RunID             int32     `json:"runID"`
	Round             int32     `json:"round"`
	InstanceType      string    `json:"instanceType,omitempty"`
	GPUType           string    `json:"gpuType,omitempty"`
	Workers           int32     `json:"workers"`
	GPUsPerWorker     int32     `json:"gpusPerWorker"`
	StartedAt         time.Time `json:"startedAt"`
	EndedAt           time.Time `json:"endedAt"`
	MeteredSeconds    int64     `json:"meteredSeconds"`
	MeteredGPUSeconds int64     `json:"meteredGPUSeconds"`
	EndReason         string    `json:"endReason"`
}

// Sink persists or forwards closed metering records.
type Sink interface {
	Emit(ctx context.Context, rec Record) error
}

// NewRecord constructs a billing Record from a TrainTask and a closed RunSegment.
func NewRecord(task *trainjobv1alpha1.TrainTask, seg trainjobv1alpha1.RunSegment) Record {
	var started, ended time.Time
	if seg.StartedAt != nil {
		started = seg.StartedAt.UTC()
	}
	if seg.EndedAt != nil {
		ended = seg.EndedAt.UTC()
	}
	return Record{
		TaskUID:           string(task.UID),
		Namespace:         task.Namespace,
		Task:              task.Name,
		RunID:             seg.RunID,
		Round:             seg.Round,
		InstanceType:      task.Status.InstanceType,
		GPUType:           task.Status.GPUType,
		Workers:           seg.Workers,
		GPUsPerWorker:     seg.GPUsPerWorker,
		StartedAt:         started,
		EndedAt:           ended,
		MeteredSeconds:    seg.MeteredSeconds,
		MeteredGPUSeconds: seg.MeteredSeconds * int64(seg.Workers) * int64(seg.GPUsPerWorker),
		EndReason:         seg.EndReason,
	}
}

// AuditLogSink writes closed metering records as structured log lines for log collectors.
type AuditLogSink struct {
	Log logr.Logger
}

// Emit logs one closed segment record.
func (s *AuditLogSink) Emit(_ context.Context, rec Record) error {
	if s == nil {
		return nil
	}
	s.Log.Info("Recorded closed TrainTask metering segment",
		"taskUID", rec.TaskUID,
		"namespace", rec.Namespace,
		"trainTask", rec.Task,
		"runID", rec.RunID,
		"round", rec.Round,
		"workers", rec.Workers,
		"gpusPerWorker", rec.GPUsPerWorker,
		"meteredSeconds", rec.MeteredSeconds,
		"meteredGPUSeconds", rec.MeteredGPUSeconds,
		"endReason", rec.EndReason,
	)
	return nil
}

// WebhookSink posts closed metering records to an external billing endpoint.
type WebhookSink struct {
	URL        string
	HTTPClient *http.Client
	Log        logr.Logger
}

// Emit sends the metering record via HTTP POST.
func (s *WebhookSink) Emit(ctx context.Context, rec Record) error {
	if s == nil || s.URL == "" {
		return nil
	}
	body, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	hc := s.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 5 * time.Second}
	}
	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, s.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "trainjob-metering/1.0")
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("metering sink returned HTTP %d", resp.StatusCode)
	}
	return nil
}

// MultiSink fans out closed metering records to multiple sinks.
type MultiSink []Sink

// Emit forwards rec to each configured sink, returning the first error encountered.
func (m MultiSink) Emit(ctx context.Context, rec Record) error {
	var firstErr error
	for _, s := range m {
		if s == nil {
			continue
		}
		if err := s.Emit(ctx, rec); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
