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
	"io"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

// LogTimestampReader fetches the timestamp of the latest log line produced by a pod container.
type LogTimestampReader interface {
	LastLogTimestamp(ctx context.Context, namespace, podName, container string) (time.Time, bool, error)
}

// KubeLogTimestampReader implements LogTimestampReader using a Kubernetes Clientset.
type KubeLogTimestampReader struct {
	Client kubernetes.Interface
}

// LastLogTimestamp requests the single most recent log line with RFC3339 timestamps.
func (k *KubeLogTimestampReader) LastLogTimestamp(ctx context.Context, namespace, podName, container string) (time.Time, bool, error) {
	if k == nil || k.Client == nil {
		return time.Time{}, false, nil
	}
	tail := int64(1)
	req := k.Client.CoreV1().Pods(namespace).GetLogs(podName, &corev1.PodLogOptions{
		Container:  container,
		TailLines:  &tail,
		Timestamps: true,
	})
	stream, err := req.Stream(ctx)
	if err != nil {
		return time.Time{}, false, err
	}
	defer func() { _ = stream.Close() }()
	raw, err := io.ReadAll(io.LimitReader(stream, 8192))
	if err != nil {
		return time.Time{}, false, err
	}
	line := strings.TrimSpace(string(raw))
	if line == "" {
		return time.Time{}, false, nil
	}
	if idx := strings.LastIndexByte(line, '\n'); idx >= 0 {
		line = strings.TrimSpace(line[idx+1:])
	}
	tsStr, _, _ := strings.Cut(line, " ")
	ts, err := time.Parse(time.RFC3339Nano, tsStr)
	if err != nil {
		return time.Time{}, false, nil
	}
	return ts, true, nil
}

type stallProbeEntry struct {
	roundKey   string
	lastProbed time.Time
	lastActive time.Time
}

type stallTracker struct {
	mu      sync.Mutex
	entries map[string]stallProbeEntry
}

func (s *stallTracker) get(taskKey, roundKey string) (stallProbeEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.entries[taskKey]
	if !ok || e.roundKey != roundKey {
		return stallProbeEntry{}, false
	}
	return e, true
}

func (s *stallTracker) set(taskKey string, e stallProbeEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.entries == nil {
		s.entries = make(map[string]stallProbeEntry, 64)
	}
	if len(s.entries) > 2048 {
		clear(s.entries)
	}
	s.entries[taskKey] = e
}

func (s *stallTracker) delete(taskKey string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.entries, taskKey)
}

func effectiveStallThreshold(spec *trainjobv1alpha1.StallDetectionSpec) time.Duration {
	if spec == nil || !spec.Enabled {
		return 0
	}
	sec := spec.LogInactivitySeconds
	if sec <= 0 {
		sec = 1800
	}
	return time.Duration(sec) * time.Second
}

// checkStall evaluates whether a Running TrainTask has exceeded its configured log
// inactivity threshold. Returns (stalled, summary, nextRequeueAfter).
func (r *TrainTaskReconciler) checkStall(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	pods []corev1.Pod, now time.Time) (bool, string, time.Duration) {
	cfg := task.Spec.FaultTolerance.StallDetection
	threshold := effectiveStallThreshold(cfg)
	if threshold <= 0 || r.LogTimestampReader == nil || len(pods) == 0 {
		return false, "", 0
	}

	taskKey := task.Namespace + "/" + task.Name
	roundKey := fmt.Sprintf("%d-%d", task.Spec.RunID, task.Status.Round)
	probeInterval := min(max(threshold/3, 15*time.Second), 5*time.Minute)

	baseActive := now
	if task.Status.SegmentStartedAt != nil {
		baseActive = task.Status.SegmentStartedAt.Time
	}

	entry, hasEntry := r.stall.get(taskKey, roundKey)
	if !hasEntry {
		entry = stallProbeEntry{roundKey: roundKey, lastActive: baseActive}
	}

	// Skip hitting kubelet if we recently probed and the task is not near expiry.
	if !entry.lastProbed.IsZero() && now.Sub(entry.lastProbed) < probeInterval && now.Sub(entry.lastActive) < threshold {
		remaining := threshold - now.Sub(entry.lastActive)
		return false, "", min(probeInterval, max(remaining, time.Second))
	}

	// Probe rank-0 first, then cross-check remaining workers if rank-0 looks idle.
	var newest time.Time
	var anyFound bool
	rank0 := selectRank0Pod(pods)
	if rank0 != nil {
		ts, ok, err := r.LogTimestampReader.LastLogTimestamp(ctx, task.Namespace, rank0.Name, render.NodeContainerName)
		if err != nil {
			// Transient kubelet/apiserver log errors must not kill a healthy run.
			return false, "", probeInterval
		}
		if ok {
			newest = ts
			anyFound = true
		}
	}

	refTime := baseActive
	if anyFound && newest.After(refTime) {
		refTime = newest
	}
	if entry.lastActive.After(refTime) {
		refTime = entry.lastActive
	}

	// If rank-0 appears stalled, confirm against peer workers before declaring a stall.
	if now.Sub(refTime) >= threshold {
		for i := range pods {
			p := &pods[i]
			if rank0 != nil && p.Name == rank0.Name {
				continue
			}
			ts, ok, err := r.LogTimestampReader.LastLogTimestamp(ctx, task.Namespace, p.Name, render.NodeContainerName)
			if err != nil {
				return false, "", probeInterval
			}
			if ok && ts.After(refTime) {
				refTime = ts
			}
		}
	}

	entry.lastProbed = now
	entry.lastActive = refTime
	r.stall.set(taskKey, entry)

	idle := now.Sub(refTime)
	if idle >= threshold {
		r.stall.delete(taskKey)
		summary := fmt.Sprintf("stall detected: no worker log output for %s (threshold %s)",
			idle.Truncate(time.Second), threshold)
		return true, summary, 0
	}

	remaining := threshold - idle
	return false, "", min(probeInterval, max(remaining, time.Second))
}

func selectRank0Pod(pods []corev1.Pod) *corev1.Pod {
	for i := range pods {
		if pods[i].Annotations["batch.kubernetes.io/job-completion-index"] == "0" {
			return &pods[i]
		}
	}
	if len(pods) > 0 {
		return &pods[0]
	}
	return nil
}
