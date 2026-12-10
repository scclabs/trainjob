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

// Package ui serves the read-only TrainJob dashboard: a table of TrainTasks
// with phase, run/restart counters, worker placement and live metered time.
package ui

import (
	"context"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

//go:embed static
var static embed.FS

var emptyStringSlice = []string{}

// Config customizes dashboard rendering options.
type Config struct {
	DefaultQueueName    string
	EnforceDefaultQueue bool
	Store               *Store
	AuthToken           string
	AllowedNamespaces   []string
	Now                 func() time.Time
}

// Handler returns the dashboard mux with default config.
func Handler(c client.Reader) http.Handler {
	return HandlerWithConfig(c, Config{})
}

// HandlerWithConfig returns the dashboard mux honouring operator-wide defaults.
func HandlerWithConfig(c client.Reader, cfg Config) http.Handler {
	mux := http.NewServeMux()

	content, err := fs.Sub(static, "static")
	if err != nil {
		panic(err)
	}
	fileSrv := http.FileServer(http.FS(content))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if !requireReadMethod(w, r) {
			return
		}
		setSecurityHeaders(w)
		fileSrv.ServeHTTP(w, r)
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if !requireReadMethod(w, r) {
			return
		}
		setSecurityHeaders(w)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	allowedNS := make(map[string]bool, len(cfg.AllowedNamespaces))
	for _, ns := range cfg.AllowedNamespaces {
		if trimmed := strings.TrimSpace(ns); trimmed != "" {
			allowedNS[trimmed] = true
		}
	}
	requireAuth := func(w http.ResponseWriter, r *http.Request) bool {
		if cfg.AuthToken == "" {
			return true
		}
		got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if subtle.ConstantTimeCompare([]byte(got), []byte(cfg.AuthToken)) != 1 {
			w.Header().Set("WWW-Authenticate", `Bearer realm="trainjob-ui"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return false
		}
		return true
	}

	mux.HandleFunc("/api/tasks", func(w http.ResponseWriter, r *http.Request) {
		if !requireReadMethod(w, r) || !requireAuth(w, r) {
			return
		}
		writeTasks(w, r, c, cfg, allowedNS)
	})
	mux.HandleFunc("/api/tasks/", func(w http.ResponseWriter, r *http.Request) {
		if !requireReadMethod(w, r) || !requireAuth(w, r) {
			return
		}
		writeTaskDetail(w, r, c, cfg, allowedNS)
	})
	mux.HandleFunc("/api/groups", func(w http.ResponseWriter, r *http.Request) {
		if !requireReadMethod(w, r) || !requireAuth(w, r) {
			return
		}
		writeGroups(w, r, c, cfg, allowedNS)
	})
	mux.HandleFunc("/api/benchmarks", func(w http.ResponseWriter, r *http.Request) {
		if !requireReadMethod(w, r) || !requireAuth(w, r) {
			return
		}
		writeBenchmarks(w, r, c, cfg, allowedNS)
	})
	return mux
}

func requireReadMethod(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		return true
	}
	w.Header().Set("Allow", "GET, HEAD")
	http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	return false
}

func setSecurityHeaders(w http.ResponseWriter) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Referrer-Policy", "no-referrer")
}

// Server is a manager.Runnable that serves the dashboard on a plain HTTP listener.
type Server struct {
	Addr                string
	Reader              client.Reader
	Store               *Store
	DefaultQueueName    string
	EnforceDefaultQueue bool
	AuthToken           string
	AllowedNamespaces   []string
	Log                 logr.Logger
}

// NeedLeaderElection reports false: every replica may serve the read-only view.
func (*Server) NeedLeaderElection() bool { return false }

// Start implements manager.Runnable.
func (s *Server) Start(ctx context.Context) error {
	srv := &http.Server{
		Addr: s.Addr,
		Handler: HandlerWithConfig(s.Reader, Config{
			DefaultQueueName:    s.DefaultQueueName,
			EnforceDefaultQueue: s.EnforceDefaultQueue,
			Store:               s.Store,
			AuthToken:           s.AuthToken,
			AllowedNamespaces:   s.AllowedNamespaces,
		}),
		ReadHeaderTimeout: 10 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	s.Log.Info("Dashboard server listening", "addr", s.Addr)

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	case err := <-errCh:
		return err
	}
}

type taskView struct {
	Name              string   `json:"name"`
	Namespace         string   `json:"namespace"`
	Phase             string   `json:"phase"`
	Reason            string   `json:"reason,omitempty"`
	Message           string   `json:"message"`
	Suspend           bool     `json:"suspend,omitempty"`
	QueueName         string   `json:"queueName,omitempty"`
	RunID             int32    `json:"runId"`
	Round             int32    `json:"round"`
	RestartCount      int32    `json:"restartCount"`
	MaxRestarts       int32    `json:"maxRestarts"`
	PreemptionCount   int32    `json:"preemptionCount"`
	MaxPreemptions    int32    `json:"maxPreemptions"`
	NodeFailureCount  int32    `json:"nodeFailureCount"`
	MaxNodeFailures   int32    `json:"maxNodeFailures"`
	LastFailure       string   `json:"lastFailureSummary,omitempty"`
	Workers           int32    `json:"workers"`
	ReadyWorkers      int      `json:"readyWorkers"`
	GPUsPerWorker     int32    `json:"gpusPerWorker"`
	GPUType           string   `json:"gpuType"`
	Image             string   `json:"image"`
	MeteredSeconds    int64    `json:"meteredSeconds"`
	MeteredGPUSeconds int64    `json:"meteredGpuSeconds"`
	Nodes             []string `json:"nodes"`
	ExcludedNodes     []string `json:"excludedNodes"`
	StartedAt         string   `json:"startedAt,omitempty"`
	CompletionTime    string   `json:"completionTime,omitempty"`
	CreatedAt         string   `json:"createdAt"`
	StartingStep      string   `json:"startingStep,omitempty"`
	LastSegmentEnd    string   `json:"lastSegmentEndReason,omitempty"`
}

type tasksResponse struct {
	GeneratedAt string     `json:"generatedAt"`
	Total       int        `json:"total"`
	Tasks       []taskView `json:"tasks"`
}

func buildTaskView(t *trainjobv1alpha1.TrainTask, now time.Time, renderOpts render.Options) taskView {
	nodes := emptyStringSlice
	ready := 0
	if len(t.Status.Workers) > 0 {
		for _, wp := range t.Status.Workers {
			if wp.Node != "" {
				if len(nodes) == 0 {
					nodes = make([]string, 0, len(t.Status.Workers))
				}
				nodes = append(nodes, wp.Node)
			}
			if wp.Ready {
				ready++
			}
		}
	}
	gpusPerWorker := t.Spec.Resources.GPUsPerWorker
	if t.Status.Resources != nil {
		gpusPerWorker = t.Status.Resources.GPUsPerWorker
	}
	gpuType := t.Spec.GPUType
	if t.Status.GPUType != "" || t.Status.Resources != nil {
		gpuType = t.Status.GPUType
	}
	meteredSec, meteredGPUSec := t.Status.LiveMeteredTotals(now)
	v := taskView{
		Name:              t.Name,
		Namespace:         t.Namespace,
		Phase:             string(t.Status.Phase),
		Reason:            t.Status.Reason,
		Message:           t.Status.Message,
		Suspend:           t.Spec.Suspend,
		QueueName:         render.QueueName(t, renderOpts),
		RunID:             t.Spec.RunID,
		Round:             t.Status.Round,
		RestartCount:      t.Status.RestartCount,
		MaxRestarts:       t.Spec.EffectiveMaxRestarts(),
		PreemptionCount:   t.Status.PreemptionCount,
		MaxPreemptions:    t.Spec.EffectiveMaxPreemptions(),
		NodeFailureCount:  t.Status.NodeFailureCount,
		MaxNodeFailures:   t.Spec.EffectiveMaxNodeFailures(),
		LastFailure:       t.Status.LastFailureSummary,
		Workers:           t.Spec.Workers,
		ReadyWorkers:      ready,
		GPUsPerWorker:     gpusPerWorker,
		GPUType:           gpuType,
		Image:             t.Spec.Image,
		MeteredSeconds:    meteredSec,
		MeteredGPUSeconds: meteredGPUSec,
		Nodes:             nodes,
		ExcludedNodes:     t.Status.ExcludedNodes,
		CreatedAt:         t.CreationTimestamp.UTC().Format(time.RFC3339),
		StartingStep:      t.Status.StartingStep,
	}
	if t.Status.StartedAt != nil {
		v.StartedAt = t.Status.StartedAt.UTC().Format(time.RFC3339)
	}
	if t.Status.CompletionTime != nil {
		v.CompletionTime = t.Status.CompletionTime.UTC().Format(time.RFC3339)
	}
	if n := len(t.Status.Segments); n > 0 {
		v.LastSegmentEnd = t.Status.Segments[n-1].EndReason
	}
	return v
}

func writeTasks(w http.ResponseWriter, r *http.Request, c client.Reader, cfg Config, allowedNS map[string]bool) {
	q := r.URL.Query()
	filterNS := strings.TrimSpace(q.Get("namespace"))
	filterPhase := strings.TrimSpace(q.Get("phase"))
	filterQueue := strings.TrimSpace(q.Get("queue"))
	offset := parseNonNegInt(q.Get("offset"), 0)
	limit := parseNonNegInt(q.Get("limit"), 0)

	now := time.Now()
	if cfg.Now != nil {
		now = cfg.Now()
	}

	if cfg.Store != nil {
		views, total, etag := cfg.Store.Query(now, filterNS, filterPhase, filterQueue, allowedNS, offset, limit)
		if etag != "" && r.Header.Get("If-None-Match") == etag {
			setSecurityHeaders(w)
			w.Header().Set("ETag", etag)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		if etag != "" {
			w.Header().Set("ETag", etag)
		}
		writeJSON(w, tasksResponse{
			GeneratedAt: now.UTC().Format(time.RFC3339),
			Total:       total,
			Tasks:       views,
		})
		return
	}

	var list trainjobv1alpha1.TrainTaskList
	var listOpts []client.ListOption
	if filterNS != "" {
		listOpts = append(listOpts, client.InNamespace(filterNS))
	}
	if err := c.List(r.Context(), &list, listOpts...); err != nil {
		http.Error(w, "failed to list tasks", http.StatusInternalServerError)
		return
	}

	renderOpts := render.Options{
		DefaultQueueName:    cfg.DefaultQueueName,
		EnforceDefaultQueue: cfg.EnforceDefaultQueue,
	}
	order := make([]int, 0, len(list.Items))
	for i := range list.Items {
		t := &list.Items[i]
		if len(allowedNS) > 0 && !allowedNS[t.Namespace] {
			continue
		}
		if filterPhase != "" && !strings.EqualFold(string(t.Status.Phase), filterPhase) {
			continue
		}
		if filterQueue != "" && render.QueueName(t, renderOpts) != filterQueue {
			continue
		}
		order = append(order, i)
	}
	slices.SortFunc(order, func(a, b int) int {
		return list.Items[b].CreationTimestamp.Compare(list.Items[a].CreationTimestamp.Time)
	})

	total := len(order)
	if offset > len(order) {
		order = nil
	} else if offset > 0 {
		order = order[offset:]
	}
	if limit > 0 && limit < len(order) {
		order = order[:limit]
	}

	views := make([]taskView, len(order))
	for outIdx, itemIdx := range order {
		views[outIdx] = buildTaskView(&list.Items[itemIdx], now, renderOpts)
	}

	writeJSON(w, tasksResponse{
		GeneratedAt: now.UTC().Format(time.RFC3339),
		Total:       total,
		Tasks:       views,
	})
}

type taskDetailResponse struct {
	GeneratedAt  string                                `json:"generatedAt"`
	Task         taskView                              `json:"task"`
	InstanceType string                                `json:"instanceType,omitempty"`
	Segments     []trainjobv1alpha1.RunSegment         `json:"segments"`
	Workers      []trainjobv1alpha1.WorkerPod          `json:"workers"`
	ModelMounts  []trainjobv1alpha1.ResolvedModelMount `json:"modelMounts,omitempty"`
	Conditions   []conditionView                       `json:"conditions"`
}

type conditionView struct {
	Type    string `json:"type"`
	Status  string `json:"status"`
	Reason  string `json:"reason,omitempty"`
	Message string `json:"message,omitempty"`
}

func writeTaskDetail(w http.ResponseWriter, r *http.Request, c client.Reader, cfg Config, allowedNS map[string]bool) {
	rest := strings.TrimPrefix(r.URL.Path, "/api/tasks/")
	ns, name, ok := strings.Cut(rest, "/")
	if !ok || ns == "" || name == "" || strings.Contains(name, "/") {
		http.Error(w, "invalid task path; expected /api/tasks/{namespace}/{name}", http.StatusBadRequest)
		return
	}
	if len(allowedNS) > 0 && !allowedNS[ns] {
		http.Error(w, "namespace not permitted", http.StatusForbidden)
		return
	}
	var task trainjobv1alpha1.TrainTask
	if err := c.Get(r.Context(), types.NamespacedName{Namespace: ns, Name: name}, &task); err != nil {
		if apierrors.IsNotFound(err) {
			http.Error(w, "task not found", http.StatusNotFound)
			return
		}
		http.Error(w, "failed to get task", http.StatusInternalServerError)
		return
	}
	now := time.Now()
	if cfg.Now != nil {
		now = cfg.Now()
	}
	renderOpts := render.Options{
		DefaultQueueName:    cfg.DefaultQueueName,
		EnforceDefaultQueue: cfg.EnforceDefaultQueue,
	}
	conds := make([]conditionView, 0, len(task.Status.Conditions))
	for _, cond := range task.Status.Conditions {
		conds = append(conds, conditionView{
			Type:    cond.Type,
			Status:  string(cond.Status),
			Reason:  cond.Reason,
			Message: cond.Message,
		})
	}
	segs := task.Status.Segments
	if segs == nil {
		segs = []trainjobv1alpha1.RunSegment{}
	}
	workers := task.Status.Workers
	if workers == nil {
		workers = []trainjobv1alpha1.WorkerPod{}
	}
	writeJSON(w, taskDetailResponse{
		GeneratedAt:  now.UTC().Format(time.RFC3339),
		Task:         buildTaskView(&task, now, renderOpts),
		InstanceType: task.Status.InstanceType,
		Segments:     segs,
		Workers:      workers,
		ModelMounts:  task.Status.ModelMounts,
		Conditions:   conds,
	})
}

type groupView struct {
	Name           string                               `json:"name"`
	Namespace      string                               `json:"namespace"`
	Phase          string                               `json:"phase"`
	Suspend        bool                                 `json:"suspend,omitempty"`
	TotalTasks     int32                                `json:"totalTasks"`
	QueuedTasks    int32                                `json:"queuedTasks"`
	RunningTasks   int32                                `json:"runningTasks"`
	SucceededTasks int32                                `json:"succeededTasks"`
	FailedTasks    int32                                `json:"failedTasks"`
	BestTrial      *trainjobv1alpha1.TrialMetricResult  `json:"bestTrial,omitempty"`
	TopTrials      []trainjobv1alpha1.TrialMetricResult `json:"topTrials,omitempty"`
	CreatedAt      string                               `json:"createdAt"`
}

type groupsResponse struct {
	GeneratedAt string      `json:"generatedAt"`
	Groups      []groupView `json:"groups"`
}

func writeGroups(w http.ResponseWriter, r *http.Request, c client.Reader, cfg Config, allowedNS map[string]bool) {
	var list trainjobv1alpha1.TrainTaskGroupList
	var listOpts []client.ListOption
	if ns := strings.TrimSpace(r.URL.Query().Get("namespace")); ns != "" {
		listOpts = append(listOpts, client.InNamespace(ns))
	}
	if err := c.List(r.Context(), &list, listOpts...); err != nil {
		http.Error(w, "failed to list groups", http.StatusInternalServerError)
		return
	}
	now := time.Now()
	if cfg.Now != nil {
		now = cfg.Now()
	}
	slices.SortFunc(list.Items, func(a, b trainjobv1alpha1.TrainTaskGroup) int {
		return b.CreationTimestamp.Compare(a.CreationTimestamp.Time)
	})
	views := make([]groupView, 0, len(list.Items))
	for i := range list.Items {
		g := &list.Items[i]
		if len(allowedNS) > 0 && !allowedNS[g.Namespace] {
			continue
		}
		views = append(views, groupView{
			Name:           g.Name,
			Namespace:      g.Namespace,
			Phase:          string(g.Status.Phase),
			Suspend:        g.Spec.Suspend,
			TotalTasks:     g.Status.TotalTasks,
			QueuedTasks:    g.Status.QueuedTasks,
			RunningTasks:   g.Status.RunningTasks,
			SucceededTasks: g.Status.SucceededTasks,
			FailedTasks:    g.Status.FailedTasks,
			BestTrial:      g.Status.BestTrial,
			TopTrials:      g.Status.TopTrials,
			CreatedAt:      g.CreationTimestamp.UTC().Format(time.RFC3339),
		})
	}
	writeJSON(w, groupsResponse{
		GeneratedAt: now.UTC().Format(time.RFC3339),
		Groups:      views,
	})
}

type benchmarkView struct {
	Name           string                                  `json:"name"`
	Namespace      string                                  `json:"namespace"`
	Phase          string                                  `json:"phase"`
	Suspend        bool                                    `json:"suspend,omitempty"`
	CurrentWorkers int32                                   `json:"currentWorkers,omitempty"`
	WorkerCounts   []int32                                 `json:"workerCounts"`
	BestMetric     *trainjobv1alpha1.BenchmarkScaleResult  `json:"bestMetric,omitempty"`
	Results        []trainjobv1alpha1.BenchmarkScaleResult `json:"results"`
	CreatedAt      string                                  `json:"createdAt"`
}

type benchmarksResponse struct {
	GeneratedAt string          `json:"generatedAt"`
	Benchmarks  []benchmarkView `json:"benchmarks"`
}

func writeBenchmarks(w http.ResponseWriter, r *http.Request, c client.Reader, cfg Config, allowedNS map[string]bool) {
	var list trainjobv1alpha1.BenchmarkSuiteList
	var listOpts []client.ListOption
	if ns := strings.TrimSpace(r.URL.Query().Get("namespace")); ns != "" {
		listOpts = append(listOpts, client.InNamespace(ns))
	}
	if err := c.List(r.Context(), &list, listOpts...); err != nil {
		http.Error(w, "failed to list benchmarks", http.StatusInternalServerError)
		return
	}
	now := time.Now()
	if cfg.Now != nil {
		now = cfg.Now()
	}
	slices.SortFunc(list.Items, func(a, b trainjobv1alpha1.BenchmarkSuite) int {
		return b.CreationTimestamp.Compare(a.CreationTimestamp.Time)
	})
	views := make([]benchmarkView, 0, len(list.Items))
	for i := range list.Items {
		b := &list.Items[i]
		if len(allowedNS) > 0 && !allowedNS[b.Namespace] {
			continue
		}
		res := b.Status.Results
		if res == nil {
			res = []trainjobv1alpha1.BenchmarkScaleResult{}
		}
		views = append(views, benchmarkView{
			Name:           b.Name,
			Namespace:      b.Namespace,
			Phase:          string(b.Status.Phase),
			Suspend:        b.Spec.Suspend,
			CurrentWorkers: b.Status.CurrentWorkers,
			WorkerCounts:   b.Spec.WorkerCounts,
			BestMetric:     b.Status.BestMetric,
			Results:        res,
			CreatedAt:      b.CreationTimestamp.UTC().Format(time.RFC3339),
		})
	}
	writeJSON(w, benchmarksResponse{
		GeneratedAt: now.UTC().Format(time.RFC3339),
		Benchmarks:  views,
	})
}

func writeJSON(w http.ResponseWriter, v any) {
	setSecurityHeaders(w)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(v)
}

func parseNonNegInt(raw string, fallback int) int {
	if raw == "" {
		return fallback
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < 0 {
		return fallback
	}
	return v
}
