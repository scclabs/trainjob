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
	"embed"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"slices"
	"time"

	"github.com/go-logr/logr"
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
	mux.HandleFunc("/api/tasks", func(w http.ResponseWriter, r *http.Request) {
		if !requireReadMethod(w, r) {
			return
		}
		writeTasks(w, r, c, cfg)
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
	DefaultQueueName    string
	EnforceDefaultQueue bool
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
	Tasks       []taskView `json:"tasks"`
}

func writeTasks(w http.ResponseWriter, r *http.Request, c client.Reader, cfg Config) {
	var list trainjobv1alpha1.TrainTaskList
	if err := c.List(r.Context(), &list); err != nil {
		http.Error(w, "failed to list tasks", http.StatusInternalServerError)
		return
	}
	now := time.Now()
	if cfg.Now != nil {
		now = cfg.Now()
	}

	// Sort lightweight indices by CreationTimestamp descending before building views
	// so large clusters avoid copying taskView structs or pre-formatting strings for sort.
	order := make([]int, len(list.Items))
	for i := range order {
		order[i] = i
	}
	slices.SortFunc(order, func(a, b int) int {
		return list.Items[b].CreationTimestamp.Compare(list.Items[a].CreationTimestamp.Time)
	})

	renderOpts := render.Options{
		DefaultQueueName:    cfg.DefaultQueueName,
		EnforceDefaultQueue: cfg.EnforceDefaultQueue,
	}
	views := make([]taskView, len(order))
	for outIdx, itemIdx := range order {
		t := &list.Items[itemIdx]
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
		views[outIdx] = v
	}

	setSecurityHeaders(w)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(tasksResponse{
		GeneratedAt: now.UTC().Format(time.RFC3339),
		Tasks:       views,
	})
}
