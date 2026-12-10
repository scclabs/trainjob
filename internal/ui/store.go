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
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/client-go/tools/cache"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

type storedTask struct {
	key        string
	createdAt  time.Time
	task       *trainjobv1alpha1.TrainTask
	view       taskView
	hasOpenSeg bool
	openStart  time.Time
	openFactor int64
}

type uiSnapshot struct {
	version uint64
	etag    string
	ordered []storedTask
}

// Store maintains a pre-sorted, lock-free read snapshot of TrainTasks updated
// incrementally from Informer events so /api/tasks never performs full cache Lists.
type Store struct {
	renderOpts render.Options
	now        func() time.Time

	mu      sync.Mutex
	byKey   map[string]storedTask
	version uint64
	snap    atomic.Pointer[uiSnapshot]
}

// NewStore builds a UIStore with the given render defaults.
func NewStore(opts render.Options, nowFn func() time.Time) *Store {
	if nowFn == nil {
		nowFn = time.Now
	}
	s := &Store{
		renderOpts: opts,
		now:        nowFn,
		byKey:      make(map[string]storedTask, 128),
	}
	s.snap.Store(&uiSnapshot{version: 0, etag: `"v0"`})
	return s
}

// EventHandler returns a cache.ResourceEventHandler for the TrainTask Informer.
func (s *Store) EventHandler() cache.ResourceEventHandler {
	return cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if t, ok := extractUITask(obj); ok {
				s.Upsert(t)
			}
		},
		UpdateFunc: func(_, newObj any) {
			if t, ok := extractUITask(newObj); ok {
				s.Upsert(t)
			}
		},
		DeleteFunc: func(obj any) {
			if t, ok := extractUITask(obj); ok {
				s.Delete(t.Namespace, t.Name)
			}
		},
	}
}

func extractUITask(obj any) (*trainjobv1alpha1.TrainTask, bool) {
	if t, ok := obj.(*trainjobv1alpha1.TrainTask); ok {
		return t, true
	}
	if d, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		if t, ok := d.Obj.(*trainjobv1alpha1.TrainTask); ok {
			return t, true
		}
	}
	return nil, false
}

// Upsert inserts or updates a TrainTask and publishes a new immutable snapshot.
func (s *Store) Upsert(t *trainjobv1alpha1.TrainTask) {
	now := s.now()
	cp := t.DeepCopy()
	key := cp.Namespace + "/" + cp.Name
	st := storedTask{
		key:       key,
		createdAt: cp.CreationTimestamp.Time,
		task:      cp,
		view:      buildTaskView(cp, now, s.renderOpts),
	}
	if cp.Status.SegmentStartedAt != nil && len(cp.Status.Segments) > 0 {
		last := &cp.Status.Segments[len(cp.Status.Segments)-1]
		if last.EndedAt == nil {
			st.hasOpenSeg = true
			st.openStart = cp.Status.SegmentStartedAt.Time
			st.openFactor = int64(last.Workers) * int64(last.GPUsPerWorker)
		}
	}

	s.mu.Lock()
	s.byKey[key] = st
	s.rebuildLocked()
	s.mu.Unlock()
}

// Delete removes a TrainTask and publishes a new immutable snapshot.
func (s *Store) Delete(namespace, name string) {
	key := namespace + "/" + name
	s.mu.Lock()
	if _, ok := s.byKey[key]; ok {
		delete(s.byKey, key)
		s.rebuildLocked()
	}
	s.mu.Unlock()
}

func (s *Store) rebuildLocked() {
	ordered := make([]storedTask, 0, len(s.byKey))
	for _, st := range s.byKey {
		ordered = append(ordered, st)
	}
	slices.SortFunc(ordered, func(a, b storedTask) int {
		if cmp := b.createdAt.Compare(a.createdAt); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.key, b.key)
	})
	s.version++
	s.snap.Store(&uiSnapshot{
		version: s.version,
		etag:    `"v` + strconv.FormatUint(s.version, 10) + `"`,
		ordered: ordered,
	})
}

// Query filters and paginates directly from the lock-free snapshot.
func (s *Store) Query(now time.Time, filterNS, filterPhase, filterQueue string, allowedNS map[string]bool, offset, limit int) ([]taskView, int, string) {
	snap := s.snap.Load()
	if snap == nil {
		return []taskView{}, 0, `"v0"`
	}

	matched := make([]int, 0, min(len(snap.ordered), 64))
	for i := range snap.ordered {
		v := &snap.ordered[i].view
		if len(allowedNS) > 0 && !allowedNS[v.Namespace] {
			continue
		}
		if filterNS != "" && v.Namespace != filterNS {
			continue
		}
		if filterPhase != "" && !strings.EqualFold(v.Phase, filterPhase) {
			continue
		}
		if filterQueue != "" && v.QueueName != filterQueue {
			continue
		}
		matched = append(matched, i)
	}

	total := len(matched)
	if offset > len(matched) {
		matched = nil
	} else if offset > 0 {
		matched = matched[offset:]
	}
	if limit > 0 && limit < len(matched) {
		matched = matched[:limit]
	}

	out := make([]taskView, len(matched))
	for i, idx := range matched {
		st := &snap.ordered[idx]
		v := st.view
		if st.hasOpenSeg {
			sec, gpuSec := st.task.Status.LiveMeteredTotals(now)
			v.MeteredSeconds = sec
			v.MeteredGPUSeconds = gpuSec
		}
		out[i] = v
	}
	return out, total, snap.etag
}
