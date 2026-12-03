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
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/recorder"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/metrics"
	"github.com/scclabs/trainjob/internal/render"
)

const (
	// ConditionQueued reports admission state.
	ConditionQueued = "Queued"
	// ConditionWorkersReady reports whether all workers of the round are running.
	ConditionWorkersReady = "WorkersReady"
	// ConditionStopped reports the user-requested stop.
	ConditionStopped = "Stopped"

	// ConditionReasonAdmitted / NotAdmitted qualify ConditionQueued.
	ConditionReasonAdmitted    = "Admitted"
	ConditionReasonNotAdmitted = "NotAdmitted"

	// AnnotationAction carries an idempotent user action request
	// (continue=<id>, rerun=<id>, stop=<id>). The id is compared against
	// status.appliedAction so a repeated request is applied once.
	AnnotationAction = "trainjob.scclabs.dev/action"

	// AnnotationActionApplied mirrors the last applied action id.
	AnnotationActionApplied = "trainjob.scclabs.dev/applied-action"

	// taskLabel names the owning TrainTask on every object of a round.
	taskLabel = render.TaskLabel

	// roundLabel selects the TrainJob of the current round.
	roundLabel = render.RoundLabel

	// queueRequeue is how often a queued task re-evaluates admission.
	queueRequeue = 10 * time.Second
	// runningRequeue is how often a running task refreshes metered seconds.
	runningRequeue = 30 * time.Second
	// startupTimeout bounds Starting before the round counts as a failed startup.
	startupTimeout = 15 * time.Minute
	// nodeUnknownGrace avoids treating transient NodeReady=Unknown blips as node failures.
	nodeUnknownGrace = time.Minute
	// maxExcludedNodes is the cap on per-run node exclusion.
	maxExcludedNodes = 8
	// maxSegments caps retained closed segment records in status.
	maxSegments = 64
)

// TrainTaskReconciler reconciles a TrainTask object.
type TrainTaskReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder recorder.EventRecorder

	// GPULabel, GPUTolerationKeys, SharedMemoryRatio, ServiceAccountName,
	// RDMAResourceName, RDMAPerWorker and DefaultMasterPort are operator-wide
	// render options (flags in main.go).
	GPULabel           string
	GPUTolerationKeys  []string
	SharedMemoryRatio  float64
	ServiceAccountName string
	RDMAResourceName   string
	RDMAPerWorker      int32
	DefaultMasterPort  int32

	// DefaultQueueName is the Kueue LocalQueue used when a TrainTask does not
	// set spec.queueName. Empty means tasks are not queued through Kueue unless
	// they name a queue themselves.
	DefaultQueueName string

	// DefaultTTLSecondsAfterFinished cleans up finished round objects when
	// spec.ttlSecondsAfterFinished is unset. Nil disables default TTL.
	DefaultTTLSecondsAfterFinished *int32

	// UnhealthyNodeConditions and UnhealthyNodeTaints extend node health checks
	// beyond NodeReady (e.g. NPD/DCGM conditions and diagnostic quarantine taints).
	UnhealthyNodeConditions []NodeConditionRule
	UnhealthyNodeTaints     []NodeTaintRule

	// Now is overridable for tests.
	Now func() time.Time
}

// +kubebuilder:rbac:groups=trainjob.scclabs.dev,resources=traintasks,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=trainjob.scclabs.dev,resources=traintasks/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=trainjob.scclabs.dev,resources=traintasks/finalizers,verbs=update
// +kubebuilder:rbac:groups=trainer.kubeflow.org,resources=trainjobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=trainer.kubeflow.org,resources=trainjobs/status,verbs=get;list;watch
// +kubebuilder:rbac:groups=trainer.kubeflow.org,resources=trainingruntimes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=jobset.x-k8s.io,resources=jobsets,verbs=get;list;watch
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=instancetypes,verbs=get;list;watch
// +kubebuilder:rbac:groups=modelhub.scclabs.dev,resources=modelcaches,verbs=get;list;watch

// Reconcile drives one TrainTask through its lifecycle.
func (r *TrainTaskReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var task trainjobv1alpha1.TrainTask
	if err := r.Get(ctx, req.NamespacedName, &task); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !task.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	now := r.now()
	origStatus := task.Status.DeepCopy()

	// Apply a pending user action (stop / continue / rerun) before anything else.
	// The change lives in spec/metadata, so it must be persisted with Update and
	// reconciled again — status-only writes would silently drop it.
	if r.applyAction(&task) {
		if err := r.Update(ctx, &task); err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{RequeueAfter: time.Second}, nil
			}
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}

	// A continue request resets per-run budgets, which is a status change and is
	// therefore applied here rather than in applyAction.
	r.applyStatusAction(&task)

	// A new spec.runID starts a fresh run: counters, exclusions, segments reset.
	if task.Spec.RunID != task.Status.RunID {
		if err := r.beginRun(ctx, &task); err != nil {
			return ctrl.Result{}, err
		}
	}

	task.Status.ObservedGeneration = task.Generation

	// Counter increments decided by this reconcile wait here until the status
	// that records them is durable.
	delta := &roundMetricDelta{}
	result, err := r.reconcile(ctx, &task, now, delta)
	if err != nil {
		if errors.Is(err, errStatusConflict) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, err
	}

	if !equalStatus(origStatus, &task.Status) {
		if err := r.Status().Update(ctx, &task); err != nil {
			if apierrors.IsConflict(err) {
				// Nothing was persisted, so the counters were left untouched
				// too: the requeued reconcile decides again and counts once.
				return ctrl.Result{RequeueAfter: time.Second}, nil
			}
			return ctrl.Result{}, err
		}
		// The status recording the decision is durable now, which is what makes
		// the round's counters safe to move.
		delta.apply()
		logger.V(1).Info("Status updated", "phase", task.Status.Phase,
			"run", task.Status.RunID, "round", task.Status.Round)
	}
	r.runDeferredDeletes(ctx, &task, delta)
	return result, nil
}

// reconcile is the phase machine; it mutates task.Status in memory and returns
// the requeue interval. Counter increments are recorded on delta instead of
// being applied directly: only the caller that persists the status may apply
// them.
func (r *TrainTaskReconciler) reconcile(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	now time.Time, delta *roundMetricDelta) (ctrl.Result, error) {
	// User stopped: close the segment, drop the round, release everything.
	if !task.Spec.WantsRunning() {
		if task.Status.Phase != trainjobv1alpha1.PhaseStopped {
			r.stopRound(task, now, trainjobv1alpha1.ReasonUserStopped, delta)
			task.Status.Phase = trainjobv1alpha1.PhaseStopped
			task.Status.Reason = trainjobv1alpha1.ReasonUserStopped
			task.Status.Message = "已停止：用户停止运行，worker 已释放"
			task.Status.CompletionTime = timePtr(now)
			r.setCondition(task, ConditionStopped, metav1.ConditionTrue, "UserStopped", "stopped by the user")
			r.setCondition(task, ConditionWorkersReady, metav1.ConditionFalse, "Stopped", "task stopped by user")
			delta.terminalTransition(trainjobv1alpha1.PhaseStopped, trainjobv1alpha1.ReasonUserStopped)
			r.event(task, corev1.EventTypeNormal, "Stopped", "task stopped by user")
		}
		return r.maybeCleanupTTL(ctx, task, now), nil
	}

	// Resuming a Stopped task directly via spec.desiredState=Running / spec.suspend=false
	// behaves like continue: keep RUN_ID, reset failure/preemption budgets, advance round.
	if task.Status.Phase == trainjobv1alpha1.PhaseStopped {
		r.resumeStopped(task)
	}

	// Terminal states are final until a new RUN_ID or a continue action.
	if task.Status.Phase.IsTerminal() {
		return r.maybeCleanupTTL(ctx, task, now), nil
	}

	// The flavor seeds worker shape, scheduling and metering in an effective
	// copy only, keeping task.Spec untouched. spec.instanceTypeRef is frozen
	// for the life of a run, so a broken reference only happens at creation,
	// on re-run, or when the flavor is removed; holding here keeps the task
	// from rendering the wrong hardware and resumes as soon as it resolves.
	effective, flavor, err := r.resolveInstanceType(ctx, task)
	if err != nil {
		r.markInstanceTypeFailed(task, err)
		return ctrl.Result{}, nil
	}

	// Model caches resolve to read-only PVC mounts on the effective copy, so a
	// cache that is still warming holds the task instead of starting workers
	// without their model.
	if !r.resolveModelMounts(ctx, task, effective) {
		return ctrl.Result{}, nil
	}

	round := render.Round{
		RunID:         task.Spec.RunID,
		Round:         max(task.Status.Round, 1),
		RestartCount:  task.Status.RestartCount,
		ExcludedNodes: task.Status.ExcludedNodes,
		Flavor:        flavor,
	}
	task.Status.Round = round.Round
	task.Status.RunID = task.Spec.RunID

	// Max runtime is measured on metered time, not wall clock.
	r.accrueMetering(task, now)
	if limit := task.Spec.FaultTolerance.MaxRuntimeSeconds; limit > 0 && task.Status.MeteredSeconds >= limit {
		r.endRun(task, now, trainjobv1alpha1.ReasonMaxRuntimeExceeded, delta)
		return r.maybeCleanupTTL(ctx, task, now), nil
	}

	// Enforce recovery backoff before creating the next round, even if child
	// deletion watch events trigger an early Reconcile.
	if task.Status.Phase == trainjobv1alpha1.PhaseRecovering && task.Status.NextRoundAfter != nil {
		if remaining := task.Status.NextRoundAfter.Sub(now); remaining > 0 {
			return ctrl.Result{RequeueAfter: remaining}, nil
		}
		task.Status.NextRoundAfter = nil
	}

	var tj trainerv1alpha1.TrainJob
	err = r.Get(ctx, types.NamespacedName{Namespace: task.Namespace, Name: render.Names(task.Name, round)}, &tj)
	switch {
	case apierrors.IsNotFound(err):
		// A round we started whose TrainJob vanished was removed by the platform
		// (preemption / eviction), not by us: charge the preemption budget.
		if task.Status.StartedRound == round.Round && round.Round > 0 {
			log.FromContext(ctx).V(1).Info("Round TrainJob vanished",
				"trainTask", task.Name, "round", round.Round, "phase", task.Status.Phase)
			// finishRound charges the preemption budget for ReasonPreempted.
			return r.finishRound(ctx, task, round, now, trainjobv1alpha1.ReasonPreempted,
				fmt.Sprintf("round %d was removed by the platform", round.Round), delta)
		}
		// Leftovers from a deleted predecessor keep the round's name after their
		// TrainJob is gone: Trainer cannot create its JobSet, and the TrainingRuntime
		// would be rejected as foreign. Wait until the name is free.
		if free, err := r.roundNameAvailable(ctx, task, round); err != nil {
			return ctrl.Result{}, err
		} else if !free {
			log.FromContext(ctx).V(1).Info("Waiting for leftover round objects to go",
				"trainTask", task.Name, "round", round.Round)
			r.event(task, corev1.EventTypeNormal, "RoundNameBusy",
				fmt.Sprintf("round %d name still held by leftover objects", round.Round))
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return r.startOrQueue(ctx, task, effective, round, now, delta)
	case err != nil:
		return ctrl.Result{}, err
	}

	// A same-named TrainJob controlled by another TrainTask is left over from a
	// deleted predecessor. It is not this round's object: observing it would let
	// its later garbage collection look like a platform removal and charge a
	// preemption. Drop the status claim and either wait for it to finish
	// terminating or delete the orphan.
	if !metav1.IsControlledBy(&tj, task) {
		task.Status.StartedRound = 0
		if !tj.DeletionTimestamp.IsZero() {
			log.FromContext(ctx).V(1).Info("Waiting for foreign TrainJob to terminate",
				"trainTask", task.Name, "trainJob", tj.Name)
			r.event(task, corev1.EventTypeNormal, "ForeignTrainJobTerminating",
				fmt.Sprintf("waiting for leftover TrainJob %s to go", tj.Name))
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		if err := r.Delete(ctx, &tj); err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, fmt.Errorf("delete foreign train job: %w", err)
		}
		r.event(task, corev1.EventTypeNormal, "ForeignTrainJobDeleted",
			fmt.Sprintf("deleted leftover TrainJob %s owned by another TrainTask", tj.Name))
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}

	return r.observeRound(ctx, task, &tj, round, now, delta)
}

// roundNameAvailable reports whether the round's name is free to start: no
// foreign TrainingRuntime and no JobSet left over from another TrainTask. A
// JobSet counts as ours only when its controller TrainJob exists and is
// controlled by this task.
func (r *TrainTaskReconciler) roundNameAvailable(ctx context.Context,
	task *trainjobv1alpha1.TrainTask, round render.Round) (bool, error) {
	name := render.Names(task.Name, round)
	key := types.NamespacedName{Namespace: task.Namespace, Name: name}

	var rt trainerv1alpha1.TrainingRuntime
	switch err := r.Get(ctx, key, &rt); {
	case err == nil:
		if !metav1.IsControlledBy(&rt, task) {
			return false, nil
		}
	case !apierrors.IsNotFound(err):
		return false, err
	}

	var js jobsetv1alpha2.JobSet
	switch err := r.Get(ctx, key, &js); {
	case err == nil:
		owner := metav1.GetControllerOf(&js)
		if owner == nil || owner.Kind != "TrainJob" {
			return false, nil
		}
		var tj trainerv1alpha1.TrainJob
		if err := r.Get(ctx, types.NamespacedName{Namespace: task.Namespace, Name: owner.Name}, &tj); err != nil {
			return false, nil
		}
		if tj.UID != owner.UID || !metav1.IsControlledBy(&tj, task) {
			return false, nil
		}
		return true, nil
	case !apierrors.IsNotFound(err):
		return false, err
	}

	// A Job of the round whose JobSet is gone is a leftover too: Job names are
	// fixed ("<round>-node-0", ...), so a new round would collide with them.
	var jobs batchv1.JobList
	if err := r.List(ctx, &jobs, client.InNamespace(task.Namespace),
		client.MatchingLabels{"jobset.sigs.k8s.io/jobset-name": name}); err != nil {
		return false, err
	}
	return len(jobs.Items) == 0, nil
}

// startOrQueue creates the round's TrainJob and leaves the task Queued until
// Kueue admits it.
func (r *TrainTaskReconciler) startOrQueue(ctx context.Context, task, effective *trainjobv1alpha1.TrainTask,
	round render.Round, now time.Time, delta *roundMetricDelta) (ctrl.Result, error) {
	if task.Status.QueuedSince == nil {
		task.Status.QueuedSince = timePtr(now)
	}
	if r.queueExpired(task, now, delta) {
		return r.maybeCleanupTTL(ctx, task, now), nil
	}

	// The TrainJob is created suspended when a queue is configured (or a cluster
	// webhook may suspend it on admission). Inspect the created TrainJob so we
	// enter Queued whenever Spec.Suspend is true after admission.
	tj, err := r.startRound(ctx, task, effective, round)
	if err != nil {
		return ctrl.Result{}, err
	}
	task.Status.StartedRound = round.Round

	// Without a queue (and when no admission webhook suspended the TrainJob),
	// workers start as soon as the scheduler places them.
	if !suspended(tj) {
		task.Status.Phase = trainjobv1alpha1.PhaseStarting
		task.Status.QueuedSince = nil
		task.Status.StartingSince = timePtr(now)
		task.Status.Message = "启动中：等待 worker 调度"
		r.setCondition(task, ConditionQueued, metav1.ConditionTrue, ConditionReasonAdmitted, "queueing disabled")
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	task.Status.Phase = trainjobv1alpha1.PhaseQueued
	task.Status.Message = "排队中：等待 Kueue 准入"
	r.setCondition(task, ConditionQueued, metav1.ConditionFalse, ConditionReasonNotAdmitted, "waiting for Kueue admission")
	r.event(task, corev1.EventTypeNormal, "Queued", "TrainJob created suspended, waiting for Kueue admission")
	return ctrl.Result{RequeueAfter: queueRequeue}, nil
}

// renderOptions are the operator-wide values injected into every rendered object.
func (r *TrainTaskReconciler) renderOptions() render.Options {
	return render.Options{
		GPULabel:           r.GPULabel,
		GPUTolerationKeys:  r.GPUTolerationKeys,
		SharedMemoryRatio:  r.SharedMemoryRatio,
		ServiceAccountName: r.ServiceAccountName,
		DefaultQueueName:   r.DefaultQueueName,
		RDMAResourceName:   r.RDMAResourceName,
		RDMAPerWorker:      r.RDMAPerWorker,
		DefaultMasterPort:  r.DefaultMasterPort,
	}
}

// queueExpired enforces the queue timeout and reports whether the task was
// interrupted. It runs on every reconcile of a Queued task because a suspended
// TrainJob can wait for as long as Kueue keeps it out of the queue.
// A timeout can also fire mid-restart, when the previous round was already
// metered, so it closes whatever segment is open and drops stale round objects.
func (r *TrainTaskReconciler) queueExpired(task *trainjobv1alpha1.TrainTask,
	now time.Time, delta *roundMetricDelta) bool {
	timeout := time.Duration(task.Spec.FaultTolerance.QueueTimeoutSeconds) * time.Second
	if timeout <= 0 || task.Status.QueuedSince == nil || now.Sub(task.Status.QueuedSince.Time) <= timeout {
		return false
	}
	r.stopRound(task, now, trainjobv1alpha1.ReasonQueueTimeout, delta)
	task.Status.Phase = trainjobv1alpha1.PhaseInterrupted
	task.Status.Reason = trainjobv1alpha1.ReasonQueueTimeout
	task.Status.Message = "已中断：排队超时，未获得资源"
	task.Status.CompletionTime = timePtr(now)
	r.setCondition(task, ConditionQueued, metav1.ConditionFalse, trainjobv1alpha1.ReasonQueueTimeout, "queue timeout")
	delta.terminalTransition(trainjobv1alpha1.PhaseInterrupted, trainjobv1alpha1.ReasonQueueTimeout)
	r.event(task, corev1.EventTypeWarning, "QueueTimeout", "task waited longer than the queue timeout")
	return true
}

// startRound renders the runtime and TrainJob for the round and creates them.
func (r *TrainTaskReconciler) startRound(ctx context.Context, task, effective *trainjobv1alpha1.TrainTask, round render.Round) (*trainerv1alpha1.TrainJob, error) {
	opts := r.renderOptions()

	rt := render.TrainingRuntime(effective, round, opts)
	if err := controllerutil.SetControllerReference(task, rt, r.Scheme); err != nil {
		return nil, err
	}
	if err := r.Create(ctx, rt); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return nil, fmt.Errorf("create training runtime: %w", err)
		}
		var existing trainerv1alpha1.TrainingRuntime
		if getErr := r.Get(ctx, client.ObjectKeyFromObject(rt), &existing); getErr != nil {
			return nil, fmt.Errorf("get existing training runtime: %w", getErr)
		}
		if !metav1.IsControlledBy(&existing, task) {
			return nil, fmt.Errorf("training runtime %s already exists and is not owned by TrainTask %s", rt.Name, task.Name)
		}
	}

	tj := render.TrainJob(effective, round, opts)
	if err := controllerutil.SetControllerReference(task, tj, r.Scheme); err != nil {
		return nil, err
	}
	if err := r.Create(ctx, tj); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return nil, fmt.Errorf("create train job: %w", err)
		}
		var existing trainerv1alpha1.TrainJob
		if getErr := r.Get(ctx, client.ObjectKeyFromObject(tj), &existing); getErr != nil {
			return nil, fmt.Errorf("get existing train job: %w", getErr)
		}
		if !metav1.IsControlledBy(&existing, task) {
			return nil, fmt.Errorf("train job %s already exists and is not owned by TrainTask %s", tj.Name, task.Name)
		}
		return &existing, nil
	}
	return tj, nil
}

// observeRound reads the current round's pods and TrainJob and advances the phase.
func (r *TrainTaskReconciler) observeRound(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	tj *trainerv1alpha1.TrainJob, round render.Round, now time.Time, delta *roundMetricDelta) (ctrl.Result, error) {

	pods, err := r.roundPods(ctx, task, tj, round)
	if err != nil {
		return ctrl.Result{}, err
	}

	// Queued resolves into Starting only after Kueue admits the round. A
	// suspended TrainJob has no worker pods yet, so nothing is starting: keeping
	// the task Queued keeps the queue timeout running and the startup timeout
	// stopped.
	// A Recovering task whose round is still suspended means the status write that
	// opened this round was lost: the TrainJob was created, not preempted.
	if task.Status.Phase == trainjobv1alpha1.PhaseQueued || task.Status.Phase == "" ||
		(task.Status.Phase == trainjobv1alpha1.PhaseRecovering && suspended(tj)) {
		if suspended(tj) {
			if task.Status.QueuedSince == nil {
				task.Status.QueuedSince = timePtr(now)
			}
			if r.queueExpired(task, now, delta) {
				return r.maybeCleanupTTL(ctx, task, now), nil
			}
			task.Status.Phase = trainjobv1alpha1.PhaseQueued
			task.Status.Message = "排队中：等待 Kueue 准入"
			r.setCondition(task, ConditionQueued, metav1.ConditionFalse, ConditionReasonNotAdmitted, "waiting for Kueue admission")
			return ctrl.Result{RequeueAfter: queueRequeue}, nil
		}
		task.Status.Phase = trainjobv1alpha1.PhaseStarting
		task.Status.QueuedSince = nil
		if task.Status.StartingSince == nil {
			task.Status.StartingSince = timePtr(now)
		}
		r.setCondition(task, ConditionQueued, metav1.ConditionTrue, ConditionReasonAdmitted, "admitted by Kueue")
		r.event(task, corev1.EventTypeNormal, "Admitted", "Kueue admitted the TrainJob")
	}

	// Kueue re-suspends an admitted TrainJob to preempt it. The round lost its
	// quota, which is a preemption, not a failure: it spends the preemption
	// budget and the next round queues again.
	if suspended(tj) {
		return r.finishRound(ctx, task, round, now, trainjobv1alpha1.ReasonPreempted,
			"Kueue suspended the TrainJob to reclaim its quota", delta)
	}

	r.refreshWorkers(task, pods)

	if task.Status.Phase == trainjobv1alpha1.PhaseStarting || task.Status.Phase == trainjobv1alpha1.PhaseRecovering {
		if allRunning(pods, int(task.Spec.Workers)) {
			r.markRunning(task, pods, now)
			r.event(task, corev1.EventTypeNormal, "Running", "all workers are running")
			return ctrl.Result{RequeueAfter: runningRequeue}, nil
		}
		r.updateStartingStep(task, pods, now)
		if stepFailed := r.detectStartupFailure(task, pods, now); stepFailed != "" {
			return r.finishRound(ctx, task, round, now, stepFailed, "", delta)
		}
		// A short round can start and finish between two polls, so the phase is
		// still Starting when the TrainJob turns terminal. Without this the
		// status would requeue forever and never reach Succeeded or Failed.
		if done, reason := trainJobOutcome(tj); done {
			reason = r.enrichTerminalFailure(ctx, task, pods, now, reason)
			r.openSegmentFromPods(task, pods, now)
			return r.concludeRound(ctx, task, round, now, reason, delta)
		}
		return ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	// Running: the TrainJob condition decides the round's outcome.
	if done, reason := trainJobOutcome(tj); done {
		reason = r.enrichTerminalFailure(ctx, task, pods, now, reason)
		return r.concludeRound(ctx, task, round, now, reason, delta)
	}
	if failed := r.detectWorkerFailure(ctx, task, pods, now); failed != "" {
		return r.finishRound(ctx, task, round, now, failed, "", delta)
	}

	r.accrueMetering(task, now)
	return ctrl.Result{RequeueAfter: runningRequeue}, nil
}

// errStatusConflict reports that a round outcome could not be persisted because
// the TrainTask changed under us. Nothing was deleted or announced; the next
// reconcile observes the round again and settles it.
var errStatusConflict = errors.New("round outcome status update conflicted")

// roundMetricDelta carries the counter increments one reconcile has decided on
// but not applied yet. A counter may only move once the status write recording
// the decision has succeeded: a conflicting write replays the whole reconcile,
// and a counter already incremented for the rejected write would count the same
// round again.
type roundMetricDelta struct {
	roundTerminations map[string]int
	taskTerminal      map[terminalKey]int

	// deletions are round objects this decision removes. They are deleted only
	// after the status recording the decision is durable (see runDeferredDeletes),
	// so a lost status write cannot leave a round that is gone while the status
	// still says it is running.
	deletions []render.Round
}

// deferDelete schedules a round's objects for removal after the decision is persisted.
func (d *roundMetricDelta) deferDelete(round render.Round) {
	d.deletions = append(d.deletions, round)
}

// runDeferredDeletes removes the round objects scheduled by this reconcile.
// It runs after the status write succeeded, or when nothing needed writing.
func (r *TrainTaskReconciler) runDeferredDeletes(ctx context.Context, task *trainjobv1alpha1.TrainTask, delta *roundMetricDelta) {
	for _, round := range delta.deletions {
		r.deleteRound(ctx, task, round)
	}
	delta.deletions = nil
}

type terminalKey struct {
	phase  string
	reason string
}

// roundTermination records one ended round by end reason.
func (d *roundMetricDelta) roundTermination(reason string) {
	if d.roundTerminations == nil {
		d.roundTerminations = map[string]int{}
	}
	d.roundTerminations[reason]++
}

// terminalTransition records one task entering a terminal phase.
func (d *roundMetricDelta) terminalTransition(phase trainjobv1alpha1.TrainTaskPhase, reason string) {
	if d.taskTerminal == nil {
		d.taskTerminal = map[terminalKey]int{}
	}
	d.taskTerminal[terminalKey{phase: string(phase), reason: reason}]++
}

// apply moves the counters and empties the delta, so the several persistence
// points of one reconcile can each apply it without counting anything twice.
func (d *roundMetricDelta) apply() {
	for reason, n := range d.roundTerminations {
		metrics.RoundTerminationsTotal.WithLabelValues(reason).Add(float64(n))
	}
	for key, n := range d.taskTerminal {
		metrics.TaskTerminalTotal.WithLabelValues(key.phase, key.reason).Add(float64(n))
	}
	clear(d.roundTerminations)
	clear(d.taskTerminal)
}

// finishRound closes the segment, meters it and decides restart vs terminal.
// For a failed round it persists the outcome before the round's objects are
// deleted and before any event is emitted, so a lost status write cannot leave
// the platform-side state ahead of the recorded state. preemptNote, when set, is
// emitted as a Preempted event after the outcome is persisted.
func (r *TrainTaskReconciler) finishRound(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	round render.Round, now time.Time, reason string, preemptNote string,
	delta *roundMetricDelta) (ctrl.Result, error) {

	r.closeSegment(task, now, reason)
	delta.roundTermination(reason)

	success := reason == trainjobv1alpha1.ReasonSucceeded
	if success {
		// Keep the finished round and its pods by default (until TTL, if configured):
		// they are the only record of the workers' output, and a Succeeded pod holds
		// no compute resources. Deleting the task still cascades everything away.
		task.Status.Phase = trainjobv1alpha1.PhaseSucceeded
		task.Status.Reason = reason
		task.Status.Message = "成功：所有 worker 正常退出"
		task.Status.CompletionTime = timePtr(now)
		delta.terminalTransition(trainjobv1alpha1.PhaseSucceeded, reason)
		r.event(task, corev1.EventTypeNormal, "Succeeded", "all workers exited successfully")
		return r.maybeCleanupTTL(ctx, task, now), nil
	}

	// Classify: preemption spends the preemption budget, node failure spends
	// the node-failure budget, and everything else spends the user restart budget.
	switch reason {
	case trainjobv1alpha1.ReasonPreempted:
		task.Status.PreemptionCount++
	case trainjobv1alpha1.ReasonNodeFailure:
		task.Status.NodeFailureCount++
	default:
		task.Status.RestartCount++
	}
	task.Status.Message = fmt.Sprintf("恢复中：第 %d 轮结束（%s）", round.Round, reason)

	maxRestarts := task.Spec.EffectiveMaxRestarts()
	maxPreemptions := task.Spec.EffectiveMaxPreemptions()
	maxNodeFailures := task.Spec.EffectiveMaxNodeFailures()
	task.Status.MaxRestarts = maxRestarts
	task.Status.MaxPreemptions = maxPreemptions
	task.Status.MaxNodeFailures = maxNodeFailures

	var terminalReason string
	res := ctrl.Result{}
	switch {
	case task.Status.PreemptionCount > maxPreemptions:
		terminalReason = trainjobv1alpha1.ReasonPreemptionsExhausted
		r.terminal(task, now, trainjobv1alpha1.PhaseInterrupted, terminalReason, "已中断：抢占重排次数已达上限", delta)
	case task.Status.NodeFailureCount > maxNodeFailures:
		terminalReason = trainjobv1alpha1.ReasonNodeFailuresExhausted
		r.terminal(task, now, trainjobv1alpha1.PhaseInterrupted, terminalReason, "已中断：节点故障恢复次数已达上限", delta)
	case task.Status.RestartCount > maxRestarts:
		terminalReason = trainjobv1alpha1.ReasonRestartsExhausted
		r.terminal(task, now, trainjobv1alpha1.PhaseFailed, terminalReason, "失败：自动重启次数已达上限", delta)
	default:
		// Back off a little so a crash loop cannot spin the API server.
		backoff := time.Duration(min(10*int(task.Status.RestartCount)+5, 60)) * time.Second
		task.Status.Phase = trainjobv1alpha1.PhaseRecovering
		task.Status.Reason = reason
		task.Status.Round = round.Round + 1
		task.Status.QueuedSince = nil
		task.Status.NextRoundAfter = timePtr(now.Add(backoff))
		task.Status.StartingStep = ""
		task.Status.StartingSince = nil
		res = ctrl.Result{RequeueAfter: backoff}
	}

	// The round is removed below. Record that first: if this write is lost, the
	// next reconcile must not read the still-present round as platform-removed.
	task.Status.StartedRound = 0
	if err := r.Status().Update(ctx, task); err != nil {
		if apierrors.IsConflict(err) {
			// The outcome was not recorded, so nothing is counted: the requeued
			// reconcile settles the still-present round again.
			return ctrl.Result{}, errStatusConflict
		}
		return ctrl.Result{}, err
	}
	// The outcome is durable, so the counters that describe it may move now.
	delta.apply()

	// A round that failed is replaced by the next one, so drop it before the
	// gang re-queues: leaving it would keep its pods and their GPU/NIC
	// requests counted against the next round's admission.
	r.deleteRound(ctx, task, round)
	if preemptNote != "" {
		r.event(task, corev1.EventTypeWarning, "Preempted", preemptNote)
	}
	r.event(task, corev1.EventTypeWarning, "RoundFailed", fmt.Sprintf("round %d ended: %s", round.Round, reason))
	if terminalReason != "" {
		r.event(task, corev1.EventTypeWarning, terminalReason, task.Status.Message)
	}
	return res, nil
}

// terminal moves the task to a final phase. The caller emits the event once the
// outcome is persisted.
func (r *TrainTaskReconciler) terminal(task *trainjobv1alpha1.TrainTask,
	now time.Time, phase trainjobv1alpha1.TrainTaskPhase, reason, message string, delta *roundMetricDelta) {
	task.Status.Phase = phase
	task.Status.Reason = reason
	task.Status.Message = message
	task.Status.CompletionTime = timePtr(now)
	task.Status.NextRoundAfter = nil
	delta.terminalTransition(phase, reason)
}

// endRun closes an open segment and terminates the run.
func (r *TrainTaskReconciler) endRun(task *trainjobv1alpha1.TrainTask,
	now time.Time, reason string, delta *roundMetricDelta) {
	r.closeSegment(task, now, reason)
	delta.roundTermination(reason)
	round := render.Round{RunID: task.Spec.RunID, Round: max(task.Status.Round, 1)}
	delta.deferDelete(round)
	phase := trainjobv1alpha1.PhaseFailed
	switch reason {
	case trainjobv1alpha1.ReasonMaxRuntimeExceeded:
		phase = trainjobv1alpha1.PhaseFailed
	case trainjobv1alpha1.ReasonUserStopped:
		phase = trainjobv1alpha1.PhaseStopped
	}
	task.Status.Phase = phase
	task.Status.Reason = reason
	task.Status.Message = "失败：已达最长运行时长，任务终止"
	task.Status.CompletionTime = timePtr(now)
	task.Status.NextRoundAfter = nil
	delta.terminalTransition(phase, reason)
	r.event(task, corev1.EventTypeWarning, reason, task.Status.Message)
}

// stopRound closes the segment and removes the round's objects.
func (r *TrainTaskReconciler) stopRound(task *trainjobv1alpha1.TrainTask,
	now time.Time, reason string, delta *roundMetricDelta) {
	r.closeSegment(task, now, reason)
	delta.roundTermination(reason)
	round := render.Round{RunID: task.Spec.RunID, Round: max(task.Status.Round, 1)}
	delta.deferDelete(round)
	task.Status.Workers = nil
	task.Status.StartingStep = ""
	task.Status.QueuedSince = nil
	task.Status.StartingSince = nil
	task.Status.NextRoundAfter = nil
}

// maybeCleanupTTL reclaims finished round objects (e.g. Succeeded TrainJob,
// JobSet, headless Service, and Pods) once TTLSecondsAfterFinished has elapsed.
func (r *TrainTaskReconciler) maybeCleanupTTL(ctx context.Context, task *trainjobv1alpha1.TrainTask, now time.Time) ctrl.Result {
	if task.Status.StartedRound == 0 || task.Status.CompletionTime == nil {
		return ctrl.Result{}
	}
	var ttl *int32
	if task.Spec.TTLSecondsAfterFinished != nil {
		ttl = task.Spec.TTLSecondsAfterFinished
	} else if r.DefaultTTLSecondsAfterFinished != nil {
		ttl = r.DefaultTTLSecondsAfterFinished
	}
	if ttl == nil {
		return ctrl.Result{}
	}
	expireAt := task.Status.CompletionTime.Add(time.Duration(*ttl) * time.Second)
	if remaining := expireAt.Sub(now); remaining > 0 {
		return ctrl.Result{RequeueAfter: remaining}
	}
	round := render.Round{RunID: task.Status.RunID, Round: task.Status.StartedRound}
	r.deleteRound(ctx, task, round)
	r.event(task, corev1.EventTypeNormal, "TTLCleanup", fmt.Sprintf("cleaned up round %d resources after TTL", round.Round))
	return ctrl.Result{}
}

// beginRun resets per-run state when spec.runID changes (重跑).
func (r *TrainTaskReconciler) beginRun(ctx context.Context, task *trainjobv1alpha1.TrainTask) error {
	oldRun := task.Status.RunID

	// Remove everything owned by the previous run.
	var tjs trainerv1alpha1.TrainJobList
	if err := r.List(ctx, &tjs, client.InNamespace(task.Namespace),
		client.MatchingLabels{taskLabel: task.Name}); err != nil {
		return err
	}
	for i := range tjs.Items {
		if ref := metav1.GetControllerOf(&tjs.Items[i]); ref == nil || ref.UID != task.UID {
			continue
		}
		if err := r.Delete(ctx, &tjs.Items[i]); client.IgnoreNotFound(err) != nil {
			return err
		}
	}

	var rts trainerv1alpha1.TrainingRuntimeList
	if err := r.List(ctx, &rts, client.InNamespace(task.Namespace),
		client.MatchingLabels{taskLabel: task.Name}); err != nil {
		return err
	}
	for i := range rts.Items {
		if ref := metav1.GetControllerOf(&rts.Items[i]); ref == nil || ref.UID != task.UID {
			continue
		}
		if err := r.Delete(ctx, &rts.Items[i]); client.IgnoreNotFound(err) != nil {
			return err
		}
	}

	task.Status.RunID = task.Spec.RunID
	task.Status.Round = 1
	task.Status.StartedRound = 0
	task.Status.RestartCount = 0
	task.Status.PreemptionCount = 0
	task.Status.NodeFailureCount = 0
	task.Status.LastFailureSummary = ""
	task.Status.ExcludedNodes = nil
	task.Status.MeteredSeconds = 0
	task.Status.MeteredGPUSeconds = 0
	task.Status.ArchivedMeteredSeconds = 0
	task.Status.ArchivedMeteredGPUSeconds = 0
	task.Status.Segments = nil
	task.Status.Workers = nil
	task.Status.StartedAt = nil
	task.Status.CompletionTime = nil
	task.Status.SegmentStartedAt = nil
	task.Status.QueuedSince = nil
	task.Status.StartingSince = nil
	task.Status.NextRoundAfter = nil
	task.Status.Reason = ""
	task.Status.StartingStep = ""
	task.Status.AppliedAction = ""
	task.Status.Phase = trainjobv1alpha1.PhaseQueued
	task.Status.Message = "排队中"
	r.setCondition(task, ConditionStopped, metav1.ConditionFalse, "RunStarted", "run started")
	if oldRun != 0 {
		r.event(task, corev1.EventTypeNormal, "RunStarted", fmt.Sprintf("run %d started", task.Spec.RunID))
	}
	return nil
}

func (r *TrainTaskReconciler) deleteRound(ctx context.Context, task *trainjobv1alpha1.TrainTask, round render.Round) {
	task.Status.StartedRound = 0
	name := render.Names(task.Name, round)
	_ = r.Delete(ctx, &trainerv1alpha1.TrainJob{Name: name, Namespace: task.Namespace})
	_ = r.Delete(ctx, &trainerv1alpha1.TrainingRuntime{Name: name, Namespace: task.Namespace})
}

// roundPods lists the worker pods of one round.
func (r *TrainTaskReconciler) roundPods(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	tj *trainerv1alpha1.TrainJob, round render.Round) ([]corev1.Pod, error) {
	// Pods carry the task/round labels too, so a predecessor's pods still
	// terminating under the same name would be read as this round's workers.
	// The JobSet UID tells them apart; it is only known once our JobSet exists.
	var currentJobSet types.UID
	var js jobsetv1alpha2.JobSet
	switch err := r.Get(ctx, types.NamespacedName{
		Namespace: task.Namespace, Name: render.Names(task.Name, round),
	}, &js); {
	case err == nil:
		if owner := metav1.GetControllerOf(&js); owner != nil && owner.UID == tj.UID {
			currentJobSet = js.UID
		}
	case !apierrors.IsNotFound(err):
		return nil, err
	}

	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(task.Namespace), client.MatchingLabels{
		taskLabel:  task.Name,
		roundLabel: strconv.Itoa(int(round.Round)),
	}); err != nil {
		return nil, err
	}
	wantRun := strconv.Itoa(int(round.RunID))
	out := make([]corev1.Pod, 0, len(pods.Items))
	for i := range pods.Items {
		p := &pods.Items[i]
		if v, ok := p.Labels[render.RunIDLabel]; ok && v != wantRun {
			continue
		}
		if currentJobSet != "" {
			if v, ok := p.Labels[jobsetv1alpha2.JobSetUIDKey]; ok && v != string(currentJobSet) {
				continue
			}
		}
		if p.Labels[render.TrainerNodeLabel] == "trainer" {
			out = append(out, *p)
		}
	}
	slices.SortFunc(out, func(a, b corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

func allRunning(pods []corev1.Pod, want int) bool {
	if len(pods) < want {
		return false
	}
	for i := range pods {
		if pods[i].Status.Phase != corev1.PodRunning || !podReady(&pods[i]) {
			return false
		}
	}
	return true
}

func podReady(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return p.Status.Phase == corev1.PodRunning
}

// markRunning opens the metered segment (metering starts when every worker is
// running).
func (r *TrainTaskReconciler) markRunning(task *trainjobv1alpha1.TrainTask, pods []corev1.Pod, now time.Time) {
	task.Status.Phase = trainjobv1alpha1.PhaseRunning
	task.Status.Reason = ""
	task.Status.StartingStep = ""
	task.Status.QueuedSince = nil
	task.Status.StartingSince = nil
	task.Status.NextRoundAfter = nil
	task.Status.Message = "运行中"
	if task.Status.StartedAt == nil {
		task.Status.StartedAt = timePtr(now)
	}
	if task.Status.SegmentStartedAt == nil {
		task.Status.SegmentStartedAt = timePtr(now)
	}
	task.Status.Segments = append(task.Status.Segments, trainjobv1alpha1.RunSegment{
		RunID:         task.Spec.RunID,
		Round:         task.Status.Round,
		StartedAt:     timePtr(now),
		Workers:       task.Spec.Workers,
		GPUsPerWorker: effectiveGPUsPerWorker(task),
	})
	r.setCondition(task, ConditionWorkersReady, metav1.ConditionTrue, "AllRunning", "all workers are running")
	_ = pods
}

func effectiveGPUsPerWorker(task *trainjobv1alpha1.TrainTask) int32 {
	if task.Status.Resources != nil {
		return task.Status.Resources.GPUsPerWorker
	}
	return task.Spec.Resources.GPUsPerWorker
}

// openSegmentFromPods meters a round the operator never saw as Running. The
// segment is backdated to the earliest worker start so a short round still
// reports its metered time instead of zero.
func (r *TrainTaskReconciler) openSegmentFromPods(task *trainjobv1alpha1.TrainTask, pods []corev1.Pod, now time.Time) {
	if task.Status.SegmentStartedAt != nil {
		return
	}
	if n := len(task.Status.Segments); n > 0 &&
		task.Status.Segments[n-1].RunID == task.Spec.RunID &&
		task.Status.Segments[n-1].Round == task.Status.Round {
		return
	}
	start := now
	for i := range pods {
		if t := pods[i].Status.StartTime; t != nil && t.Time.Before(start) {
			start = t.Time
		}
	}
	if start.After(now) {
		start = now
	}
	if task.Status.StartedAt == nil {
		task.Status.StartedAt = timePtr(start)
	}
	task.Status.SegmentStartedAt = timePtr(start)
	task.Status.Segments = append(task.Status.Segments, trainjobv1alpha1.RunSegment{
		RunID:         task.Spec.RunID,
		Round:         task.Status.Round,
		StartedAt:     timePtr(start),
		Workers:       task.Spec.Workers,
		GPUsPerWorker: effectiveGPUsPerWorker(task),
	})
}

// updateStartingStep maps pod state onto the starting sub-steps.
func (r *TrainTaskReconciler) updateStartingStep(task *trainjobv1alpha1.TrainTask, pods []corev1.Pod, now time.Time) {
	step := trainjobv1alpha1.StepAllocatingResources
	for i := range pods {
		p := &pods[i]
		switch p.Status.Phase {
		case corev1.PodPending:
			for _, cs := range p.Status.ContainerStatuses {
				if cs.State.Waiting == nil {
					continue
				}
				reason := cs.State.Waiting.Reason
				switch {
				case reason == "ContainerCreating":
					step = laterStep(step, trainjobv1alpha1.StepMountingStorage)
				case reason == "CreateContainerConfigError" || reason == "CreateContainerError":
					step = laterStep(step, trainjobv1alpha1.StepMountingStorage)
				case strings.Contains(reason, "ImagePull") || reason == "ErrImagePull":
					step = laterStep(step, trainjobv1alpha1.StepPullingImage)
				default:
					step = laterStep(step, trainjobv1alpha1.StepStartingContainers)
				}
			}
			for _, cond := range p.Status.Conditions {
				if cond.Type == corev1.PodScheduled && cond.Status == corev1.ConditionFalse &&
					cond.Reason == corev1.PodReasonUnschedulable {
					step = trainjobv1alpha1.StepAllocatingResources
				}
			}
		case corev1.PodRunning:
			step = laterStep(step, trainjobv1alpha1.StepStartingContainers)
		}
	}
	task.Status.StartingStep = step
	task.Status.Message = fmt.Sprintf("启动中：%s", step)
	_ = now
}

func laterStep(cur, next string) string {
	order := map[string]int{
		trainjobv1alpha1.StepAllocatingResources: 0,
		trainjobv1alpha1.StepMountingStorage:     1,
		trainjobv1alpha1.StepPullingImage:        2,
		trainjobv1alpha1.StepStartingContainers:  3,
	}
	if order[next] > order[cur] {
		return next
	}
	return cur
}

// detectStartupFailure returns a reason when the round cannot start: image pull
// or config errors, or a startup that exceeds startupTimeout.
func (r *TrainTaskReconciler) detectStartupFailure(task *trainjobv1alpha1.TrainTask,
	pods []corev1.Pod, now time.Time) string {
	for i := range pods {
		for _, cs := range pods[i].Status.ContainerStatuses {
			if cs.State.Waiting == nil {
				continue
			}
			switch cs.State.Waiting.Reason {
			case "ImagePullBackOff", "ErrImagePull", "InvalidImageName":
				task.Status.Message = "启动失败：" + cs.State.Waiting.Message
				return trainjobv1alpha1.ReasonStartupCheckFailed
			case "CreateContainerConfigError":
				task.Status.Message = "启动失败：" + cs.State.Waiting.Message
				return trainjobv1alpha1.ReasonStartupCheckFailed
			}
		}
	}
	// The startup clock starts at admission, not at enqueue: time spent waiting
	// for Kueue must not count as a failed startup.
	if task.Status.StartingSince != nil && now.Sub(task.Status.StartingSince.Time) > startupTimeout {
		return trainjobv1alpha1.ReasonStartupCheckFailed
	}
	// Starting is timestamped by the earliest pod; fall back to segment start.
	for i := range pods {
		if started := pods[i].Status.StartTime; started != nil && now.Sub(started.Time) > startupTimeout {
			return trainjobv1alpha1.ReasonStartupCheckFailed
		}
	}
	return ""
}

// enrichTerminalFailure captures the container termination summary and checks
// whether an infrastructure node failure caused a TrainJob-reported ExitCode.
func (r *TrainTaskReconciler) enrichTerminalFailure(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	pods []corev1.Pod, now time.Time, reason string) string {
	if reason != trainjobv1alpha1.ReasonExitCode {
		return reason
	}
	if summary := extractFailureSummary(pods); summary != "" {
		task.Status.LastFailureSummary = summary
	}
	if r.excludeUnhealthyPodNodes(ctx, task, pods, now) {
		return trainjobv1alpha1.ReasonNodeFailure
	}
	return reason
}

// excludeUnhealthyPodNodes inspects the nodes hosting pods and excludes any
// missing or unhealthy node. It returns true if at least one node was unhealthy.
func (r *TrainTaskReconciler) excludeUnhealthyPodNodes(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	pods []corev1.Pod, now time.Time) bool {
	foundUnhealthy := false
	for i := range pods {
		nodeName := pods[i].Spec.NodeName
		if nodeName == "" {
			continue
		}
		var node corev1.Node
		if err := r.Get(ctx, types.NamespacedName{Name: nodeName}, &node); err != nil {
			if apierrors.IsNotFound(err) {
				r.excludeNode(task, nodeName)
				foundUnhealthy = true
			}
			continue
		}
		if r.isNodeUnhealthy(&node, now) {
			r.excludeNode(task, nodeName)
			foundUnhealthy = true
		}
	}
	return foundUnhealthy
}

// detectWorkerFailure returns a reason when the round failed for process exit
// or infrastructure reasons before the TrainJob condition has settled.
func (r *TrainTaskReconciler) detectWorkerFailure(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	pods []corev1.Pod, now time.Time) string {

	// Check pod/container failure first so a sibling pod getting deleted by
	// JobSet teardown is not misclassified as platform preemption.
	var hasExitFailure bool
	for i := range pods {
		p := &pods[i]
		if p.Status.Phase == corev1.PodFailed {
			if p.Status.Reason == "Evicted" {
				return trainjobv1alpha1.ReasonPreempted
			}
			if p.Status.Reason == "NodeAffinity" || p.Status.Reason == "Shutdown" || p.Status.Reason == "NodeShutdown" {
				if p.Spec.NodeName != "" {
					r.excludeNode(task, p.Spec.NodeName)
				}
				return trainjobv1alpha1.ReasonNodeFailure
			}
			hasExitFailure = true
		}
		for _, cs := range p.Status.ContainerStatuses {
			if cs.State.Terminated != nil && cs.State.Terminated.ExitCode != 0 {
				hasExitFailure = true
			}
		}
	}

	if hasExitFailure {
		if summary := extractFailureSummary(pods); summary != "" {
			task.Status.LastFailureSummary = summary
		}
	}

	if r.excludeUnhealthyPodNodes(ctx, task, pods, now) {
		return trainjobv1alpha1.ReasonNodeFailure
	}
	if hasExitFailure {
		return trainjobv1alpha1.ReasonExitCode
	}

	// A vanished/terminating pod on healthy nodes with no failed container means
	// external eviction or preemption.
	for i := range pods {
		if pods[i].DeletionTimestamp != nil {
			return trainjobv1alpha1.ReasonPreempted
		}
	}
	return ""
}

// excludeNode records a bad node for the rest of the run, FIFO-evicting past the cap.
func (r *TrainTaskReconciler) excludeNode(task *trainjobv1alpha1.TrainTask, node string) {
	if slices.Contains(task.Status.ExcludedNodes, node) {
		return
	}
	if len(task.Status.ExcludedNodes) >= maxExcludedNodes {
		task.Status.ExcludedNodes = task.Status.ExcludedNodes[1:]
	}
	task.Status.ExcludedNodes = append(task.Status.ExcludedNodes, node)
	r.event(task, corev1.EventTypeWarning, "NodeExcluded",
		fmt.Sprintf("node %s excluded for the rest of run %d", node, task.Spec.RunID))
}

func nodeUnhealthy(n *corev1.Node, now time.Time) bool {
	for _, c := range n.Status.Conditions {
		if c.Type != corev1.NodeReady {
			continue
		}
		switch c.Status {
		case corev1.ConditionTrue:
			return false
		case corev1.ConditionFalse:
			return true
		case corev1.ConditionUnknown:
			if c.LastTransitionTime.IsZero() {
				return true
			}
			return now.Sub(c.LastTransitionTime.Time) > nodeUnknownGrace
		}
	}
	return true
}

// refreshWorkers mirrors pod placement into status (运行记录).
func (r *TrainTaskReconciler) refreshWorkers(task *trainjobv1alpha1.TrainTask, pods []corev1.Pod) {
	workers := make([]trainjobv1alpha1.WorkerPod, 0, len(pods))
	for i := range pods {
		p := &pods[i]
		idx, _ := strconv.Atoi(p.Annotations["batch.kubernetes.io/job-completion-index"])
		workers = append(workers, trainjobv1alpha1.WorkerPod{
			Name:        p.Name,
			WorkerIndex: int32(idx),
			Node:        p.Spec.NodeName,
			Phase:       string(p.Status.Phase),
			Ready:       podReady(p),
		})
	}
	task.Status.Workers = workers
}

// accrueMetering updates the open segment's metered seconds.
func (r *TrainTaskReconciler) accrueMetering(task *trainjobv1alpha1.TrainTask, now time.Time) {
	start := task.Status.SegmentStartedAt
	if start == nil {
		return
	}
	if len(task.Status.Segments) == 0 {
		return
	}
	seg := &task.Status.Segments[len(task.Status.Segments)-1]
	if seg.EndedAt != nil {
		return
	}
	seconds := max(int64(now.Sub(start.Time).Seconds()), 0)
	seg.MeteredSeconds = seconds
	r.recomputeMetered(task)
}

// closeSegment ends the open metered segment and trims old history past maxSegments.
func (r *TrainTaskReconciler) closeSegment(task *trainjobv1alpha1.TrainTask, now time.Time, reason string) {
	if task.Status.SegmentStartedAt == nil || len(task.Status.Segments) == 0 {
		return
	}
	seg := &task.Status.Segments[len(task.Status.Segments)-1]
	if seg.EndedAt != nil {
		return
	}
	seconds := max(int64(now.Sub(task.Status.SegmentStartedAt.Time).Seconds()), 0)
	seg.MeteredSeconds = seconds
	seg.EndedAt = timePtr(now)
	seg.EndReason = reason
	task.Status.SegmentStartedAt = nil

	for len(task.Status.Segments) > maxSegments {
		oldest := task.Status.Segments[0]
		task.Status.ArchivedMeteredSeconds += oldest.MeteredSeconds
		task.Status.ArchivedMeteredGPUSeconds += oldest.MeteredSeconds * int64(oldest.Workers) * int64(oldest.GPUsPerWorker)
		task.Status.Segments = task.Status.Segments[1:]
	}
	r.recomputeMetered(task)
}

// recomputeMetered refreshes accumulated metered seconds and GPU-seconds from
// archived totals plus retained segments.
func (r *TrainTaskReconciler) recomputeMetered(task *trainjobv1alpha1.TrainTask) {
	seconds := task.Status.ArchivedMeteredSeconds
	gpuSeconds := task.Status.ArchivedMeteredGPUSeconds
	for i := range task.Status.Segments {
		seg := &task.Status.Segments[i]
		seconds += seg.MeteredSeconds
		gpuSeconds += seg.MeteredSeconds * int64(seg.Workers) * int64(seg.GPUsPerWorker)
	}
	task.Status.MeteredSeconds = seconds
	task.Status.MeteredGPUSeconds = gpuSeconds
}

// suspended reports whether the TrainJob still waits for admission. Kueue owns
// the field: it clears it on admission and sets it again on eviction.
func suspended(tj *trainerv1alpha1.TrainJob) bool {
	return tj.Spec.Suspend != nil && *tj.Spec.Suspend
}

// concludeRound records the outcome of a round whose TrainJob turned terminal.
// A TrainJob deadline (MaxRuntimeExceeded) ends the run like the operator's own
// maxRuntimeSeconds: the next round would be rendered without the deadline, so
// retrying would silently drop the limit. Other outcomes go through finishRound.
func (r *TrainTaskReconciler) concludeRound(ctx context.Context, task *trainjobv1alpha1.TrainTask,
	round render.Round, now time.Time, reason string, delta *roundMetricDelta) (ctrl.Result, error) {
	if reason == trainjobv1alpha1.ReasonMaxRuntimeExceeded {
		r.endRun(task, now, reason, delta)
		return r.maybeCleanupTTL(ctx, task, now), nil
	}
	return r.finishRound(ctx, task, round, now, reason, "", delta)
}

// trainJobOutcome extracts a terminal outcome from TrainJob conditions.
func trainJobOutcome(tj *trainerv1alpha1.TrainJob) (bool, string) {
	for _, c := range tj.Status.Conditions {
		if c.Status != metav1.ConditionTrue {
			continue
		}
		switch c.Type {
		case trainerv1alpha1.TrainJobComplete:
			return true, trainjobv1alpha1.ReasonSucceeded
		case trainerv1alpha1.TrainJobFailed:
			if c.Reason == trainerv1alpha1.TrainJobDeadlineExceededReason {
				return true, trainjobv1alpha1.ReasonMaxRuntimeExceeded
			}
			return true, trainjobv1alpha1.ReasonExitCode
		}
	}
	return false, ""
}

// applyAction consumes an idempotent stop/continue/rerun request from the annotation.
// It returns true when spec or metadata changed and must be persisted via Update.
func (r *TrainTaskReconciler) applyAction(task *trainjobv1alpha1.TrainTask) bool {
	raw := task.Annotations[AnnotationAction]
	if raw == "" || raw == task.Annotations[AnnotationActionApplied] {
		return false
	}
	verb, _, _ := strings.Cut(raw, "=")
	switch verb {
	case "stop":
		task.Spec.DesiredState = trainjobv1alpha1.DesiredStateStopped
	case "continue", "rerun":
		if task.Spec.DesiredState == trainjobv1alpha1.DesiredStateStopped {
			task.Spec.DesiredState = trainjobv1alpha1.DesiredStateRunning
		}
		task.Spec.Suspend = false
		if verb == "rerun" {
			// A new RUN_ID resets everything through beginRun.
			task.Spec.RunID++
		}
	default:
		return false
	}
	if task.Annotations == nil {
		task.Annotations = map[string]string{}
	}
	task.Annotations[AnnotationActionApplied] = raw
	return true
}

// applyStatusAction applies the status half of a continue request (继续运行):
// same RUN_ID, both budgets reset, new round prepared. Keyed on the action id
// so a repeated annotation is applied once.
func (r *TrainTaskReconciler) applyStatusAction(task *trainjobv1alpha1.TrainTask) {
	raw := task.Annotations[AnnotationAction]
	if raw == "" || raw == task.Status.AppliedAction {
		return
	}
	if verb, _, _ := strings.Cut(raw, "="); verb != "continue" {
		return
	}
	task.Status.AppliedAction = raw
	if task.Status.Phase.IsTerminal() {
		r.resetForContinue(task, "Continued", "continued via action")
	}
}

func (r *TrainTaskReconciler) resumeStopped(task *trainjobv1alpha1.TrainTask) {
	r.resetForContinue(task, "Resumed", "resumed via spec")
}

func (r *TrainTaskReconciler) resetForContinue(task *trainjobv1alpha1.TrainTask, condReason, condMsg string) {
	task.Status.RestartCount = 0
	task.Status.PreemptionCount = 0
	task.Status.NodeFailureCount = 0
	task.Status.LastFailureSummary = ""
	task.Status.ExcludedNodes = nil
	task.Status.Round = max(task.Status.Round, 0) + 1
	task.Status.StartedRound = 0
	task.Status.Workers = nil
	task.Status.Phase = trainjobv1alpha1.PhaseQueued
	task.Status.Reason = ""
	task.Status.StartingStep = ""
	task.Status.Message = "排队中"
	task.Status.CompletionTime = nil
	task.Status.QueuedSince = nil
	task.Status.StartingSince = nil
	task.Status.NextRoundAfter = nil
	r.setCondition(task, ConditionStopped, metav1.ConditionFalse, condReason, condMsg)
}

func (r *TrainTaskReconciler) setCondition(task *trainjobv1alpha1.TrainTask, condType string,
	status metav1.ConditionStatus, reason, message string) {
	meta.SetStatusCondition(&task.Status.Conditions, metav1.Condition{
		Type:               condType,
		Status:             status,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: task.Generation,
		LastTransitionTime: metav1.NewTime(r.now()),
	})
}

func (r *TrainTaskReconciler) event(task *trainjobv1alpha1.TrainTask, eventType, reason, message string) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(task, nil, eventType, reason, reason, "%s", message)
}

func (r *TrainTaskReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func timePtr(t time.Time) *metav1.Time {
	mt := metav1.NewTime(t.UTC().Truncate(time.Second))
	return &mt
}

// equalStatus compares the fields this controller owns, ignoring LastTransitionTime
// churn caused by re-evaluation of unchanged conditions.
func equalStatus(a, b *trainjobv1alpha1.TrainTaskStatus) bool {
	ac := append([]metav1.Condition{}, a.Conditions...)
	bc := append([]metav1.Condition{}, b.Conditions...)
	for i := range ac {
		ac[i].LastTransitionTime = metav1.Time{}
	}
	for i := range bc {
		bc[i].LastTransitionTime = metav1.Time{}
	}
	aa, _ := json.Marshal(struct {
		S    trainjobv1alpha1.TrainTaskStatus
		Cond []metav1.Condition
	}{*a, ac})
	bb, _ := json.Marshal(struct {
		S    trainjobv1alpha1.TrainTaskStatus
		Cond []metav1.Condition
	}{*b, bc})
	return string(aa) == string(bb)
}

// SetupWithManager sets up the controller with the Manager.
func (r *TrainTaskReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("trainjob")
	}
	builder := ctrl.NewControllerManagedBy(mgr).
		For(&trainjobv1alpha1.TrainTask{}).
		Owns(&trainerv1alpha1.TrainJob{}).
		Owns(&trainerv1alpha1.TrainingRuntime{}).
		Watches(&jobsetv1alpha2.JobSet{}, handler.EnqueueRequestsFromMapFunc(r.mapJobSetToTask)).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.mapPodToTask))
	// spec.instanceTypeRef is optional: watch flavors only when the workspace
	// API is installed, because an informer for an absent CRD never syncs.
	if _, err := mgr.GetRESTMapper().RESTMapping(render.InstanceTypeGVK.GroupKind()); err == nil {
		flavor := &unstructured.Unstructured{}
		flavor.SetGroupVersionKind(render.InstanceTypeGVK)
		builder = builder.Watches(flavor, handler.EnqueueRequestsFromMapFunc(r.tasksForInstanceType))
	}
	// Likewise for the optional ModelHub caches behind spec.modelMounts.
	if _, err := mgr.GetRESTMapper().RESTMapping(ModelCacheGVK.GroupKind()); err == nil {
		cache := &unstructured.Unstructured{}
		cache.SetGroupVersionKind(ModelCacheGVK)
		builder = builder.Watches(cache, handler.EnqueueRequestsFromMapFunc(r.tasksForModelCache))
	}
	return builder.Named("traintask").Complete(r)
}

// mapJobSetToTask maps a JobSet owned by a TrainJob back to its TrainTask.
func (r *TrainTaskReconciler) mapJobSetToTask(ctx context.Context, obj client.Object) []reconcile.Request {
	ns := obj.GetNamespace()
	name := obj.GetName()
	var tj trainerv1alpha1.TrainJob
	if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &tj); err != nil {
		return nil
	}
	if taskName, ok := tj.Labels[taskLabel]; ok {
		return []reconcile.Request{{Namespace: ns, Name: taskName}}
	}
	return nil
}

// mapPodToTask maps a worker Pod managed by TrainJob back to its TrainTask.
func (r *TrainTaskReconciler) mapPodToTask(_ context.Context, obj client.Object) []reconcile.Request {
	labels := obj.GetLabels()
	if taskName, ok := labels[taskLabel]; ok && taskName != "" {
		return []reconcile.Request{{Namespace: obj.GetNamespace(), Name: taskName}}
	}
	return nil
}
