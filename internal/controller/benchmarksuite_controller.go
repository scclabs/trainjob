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
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
	"github.com/scclabs/trainjob/pkg/benchmark"
)

const (
	// BenchmarkSuiteLabel marks child TrainTasks owned by a BenchmarkSuite.
	BenchmarkSuiteLabel = "trainjob.scclabs.dev/benchmark-suite"

	condBenchmarkReady = "Ready"
)

// PodLogReader reads raw container logs for a pod.
type PodLogReader func(ctx context.Context, namespace, podName, container string) (string, error)

// BenchmarkSuiteReconciler drives a worker-count scaling BenchmarkSuite.
type BenchmarkSuiteReconciler struct {
	client.Client
	Scheme    *runtime.Scheme
	LogReader PodLogReader
}

// +kubebuilder:rbac:groups=trainjob.scclabs.dev,resources=benchmarksuites,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=trainjob.scclabs.dev,resources=benchmarksuites/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=trainjob.scclabs.dev,resources=benchmarksuites/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=pods/log,verbs=get

// Reconcile steps sequentially through sorted WorkerCounts and records scaling efficiency.
func (r *BenchmarkSuiteReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var suite trainjobv1alpha1.BenchmarkSuite
	if err := r.Get(ctx, req.NamespacedName, &suite); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !suite.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	origStatus := suite.Status.DeepCopy()
	suite.Status.ObservedGeneration = suite.Generation

	counts := sortedUniqueCounts(suite.Spec.WorkerCounts)
	if len(counts) == 0 {
		suite.Status.Phase = trainjobv1alpha1.BenchmarkPhaseFailed
		meta.SetStatusCondition(&suite.Status.Conditions, metav1.Condition{
			Type:               condBenchmarkReady,
			Status:             metav1.ConditionFalse,
			Reason:             "InvalidSpec",
			Message:            "workerCounts must not be empty",
			ObservedGeneration: suite.Generation,
		})
		return ctrl.Result{}, r.updateSuiteStatus(ctx, origStatus, &suite)
	}

	// Prune steps and recorded results that are no longer in workerCounts (a
	// shrunk ladder) so stale tasks stop consuming quota and no removed rung
	// pollutes the aggregates. Run before the terminal early return so an
	// already succeeded suite is trimmed too.
	if err := r.pruneStepsOutsideCounts(ctx, &suite, counts); err != nil {
		return ctrl.Result{}, err
	}

	if suite.Spec.Suspend {
		if err := r.pauseActiveStep(ctx, &suite, counts); err != nil {
			return ctrl.Result{}, err
		}
		suite.Status.Phase = trainjobv1alpha1.BenchmarkPhaseSuspended
		meta.SetStatusCondition(&suite.Status.Conditions, metav1.Condition{
			Type:               condBenchmarkReady,
			Status:             metav1.ConditionFalse,
			Reason:             "Suspended",
			Message:            "BenchmarkSuite is suspended",
			ObservedGeneration: suite.Generation,
		})
		return ctrl.Result{}, r.updateSuiteStatus(ctx, origStatus, &suite)
	}

	if suite.Status.Phase == trainjobv1alpha1.BenchmarkPhaseFailed ||
		suite.Status.Phase == trainjobv1alpha1.BenchmarkPhaseSucceeded {
		return ctrl.Result{}, r.updateSuiteStatus(ctx, origStatus, &suite)
	}

	// Only a succeeded rung advances the ladder. A failed rung stays recorded
	// but is selected again, so a resume retries it instead of skipping it.
	recorded := make(map[int32]trainjobv1alpha1.BenchmarkScaleResult, len(suite.Status.Results))
	for _, res := range suite.Status.Results {
		if res.Phase == trainjobv1alpha1.PhaseSucceeded {
			recorded[res.Workers] = res
		}
	}

	nextIdx := -1
	for i, w := range counts {
		if _, done := recorded[w]; !done {
			nextIdx = i
			break
		}
	}
	if nextIdx < 0 {
		suite.Status.CurrentWorkers = 0
		suite.Status.Phase = trainjobv1alpha1.BenchmarkPhaseSucceeded
		meta.SetStatusCondition(&suite.Status.Conditions, metav1.Condition{
			Type:               condBenchmarkReady,
			Status:             metav1.ConditionTrue,
			Reason:             "Completed",
			Message:            "All worker counts benchmarked",
			ObservedGeneration: suite.Generation,
		})
		return ctrl.Result{}, r.updateSuiteStatus(ctx, origStatus, &suite)
	}

	targetWorkers := counts[nextIdx]
	suite.Status.CurrentWorkers = targetWorkers
	taskName := benchmark.StepTaskName(suite.Name, targetWorkers)

	var child trainjobv1alpha1.TrainTask
	err := r.Get(ctx, types.NamespacedName{Namespace: suite.Namespace, Name: taskName}, &child)
	if apierrors.IsNotFound(err) {
		desired := buildStepTrainTask(&suite, targetWorkers, taskName)
		if err := controllerutil.SetControllerReference(&suite, desired, r.Scheme); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.Create(ctx, desired); err != nil {
			return ctrl.Result{}, err
		}
		logger.V(1).Info("Created benchmark step task", "suite", suite.Name, "workers", targetWorkers)
		suite.Status.Phase = trainjobv1alpha1.BenchmarkPhaseRunning
		meta.SetStatusCondition(&suite.Status.Conditions, metav1.Condition{
			Type:               condBenchmarkReady,
			Status:             metav1.ConditionFalse,
			Reason:             "RunningStep",
			Message:            "Running benchmark step",
			ObservedGeneration: suite.Generation,
		})
		return ctrl.Result{}, r.updateSuiteStatus(ctx, origStatus, &suite)
	}
	if err != nil {
		return ctrl.Result{}, err
	}

	if child.Status.Phase == trainjobv1alpha1.PhaseStopped && child.Spec.DesiredState == trainjobv1alpha1.DesiredStateStopped {
		applyRunControl(&child.Spec, true)
		if err := r.Update(ctx, &child); err != nil {
			return ctrl.Result{}, err
		}
		suite.Status.Phase = trainjobv1alpha1.BenchmarkPhaseRunning
		return ctrl.Result{}, r.updateSuiteStatus(ctx, origStatus, &suite)
	}

	retried, err := r.retryStaleStep(ctx, &suite, origStatus, targetWorkers, &child)
	if err != nil {
		return ctrl.Result{}, err
	}
	if retried {
		return ctrl.Result{RequeueAfter: time.Millisecond}, nil
	}

	if !child.Status.Phase.IsTerminal() {
		suite.Status.Phase = trainjobv1alpha1.BenchmarkPhaseRunning
		return ctrl.Result{}, r.updateSuiteStatus(ctx, origStatus, &suite)
	}

	stepResult := trainjobv1alpha1.BenchmarkScaleResult{
		Workers:  targetWorkers,
		TaskName: taskName,
		Phase:    child.Status.Phase,
	}
	if child.Status.Phase == trainjobv1alpha1.PhaseSucceeded {
		if m := r.readStepMetric(ctx, &child); m != nil {
			stepResult.Metric = m
		}
	}
	recordStepResult(&suite, stepResult)
	recomputeBenchmarkAggregates(&suite)

	if child.Status.Phase != trainjobv1alpha1.PhaseSucceeded {
		suite.Status.Phase = trainjobv1alpha1.BenchmarkPhaseFailed
		meta.SetStatusCondition(&suite.Status.Conditions, metav1.Condition{
			Type:               condBenchmarkReady,
			Status:             metav1.ConditionFalse,
			Reason:             "StepFailed",
			Message:            "Benchmark step failed",
			ObservedGeneration: suite.Generation,
		})
		return ctrl.Result{}, r.updateSuiteStatus(ctx, origStatus, &suite)
	}

	if nextIdx+1 >= len(counts) {
		suite.Status.CurrentWorkers = 0
		suite.Status.Phase = trainjobv1alpha1.BenchmarkPhaseSucceeded
		meta.SetStatusCondition(&suite.Status.Conditions, metav1.Condition{
			Type:               condBenchmarkReady,
			Status:             metav1.ConditionTrue,
			Reason:             "Completed",
			Message:            "All worker counts benchmarked",
			ObservedGeneration: suite.Generation,
		})
		return ctrl.Result{}, r.updateSuiteStatus(ctx, origStatus, &suite)
	}

	suite.Status.Phase = trainjobv1alpha1.BenchmarkPhaseRunning
	if err := r.updateSuiteStatus(ctx, origStatus, &suite); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: time.Millisecond}, nil
}

// pruneStepsOutsideCounts deletes step TrainTasks and trims status results whose
// worker count is no longer in the desired ladder. Only children controlled by
// this suite instance are touched, so same-named tasks from an earlier suite are
// left alone. Aggregates are recomputed when anything was removed.
func (r *BenchmarkSuiteReconciler) pruneStepsOutsideCounts(
	ctx context.Context,
	suite *trainjobv1alpha1.BenchmarkSuite,
	counts []int32,
) error {
	logger := log.FromContext(ctx)

	desired := make(map[string]struct{}, len(counts))
	wanted := make(map[int32]struct{}, len(counts))
	for _, w := range counts {
		desired[benchmark.StepTaskName(suite.Name, w)] = struct{}{}
		wanted[w] = struct{}{}
	}

	var tasks trainjobv1alpha1.TrainTaskList
	if err := r.List(ctx, &tasks, client.InNamespace(suite.Namespace),
		client.MatchingLabels{BenchmarkSuiteLabel: suite.Name}); err != nil {
		return err
	}
	changed := false
	for i := range tasks.Items {
		tk := &tasks.Items[i]
		if _, ok := desired[tk.Name]; ok {
			continue
		}
		if !metav1.IsControlledBy(tk, suite) {
			continue
		}
		if err := r.Delete(ctx, tk); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		changed = true
		logger.V(1).Info("Pruned benchmark step outside workerCounts",
			"suite", suite.Name, "task", tk.Name)
	}

	kept := suite.Status.Results[:0]
	for _, res := range suite.Status.Results {
		if _, ok := wanted[res.Workers]; ok {
			kept = append(kept, res)
		}
	}
	if len(kept) != len(suite.Status.Results) {
		suite.Status.Results = kept
		changed = true
	}
	if changed {
		recomputeBenchmarkAggregates(suite)
	}
	return nil
}

func (r *BenchmarkSuiteReconciler) pauseActiveStep(
	ctx context.Context,
	suite *trainjobv1alpha1.BenchmarkSuite,
	counts []int32,
) error {
	for _, w := range counts {
		taskName := benchmark.StepTaskName(suite.Name, w)
		var child trainjobv1alpha1.TrainTask
		err := r.Get(ctx, types.NamespacedName{Namespace: suite.Namespace, Name: taskName}, &child)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return err
		}
		if !child.Status.Phase.IsTerminal() && child.Spec.WantsRunning() {
			applyRunControl(&child.Spec, false)
			if err := r.Update(ctx, &child); err != nil {
				return err
			}
		}
	}
	return nil
}

// retryStaleStep reports whether the selected rung is a recorded failure that
// needs a fresh task. A resumed suite reaches the failed rung again; its stale
// terminal step is deleted and the suite marked Running so the next reconcile
// rebuilds it. A step already re-running, or already gone, is left alone.
func (r *BenchmarkSuiteReconciler) retryStaleStep(
	ctx context.Context,
	suite *trainjobv1alpha1.BenchmarkSuite,
	origStatus *trainjobv1alpha1.BenchmarkSuiteStatus,
	targetWorkers int32,
	child *trainjobv1alpha1.TrainTask,
) (bool, error) {
	if !hasFailedResult(suite, targetWorkers) {
		return false, nil
	}
	if child.DeletionTimestamp.IsZero() &&
		(!child.Status.Phase.IsTerminal() || child.Status.Phase == trainjobv1alpha1.PhaseSucceeded) {
		return false, nil
	}
	if err := r.Delete(ctx, child); err != nil && !apierrors.IsNotFound(err) {
		return false, err
	}
	suite.Status.Phase = trainjobv1alpha1.BenchmarkPhaseRunning
	meta.SetStatusCondition(&suite.Status.Conditions, metav1.Condition{
		Type:               condBenchmarkReady,
		Status:             metav1.ConditionFalse,
		Reason:             "RunningStep",
		Message:            "Retrying failed benchmark step",
		ObservedGeneration: suite.Generation,
	})
	return true, r.updateSuiteStatus(ctx, origStatus, suite)
}

// hasFailedResult reports whether the rung has a recorded result that did not
// succeed, i.e. it is awaiting or undergoing a retry.
func hasFailedResult(suite *trainjobv1alpha1.BenchmarkSuite, workers int32) bool {
	for i := range suite.Status.Results {
		if suite.Status.Results[i].Workers == workers &&
			suite.Status.Results[i].Phase != trainjobv1alpha1.PhaseSucceeded {
			return true
		}
	}
	return false
}

// recordStepResult overwrites a rung's prior entry in place so Results stays
// ordered by workers and the baseline rung does not move; it appends only on
// first sight of the rung.
func recordStepResult(suite *trainjobv1alpha1.BenchmarkSuite, stepResult trainjobv1alpha1.BenchmarkScaleResult) {
	for i := range suite.Status.Results {
		if suite.Status.Results[i].Workers == stepResult.Workers {
			suite.Status.Results[i] = stepResult
			return
		}
	}
	suite.Status.Results = append(suite.Status.Results, stepResult)
}

func (r *BenchmarkSuiteReconciler) readStepMetric(
	ctx context.Context,
	task *trainjobv1alpha1.TrainTask,
) *trainjobv1alpha1.BenchmarkMetric {
	if r.LogReader == nil {
		return nil
	}
	podName := findRankZeroPodName(ctx, r.Client, task)
	if podName == "" {
		return nil
	}
	raw, err := r.LogReader(ctx, task.Namespace, podName, render.NodeContainerName)
	if err != nil || raw == "" {
		return nil
	}
	m, ok := benchmark.ParseMetric(raw)
	if !ok {
		return nil
	}
	return m
}

func findRankZeroPodName(ctx context.Context, c client.Reader, task *trainjobv1alpha1.TrainTask) string {
	for _, w := range task.Status.Workers {
		if w.WorkerIndex == 0 && w.Name != "" {
			return w.Name
		}
	}
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(task.Namespace),
		client.MatchingLabels{render.TaskLabel: task.Name}); err != nil || len(pods.Items) == 0 {
		return ""
	}
	for i := range pods.Items {
		if pods.Items[i].Annotations["batch.kubernetes.io/job-completion-index"] == "0" {
			return pods.Items[i].Name
		}
	}
	return pods.Items[0].Name
}

func recomputeBenchmarkAggregates(suite *trainjobv1alpha1.BenchmarkSuite) {
	var (
		hasBaseline bool
		baseVal     float64
		baseWorkers int32
		best        *trainjobv1alpha1.BenchmarkScaleResult
		bestVal     float64
	)
	for i := range suite.Status.Results {
		res := &suite.Status.Results[i]
		if res.Metric == nil {
			continue
		}
		val, ok := benchmark.ParseFloat(res.Metric.Value)
		if !ok {
			continue
		}
		if !hasBaseline {
			hasBaseline = true
			baseVal = val
			baseWorkers = res.Workers
			res.ScalingEfficiencyPercent = "100.00"
		} else {
			res.ScalingEfficiencyPercent = benchmark.ComputeScalingEfficiency(baseVal, baseWorkers, val, res.Workers)
		}
		if best == nil || val > bestVal {
			bestVal = val
			copyRes := *res
			best = &copyRes
		}
	}
	suite.Status.BestMetric = best
}

func buildStepTrainTask(
	suite *trainjobv1alpha1.BenchmarkSuite,
	workers int32,
	taskName string,
) *trainjobv1alpha1.TrainTask {
	cmd := suite.Spec.Command
	if len(cmd) == 0 {
		cmd = benchmark.DefaultCommand()
	}
	labels := map[string]string{BenchmarkSuiteLabel: suite.Name}
	for k, v := range suite.Labels {
		if strings.HasPrefix(k, render.WorkspaceLabelPrefix) || strings.HasPrefix(k, render.KueuePrefix) {
			labels[k] = v
		}
	}
	var annotations map[string]string
	for k, v := range suite.Annotations {
		if strings.HasPrefix(k, render.KueuePrefix) {
			if annotations == nil {
				annotations = map[string]string{}
			}
			annotations[k] = v
		}
	}
	return &trainjobv1alpha1.TrainTask{
		Name:        taskName,
		Namespace:   suite.Namespace,
		Labels:      labels,
		Annotations: annotations,
		Spec: trainjobv1alpha1.TrainTaskSpec{
			Image:                   suite.Spec.Image,
			Command:                 slices.Clone(cmd),
			Workers:                 workers,
			Resources:               suite.Spec.Resources,
			GPUType:                 suite.Spec.GPUType,
			InstanceTypeRef:         suite.Spec.InstanceTypeRef,
			ImagePullSecrets:        slices.Clone(suite.Spec.ImagePullSecrets),
			NodeSelector:            maps.Clone(suite.Spec.NodeSelector),
			Tolerations:             slices.Clone(suite.Spec.Tolerations),
			RDMA:                    suite.Spec.RDMA,
			QueueName:               suite.Spec.QueueName,
			SharedStorage:           slices.Clone(suite.Spec.SharedStorage),
			ModelMounts:             slices.Clone(suite.Spec.ModelMounts),
			Env:                     slices.Clone(suite.Spec.Env),
			EnvFrom:                 slices.Clone(suite.Spec.EnvFrom),
			TTLSecondsAfterFinished: new(int32(300)),
		},
	}
}

func sortedUniqueCounts(in []int32) []int32 {
	out := slices.Clone(in)
	slices.Sort(out)
	return slices.Compact(out)
}

func (r *BenchmarkSuiteReconciler) updateSuiteStatus(
	ctx context.Context,
	orig *trainjobv1alpha1.BenchmarkSuiteStatus,
	suite *trainjobv1alpha1.BenchmarkSuite,
) error {
	if equalSuiteStatus(orig, &suite.Status) {
		return nil
	}
	return r.Status().Update(ctx, suite)
}

func equalSuiteStatus(a, b *trainjobv1alpha1.BenchmarkSuiteStatus) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Phase == b.Phase &&
		a.CurrentWorkers == b.CurrentWorkers &&
		a.ObservedGeneration == b.ObservedGeneration &&
		equality.Semantic.DeepEqual(a.Results, b.Results) &&
		equality.Semantic.DeepEqual(a.BestMetric, b.BestMetric) &&
		equalConditions(a.Conditions, b.Conditions)
}

// SetupWithManager registers the BenchmarkSuite controller.
func (r *BenchmarkSuiteReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&trainjobv1alpha1.BenchmarkSuite{}).
		Owns(&trainjobv1alpha1.TrainTask{}).
		Named("benchmarksuite").
		Complete(r)
}
