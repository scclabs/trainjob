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

package nodehealth

import (
	"context"
	"fmt"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/recorder"

	nhv1alpha1 "github.com/scclabs/trainjob/api/nodehealth/v1alpha1"
	"github.com/scclabs/trainjob/pkg/benchmark"
)

const (
	diagnosticContainerName = "diagnostic"
	defaultDiagNamespace    = "nodehealth-system"
	defaultDiagTimeoutSec   = int64(300)
	defaultAggregationWin   = 30 * time.Minute
	defaultMinDistinctTasks = 2
	budgetRetryRequeue      = time.Minute
	diagPollRequeue         = 5 * time.Second
)

// PodLogReader reads raw container logs for a diagnostic pod.
type PodLogReader func(ctx context.Context, namespace, podName, container string) (string, error)

// NodeReportReconciler (Layer 2 + Layer 3 / P2) aggregates suspected node
// reports, enforces the blast-radius budget, runs a pinned diagnostic Job
// bypassing Kueue, and either clears the node or escalates to permanent quarantine.
type NodeReportReconciler struct {
	client.Client
	Scheme    *runtime.Scheme
	Recorder  recorder.EventRecorder
	LogReader PodLogReader

	// Aggregation settings for Suspected reports.
	MinDistinctTasks  int
	AggregationWindow time.Duration

	// Taint keys and blast-radius budget.
	UnhealthyTaintKey string
	SuspectedTaintKey string
	Budget            QuarantineBudget

	// Diagnostic Job template settings.
	DiagnosticNamespace      string
	DiagnosticImage          string
	DiagnosticCommand        []string
	DiagnosticGPUCount       int32
	DiagnosticTimeoutSeconds int64
	ExtraTolerationKeys      []string

	// MinMetricValue asserts that the parsed benchmark metric meets this threshold
	// when > 0. Zero skips threshold checking and treats Job exit 0 as Pass.
	MinMetricValue float64

	// Now is overridable for tests.
	Now func() time.Time
}

// Reconcile drives one NodeReport through aggregation, quarantine, diagnostic Job, and verdict.
func (r *NodeReportReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var report nhv1alpha1.NodeReport
	if err := r.Get(ctx, req.NamespacedName, &report); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !report.DeletionTimestamp.IsZero() || report.Status.Phase.IsTerminal() {
		return ctrl.Result{}, nil
	}

	now := r.now()
	report.Status.ObservedGeneration = report.Generation

	var node corev1.Node
	if err := r.Get(ctx, types.NamespacedName{Name: report.Spec.NodeName}, &node); err != nil {
		if apierrors.IsNotFound(err) {
			report.Status.Phase = nhv1alpha1.ReportPhaseConfirmedUnhealthy
			report.Status.Message = fmt.Sprintf("Node %s no longer exists", report.Spec.NodeName)
			report.Status.CompletedAt = &metav1.Time{Time: now}
			r.setReadyCondition(&report, metav1.ConditionTrue, "NodeNotFound", report.Status.Message)
			return ctrl.Result{}, r.Status().Update(ctx, &report)
		}
		return ctrl.Result{}, err
	}

	severity := report.Spec.Severity
	if severity == "" {
		severity = nhv1alpha1.SeveritySuspected
	}

	// Step 1: Multi-task aggregation for Suspected reports (unless already diagnosing).
	if severity == nhv1alpha1.SeveritySuspected && report.Status.Phase != nhv1alpha1.ReportPhaseDiagnosing {
		distinct, err := r.countDistinctTasks(ctx, report.Spec.NodeName, now)
		if err != nil {
			return ctrl.Result{}, err
		}
		report.Status.DistinctTasks = int32(distinct)
		minTasks := r.minDistinctTasks()
		if distinct < minTasks {
			report.Status.Phase = nhv1alpha1.ReportPhasePending
			report.Status.Message = fmt.Sprintf("Waiting for %d distinct task reports (%d/%d within %s)",
				minTasks, distinct, minTasks, r.aggregationWindow())
			r.setReadyCondition(&report, metav1.ConditionFalse, "AwaitingAggregation", report.Status.Message)
			return ctrl.Result{}, r.Status().Update(ctx, &report)
		}
	}

	// Step 2: Enforce blast-radius circuit breaker before adding any new quarantine taint.
	ok, budgetReason, err := r.Budget.CanQuarantine(ctx, r.Client, &node)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !ok {
		report.Status.Phase = nhv1alpha1.ReportPhaseBlockedByBudget
		report.Status.Message = budgetReason
		r.setReadyCondition(&report, metav1.ConditionFalse, "BlockedByBudget", budgetReason)
		r.event(&report, corev1.EventTypeWarning, "QuarantineBlockedByBudget", budgetReason)
		if err := r.Status().Update(ctx, &report); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: budgetRetryRequeue}, nil
	}

	// Step 3: Confirmed + SkipDiagnostic -> immediate permanent quarantine.
	if severity == nhv1alpha1.SeverityConfirmed && report.Spec.SkipDiagnostic {
		if err := r.escalateNode(ctx, &node); err != nil {
			return ctrl.Result{}, err
		}
		report.Status.Phase = nhv1alpha1.ReportPhaseConfirmedUnhealthy
		report.Status.Message = fmt.Sprintf("Confirmed fault (%s); applied %s taint", report.Spec.Reason, r.unhealthyKey())
		report.Status.CompletedAt = &metav1.Time{Time: now}
		r.setReadyCondition(&report, metav1.ConditionTrue, "ConfirmedUnhealthy", report.Status.Message)
		r.event(&report, corev1.EventTypeWarning, "NodeConfirmedUnhealthy", report.Status.Message)
		return ctrl.Result{}, r.Status().Update(ctx, &report)
	}

	// Step 4: Apply temporary suspected taint (unless node already has permanent unhealthy taint).
	if !HasTaint(&node, r.unhealthyKey()) && !HasTaint(&node, r.suspectedKey()) {
		orig := node.DeepCopy()
		if EnsureTaint(&node, r.suspectedKey(), TaintValueTrue) {
			if err := r.Patch(ctx, &node, client.MergeFrom(orig)); err != nil {
				return ctrl.Result{}, err
			}
			logger.Info("Applied suspected taint for diagnostic verification", "node", node.Name, "report", report.Name)
		}
	}

	// Step 5: Ensure diagnostic Job exists and evaluate its verdict.
	return r.reconcileDiagnosticJob(ctx, &report, &node, now)
}

func (r *NodeReportReconciler) reconcileDiagnosticJob(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	node *corev1.Node,
	now time.Time,
) (ctrl.Result, error) {
	diagNS := r.diagnosticNamespace()
	jobName := diagnosticJobName(report.Name)
	var job batchv1.Job
	err := r.Get(ctx, types.NamespacedName{Namespace: diagNS, Name: jobName}, &job)
	if apierrors.IsNotFound(err) {
		if r.DiagnosticImage == "" {
			if err := r.escalateNode(ctx, node); err != nil {
				return ctrl.Result{}, err
			}
			report.Status.Phase = nhv1alpha1.ReportPhaseConfirmedUnhealthy
			report.Status.Message = "No diagnostic image configured; escalated to permanent quarantine"
			report.Status.CompletedAt = &metav1.Time{Time: now}
			r.setReadyCondition(report, metav1.ConditionTrue, "NoDiagnosticImage", report.Status.Message)
			return ctrl.Result{}, r.Status().Update(ctx, report)
		}
		desired := r.buildDiagnosticJob(report, diagNS, jobName)
		if err := r.Create(ctx, desired); err != nil {
			return ctrl.Result{}, err
		}
		report.Status.Phase = nhv1alpha1.ReportPhaseDiagnosing
		report.Status.DiagnosticJob = diagNS + "/" + jobName
		report.Status.Message = fmt.Sprintf("Diagnostic job %s/%s running on node %s", diagNS, jobName, node.Name)
		r.setReadyCondition(report, metav1.ConditionFalse, "Diagnosing", report.Status.Message)
		r.event(report, corev1.EventTypeNormal, "DiagnosticStarted", report.Status.Message)
		if err := r.Status().Update(ctx, report); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: diagPollRequeue}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}

	report.Status.DiagnosticJob = diagNS + "/" + jobName
	succeeded, failed := jobOutcome(&job)
	if !succeeded && !failed {
		report.Status.Phase = nhv1alpha1.ReportPhaseDiagnosing
		report.Status.Message = fmt.Sprintf("Waiting for diagnostic job %s/%s", diagNS, jobName)
		if err := r.Status().Update(ctx, report); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: diagPollRequeue}, nil
	}

	if failed {
		if err := r.escalateNode(ctx, node); err != nil {
			return ctrl.Result{}, err
		}
		report.Status.Phase = nhv1alpha1.ReportPhaseConfirmedUnhealthy
		report.Status.Message = fmt.Sprintf("Diagnostic job %s/%s failed; node permanently quarantined", diagNS, jobName)
		report.Status.CompletedAt = &metav1.Time{Time: now}
		r.setReadyCondition(report, metav1.ConditionTrue, "DiagnosticFailed", report.Status.Message)
		r.event(report, corev1.EventTypeWarning, "NodeConfirmedUnhealthy", report.Status.Message)
		return ctrl.Result{}, r.Status().Update(ctx, report)
	}

	return r.applyDiagnosticVerdict(ctx, report, node, diagNS, jobName, now)
}

func (r *NodeReportReconciler) applyDiagnosticVerdict(
	ctx context.Context,
	report *nhv1alpha1.NodeReport,
	node *corev1.Node,
	diagNS, jobName string,
	now time.Time,
) (ctrl.Result, error) {
	passed, metric, evalMsg := r.evaluateDiagnosticOutput(ctx, diagNS, jobName)
	report.Status.Metric = metric
	report.Status.CompletedAt = &metav1.Time{Time: now}

	if passed {
		orig := node.DeepCopy()
		if RemoveTaint(node, r.suspectedKey()) {
			if err := r.Patch(ctx, node, client.MergeFrom(orig)); err != nil {
				return ctrl.Result{}, err
			}
		}
		report.Status.Phase = nhv1alpha1.ReportPhaseCleared
		report.Status.Message = evalMsg
		r.setReadyCondition(report, metav1.ConditionTrue, "Cleared", evalMsg)
		r.event(report, corev1.EventTypeNormal, "NodeCleared", evalMsg)
	} else {
		if err := r.escalateNode(ctx, node); err != nil {
			return ctrl.Result{}, err
		}
		report.Status.Phase = nhv1alpha1.ReportPhaseConfirmedUnhealthy
		report.Status.Message = evalMsg
		r.setReadyCondition(report, metav1.ConditionTrue, "ThresholdFailed", evalMsg)
		r.event(report, corev1.EventTypeWarning, "NodeConfirmedUnhealthy", evalMsg)
	}
	return ctrl.Result{}, r.Status().Update(ctx, report)
}

func (r *NodeReportReconciler) countDistinctTasks(ctx context.Context, nodeName string, now time.Time) (int, error) {
	var list nhv1alpha1.NodeReportList
	if err := r.List(ctx, &list); err != nil {
		return 0, err
	}
	cutoff := now.Add(-r.aggregationWindow())
	seen := map[string]struct{}{}
	for i := range list.Items {
		item := &list.Items[i]
		if item.Spec.NodeName != nodeName || item.Status.Phase == nhv1alpha1.ReportPhaseCleared {
			continue
		}
		if !item.CreationTimestamp.IsZero() && item.CreationTimestamp.Time.Before(cutoff) {
			continue
		}
		key := strings.TrimSpace(item.Spec.TaskRef)
		if key == "" {
			key = "report/" + item.Name
		}
		seen[key] = struct{}{}
	}
	return len(seen), nil
}

func (r *NodeReportReconciler) escalateNode(ctx context.Context, node *corev1.Node) error {
	orig := node.DeepCopy()
	removed := RemoveTaint(node, r.suspectedKey())
	added := EnsureTaint(node, r.unhealthyKey(), TaintValueTrue)
	if !removed && !added {
		return nil
	}
	return r.Patch(ctx, node, client.MergeFrom(orig))
}

func (r *NodeReportReconciler) buildDiagnosticJob(report *nhv1alpha1.NodeReport, namespace, name string) *batchv1.Job {
	cmd := r.DiagnosticCommand
	if len(cmd) == 0 {
		cmd = benchmark.DefaultCommand()
	}
	timeout := r.DiagnosticTimeoutSeconds
	if timeout <= 0 {
		timeout = defaultDiagTimeoutSec
	}
	tolerations := make([]corev1.Toleration, 0, 2+len(r.ExtraTolerationKeys))
	tolerations = append(tolerations,
		corev1.Toleration{Key: r.suspectedKey(), Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
		corev1.Toleration{Key: r.unhealthyKey(), Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
	)
	for _, k := range r.ExtraTolerationKeys {
		tolerations = append(tolerations, corev1.Toleration{
			Key: k, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule,
		})
	}
	resources := corev1.ResourceRequirements{}
	if r.DiagnosticGPUCount > 0 {
		qty := *resource.NewQuantity(int64(r.DiagnosticGPUCount), resource.DecimalSI)
		resources.Requests = corev1.ResourceList{"nvidia.com/gpu": qty}
		resources.Limits = corev1.ResourceList{"nvidia.com/gpu": qty.DeepCopy()}
	}
	backoff := int32(0)
	ttl := int32(3600)
	return &batchv1.Job{
		Name:      name,
		Namespace: namespace,
		Labels: map[string]string{
			ReportLabel: report.Name,
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoff,
			ActiveDeadlineSeconds:   &timeout,
			TTLSecondsAfterFinished: &ttl,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						ReportLabel: report.Name,
					},
				},
				Spec: corev1.PodSpec{
					NodeName:      report.Spec.NodeName,
					RestartPolicy: corev1.RestartPolicyNever,
					Tolerations:   tolerations,
					Containers: []corev1.Container{{
						Name:      diagnosticContainerName,
						Image:     r.DiagnosticImage,
						Command:   []string{"/bin/sh", "-c", strings.Join(cmd, "\n")},
						Resources: resources,
					}},
				},
			},
		},
	}
}

func (r *NodeReportReconciler) evaluateDiagnosticOutput(ctx context.Context, namespace, jobName string) (bool, *nhv1alpha1.DiagnosticMetric, string) {
	var parsed *nhv1alpha1.DiagnosticMetric
	if r.LogReader != nil {
		var pods corev1.PodList
		if err := r.List(ctx, &pods, client.InNamespace(namespace), client.MatchingLabels{"job-name": jobName}); err == nil && len(pods.Items) > 0 {
			if raw, logErr := r.LogReader(ctx, namespace, pods.Items[0].Name, diagnosticContainerName); logErr == nil && raw != "" {
				if m, ok := benchmark.ParseMetric(raw); ok {
					parsed = &nhv1alpha1.DiagnosticMetric{Name: m.Name, Value: m.Value, Unit: m.Unit}
				}
			}
		}
	}
	if r.MinMetricValue <= 0 {
		return true, parsed, "Diagnostic job passed; suspected taint cleared"
	}
	if parsed == nil {
		return false, nil, fmt.Sprintf("Diagnostic job produced no parseable metric (required >= %.2f)", r.MinMetricValue)
	}
	val, ok := benchmark.ParseFloat(parsed.Value)
	if !ok || val < r.MinMetricValue {
		return false, parsed, fmt.Sprintf("Diagnostic metric %s=%s %s below threshold %.2f; node quarantined",
			parsed.Name, parsed.Value, parsed.Unit, r.MinMetricValue)
	}
	return true, parsed, fmt.Sprintf("Diagnostic metric %s=%s %s met threshold %.2f; suspected taint cleared",
		parsed.Name, parsed.Value, parsed.Unit, r.MinMetricValue)
}

func jobOutcome(job *batchv1.Job) (succeeded, failed bool) {
	for _, c := range job.Status.Conditions {
		if c.Status != corev1.ConditionTrue {
			continue
		}
		if c.Type == batchv1.JobComplete {
			return true, false
		}
		if c.Type == batchv1.JobFailed {
			return false, true
		}
	}
	if job.Status.Succeeded > 0 {
		return true, false
	}
	if job.Status.Failed > 0 {
		return false, true
	}
	return false, false
}

func diagnosticJobName(reportName string) string {
	name := "diag-" + reportName
	if len(name) > 63 {
		name = strings.TrimRight(name[:63], "-")
	}
	return name
}

func (r *NodeReportReconciler) unhealthyKey() string {
	if r.UnhealthyTaintKey != "" {
		return r.UnhealthyTaintKey
	}
	return DefaultUnhealthyTaintKey
}

func (r *NodeReportReconciler) suspectedKey() string {
	if r.SuspectedTaintKey != "" {
		return r.SuspectedTaintKey
	}
	return DefaultSuspectedTaintKey
}

func (r *NodeReportReconciler) diagnosticNamespace() string {
	if r.DiagnosticNamespace != "" {
		return r.DiagnosticNamespace
	}
	return defaultDiagNamespace
}

func (r *NodeReportReconciler) minDistinctTasks() int {
	if r.MinDistinctTasks > 0 {
		return r.MinDistinctTasks
	}
	return defaultMinDistinctTasks
}

func (r *NodeReportReconciler) aggregationWindow() time.Duration {
	if r.AggregationWindow > 0 {
		return r.AggregationWindow
	}
	return defaultAggregationWin
}

func (r *NodeReportReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *NodeReportReconciler) setReadyCondition(report *nhv1alpha1.NodeReport,
	status metav1.ConditionStatus, reason, msg string) {
	meta.SetStatusCondition(&report.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             status,
		Reason:             reason,
		Message:            msg,
		ObservedGeneration: report.Generation,
		LastTransitionTime: metav1.NewTime(r.now()),
	})
}

func (r *NodeReportReconciler) event(report *nhv1alpha1.NodeReport, eventType, reason, msg string) {
	if r.Recorder == nil {
		return
	}
	r.Recorder.Eventf(report, nil, eventType, reason, reason, "%s", msg)
}

// SetupWithManager registers the NodeReportReconciler.
func (r *NodeReportReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("nodehealth-reports")
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&nhv1alpha1.NodeReport{}).
		Watches(&batchv1.Job{}, handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
			if name := obj.GetLabels()[ReportLabel]; name != "" {
				return []reconcile.Request{{Name: name}}
			}
			return nil
		})).
		Named("nodehealth-reports").
		Complete(r)
}
