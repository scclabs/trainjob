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
	"maps"
	"strings"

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
	"github.com/scclabs/trainjob/pkg/sweep"
)

const (
	// GroupLabel identifies the owning TrainTaskGroup on child TrainTasks.
	GroupLabel = "trainjob.scclabs.dev/group"

	condGroupReady = "Ready"
)

// TrainTaskGroupReconciler expands TrainTaskGroup objects into owned TrainTasks.
type TrainTaskGroupReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=trainjob.scclabs.dev,resources=traintaskgroups,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=trainjob.scclabs.dev,resources=traintaskgroups/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=trainjob.scclabs.dev,resources=traintaskgroups/finalizers,verbs=update

// Reconcile materializes child TrainTasks, enforces MaxParallelism/Suspend, and summarizes group status.
func (r *TrainTaskGroupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var grp trainjobv1alpha1.TrainTaskGroup
	if err := r.Get(ctx, req.NamespacedName, &grp); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !grp.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	origStatus := grp.Status.DeepCopy()
	grp.Status.ObservedGeneration = grp.Generation

	trials, err := sweep.ExpandGroup(&grp)
	if err != nil {
		grp.Status.Phase = trainjobv1alpha1.GroupPhaseFailed
		meta.SetStatusCondition(&grp.Status.Conditions, metav1.Condition{
			Type:               condGroupReady,
			Status:             metav1.ConditionFalse,
			Reason:             "InvalidSpec",
			Message:            err.Error(),
			ObservedGeneration: grp.Generation,
		})
		if updateErr := r.updateGroupStatus(ctx, origStatus, &grp); updateErr != nil {
			return ctrl.Result{}, updateErr
		}
		return ctrl.Result{}, nil
	}

	existingList := &trainjobv1alpha1.TrainTaskList{}
	if err := r.List(ctx, existingList, client.InNamespace(grp.Namespace),
		client.MatchingLabels{GroupLabel: grp.Name}); err != nil {
		return ctrl.Result{}, err
	}
	existingByName := make(map[string]*trainjobv1alpha1.TrainTask, len(existingList.Items))
	for i := range existingList.Items {
		item := &existingList.Items[i]
		existingByName[item.Name] = item
	}

	// Prune children that are no longer part of the desired trial set (removed
	// member, renamed member, or shrunk sweep) so they stop consuming quota.
	desiredNames := make(map[string]struct{}, len(trials))
	for _, trial := range trials {
		desiredNames[trial.Name] = struct{}{}
	}
	for name, cur := range existingByName {
		if _, ok := desiredNames[name]; ok {
			continue
		}
		if !metav1.IsControlledBy(cur, &grp) {
			continue
		}
		if err := r.Delete(ctx, cur); err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		delete(existingByName, name)
	}

	maxParallel := int32(0)
	if grp.Spec.MaxParallelism != nil && *grp.Spec.MaxParallelism > 0 {
		maxParallel = *grp.Spec.MaxParallelism
	}

	var activeSlots int32
	for _, trial := range trials {
		cur, ok := existingByName[trial.Name]
		if ok && !cur.Status.Phase.IsTerminal() && cur.Status.Phase != trainjobv1alpha1.PhaseStopped &&
			cur.Spec.WantsRunning() {
			activeSlots++
		}
	}

	var queued, running, succeeded, failed int32
	for _, trial := range trials {
		cur := existingByName[trial.Name]
		desiredRunning := nextTrialDesiredState(&grp, cur, maxParallel, &activeSlots)
		synced, err := r.syncTrialTask(ctx, &grp, trial, cur, desiredRunning)
		if err != nil {
			return ctrl.Result{}, err
		}
		switch classifyPhase(synced) {
		case trainjobv1alpha1.PhaseSucceeded:
			succeeded++
		case trainjobv1alpha1.PhaseFailed:
			failed++
		case trainjobv1alpha1.PhaseRunning:
			running++
		default:
			queued++
		}
	}

	total := int32(len(trials))
	grp.Status.TotalTasks = total
	grp.Status.QueuedTasks = queued
	grp.Status.RunningTasks = running
	grp.Status.SucceededTasks = succeeded
	grp.Status.FailedTasks = failed
	grp.Status.Phase = summarizeGroupPhase(grp.Spec.Suspend, total, queued, running, succeeded, failed)

	meta.SetStatusCondition(&grp.Status.Conditions, metav1.Condition{
		Type:               condGroupReady,
		Status:             metav1.ConditionTrue,
		Reason:             string(grp.Status.Phase),
		Message:            "Group tasks synchronized",
		ObservedGeneration: grp.Generation,
	})

	return ctrl.Result{}, r.updateGroupStatus(ctx, origStatus, &grp)
}

func nextTrialDesiredState(
	grp *trainjobv1alpha1.TrainTaskGroup,
	cur *trainjobv1alpha1.TrainTask,
	maxParallel int32,
	activeSlots *int32,
) bool {
	if grp.Spec.Suspend {
		return false
	}
	if maxParallel <= 0 {
		return true
	}
	exists := cur != nil
	alreadyCounted := exists && !cur.Status.Phase.IsTerminal() &&
		cur.Status.Phase != trainjobv1alpha1.PhaseStopped && cur.Spec.WantsRunning()
	finished := exists && cur.Status.Phase.IsTerminal() && cur.Status.Phase != trainjobv1alpha1.PhaseStopped
	if alreadyCounted || finished {
		return true
	}
	if *activeSlots >= maxParallel {
		return false
	}
	*activeSlots++
	return true
}

func (r *TrainTaskGroupReconciler) syncTrialTask(
	ctx context.Context,
	grp *trainjobv1alpha1.TrainTaskGroup,
	trial sweep.TrialSpec,
	cur *trainjobv1alpha1.TrainTask,
	desiredRunning bool,
) (*trainjobv1alpha1.TrainTask, error) {
	logger := log.FromContext(ctx)
	if cur == nil {
		spec := *trial.Spec.DeepCopy()
		applyRunControl(&spec, desiredRunning)
		child := &trainjobv1alpha1.TrainTask{
			Name:        trial.Name,
			Namespace:   grp.Namespace,
			Labels:      childGroupLabels(grp),
			Annotations: childGroupAnnotations(grp),
			Spec:        spec,
		}
		if err := controllerutil.SetControllerReference(grp, child, r.Scheme); err != nil {
			return nil, err
		}
		if err := r.Create(ctx, child); err != nil {
			if !apierrors.IsAlreadyExists(err) {
				return nil, err
			}
			var refetch trainjobv1alpha1.TrainTask
			if err := r.Get(ctx, types.NamespacedName{Namespace: grp.Namespace, Name: trial.Name}, &refetch); err != nil {
				return nil, fmt.Errorf("get existing train task: %w", err)
			}
			return &refetch, nil
		}
		logger.V(1).Info("Created TrainTask for group", "group", grp.Name, "task", child.Name)
		return child, nil
	}
	if (!cur.Status.Phase.IsTerminal() || cur.Status.Phase == trainjobv1alpha1.PhaseStopped) &&
		cur.Spec.WantsRunning() != desiredRunning {
		applyRunControl(&cur.Spec, desiredRunning)
		if err := r.Update(ctx, cur); err != nil {
			return nil, err
		}
	}
	return cur, nil
}

func classifyPhase(tk *trainjobv1alpha1.TrainTask) trainjobv1alpha1.TrainTaskPhase {
	if tk == nil {
		return trainjobv1alpha1.PhaseQueued
	}
	switch tk.Status.Phase {
	case trainjobv1alpha1.PhaseSucceeded:
		return trainjobv1alpha1.PhaseSucceeded
	case trainjobv1alpha1.PhaseFailed, trainjobv1alpha1.PhaseInterrupted:
		return trainjobv1alpha1.PhaseFailed
	case trainjobv1alpha1.PhaseRunning, trainjobv1alpha1.PhaseStarting, trainjobv1alpha1.PhaseRecovering:
		return trainjobv1alpha1.PhaseRunning
	default:
		return trainjobv1alpha1.PhaseQueued
	}
}

func summarizeGroupPhase(suspend bool, total, _, running, succeeded, failed int32) trainjobv1alpha1.TrainTaskGroupPhase {
	switch {
	case suspend:
		return trainjobv1alpha1.GroupPhaseSuspended
	case total > 0 && succeeded == total:
		return trainjobv1alpha1.GroupPhaseSucceeded
	case total > 0 && failed > 0 && succeeded+failed == total:
		return trainjobv1alpha1.GroupPhaseFailed
	case running > 0:
		return trainjobv1alpha1.GroupPhaseRunning
	default:
		return trainjobv1alpha1.GroupPhasePending
	}
}

func (r *TrainTaskGroupReconciler) updateGroupStatus(
	ctx context.Context,
	orig *trainjobv1alpha1.TrainTaskGroupStatus,
	grp *trainjobv1alpha1.TrainTaskGroup,
) error {
	if equalGroupStatus(orig, &grp.Status) {
		return nil
	}
	return r.Status().Update(ctx, grp)
}

func equalGroupStatus(a, b *trainjobv1alpha1.TrainTaskGroupStatus) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Phase == b.Phase &&
		a.TotalTasks == b.TotalTasks &&
		a.QueuedTasks == b.QueuedTasks &&
		a.RunningTasks == b.RunningTasks &&
		a.SucceededTasks == b.SucceededTasks &&
		a.FailedTasks == b.FailedTasks &&
		a.ObservedGeneration == b.ObservedGeneration &&
		equalConditions(a.Conditions, b.Conditions)
}

func applyRunControl(spec *trainjobv1alpha1.TrainTaskSpec, run bool) {
	if run {
		spec.DesiredState = trainjobv1alpha1.DesiredStateRunning
		spec.Suspend = false
		return
	}
	spec.DesiredState = trainjobv1alpha1.DesiredStateStopped
	spec.Suspend = true
}

func childGroupLabels(grp *trainjobv1alpha1.TrainTaskGroup) map[string]string {
	out := map[string]string{GroupLabel: grp.Name}
	for k, v := range grp.Labels {
		if strings.HasPrefix(k, render.WorkspaceLabelPrefix) || strings.HasPrefix(k, render.KueuePrefix) {
			out[k] = v
		}
	}
	return out
}

func childGroupAnnotations(grp *trainjobv1alpha1.TrainTaskGroup) map[string]string {
	if len(grp.Annotations) == 0 {
		return nil
	}
	out := map[string]string{}
	for k, v := range grp.Annotations {
		if strings.HasPrefix(k, render.KueuePrefix) {
			out[k] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return maps.Clone(out)
}

// SetupWithManager registers the TrainTaskGroup controller.
func (r *TrainTaskGroupReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&trainjobv1alpha1.TrainTaskGroup{}).
		Owns(&trainjobv1alpha1.TrainTask{}).
		Named("traintaskgroup").
		Complete(r)
}
