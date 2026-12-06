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

// Package v1alpha1 implements admission for TrainTask.
package v1alpha1

import (
	"context"
	"fmt"
	"path"
	"reflect"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
	"github.com/scclabs/trainjob/pkg/naming"
)

// TrainTaskWebhook validates TrainTask objects.
type TrainTaskWebhook struct {
	EnforceDefaultQueue bool
}

var _ admission.Validator[*trainjobv1alpha1.TrainTask] = &TrainTaskWebhook{}

var traintasklog = logf.Log.WithName("traintask-webhook")

// SetupTrainTaskWebhookWithManager registers the webhook with the manager.
func SetupTrainTaskWebhookWithManager(mgr ctrl.Manager) error {
	return SetupTrainTaskWebhookWithValidator(mgr, &TrainTaskWebhook{})
}

// SetupTrainTaskWebhookWithValidator registers a configured TrainTaskWebhook with the manager.
func SetupTrainTaskWebhookWithValidator(mgr ctrl.Manager, validator *TrainTaskWebhook) error {
	if validator == nil {
		validator = &TrainTaskWebhook{}
	}
	return ctrl.NewWebhookManagedBy(mgr, &trainjobv1alpha1.TrainTask{}).
		WithValidator(validator).
		Complete()
}

// ValidateCreate implements webhook.CustomValidator.
func (w *TrainTaskWebhook) ValidateCreate(_ context.Context, task *trainjobv1alpha1.TrainTask) (admission.Warnings, error) {
	traintasklog.V(1).Info("Validating TrainTask create", "trainTask", task.Name)
	return nil, w.validate(task)
}

// ValidateUpdate implements webhook.CustomValidator.
func (w *TrainTaskWebhook) ValidateUpdate(_ context.Context,
	oldTask, newTask *trainjobv1alpha1.TrainTask) (admission.Warnings, error) {
	if err := w.validate(newTask); err != nil {
		return nil, err
	}

	var errs field.ErrorList
	if newTask.Spec.RunID < oldTask.Spec.RunID {
		errs = append(errs, field.Invalid(field.NewPath("spec", "runID"), newTask.Spec.RunID,
			"runID cannot decrease"))
	}
	if newTask.Spec.RunID == oldTask.Spec.RunID {
		errs = append(errs, validateRunIDFrozenFields(&oldTask.Spec, &newTask.Spec)...)
	}
	if len(errs) > 0 {
		return nil, apierrors.NewInvalid(schema.GroupKind{Group: trainjobv1alpha1.GroupVersion.Group,
			Kind: "TrainTask"}, newTask.Name, errs)
	}
	return nil, nil
}

func validateRunIDFrozenFields(oldSpec, newSpec *trainjobv1alpha1.TrainTaskSpec) field.ErrorList {
	var errs field.ErrorList
	specPath := field.NewPath("spec")
	const msg = "can only change with a re-run (increment spec.runID)"

	if oldSpec.Image != newSpec.Image {
		errs = append(errs, field.Forbidden(specPath.Child("image"), "image "+msg))
	}
	if !slices.Equal(oldSpec.Command, newSpec.Command) {
		errs = append(errs, field.Forbidden(specPath.Child("command"), "command "+msg))
	}
	if oldSpec.Workers != newSpec.Workers {
		errs = append(errs, field.Forbidden(specPath.Child("workers"), "workers "+msg))
	}
	if !reflect.DeepEqual(oldSpec.Resources, newSpec.Resources) {
		errs = append(errs, field.Forbidden(specPath.Child("resources"), "resources "+msg))
	}
	if oldSpec.GPUType != newSpec.GPUType {
		errs = append(errs, field.Forbidden(specPath.Child("gpuType"), "gpuType "+msg))
	}
	if oldSpec.InstanceTypeRef != newSpec.InstanceTypeRef {
		errs = append(errs, field.Forbidden(specPath.Child("instanceTypeRef"), "instanceTypeRef "+msg))
	}
	if !reflect.DeepEqual(oldSpec.ModelMounts, newSpec.ModelMounts) {
		errs = append(errs, field.Forbidden(specPath.Child("modelMounts"), "modelMounts "+msg))
	}
	if oldSpec.WorkingDir != newSpec.WorkingDir {
		errs = append(errs, field.Forbidden(specPath.Child("workingDir"), "workingDir "+msg))
	}
	if !reflect.DeepEqual(oldSpec.ImagePullSecrets, newSpec.ImagePullSecrets) {
		errs = append(errs, field.Forbidden(specPath.Child("imagePullSecrets"), "imagePullSecrets "+msg))
	}
	if !reflect.DeepEqual(oldSpec.NodeSelector, newSpec.NodeSelector) {
		errs = append(errs, field.Forbidden(specPath.Child("nodeSelector"), "nodeSelector "+msg))
	}
	if !reflect.DeepEqual(oldSpec.Tolerations, newSpec.Tolerations) {
		errs = append(errs, field.Forbidden(specPath.Child("tolerations"), "tolerations "+msg))
	}
	if !reflect.DeepEqual(oldSpec.Env, newSpec.Env) {
		errs = append(errs, field.Forbidden(specPath.Child("env"), "env "+msg))
	}
	if !reflect.DeepEqual(oldSpec.EnvFrom, newSpec.EnvFrom) {
		errs = append(errs, field.Forbidden(specPath.Child("envFrom"), "envFrom "+msg))
	}
	if !reflect.DeepEqual(oldSpec.SharedStorage, newSpec.SharedStorage) {
		errs = append(errs, field.Forbidden(specPath.Child("sharedStorage"), "sharedStorage "+msg))
	}
	if !reflect.DeepEqual(oldSpec.RDMA, newSpec.RDMA) {
		errs = append(errs, field.Forbidden(specPath.Child("rdma"), "rdma "+msg))
	}
	if !reflect.DeepEqual(oldSpec.MasterPort, newSpec.MasterPort) {
		errs = append(errs, field.Forbidden(specPath.Child("masterPort"), "masterPort "+msg))
	}
	return errs
}

// ValidateDelete implements webhook.CustomValidator.
func (w *TrainTaskWebhook) ValidateDelete(_ context.Context,
	_ *trainjobv1alpha1.TrainTask) (admission.Warnings, error) {
	return nil, nil
}

func (w *TrainTaskWebhook) validate(task *trainjobv1alpha1.TrainTask) error {
	var errs field.ErrorList
	spec := &task.Spec

	if spec.Image == "" {
		errs = append(errs, field.Required(field.NewPath("spec", "image"), "image is required"))
	}
	if len(spec.Command) == 0 || strings.TrimSpace(strings.Join(spec.Command, "")) == "" {
		errs = append(errs, field.Required(field.NewPath("spec", "command"), "startup command is required"))
	}
	if err := naming.ValidateWorkingDir(spec.WorkingDir); err != nil {
		errs = append(errs, field.Invalid(field.NewPath("spec", "workingDir"), spec.WorkingDir, err.Error()))
	}
	if spec.InstanceTypeRef != "" {
		if err := naming.ValidateResourceName(spec.InstanceTypeRef); err != nil {
			errs = append(errs, field.Invalid(field.NewPath("spec", "instanceTypeRef"), spec.InstanceTypeRef, err.Error()))
		}
	}

	errs = append(errs, w.validateMetadata(task)...)
	errs = append(errs, validateResources(spec.Resources)...)
	errs = append(errs, validateEnv(spec.Env)...)
	errs = append(errs, validateEnvFrom(spec.EnvFrom)...)
	errs = append(errs, validateImagePullSecrets(spec.ImagePullSecrets)...)
	errs = append(errs, validateMountsAndModels(spec.SharedStorage, spec.ModelMounts)...)

	if len(errs) > 0 {
		return apierrors.NewInvalid(schema.GroupKind{
			Group: trainjobv1alpha1.GroupVersion.Group,
			Kind:  "TrainTask",
		}, task.Name, errs)
	}
	return nil
}

func (w *TrainTaskWebhook) validateMetadata(task *trainjobv1alpha1.TrainTask) field.ErrorList {
	var errs field.ErrorList
	labelsPath := field.NewPath("metadata", "labels")
	for k, v := range task.Labels {
		if strings.HasPrefix(k, render.KueuePrefix) && !render.IsAllowedKueueLabel(k) {
			errs = append(errs, field.Forbidden(labelsPath.Key(k),
				"internal Kueue control labels cannot be set by users"))
		}
		if k == render.QueueNameLabel && w.EnforceDefaultQueue && strings.TrimSpace(v) == render.NoQueue {
			errs = append(errs, field.Forbidden(labelsPath.Key(k),
				"queue opt-out (none) is disabled when default queue enforcement is active"))
		}
		if k == render.LabelInstanceType && v != task.Spec.InstanceTypeRef {
			errs = append(errs, field.Forbidden(labelsPath.Key(k),
				"workspace.scclabs.dev/instance-type label cannot be spoofed; use spec.instanceTypeRef"))
		}
	}
	annPath := field.NewPath("metadata", "annotations")
	for k := range task.Annotations {
		if strings.HasPrefix(k, render.KueuePrefix) && !render.IsAllowedKueueAnnotation(k) {
			errs = append(errs, field.Forbidden(annPath.Key(k),
				"internal Kueue control annotations cannot be set by users"))
		}
	}
	return errs
}

func validateResources(res trainjobv1alpha1.WorkerResources) field.ErrorList {
	var errs field.ErrorList
	resPath := field.NewPath("spec", "resources")
	if res.CPU != "" {
		qty, err := resource.ParseQuantity(res.CPU)
		if err != nil {
			errs = append(errs, field.Invalid(resPath.Child("cpu"), res.CPU,
				fmt.Sprintf("invalid quantity: %v", err)))
		} else if qty.Sign() <= 0 {
			errs = append(errs, field.Invalid(resPath.Child("cpu"), res.CPU,
				"must be greater than zero"))
		}
	}
	if res.Memory != "" {
		qty, err := resource.ParseQuantity(res.Memory)
		if err != nil {
			errs = append(errs, field.Invalid(resPath.Child("memory"), res.Memory,
				fmt.Sprintf("invalid quantity: %v", err)))
		} else if qty.Sign() <= 0 {
			errs = append(errs, field.Invalid(resPath.Child("memory"), res.Memory,
				"must be greater than zero"))
		}
	}
	return errs
}

func validateEnv(env []corev1.EnvVar) field.ErrorList {
	var errs field.ErrorList
	seen := make(map[string]bool, len(env))
	envPath := field.NewPath("spec", "env")
	for i, e := range env {
		idx := envPath.Index(i).Child("name")
		if err := naming.ValidateEnvName(e.Name); err != nil {
			switch {
			case len(e.Name) > 128:
				errs = append(errs, field.TooLong(idx, e.Name, 128))
			case naming.IsReservedEnv(e.Name):
				errs = append(errs, field.Forbidden(idx,
					"name is reserved by the platform and injected automatically"))
			default:
				errs = append(errs, field.Invalid(idx, e.Name,
					"must match [A-Za-z_][A-Za-z0-9_]*"))
			}
		}
		if seen[e.Name] {
			errs = append(errs, field.Duplicate(idx, e.Name))
		}
		seen[e.Name] = true
		if e.ValueFrom != nil {
			vfPath := envPath.Index(i).Child("valueFrom")
			if ref := e.ValueFrom.SecretKeyRef; ref != nil {
				if strings.TrimSpace(ref.Name) == "" {
					errs = append(errs, field.Required(vfPath.Child("secretKeyRef", "name"), "name is required"))
				}
				if strings.TrimSpace(ref.Key) == "" {
					errs = append(errs, field.Required(vfPath.Child("secretKeyRef", "key"), "key is required"))
				}
			}
			if ref := e.ValueFrom.ConfigMapKeyRef; ref != nil {
				if strings.TrimSpace(ref.Name) == "" {
					errs = append(errs, field.Required(vfPath.Child("configMapKeyRef", "name"), "name is required"))
				}
				if strings.TrimSpace(ref.Key) == "" {
					errs = append(errs, field.Required(vfPath.Child("configMapKeyRef", "key"), "key is required"))
				}
			}
		}
	}
	return errs
}

func validateEnvFrom(envFrom []corev1.EnvFromSource) field.ErrorList {
	var errs field.ErrorList
	efPath := field.NewPath("spec", "envFrom")
	for i, src := range envFrom {
		hasCM := src.ConfigMapRef != nil
		hasSec := src.SecretRef != nil
		switch {
		case !hasCM && !hasSec:
			errs = append(errs, field.Required(efPath.Index(i),
				"must set either configMapRef or secretRef"))
		case hasCM && hasSec:
			errs = append(errs, field.Invalid(efPath.Index(i), "",
				"cannot set both configMapRef and secretRef"))
		case hasCM && strings.TrimSpace(src.ConfigMapRef.Name) == "":
			errs = append(errs, field.Required(efPath.Index(i).Child("configMapRef", "name"),
				"configMapRef.name is required"))
		case hasSec && strings.TrimSpace(src.SecretRef.Name) == "":
			errs = append(errs, field.Required(efPath.Index(i).Child("secretRef", "name"),
				"secretRef.name is required"))
		}
		if src.Prefix != "" && strings.ContainsAny(src.Prefix, "= \t\n\r") {
			errs = append(errs, field.Invalid(efPath.Index(i).Child("prefix"), src.Prefix,
				"prefix must not contain '=' or whitespace"))
		}
	}
	return errs
}

func validateImagePullSecrets(secrets []corev1.LocalObjectReference) field.ErrorList {
	var errs field.ErrorList
	secPath := field.NewPath("spec", "imagePullSecrets")
	for i, s := range secrets {
		if strings.TrimSpace(s.Name) == "" {
			errs = append(errs, field.Required(secPath.Index(i).Child("name"), "name is required"))
		}
	}
	return errs
}

func validateMountsAndModels(storage []trainjobv1alpha1.StorageMount, models []trainjobv1alpha1.ModelMountSpec) field.ErrorList {
	var errs field.ErrorList
	taken := make([]string, 0, len(storage)+len(models))
	storagePath := field.NewPath("spec", "sharedStorage")
	for i, m := range storage {
		if strings.TrimSpace(m.ClaimName) == "" {
			errs = append(errs, field.Required(storagePath.Index(i).Child("claimName"), "claimName is required"))
		}
		if err := naming.ValidateSubPath(m.SubPath); err != nil {
			errs = append(errs, field.Invalid(storagePath.Index(i).Child("subPath"), m.SubPath, err.Error()))
		}
		idx := storagePath.Index(i).Child("mountPath")
		if err := naming.ValidateMountPath(m.MountPath); err != nil {
			errs = append(errs, field.Invalid(idx, m.MountPath, err.Error()))
			continue
		}
		if naming.PathOverlaps(m.MountPath, naming.PlatformShmPath) {
			errs = append(errs, field.Invalid(idx, m.MountPath,
				"cannot mount over platform shared memory /dev/shm"))
			continue
		}
		cleaned := path.Clean(m.MountPath)
		for _, prev := range taken {
			if naming.PathOverlaps(cleaned, prev) {
				errs = append(errs, field.Invalid(idx, m.MountPath,
					fmt.Sprintf("overlaps with %s", prev)))
			}
		}
		taken = append(taken, cleaned)
	}

	modelPath := field.NewPath("spec", "modelMounts")
	for i, m := range models {
		if err := naming.ValidateResourceName(m.ModelCache); err != nil {
			errs = append(errs, field.Invalid(modelPath.Index(i).Child("modelCache"), m.ModelCache, err.Error()))
			continue
		}
		if m.Namespace != "" {
			if err := naming.ValidateResourceName(m.Namespace); err != nil {
				errs = append(errs, field.Invalid(modelPath.Index(i).Child("namespace"), m.Namespace, err.Error()))
			}
		}
		mp := strings.TrimSpace(m.MountPath)
		if mp == "" {
			mp = "/models/" + m.ModelCache
		}
		idx := modelPath.Index(i).Child("mountPath")
		if err := naming.ValidateMountPath(mp); err != nil {
			errs = append(errs, field.Invalid(idx, m.MountPath, err.Error()))
			continue
		}
		if naming.PathOverlaps(mp, naming.PlatformShmPath) {
			errs = append(errs, field.Invalid(idx, m.MountPath,
				"cannot mount over platform shared memory /dev/shm"))
			continue
		}
		cleaned := path.Clean(mp)
		for _, prev := range taken {
			if naming.PathOverlaps(cleaned, prev) {
				errs = append(errs, field.Invalid(idx, m.MountPath,
					fmt.Sprintf("overlaps with %s", prev)))
			}
		}
		taken = append(taken, cleaned)
	}
	return errs
}
