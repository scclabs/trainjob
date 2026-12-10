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
	EnforceDefaultQueue       bool
	AllowCustomServiceAccount bool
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
	if !reflect.DeepEqual(oldSpec.ConfigMounts, newSpec.ConfigMounts) {
		errs = append(errs, field.Forbidden(specPath.Child("configMounts"), "configMounts "+msg))
	}
	if !reflect.DeepEqual(oldSpec.ScratchMounts, newSpec.ScratchMounts) {
		errs = append(errs, field.Forbidden(specPath.Child("scratchMounts"), "scratchMounts "+msg))
	}
	if !reflect.DeepEqual(oldSpec.InitContainers, newSpec.InitContainers) {
		errs = append(errs, field.Forbidden(specPath.Child("initContainers"), "initContainers "+msg))
	}
	if !reflect.DeepEqual(oldSpec.Topology, newSpec.Topology) {
		errs = append(errs, field.Forbidden(specPath.Child("topology"), "topology "+msg))
	}
	if !reflect.DeepEqual(oldSpec.Checkpoint, newSpec.Checkpoint) {
		errs = append(errs, field.Forbidden(specPath.Child("checkpoint"), "checkpoint "+msg))
	}
	if oldSpec.ServiceAccountName != newSpec.ServiceAccountName {
		errs = append(errs, field.Forbidden(specPath.Child("serviceAccountName"), "serviceAccountName "+msg))
	}
	if oldSpec.RuntimeClassName != newSpec.RuntimeClassName {
		errs = append(errs, field.Forbidden(specPath.Child("runtimeClassName"), "runtimeClassName "+msg))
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
	errs = append(errs, validateAllMounts(spec)...)
	errs = append(errs, validateTopology(spec.Topology)...)
	errs = append(errs, validateCheckpoint(spec.Checkpoint, spec.SharedStorage)...)
	errs = append(errs, validateInitContainers(spec.InitContainers)...)
	errs = append(errs, w.validateServiceAccount(spec.ServiceAccountName)...)
	errs = append(errs, validateRuntimeClass(spec.RuntimeClassName)...)
	errs = append(errs, validateNotifications(spec.Notifications)...)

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

func validateAllMounts(spec *trainjobv1alpha1.TrainTaskSpec) field.ErrorList {
	var errs field.ErrorList
	storage := spec.SharedStorage
	models := spec.ModelMounts
	configs := spec.ConfigMounts
	scratches := spec.ScratchMounts
	taken := make([]string, 0, len(storage)+len(models)+len(configs)+len(scratches))

	checkPath := func(idx *field.Path, rawPath string) {
		if err := naming.ValidateMountPath(rawPath); err != nil {
			errs = append(errs, field.Invalid(idx, rawPath, err.Error()))
			return
		}
		if naming.PathOverlaps(rawPath, naming.PlatformShmPath) {
			errs = append(errs, field.Invalid(idx, rawPath,
				"cannot mount over platform shared memory /dev/shm"))
			return
		}
		cleaned := path.Clean(rawPath)
		for _, prev := range taken {
			if naming.PathOverlaps(cleaned, prev) {
				errs = append(errs, field.Invalid(idx, rawPath,
					fmt.Sprintf("overlaps with %s", prev)))
			}
		}
		taken = append(taken, cleaned)
	}

	storagePath := field.NewPath("spec", "sharedStorage")
	for i, m := range storage {
		if strings.TrimSpace(m.ClaimName) == "" {
			errs = append(errs, field.Required(storagePath.Index(i).Child("claimName"), "claimName is required"))
		}
		if err := naming.ValidateSubPath(m.SubPath); err != nil {
			errs = append(errs, field.Invalid(storagePath.Index(i).Child("subPath"), m.SubPath, err.Error()))
		}
		checkPath(storagePath.Index(i).Child("mountPath"), m.MountPath)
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
		checkPath(modelPath.Index(i).Child("mountPath"), mp)
	}

	configPath := field.NewPath("spec", "configMounts")
	for i, m := range configs {
		hasCM := strings.TrimSpace(m.ConfigMapName) != ""
		hasSec := strings.TrimSpace(m.SecretName) != ""
		switch {
		case !hasCM && !hasSec:
			errs = append(errs, field.Required(configPath.Index(i),
				"must set either configMapName or secretName"))
		case hasCM && hasSec:
			errs = append(errs, field.Invalid(configPath.Index(i), "",
				"cannot set both configMapName and secretName"))
		case hasCM:
			if err := naming.ValidateResourceName(m.ConfigMapName); err != nil {
				errs = append(errs, field.Invalid(configPath.Index(i).Child("configMapName"), m.ConfigMapName, err.Error()))
			}
		case hasSec:
			if err := naming.ValidateResourceName(m.SecretName); err != nil {
				errs = append(errs, field.Invalid(configPath.Index(i).Child("secretName"), m.SecretName, err.Error()))
			}
		}
		if m.DefaultMode != nil && (*m.DefaultMode < 0 || *m.DefaultMode > 0o777) {
			errs = append(errs, field.Invalid(configPath.Index(i).Child("defaultMode"), *m.DefaultMode,
				"defaultMode must be between 0 and 0777"))
		}
		checkPath(configPath.Index(i).Child("mountPath"), m.MountPath)
	}

	scratchPath := field.NewPath("spec", "scratchMounts")
	for i, m := range scratches {
		if m.Medium != "" && m.Medium != corev1.StorageMediumMemory {
			errs = append(errs, field.Invalid(scratchPath.Index(i).Child("medium"), m.Medium,
				"medium must be empty or Memory"))
		}
		if m.SizeLimit != nil && m.SizeLimit.Sign() <= 0 {
			errs = append(errs, field.Invalid(scratchPath.Index(i).Child("sizeLimit"), m.SizeLimit.String(),
				"sizeLimit must be greater than zero"))
		}
		checkPath(scratchPath.Index(i).Child("mountPath"), m.MountPath)
	}
	return errs
}

func validateTopology(topo *trainjobv1alpha1.TopologySpec) field.ErrorList {
	if topo == nil {
		return nil
	}
	var errs field.ErrorList
	p := field.NewPath("spec", "topology")
	if topo.Required != "" && topo.Preferred != "" {
		errs = append(errs, field.Invalid(p, "", "required and preferred are mutually exclusive"))
	}
	if topo.Required != "" {
		if err := naming.ValidateTopologyKey(topo.Required); err != nil {
			errs = append(errs, field.Invalid(p.Child("required"), topo.Required, err.Error()))
		}
	}
	if topo.Preferred != "" {
		if err := naming.ValidateTopologyKey(topo.Preferred); err != nil {
			errs = append(errs, field.Invalid(p.Child("preferred"), topo.Preferred, err.Error()))
		}
	}
	return errs
}

func validateCheckpoint(ckpt *trainjobv1alpha1.CheckpointSpec, storage []trainjobv1alpha1.StorageMount) field.ErrorList {
	if ckpt == nil {
		return nil
	}
	var errs field.ErrorList
	p := field.NewPath("spec", "checkpoint", "dir")
	if err := naming.ValidateMountPath(ckpt.Dir); err != nil {
		return append(errs, field.Invalid(p, ckpt.Dir, err.Error()))
	}
	if naming.PathOverlaps(ckpt.Dir, naming.PlatformShmPath) {
		return append(errs, field.Invalid(p, ckpt.Dir, "checkpoint.dir cannot reside under /dev/shm"))
	}
	covered := false
	for _, s := range storage {
		if s.ReadOnly {
			continue
		}
		if naming.ValidateMountPath(s.MountPath) == nil && naming.IsSubPath(s.MountPath, ckpt.Dir) {
			covered = true
			break
		}
	}
	if !covered {
		errs = append(errs, field.Invalid(p, ckpt.Dir,
			"checkpoint.dir must reside under a writable spec.sharedStorage mountPath"))
	}
	return errs
}

func validateInitContainers(inits []trainjobv1alpha1.InitContainerSpec) field.ErrorList {
	var errs field.ErrorList
	seen := make(map[string]bool, len(inits))
	p := field.NewPath("spec", "initContainers")
	for i, ic := range inits {
		ip := p.Index(i)
		if err := naming.ValidateResourceName(ic.Name); err != nil {
			errs = append(errs, field.Invalid(ip.Child("name"), ic.Name, err.Error()))
		} else if ic.Name == render.NodeContainerName {
			errs = append(errs, field.Forbidden(ip.Child("name"),
				"initContainer name cannot collide with worker container name 'node'"))
		} else if seen[ic.Name] {
			errs = append(errs, field.Duplicate(ip.Child("name"), ic.Name))
		}
		seen[ic.Name] = true
		if strings.TrimSpace(ic.Image) == "" {
			errs = append(errs, field.Required(ip.Child("image"), "image is required"))
		}
		if len(ic.Command) == 0 || strings.TrimSpace(strings.Join(ic.Command, "")) == "" {
			errs = append(errs, field.Required(ip.Child("command"), "command is required"))
		}
		errs = append(errs, validateEnv(ic.Env)...)
		errs = append(errs, validateEnvFrom(ic.EnvFrom)...)
	}
	return errs
}

func (w *TrainTaskWebhook) validateServiceAccount(sa string) field.ErrorList {
	if sa == "" {
		return nil
	}
	p := field.NewPath("spec", "serviceAccountName")
	if !w.AllowCustomServiceAccount {
		return field.ErrorList{field.Forbidden(p,
			"custom serviceAccountName is disabled by operator policy")}
	}
	if err := naming.ValidateResourceName(sa); err != nil {
		return field.ErrorList{field.Invalid(p, sa, err.Error())}
	}
	return nil
}

func validateRuntimeClass(rc string) field.ErrorList {
	if rc == "" {
		return nil
	}
	if err := naming.ValidateResourceName(rc); err != nil {
		return field.ErrorList{field.Invalid(field.NewPath("spec", "runtimeClassName"), rc, err.Error())}
	}
	return nil
}

func validateNotifications(n *trainjobv1alpha1.NotificationSpec) field.ErrorList {
	if n == nil {
		return nil
	}
	var errs field.ErrorList
	p := field.NewPath("spec", "notifications", "webhookSecretRef")
	if err := naming.ValidateResourceName(n.WebhookSecretRef.Name); err != nil {
		errs = append(errs, field.Invalid(p.Child("name"), n.WebhookSecretRef.Name, err.Error()))
	}
	if strings.TrimSpace(n.WebhookSecretRef.Key) == "" {
		errs = append(errs, field.Required(p.Child("key"), "key is required"))
	}
	return errs
}
