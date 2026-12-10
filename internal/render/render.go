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

// Package render turns a TrainTask into the Kubeflow Trainer v2 objects that run
// it: one namespaced TrainingRuntime per round and one TrainJob referencing it.
package render

import (
	"fmt"
	"maps"
	"strconv"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	jobsetv1alpha2 "sigs.k8s.io/jobset/api/jobset/v1alpha2"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/pkg/naming"
)

const (
	// TrainerNodeLabel marks the replicated job whose pods receive PET_* variables.
	TrainerNodeLabel = "trainer.kubeflow.org/trainjob-ancestor-step"

	// NodeContainerName is the container name Trainer v2 renders for training pods.
	NodeContainerName = "node"

	// SharedMemoryVolumeName is the /dev/shm volume injected into every worker.
	SharedMemoryVolumeName = "dshm"

	// DefaultSharedMemoryRatio is the fraction of the memory limit used for /dev/shm.
	DefaultSharedMemoryRatio = 0.5

	// RDMAKey is the extended resource exposed by the RDMA device plugin.
	RDMAKey corev1.ResourceName = "rdma/hca"

	// GPUKey is the extended GPU resource name.
	GPUKey corev1.ResourceName = "nvidia.com/gpu"

	// GPULabel is the default node label carrying the GPU type.
	GPULabel = "nvidia.com/gpu.product"

	// HostnameLabel is the standard hostname label used for anti-affinity and exclusion.
	HostnameLabel = "kubernetes.io/hostname"

	// MASTERPort is the default torch rendezvous port.
	MASTERPort = "29500"

	// InstanceLabel groups all pods of one task across rounds.
	InstanceLabel = "app.kubernetes.io/instance"

	// TaskLabel identifies the owning TrainTask.
	TaskLabel = "trainjob.scclabs.dev/task"

	// RunIDLabel identifies the RunID of a round.
	RunIDLabel = "trainjob.scclabs.dev/run-id"

	// RoundLabel identifies the Round index within a run.
	RoundLabel = "trainjob.scclabs.dev/round"

	// ManagedByLabel identifies objects created by the TrainJob controller.
	ManagedByLabel = "trainjob.scclabs.dev/managed-by"

	// ManagedByValue is the label value on controller-managed objects.
	ManagedByValue = "trainjob-controller"

	// QueueNameLabel is the label Kueue reads to place a workload in a LocalQueue.
	QueueNameLabel = "kueue.x-k8s.io/queue-name"

	// NoQueue is the kueue.x-k8s.io/queue-name label value that opts a single
	// task out of Kueue queueing even when --default-queue-name is configured.
	NoQueue = "none"

	// LabelInstanceType stamps the selected Workspace InstanceType onto worker pods.
	LabelInstanceType = "workspace.scclabs.dev/instance-type"
	// LabelRDMA opts a worker Pod into RDMA on an RDMA-capable InstanceType.
	LabelRDMA     = "workspace.scclabs.dev/rdma"
	rdmaLabelTrue = "true"
	// WorkspaceLabelPrefix matches Workspace coordination labels propagated to TrainingRuntime/TrainJob.
	WorkspaceLabelPrefix = "workspace.scclabs.dev/"
	// KueuePrefix matches Kueue labels and annotations propagated to child objects.
	KueuePrefix = "kueue.x-k8s.io/"

	// KueueRequiredTopologyAnnotation requests strict TAS placement within one domain.
	KueueRequiredTopologyAnnotation = "kueue.x-k8s.io/podset-required-topology"
	// KueuePreferredTopologyAnnotation requests soft TAS placement within one domain.
	KueuePreferredTopologyAnnotation = "kueue.x-k8s.io/podset-preferred-topology"
	// KueueUnconstrainedTopologyAnnotation explicitly opts out of TAS constraints.
	KueueUnconstrainedTopologyAnnotation = "kueue.x-k8s.io/podset-unconstrained-topology"

	// DefaultCheckpointGraceSeconds is the default graceful shutdown window when
	// spec.checkpoint is configured and terminationGracePeriodSeconds is unset.
	DefaultCheckpointGraceSeconds int64 = 120
)

// Options carries operator-wide defaults injected into every rendered worker.
type Options struct {
	GPULabel                      string
	GPUResourceName               string
	GPUTolerationKeys             []string
	SharedMemoryRatio             float64
	ServiceAccountName            string
	AllowCustomServiceAccount     bool
	DefaultQueueName              string
	EnforceDefaultQueue           bool
	RDMAResourceName              string
	RDMAPerWorker                 int32
	DefaultMasterPort             int32
	DefaultCheckpointGraceSeconds int64
	DisallowHostNetwork           bool
	RelaxedWorkerSecurity         bool
	PassthroughLabelPrefixes      []string
}

var (
	allowedKueueLabels = map[string]bool{
		QueueNameLabel:                           true,
		"kueue.x-k8s.io/priority-class":          true,
		"kueue.x-k8s.io/priority":                true,
		"kueue.x-k8s.io/workload-priority-class": true,
	}
	allowedKueueAnnotations = map[string]bool{
		"kueue.x-k8s.io/priority":                true,
		"kueue.x-k8s.io/workload-priority-class": true,
		"kueue.x-k8s.io/max-exec-time-seconds":   true,
		KueueRequiredTopologyAnnotation:          true,
		KueuePreferredTopologyAnnotation:         true,
		KueueUnconstrainedTopologyAnnotation:     true,
	}
	allowedWorkspaceLabels = map[string]bool{
		"workspace.scclabs.dev/name":      true,
		"workspace.scclabs.dev/project":   true,
		"workspace.scclabs.dev/workspace": true,
		"workspace.scclabs.dev/user":      true,
		LabelRDMA:                         true,
	}
)

// IsAllowedKueueLabel reports whether label key k may be supplied by users.
func IsAllowedKueueLabel(k string) bool { return allowedKueueLabels[k] }

// IsAllowedKueueAnnotation reports whether annotation key k may be supplied by users.
func IsAllowedKueueAnnotation(k string) bool { return allowedKueueAnnotations[k] }

// IsAllowedWorkspaceLabel reports whether workspace label key k may be supplied by users.
func IsAllowedWorkspaceLabel(k string) bool { return allowedWorkspaceLabels[k] }

// QueueName returns the Kueue LocalQueue a task is queued through, or "" when
// queueing is disabled for it. Priority: metadata.labels["kueue.x-k8s.io/queue-name"]
// ("none" opts out unless EnforceDefaultQueue is set) > operator defaultQueueName.
func QueueName(task *trainjobv1alpha1.TrainTask, opts Options) string {
	defaultQueue := opts.DefaultQueueName
	if defaultQueue == NoQueue {
		defaultQueue = ""
	}
	if task != nil {
		if labelQueue := strings.TrimSpace(task.Labels[QueueNameLabel]); labelQueue != "" {
			if labelQueue == NoQueue {
				if opts.EnforceDefaultQueue && defaultQueue != "" {
					return defaultQueue
				}
				return ""
			}
			return labelQueue
		}
	}
	return defaultQueue
}

// Round carries the values that vary per attempt.
type Round struct {
	RunID         int32
	Round         int32
	RestartCount  int32
	ExcludedNodes []string
	Flavor        *InstanceTypeShape
}

// Names returns the name shared by the TrainingRuntime and TrainJob of a round.
func Names(taskName string, r Round) string {
	suffix := fmt.Sprintf("r%d-%d", r.RunID, r.Round)
	full := taskName + "-" + suffix
	if len(full) <= naming.MaxDNSLabelLen {
		return full
	}
	return naming.QualifiedName(taskName, suffix)
}

// MasterAddr is the rendezvous address of worker 0 for a TrainJob.
func MasterAddr(trainJobName string) string {
	return fmt.Sprintf("%s-node-0-0.%s", trainJobName, trainJobName)
}

// MasterPort returns the effective rendezvous port for a task.
func MasterPort(spec *trainjobv1alpha1.TrainTaskSpec, opts Options) string {
	if spec.MasterPort != nil && *spec.MasterPort > 0 {
		return strconv.Itoa(int(*spec.MasterPort))
	}
	if opts.DefaultMasterPort > 0 {
		return strconv.Itoa(int(opts.DefaultMasterPort))
	}
	return MASTERPort
}

// RDMAEnabled reports whether the task gets host networking and an RDMA device.
func RDMAEnabled(spec *trainjobv1alpha1.TrainTaskSpec) bool {
	if spec.RDMA != nil {
		return *spec.RDMA
	}
	return spec.Workers > 1 && spec.Resources.GPUsPerWorker >= 8
}

func rdmaLabelValue(task *trainjobv1alpha1.TrainTask) string {
	if task == nil {
		return ""
	}
	if v := strings.TrimSpace(task.Labels[LabelRDMA]); v != "" {
		return v
	}
	return strings.TrimSpace(task.Annotations[LabelRDMA])
}

// RDMAEnabledForTask reports whether RDMA should be wired into worker pods.
func RDMAEnabledForTask(task *trainjobv1alpha1.TrainTask, r Round) bool {
	if task == nil {
		return false
	}
	labelVal := rdmaLabelValue(task)
	if task.Spec.InstanceTypeRef != "" || r.Flavor != nil {
		if task.Spec.RDMA != nil {
			return *task.Spec.RDMA
		}
		return labelVal == rdmaLabelTrue
	}
	if task.Spec.RDMA != nil {
		return *task.Spec.RDMA
	}
	switch labelVal {
	case rdmaLabelTrue:
		return true
	case "false":
		return false
	default:
		return RDMAEnabled(&task.Spec)
	}
}

// ValidateFlavorRDMA verifies that an RDMA request on an InstanceType-backed
// task is compatible with the flavor's RDMA capability.
func ValidateFlavorRDMA(task *trainjobv1alpha1.TrainTask, flavor *InstanceTypeShape) error {
	if task == nil || flavor == nil {
		return nil
	}
	if labelVal := rdmaLabelValue(task); labelVal != "" && labelVal != rdmaLabelTrue && labelVal != "false" {
		return fmt.Errorf("invalid %s value %q: must be \"true\" or \"false\"", LabelRDMA, labelVal)
	}
	requested := RDMAEnabledForTask(task, Round{Flavor: flavor})
	if requested && flavor.RDMA == nil {
		return fmt.Errorf("InstanceType %q does not support RDMA; only RDMA-capable flavors may enable RDMA", task.Spec.InstanceTypeRef)
	}
	return nil
}

// ObjectLabels are applied to every object the operator creates for a task.
func ObjectLabels(taskName string, r Round) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":      "trainjob",
		"app.kubernetes.io/component": "training",
		InstanceLabel:                 taskName,
		TaskLabel:                     taskName,
		RunIDLabel:                    strconv.Itoa(int(r.RunID)),
		RoundLabel:                    strconv.Itoa(int(r.Round)),
		ManagedByLabel:                ManagedByValue,
	}
}

// PropagateChildMetadata extracts allowlisted workspace/kueue coordination labels and
// annotations from a parent group/suite onto child TrainTasks.
func PropagateChildMetadata(meta *metav1.ObjectMeta, baseLabels map[string]string) (map[string]string, map[string]string) {
	labels := make(map[string]string, len(baseLabels)+4)
	maps.Copy(labels, baseLabels)
	var annotations map[string]string
	if meta != nil {
		for k, v := range meta.Labels {
			if IsAllowedWorkspaceLabel(k) || IsAllowedKueueLabel(k) {
				labels[k] = v
			}
		}
		for k, v := range meta.Annotations {
			if IsAllowedKueueAnnotation(k) {
				if annotations == nil {
					annotations = map[string]string{}
				}
				annotations[k] = v
			}
		}
	}
	return labels, annotations
}

// TrainingRuntime renders the per-round runtime that fully describes the workers.
func TrainingRuntime(task *trainjobv1alpha1.TrainTask, r Round, opts Options) *trainerv1alpha1.TrainingRuntime {
	name := Names(task.Name, r)

	runtimeLabels := propagatedLabels(task, ObjectLabels(task.Name, r))
	podLabels := propagatedLabels(task, ObjectLabels(task.Name, r))
	podLabels[TrainerNodeLabel] = "trainer"
	podAnnotations := propagatedAnnotations(task)
	if RDMAEnabledForTask(task, r) && r.Flavor != nil && r.Flavor.RDMA != nil &&
		r.Flavor.RDMA.Mode == RDMAModeMultus && len(r.Flavor.RDMA.Annotations) > 0 {
		if podAnnotations == nil {
			podAnnotations = map[string]string{}
		}
		for k, v := range r.Flavor.RDMA.Annotations {
			if _, exists := podAnnotations[k]; !exists {
				podAnnotations[k] = v
			}
		}
	}
	if QueueName(task, opts) != "" {
		if topoKey, required := effectiveTopology(task, r); topoKey != "" {
			if podAnnotations == nil {
				podAnnotations = map[string]string{}
			}
			annKey := KueuePreferredTopologyAnnotation
			if required {
				annKey = KueueRequiredTopologyAnnotation
			}
			if _, exists := podAnnotations[annKey]; !exists {
				podAnnotations[annKey] = topoKey
			}
		}
	}

	return &trainerv1alpha1.TrainingRuntime{
		Name:      name,
		Namespace: task.Namespace,
		Labels:    runtimeLabels,
		Spec: trainerv1alpha1.TrainingRuntimeSpec{
			MLPolicy: &trainerv1alpha1.MLPolicy{
				NumNodes: new(task.Spec.Workers),
				Torch:    &trainerv1alpha1.TorchMLPolicySource{},
			},
			Template: trainerv1alpha1.JobSetTemplateSpec{
				Spec: jobsetv1alpha2.JobSetSpec{
					Network: &jobsetv1alpha2.Network{
						EnableDNSHostnames:       new(true),
						PublishNotReadyAddresses: new(true),
					},
					FailurePolicy: &jobsetv1alpha2.FailurePolicy{MaxRestarts: 0},
					SuccessPolicy: &jobsetv1alpha2.SuccessPolicy{
						Operator:             jobsetv1alpha2.OperatorAll,
						TargetReplicatedJobs: []string{"node"},
					},
					ReplicatedJobs: []jobsetv1alpha2.ReplicatedJob{
						{
							Name:      "node",
							GroupName: "default",
							Replicas:  1,
							Template: batchv1.JobTemplateSpec{
								ObjectMeta: metav1.ObjectMeta{Labels: podLabels},
								Spec: batchv1.JobSpec{
									BackoffLimit: new(int32(0)),
									Template: corev1.PodTemplateSpec{
										ObjectMeta: metav1.ObjectMeta{
											Labels:      podLabels,
											Annotations: podAnnotations,
										},
										Spec: WorkerPodSpec(task, r, opts),
									},
								},
							},
						},
					},
				},
			},
		},
	}
}

// WorkerPodSpec builds the pod template: resources, /dev/shm, storage mounts,
// RDMA, injected env and the anti-affinity / node-exclusion rules.
func WorkerPodSpec(task *trainjobv1alpha1.TrainTask, r Round, opts Options) corev1.PodSpec {
	spec := &task.Spec
	cpu := parseQuantity(spec.Resources.CPU, "8")
	memory := parseQuantity(spec.Resources.Memory, "32Gi")

	limits := corev1.ResourceList{
		corev1.ResourceCPU:    cpu.DeepCopy(),
		corev1.ResourceMemory: memory.DeepCopy(),
	}
	requests := corev1.ResourceList{
		corev1.ResourceCPU:    cpu.DeepCopy(),
		corev1.ResourceMemory: memory.DeepCopy(),
	}
	if g := spec.Resources.GPUsPerWorker; g > 0 {
		gpu := *resource.NewQuantity(int64(g), resource.DecimalSI)
		gpuKey := effectiveGPUResourceName(r, opts)
		limits[gpuKey] = gpu
		requests[gpuKey] = gpu.DeepCopy()
	}
	if r.Flavor != nil && r.Flavor.EphemeralStorage != "" {
		if qty, err := resource.ParseQuantity(r.Flavor.EphemeralStorage); err == nil && qty.Sign() > 0 {
			limits[corev1.ResourceEphemeralStorage] = qty
			requests[corev1.ResourceEphemeralStorage] = qty.DeepCopy()
		}
	}
	rdmaOn := RDMAEnabledForTask(task, r)
	if rdmaOn {
		if r.Flavor != nil && r.Flavor.RDMA != nil {
			for k, qty := range r.Flavor.RDMA.Resources {
				limits[k] = qty.DeepCopy()
				requests[k] = qty.DeepCopy()
			}
		} else {
			rdmaKey, rdmaQty := rdmaResource(opts)
			limits[rdmaKey] = rdmaQty
			requests[rdmaKey] = rdmaQty.DeepCopy()
		}
	}

	volumes := []corev1.Volume{sharedMemoryVolume(memory, opts.SharedMemoryRatio)}
	mounts := []corev1.VolumeMount{{
		Name:      SharedMemoryVolumeName,
		MountPath: naming.PlatformShmPath,
	}}
	volumes, mounts = appendStorage(volumes, mounts, spec.SharedStorage, "shared")
	volumes, mounts = appendConfigMounts(volumes, mounts, spec.ConfigMounts, "cfg")
	volumes, mounts = appendScratchMounts(volumes, mounts, spec.ScratchMounts, "scratch")

	env := platformEnv(task, r, opts)
	env = mergeEnv(env, spec.Env)

	command := containerCommand(strings.Join(spec.Command, "\n"))

	grace := int64(30)
	if spec.Checkpoint != nil {
		if opts.DefaultCheckpointGraceSeconds > 0 {
			grace = opts.DefaultCheckpointGraceSeconds
		} else {
			grace = DefaultCheckpointGraceSeconds
		}
	}
	if spec.TerminationGracePeriodSeconds != nil {
		grace = *spec.TerminationGracePeriodSeconds
	}

	secCtx := workerSecurityContext(opts, rdmaOn)

	container := corev1.Container{
		Name:                     NodeContainerName,
		Image:                    spec.Image,
		Command:                  command,
		Env:                      env,
		EnvFrom:                  spec.EnvFrom,
		Resources:                corev1.ResourceRequirements{Limits: limits, Requests: requests},
		VolumeMounts:             mounts,
		TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
		SecurityContext:          secCtx,
	}
	if spec.WorkingDir != "" {
		container.WorkingDir = spec.WorkingDir
	}
	if spec.Checkpoint != nil && strings.TrimSpace(spec.Checkpoint.PreStopCommand) != "" {
		container.Lifecycle = &corev1.Lifecycle{
			PreStop: &corev1.LifecycleHandler{
				Exec: &corev1.ExecAction{
					Command: []string{"/bin/sh", "-c", spec.Checkpoint.PreStopCommand},
				},
			},
		}
	}

	initContainers := renderInitContainers(spec, mounts, env, opts)

	podSpec := corev1.PodSpec{
		RestartPolicy:                 corev1.RestartPolicyNever,
		TerminationGracePeriodSeconds: &grace,
		ImagePullSecrets:              spec.ImagePullSecrets,
		SecurityContext: &corev1.PodSecurityContext{
			SeccompProfile: &corev1.SeccompProfile{
				Type: corev1.SeccompProfileTypeRuntimeDefault,
			},
		},
		InitContainers: initContainers,
		Containers:     []corev1.Container{container},
		Volumes:        volumes,
		Affinity:       affinity(task, r, QueueName(task, opts) != ""),
		NodeSelector:   nodeSelector(spec, opts),
		Tolerations:    tolerations(spec, opts),
	}
	if spec.RuntimeClassName != "" {
		rc := spec.RuntimeClassName
		podSpec.RuntimeClassName = &rc
	}
	saName := opts.ServiceAccountName
	if opts.AllowCustomServiceAccount && spec.ServiceAccountName != "" {
		saName = spec.ServiceAccountName
	}
	if saName != "" {
		podSpec.ServiceAccountName = saName
	} else {
		// Only suppress token automount for the default ServiceAccount; explicit
		// worker ServiceAccounts may rely on IRSA / Workload Identity / API tokens.
		podSpec.AutomountServiceAccountToken = new(false)
	}
	if rdmaOn {
		mode := RDMAModeHostNetwork
		if r.Flavor != nil && r.Flavor.RDMA != nil {
			if r.Flavor.RDMA.Mode != "" {
				mode = r.Flavor.RDMA.Mode
			}
			if podSpec.NodeSelector == nil {
				podSpec.NodeSelector = map[string]string{}
			}
			if _, exists := podSpec.NodeSelector[LabelRDMA]; !exists {
				podSpec.NodeSelector[LabelRDMA] = rdmaLabelTrue
			}
		}
		if mode == RDMAModeHostNetwork && !opts.DisallowHostNetwork {
			podSpec.HostNetwork = true
			podSpec.DNSPolicy = corev1.DNSClusterFirstWithHostNet
		}
	}
	return podSpec
}

func containerCommand(script string) []string {
	return []string{
		"/bin/sh",
		"-c",
		`if command -v bash >/dev/null 2>&1; then exec bash -lc "$0"; fi; exec sh -c "$0"`,
		script,
	}
}

// platformEnv injects reserved platform variables plus overridable defaults
// such as TORCH_NCCL_ASYNC_ERROR_HANDLING=1 so collective communication hangs
// abort cleanly via NCCL's watchdog instead of stalling GPUs indefinitely.
func platformEnv(task *trainjobv1alpha1.TrainTask, r Round, opts Options) []corev1.EnvVar {
	env := []corev1.EnvVar{
		{Name: "TASK_ID", Value: task.Name},
		{Name: "RUN_ID", Value: strconv.Itoa(int(r.RunID))},
		{Name: "RESTART_COUNT", Value: strconv.Itoa(int(r.RestartCount))},
		{Name: "NNODES", Value: strconv.Itoa(int(task.Spec.Workers))},
		{Name: "MASTER_ADDR", Value: MasterAddr(Names(task.Name, r))},
		{Name: "MASTER_PORT", Value: MasterPort(&task.Spec, opts)},
		{
			Name: "NODE_RANK",
			ValueFrom: &corev1.EnvVarSource{
				FieldRef: &corev1.ObjectFieldSelector{
					APIVersion: "v1",
					FieldPath:  "metadata.annotations['batch.kubernetes.io/job-completion-index']",
				},
			},
		},
		{Name: "TORCH_NCCL_ASYNC_ERROR_HANDLING", Value: "1"},
	}
	if task.Spec.Checkpoint != nil && task.Spec.Checkpoint.Dir != "" {
		env = append(env, corev1.EnvVar{Name: "CHECKPOINT_DIR", Value: task.Spec.Checkpoint.Dir})
	}
	return env
}

func workerSecurityContext(opts Options, rdmaOn bool) *corev1.SecurityContext {
	secCtx := &corev1.SecurityContext{
		Privileged: new(false),
	}
	if !opts.RelaxedWorkerSecurity {
		secCtx.AllowPrivilegeEscalation = new(false)
		caps := &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}
		if rdmaOn {
			// Preserve CAP_IPC_LOCK so RDMA memory registration works when dropping other capabilities.
			caps.Add = []corev1.Capability{"IPC_LOCK"}
		}
		secCtx.Capabilities = caps
	}
	return secCtx
}

func effectiveGPUResourceName(r Round, opts Options) corev1.ResourceName {
	if r.Flavor != nil && r.Flavor.GPUResourceName != "" {
		return corev1.ResourceName(r.Flavor.GPUResourceName)
	}
	if opts.GPUResourceName != "" {
		return corev1.ResourceName(opts.GPUResourceName)
	}
	return GPUKey
}

func effectiveTopology(task *trainjobv1alpha1.TrainTask, r Round) (string, bool) {
	if task != nil && task.Spec.Topology != nil {
		if task.Spec.Topology.Required != "" {
			return task.Spec.Topology.Required, true
		}
		if task.Spec.Topology.Preferred != "" {
			return task.Spec.Topology.Preferred, false
		}
	}
	if r.Flavor != nil && r.Flavor.TopologyDomain != "" {
		return r.Flavor.TopologyDomain, false
	}
	return "", false
}

func appendConfigMounts(volumes []corev1.Volume, mounts []corev1.VolumeMount,
	items []trainjobv1alpha1.ConfigMount, prefix string) ([]corev1.Volume, []corev1.VolumeMount) {
	for i, c := range items {
		name := fmt.Sprintf("%s-%d", prefix, i)
		vol := corev1.Volume{Name: name}
		if c.ConfigMapName != "" {
			mode := int32(0o444)
			if c.DefaultMode != nil {
				mode = *c.DefaultMode
			}
			vol.ConfigMap = &corev1.ConfigMapVolumeSource{
				Name:        c.ConfigMapName,
				Items:       c.Items,
				DefaultMode: &mode,
			}
		} else {
			mode := int32(0o400)
			if c.DefaultMode != nil {
				mode = *c.DefaultMode
			}
			vol.Secret = &corev1.SecretVolumeSource{
				SecretName:  c.SecretName,
				Items:       c.Items,
				DefaultMode: &mode,
			}
		}
		volumes = append(volumes, vol)
		mounts = append(mounts, corev1.VolumeMount{
			Name:      name,
			MountPath: c.MountPath,
			ReadOnly:  true,
		})
	}
	return volumes, mounts
}

func appendScratchMounts(volumes []corev1.Volume, mounts []corev1.VolumeMount,
	items []trainjobv1alpha1.ScratchMount, prefix string) ([]corev1.Volume, []corev1.VolumeMount) {
	for i, s := range items {
		name := fmt.Sprintf("%s-%d", prefix, i)
		ed := &corev1.EmptyDirVolumeSource{Medium: s.Medium}
		if s.SizeLimit != nil {
			q := s.SizeLimit.DeepCopy()
			ed.SizeLimit = &q
		}
		volumes = append(volumes, corev1.Volume{
			Name:     name,
			EmptyDir: ed,
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name:      name,
			MountPath: s.MountPath,
		})
	}
	return volumes, mounts
}

func renderInitContainers(spec *trainjobv1alpha1.TrainTaskSpec, mounts []corev1.VolumeMount,
	baseEnv []corev1.EnvVar, opts Options) []corev1.Container {
	if len(spec.InitContainers) == 0 {
		return nil
	}
	initCPU := resource.MustParse("2")
	initMem := resource.MustParse("4Gi")
	out := make([]corev1.Container, 0, len(spec.InitContainers))
	for _, ic := range spec.InitContainers {
		c := corev1.Container{
			Name:         ic.Name,
			Image:        ic.Image,
			Command:      containerCommand(strings.Join(ic.Command, "\n")),
			Env:          mergeEnv(baseEnv, ic.Env),
			EnvFrom:      ic.EnvFrom,
			VolumeMounts: mounts,
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("250m"),
					corev1.ResourceMemory: resource.MustParse("512Mi"),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    initCPU.DeepCopy(),
					corev1.ResourceMemory: initMem.DeepCopy(),
				},
			},
			TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
			SecurityContext:          workerSecurityContext(opts, false),
		}
		if spec.WorkingDir != "" {
			c.WorkingDir = spec.WorkingDir
		}
		out = append(out, c)
	}
	return out
}

func rdmaResource(opts Options) (corev1.ResourceName, resource.Quantity) {
	key := RDMAKey
	if opts.RDMAResourceName != "" {
		key = corev1.ResourceName(opts.RDMAResourceName)
	}
	count := int64(1)
	if opts.RDMAPerWorker > 0 {
		count = int64(opts.RDMAPerWorker)
	}
	return key, *resource.NewQuantity(count, resource.DecimalSI)
}

func sharedMemoryVolume(memory resource.Quantity, ratio float64) corev1.Volume {
	if ratio <= 0 || ratio > 1 {
		ratio = DefaultSharedMemoryRatio
	}
	shm := resource.NewQuantity(int64(float64(memory.Value())*ratio), resource.BinarySI)
	return corev1.Volume{
		Name: SharedMemoryVolumeName,
		EmptyDir: &corev1.EmptyDirVolumeSource{
			Medium:    corev1.StorageMediumMemory,
			SizeLimit: shm,
		},
	}
}

func appendStorage(volumes []corev1.Volume, mounts []corev1.VolumeMount,
	items []trainjobv1alpha1.StorageMount, prefix string) ([]corev1.Volume, []corev1.VolumeMount) {
	for i, s := range items {
		name := fmt.Sprintf("%s-%d", prefix, i)
		volumes = append(volumes, corev1.Volume{
			Name: name,
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: s.ClaimName,
				ReadOnly:  s.ReadOnly,
			},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name:      name,
			MountPath: s.MountPath,
			SubPath:   s.SubPath,
			ReadOnly:  s.ReadOnly,
		})
	}
	return volumes, mounts
}

// mergeEnv lets user variables override non-reserved platform defaults (such as
// TORCH_NCCL_ASYNC_ERROR_HANDLING); reserved and PET_* names are ignored.
func mergeEnv(base, user []corev1.EnvVar) []corev1.EnvVar {
	out := make([]corev1.EnvVar, len(base), len(base)+len(user))
	copy(out, base)
	if len(user) == 0 {
		return out
	}
	indexByName := make(map[string]int, len(out))
	for i := range out {
		indexByName[out[i].Name] = i
	}
	for _, e := range user {
		if naming.IsReservedEnv(e.Name) {
			continue
		}
		if idx, exists := indexByName[e.Name]; exists {
			out[idx] = e
			continue
		}
		indexByName[e.Name] = len(out)
		out = append(out, e)
	}
	return out
}

func nodeSelector(spec *trainjobv1alpha1.TrainTaskSpec, opts Options) map[string]string {
	out := map[string]string{}
	if spec.GPUType != "" {
		out[gpuLabel(opts)] = spec.GPUType
	}
	maps.Copy(out, spec.NodeSelector)
	if len(out) == 0 {
		return nil
	}
	return out
}

func tolerations(spec *trainjobv1alpha1.TrainTaskSpec, opts Options) []corev1.Toleration {
	keys := opts.GPUTolerationKeys
	if len(keys) == 0 {
		keys = []string{"nvidia.com/gpu"}
	}
	out := make([]corev1.Toleration, 0, len(keys)+len(spec.Tolerations))
	for _, k := range keys {
		out = append(out, corev1.Toleration{
			Key:      k,
			Operator: corev1.TolerationOpExists,
			Effect:   corev1.TaintEffectNoSchedule,
		})
	}
	return append(out, spec.Tolerations...)
}

func affinity(task *trainjobv1alpha1.TrainTask, r Round, queueEnabled bool) *corev1.Affinity {
	a := &corev1.Affinity{}
	roundSelector := &metav1.LabelSelector{
		MatchLabels: map[string]string{
			InstanceLabel: task.Name,
			RunIDLabel:    strconv.Itoa(int(r.RunID)),
			RoundLabel:    strconv.Itoa(int(r.Round)),
		},
	}
	if task.Spec.Workers > 1 {
		a.PodAntiAffinity = &corev1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
				LabelSelector: roundSelector.DeepCopy(),
				TopologyKey:   HostnameLabel,
			}},
		}
		// When Kueue is not managing TAS placement, fall back to PodAffinity for co-location.
		if !queueEnabled {
			if topoKey, required := effectiveTopology(task, r); topoKey != "" {
				term := corev1.PodAffinityTerm{
					LabelSelector: roundSelector.DeepCopy(),
					TopologyKey:   topoKey,
				}
				if required {
					a.PodAffinity = &corev1.PodAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{term},
					}
				} else {
					a.PodAffinity = &corev1.PodAffinity{
						PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{
							Weight:          100,
							PodAffinityTerm: term,
						}},
					}
				}
			}
		}
	}

	if len(r.ExcludedNodes) > 0 {
		a.NodeAffinity = &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{
					MatchExpressions: []corev1.NodeSelectorRequirement{{
						Key:      HostnameLabel,
						Operator: corev1.NodeSelectorOpNotIn,
						Values:   r.ExcludedNodes,
					}},
				}},
			},
		}
	}
	if a.PodAntiAffinity == nil && a.PodAffinity == nil && a.NodeAffinity == nil {
		return nil
	}
	return a
}

// TaskNetworkPolicy builds a per-task NetworkPolicy restricting worker ingress
// to peer workers of the same TrainTask and blocking egress to cloud metadata endpoints.
func TaskNetworkPolicy(task *trainjobv1alpha1.TrainTask) *networkingv1.NetworkPolicy {
	name := naming.QualifiedName(task.Name, "netpol")
	selector := map[string]string{
		TaskLabel:      task.Name,
		ManagedByLabel: ManagedByValue,
	}
	return &networkingv1.NetworkPolicy{
		Name:      name,
		Namespace: task.Namespace,
		Labels: map[string]string{
			"app.kubernetes.io/name":      "trainjob",
			"app.kubernetes.io/component": "network-isolation",
			TaskLabel:                     task.Name,
			ManagedByLabel:                ManagedByValue,
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: selector},
			PolicyTypes: []networkingv1.PolicyType{
				networkingv1.PolicyTypeIngress,
				networkingv1.PolicyTypeEgress,
			},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				From: []networkingv1.NetworkPolicyPeer{{
					PodSelector: &metav1.LabelSelector{MatchLabels: selector},
				}},
			}},
			Egress: []networkingv1.NetworkPolicyEgressRule{{
				To: []networkingv1.NetworkPolicyPeer{
					{
						IPBlock: &networkingv1.IPBlock{
							CIDR:   "0.0.0.0/0",
							Except: []string{"169.254.169.254/32"},
						},
					},
					{
						IPBlock: &networkingv1.IPBlock{
							CIDR:   "::/0",
							Except: []string{"fd00:ec2::254/128"},
						},
					},
				},
			}},
		},
	}
}

// TrainJob renders the TrainJob that hands the round to the Trainer controller.
func TrainJob(task *trainjobv1alpha1.TrainTask, r Round, opts Options) *trainerv1alpha1.TrainJob {
	name := Names(task.Name, r)
	numNodes := task.Spec.Workers
	labels := propagatedLabels(task, ObjectLabels(task.Name, r))
	annotations := propagatedAnnotations(task)

	tj := &trainerv1alpha1.TrainJob{
		Name:        name,
		Namespace:   task.Namespace,
		Labels:      labels,
		Annotations: annotations,
		Spec: trainerv1alpha1.TrainJobSpec{
			RuntimeRef: trainerv1alpha1.RuntimeRef{
				Name:     name,
				APIGroup: new(trainerv1alpha1.GroupVersion.Group),
				Kind:     new(trainerv1alpha1.TrainingRuntimeKind),
			},
			Trainer: &trainerv1alpha1.Trainer{
				Image:    new(task.Spec.Image),
				NumNodes: &numNodes,
			},
		},
	}

	if queue := QueueName(task, opts); queue != "" {
		labels[QueueNameLabel] = queue
		tj.Spec.Suspend = new(true)
	} else {
		delete(labels, QueueNameLabel)
	}
	return tj
}

func propagatedLabels(task *trainjobv1alpha1.TrainTask, owned map[string]string) map[string]string {
	out := make(map[string]string, len(owned)+4)
	if task != nil {
		for k, v := range task.Labels {
			if k == QueueNameLabel && strings.TrimSpace(v) == NoQueue {
				continue
			}
			if IsAllowedWorkspaceLabel(k) || IsAllowedKueueLabel(k) {
				out[k] = v
			}
		}
		if task.Spec.InstanceTypeRef != "" {
			out[LabelInstanceType] = task.Spec.InstanceTypeRef
		}
	}
	maps.Copy(out, owned)
	return out
}

func propagatedAnnotations(task *trainjobv1alpha1.TrainTask) map[string]string {
	if task == nil || len(task.Annotations) == 0 {
		return nil
	}
	var out map[string]string
	for k, v := range task.Annotations {
		if IsAllowedKueueAnnotation(k) {
			if out == nil {
				out = map[string]string{}
			}
			out[k] = v
		}
	}
	return out
}

func gpuLabel(opts Options) string {
	if opts.GPULabel == "" {
		return GPULabel
	}
	return opts.GPULabel
}

func parseQuantity(s, fallback string) resource.Quantity {
	if s == "" {
		s = fallback
	}
	q, err := resource.ParseQuantity(s)
	if err != nil {
		q = resource.MustParse(fallback)
	}
	return q
}
