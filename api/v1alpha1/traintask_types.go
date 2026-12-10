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

package v1alpha1

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// TrainTaskPhase is the lifecycle phase of a TrainTask:
// Queued, Starting, Running, Recovering, Succeeded, Failed, Stopped, Interrupted.
type TrainTaskPhase string

const (
	// PhaseQueued means the task is waiting for resources (排队中).
	PhaseQueued TrainTaskPhase = "Queued"
	// PhaseStarting means resources are allocated and workers are being created (启动中).
	PhaseStarting TrainTaskPhase = "Starting"
	// PhaseRunning means all workers execute the startup command (运行中).
	PhaseRunning TrainTaskPhase = "Running"
	// PhaseRecovering means the current round ended and the operator is preparing the next one (恢复中).
	PhaseRecovering TrainTaskPhase = "Recovering"
	// PhaseSucceeded means every worker exited with code 0 (成功).
	PhaseSucceeded TrainTaskPhase = "Succeeded"
	// PhaseFailed means the task will not be restarted, or max runtime was reached (失败).
	PhaseFailed TrainTaskPhase = "Failed"
	// PhaseStopped means the user stopped the task (已停止).
	PhaseStopped TrainTaskPhase = "Stopped"
	// PhaseInterrupted means the task was preempted or queue-timed-out and will not restart (已中断).
	PhaseInterrupted TrainTaskPhase = "Interrupted"
)

// End reasons recorded on a run segment and in status.message.
const (
	ReasonSucceeded             = "Succeeded"
	ReasonExitCode              = "ExitCode"
	ReasonPreempted             = "Preempted"
	ReasonNodeFailure           = "NodeFailure"
	ReasonStartupCheckFailed    = "StartupCheckFailed"
	ReasonMaxRuntimeExceeded    = "MaxRuntimeExceeded"
	ReasonRestartsExhausted     = "RestartsExhausted"
	ReasonPreemptionsExhausted  = "PreemptionsExhausted"
	ReasonNodeFailuresExhausted = "NodeFailuresExhausted"
	ReasonQueueTimeout          = "QueueTimeout"
	ReasonUserStopped           = "UserStopped"
	ReasonStallDetected         = "StallDetected"
)

// Starting steps shown next to the Starting phase.
const (
	StepAllocatingResources = "AllocatingResources"
	StepPullingImage        = "PullingImage"
	StepMountingStorage     = "MountingStorage"
	StepStartingContainers  = "StartingContainers"
)

// WorkerResources describes the per-worker compute shape.
type WorkerResources struct {
	// GPUsPerWorker is the number of GPUs attached to every worker.
	// +optional
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	GPUsPerWorker int32 `json:"gpusPerWorker"`

	// CPU is the CPU request/limit per worker, e.g. "16".
	// +kubebuilder:default="8"
	CPU string `json:"cpu,omitempty"`

	// Memory is the memory request/limit per worker, e.g. "64Gi".
	// +kubebuilder:default="32Gi"
	Memory string `json:"memory,omitempty"`
}

// ModelMountSpec references a warmed ModelHub cache to mount read-only.
// +kubebuilder:validation:XValidation:rule="!has(self.mountPath) || (self.mountPath != '/' && self.mountPath != '/dev/shm' && !self.mountPath.startsWith('/dev/shm/') && !self.mountPath.contains('..'))",message="mountPath must be non-root, non-/dev/shm without '..'"
type ModelMountSpec struct {
	// ModelCache is the ModelCache name to mount.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	ModelCache string `json:"modelCache"`

	// MountPath is where the cache is mounted; defaults to /models/<modelCache>.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^/[^ ]*$`
	MountPath string `json:"mountPath,omitempty"`

	// Namespace of the ModelCache; defaults to the TrainTask namespace.
	// +optional
	// +kubebuilder:validation:MaxLength=63
	Namespace string `json:"namespace,omitempty"`
}

// ResolvedModelMount records the mount coordinates a ModelCache resolved to.
type ResolvedModelMount struct {
	ModelCache string `json:"modelCache"`
	ClaimName  string `json:"claimName"`
	MountPath  string `json:"mountPath"`
	SubPath    string `json:"subPath,omitempty"`
}

// StorageMount mounts a PVC into every worker.
// +kubebuilder:validation:XValidation:rule="self.mountPath != '/' && self.mountPath != '/dev/shm' && !self.mountPath.startsWith('/dev/shm/') && !self.mountPath.contains('..')",message="mountPath must be non-root, non-/dev/shm without '..'"
// +kubebuilder:validation:XValidation:rule="!has(self.subPath) || (!self.subPath.startsWith('/') && !self.subPath.contains('..'))",message="subPath must be relative without '..'"
type StorageMount struct {
	// ClaimName is the PVC to mount.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	ClaimName string `json:"claimName"`

	// MountPath must be an absolute path.
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^/[^ ]*$`
	MountPath string `json:"mountPath"`

	// ReadOnly mounts the volume read-only.
	// +kubebuilder:default=false
	ReadOnly bool `json:"readOnly,omitempty"`

	// SubPath is an optional sub-directory of the volume.
	// +kubebuilder:validation:MaxLength=512
	SubPath string `json:"subPath,omitempty"`
}

// TopologySpec controls rack/block/switch-level co-location for multi-worker jobs.
// +kubebuilder:validation:XValidation:rule="!(has(self.required) && size(self.required) > 0 && has(self.preferred) && size(self.preferred) > 0)",message="spec.topology.required and spec.topology.preferred are mutually exclusive"
type TopologySpec struct {
	// Required enforces strict placement within a single topology domain label,
	// e.g. "topology.kubernetes.io/zone" or "cloud.provider.com/topology-block".
	// +optional
	// +kubebuilder:validation:MaxLength=253
	Required string `json:"required,omitempty"`

	// Preferred expresses a soft preference for co-location within a topology domain.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	Preferred string `json:"preferred,omitempty"`
}

// StallDetectionSpec configures active hang detection while a TrainTask is Running.
type StallDetectionSpec struct {
	// Enabled turns on active hang detection while the task is Running.
	// +optional
	Enabled bool `json:"enabled,omitempty"`

	// LogInactivitySeconds triggers recovery when workers produce no log output
	// for this duration (minimum 60s, default 1800s).
	// +optional
	// +kubebuilder:default=1800
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=86400
	LogInactivitySeconds int64 `json:"logInactivitySeconds,omitempty"`

	// Action controls how a confirmed stall is handled: "Restart" (default) or "Fail".
	// +optional
	// +kubebuilder:default="Restart"
	// +kubebuilder:validation:Enum=Restart;Fail
	Action string `json:"action,omitempty"`
}

// CheckpointSpec coordinates graceful checkpoint flushing on preemption or stop.
// +kubebuilder:validation:XValidation:rule="self.dir != '/' && self.dir != '/dev/shm' && !self.dir.startsWith('/dev/shm/') && !self.dir.contains('..')",message="checkpoint.dir must be non-root, non-/dev/shm without '..'"
type CheckpointSpec struct {
	// Dir is the checkpoint directory inside the container (must fall under a
	// writable sharedStorage mountPath). Injected as CHECKPOINT_DIR env var.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^/[^ ]*$`
	Dir string `json:"dir"`

	// PreStopCommand is an optional shell command executed by kubelet's preStop
	// lifecycle hook before SIGTERM.
	// +optional
	// +kubebuilder:validation:MaxLength=512
	PreStopCommand string `json:"preStopCommand,omitempty"`
}

// ConfigMount mounts a ConfigMap or Secret as read-only files in every worker.
// +kubebuilder:validation:XValidation:rule="(has(self.configMapName) && size(self.configMapName) > 0) != (has(self.secretName) && size(self.secretName) > 0)",message="exactly one of configMapName or secretName must be set"
// +kubebuilder:validation:XValidation:rule="self.mountPath != '/' && self.mountPath != '/dev/shm' && !self.mountPath.startsWith('/dev/shm/') && !self.mountPath.contains('..')",message="mountPath must be non-root, non-/dev/shm without '..'"
type ConfigMount struct {
	// ConfigMapName references a ConfigMap in the same namespace.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	ConfigMapName string `json:"configMapName,omitempty"`

	// SecretName references a Secret in the same namespace (mounted read-only, default mode 0400).
	// +optional
	// +kubebuilder:validation:MaxLength=253
	SecretName string `json:"secretName,omitempty"`

	// MountPath must be an absolute path.
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^/[^ ]*$`
	MountPath string `json:"mountPath"`

	// Items optionally projects specific keys to relative paths.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	Items []corev1.KeyToPath `json:"items,omitempty"`

	// DefaultMode sets file permissions (0-0777). Defaults to 0400 for Secrets and 0444 for ConfigMaps.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=511
	DefaultMode *int32 `json:"defaultMode,omitempty"`
}

// ScratchMount mounts a per-pod EmptyDir volume for local ephemeral data.
// +kubebuilder:validation:XValidation:rule="self.mountPath != '/' && self.mountPath != '/dev/shm' && !self.mountPath.startsWith('/dev/shm/') && !self.mountPath.contains('..')",message="mountPath must be non-root, non-/dev/shm without '..'"
type ScratchMount struct {
	// MountPath must be an absolute path.
	// +kubebuilder:validation:MaxLength=512
	// +kubebuilder:validation:Pattern=`^/[^ ]*$`
	MountPath string `json:"mountPath"`

	// Medium selects "" (node disk/NVMe) or "Memory".
	// +optional
	// +kubebuilder:validation:Enum="";Memory
	Medium corev1.StorageMedium `json:"medium,omitempty"`

	// SizeLimit optionally caps the scratch volume size.
	// +optional
	SizeLimit *resource.Quantity `json:"sizeLimit,omitempty"`
}

// InitContainerSpec defines a restricted pre-start container that shares the worker's volumes.
type InitContainerSpec struct {
	// Name identifies the init container within the pod.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// Image is the container image for the init container.
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// Command is the startup command lines executed via the image's POSIX shell.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Command []string `json:"command"`

	// Env injects extra environment variables into the init container.
	// +optional
	// +kubebuilder:validation:MaxItems=64
	Env []corev1.EnvVar `json:"env,omitempty"`

	// EnvFrom populates environment variables from ConfigMaps or Secrets.
	// +optional
	// +kubebuilder:validation:MaxItems=16
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`
}

// NotificationSecretKeyRef points to a Secret key in the same namespace storing a webhook URL.
type NotificationSecretKeyRef struct {
	// Name is the Secret name in the same namespace.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// Key is the key inside the Secret containing the webhook URL.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Key string `json:"key"`
}

// NotificationSpec configures per-task lifecycle webhook notifications.
type NotificationSpec struct {
	// WebhookSecretRef references a Secret key in the same namespace holding the webhook URL.
	WebhookSecretRef NotificationSecretKeyRef `json:"webhookSecretRef"`

	// Events filters which lifecycle events trigger notifications. Empty defaults to
	// Succeeded, Failed, Interrupted, NodeFailure, and StallDetected.
	// +optional
	// +kubebuilder:validation:MaxItems=16
	Events []string `json:"events,omitempty"`
}

// FaultTolerance captures the automatic restart configuration.
type FaultTolerance struct {
	// AutoRestart restarts the task after process failures, startup check failures
	// and node failures.
	// +kubebuilder:default=true
	AutoRestart bool `json:"autoRestart,omitempty"`

	// MaxRestarts bounds failure-class automatic restarts (0-100, default 10).
	// Preemptions do not consume this budget.
	// +kubebuilder:default=10
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	MaxRestarts int32 `json:"maxRestarts,omitempty"`

	// MaxPreemptions is the platform-side re-queue budget consumed by preemptions
	// (default 40).
	// +optional
	// +kubebuilder:default=40
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000
	MaxPreemptions *int32 `json:"maxPreemptions,omitempty"`

	// MaxNodeFailures is the infrastructure node-failure restart budget
	// (default 20). Node failures do not consume the user restart budget.
	// +optional
	// +kubebuilder:default=20
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000
	MaxNodeFailures *int32 `json:"maxNodeFailures,omitempty"`

	// QueueTimeoutSeconds bounds a single wait in the queue (default 24h).
	// +kubebuilder:default=86400
	// +kubebuilder:validation:Minimum=60
	QueueTimeoutSeconds int64 `json:"queueTimeoutSeconds,omitempty"`

	// MaxRuntimeSeconds bounds the accumulated metered time of one run
	// (1-720 hours, default 168h).
	// +kubebuilder:default=604800
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=2592000
	MaxRuntimeSeconds int64 `json:"maxRuntimeSeconds,omitempty"`

	// StallDetection configures active hang detection while the task is Running.
	// +optional
	StallDetection *StallDetectionSpec `json:"stallDetection,omitempty"`
}

// TrainTaskSpec defines the desired state of TrainTask.
type TrainTaskSpec struct {
	// Description is a free-form note, at most 200 characters.
	// +kubebuilder:validation:MaxLength=200
	Description string `json:"description,omitempty"`

	// Image is the training container image (required on TrainTask; optional on
	// templates when overridden by members).
	// +optional
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image,omitempty"`

	// Command is the startup command. The lines are joined and run by the
	// image's POSIX shell (`/bin/sh -c`), which re-executes it under `bash -lc`
	// when the image provides bash. Exit code 0 means success, anything else
	// means failure. Required on TrainTask; defaults to all_reduce_perf when
	// omitted in BenchmarkSuite.spec.template.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	Command []string `json:"command,omitempty"`

	// Workers is the number of workers (>= 1). All workers are scheduled as a gang.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=256
	Workers int32 `json:"workers,omitempty"`

	// Resources is the per-worker compute shape.
	// +kubebuilder:default={}
	Resources WorkerResources `json:"resources,omitempty"`

	// GPUType pins workers to nodes exposing this GPU type, matched against the
	// type label configured with --gpu-node-label (e.g. a100, h100).
	GPUType string `json:"gpuType,omitempty"`

	// InstanceTypeRef names a cluster-scoped workspace.scclabs.dev/v1alpha1
	// InstanceType flavor. The operator resolves it in memory without mutating
	// spec, and records the resolved flavor and effective shape in status.
	// +optional
	// +kubebuilder:validation:MaxLength=63
	InstanceTypeRef string `json:"instanceTypeRef,omitempty"`

	// WorkingDir sets the container's working directory.
	// +kubebuilder:validation:MaxLength=512
	WorkingDir string `json:"workingDir,omitempty"`

	// ImagePullSecrets references secrets in the same namespace for pulling
	// private training images.
	// +kubebuilder:validation:MaxItems=16
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// NodeSelector is merged into the worker node selector.
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Tolerations are applied to every worker pod.
	// +kubebuilder:validation:MaxItems=32
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// Env is injected into every worker pod as-is, including credentials, so do
	// not place plaintext secrets in this user-readable field.
	// +kubebuilder:validation:MaxItems=256
	Env []corev1.EnvVar `json:"env,omitempty"`

	// EnvFrom populates environment variables from ConfigMaps or Secrets.
	// +kubebuilder:validation:MaxItems=64
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`

	// SharedStorage mounts PVCs into every worker (read-write or read-only).
	// +kubebuilder:validation:MaxItems=32
	SharedStorage []StorageMount `json:"sharedStorage,omitempty"`

	// ModelMounts mounts warmed ModelHub caches read-only into every worker.
	// +optional
	// +kubebuilder:validation:MaxItems=32
	ModelMounts []ModelMountSpec `json:"modelMounts,omitempty"`

	// ConfigMounts mounts ConfigMaps or Secrets as read-only files into every worker.
	// +optional
	// +kubebuilder:validation:MaxItems=32
	ConfigMounts []ConfigMount `json:"configMounts,omitempty"`

	// ScratchMounts mounts per-pod EmptyDir volumes for local ephemeral data.
	// +optional
	// +kubebuilder:validation:MaxItems=8
	ScratchMounts []ScratchMount `json:"scratchMounts,omitempty"`

	// InitContainers defines restricted pre-start containers sharing the worker's volumes.
	// +optional
	// +kubebuilder:validation:MaxItems=4
	InitContainers []InitContainerSpec `json:"initContainers,omitempty"`

	// Topology configures rack/block/switch-level co-location for multi-worker jobs.
	// +optional
	Topology *TopologySpec `json:"topology,omitempty"`

	// Checkpoint configures CHECKPOINT_DIR injection and optional preStop flushing.
	// +optional
	Checkpoint *CheckpointSpec `json:"checkpoint,omitempty"`

	// ServiceAccountName overrides the worker pod ServiceAccount (requires operator opt-in).
	// +optional
	// +kubebuilder:validation:MaxLength=253
	ServiceAccountName string `json:"serviceAccountName,omitempty"`

	// RuntimeClassName sets the Kubernetes RuntimeClass for worker pods.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	RuntimeClassName string `json:"runtimeClassName,omitempty"`

	// Notifications configures per-task lifecycle webhook notifications.
	// +optional
	Notifications *NotificationSpec `json:"notifications,omitempty"`

	// RDMA controls whether workers request hostNetwork and an RDMA device.
	// Nil defaults to auto (enabled when workers > 1 and gpusPerWorker >= 8).
	// +optional
	RDMA *bool `json:"rdma,omitempty"`

	// MasterPort overrides the rendezvous port injected as MASTER_PORT (default 29500).
	// +optional
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=65535
	MasterPort *int32 `json:"masterPort,omitempty"`

	// TerminationGracePeriodSeconds sets the pod graceful shutdown window
	// (default 30s) so training processes can flush checkpoints on preemption or stop.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3600
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`

	// TTLSecondsAfterFinished cleans up finished round resources (TrainJob,
	// TrainingRuntime, JobSet, Pods) this many seconds after CompletionTime
	// while keeping the TrainTask status.
	// +optional
	// +kubebuilder:validation:Minimum=0
	TTLSecondsAfterFinished *int32 `json:"ttlSecondsAfterFinished,omitempty"`

	// FaultTolerance configures automatic restarts and runtime limits.
	// +kubebuilder:default={}
	FaultTolerance FaultTolerance `json:"faultTolerance,omitempty"`

	// RunID is the user-facing run identifier. It starts at 1, stays unchanged
	// across automatic restarts and continue operations, and increments on re-run.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	RunID int32 `json:"runID,omitempty"`

	// Suspend stops the underlying TrainJob and releases workers without deleting
	// the task; clearing Suspend resumes execution under the same RunID.
	Suspend bool `json:"suspend,omitempty"`
}

// RunSegment is one metered run segment: from the moment every worker is running
// to the moment the round ends.
type RunSegment struct {
	RunID          int32        `json:"runID"`
	Round          int32        `json:"round"`
	StartedAt      *metav1.Time `json:"startedAt,omitempty"`
	EndedAt        *metav1.Time `json:"endedAt,omitempty"`
	EndReason      string       `json:"endReason,omitempty"`
	MeteredSeconds int64        `json:"meteredSeconds"`
	Workers        int32        `json:"workers,omitempty"`
	GPUsPerWorker  int32        `json:"gpusPerWorker,omitempty"`
}

// WorkerPod reports one worker's placement.
type WorkerPod struct {
	Name        string `json:"name"`
	WorkerIndex int32  `json:"workerIndex,omitempty"`
	Node        string `json:"node,omitempty"`
	Phase       string `json:"phase,omitempty"`
	Ready       bool   `json:"ready,omitempty"`
}

// TrainTaskStatus defines the observed state of TrainTask.
type TrainTaskStatus struct {
	Phase                     TrainTaskPhase       `json:"phase,omitempty"`
	Message                   string               `json:"message,omitempty"`
	Reason                    string               `json:"reason,omitempty"`
	StartingStep              string               `json:"startingStep,omitempty"`
	RunID                     int32                `json:"runID,omitempty"`
	Round                     int32                `json:"round,omitempty"`
	StartedRound              int32                `json:"startedRound,omitempty"`
	RestartCount              int32                `json:"restartCount,omitempty"`
	PreemptionCount           int32                `json:"preemptionCount,omitempty"`
	NodeFailureCount          int32                `json:"nodeFailureCount,omitempty"`
	MaxRestarts               int32                `json:"maxRestarts,omitempty"`
	MaxPreemptions            int32                `json:"maxPreemptions,omitempty"`
	MaxNodeFailures           int32                `json:"maxNodeFailures,omitempty"`
	LastFailureSummary        string               `json:"lastFailureSummary,omitempty"`
	ExcludedNodes             []string             `json:"excludedNodes,omitempty"`
	AppliedAction             string               `json:"appliedAction,omitempty"`
	QueuedSince               *metav1.Time         `json:"queuedSince,omitempty"`
	StartingSince             *metav1.Time         `json:"startingSince,omitempty"`
	NextRoundAfter            *metav1.Time         `json:"nextRoundAfter,omitempty"`
	SegmentStartedAt          *metav1.Time         `json:"segmentStartedAt,omitempty"`
	MeteredSeconds            int64                `json:"meteredSeconds,omitempty"`
	MeteredGPUSeconds         int64                `json:"meteredGPUSeconds,omitempty"`
	ArchivedMeteredSeconds    int64                `json:"archivedMeteredSeconds,omitempty"`
	ArchivedMeteredGPUSeconds int64                `json:"archivedMeteredGPUSeconds,omitempty"`
	Segments                  []RunSegment         `json:"segments,omitempty"`
	Workers                   []WorkerPod          `json:"workers,omitempty"`
	StartedAt                 *metav1.Time         `json:"startedAt,omitempty"`
	CompletionTime            *metav1.Time         `json:"completionTime,omitempty"`
	ObservedGeneration        int64                `json:"observedGeneration,omitempty"`
	InstanceType              string               `json:"instanceType,omitempty"`
	Resources                 *WorkerResources     `json:"resources,omitempty"`
	GPUType                   string               `json:"gpuType,omitempty"`
	ModelMounts               []ResolvedModelMount `json:"modelMounts,omitempty"`
	Conditions                []metav1.Condition   `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Workers",type=integer,JSONPath=`.spec.workers`
// +kubebuilder:printcolumn:name="GPU/Worker",type=integer,JSONPath=`.status.resources.gpusPerWorker`
// +kubebuilder:printcolumn:name="Restarts",type=string,JSONPath=`.status.restartCount`
// +kubebuilder:printcolumn:name="Preemptions",type=string,JSONPath=`.status.preemptionCount`
// +kubebuilder:printcolumn:name="NodeFailures",type=string,JSONPath=`.status.nodeFailureCount`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// TrainTask is the Schema for the traintasks API.
// It wraps a Kubeflow Trainer v2 TrainJob with queueing, automatic restart,
// node exclusion and per-run-segment metering.
type TrainTask struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:XValidation:rule="has(self.image) && size(self.image) > 0",message="spec.image is required"
	// +kubebuilder:validation:XValidation:rule="has(self.command) && size(self.command) > 0",message="spec.command is required"
	// +kubebuilder:validation:XValidation:rule="self.runID >= oldSelf.runID",message="spec.runID cannot decrease"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (self.image == oldSelf.image && self.command == oldSelf.command && self.workers == oldSelf.workers && self.resources == oldSelf.resources)",message="image, command, workers, and resources can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.gpuType) == has(oldSelf.gpuType) && (!has(self.gpuType) || self.gpuType == oldSelf.gpuType) && has(self.instanceTypeRef) == has(oldSelf.instanceTypeRef) && (!has(self.instanceTypeRef) || self.instanceTypeRef == oldSelf.instanceTypeRef) && has(self.workingDir) == has(oldSelf.workingDir) && (!has(self.workingDir) || self.workingDir == oldSelf.workingDir) && has(self.masterPort) == has(oldSelf.masterPort) && (!has(self.masterPort) || self.masterPort == oldSelf.masterPort) && has(self.rdma) == has(oldSelf.rdma) && (!has(self.rdma) || self.rdma == oldSelf.rdma))",message="gpuType, instanceTypeRef, workingDir, masterPort, and rdma can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.modelMounts) == has(oldSelf.modelMounts) && (!has(self.modelMounts) || self.modelMounts == oldSelf.modelMounts) && has(self.sharedStorage) == has(oldSelf.sharedStorage) && (!has(self.sharedStorage) || self.sharedStorage == oldSelf.sharedStorage) && has(self.imagePullSecrets) == has(oldSelf.imagePullSecrets) && (!has(self.imagePullSecrets) || self.imagePullSecrets == oldSelf.imagePullSecrets))",message="modelMounts, sharedStorage, and imagePullSecrets can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.nodeSelector) == has(oldSelf.nodeSelector) && (!has(self.nodeSelector) || self.nodeSelector == oldSelf.nodeSelector) && has(self.tolerations) == has(oldSelf.tolerations) && (!has(self.tolerations) || self.tolerations == oldSelf.tolerations))",message="nodeSelector and tolerations can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.env) == has(oldSelf.env) && (!has(self.env) || self.env == oldSelf.env) && has(self.envFrom) == has(oldSelf.envFrom) && (!has(self.envFrom) || self.envFrom == oldSelf.envFrom))",message="env and envFrom can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.configMounts) == has(oldSelf.configMounts) && (!has(self.configMounts) || self.configMounts == oldSelf.configMounts) && has(self.scratchMounts) == has(oldSelf.scratchMounts) && (!has(self.scratchMounts) || self.scratchMounts == oldSelf.scratchMounts))",message="configMounts and scratchMounts can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.initContainers) == has(oldSelf.initContainers) && (!has(self.initContainers) || self.initContainers == oldSelf.initContainers) && has(self.topology) == has(oldSelf.topology) && (!has(self.topology) || self.topology == oldSelf.topology))",message="initContainers and topology can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="self.runID != oldSelf.runID || (has(self.checkpoint) == has(oldSelf.checkpoint) && (!has(self.checkpoint) || self.checkpoint == oldSelf.checkpoint) && has(self.serviceAccountName) == has(oldSelf.serviceAccountName) && (!has(self.serviceAccountName) || self.serviceAccountName == oldSelf.serviceAccountName) && has(self.runtimeClassName) == has(oldSelf.runtimeClassName) && (!has(self.runtimeClassName) || self.runtimeClassName == oldSelf.runtimeClassName))",message="checkpoint, serviceAccountName, and runtimeClassName can only change with a re-run (increment spec.runID)"
	// +kubebuilder:validation:XValidation:rule="!has(self.env) || self.env.all(e, !(e.name in ['TASK_ID','RUN_ID','RESTART_COUNT','NNODES','NODE_RANK','MASTER_ADDR','MASTER_PORT','CHECKPOINT_DIR']) && !e.name.startsWith('PET_'))",message="spec.env cannot override reserved platform variables or PET_* variables"
	// +kubebuilder:validation:XValidation:rule="!has(self.envFrom) || self.envFrom.all(s, has(s.configMapRef) != has(s.secretRef))",message="each spec.envFrom entry must set exactly one of configMapRef or secretRef"
	// +kubebuilder:validation:XValidation:rule="!has(self.workingDir) || self.workingDir == '' || (self.workingDir.startsWith('/') && !self.workingDir.contains('..'))",message="spec.workingDir must be an absolute path without '..'"
	// +kubebuilder:validation:XValidation:rule="!has(self.instanceTypeRef) || self.instanceTypeRef == '' || (!self.instanceTypeRef.contains('/') && !self.instanceTypeRef.contains('..'))",message="spec.instanceTypeRef must be a valid resource name"
	Spec   TrainTaskSpec   `json:"spec,omitempty"`
	Status TrainTaskStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// TrainTaskList contains a list of TrainTask.
type TrainTaskList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []TrainTask `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(SchemeGroupVersion, &TrainTask{}, &TrainTaskList{})
		return nil
	})
}

// IsTerminal reports whether the phase is final.
func (p TrainTaskPhase) IsTerminal() bool {
	switch p {
	case PhaseSucceeded, PhaseFailed, PhaseStopped, PhaseInterrupted:
		return true
	}
	return false
}

// EffectiveMaxRestarts returns the failure-class budget, honouring AutoRestart.
func (s *TrainTaskSpec) EffectiveMaxRestarts() int32 {
	if !s.FaultTolerance.AutoRestart {
		return 0
	}
	return s.FaultTolerance.MaxRestarts
}

// EffectiveMaxPreemptions returns the preemption budget, honouring AutoRestart.
func (s *TrainTaskSpec) EffectiveMaxPreemptions() int32 {
	if !s.FaultTolerance.AutoRestart {
		return 0
	}
	if s.FaultTolerance.MaxPreemptions == nil {
		return 40
	}
	return *s.FaultTolerance.MaxPreemptions
}

// EffectiveMaxNodeFailures returns the node-failure budget, honouring AutoRestart.
func (s *TrainTaskSpec) EffectiveMaxNodeFailures() int32 {
	if !s.FaultTolerance.AutoRestart {
		return 0
	}
	if s.FaultTolerance.MaxNodeFailures == nil {
		return 20
	}
	return *s.FaultTolerance.MaxNodeFailures
}

// WantsRunning reports whether the task should currently hold resources.
func (s *TrainTaskSpec) WantsRunning() bool {
	return !s.Suspend
}

// LiveMeteredTotals computes total metered seconds and GPU-seconds at time now,
// dynamically including any open running segment without requiring periodic
// status writes to etcd.
func (st *TrainTaskStatus) LiveMeteredTotals(now time.Time) (int64, int64) {
	if len(st.Segments) == 0 && st.ArchivedMeteredSeconds == 0 && st.ArchivedMeteredGPUSeconds == 0 {
		return st.MeteredSeconds, st.MeteredGPUSeconds
	}
	seconds := st.ArchivedMeteredSeconds
	gpuSeconds := st.ArchivedMeteredGPUSeconds
	for i := range st.Segments {
		seg := &st.Segments[i]
		sec := seg.MeteredSeconds
		if seg.EndedAt == nil && st.SegmentStartedAt != nil && !now.IsZero() {
			sec = max(int64(now.Sub(st.SegmentStartedAt.Time).Seconds()), 0)
		}
		seconds += sec
		gpuSeconds += sec * int64(seg.Workers) * int64(seg.GPUsPerWorker)
	}
	return seconds, gpuSeconds
}
