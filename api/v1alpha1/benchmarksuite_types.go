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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// BenchmarkSuitePhase summarizes the progression of a scaling BenchmarkSuite.
type BenchmarkSuitePhase string

const (
	BenchmarkPhasePending   BenchmarkSuitePhase = "Pending"
	BenchmarkPhaseRunning   BenchmarkSuitePhase = "Running"
	BenchmarkPhaseSuspended BenchmarkSuitePhase = "Suspended"
	BenchmarkPhaseSucceeded BenchmarkSuitePhase = "Succeeded"
	BenchmarkPhaseFailed    BenchmarkSuitePhase = "Failed"
)

// BenchmarkMetric holds one parsed metric emitted by a benchmark step.
type BenchmarkMetric struct {
	Name  string `json:"name"`
	Value string `json:"value"`
	Unit  string `json:"unit,omitempty"`
}

// BenchmarkScaleResult captures one worker-count rung in the benchmark ladder.
type BenchmarkScaleResult struct {
	Workers                  int32            `json:"workers"`
	TaskName                 string           `json:"taskName"`
	Phase                    TrainTaskPhase   `json:"phase"`
	Metric                   *BenchmarkMetric `json:"metric,omitempty"`
	ScalingEfficiencyPercent string           `json:"scalingEfficiencyPercent,omitempty"`
}

// BenchmarkSuiteSpec configures a sequential multi-scale cluster benchmark.
type BenchmarkSuiteSpec struct {
	// Image is the container image containing the benchmark binary (e.g. nccl-tests).
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// Command runs on every ladder step; defaults to all_reduce_perf when omitted.
	// +optional
	Command []string `json:"command,omitempty"`

	// WorkerCounts lists the ordered worker counts to benchmark (e.g. [1, 2, 4]).
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:Minimum=1
	// +kubebuilder:validation:items:Maximum=256
	WorkerCounts []int32 `json:"workerCounts"`

	// Resources configures the per-worker compute shape.
	// +kubebuilder:default={}
	Resources WorkerResources `json:"resources,omitempty"`

	// GPUType pins workers to nodes exposing this GPU type label value.
	GPUType string `json:"gpuType,omitempty"`

	// InstanceTypeRef names a cluster-scoped workspace.scclabs.dev/v1alpha1
	// InstanceType flavor for every benchmark worker. Child TrainTasks resolve
	// it natively (the flavor wins for resources and gpuType), so Resources and
	// GPUType may stay empty.
	// +optional
	// +kubebuilder:validation:MaxLength=63
	InstanceTypeRef string `json:"instanceTypeRef,omitempty"`

	// RDMA explicitly overrides automatic RDMA device injection on child TrainTasks.
	// +optional
	RDMA *bool `json:"rdma,omitempty"`

	// QueueName specifies the Kueue LocalQueue admitting each ladder step.
	// +optional
	QueueName string `json:"queueName,omitempty"`

	// SharedStorage mounts shared PVCs into each benchmark worker.
	// +optional
	SharedStorage []StorageMount `json:"sharedStorage,omitempty"`

	// ModelMounts mounts warmed ModelHub caches read-only into each benchmark worker.
	// +optional
	ModelMounts []ModelMountSpec `json:"modelMounts,omitempty"`

	// ImagePullSecrets references secrets in the same namespace for pulling
	// private benchmark images.
	// +optional
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// NodeSelector is merged into each benchmark worker's node selector.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Tolerations are applied to every benchmark worker pod.
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// Env injects extra environment variables into benchmark workers.
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`

	// EnvFrom populates environment variables from ConfigMaps or Secrets.
	// +optional
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`

	// Suspend pauses active benchmark steps.
	// +optional
	Suspend bool `json:"suspend,omitempty"`
}

// BenchmarkSuiteStatus reports ladder progress and parsed scaling measurements.
type BenchmarkSuiteStatus struct {
	Phase              BenchmarkSuitePhase    `json:"phase,omitempty"`
	CurrentWorkers     int32                  `json:"currentWorkers,omitempty"`
	BestMetric         *BenchmarkScaleResult  `json:"bestMetric,omitempty"`
	Results            []BenchmarkScaleResult `json:"results,omitempty"`
	ObservedGeneration int64                  `json:"observedGeneration,omitempty"`
	Conditions         []metav1.Condition     `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=bms
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="CurrentWorkers",type=integer,JSONPath=`.status.currentWorkers`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// BenchmarkSuite is the Schema for the benchmarksuites API.
// It steps through WorkerCounts sequentially and records scaling efficiency.
type BenchmarkSuite struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   BenchmarkSuiteSpec   `json:"spec,omitempty"`
	Status BenchmarkSuiteStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// BenchmarkSuiteList contains a list of BenchmarkSuite.
type BenchmarkSuiteList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []BenchmarkSuite `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(SchemeGroupVersion, &BenchmarkSuite{}, &BenchmarkSuiteList{})
		return nil
	})
}
