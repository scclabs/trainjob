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
// +kubebuilder:validation:XValidation:rule="has(self.template.image) && size(self.template.image) > 0",message="spec.template.image is required"
type BenchmarkSuiteSpec struct {
	// Template provides the TrainTaskSpec shared by every ladder step.
	// Template.Command defaults to nccl-tests all_reduce_perf when omitted.
	Template TrainTaskSpec `json:"template"`

	// WorkerCounts lists the ordered worker counts to benchmark (e.g. [1, 2, 4]).
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:Minimum=1
	// +kubebuilder:validation:items:Maximum=256
	WorkerCounts []int32 `json:"workerCounts"`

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
