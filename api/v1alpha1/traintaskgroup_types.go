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

// TrainSweepStrategy controls how TrainSweepSpec enumerates parameter combinations.
// +kubebuilder:validation:Enum=Grid;Random
type TrainSweepStrategy string

const (
	SweepStrategyGrid   TrainSweepStrategy = "Grid"
	SweepStrategyRandom TrainSweepStrategy = "Random"
)

// TrainTaskGroupPhase summarizes the lifecycle state of a TrainTaskGroup.
type TrainTaskGroupPhase string

const (
	GroupPhasePending   TrainTaskGroupPhase = "Pending"
	GroupPhaseRunning   TrainTaskGroupPhase = "Running"
	GroupPhaseSuspended TrainTaskGroupPhase = "Suspended"
	GroupPhaseSucceeded TrainTaskGroupPhase = "Succeeded"
	GroupPhaseFailed    TrainTaskGroupPhase = "Failed"
)

// TrainSweepSpec expands a template TrainTaskSpec across hyperparameter combinations.
type TrainSweepSpec struct {
	// Strategy controls grid or deterministic random trial selection (default Grid).
	// +kubebuilder:default=Grid
	// +optional
	Strategy TrainSweepStrategy `json:"strategy,omitempty"`

	// EnvKeys lists environment variable names swept across Values.
	// +kubebuilder:validation:MinItems=1
	EnvKeys []string `json:"envKeys"`

	// Values maps each EnvKey to candidate string values.
	Values map[string][]string `json:"values"`

	// MaxTrials caps the number of generated member TrainTasks (default and ceiling 256).
	// +optional
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=256
	MaxTrials *int32 `json:"maxTrials,omitempty"`

	// Seed makes Random strategy expansion deterministic across reconciles.
	// +optional
	Seed int64 `json:"seed,omitempty"`
}

// TrainTaskGroupMember defines one explicit named member task inside a group.
type TrainTaskGroupMember struct {
	// Name suffix for the generated TrainTask.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=48
	Name string `json:"name"`

	// Spec overrides the group's template TrainTaskSpec for this member.
	Spec TrainTaskSpec `json:"spec"`
}

// GroupFailurePolicy controls early-stop behavior when member tasks fail.
type GroupFailurePolicy struct {
	// MaxFailedTasks stops creating new trials and suspends remaining queued
	// trials once failedTasks reaches this threshold.
	// +optional
	// +kubebuilder:validation:Minimum=1
	MaxFailedTasks *int32 `json:"maxFailedTasks,omitempty"`

	// FailFast is shorthand for MaxFailedTasks=1.
	// +optional
	FailFast bool `json:"failFast,omitempty"`
}

// GroupMetricSpec configures metric extraction and ranking across succeeded trials.
type GroupMetricSpec struct {
	// Name filters the structured JSON metric name to extract (empty accepts any).
	// +optional
	// +kubebuilder:validation:MaxLength=128
	Name string `json:"name,omitempty"`

	// Direction controls ranking order: "Maximize" (default) or "Minimize".
	// +optional
	// +kubebuilder:default="Maximize"
	// +kubebuilder:validation:Enum=Maximize;Minimize
	Direction string `json:"direction,omitempty"`
}

// TrialMetricResult records a succeeded member task's extracted metric.
type TrialMetricResult struct {
	// TaskName is the child TrainTask name.
	TaskName string `json:"taskName"`
	// Metric is the parsed measurement.
	Metric BenchmarkMetric `json:"metric"`
}

// TrainTaskGroupSpec defines a batch of member TrainTasks or a hyperparameter sweep.
// +kubebuilder:validation:XValidation:rule="(has(self.members) && size(self.members) > 0) != has(self.sweep)",message="exactly one of spec.members or spec.sweep must be set"
type TrainTaskGroupSpec struct {
	// Template provides default TrainTaskSpec fields shared by members or sweep trials.
	// +optional
	Template TrainTaskSpec `json:"template,omitempty"`

	// Members enumerates explicit child tasks. Mutually exclusive with Sweep.
	// +optional
	// +kubebuilder:validation:MaxItems=256
	Members []TrainTaskGroupMember `json:"members,omitempty"`

	// Sweep expands Template across EnvKeys x Values. Mutually exclusive with Members.
	// +optional
	Sweep *TrainSweepSpec `json:"sweep,omitempty"`

	// MaxParallelism bounds how many member TrainTasks run concurrently.
	// Unset or 0 allows all trials to run at once.
	// +optional
	// +kubebuilder:validation:Minimum=1
	MaxParallelism *int32 `json:"maxParallelism,omitempty"`

	// Suspend pauses active member tasks without deleting the group.
	// +optional
	Suspend bool `json:"suspend,omitempty"`

	// FailurePolicy configures fail-fast or failure-count thresholds.
	// +optional
	FailurePolicy *GroupFailurePolicy `json:"failurePolicy,omitempty"`

	// Metric configures optional metric extraction and top-trial ranking.
	// +optional
	Metric *GroupMetricSpec `json:"metric,omitempty"`
}

// TrainTaskGroupStatus summarizes progress across member TrainTasks.
type TrainTaskGroupStatus struct {
	Phase              TrainTaskGroupPhase `json:"phase,omitempty"`
	TotalTasks         int32               `json:"totalTasks,omitempty"`
	QueuedTasks        int32               `json:"queuedTasks,omitempty"`
	RunningTasks       int32               `json:"runningTasks,omitempty"`
	SucceededTasks     int32               `json:"succeededTasks,omitempty"`
	FailedTasks        int32               `json:"failedTasks,omitempty"`
	BestTrial          *TrialMetricResult  `json:"bestTrial,omitempty"`
	TopTrials          []TrialMetricResult `json:"topTrials,omitempty"`
	ObservedGeneration int64               `json:"observedGeneration,omitempty"`
	Conditions         []metav1.Condition  `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=ttg
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Total",type=integer,JSONPath=`.status.totalTasks`
// +kubebuilder:printcolumn:name="Succeeded",type=integer,JSONPath=`.status.succeededTasks`
// +kubebuilder:printcolumn:name="Failed",type=integer,JSONPath=`.status.failedTasks`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// TrainTaskGroup is the Schema for the traintaskgroups API.
// It fans out named member jobs or hyperparameter sweeps into owned TrainTasks.
type TrainTaskGroup struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   TrainTaskGroupSpec   `json:"spec,omitempty"`
	Status TrainTaskGroupStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// TrainTaskGroupList contains a list of TrainTaskGroup.
type TrainTaskGroupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []TrainTaskGroup `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(SchemeGroupVersion, &TrainTaskGroup{}, &TrainTaskGroupList{})
		return nil
	})
}
