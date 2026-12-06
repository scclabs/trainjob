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

package render

import (
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestWorkerPodSecurityHardening(t *testing.T) {
	tk := task(2, 8)
	pod := WorkerPodSpec(tk, Round{RunID: 1, Round: 1}, Options{DisallowHostNetwork: true})

	if pod.AutomountServiceAccountToken == nil || *pod.AutomountServiceAccountToken {
		t.Fatalf("AutomountServiceAccountToken = %v, want false", pod.AutomountServiceAccountToken)
	}
	if pod.SecurityContext == nil || pod.SecurityContext.SeccompProfile == nil ||
		pod.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("pod SecurityContext = %+v, want RuntimeDefault seccompProfile", pod.SecurityContext)
	}
	if pod.HostNetwork || pod.HostIPC || pod.HostPID {
		t.Fatalf("host namespaces must be disabled when DisallowHostNetwork=true: net=%v ipc=%v pid=%v",
			pod.HostNetwork, pod.HostIPC, pod.HostPID)
	}

	sc := pod.Containers[0].SecurityContext
	if sc == nil {
		t.Fatal("container SecurityContext must not be nil")
	}
	if sc.Privileged == nil || *sc.Privileged {
		t.Fatalf("Privileged = %v, want false", sc.Privileged)
	}
	if sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation {
		t.Fatalf("AllowPrivilegeEscalation = %v, want false", sc.AllowPrivilegeEscalation)
	}
	if sc.Capabilities == nil || !slices.Contains(sc.Capabilities.Drop, corev1.Capability("ALL")) {
		t.Fatalf("Capabilities = %+v, want ALL dropped", sc.Capabilities)
	}
}

func TestKueueAndWorkspaceMetadataSpoofingBlocked(t *testing.T) {
	tk := task(1, 1)
	tk.Labels = map[string]string{
		QueueNameLabel:                          NoQueue,
		"kueue.x-k8s.io/prebuilt-workload-name": "hijack-wl",
		"kueue.x-k8s.io/workload":               "hijack",
		LabelInstanceType:                       "forged-h100",
		testWorkspaceNameLabel:                  "ws-a",
	}
	tk.Annotations = map[string]string{
		"kueue.x-k8s.io/parent-workload": "parent-wl",
		testPriorityClassAnnotation:      "high-prio",
	}

	opts := Options{
		DefaultQueueName:    "enforced-q",
		EnforceDefaultQueue: true,
	}
	tj := TrainJob(tk, Round{RunID: 1, Round: 1}, opts)
	if tj.Labels[QueueNameLabel] != "enforced-q" {
		t.Fatalf("queue-name = %q, want enforced-q when EnforceDefaultQueue=true", tj.Labels[QueueNameLabel])
	}
	if tj.Spec.Suspend == nil || !*tj.Spec.Suspend {
		t.Fatal("TrainJob must remain suspended when default queue is enforced")
	}
	for _, forbidden := range []string{"kueue.x-k8s.io/prebuilt-workload-name", "kueue.x-k8s.io/workload", LabelInstanceType} {
		if _, ok := tj.Labels[forbidden]; ok {
			t.Fatalf("forbidden/spoofed label %q leaked onto TrainJob: %+v", forbidden, tj.Labels)
		}
	}
	if tj.Labels[testWorkspaceNameLabel] != "ws-a" {
		t.Fatalf("allowlisted workspace label lost: %+v", tj.Labels)
	}
	if _, ok := tj.Annotations["kueue.x-k8s.io/parent-workload"]; ok {
		t.Fatalf("forbidden annotation leaked onto TrainJob: %+v", tj.Annotations)
	}
	if tj.Annotations[testPriorityClassAnnotation] != "high-prio" {
		t.Fatalf("allowlisted priority annotation lost: %+v", tj.Annotations)
	}

	// PropagateChildMetadata also enforces the same allowlist.
	meta := &metav1.ObjectMeta{Labels: tk.Labels, Annotations: tk.Annotations}
	childLabels, childAnns := PropagateChildMetadata(meta, map[string]string{"group": "g"})
	if _, ok := childLabels["kueue.x-k8s.io/prebuilt-workload-name"]; ok {
		t.Fatalf("PropagateChildMetadata leaked prebuilt-workload-name: %+v", childLabels)
	}
	if _, ok := childLabels[LabelInstanceType]; ok {
		t.Fatalf("PropagateChildMetadata leaked forged instance-type label: %+v", childLabels)
	}
	if _, ok := childAnns["kueue.x-k8s.io/parent-workload"]; ok {
		t.Fatalf("PropagateChildMetadata leaked parent-workload annotation: %+v", childAnns)
	}
}
