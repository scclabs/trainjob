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
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	nhv1alpha1 "github.com/scclabs/trainjob/api/nodehealth/v1alpha1"
)

const (
	testNode1   = "gn-1"
	testNode2   = "gn-2"
	testXidCond = "GPUXidError"
	testRep1    = "rep-1"
	testRep2    = "rep-2"
	testRep3    = "rep-3"
)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := nhv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func makeNode(name string, conds ...corev1.NodeCondition) *corev1.Node {
	all := append([]corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}, conds...)
	return &corev1.Node{
		Name:   name,
		Status: corev1.NodeStatus{Conditions: all},
	}
}

func TestParseConditionRulesStrict(t *testing.T) {
	rules, err := ParseConditionRules([]string{testXidCond, "GPUHealthy=False", "RDMADown=True"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(rules) != 3 || rules[0].UnhealthyStatus != corev1.ConditionTrue || rules[1].UnhealthyStatus != corev1.ConditionFalse {
		t.Fatalf("unexpected rules: %+v", rules)
	}
	if _, err := ParseConditionRules([]string{"GPUHealthy=Nope"}); err == nil {
		t.Fatal("expected error for invalid status")
	}
}

func TestNodeConditionReconcilerQuarantinesWithinBudget(t *testing.T) {
	s := testScheme(t)
	n1 := makeNode(testNode1, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
	n2 := makeNode(testNode2, corev1.NodeCondition{Type: testXidCond, Status: corev1.ConditionTrue})
	n3 := makeNode("gn-3")
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(n1, n2, n3).Build()

	rules, err := ParseConditionRules([]string{testXidCond + "=True"})
	if err != nil {
		t.Fatal(err)
	}
	r := &NodeConditionReconciler{
		Client:              c,
		UnhealthyConditions: rules,
		Budget:              QuarantineBudget{MaxUnhealthyPercent: 5, MinAllowed: 1},
		AutoClearHealthy:    true,
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
		t.Fatal(err)
	}
	var got1 corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &got1); err != nil {
		t.Fatal(err)
	}
	if !HasTaint(&got1, DefaultUnhealthyTaintKey) {
		t.Fatalf("expected %s taint on %s, taints=%+v", DefaultUnhealthyTaintKey, testNode1, got1.Spec.Taints)
	}

	// Second unhealthy node is blocked by the 5% / MinAllowed=1 circuit breaker.
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode2}); err != nil {
		t.Fatal(err)
	}
	var got2 corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode2}, &got2); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&got2, DefaultUnhealthyTaintKey) {
		t.Fatalf("%s should be blocked by quarantine budget, taints=%+v", testNode2, got2.Spec.Taints)
	}

	// When gn-1 recovers and AutoClearHealthy=true, taint is removed.
	got1.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	if err := c.Status().Update(context.Background(), &got1); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testNode1}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &got1); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&got1, DefaultUnhealthyTaintKey) {
		t.Fatalf("expected taint cleared on recovered %s, taints=%+v", testNode1, got1.Spec.Taints)
	}
}

func TestNodeReportAggregationAndDiagnosticClear(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	n1 := makeNode(testNode1)
	n2 := makeNode(testNode2)
	rep1 := &nhv1alpha1.NodeReport{
		Name: testRep1, CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  "ns/task-a",
			Reason:   "NCCLTimeout",
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(n1, n2, rep1).
		Build()

	r := &NodeReportReconciler{
		Client:              c,
		Scheme:              s,
		MinDistinctTasks:    2,
		AggregationWindow:   30 * time.Minute,
		Budget:              QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		DiagnosticNamespace: defaultDiagNamespace,
		DiagnosticImage:     "busybox:1.36",
		DiagnosticCommand:   []string{"echo ok"},
		MinMetricValue:      150,
		LogReader: func(_ context.Context, _, _, _ string) (string, error) {
			return `# Avg bus bandwidth    : 185.50`, nil
		},
		Now: func() time.Time { return now },
	}

	// Single task report stays Pending (does not taint yet).
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep1}); err != nil {
		t.Fatal(err)
	}
	var gotRep nhv1alpha1.NodeReport
	if err := c.Get(context.Background(), types.NamespacedName{Name: testRep1}, &gotRep); err != nil {
		t.Fatal(err)
	}
	if gotRep.Status.Phase != nhv1alpha1.ReportPhasePending || gotRep.Status.DistinctTasks != 1 {
		t.Fatalf("phase=%q distinct=%d, want Pending/1", gotRep.Status.Phase, gotRep.Status.DistinctTasks)
	}

	// Second distinct task triggers suspected taint and diagnostic Job pinned to gn-1.
	rep2 := &nhv1alpha1.NodeReport{
		Name: testRep2, CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode1,
			Severity: nhv1alpha1.SeveritySuspected,
			TaskRef:  "ns/task-b",
			Reason:   "NCCLTimeout",
		},
	}
	if err := c.Create(context.Background(), rep2); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep2}); err != nil {
		t.Fatal(err)
	}
	var gotNode corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if !HasTaint(&gotNode, DefaultSuspectedTaintKey) {
		t.Fatal("expected suspected taint after 2 distinct tasks")
	}

	var diagJob batchv1.Job
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: defaultDiagNamespace, Name: "diag-" + testRep2}, &diagJob); err != nil {
		t.Fatalf("expected diagnostic job: %v", err)
	}
	if diagJob.Spec.Template.Spec.NodeName != testNode1 {
		t.Fatalf("diagnostic job nodeName = %q, want %s", diagJob.Spec.Template.Spec.NodeName, testNode1)
	}

	diagPod := &corev1.Pod{
		Name:      "diag-rep-2-pod",
		Namespace: defaultDiagNamespace,
		Labels:    map[string]string{"job-name": "diag-" + testRep2},
	}
	if err := c.Create(context.Background(), diagPod); err != nil {
		t.Fatal(err)
	}
	diagJob.Status.Succeeded = 1
	if err := c.Status().Update(context.Background(), &diagJob); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep2}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: testRep2}, &gotRep); err != nil {
		t.Fatal(err)
	}
	if gotRep.Status.Phase != nhv1alpha1.ReportPhaseCleared {
		t.Fatalf("phase = %q, want Cleared (msg=%q)", gotRep.Status.Phase, gotRep.Status.Message)
	}
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode1}, &gotNode); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&gotNode, DefaultSuspectedTaintKey) || HasTaint(&gotNode, DefaultUnhealthyTaintKey) {
		t.Fatalf("expected cleared node to have no quarantine taints, got %+v", gotNode.Spec.Taints)
	}
}

func TestNodeReportBelowThresholdEscalates(t *testing.T) {
	s := testScheme(t)
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	n2 := makeNode(testNode2)
	rep3 := &nhv1alpha1.NodeReport{
		Name: testRep3, CreationTimestamp: metav1.NewTime(now),
		Spec: nhv1alpha1.NodeReportSpec{
			NodeName: testNode2,
			Severity: nhv1alpha1.SeverityConfirmed,
			Reason:   "SlowNode",
		},
	}
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&nhv1alpha1.NodeReport{}).
		WithObjects(n2, rep3).
		Build()

	r := &NodeReportReconciler{
		Client:              c,
		Scheme:              s,
		Budget:              QuarantineBudget{MaxUnhealthyPercent: 50, MinAllowed: 1},
		DiagnosticNamespace: defaultDiagNamespace,
		DiagnosticImage:     "busybox:1.36",
		DiagnosticCommand:   []string{"echo ok"},
		MinMetricValue:      150,
		LogReader: func(_ context.Context, _, _, _ string) (string, error) {
			return `# Avg bus bandwidth    : 42.10`, nil
		},
		Now: func() time.Time { return now },
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep3}); err != nil {
		t.Fatal(err)
	}
	var job3 batchv1.Job
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: defaultDiagNamespace, Name: "diag-" + testRep3}, &job3); err != nil {
		t.Fatal(err)
	}
	pod3 := &corev1.Pod{
		Name:      "diag-rep-3-pod",
		Namespace: defaultDiagNamespace,
		Labels:    map[string]string{"job-name": "diag-" + testRep3},
	}
	if err := c.Create(context.Background(), pod3); err != nil {
		t.Fatal(err)
	}
	job3.Status.Succeeded = 1
	if err := c.Status().Update(context.Background(), &job3); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{Name: testRep3}); err != nil {
		t.Fatal(err)
	}
	var gotRep nhv1alpha1.NodeReport
	if err := c.Get(context.Background(), types.NamespacedName{Name: testRep3}, &gotRep); err != nil {
		t.Fatal(err)
	}
	if gotRep.Status.Phase != nhv1alpha1.ReportPhaseConfirmedUnhealthy {
		t.Fatalf("phase = %q, want ConfirmedUnhealthy", gotRep.Status.Phase)
	}
	var got2 corev1.Node
	if err := c.Get(context.Background(), types.NamespacedName{Name: testNode2}, &got2); err != nil {
		t.Fatal(err)
	}
	if HasTaint(&got2, DefaultSuspectedTaintKey) || !HasTaint(&got2, DefaultUnhealthyTaintKey) {
		t.Fatalf("expected %s escalated to permanent unhealthy taint, got %+v", testNode2, got2.Spec.Taints)
	}
}
