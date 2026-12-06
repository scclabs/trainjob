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
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	trainerv1alpha1 "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/render"
)

func TestCrossNamespaceModelCacheBlockedUnlessAllowlisted(t *testing.T) {
	foreignCache := modelCache("secret-weights", "Ready", "tenant-b-secret-pvc", "weights")
	foreignCache.SetNamespace("tenant-b")

	tk := freshTask("cross-ns-attack", 1, 1)
	tk.Spec.ModelMounts = []trainjobv1alpha1.ModelMountSpec{{
		ModelCache: "secret-weights",
		Namespace:  "tenant-b",
	}}
	r, c := newReconciler(t, tk, foreignCache)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, ConditionModelMountsReady)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "CrossNamespaceModelMountForbidden" {
		t.Fatalf("condition = %+v, want CrossNamespaceModelMountForbidden", cond)
	}
	if len(got.Status.ModelMounts) != 0 {
		t.Fatalf("status.modelMounts leaked foreign claim: %+v", got.Status.ModelMounts)
	}
	var rt trainerv1alpha1.TrainingRuntime
	err := c.Get(context.Background(), types.NamespacedName{
		Namespace: testNamespace, Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 1}),
	}, &rt)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("TrainingRuntime created for forbidden cross-ns cache (%v)", err)
	}

	// Explicitly allowlisting "tenant-b" permits the mount.
	r.AllowedModelNamespaces = []string{"tenant-b"}
	reconcileOnce(t, r, tk.Name)
	got = getTask(t, c, tk.Name)
	cond = meta.FindStatusCondition(got.Status.Conditions, ConditionModelMountsReady)
	if cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("allowlisted cross-ns condition = %+v, want True", cond)
	}
}

func TestModelCacheUnsafeSubPathRejected(t *testing.T) {
	badCache := modelCache("bad-subpath", "Ready", "pvc", "../../etc/shadow")
	tk := freshTask("bad-subpath-task", 1, 1)
	tk.Spec.ModelMounts = []trainjobv1alpha1.ModelMountSpec{{ModelCache: "bad-subpath"}}
	r, c := newReconciler(t, tk, badCache)

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, ConditionModelMountsReady)
	if cond == nil || cond.Reason != "InvalidModelCacheMount" {
		t.Fatalf("condition = %+v, want InvalidModelCacheMount", cond)
	}
}

func TestReportNodeBlockedForUnrelatedClusterNode(t *testing.T) {
	tk := task("tenant-a-job", 1, 0)
	tk.Status.StartedRound = 2
	tk.Status.Workers = []trainjobv1alpha1.WorkerPod{
		{Name: tk.Name + "-node-0-0", WorkerIndex: 0, Node: "gn-tenant-a"},
	}
	tk.Annotations = map[string]string{
		AnnotationAction: "report-node=gn-tenant-b-healthy:attack1",
	}
	tj := &trainerv1alpha1.TrainJob{
		Name: render.Names(tk.Name, render.Round{RunID: 1, Round: 2}), Namespace: tk.Namespace,
	}
	pod := workerPod(tk.Name, 2, "gn-tenant-a")
	r, c := newReconciler(t, tk, tj, pod, gpuNode("gn-tenant-a", 8), gpuNode("gn-tenant-b-healthy", 8))

	reconcileOnce(t, r, tk.Name)

	got := getTask(t, c, tk.Name)
	if len(got.Status.ExcludedNodes) != 0 {
		t.Fatalf("unrelated node was excluded: %v", got.Status.ExcludedNodes)
	}
	if got.Status.NodeFailureCount != 0 {
		t.Fatalf("nodeFailureCount = %d, want 0", got.Status.NodeFailureCount)
	}
	var reports unstructured.UnstructuredList
	reports.SetGroupVersionKind(NodeReportGVK.GroupVersion().WithKind("NodeReportList"))
	if err := c.List(context.Background(), &reports); err != nil {
		t.Fatalf("list nodereports: %v", err)
	}
	if len(reports.Items) != 0 {
		t.Fatalf("NodeReport created for unrelated cluster node: %+v", reports.Items)
	}

	// Reporting the task's own node still works.
	got.Annotations = map[string]string{
		AnnotationAction: "report-node=gn-tenant-a:legit1",
	}
	if err := c.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, tk.Name)
	got = getTask(t, c, tk.Name)
	if len(got.Status.ExcludedNodes) != 1 || got.Status.ExcludedNodes[0] != "gn-tenant-a" {
		t.Fatalf("legit report-node failed: excluded=%v", got.Status.ExcludedNodes)
	}
}

func TestNodeReportsDoNotCollideAcrossNamespaces(t *testing.T) {
	tkA := task("same-name", 1, 0)
	tkA.Namespace = "ns-a"
	tkB := task("same-name", 1, 0)
	tkB.Namespace = "ns-b"

	r, c := newReconciler(t)
	round := render.Round{RunID: 1, Round: 1}
	r.fileSuspectedNodeReport(context.Background(), tkA, round, "gn-1", "trainjob", "NCCL", "err")
	r.fileSuspectedNodeReport(context.Background(), tkB, round, "gn-1", "trainjob", "NCCL", "err")

	var reports unstructured.UnstructuredList
	reports.SetGroupVersionKind(NodeReportGVK.GroupVersion().WithKind("NodeReportList"))
	if err := c.List(context.Background(), &reports); err != nil {
		t.Fatalf("list nodereports: %v", err)
	}
	if len(reports.Items) != 2 {
		t.Fatalf("nodereports count = %d, want 2 distinct reports across namespaces", len(reports.Items))
	}
}

func TestGroupAndSuiteRejectReservedEnvAndTraversalMounts(t *testing.T) {
	s := testScheme(t)
	grp := &trainjobv1alpha1.TrainTaskGroup{
		Spec: trainjobv1alpha1.TrainTaskGroupSpec{
			Template: trainjobv1alpha1.TrainTaskSpec{
				Image:   "busybox:1.36",
				Command: []string{"echo hi"},
			},
			Sweep: &trainjobv1alpha1.TrainSweepSpec{
				EnvKeys: []string{"TASK_ID"},
				Values:  map[string][]string{"TASK_ID": {"override"}},
			},
		},
	}
	grp.Name = "bad-sweep"
	grp.Namespace = testNamespace
	grp.UID = "u1"
	c := fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&trainjobv1alpha1.TrainTaskGroup{}, &trainjobv1alpha1.BenchmarkSuite{}).
		WithObjects(grp).Build()
	gr := &TrainTaskGroupReconciler{Client: c, Scheme: s}
	var grpReq ctrl.Request
	grpReq.Namespace = testNamespace
	grpReq.Name = grp.Name
	if _, err := gr.Reconcile(context.Background(), grpReq); err != nil {
		t.Fatalf("reconcile group: %v", err)
	}
	var gotGrp trainjobv1alpha1.TrainTaskGroup
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNamespace, Name: grp.Name}, &gotGrp); err != nil {
		t.Fatal(err)
	}
	if gotGrp.Status.Phase != trainjobv1alpha1.GroupPhaseFailed {
		t.Fatalf("group phase = %q, want Failed", gotGrp.Status.Phase)
	}

	suite := &trainjobv1alpha1.BenchmarkSuite{
		Spec: trainjobv1alpha1.BenchmarkSuiteSpec{
			Template: trainjobv1alpha1.TrainTaskSpec{
				Image: "busybox:1.36",
				Env:   []corev1.EnvVar{{Name: "PET_NODE_RANK", Value: "0"}},
			},
			WorkerCounts: []int32{1},
		},
	}
	suite.Name = "bad-suite"
	suite.Namespace = testNamespace
	suite.UID = "u2"
	if err := c.Create(context.Background(), suite); err != nil {
		t.Fatal(err)
	}
	sr := &BenchmarkSuiteReconciler{Client: c, Scheme: s}
	var suiteReq ctrl.Request
	suiteReq.Namespace = testNamespace
	suiteReq.Name = suite.Name
	if _, err := sr.Reconcile(context.Background(), suiteReq); err != nil {
		t.Fatalf("reconcile suite: %v", err)
	}
	var gotSuite trainjobv1alpha1.BenchmarkSuite
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: testNamespace, Name: suite.Name}, &gotSuite); err != nil {
		t.Fatal(err)
	}
	if gotSuite.Status.Phase != trainjobv1alpha1.BenchmarkPhaseFailed {
		t.Fatalf("suite phase = %q, want Failed", gotSuite.Status.Phase)
	}
}
