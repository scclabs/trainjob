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

package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/controller"
)

func TestCLIListAndAction(t *testing.T) {
	scheme := runtime.NewScheme()
	_ = trainjobv1alpha1.AddToScheme(scheme)

	task := &trainjobv1alpha1.TrainTask{
		Name:      "hello",
		Namespace: "ml",
		Spec:      trainjobv1alpha1.TrainTaskSpec{Image: "busybox", Command: []string{"echo"}, Workers: 2, RunID: 1},
		Status:    trainjobv1alpha1.TrainTaskStatus{Phase: trainjobv1alpha1.PhaseRunning, Round: 1, MeteredSeconds: 30},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(task).Build()

	var out bytes.Buffer
	if err := cmdList(context.Background(), c, "ml", &out, time.Now()); err != nil {
		t.Fatalf("cmdList failed: %v", err)
	}
	if !strings.Contains(out.String(), "hello") || !strings.Contains(out.String(), "Running") {
		t.Fatalf("unexpected list output:\n%s", out.String())
	}

	out.Reset()
	if err := cmdAnnotateAction(context.Background(), c, "ml", "hello", "stop=12345", &out); err != nil {
		t.Fatalf("cmdAnnotateAction failed: %v", err)
	}
	var updated trainjobv1alpha1.TrainTask
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "ml", Name: "hello"}, &updated); err != nil {
		t.Fatalf("get updated task: %v", err)
	}
	if updated.Annotations[controller.AnnotationAction] != "stop=12345" {
		t.Fatalf("expected action annotation stop=12345, got %q", updated.Annotations[controller.AnnotationAction])
	}
}
