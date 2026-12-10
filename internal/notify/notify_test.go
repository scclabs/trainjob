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

package notify

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

func TestValidateWebhookURLSSRF(t *testing.T) {
	if err := ValidateWebhookURL("http://169.254.169.254/latest/meta-data", nil); err == nil {
		t.Fatalf("expected link-local metadata IP to be blocked")
	}
	if err := ValidateWebhookURL("https://metadata.google.internal/computeMetadata", nil); err == nil {
		t.Fatalf("expected google metadata host to be blocked")
	}
	if err := ValidateWebhookURL("ftp://hooks.example.com/a", nil); err == nil {
		t.Fatalf("expected non-http scheme to be blocked")
	}
	if err := ValidateWebhookURL("https://evil.com/hook", []string{"hooks.example.com"}); err == nil {
		t.Fatalf("expected host outside allowlist to be blocked")
	}
	if err := ValidateWebhookURL("https://hooks.example.com/hook", []string{"hooks.example.com"}); err != nil {
		t.Fatalf("expected allowlisted host to pass, got %v", err)
	}
	// DNS rebinding / private IP checks.
	if err := ValidateResolvedIP(net.ParseIP("169.254.169.254"), true); err == nil {
		t.Fatalf("expected metadata IP to remain blocked even when allowPrivate=true")
	}
	if err := ValidateResolvedIP(net.ParseIP("127.0.0.1"), false); err == nil {
		t.Fatalf("expected loopback IP to be blocked when allowPrivate=false")
	}
	if err := ValidateResolvedIP(net.ParseIP("10.0.0.5"), false); err == nil {
		t.Fatalf("expected RFC1918 IP to be blocked when allowPrivate=false")
	}
	if err := ValidateResolvedIP(net.ParseIP("10.0.0.5"), true); err != nil {
		t.Fatalf("expected RFC1918 IP to pass when allowPrivate=true, got %v", err)
	}
}

func TestNotifierBlocksRedirects(t *testing.T) {
	var targetHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer redirector.Close()

	hc := newSafeHTTPClient(true, nil)
	resp, err := hc.Get(redirector.URL)
	if err != nil {
		t.Fatalf("expected non-followed 302 response, got error: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		t.Fatalf("expected 302, got %d", resp.StatusCode)
	}
	if targetHits.Load() != 0 {
		t.Fatalf("expected redirect target to never be contacted, got %d hits", targetHits.Load())
	}
}

func FuzzValidateWebhookURL(f *testing.F) {
	f.Add("https://hooks.example.com/notify")
	f.Add("http://169.254.169.254/latest/meta-data")
	f.Add("http://127.0.0.1:8080")
	f.Fuzz(func(_ *testing.T, raw string) {
		_ = ValidateWebhookURL(raw, nil)
	})
}

func TestNotifierDeliveryAndDedup(t *testing.T) {
	var received atomic.Int32
	gotPayload := make(chan Payload, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p Payload
		if err := json.NewDecoder(r.Body).Decode(&p); err == nil {
			gotPayload <- p
		}
		received.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)
	sec := &corev1.Secret{
		Name:      "hook-sec",
		Namespace: "ml",
		Data:      map[string][]byte{"url": []byte(srv.URL)},
	}
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(sec).Build()

	n := New(Config{
		AllowPrivateIPs: true,
		Reader:          fakeClient,
		Log:             logr.Discard(),
	})
	ctx := t.Context()
	go func() { _ = n.Start(ctx) }()

	task := &trainjobv1alpha1.TrainTask{
		Name:      "job-a",
		Namespace: "ml",
		Spec: trainjobv1alpha1.TrainTaskSpec{
			RunID: 1,
			Notifications: &trainjobv1alpha1.NotificationSpec{
				WebhookSecretRef: trainjobv1alpha1.NotificationSecretKeyRef{Name: "hook-sec", Key: "url"},
				Events:           []string{"Succeeded"},
			},
		},
		Status: trainjobv1alpha1.TrainTaskStatus{
			Phase: trainjobv1alpha1.PhaseSucceeded,
			Round: 1,
		},
	}

	// Same event twice should dedup to 1 delivery.
	n.Notify(task, "Succeeded")
	n.Notify(task, "Succeeded")
	// Unsubscribed event should be ignored.
	n.Notify(task, "Preempted")

	select {
	case p := <-gotPayload:
		if p.Task != "job-a" || p.Event != "Succeeded" {
			t.Fatalf("unexpected payload: %+v", p)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for webhook delivery")
	}
	time.Sleep(150 * time.Millisecond)
	if got := received.Load(); got != 1 {
		t.Fatalf("expected exactly 1 deduplicated delivery, got %d", got)
	}
}
