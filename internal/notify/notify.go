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

// Package notify dispatches asynchronous lifecycle webhook notifications for TrainTasks.
package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
)

const (
	defaultQueueSize   = 1024
	defaultMaxDedup    = 4096
	defaultHTTPTimeout = 5 * time.Second
	maxAttempts        = 3
)

// DefaultEvents lists lifecycle events notified when no explicit filter is set.
var DefaultEvents = []string{
	string(trainjobv1alpha1.PhaseSucceeded),
	string(trainjobv1alpha1.PhaseFailed),
	string(trainjobv1alpha1.PhaseInterrupted),
	trainjobv1alpha1.ReasonNodeFailure,
	trainjobv1alpha1.ReasonStallDetected,
}

// Payload is the JSON body sent to webhook receivers.
type Payload struct {
	Event              string    `json:"event"`
	Namespace          string    `json:"namespace"`
	Task               string    `json:"task"`
	RunID              int32     `json:"runID"`
	Round              int32     `json:"round"`
	Phase              string    `json:"phase"`
	Reason             string    `json:"reason,omitempty"`
	Message            string    `json:"message,omitempty"`
	MeteredSeconds     int64     `json:"meteredSeconds"`
	MeteredGPUSeconds  int64     `json:"meteredGPUSeconds"`
	LastFailureSummary string    `json:"lastFailureSummary,omitempty"`
	Timestamp          time.Time `json:"timestamp"`
}

type deliveryJob struct {
	targetURL string
	secretRef *types.NamespacedName
	secretKey string
	payload   Payload
}

// Config configures the asynchronous webhook Notifier.
type Config struct {
	GlobalWebhookURL string
	GlobalEvents     []string
	AllowedHosts     []string
	// AllowPrivateIPs permits delivery to RFC1918/loopback targets (e.g. in-cluster
	// notification relay services). Cloud metadata link-local IPs are always blocked.
	AllowPrivateIPs bool
	Reader          client.Reader
	HTTPClient      *http.Client
	Log             logr.Logger
	QueueSize       int
	Now             func() time.Time
}

// Notifier dispatches TrainTask lifecycle webhooks off the reconcile critical path.
type Notifier struct {
	globalURL       string
	globalEvents    []string
	allowedHosts    []string
	allowPrivateIPs bool
	reader          client.Reader
	httpClient      *http.Client
	log             logr.Logger
	now             func() time.Time

	ch      chan deliveryJob
	dedupMu sync.Mutex
	seen    map[string]struct{}
	order   []string
}

// New constructs a Notifier. Call Start (or register with a controller-runtime Manager) to drain events.
func New(cfg Config) *Notifier {
	qSize := cfg.QueueSize
	if qSize <= 0 {
		qSize = defaultQueueSize
	}
	events := cfg.GlobalEvents
	if len(events) == 0 {
		events = DefaultEvents
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = newSafeHTTPClient(cfg.AllowPrivateIPs, cfg.AllowedHosts)
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Notifier{
		globalURL:       strings.TrimSpace(cfg.GlobalWebhookURL),
		globalEvents:    events,
		allowedHosts:    cfg.AllowedHosts,
		allowPrivateIPs: cfg.AllowPrivateIPs,
		reader:          cfg.Reader,
		httpClient:      httpClient,
		log:             cfg.Log,
		now:             nowFn,
		ch:              make(chan deliveryJob, qSize),
		seen:            make(map[string]struct{}, 256),
		order:           make([]string, 0, 256),
	}
}

func newSafeHTTPClient(allowPrivateIPs bool, allowedHosts []string) *http.Client {
	dialer := &net.Dialer{Timeout: defaultHTTPTimeout, KeepAlive: 30 * time.Second}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
			if err != nil {
				return nil, err
			}
			hostAllowed := isHostAllowlisted(host, allowedHosts)
			var lastErr error
			for _, ipAddr := range ips {
				if err := ValidateResolvedIP(ipAddr.IP, allowPrivateIPs || hostAllowed); err != nil {
					lastErr = err
					continue
				}
				return dialer.DialContext(ctx, network, net.JoinHostPort(ipAddr.IP.String(), port))
			}
			if lastErr != nil {
				return nil, lastErr
			}
			return nil, fmt.Errorf("no valid IP resolved for host %q", host)
		},
		MaxIdleConns:        32,
		IdleConnTimeout:     60 * time.Second,
		TLSHandshakeTimeout: defaultHTTPTimeout,
	}
	return &http.Client{
		Timeout:   defaultHTTPTimeout,
		Transport: transport,
		// Never follow 3xx redirects to prevent redirect-based SSRF to metadata IPs.
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// NeedLeaderElection ensures only the active leader dispatches notifications.
func (*Notifier) NeedLeaderElection() bool { return true }

// Enabled reports whether global or per-task delivery could be active.
func (n *Notifier) Enabled(task *trainjobv1alpha1.TrainTask) bool {
	if n == nil {
		return false
	}
	if n.globalURL != "" {
		return true
	}
	return task != nil && task.Spec.Notifications != nil &&
		task.Spec.Notifications.WebhookSecretRef.Name != ""
}

// Notify enqueues a lifecycle event for asynchronous delivery without blocking the caller.
func (n *Notifier) Notify(task *trainjobv1alpha1.TrainTask, event string) {
	if n == nil || task == nil || event == "" {
		return
	}
	now := n.now()
	meteredSec, meteredGPUSec := task.Status.LiveMeteredTotals(now)
	payload := Payload{
		Event:              event,
		Namespace:          task.Namespace,
		Task:               task.Name,
		RunID:              task.Spec.RunID,
		Round:              task.Status.Round,
		Phase:              string(task.Status.Phase),
		Reason:             task.Status.Reason,
		Message:            task.Status.Message,
		MeteredSeconds:     meteredSec,
		MeteredGPUSeconds:  meteredGPUSec,
		LastFailureSummary: task.Status.LastFailureSummary,
		Timestamp:          now.UTC(),
	}

	if n.globalURL != "" && matchesEvent(n.globalEvents, event) {
		dedupKey := fmt.Sprintf("global/%s/%s/%d/%d/%s",
			task.Namespace, task.Name, task.Spec.RunID, task.Status.Round, event)
		if n.markSeen(dedupKey) {
			n.enqueue(deliveryJob{targetURL: n.globalURL, payload: payload})
		}
	}

	if spec := task.Spec.Notifications; spec != nil && spec.WebhookSecretRef.Name != "" {
		events := spec.Events
		if len(events) == 0 {
			events = DefaultEvents
		}
		if matchesEvent(events, event) {
			dedupKey := fmt.Sprintf("task/%s/%s/%d/%d/%s",
				task.Namespace, task.Name, task.Spec.RunID, task.Status.Round, event)
			if n.markSeen(dedupKey) {
				nn := types.NamespacedName{Namespace: task.Namespace, Name: spec.WebhookSecretRef.Name}
				n.enqueue(deliveryJob{
					secretRef: &nn,
					secretKey: spec.WebhookSecretRef.Key,
					payload:   payload,
				})
			}
		}
	}
}

func (n *Notifier) enqueue(job deliveryJob) {
	select {
	case n.ch <- job:
	default:
		n.log.Info("Dropping TrainTask notification because queue is full",
			"namespace", job.payload.Namespace, "trainTask", job.payload.Task, "event", job.payload.Event)
	}
}

func (n *Notifier) markSeen(key string) bool {
	n.dedupMu.Lock()
	defer n.dedupMu.Unlock()
	if _, ok := n.seen[key]; ok {
		return false
	}
	if len(n.order) >= defaultMaxDedup {
		evict := n.order[0]
		n.order = n.order[1:]
		delete(n.seen, evict)
	}
	n.seen[key] = struct{}{}
	n.order = append(n.order, key)
	return true
}

// Start drains queued notification jobs until ctx is cancelled, then performs
// a bounded graceful drain of remaining buffered notifications.
func (n *Notifier) Start(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			drainCtx, cancel := context.WithTimeout(context.Background(), defaultHTTPTimeout)
			defer cancel()
			for {
				select {
				case job := <-n.ch:
					n.deliver(drainCtx, job)
				default:
					return nil
				}
			}
		case job := <-n.ch:
			n.deliver(ctx, job)
		}
	}
}

func (n *Notifier) deliver(ctx context.Context, job deliveryJob) {
	target := job.targetURL
	if target == "" && job.secretRef != nil {
		if n.reader == nil {
			return
		}
		var sec corev1.Secret
		if err := n.reader.Get(ctx, *job.secretRef, &sec); err != nil {
			n.log.Error(err, "Failed to read notification Secret for TrainTask",
				"namespace", job.payload.Namespace, "trainTask", job.payload.Task, "secret", job.secretRef.Name)
			return
		}
		target = strings.TrimSpace(string(sec.Data[job.secretKey]))
	}
	if err := ValidateWebhookURLWithPolicy(target, n.allowedHosts, n.allowPrivateIPs); err != nil {
		n.log.Error(err, "Rejected notification webhook URL for TrainTask",
			"namespace", job.payload.Namespace, "trainTask", job.payload.Task)
		return
	}
	body, err := json.Marshal(job.payload)
	if err != nil {
		return
	}

	backoff := 200 * time.Millisecond
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		reqCtx, cancel := context.WithTimeout(ctx, defaultHTTPTimeout)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, target, bytes.NewReader(body))
		if err != nil {
			cancel()
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("User-Agent", "trainjob-notifier/1.0")
		resp, err := n.httpClient.Do(req)
		cancel()
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode >= 200 && resp.StatusCode < 300 {
				return
			}
			err = fmt.Errorf("webhook returned HTTP %d", resp.StatusCode)
		}
		if attempt == maxAttempts || ctx.Err() != nil {
			n.log.Error(err, "Failed to deliver TrainTask notification",
				"namespace", job.payload.Namespace, "trainTask", job.payload.Task, "event", job.payload.Event)
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
			backoff *= 2
		}
	}
}

// ValidateWebhookURL ensures target is an http(s) URL, blocks cloud metadata / link-local
// addresses to mitigate SSRF, and enforces AllowedHosts when configured.
func ValidateWebhookURL(raw string, allowedHosts []string) error {
	return ValidateWebhookURLWithPolicy(raw, allowedHosts, false)
}

// ValidateWebhookURLWithPolicy validates a webhook URL under an explicit private-IP policy.
func ValidateWebhookURLWithPolicy(raw string, allowedHosts []string, allowPrivateIPs bool) error {
	if raw == "" {
		return fmt.Errorf("webhook URL is empty")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid webhook URL: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("webhook URL scheme %q must be http or https", u.Scheme)
	}
	host := strings.ToLower(u.Hostname())
	if host == "" {
		return fmt.Errorf("webhook URL host is empty")
	}
	if host == "metadata.google.internal" || host == "metadata.goog" {
		return fmt.Errorf("webhook host %q is blocked", host)
	}
	hostAllowed := isHostAllowlisted(host, allowedHosts)
	if len(allowedHosts) > 0 && !hostAllowed {
		return fmt.Errorf("webhook host %q is not in allowed hosts", host)
	}
	if ip := net.ParseIP(host); ip != nil {
		if err := ValidateResolvedIP(ip, allowPrivateIPs || hostAllowed); err != nil {
			return err
		}
	}
	return nil
}

// ValidateResolvedIP checks an IP resolved by DNS before opening a TCP connection
// (preventing DNS rebinding attacks against cloud metadata or internal networks).
func ValidateResolvedIP(ip net.IP, allowPrivate bool) error {
	if ip == nil {
		return fmt.Errorf("resolved IP is nil")
	}
	if ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified() || ip.IsMulticast() {
		return fmt.Errorf("webhook IP %q is blocked", ip.String())
	}
	if !allowPrivate && (ip.IsLoopback() || ip.IsPrivate()) {
		return fmt.Errorf("webhook private/loopback IP %q is blocked", ip.String())
	}
	return nil
}

func isHostAllowlisted(host string, allowedHosts []string) bool {
	if len(allowedHosts) == 0 {
		return false
	}
	return slices.ContainsFunc(allowedHosts, func(h string) bool {
		return strings.EqualFold(strings.TrimSpace(h), host)
	})
}

func matchesEvent(allowed []string, event string) bool {
	for _, e := range allowed {
		if strings.EqualFold(strings.TrimSpace(e), event) || strings.TrimSpace(e) == "*" {
			return true
		}
	}
	return false
}
