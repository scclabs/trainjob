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
	"context"
	"flag"
	"os"
	"strings"
	"time"

	_ "k8s.io/client-go/plugin/pkg/client/auth"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	nhv1alpha1 "github.com/scclabs/trainjob/api/nodehealth/v1alpha1"
	"github.com/scclabs/trainjob/internal/nodehealth"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(batchv1.AddToScheme(scheme))
	utilruntime.Must(nhv1alpha1.AddToScheme(scheme))
}

func main() {
	var (
		metricsAddr              string
		probeAddr                string
		enableLeaderElection     bool
		unhealthyConditions      string
		unhealthyTaintKey        string
		suspectedTaintKey        string
		poolSelectorStr          string
		maxUnhealthyPercent      int
		maxUnhealthyMin          int
		autoClearHealthy         bool
		minDistinctTasks         int
		aggregationWindow        time.Duration
		diagnosticNamespace      string
		diagnosticImage          string
		diagnosticCommand        string
		diagnosticGPUCount       int
		diagnosticTimeoutSeconds int64
		extraTolerationKeys      string
		minMetricValue           float64
	)

	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "Metrics endpoint bind address.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "Health probe bind address.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false, "Enable leader election.")
	flag.StringVar(&unhealthyConditions, "unhealthy-conditions", "GPUXidError=True,RDMALinkDown=True,GPUHealthy=False",
		"Comma-separated deterministic NodeConditions that trigger permanent quarantine.")
	flag.StringVar(&unhealthyTaintKey, "unhealthy-taint-key", nodehealth.DefaultUnhealthyTaintKey,
		"NoSchedule taint key applied to confirmed unhealthy nodes.")
	flag.StringVar(&suspectedTaintKey, "suspected-taint-key", nodehealth.DefaultSuspectedTaintKey,
		"NoSchedule taint key applied while a suspected node undergoes diagnostic verification.")
	flag.StringVar(&poolSelectorStr, "pool-selector", "",
		"Optional label selector restricting the node pool (e.g. 'node-role.kubernetes.io/gpu=true').")
	flag.IntVar(&maxUnhealthyPercent, "max-unhealthy-percent", 5,
		"Maximum percentage of pool nodes that may be automatically quarantined at once.")
	flag.IntVar(&maxUnhealthyMin, "max-unhealthy-min", 1,
		"Minimum number of quarantined nodes allowed even in small pools.")
	flag.BoolVar(&autoClearHealthy, "auto-clear-healthy", false,
		"Automatically remove unhealthy-taint-key when deterministic unhealthy conditions clear.")
	flag.IntVar(&minDistinctTasks, "min-distinct-tasks", 2,
		"Distinct task reports required within aggregation-window before quarantining a suspected node.")
	flag.DurationVar(&aggregationWindow, "aggregation-window", 30*time.Minute,
		"Time window for aggregating suspected NodeReports.")
	flag.StringVar(&diagnosticNamespace, "diagnostic-namespace", "nodehealth-system",
		"Namespace where diagnostic benchmark Jobs run.")
	flag.StringVar(&diagnosticImage, "diagnostic-image", "",
		"Container image for active diagnostic benchmark Jobs.")
	flag.StringVar(&diagnosticCommand, "diagnostic-command", "",
		"Shell command executed by diagnostic benchmark Jobs (defaults to all_reduce_perf).")
	flag.IntVar(&diagnosticGPUCount, "diagnostic-gpu-count", 0,
		"GPUs requested per diagnostic benchmark Job (0 for CPU/mock diagnostics).")
	flag.Int64Var(&diagnosticTimeoutSeconds, "diagnostic-timeout-seconds", 300,
		"ActiveDeadlineSeconds for diagnostic benchmark Jobs.")
	flag.StringVar(&extraTolerationKeys, "extra-toleration-keys", "nvidia.com/gpu",
		"Comma-separated extra taint keys tolerated by diagnostic Jobs.")
	flag.Float64Var(&minMetricValue, "min-metric-value", 0,
		"Minimum benchmark metric required to clear a suspected node (0 skips threshold check).")

	opts := zap.Options{Development: false}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	condRules, err := nodehealth.ParseConditionRules(splitList(unhealthyConditions))
	if err != nil {
		setupLog.Error(err, "Invalid --unhealthy-conditions flag")
		os.Exit(1)
	}

	var poolSel labels.Selector
	if strings.TrimSpace(poolSelectorStr) != "" {
		poolSel, err = labels.Parse(poolSelectorStr)
		if err != nil {
			setupLog.Error(err, "Invalid --pool-selector flag")
			os.Exit(1)
		}
	}

	diagSelector := labels.SelectorFromSet(labels.Set{
		nodehealth.ManagedByLabel: nodehealth.ManagedByValue,
	})
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: metricsAddr},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "nodehealth.scclabs.dev",
		Cache: cache.Options{
			DefaultTransform: cache.TransformStripManagedFields(),
			ByObject: map[client.Object]cache.ByObject{
				&corev1.Pod{}: {
					Namespaces: map[string]cache.Config{diagnosticNamespace: {}},
					Label:      diagSelector,
				},
				&batchv1.Job{}: {
					Namespaces: map[string]cache.Config{diagnosticNamespace: {}},
					Label:      diagSelector,
				},
			},
		},
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	kubeClient, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		setupLog.Error(err, "Failed to create kubernetes clientset")
		os.Exit(1)
	}
	podLogReader := func(ctx context.Context, namespace, podName, container string) (string, error) {
		raw, err := kubeClient.CoreV1().Pods(namespace).GetLogs(podName, &corev1.PodLogOptions{
			Container: container,
			TailLines: new(int64(200)),
		}).DoRaw(ctx)
		if err != nil {
			return "", err
		}
		return string(raw), nil
	}

	budget := nodehealth.QuarantineBudget{
		MaxUnhealthyPercent: maxUnhealthyPercent,
		MinAllowed:          maxUnhealthyMin,
		PoolSelector:        poolSel,
		UnhealthyTaintKey:   unhealthyTaintKey,
		SuspectedTaintKey:   suspectedTaintKey,
	}

	if err := (&nodehealth.NodeConditionReconciler{
		Client:              mgr.GetClient(),
		UnhealthyConditions: condRules,
		UnhealthyTaintKey:   unhealthyTaintKey,
		PoolSelector:        poolSel,
		Budget:              budget,
		AutoClearHealthy:    autoClearHealthy,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "nodehealth-conditions")
		os.Exit(1)
	}

	var diagCmd []string
	if strings.TrimSpace(diagnosticCommand) != "" {
		diagCmd = []string{diagnosticCommand}
	}
	if err := (&nodehealth.NodeReportReconciler{
		Client:                   mgr.GetClient(),
		Scheme:                   mgr.GetScheme(),
		LogReader:                podLogReader,
		MinDistinctTasks:         minDistinctTasks,
		AggregationWindow:        aggregationWindow,
		UnhealthyTaintKey:        unhealthyTaintKey,
		SuspectedTaintKey:        suspectedTaintKey,
		Budget:                   budget,
		DiagnosticNamespace:      diagnosticNamespace,
		DiagnosticImage:          diagnosticImage,
		DiagnosticCommand:        diagCmd,
		DiagnosticGPUCount:       int32(diagnosticGPUCount),
		DiagnosticTimeoutSeconds: diagnosticTimeoutSeconds,
		ExtraTolerationKeys:      splitList(extraTolerationKeys),
		MinMetricValue:           minMetricValue,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "nodehealth-reports")
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting nodehealth manager",
		"unhealthyConditions", unhealthyConditions,
		"maxUnhealthyPercent", maxUnhealthyPercent,
		"minDistinctTasks", minDistinctTasks)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run nodehealth manager")
		os.Exit(1)
	}
}

func splitList(v string) []string {
	out := []string{}
	for part := range strings.SplitSeq(v, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}
