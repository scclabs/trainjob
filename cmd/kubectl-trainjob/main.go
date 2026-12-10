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

// Command kubectl-trainjob is a kubectl plugin for managing TrainTask resources.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	trainjobv1alpha1 "github.com/scclabs/trainjob/api/v1alpha1"
	"github.com/scclabs/trainjob/internal/controller"
	"github.com/scclabs/trainjob/internal/render"
)

func main() {
	if err := run(context.Background(), os.Args[1:], os.Stdout, os.Stderr); err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		printUsage(stdout)
		return nil
	}

	subcmd := args[0]
	fs := flag.NewFlagSet("kubectl-trainjob "+subcmd, flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		kubeconfig string
		namespace  string
		allNS      bool
		rank       int
		follow     bool
		tailLines  int64
	)
	fs.StringVar(&kubeconfig, "kubeconfig", "", "Path to kubeconfig file")
	fs.StringVar(&namespace, "n", "", "Kubernetes namespace")
	fs.StringVar(&namespace, "namespace", "", "Kubernetes namespace")
	if subcmd == "list" {
		fs.BoolVar(&allNS, "A", false, "List across all namespaces")
		fs.BoolVar(&allNS, "all-namespaces", false, "List across all namespaces")
	}
	if subcmd == "logs" {
		fs.IntVar(&rank, "rank", 0, "Worker rank index to read logs from")
		fs.BoolVar(&follow, "f", false, "Follow log stream")
		fs.Int64Var(&tailLines, "tail", 200, "Number of lines from the end of logs")
	}
	if err := fs.Parse(reorderFlags(args[1:], fs)); err != nil {
		return err
	}

	c, kubeClient, defaultNS, err := buildClients(kubeconfig)
	if err != nil {
		return err
	}
	if namespace == "" {
		namespace = defaultNS
	}

	pos := fs.Args()
	switch subcmd {
	case "list", "ls":
		if allNS {
			namespace = ""
		}
		return cmdList(ctx, c, namespace, stdout, time.Now())
	case "stop", "continue", "rerun":
		if len(pos) < 1 {
			return fmt.Errorf("usage: kubectl trainjob %s <name> [-n namespace]", subcmd)
		}
		action := fmt.Sprintf("%s=%d", subcmd, time.Now().UnixNano())
		return cmdAnnotateAction(ctx, c, namespace, pos[0], action, stdout)
	case "report-worker":
		if len(pos) < 2 {
			return fmt.Errorf("usage: kubectl trainjob report-worker <name> <worker-index> [-n namespace]")
		}
		if _, err := strconv.Atoi(pos[1]); err != nil {
			return fmt.Errorf("invalid worker index %q: %w", pos[1], err)
		}
		action := fmt.Sprintf("report-worker=%s:%d", pos[1], time.Now().UnixNano())
		return cmdAnnotateAction(ctx, c, namespace, pos[0], action, stdout)
	case "report-node":
		if len(pos) < 2 {
			return fmt.Errorf("usage: kubectl trainjob report-node <name> <node-name> [-n namespace]")
		}
		action := fmt.Sprintf("report-node=%s:%d", pos[1], time.Now().UnixNano())
		return cmdAnnotateAction(ctx, c, namespace, pos[0], action, stdout)
	case "logs":
		if len(pos) < 1 {
			return fmt.Errorf("usage: kubectl trainjob logs <name> [--rank 0] [-f] [-n namespace]")
		}
		return cmdLogs(ctx, c, kubeClient, namespace, pos[0], rank, follow, tailLines, stdout)
	default:
		return fmt.Errorf("unknown subcommand %q (run with --help for usage)", subcmd)
	}
}

func buildClients(kubeconfig string) (client.Client, kubernetes.Interface, string, error) {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	if kubeconfig != "" {
		loadingRules.ExplicitPath = kubeconfig
	}
	clientCfg := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, &clientcmd.ConfigOverrides{})
	restCfg, err := clientCfg.ClientConfig()
	if err != nil {
		return nil, nil, "", err
	}
	ns, _, err := clientCfg.Namespace()
	if err != nil || ns == "" {
		ns = "default"
	}
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = trainjobv1alpha1.AddToScheme(scheme)
	c, err := client.New(restCfg, client.Options{Scheme: scheme})
	if err != nil {
		return nil, nil, "", err
	}
	kc, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		return nil, nil, "", err
	}
	return c, kc, ns, nil
}

func cmdList(ctx context.Context, c client.Client, namespace string, out io.Writer, now time.Time) error {
	var list trainjobv1alpha1.TrainTaskList
	var opts []client.ListOption
	if namespace != "" {
		opts = append(opts, client.InNamespace(namespace))
	}
	if err := c.List(ctx, &list, opts...); err != nil {
		return err
	}
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAMESPACE\tNAME\tPHASE\tWORKERS\tGPUS\tRUN/ROUND\tRESTARTS\tPREEMPTS\tNODEFAILS\tMETERED")
	for i := range list.Items {
		t := &list.Items[i]
		gpus := t.Spec.Resources.GPUsPerWorker
		if t.Status.Resources != nil {
			gpus = t.Status.Resources.GPUsPerWorker
		}
		sec, _ := t.Status.LiveMeteredTotals(now)
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%d\t%d/%d\t%d\t%d\t%d\t%ds\n",
			t.Namespace, t.Name, t.Status.Phase, t.Spec.Workers, t.Spec.Workers*gpus,
			t.Spec.RunID, t.Status.Round, t.Status.RestartCount, t.Status.PreemptionCount,
			t.Status.NodeFailureCount, sec)
	}
	return tw.Flush()
}

func cmdAnnotateAction(ctx context.Context, c client.Client, namespace, name, action string, out io.Writer) error {
	var task trainjobv1alpha1.TrainTask
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &task); err != nil {
		return err
	}
	orig := task.DeepCopy()
	if task.Annotations == nil {
		task.Annotations = map[string]string{}
	}
	task.Annotations[controller.AnnotationAction] = action
	if err := c.Patch(ctx, &task, client.MergeFrom(orig)); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "traintask.trainjob.scclabs.dev/%s action=%s applied\n", name, action)
	return nil
}

func cmdLogs(ctx context.Context, c client.Client, kc kubernetes.Interface, namespace, name string,
	rank int, follow bool, tailLines int64, out io.Writer) error {
	var task trainjobv1alpha1.TrainTask
	if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &task); err != nil {
		return err
	}
	var podName string
	for _, w := range task.Status.Workers {
		if int(w.WorkerIndex) == rank && w.Name != "" {
			podName = w.Name
			break
		}
	}
	if podName == "" {
		var pods corev1.PodList
		if err := c.List(ctx, &pods, client.InNamespace(namespace),
			client.MatchingLabels{render.TaskLabel: name}); err != nil {
			return err
		}
		rankStr := strconv.Itoa(rank)
		for i := range pods.Items {
			if pods.Items[i].Annotations["batch.kubernetes.io/job-completion-index"] == rankStr {
				podName = pods.Items[i].Name
				break
			}
		}
		if podName == "" && len(pods.Items) > 0 && rank == 0 {
			podName = pods.Items[0].Name
		}
	}
	if podName == "" {
		return fmt.Errorf("no worker pod found for TrainTask %s/%s rank %d", namespace, name, rank)
	}
	opts := &corev1.PodLogOptions{
		Container: render.NodeContainerName,
		Follow:    follow,
	}
	if tailLines > 0 {
		opts.TailLines = &tailLines
	}
	stream, err := kc.CoreV1().Pods(namespace).GetLogs(podName, opts).Stream(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = stream.Close() }()
	_, err = io.Copy(out, stream)
	return err
}

func printUsage(out io.Writer) {
	lines := []string{
		"kubectl-trainjob — Manage TrainTask workloads",
		"",
		"Usage:",
		"  kubectl trainjob list [-n namespace | -A]",
		"  kubectl trainjob stop <name> [-n namespace]",
		"  kubectl trainjob continue <name> [-n namespace]",
		"  kubectl trainjob rerun <name> [-n namespace]",
		"  kubectl trainjob report-worker <name> <worker-index> [-n namespace]",
		"  kubectl trainjob report-node <name> <node-name> [-n namespace]",
		"  kubectl trainjob logs <name> [--rank 0] [-f] [--tail 200] [-n namespace]",
	}
	_, _ = fmt.Fprintln(out, strings.Join(lines, "\n"))
}

// reorderFlags moves flag arguments before positional arguments so users can
// pass flags in any position (e.g. `logs <name> -n <ns>`).
func reorderFlags(args []string, fs *flag.FlagSet) []string {
	var flags, pos []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			pos = append(pos, args[i+1:]...)
			break
		}
		if strings.HasPrefix(a, "-") && a != "-" {
			flags = append(flags, a)
			if !strings.Contains(a, "=") {
				name := strings.TrimLeft(a, "-")
				if f := fs.Lookup(name); f != nil {
					if bf, ok := f.Value.(interface{ IsBoolFlag() bool }); !ok || !bf.IsBoolFlag() {
						if i+1 < len(args) {
							i++
							flags = append(flags, args[i])
						}
					}
				}
			}
			continue
		}
		pos = append(pos, a)
	}
	return append(flags, pos...)
}
