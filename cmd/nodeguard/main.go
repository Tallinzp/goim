// Command nodeguard is the node-loss controller (spec: Deployment
// requirements, node-loss recovery, R5S-O3; Plan 6d3a). A node that runs a
// gateway pod and has been NotReady longer than -threshold gets the taint
// node.kubernetes.io/out-of-service=nodeshutdown:NoExecute: Kubernetes
// then deletes the pod and the StatefulSet recreates gw-k on another node.
// The taint is removed once the node is Ready again.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const (
	namespace       = "im"
	gatewaySelector = "app=gateway"
	interval        = 10 * time.Second
	roundTimeout    = 30 * time.Second
)

var outOfService = corev1.Taint{Key: corev1.TaintNodeOutOfService, Value: "nodeshutdown", Effect: corev1.TaintEffectNoExecute}

func main() {
	if err := run(os.Args[1:]); err != nil {
		slog.Error("nodeguard: exit", "err", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("nodeguard", flag.ContinueOnError)
	threshold := fs.Duration("threshold", 2*time.Minute, "taint a gateway node that has been NotReady longer than this (the node-loss threshold)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *threshold <= 0 {
		return errors.New("-threshold must be positive")
	}
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return err
	}
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	slog.Info("nodeguard: start", "threshold", *threshold, "interval", interval)
	g := &guard{client: client, threshold: *threshold, now: time.Now}
	for {
		rctx, cancel := context.WithTimeout(ctx, roundTimeout)
		g.round(rctx)
		cancel()
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(interval):
		}
	}
}

type guard struct {
	client    kubernetes.Interface
	threshold time.Duration
	now       func() time.Time
	listed    bool // a round has listed the nodes and the gateway pods
}

// round lists the nodes and the gateway pods once, taints each gateway
// node lost longer than the threshold and untaints each Ready node. The
// time lost counts from the Ready condition's last transition, so a
// restarted nodeguard keeps it. An error is logged; the next round retries.
func (g *guard) round(ctx context.Context) {
	nodes, err := g.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		slog.Error("nodeguard: list nodes", "err", err)
		return
	}
	pods, err := g.client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: gatewaySelector})
	if err != nil {
		slog.Error("nodeguard: list gateway pods", "err", err)
		return
	}
	if !g.listed {
		g.listed = true
		slog.Info("nodeguard: first round", "nodes", len(nodes.Items), "gateway_pods", len(pods.Items))
	}
	gateway := map[string]bool{}
	for _, p := range pods.Items {
		gateway[p.Spec.NodeName] = true
	}
	for i := range nodes.Items {
		n := &nodes.Items[i]
		c := readyCondition(n)
		if c == nil {
			continue
		}
		tainted := slices.ContainsFunc(n.Spec.Taints, isOutOfService)
		switch {
		case c.Status == corev1.ConditionTrue && tainted:
			g.setTaints(ctx, n, slices.DeleteFunc(slices.Clone(n.Spec.Taints), isOutOfService), "removed")
		case c.Status != corev1.ConditionTrue && !tainted && gateway[n.Name] && g.now().Sub(c.LastTransitionTime.Time) >= g.threshold:
			g.setTaints(ctx, n, append(slices.Clone(n.Spec.Taints), outOfService), "added")
		}
	}
}

func readyCondition(n *corev1.Node) *corev1.NodeCondition {
	for i := range n.Status.Conditions {
		if n.Status.Conditions[i].Type == corev1.NodeReady {
			return &n.Status.Conditions[i]
		}
	}
	return nil
}

func isOutOfService(t corev1.Taint) bool { return t.Key == corev1.TaintNodeOutOfService }

// setTaints replaces the node's taints by a merge patch that carries the
// listed resourceVersion: a node changed since the list is not patched
// (Conflict), and the next round sees the change.
func (g *guard) setTaints(ctx context.Context, n *corev1.Node, taints []corev1.Taint, what string) {
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"resourceVersion": n.ResourceVersion},
		"spec":     map[string]any{"taints": taints},
	})
	if err == nil {
		_, err = g.client.CoreV1().Nodes().Patch(ctx, n.Name, types.MergePatchType, patch, metav1.PatchOptions{})
	}
	if err != nil {
		slog.Error("nodeguard: taint not "+what, "node", n.Name, "err", err)
		return
	}
	slog.Info("nodeguard: taint "+what, "node", n.Name, "taint", outOfService.ToString())
}
