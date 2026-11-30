// Command nodeguard is the node-loss controller (spec: Deployment
// requirements, node-loss recovery, R5S-O3; Plan 6d3a). A node that runs a
// gateway pod and has been NotReady longer than -threshold gets the taint
// node.kubernetes.io/out-of-service=nodeshutdown:NoExecute: Kubernetes
// then deletes the pod and the StatefulSet recreates gw-k on another node.
// The taint is removed once the node is Ready again. At most one zone's
// share of the gateway nodes carries the taint at a time (6d3-E6); a lost
// node beyond that is held, logged and counted in goim_nodeguard_held_nodes
// (an alert above 0).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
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
	adminAddr := fs.String("admin-addr", ":9090", "/metrics listen address")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *threshold <= 0 {
		return errors.New("-threshold must be positive")
	}
	// Bound before anything else: without /metrics the held alert could
	// never fire, so an address in use stops nodeguard.
	ln, err := net.Listen("tcp", *adminAddr)
	if err != nil {
		return err
	}
	defer ln.Close()
	cfg, err := rest.InClusterConfig()
	if err != nil {
		return err
	}
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return err
	}
	reg := prometheus.NewRegistry()
	g := newGuard(client, *threshold, time.Now, reg)
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	go func() { slog.Error("nodeguard: admin server", "err", http.Serve(ln, mux)) }()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	slog.Info("nodeguard: start", "threshold", *threshold, "interval", interval, "admin", *adminAddr)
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
	held      prometheus.Gauge
}

func newGuard(client kubernetes.Interface, threshold time.Duration, now func() time.Time, reg prometheus.Registerer) *guard {
	held := prometheus.NewGauge(prometheus.GaugeOpts{Name: "goim_nodeguard_held_nodes",
		Help: "Gateway nodes lost past the threshold but not tainted: the zone limit is reached (6d3-E6)."})
	reg.MustRegister(held)
	return &guard{client: client, threshold: threshold, now: now, held: held}
}

// round lists the nodes and the gateway pods once, untaints each Ready
// node and taints each gateway node lost longer than the threshold, the
// longest lost first, while fewer than zoneShare nodes carry the taint;
// the rest are held. The time lost counts from the Ready condition's last
// transition, so a restarted nodeguard keeps it. An error is logged; the
// next round retries. A round that cannot list leaves the held gauge as it
// was: nothing is tainted then, so the nodes held stay held, and a reset
// to 0 would end their alert while the API is down.
func (g *guard) round(ctx context.Context) {
	nodes, err := g.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil {
		logFailure(ctx, "nodeguard: list nodes", "err", err)
		return
	}
	pods, err := g.client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: gatewaySelector})
	if err != nil {
		logFailure(ctx, "nodeguard: list gateway pods", "err", err)
		return
	}
	if !g.listed {
		g.listed = true
		slog.Info("nodeguard: first round", "nodes", len(nodes.Items), "gateway_pods", len(pods.Items))
	}
	gateway := map[string]bool{}
	for _, p := range pods.Items {
		if p.Spec.NodeName != "" {
			gateway[p.Spec.NodeName] = true
		}
	}
	var lost []*corev1.Node
	tainted := 0
	for i := range nodes.Items {
		n := &nodes.Items[i]
		c := readyCondition(n)
		if c == nil {
			continue
		}
		has := slices.ContainsFunc(n.Spec.Taints, isOutOfService)
		switch {
		case c.Status == corev1.ConditionTrue && has:
			g.setTaints(ctx, n, slices.DeleteFunc(slices.Clone(n.Spec.Taints), isOutOfService), "removed")
		case c.Status != corev1.ConditionTrue && has:
			tainted++
		case c.Status != corev1.ConditionTrue && gateway[n.Name] && g.now().Sub(c.LastTransitionTime.Time) >= g.threshold:
			lost = append(lost, n)
		}
	}
	slices.SortStableFunc(lost, func(a, b *corev1.Node) int {
		return readyCondition(a).LastTransitionTime.Compare(readyCondition(b).LastTransitionTime.Time)
	})
	limit := zoneShare(nodes.Items, gateway)
	var held []string
	for _, n := range lost {
		if tainted >= limit {
			held = append(held, n.Name)
			continue
		}
		g.setTaints(ctx, n, append(slices.Clone(n.Spec.Taints), outOfService), "added")
		tainted++
	}
	g.held.Set(float64(len(held)))
	if len(held) > 0 {
		slog.Error("nodeguard: taint held at the zone limit", "nodes", held, "limit", limit, "tainted", tainted)
	}
}

// zoneShare is one zone's share of the gateway nodes: the gateway nodes
// over the zones (topology.kubernetes.io/zone; no label is one zone) of
// the gateway nodes and the nodes still tainted, rounded up. A zone
// without gateway nodes (Logic, Redis, the control plane) does not
// count; a tainted node keeps its zone counted while its pod moves.
func zoneShare(nodes []corev1.Node, gateway map[string]bool) int {
	zones := map[string]bool{}
	for _, n := range nodes {
		if gateway[n.Name] || slices.ContainsFunc(n.Spec.Taints, isOutOfService) {
			zones[n.Labels[corev1.LabelTopologyZone]] = true
		}
	}
	if len(zones) == 0 {
		return 0
	}
	return (len(gateway) + len(zones) - 1) / len(zones)
}

func readyCondition(n *corev1.Node) *corev1.NodeCondition {
	for i := range n.Status.Conditions {
		if n.Status.Conditions[i].Type == corev1.NodeReady {
			return &n.Status.Conditions[i]
		}
	}
	return nil
}

// logFailure logs a failed API call at INFO when SIGTERM cancelled ctx (the
// round was stopped, 6d3a review), else at ERROR. A round's own timeout
// (DeadlineExceeded) stays an ERROR.
func logFailure(ctx context.Context, msg string, args ...any) {
	if errors.Is(ctx.Err(), context.Canceled) {
		slog.Info(msg+" (stopped)", args...)
		return
	}
	slog.Error(msg, args...)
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
		logFailure(ctx, "nodeguard: taint not "+what, "node", n.Name, "err", err)
		return
	}
	slog.Info("nodeguard: taint "+what, "node", n.Name, "taint", outOfService.ToString())
}
