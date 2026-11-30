package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

var t0 = time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)

// node: a node whose Ready condition has had status since t0 + at.
func node(name string, status corev1.ConditionStatus, at time.Duration, taints ...corev1.Taint) *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       corev1.NodeSpec{Taints: taints},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
			{Type: corev1.NodeReady, Status: status, LastTransitionTime: metav1.NewTime(t0.Add(at))},
		}},
	}
}

func pod(ns, name, app, nodeName string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{"app": app}},
		Spec:       corev1.PodSpec{NodeName: nodeName},
	}
}

var gatewayTaint = corev1.Taint{Key: "goim.io/role", Value: "gateway", Effect: corev1.TaintEffectNoSchedule}

// state returns each node's taints as key=value:effect strings; patches counts the node patches.
func state(t *testing.T, c *fake.Clientset) (taints map[string][]string, patches int) {
	t.Helper()
	nodes, err := c.CoreV1().Nodes().List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	taints = map[string][]string{}
	for _, n := range nodes.Items {
		taints[n.Name] = []string{}
		for _, x := range n.Spec.Taints {
			taints[n.Name] = append(taints[n.Name], x.Key+"="+x.Value+":"+string(x.Effect))
		}
	}
	for _, a := range c.Actions() {
		if a.GetVerb() == "patch" && a.GetResource().Resource == "nodes" {
			patches++
		}
	}
	return taints, patches
}

// Only a node that runs a gateway pod (namespace im, app=gateway) and has
// been NotReady (False or Unknown) for the threshold is tainted; its other
// taints stay. A second round changes nothing.
func TestTaintsAGatewayNodeLostPastTheThreshold(t *testing.T) {
	lost := node("lost", corev1.ConditionUnknown, 0, gatewayTaint)
	lost.ResourceVersion = "7"
	c := fake.NewClientset([]runtime.Object{
		lost,
		node("false", corev1.ConditionFalse, 0),
		node("recent", corev1.ConditionUnknown, 61*time.Second),
		node("no-gateway", corev1.ConditionUnknown, 0),
		node("other-ns", corev1.ConditionUnknown, 0),
		node("other-app", corev1.ConditionUnknown, 0),
		node("ready", corev1.ConditionTrue, 0),
		pod("im", "gw-0", "gateway", "lost"), pod("im", "gw-1", "gateway", "false"),
		pod("im", "gw-2", "gateway", "recent"), pod("im", "gw-3", "gateway", "ready"),
		pod("other", "gw-4", "gateway", "other-ns"), pod("im", "logic-1", "logic", "other-app"),
	}...)
	g := newGuard(c, 2*time.Minute, func() time.Time { return t0.Add(3 * time.Minute) }, prometheus.NewRegistry())
	g.round(context.Background())
	for _, a := range c.Actions() {
		pa, ok := a.(k8stesting.PatchAction)
		if !ok || pa.GetName() != "lost" {
			continue
		}
		var p struct {
			Metadata struct{ ResourceVersion string }
		}
		if err := json.Unmarshal(pa.GetPatch(), &p); err != nil {
			t.Fatal(err)
		}
		if p.Metadata.ResourceVersion != "7" || pa.GetPatchType() != types.MergePatchType {
			t.Errorf("patch %s (%s), want merge patch with resourceVersion 7", pa.GetPatch(), pa.GetPatchType())
		}
	}
	taints, patches := state(t, c)
	oos := "node.kubernetes.io/out-of-service=nodeshutdown:NoExecute"
	want := map[string][]string{"lost": {"goim.io/role=gateway:NoSchedule", oos}, "false": {oos},
		"recent": {}, "no-gateway": {}, "other-ns": {}, "other-app": {}, "ready": {}}
	for n, w := range want {
		if !slices.Equal(taints[n], w) {
			t.Errorf("node %s: taints %v, want %v", n, taints[n], w)
		}
	}
	if patches != 2 {
		t.Errorf("%d node patches, want 2", patches)
	}
	g.round(context.Background())
	if _, p := state(t, c); p != 2 {
		t.Errorf("after a second round %d node patches, want still 2", p)
	}
}

// The threshold counts on the injected clock from the Ready condition's
// last transition: not at threshold - 1s, at the threshold.
func TestTaintsAtTheThreshold(t *testing.T) {
	c := fake.NewClientset(node("n", corev1.ConditionUnknown, 0), pod("im", "gw-0", "gateway", "n"))
	now := t0.Add(2*time.Minute - time.Second)
	g := newGuard(c, 2*time.Minute, func() time.Time { return now }, prometheus.NewRegistry())
	g.round(context.Background())
	if taints, _ := state(t, c); len(taints["n"]) != 0 {
		t.Fatalf("tainted %v before the threshold", taints["n"])
	}
	now = now.Add(time.Second)
	g.round(context.Background())
	if taints, _ := state(t, c); len(taints["n"]) != 1 {
		t.Fatalf("taints %v at the threshold, want the out-of-service one", taints["n"])
	}
}

// A Ready node loses the out-of-service taint (any value: the key is
// ours to remove), with or without a gateway pod, and keeps its others; a
// NotReady node keeps it.
func TestUntaintsAReadyNode(t *testing.T) {
	oos := corev1.Taint{Key: corev1.TaintNodeOutOfService, Value: "nodeshutdown", Effect: corev1.TaintEffectNoExecute}
	other := corev1.Taint{Key: corev1.TaintNodeOutOfService, Value: "x", Effect: corev1.TaintEffectNoSchedule}
	c := fake.NewClientset(
		node("back", corev1.ConditionTrue, 5*time.Minute, gatewayTaint, oos),
		node("back-other", corev1.ConditionTrue, 0, other),
		node("still-lost", corev1.ConditionUnknown, 0, oos),
		pod("im", "gw-0", "gateway", "back"))
	g := newGuard(c, 2*time.Minute, func() time.Time { return t0.Add(10 * time.Minute) }, prometheus.NewRegistry())
	g.round(context.Background())
	taints, patches := state(t, c)
	want := map[string][]string{"back": {"goim.io/role=gateway:NoSchedule"}, "back-other": {},
		"still-lost": {"node.kubernetes.io/out-of-service=nodeshutdown:NoExecute"}}
	for n, w := range want {
		if !slices.Equal(taints[n], w) {
			t.Errorf("node %s: taints %v, want %v", n, taints[n], w)
		}
	}
	if patches != 2 {
		t.Errorf("%d node patches, want 2", patches)
	}
}

// A /metrics address that cannot be bound stops nodeguard: without it the
// held alert could never fire.
func TestRunRefusesAnAdminAddressInUse(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if err := run([]string{"-admin-addr=" + ln.Addr().String()}); err == nil || !strings.Contains(err.Error(), "address already in use") {
		t.Errorf("run(-admin-addr=%s) = %v, want the address refused", ln.Addr(), err)
	}
}

func TestRunRefusesANonPositiveThreshold(t *testing.T) {
	if err := run([]string{"-threshold=0s"}); err == nil || err.Error() != "-threshold must be positive" {
		t.Errorf("run(-threshold=0s) = %v, want the threshold refused", err)
	}
}

// zoned: n's node in zone z (the label topology.kubernetes.io/zone).
func zoned(n *corev1.Node, z string) *corev1.Node {
	n.Labels = map[string]string{corev1.LabelTopologyZone: z}
	return n
}

// Six gateway nodes over three zones, all lost: one zone's share (2) is
// tainted, the two lost longest; the other four are held and counted. A
// second round changes nothing.
func TestTaintsAtMostOneZoneShare(t *testing.T) {
	objs := []runtime.Object{}
	for i, n := range []string{"c2", "a1", "b1", "a2", "c1", "b2"} {
		at := map[string]time.Duration{"a1": 0, "b1": 10 * time.Second, "c1": 20 * time.Second, "a2": 30 * time.Second, "b2": 40 * time.Second, "c2": 50 * time.Second}[n]
		objs = append(objs, zoned(node(n, corev1.ConditionUnknown, at), n[:1]), pod("im", "gw-"+string(rune('0'+i)), "gateway", n))
	}
	c := fake.NewClientset(objs...)
	var logs bytes.Buffer
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	heldLines := func() int {
		return strings.Count(logs.String(), `level=ERROR msg="nodeguard: taint held at the zone limit" nodes="[c1 a2 b2 c2]" limit=2 tainted=2`)
	}
	g := newGuard(c, 2*time.Minute, func() time.Time { return t0.Add(5 * time.Minute) }, prometheus.NewRegistry())
	g.round(context.Background())
	if n := heldLines(); n != 1 {
		t.Errorf("%d held lines after one round, want 1; log:\n%s", n, logs.String())
	}
	taints, patches := state(t, c)
	for n, ts := range taints {
		if want := n == "a1" || n == "b1"; (len(ts) == 1) != want {
			t.Errorf("node %s: taints %v, tainted want %v", n, ts, want)
		}
	}
	if patches != 2 || testutil.ToFloat64(g.held) != 4 {
		t.Errorf("%d patches, held %v; want 2 and 4", patches, testutil.ToFloat64(g.held))
	}
	g.round(context.Background())
	if n := heldLines(); n != 2 {
		t.Errorf("%d held lines after two rounds, want 2", n)
	}
	if _, p := state(t, c); p != 2 || testutil.ToFloat64(g.held) != 4 {
		t.Errorf("after a second round %d patches, held %v; want 2 and 4", p, testutil.ToFloat64(g.held))
	}
}

// A node that still carries the taint and is not Ready counts toward the
// limit, also once its gateway pod has moved (here to the spare s1): with
// six gateway nodes over three zones one more is tainted, one held. Once
// the tainted nodes are Ready again they are untainted and nothing is held.
func TestTaintedNodesCountTowardTheLimit(t *testing.T) {
	oos := corev1.Taint{Key: corev1.TaintNodeOutOfService, Value: "nodeshutdown", Effect: corev1.TaintEffectNoExecute}
	objs := []runtime.Object{zoned(node("old", corev1.ConditionUnknown, 0, oos), "a")}
	for i, n := range []string{"s1", "a2", "b1", "b2", "c1", "c2"} {
		st := corev1.ConditionTrue
		if n == "b1" || n == "c1" {
			st = corev1.ConditionUnknown
		}
		z := n[:1]
		if n == "s1" {
			z = "a" // the spare, in zone a
		}
		objs = append(objs, zoned(node(n, st, time.Duration(i)*time.Second), z), pod("im", "gw-"+string(rune('0'+i)), "gateway", n))
	}
	c := fake.NewClientset(objs...)
	now := t0.Add(5 * time.Minute)
	g := newGuard(c, 2*time.Minute, func() time.Time { return now }, prometheus.NewRegistry())
	g.round(context.Background())
	taints, patches := state(t, c)
	if len(taints["b1"]) != 1 || len(taints["c1"]) != 0 || patches != 1 || testutil.ToFloat64(g.held) != 1 {
		t.Errorf("b1 %v, c1 %v, %d patches, held %v; want b1 tainted, c1 held, 1 patch, held 1",
			taints["b1"], taints["c1"], patches, testutil.ToFloat64(g.held))
	}
	for _, n := range []string{"old", "b1"} {
		nd, err := c.CoreV1().Nodes().Get(context.Background(), n, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		nd.Status.Conditions[0].Status = corev1.ConditionTrue
		if _, err := c.CoreV1().Nodes().Update(context.Background(), nd, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	g.round(context.Background())
	if taints, _ := state(t, c); len(taints["old"]) != 0 || len(taints["b1"]) != 0 || len(taints["c1"]) != 1 || testutil.ToFloat64(g.held) != 0 {
		t.Errorf("old %v, b1 %v, c1 %v, held %v; want old and b1 untainted, c1 tainted, held 0",
			taints["old"], taints["b1"], taints["c1"], testutil.ToFloat64(g.held))
	}
}

// Nodes without the zone label are one zone (kind): every lost gateway
// node is tainted.
func TestNodesWithoutAZoneAreOneZone(t *testing.T) {
	objs := []runtime.Object{}
	for i := range 6 {
		n := "n" + string(rune('0'+i))
		objs = append(objs, node(n, corev1.ConditionUnknown, 0), pod("im", "gw-"+string(rune('0'+i)), "gateway", n))
	}
	c := fake.NewClientset(objs...)
	g := newGuard(c, 2*time.Minute, func() time.Time { return t0.Add(5 * time.Minute) }, prometheus.NewRegistry())
	g.round(context.Background())
	if _, p := state(t, c); p != 6 || testutil.ToFloat64(g.held) != 0 {
		t.Errorf("%d patches, held %v; want 6 and 0", p, testutil.ToFloat64(g.held))
	}
}

// The share is the gateway nodes over the zones of the gateway nodes and
// the nodes still tainted; a zone with neither (Logic, Redis, the control
// plane) does not count. Each node is "zone/role": role g has a gateway
// pod, t carries the taint, - has neither; zone - has no label.
func TestZoneShare(t *testing.T) {
	oos := corev1.Taint{Key: corev1.TaintNodeOutOfService, Value: "nodeshutdown", Effect: corev1.TaintEffectNoExecute}
	ns := func(specs ...string) (out []corev1.Node, gateway map[string]bool) {
		gateway = map[string]bool{}
		for i, sp := range specs {
			z, role, _ := strings.Cut(sp, "/")
			n := corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprint("n", i)}}
			if z != "-" {
				n.Labels = map[string]string{corev1.LabelTopologyZone: z}
			}
			switch role {
			case "g":
				gateway[n.Name] = true
			case "t":
				n.Spec.Taints = []corev1.Taint{oos}
			}
			out = append(out, n)
		}
		return out, gateway
	}
	for _, tc := range []struct {
		specs []string
		want  int
	}{
		{[]string{"a/g", "b/g", "c/g", "a/g", "b/g", "c/g"}, 2},
		{[]string{"a/g", "b/g", "c/g", "a/g", "b/g", "c/g", "a/g"}, 3},
		{[]string{"a/g", "b/-", "c/-"}, 1},
		{[]string{"-/g", "-/g"}, 2},
		{[]string{"a/g", "a/g", "-/g", "-/g"}, 2},
		{nil, 0},
		// 12 gateway nodes over a, b, c; Logic in d, the control plane unlabelled: 4.
		{[]string{"a/g", "a/g", "a/g", "a/g", "b/g", "b/g", "b/g", "b/g", "c/g", "c/g", "c/g", "c/g", "d/-", "d/-", "-/-"}, 4},
		// Zone a lost, its 4 nodes tainted, their pods moved to b and c: still 3 zones, 4.
		{[]string{"a/t", "a/t", "a/t", "a/t", "b/g", "b/g", "b/g", "b/g", "b/g", "b/g", "c/g", "c/g", "c/g", "c/g", "c/g", "c/g", "d/-"}, 4},
	} {
		nodes, gateway := ns(tc.specs...)
		if got := zoneShare(nodes, gateway); got != tc.want {
			t.Errorf("zoneShare(%v) = %d, want %d", tc.specs, got, tc.want)
		}
	}
}

// 6d3a review: a round stopped by SIGTERM (its ctx cancelled) logs its failed
// list at INFO, not ERROR; the same API error in a live round is an ERROR.
func TestStoppedRoundLogsNoError(t *testing.T) {
	for _, stopped := range []bool{true, false} {
		c := fake.NewClientset()
		c.PrependReactor("list", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, context.Canceled
		})
		var logs bytes.Buffer
		defer slog.SetDefault(slog.Default())
		slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
		ctx, cancel := context.WithCancel(context.Background())
		if stopped {
			cancel()
		}
		newGuard(c, 2*time.Minute, time.Now, prometheus.NewRegistry()).round(ctx)
		cancel()
		l := logs.String()
		if stopped && (strings.Contains(l, "level=ERROR") || !strings.Contains(l, "stopped")) {
			t.Errorf("stopped round: want INFO with \"stopped\", log:\n%s", l)
		}
		if !stopped && !strings.Contains(l, "level=ERROR") {
			t.Errorf("live round: want level=ERROR, log:\n%s", l)
		}
	}
}
