package main

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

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
	g := &guard{client: c, threshold: 2 * time.Minute, now: func() time.Time { return t0.Add(3 * time.Minute) }}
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
	g := &guard{client: c, threshold: 2 * time.Minute, now: func() time.Time { return now }}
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
	g := &guard{client: c, threshold: 2 * time.Minute, now: func() time.Time { return t0.Add(10 * time.Minute) }}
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

func TestRunRefusesANonPositiveThreshold(t *testing.T) {
	if err := run([]string{"-threshold=0s"}); err == nil || err.Error() != "-threshold must be positive" {
		t.Errorf("run(-threshold=0s) = %v, want the threshold refused", err)
	}
}
