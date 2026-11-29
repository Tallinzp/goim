# Plan 6d3a: Tier 3 Node Guard and Spare Node Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The spec's node-loss controller (R5S-O3) as a small client-go binary `nodeguard`, deployed by the `base` manifests with minimal RBAC, and the spare (7th) gateway node for 6d3's scenarios, checked on the host with the smoke. The `nodeloss` and `drain` scenarios are Plan 6d3b (#154.7).

**Architecture:** Four tasks:
- **nodeguard** (Task 1): `cmd/nodeguard`, a poll loop (every 10s): list the nodes and the gateway pods (`im`, `app=gateway`); a node that runs a gateway pod and whose Ready condition is False or Unknown since at least `-threshold` (default 2m, from the condition's `lastTransitionTime`) gets `node.kubernetes.io/out-of-service=nodeshutdown:NoExecute`; a Ready node loses that taint. Each change is a JSON merge patch of the node's taints that carries the listed `resourceVersion`. Tests on client-go's fake clientset with an injected clock.
- **Manifests** (Task 2): `base/nodeguard.yaml`: ServiceAccount, ClusterRole (nodes: list, patch), Role (pods in `im`: list), their bindings, a Deployment (1 replica, required anti-affinity to gateway pods per hostname); the local overlay puts it on the control plane; the image gains the binary. `manifests_test.go` checks the RBAC rules exactly, the bindings, the placement.
- **Tier 3 scripts** (Task 3): `scripts/tier3/kind-spare.yaml` (appended to `kind.yaml` when `T3_SPARE=1`), `t3_kind_config`, the spare pinned to the shared CPU set at create, `t3_spare`, `t3_spare_untaint`, `t3_spare_pin NODE`, `t3_nodeguard` (the controller's state for a check); the smoke gains a `nodeguard` check and, with `SMOKE_SPARE=1`, a `spare` check (gw-0 moved onto the spare); the smoke's and restart's `pods` checks count 9 pods.
- **Host run and record** (Task 4): the smoke twice, without and with the spare.

**Tech Stack:** Go 1.27.1, bash, python3; new dependency `k8s.io/client-go` v0.37.0 (with `k8s.io/api` v0.37.0, already there); the 6d1 pins (kind v0.33.0, kubectl v1.37.0, `kindest/node:v1.37.0`, `busybox:1.37.0`).

**Spec:** `docs/superpowers/specs/2026-10-03-connection-session-core-design-rev6.md`: *Deployment requirements → Node-loss recovery* (l.72, R5S-O3) and *Disruption budgets* (l.68–71, R5S-O5); the failure table's node-loss row (l.422); *Tier 3 target* `local` (l.482–483); the Tier 3 node-loss and disruption-budget assertions (l.549–550, for 6d3b). Nothing here changes the spec; two spec questions are raised (choices 4 and 5).

Inputs: the roadmap's **#154** (6d3's shape, decided 2026-11-28, followed here), #149.3, #150, #151, #152, #153; Plan 6d1's and 6d2's *Execution Notes* (host facts).

**Premises checked in the prototype:**
- **Taint add and remove** (Task 1's tests, fake clientset): a gateway node lost past the threshold gets the taint and keeps its other taints; the False and Unknown statuses both count; a node lost for less, a node without a gateway pod, a gateway pod in another namespace or with another label, and a Ready node are left alone; a second round patches nothing; the threshold is inclusive on the injected clock; a Ready node loses the out-of-service key (any value or effect) and keeps its other taints; a NotReady node keeps it.
- **No feature gate in Kubernetes 1.37** (read in the v1.37.0 sources): `pkg/controller/podgc/gc_controller.go` force-deletes a terminating pod whose node is not Ready and has the `out-of-service` taint, every 20s (`gcCheckPeriod`), with no feature gate (`pkg/features/kube_features.go` has no out-of-service gate any more). The taint-eviction controller deletes a pod that does not tolerate a NoExecute taint at once; the gateway pods tolerate only `goim.io/role` and the default 300s `not-ready`/`unreachable`. So the chain needs no kubelet: taint, eviction (the pod terminating), PodGC's force delete within 20s, the StatefulSet's new `gw-k`.
- **When "NotReady" starts:** `node-monitor-grace-period` defaults to 50s in 1.37 (`pkg/controller/nodelifecycle/config/v1alpha1/defaults.go`): a frozen kubelet's node turns Ready=Unknown about 50s after the freeze, and its `lastTransitionTime` is then. nodeguard's threshold counts from there: taint ~2m50s after the freeze (+ ≤ 10s poll), pod gone ≤ 20s later.
- **Manifests:** the local overlay renders with the pinned kubectl: nodeguard on the control plane with its toleration, `imagePullPolicy: Never`, `goim:tier3`; both bindings' subject `nodeguard` in `im`; the cluster-scoped ClusterRole has no namespace.
- **kind config with the spare** decodes strictly with the pinned kind (as 6d1's check): 9 nodes, 7 labelled `goim.io/role: gateway`, the last also `goim.io/spare: "true"` with both NoSchedule taints.
- **The smoke's spare block** on a fake kubectl and docker (Task 3 Step 4): the `spare` check passes with the expected before/after strings.

**Premises not checked (kind only; the host run or 6d3b):**
- nodeguard in the cluster: in-cluster config, the RBAC enough for its two lists and the patch (Task 4: `listed` and no `errors`), the `resourceVersion` in the merge patch refused with a Conflict when the node changed (the API server's behaviour; the fake clientset does not check it; upstream's `PatchNodeTaints` relies on the same).
- `docker pause` of a kind node leads to Ready=Unknown after ~50s, and the chain above runs on it (6d3b).
- The spare: kind applies the node labels and both join taints; `goim.io/role=gateway,!goim.io/spare` and `--field-selector spec.unschedulable=false` select as intended; gw-0 lands on the spare once it is untainted and gw-0's node is cordoned (Task 4, `SMOKE_SPARE=1`).

**Traps and how this plan handles them:**
- **Taints have no merge key** (`Taints []Taint` has no `patchStrategy`), so a strategic merge patch replaces the whole list as well. nodeguard writes the whole list, from the node it listed, with that node's `resourceVersion` in the patch: a taint added in between (e.g. the node lifecycle controller's `unreachable`) makes the patch fail with a Conflict, and the next round sees it.
- **A lost node's controller:** nodeguard never runs beside a gateway pod (base anti-affinity); in kind it is on the control plane, which no scenario pauses or drains.
- **Untainting needs no gateway pod:** after the taint the node's gateway pod is gone, so the remove does not look at pods.
- **The smoke's and restart's `pods` checks** count every pod in `im`: nodeguard is the 9th (both changed to 9; otherwise both scenarios would fail).
- **Selectors that must not see the spare:** `t3_cluster_up`'s gateway pinning (6 nodes, `T3_GW_CPUS`) and the smoke's pinning check use `goim.io/role=gateway,!goim.io/spare`; the smoke's `ready` check compares the gateway pods' nodes with the schedulable gateway nodes (`--field-selector spec.unschedulable=false`), which is the same set without the spare. Without `T3_SPARE=1` nothing changes.
- **6d1's host facts:** compound checks as `$(A && B && echo true || echo false)` (the lint in `scripts/tier2/lib_test.sh` covers the new lines); images only through `t3_build`/`t3_cluster_up` (the binary is added to `t3_build`'s `go build`).

**Implementation choices this plan makes (proposed, to be decided by the user before execution, as #155):**
1. **A poll loop**, every 10s, two List calls, no state: the time lost is read from the Ready condition's `lastTransitionTime`, so a restarted nodeguard loses nothing. *Alt:* informers (watch) with in-memory timers: more code, and a restart resets the timers.
2. **The write is a JSON merge patch of the taint list with the listed `resourceVersion`** (RBAC verb `patch`; a Conflict waits for the next round). *Alt:* `Update` of the node (verb `update`; the same conflict behaviour, more sent).
3. **The taint is removed from any Ready node that has the `out-of-service` key**, whoever set it (the Kubernetes procedure: remove it once the node is back). *Alt:* only from nodes nodeguard tainted, marked by an annotation it sets in the same patch.
4. **No force-delete fallback in nodeguard:** a failed patch is logged and tried again every 10s; the spec's fallback (`kubectl delete pod --grace-period=0 --force`) stays an operator step. The API call that refuses a node patch would most likely refuse a pod delete too, and the fallback would add `pods: delete` to the RBAC. A spec follow-up names who does the fallback. *Alt:* nodeguard force-deletes the node's gateway pods when the patch fails (+ `delete` on pods).
5. **No limit on how many nodes are tainted:** every gateway node lost past the threshold is tainted (the spec sets no limit). Risk to note: if the control plane loses all nodes at once (its own network), every gateway pod is force-deleted while the old ones still serve; when the network is back their kubelets stop them, and all clients reconnect at once. A spec question. *Alt:* taint only while at most one gateway node is lost (the design's N−1), log the rest.
6. **Placement:** `base` has a required anti-affinity to gateway pods per hostname; the local overlay pins nodeguard to the control plane (nodeSelector and toleration), which no 6d3 scenario pauses or drains. *Alt:* the Logic node (6d3b's Logic drain would evict it and it would stay Pending).
7. **Namespace `im`** (the base's `namespace:` sets it for all), so the smoke's and restart's `pods` checks count 9. *Alt:* its own namespace, which needs a second kustomization.
8. **Errors are logged, nodeguard keeps running:** no metrics, no probe; a first-round log line (`nodeguard: first round nodes=N gateway_pods=M`) shows that its RBAC works. *Alt:* exit on an API error (restarts show it, but a short API outage would put the controller in CrashLoopBackOff exactly when it is needed).
9. **The spare node:** `kind-spare.yaml` is appended to `kind.yaml` when a scenario sets `T3_SPARE=1` (the last worker, so no node name moves); labels `goim.io/role: gateway` and `goim.io/spare: "true"`, taints `goim.io/role=gateway` and `goim.io/spare=true`, both NoSchedule; pinned at create to the shared set (`T2_CPUS_LOGIC`, 10,11,22,23: it runs only kubelet, kube-proxy and kindnet until the event). `t3_spare_untaint` and `t3_spare_pin NODE` are separate (#154.1: untainted when the scenario starts, pinned at the event). *Alt:* a full second kind config; the spare on a loadgen core.
10. **Host check:** the smoke twice: as it is (+ the `nodeguard` check), then with `SMOKE_SPARE=1`: after the deploy the spare is untainted and pinned to gw-0's node's core, that node cordoned and gw-0 deleted (`--grace-period=1`); gw-0 must come back Ready on the spare; the other checks run as before (gw-0 serves its share from the spare). About 2 × 2 minutes. *Alt:* the plain smoke only; the spare first used in 6d3b.

**Found while writing (for the user; none contradicts #154):**
- The `out-of-service` taint works on a frozen kubelet: eviction and PodGC run in the control plane and need only the node not Ready (see the premises). The 2-minute threshold starts ~50s after the freeze (the grace period), so in 6d3b "node NotReady to the new `gw-k` Ready" is measured from the Ready=Unknown transition, not from `docker pause`.
- With the spare untainted and the lost node tainted (`out-of-service` NoExecute and `unreachable` NoSchedule), the only node that meets gw-k's nodeSelector, toleration and anti-affinity is the spare: Task 4's `SMOKE_SPARE=1` run checks the same placement with a cordon instead of a loss.
- The spec (l.45) names `topologySpreadConstraints` for the gateways; the base manifests (6d1) use a required pod anti-affinity per hostname. With one gateway per node both give the same placement here; not changed in 6d3a.
- When the paused node is unpaused (6d3b), it shares its core with the spare that took it over; 6d3b records it.

**Branch:** `feat/plan6d3` (from `main` after 6d2's merge; #154 is `d15d234`). Execute from this plan's commit or later.

**Size:** 4 tasks; +147 `cmd/nodeguard/main.go`, +142 its test (Task 1); +103 manifests, +59/−4 `manifests_test.go`, Dockerfile 2 lines (Task 2); +18 `kind-spare.yaml`, +57/−7 `lib.sh`, +58/−3 `lib_test.sh`, +32/−7 `smoke.sh`, 1 line `restart.sh` (Task 3). The prototype `proto-6d3a` (`fece744`, `2b614fa` on `d15d234`) ran every dev step; its diff is the patch below, one line of context (`go.mod`/`go.sum` come from `go get` and `go mod tidy`). On the dev machine (2 cores, 2GB, no Docker): `make test` (race) and `go vet ./...` green; `make test-scripts` green (739 ok, exit 0); `go test ./cmd/nodeguard/` 4 tests and `./deploy/k8s/` 7 tests pass; `scripts/tier3/lib_test.sh` 80 ok (70 before); 14 mutations caught (5 Go, 3 manifest, 6 shell); the smoke's spare block on fakes as expected; the dev guard refuses the smoke (exit 2). **Replayed 2026-11-28** in a fresh worktree from `feat/plan6d3` at this plan's first commit: Tasks 1–3 as written give `proto-6d3a`'s tree (`git diff proto-6d3a -- go.mod go.sum cmd deploy scripts` empty), and the failing steps, the mutations and the dry run gave the same results. Everything in kind is unverified until the user's host run (Task 4).

## Global Constraints

- The dev machine never runs kind or Docker; `make test`, `go vet ./...`, `make test-scripts` stay green there.
- No change to the gateway or Logic code, the wire, Lua, `stack.sh` or `loadgen.sh`; the 6d2 `restart` scenario changes only its pod count.
- nodeguard: namespace `im`, gateway pods `app=gateway`, taint `node.kubernetes.io/out-of-service=nodeshutdown:NoExecute`, threshold flag `-threshold` default 2m (spec: "default 2 min, configurable"), poll 10s.
- RBAC exactly: nodes `list`, `patch` (ClusterRole); pods in `im` `list` (Role).
- Without `T3_SPARE=1` the kind cluster is 6d1's (8 nodes, same names and CPU sets).

## Review Focus

1. **The merge patch with `resourceVersion`** (not checkable on the fake clientset): a stale `resourceVersion` must give a Conflict, not overwrite. If the host shows a lost node tainted while its `unreachable` taint vanished, this is the cause.
2. **Status `Unknown` vs `False`:** both count as lost. A node whose kubelet reports `False` (e.g. disk pressure) but whose gateway serves is also tainted after 2 minutes; the spec says "NotReady", which is both.
3. **Placement checks** in the smoke: the `ready` check's schedulable gateway nodes, the pinning check's spare CPU set (`T3_GW_CPUS` of gw-0's node), and the `spare` check's strings.
4. **The first-round line** is logged once per process; `t3_nodeguard` reads `kubectl logs deployment/nodeguard` (the current pod). A restarted pod shows in `pods` (restarts > 0) and fails the check anyway.

Line 1 is read in Task 4 only if a taint is seen; 2–4 are pinned by Task 1's tests, Task 3's tests and Task 3 Step 4.

## File Structure

- `cmd/nodeguard/main.go`, `cmd/nodeguard/main_test.go` (new), `go.mod`, `go.sum` (Task 1).
- `deploy/k8s/base/nodeguard.yaml`, `deploy/k8s/overlays/local/nodeguard.yaml` (new), the two `kustomization.yaml`, `deploy/k8s/Dockerfile`, `deploy/k8s/manifests_test.go` (Task 2).
- `scripts/tier3/kind-spare.yaml` (new), `scripts/tier3/lib.sh`, `scripts/tier3/lib_test.sh`, `scripts/tier3/smoke.sh`, `scripts/tier3/restart.sh` (Task 3).
- This plan's *Execution Notes*, the roadmap's Plan 6 row and #155's outcome (Task 4).

---

### Task 1: nodeguard

**Files:**
- Create: `cmd/nodeguard/main.go`
- Test: `cmd/nodeguard/main_test.go` (`TestTaintsAGatewayNodeLostPastTheThreshold`, `TestTaintsAtTheThreshold`, `TestUntaintsAReadyNode`, `TestRunRefusesANonPositiveThreshold`)
- Modify: `go.mod`, `go.sum`

**Interfaces:**
- Produces: the binary `nodeguard` (flag `-threshold`, default 2m; in-cluster config only); log lines `nodeguard: start`, `nodeguard: first round nodes=N gateway_pods=M` (once), `nodeguard: taint added|removed node=…`, and `ERROR` lines for a failed list or patch.
- Consumed by: Task 2 (`command: ["/nodeguard"]`), Task 3 (`t3_build`, `t3_nodeguard` reads the log lines).

- [ ] **Step 1: The dependency and the tests**

Save the patch at the end of this task to a file in the session scratchpad (`PATCH`; `S` is the scratchpad). From the repository root:
```bash
go get k8s.io/client-go@v0.37.0
git apply --include=cmd/nodeguard/main_test.go PATCH
go mod tidy
```
(`go mod tidy` adds the fake clientset's dependencies; without it the next step fails on `go: updates to go.mod needed`.)

- [ ] **Step 2: Run them to see them fail**

Run: `go test -count=1 ./cmd/nodeguard/`
Expected: build failure: `undefined: guard` and `undefined: run`.

- [ ] **Step 3: The code**

```bash
git apply --include=cmd/nodeguard/main.go PATCH
go mod tidy
```
(The second `go mod tidy` changes nothing.)

- [ ] **Step 4: Run them to see them pass, and five mutations**

`gofmt -l cmd` empty; `go vet ./cmd/nodeguard/`; `go test -count=1 ./cmd/nodeguard/`: 4 tests PASS (the first build of client-go takes ~1.5 minutes on the dev machine). Then each mutation (a Python replace of one exact string), run, restore:
```bash
gmut() { cp "$1" "$S/g.bak"; python3 -c 'import sys; p, o, n = sys.argv[1:]; s = open(p).read(); assert s.count(o) == 1, o; open(p, "w").write(s.replace(o, n))' "$1" "$2" "$3" &&
  echo "$4: $(go test -count=1 "$5" 2>&1 | grep -- '--- FAIL' | awk '{print $3}' | paste -sd, -)"; cp "$S/g.bak" "$1"; }
M=cmd/nodeguard/main.go
gmut $M '!tainted && gateway[n.Name] && ' '!tainted && ' gateway ./cmd/nodeguard/
gmut $M '>= g.threshold' '> g.threshold' threshold ./cmd/nodeguard/
gmut $M 'case c.Status == corev1.ConditionTrue && tainted:' 'case tainted && c.Status != corev1.ConditionUnknown:' ready ./cmd/nodeguard/
gmut $M 'append(slices.Clone(n.Spec.Taints), outOfService)' '[]corev1.Taint{outOfService}' keep ./cmd/nodeguard/
gmut $M 'c.Status != corev1.ConditionTrue && !tainted' 'c.Status == corev1.ConditionUnknown && !tainted' false ./cmd/nodeguard/
git status --short
```
Expected: `gateway: TestTaintsAGatewayNodeLostPastTheThreshold`, `threshold: TestTaintsAtTheThreshold`, `ready: TestTaintsAGatewayNodeLostPastTheThreshold`, `keep: TestTaintsAGatewayNodeLostPastTheThreshold`, `false: TestTaintsAGatewayNodeLostPastTheThreshold`. `git status` shows `go.mod`, `go.sum` modified and `cmd/nodeguard/` new (and nothing else but an untracked `.cache` link in a worktree).

- [ ] **Step 5: Commit**

`git add go.mod go.sum cmd/nodeguard`, commit `feat(nodeguard): taint lost gateway nodes out-of-service`, `Refs: R5S-O3, #149, #154, Plan 6d3a`. `git diff proto-6d3a -- go.mod go.sum cmd` is empty.

**The patch (Tasks 1–3):**

````diff
diff --git a/cmd/nodeguard/main.go b/cmd/nodeguard/main.go
new file mode 100644
index 0000000..d9fbce5
--- /dev/null
+++ b/cmd/nodeguard/main.go
@@ -0,0 +1,147 @@
+// Command nodeguard is the node-loss controller (spec: Deployment
+// requirements, node-loss recovery, R5S-O3; Plan 6d3a). A node that runs a
+// gateway pod and has been NotReady longer than -threshold gets the taint
+// node.kubernetes.io/out-of-service=nodeshutdown:NoExecute: Kubernetes
+// then deletes the pod and the StatefulSet recreates gw-k on another node.
+// The taint is removed once the node is Ready again.
+package main
+
+import (
+	"context"
+	"encoding/json"
+	"errors"
+	"flag"
+	"log/slog"
+	"os"
+	"os/signal"
+	"slices"
+	"syscall"
+	"time"
+
+	corev1 "k8s.io/api/core/v1"
+	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
+	"k8s.io/apimachinery/pkg/types"
+	"k8s.io/client-go/kubernetes"
+	"k8s.io/client-go/rest"
+)
+
+const (
+	namespace       = "im"
+	gatewaySelector = "app=gateway"
+	interval        = 10 * time.Second
+)
+
+var outOfService = corev1.Taint{Key: corev1.TaintNodeOutOfService, Value: "nodeshutdown", Effect: corev1.TaintEffectNoExecute}
+
+func main() {
+	if err := run(os.Args[1:]); err != nil {
+		slog.Error("nodeguard: exit", "err", err)
+		os.Exit(1)
+	}
+}
+
+func run(args []string) error {
+	fs := flag.NewFlagSet("nodeguard", flag.ContinueOnError)
+	threshold := fs.Duration("threshold", 2*time.Minute, "taint a gateway node that has been NotReady longer than this (the node-loss threshold)")
+	if err := fs.Parse(args); err != nil {
+		return err
+	}
+	if *threshold <= 0 {
+		return errors.New("-threshold must be positive")
+	}
+	cfg, err := rest.InClusterConfig()
+	if err != nil {
+		return err
+	}
+	client, err := kubernetes.NewForConfig(cfg)
+	if err != nil {
+		return err
+	}
+	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
+	defer stop()
+	slog.Info("nodeguard: start", "threshold", *threshold, "interval", interval)
+	g := &guard{client: client, threshold: *threshold, now: time.Now}
+	for {
+		g.round(ctx)
+		select {
+		case <-ctx.Done():
+			return nil
+		case <-time.After(interval):
+		}
+	}
+}
+
+type guard struct {
+	client    kubernetes.Interface
+	threshold time.Duration
+	now       func() time.Time
+	listed    bool // a round has listed the nodes and the gateway pods
+}
+
+// round lists the nodes and the gateway pods once, taints each gateway
+// node lost longer than the threshold and untaints each Ready node. The
+// time lost counts from the Ready condition's last transition, so a
+// restarted nodeguard keeps it. An error is logged; the next round retries.
+func (g *guard) round(ctx context.Context) {
+	nodes, err := g.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
+	if err != nil {
+		slog.Error("nodeguard: list nodes", "err", err)
+		return
+	}
+	pods, err := g.client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: gatewaySelector})
+	if err != nil {
+		slog.Error("nodeguard: list gateway pods", "err", err)
+		return
+	}
+	if !g.listed {
+		g.listed = true
+		slog.Info("nodeguard: first round", "nodes", len(nodes.Items), "gateway_pods", len(pods.Items))
+	}
+	gateway := map[string]bool{}
+	for _, p := range pods.Items {
+		gateway[p.Spec.NodeName] = true
+	}
+	for i := range nodes.Items {
+		n := &nodes.Items[i]
+		c := readyCondition(n)
+		if c == nil {
+			continue
+		}
+		tainted := slices.ContainsFunc(n.Spec.Taints, isOutOfService)
+		switch {
+		case c.Status == corev1.ConditionTrue && tainted:
+			g.setTaints(ctx, n, slices.DeleteFunc(slices.Clone(n.Spec.Taints), isOutOfService), "removed")
+		case c.Status != corev1.ConditionTrue && !tainted && gateway[n.Name] && g.now().Sub(c.LastTransitionTime.Time) >= g.threshold:
+			g.setTaints(ctx, n, append(slices.Clone(n.Spec.Taints), outOfService), "added")
+		}
+	}
+}
+
+func readyCondition(n *corev1.Node) *corev1.NodeCondition {
+	for i := range n.Status.Conditions {
+		if n.Status.Conditions[i].Type == corev1.NodeReady {
+			return &n.Status.Conditions[i]
+		}
+	}
+	return nil
+}
+
+func isOutOfService(t corev1.Taint) bool { return t.Key == corev1.TaintNodeOutOfService }
+
+// setTaints replaces the node's taints by a merge patch that carries the
+// listed resourceVersion: a node changed since the list is not patched
+// (Conflict), and the next round sees the change.
+func (g *guard) setTaints(ctx context.Context, n *corev1.Node, taints []corev1.Taint, what string) {
+	patch, err := json.Marshal(map[string]any{
+		"metadata": map[string]any{"resourceVersion": n.ResourceVersion},
+		"spec":     map[string]any{"taints": taints},
+	})
+	if err == nil {
+		_, err = g.client.CoreV1().Nodes().Patch(ctx, n.Name, types.MergePatchType, patch, metav1.PatchOptions{})
+	}
+	if err != nil {
+		slog.Error("nodeguard: taint not "+what, "node", n.Name, "err", err)
+		return
+	}
+	slog.Info("nodeguard: taint "+what, "node", n.Name, "taint", outOfService.ToString())
+}
diff --git a/cmd/nodeguard/main_test.go b/cmd/nodeguard/main_test.go
new file mode 100644
index 0000000..90fd00d
--- /dev/null
+++ b/cmd/nodeguard/main_test.go
@@ -0,0 +1,142 @@
+package main
+
+import (
+	"context"
+	"slices"
+	"testing"
+	"time"
+
+	corev1 "k8s.io/api/core/v1"
+	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
+	"k8s.io/apimachinery/pkg/runtime"
+	"k8s.io/client-go/kubernetes/fake"
+)
+
+var t0 = time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
+
+// node: a node whose Ready condition has had status since t0 + at.
+func node(name string, status corev1.ConditionStatus, at time.Duration, taints ...corev1.Taint) *corev1.Node {
+	return &corev1.Node{
+		ObjectMeta: metav1.ObjectMeta{Name: name},
+		Spec:       corev1.NodeSpec{Taints: taints},
+		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
+			{Type: corev1.NodeReady, Status: status, LastTransitionTime: metav1.NewTime(t0.Add(at))},
+		}},
+	}
+}
+
+func pod(ns, name, app, nodeName string) *corev1.Pod {
+	return &corev1.Pod{
+		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{"app": app}},
+		Spec:       corev1.PodSpec{NodeName: nodeName},
+	}
+}
+
+var gatewayTaint = corev1.Taint{Key: "goim.io/role", Value: "gateway", Effect: corev1.TaintEffectNoSchedule}
+
+// taints returns each node's taint keys; patches counts the node patches.
+func state(t *testing.T, c *fake.Clientset) (taints map[string][]string, patches int) {
+	t.Helper()
+	nodes, err := c.CoreV1().Nodes().List(context.Background(), metav1.ListOptions{})
+	if err != nil {
+		t.Fatal(err)
+	}
+	taints = map[string][]string{}
+	for _, n := range nodes.Items {
+		taints[n.Name] = []string{}
+		for _, x := range n.Spec.Taints {
+			taints[n.Name] = append(taints[n.Name], x.Key+"="+x.Value+":"+string(x.Effect))
+		}
+	}
+	for _, a := range c.Actions() {
+		if a.GetVerb() == "patch" && a.GetResource().Resource == "nodes" {
+			patches++
+		}
+	}
+	return taints, patches
+}
+
+// Only a node that runs a gateway pod (namespace im, app=gateway) and has
+// been NotReady (False or Unknown) for the threshold is tainted; its other
+// taints stay. A second round changes nothing.
+func TestTaintsAGatewayNodeLostPastTheThreshold(t *testing.T) {
+	c := fake.NewClientset([]runtime.Object{
+		node("lost", corev1.ConditionUnknown, 0, gatewayTaint),
+		node("false", corev1.ConditionFalse, 0),
+		node("recent", corev1.ConditionUnknown, 61*time.Second),
+		node("no-gateway", corev1.ConditionUnknown, 0),
+		node("other-ns", corev1.ConditionUnknown, 0),
+		node("other-app", corev1.ConditionUnknown, 0),
+		node("ready", corev1.ConditionTrue, 0),
+		pod("im", "gw-0", "gateway", "lost"), pod("im", "gw-1", "gateway", "false"),
+		pod("im", "gw-2", "gateway", "recent"), pod("im", "gw-3", "gateway", "ready"),
+		pod("other", "gw-4", "gateway", "other-ns"), pod("im", "logic-1", "logic", "other-app"),
+	}...)
+	g := &guard{client: c, threshold: 2 * time.Minute, now: func() time.Time { return t0.Add(3 * time.Minute) }}
+	g.round(context.Background())
+	taints, patches := state(t, c)
+	oos := "node.kubernetes.io/out-of-service=nodeshutdown:NoExecute"
+	want := map[string][]string{"lost": {"goim.io/role=gateway:NoSchedule", oos}, "false": {oos},
+		"recent": {}, "no-gateway": {}, "other-ns": {}, "other-app": {}, "ready": {}}
+	for n, w := range want {
+		if !slices.Equal(taints[n], w) {
+			t.Errorf("node %s: taints %v, want %v", n, taints[n], w)
+		}
+	}
+	if patches != 2 {
+		t.Errorf("%d node patches, want 2", patches)
+	}
+	g.round(context.Background())
+	if _, p := state(t, c); p != 2 {
+		t.Errorf("after a second round %d node patches, want still 2", p)
+	}
+}
+
+// The threshold counts on the injected clock from the Ready condition's
+// last transition: not at threshold - 1s, at the threshold.
+func TestTaintsAtTheThreshold(t *testing.T) {
+	c := fake.NewClientset(node("n", corev1.ConditionUnknown, 0), pod("im", "gw-0", "gateway", "n"))
+	now := t0.Add(2*time.Minute - time.Second)
+	g := &guard{client: c, threshold: 2 * time.Minute, now: func() time.Time { return now }}
+	g.round(context.Background())
+	if taints, _ := state(t, c); len(taints["n"]) != 0 {
+		t.Fatalf("tainted %v before the threshold", taints["n"])
+	}
+	now = now.Add(time.Second)
+	g.round(context.Background())
+	if taints, _ := state(t, c); len(taints["n"]) != 1 {
+		t.Fatalf("taints %v at the threshold, want the out-of-service one", taints["n"])
+	}
+}
+
+// A Ready node loses the out-of-service taint (any value: the key is
+// ours to remove), with or without a gateway pod, and keeps its others; a
+// NotReady node keeps it.
+func TestUntaintsAReadyNode(t *testing.T) {
+	oos := corev1.Taint{Key: corev1.TaintNodeOutOfService, Value: "nodeshutdown", Effect: corev1.TaintEffectNoExecute}
+	other := corev1.Taint{Key: corev1.TaintNodeOutOfService, Value: "x", Effect: corev1.TaintEffectNoSchedule}
+	c := fake.NewClientset(
+		node("back", corev1.ConditionTrue, 5*time.Minute, gatewayTaint, oos),
+		node("back-other", corev1.ConditionTrue, 0, other),
+		node("still-lost", corev1.ConditionUnknown, 0, oos),
+		pod("im", "gw-0", "gateway", "back"))
+	g := &guard{client: c, threshold: 2 * time.Minute, now: func() time.Time { return t0.Add(10 * time.Minute) }}
+	g.round(context.Background())
+	taints, patches := state(t, c)
+	want := map[string][]string{"back": {"goim.io/role=gateway:NoSchedule"}, "back-other": {},
+		"still-lost": {"node.kubernetes.io/out-of-service=nodeshutdown:NoExecute"}}
+	for n, w := range want {
+		if !slices.Equal(taints[n], w) {
+			t.Errorf("node %s: taints %v, want %v", n, taints[n], w)
+		}
+	}
+	if patches != 2 {
+		t.Errorf("%d node patches, want 2", patches)
+	}
+}
+
+func TestRunRefusesANonPositiveThreshold(t *testing.T) {
+	if err := run([]string{"-threshold=0s"}); err == nil || err.Error() != "-threshold must be positive" {
+		t.Errorf("run(-threshold=0s) = %v, want the threshold refused", err)
+	}
+}
diff --git a/deploy/k8s/Dockerfile b/deploy/k8s/Dockerfile
index 3ae3281..a570ccd 100644
--- a/deploy/k8s/Dockerfile
+++ b/deploy/k8s/Dockerfile
@@ -1,4 +1,4 @@
-# The gateway and Logic, built static on the host (Plan 6d1, t3_build).
+# The gateway, Logic and nodeguard, built static on the host (Plan 6d1, t3_build).
 FROM scratch
-COPY gateway logic /
+COPY gateway logic nodeguard /
 USER 65532:65532
diff --git a/deploy/k8s/base/kustomization.yaml b/deploy/k8s/base/kustomization.yaml
index d779736..94369d9 100644
--- a/deploy/k8s/base/kustomization.yaml
+++ b/deploy/k8s/base/kustomization.yaml
@@ -11 +11,2 @@ resources:
   - netpol.yaml
+  - nodeguard.yaml
diff --git a/deploy/k8s/base/nodeguard.yaml b/deploy/k8s/base/nodeguard.yaml
new file mode 100644
index 0000000..9ba9334
--- /dev/null
+++ b/deploy/k8s/base/nodeguard.yaml
@@ -0,0 +1,85 @@
+# The node-loss controller (R5S-O3, cmd/nodeguard): it lists the nodes and
+# the gateway pods and patches node taints, nothing else. It never runs
+# beside a gateway: a lost node would take its own controller with it.
+apiVersion: v1
+kind: ServiceAccount
+metadata:
+  name: nodeguard
+---
+apiVersion: rbac.authorization.k8s.io/v1
+kind: ClusterRole
+metadata:
+  name: goim-nodeguard
+rules:
+  - apiGroups: [""]
+    resources: ["nodes"]
+    verbs: ["list", "patch"]
+---
+apiVersion: rbac.authorization.k8s.io/v1
+kind: ClusterRoleBinding
+metadata:
+  name: goim-nodeguard
+roleRef:
+  apiGroup: rbac.authorization.k8s.io
+  kind: ClusterRole
+  name: goim-nodeguard
+subjects:
+  - kind: ServiceAccount
+    name: nodeguard
+    namespace: im
+---
+apiVersion: rbac.authorization.k8s.io/v1
+kind: Role
+metadata:
+  name: nodeguard
+rules:
+  - apiGroups: [""]
+    resources: ["pods"]
+    verbs: ["list"]
+---
+apiVersion: rbac.authorization.k8s.io/v1
+kind: RoleBinding
+metadata:
+  name: nodeguard
+roleRef:
+  apiGroup: rbac.authorization.k8s.io
+  kind: Role
+  name: nodeguard
+subjects:
+  - kind: ServiceAccount
+    name: nodeguard
+    namespace: im
+---
+apiVersion: apps/v1
+kind: Deployment
+metadata:
+  name: nodeguard
+spec:
+  replicas: 1
+  selector:
+    matchLabels:
+      app: nodeguard
+  template:
+    metadata:
+      labels:
+        app: nodeguard
+    spec:
+      serviceAccountName: nodeguard
+      securityContext:
+        runAsNonRoot: true
+        runAsUser: 65532
+      affinity:
+        podAntiAffinity:
+          requiredDuringSchedulingIgnoredDuringExecution:
+            - labelSelector:
+                matchLabels:
+                  app: gateway
+              topologyKey: kubernetes.io/hostname
+      containers:
+        - name: nodeguard
+          image: goim
+          command: ["/nodeguard"]
+          resources:
+            requests:
+              cpu: 10m
+              memory: 32Mi
diff --git a/deploy/k8s/manifests_test.go b/deploy/k8s/manifests_test.go
index 5aa1d03..607a27b 100644
--- a/deploy/k8s/manifests_test.go
+++ b/deploy/k8s/manifests_test.go
@@ -10,2 +10,3 @@ import (
 	"path/filepath"
+	"reflect"
 	"slices"
@@ -18,2 +19,3 @@ import (
 	policyv1 "k8s.io/api/policy/v1"
+	rbacv1 "k8s.io/api/rbac/v1"
 	"sigs.k8s.io/yaml"
@@ -27,2 +29,5 @@ var kinds = map[string]func() any{
 	"NetworkPolicy":           func() any { return &networkingv1.NetworkPolicy{} },
+	"ServiceAccount":          func() any { return &corev1.ServiceAccount{} },
+	"ClusterRole":             func() any { return &rbacv1.ClusterRole{} }, "Role": func() any { return &rbacv1.Role{} },
+	"ClusterRoleBinding": func() any { return &rbacv1.ClusterRoleBinding{} }, "RoleBinding": func() any { return &rbacv1.RoleBinding{} },
 }
@@ -70,5 +75,14 @@ func only[T any](docs []any) (out []T) {
 
+func deployment(docs []any, name string) (out []*appsv1.Deployment) {
+	for _, d := range only[*appsv1.Deployment](docs) {
+		if d.Name == name {
+			out = append(out, d)
+		}
+	}
+	return out
+}
+
 func TestManifestsDecodeStrictly(t *testing.T) {
-	if n := len(load(t, ".")); n != 14 {
-		t.Fatalf("%d documents, want the base's 11 and the local overlay's 3", n)
+	if n := len(load(t, ".")); n != 21 {
+		t.Fatalf("%d documents, want the base's 17 and the local overlay's 4", n)
 	}
@@ -123,3 +137,3 @@ func TestDisruptionBudgets(t *testing.T) {
 	}
-	hpa, dep := only[*autoscalingv2.HorizontalPodAutoscaler](docs), only[*appsv1.Deployment](docs)
+	hpa, dep := only[*autoscalingv2.HorizontalPodAutoscaler](docs), deployment(docs, "logic")
 	if len(hpa) != 1 || hpa[0].Spec.MinReplicas == nil || len(dep) != 1 || dep[0].Spec.Replicas == nil {
@@ -159,3 +173,3 @@ func TestGatewayPods(t *testing.T) {
 	specs := []corev1.PodSpec{pod}
-	for _, d := range only[*appsv1.Deployment](docs) {
+	for _, d := range deployment(docs, "logic") {
 		specs = append(specs, d.Spec.Template.Spec)
@@ -201 +215,42 @@ func TestAdminPortPolicy(t *testing.T) {
 }
+
+// R5S-O3: nodeguard lists the nodes and the im pods and patches nodes,
+// nothing more; one replica under its own ServiceAccount, never on a node
+// with a gateway pod, at the default threshold (2 min).
+func TestNodeGuard(t *testing.T) {
+	docs := load(t, "base")
+	nodes := []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"nodes"}, Verbs: []string{"list", "patch"}}}
+	pods := []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: []string{"list"}}}
+	cr, r := only[*rbacv1.ClusterRole](docs), only[*rbacv1.Role](docs)
+	if len(cr) != 1 || !reflect.DeepEqual(cr[0].Rules, nodes) || len(r) != 1 || !reflect.DeepEqual(r[0].Rules, pods) {
+		t.Errorf("ClusterRoles %+v, Roles %+v; want one each, rules %+v and %+v", cr, r, nodes, pods)
+	}
+	sa := []rbacv1.Subject{{Kind: "ServiceAccount", Name: "nodeguard", Namespace: "im"}}
+	crb, rb := only[*rbacv1.ClusterRoleBinding](docs), only[*rbacv1.RoleBinding](docs)
+	if len(crb) != 1 || len(cr) != 1 || crb[0].RoleRef.Kind != "ClusterRole" || crb[0].RoleRef.Name != cr[0].Name || !reflect.DeepEqual(crb[0].Subjects, sa) {
+		t.Errorf("ClusterRoleBindings %+v, want one of the ClusterRole to %+v", crb, sa)
+	}
+	if len(rb) != 1 || len(r) != 1 || rb[0].RoleRef.Kind != "Role" || rb[0].RoleRef.Name != r[0].Name || !reflect.DeepEqual(rb[0].Subjects, sa) {
+		t.Errorf("RoleBindings %+v, want one of the Role to %+v", rb, sa)
+	}
+	if s := only[*corev1.ServiceAccount](docs); len(s) != 1 || s[0].Name != "nodeguard" {
+		t.Errorf("ServiceAccounts %+v, want nodeguard", s)
+	}
+	d := deployment(docs, "nodeguard")
+	if len(d) != 1 || d[0].Spec.Replicas == nil || *d[0].Spec.Replicas != 1 {
+		t.Fatalf("want one Deployment nodeguard with 1 replica, got %+v", d)
+	}
+	pod := d[0].Spec.Template.Spec
+	if pod.ServiceAccountName != "nodeguard" || !slices.Equal(pod.Containers[0].Command, []string{"/nodeguard"}) || len(pod.Containers[0].Args) != 0 {
+		t.Errorf("nodeguard pod: ServiceAccount %q, command %v, args %v; want nodeguard, /nodeguard, none",
+			pod.ServiceAccountName, pod.Containers[0].Command, pod.Containers[0].Args)
+	}
+	var terms []corev1.PodAffinityTerm
+	if a := pod.Affinity; a != nil && a.PodAntiAffinity != nil {
+		terms = a.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution
+	}
+	if len(terms) != 1 || terms[0].TopologyKey != "kubernetes.io/hostname" || terms[0].LabelSelector == nil ||
+		!reflect.DeepEqual(terms[0].LabelSelector.MatchLabels, map[string]string{"app": "gateway"}) {
+		t.Errorf("nodeguard anti-affinity %+v, want required, app=gateway, per hostname", terms)
+	}
+}
diff --git a/deploy/k8s/overlays/local/kustomization.yaml b/deploy/k8s/overlays/local/kustomization.yaml
index 0bf8348..d01acca 100644
--- a/deploy/k8s/overlays/local/kustomization.yaml
+++ b/deploy/k8s/overlays/local/kustomization.yaml
@@ -14 +14,2 @@ patches:
   - path: logic.yaml
+  - path: nodeguard.yaml
diff --git a/deploy/k8s/overlays/local/nodeguard.yaml b/deploy/k8s/overlays/local/nodeguard.yaml
new file mode 100644
index 0000000..87803eb
--- /dev/null
+++ b/deploy/k8s/overlays/local/nodeguard.yaml
@@ -0,0 +1,16 @@
+# On the control plane: never lost, paused or drained in a Tier 3 run.
+apiVersion: apps/v1
+kind: Deployment
+metadata:
+  name: nodeguard
+spec:
+  template:
+    spec:
+      nodeSelector:
+        node-role.kubernetes.io/control-plane: ""
+      tolerations:
+        - key: node-role.kubernetes.io/control-plane
+          effect: NoSchedule
+      containers:
+        - name: nodeguard
+          imagePullPolicy: Never
diff --git a/scripts/tier3/kind-spare.yaml b/scripts/tier3/kind-spare.yaml
new file mode 100644
index 0000000..9ee5f9a
--- /dev/null
+++ b/scripts/tier3/kind-spare.yaml
@@ -0,0 +1,18 @@
+  # Appended to kind.yaml when T3_SPARE=1 (Plan 6d3, #154.1): the spare
+  # gateway node. goim.io/spare keeps gateways off it until a scenario
+  # removes that taint (t3_spare_untaint).
+  - role: worker
+    labels:
+      goim.io/role: gateway
+      goim.io/spare: "true"
+    kubeadmConfigPatches:
+      - |
+        kind: JoinConfiguration
+        nodeRegistration:
+          taints:
+            - key: goim.io/role
+              value: gateway
+              effect: NoSchedule
+            - key: goim.io/spare
+              value: "true"
+              effect: NoSchedule
diff --git a/scripts/tier3/lib.sh b/scripts/tier3/lib.sh
index 4e55a6d..2595cd6 100644
--- a/scripts/tier3/lib.sh
+++ b/scripts/tier3/lib.sh
@@ -8,2 +8,4 @@
 # TIER3_SCALE (default 0.15: the per-gateway cap is 250k x scale).
+# A scenario sets T3_SPARE=1 before t3_cluster_up for the spare gateway
+# node (Plan 6d3, #154.1).
 
@@ -57,3 +59,3 @@ t3_build() {
   mkdir -p "$T2_OUT/image"
-  CGO_ENABLED=0 go build -trimpath -o "$T2_OUT/image/" ./cmd/gateway ./cmd/logic || return 1
+  CGO_ENABLED=0 go build -trimpath -o "$T2_OUT/image/" ./cmd/gateway ./cmd/logic ./cmd/nodeguard || return 1
   docker build -q -t goim:tier3 -f deploy/k8s/Dockerfile "$T2_OUT/image" || return 1
@@ -77,4 +79,12 @@ t3_stop() {
 
-# t3_cluster_up: a fresh cluster, nodes pinned before our pods start.
-# Sets T3_BRIDGE (the kind bridge) and T3_HOST (its address).
+# t3_kind_config FILE: kind.yaml, plus the spare node (kind-spare.yaml,
+# the last worker) when T3_SPARE=1.
+t3_kind_config() {
+  cat scripts/tier3/kind.yaml >"$1" || return 1
+  [ "${T3_SPARE:-0}" != 1 ] || cat scripts/tier3/kind-spare.yaml >>"$1"
+}
+
+# t3_cluster_up: a fresh cluster, nodes pinned before our pods start (the
+# spare on the shared set). Sets T3_BRIDGE (the kind bridge) and T3_HOST
+# (its address).
 t3_cluster_up() {
@@ -82,5 +92,6 @@ t3_cluster_up() {
   kind delete cluster --name "$T3_CLUSTER" >/dev/null 2>&1
-  kind create cluster --name "$T3_CLUSTER" --image "$T3_NODE_IMAGE" --config scripts/tier3/kind.yaml --wait 0s || return 1
+  t3_kind_config "$T2_OUT/kind.yaml" || return 1
+  kind create cluster --name "$T3_CLUSTER" --image "$T3_NODE_IMAGE" --config "$T2_OUT/kind.yaml" --wait 0s || return 1
   local i=0 n
-  for n in $(kubectl get nodes -l goim.io/role=gateway -o name | sort -V); do
+  for n in $(kubectl get nodes -l 'goim.io/role=gateway,!goim.io/spare' -o name | sort -V); do
     docker update --cpuset-cpus "${T3_GW_CPUS[i]}" "${n#node/}" >/dev/null || return 1
@@ -89,3 +100,3 @@ t3_cluster_up() {
   [ "$i" -eq 6 ] || { echo "tier3: $i gateway nodes, want 6" >&2; return 1; }
-  for n in $(kubectl get nodes -l 'goim.io/role!=gateway' -o name); do
+  for n in $(kubectl get nodes -l 'goim.io/role!=gateway' -o name) $(kubectl get nodes -l goim.io/spare -o name); do
     docker update --cpuset-cpus "$T2_CPUS_LOGIC" "${n#node/}" >/dev/null || return 1
@@ -162,3 +173,4 @@ t3_deploy() {
   kubectl apply -f "$k/rendered.yaml" -f "$k/noise-keys.yaml" >"$k/apply.log" || return 1
-  kubectl -n im rollout status statefulset/gw --timeout=300s && kubectl -n im rollout status deployment/logic --timeout=300s
+  kubectl -n im rollout status statefulset/gw --timeout=300s && kubectl -n im rollout status deployment/logic --timeout=300s &&
+    kubectl -n im rollout status deployment/nodeguard --timeout=120s
 }
@@ -518 +530,39 @@ t3_logic_kicks() {
 }
+
+# ---- Node loss: the controller and the spare node (Plan 6d3a, #154) ----
+
+# t3_nodeguard: the controller's state: {"pods": ["node ready restarts",
+# ...], "listed" (its log has a first round: it can list nodes and
+# pods), "errors" (its log's ERROR lines), "out_of_service" (the nodes
+# with the node.kubernetes.io/out-of-service taint)}.
+t3_nodeguard() {
+  local pods log nodes
+  pods=$(kubectl -n im get pods -l app=nodeguard -o jsonpath='{range .items[*]}{.spec.nodeName} {.status.containerStatuses[0].ready} {.status.containerStatuses[0].restartCount}{"\n"}{end}')
+  log=$(kubectl -n im logs deployment/nodeguard 2>&1)
+  nodes=$(kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name} {.spec.taints[*].key}{"\n"}{end}')
+  python3 - "$pods" "$log" "$nodes" <<'PY'
+import json, sys
+pods, log, nodes = sys.argv[1:]
+print(json.dumps({"pods": pods.splitlines(), "listed": "nodeguard: first round" in log,
+                  "errors": [l for l in log.splitlines() if " ERROR " in l],
+                  "out_of_service": [l.split()[0] for l in nodes.splitlines() if "node.kubernetes.io/out-of-service" in l]}))
+PY
+}
+
+# t3_spare: the spare node's name (empty without one).
+t3_spare() { kubectl get nodes -l goim.io/spare -o jsonpath='{.items[*].metadata.name}'; }
+
+# t3_spare_untaint: gateways may land on the spare node.
+t3_spare_untaint() {
+  local s
+  s=$(t3_spare) && [ -n "$s" ] || return 1
+  kubectl taint node "$s" goim.io/spare:NoSchedule- >/dev/null
+}
+
+# t3_spare_pin NODE: the spare node on NODE's CPU set (NODE is lost or
+# drained, so its core is idle; #154.1).
+t3_spare_pin() {
+  local s c
+  s=$(t3_spare) && [ -n "$s" ] && c=$(docker inspect -f '{{.HostConfig.CpusetCpus}}' "$1") && [ -n "$c" ] || return 1
+  docker update --cpuset-cpus "$c" "$s" >/dev/null
+}
diff --git a/scripts/tier3/lib_test.sh b/scripts/tier3/lib_test.sh
index e2f8dc7..6a3fb80 100755
--- a/scripts/tier3/lib_test.sh
+++ b/scripts/tier3/lib_test.sh
@@ -61,7 +61,9 @@ print(json.dumps({
   "client": has("Service", "gateway-client", "type: NodePort", "nodePort: 30800"),
-  "ns": all("namespace: im" in d for d in docs if "kind: Namespace" not in d)}))
+  "guard": has("Deployment", "nodeguard", "image: goim:tier3", "imagePullPolicy: Never", "serviceAccountName: nodeguard",
+               "node-role.kubernetes.io/control-plane: \"\"", "key: node-role.kubernetes.io/control-plane"),
+  "ns": all("namespace: im" in d for d in docs if not re.search(r"^kind: (Namespace|ClusterRole)$", d, re.M))}))
 PY
 )
-expect "overlay: config, gateways, Logic, client NodePort, namespace" "$r" \
-  '{"config": true, "gw": true, "logic": true, "client": true, "ns": true}'
+expect "overlay: config, gateways, Logic, client NodePort, nodeguard, namespace" "$r" \
+  '{"config": true, "gw": true, "logic": true, "client": true, "guard": true, "ns": true}'
 
@@ -76,2 +78,18 @@ contains "kind.yaml: a typo is refused" "$out" "field labelz not found"
 
+# t3_kind_config: kind.yaml as it is, or with the spare node last.
+t3_kind_config "$tmp/kind0.yaml"; expect "kind config: no spare is kind.yaml" "$(cmp "$tmp/kind0.yaml" scripts/tier3/kind.yaml && echo same)" same
+T3_SPARE=1 t3_kind_config "$tmp/kind1.yaml"
+out=$(KIND_EXPERIMENTAL_PROVIDER=docker PATH=$tmp/bin:$PATH "$K8S/kind" create cluster --name t3-test --config "$tmp/kind1.yaml" 2>&1)
+contains "kind config: the spare decodes, kind goes on to docker" "$out" "docker info"
+r=$(python3 - "$tmp/kind1.yaml" <<'PY'
+import sys, yaml
+n = yaml.safe_load(open(sys.argv[1]))["nodes"]
+s = n[-1]
+taints = yaml.safe_load(s["kubeadmConfigPatches"][0])["nodeRegistration"]["taints"]
+print(len(n), [x.get("labels", {}).get("goim.io/role") for x in n].count("gateway"), s["labels"], [(t["key"], t["effect"]) for t in taints])
+PY
+)
+expect "kind config: 9 nodes, the 7th gateway node last, both taints" "$r" \
+  "9 7 {'goim.io/role': 'gateway', 'goim.io/spare': 'true'} [('goim.io/role', 'NoSchedule'), ('goim.io/spare', 'NoSchedule')]"
+
 # t3_balance: within 10% of the mean (#150.3).
@@ -253,2 +271,39 @@ expect "logic kicks: a pod that does not answer" "$(t3_logic_kicks a c)" null
 
+# t3_nodeguard with a fake kubectl: its pod, its log, the nodes' taints.
+mkdir -p "$tmp/guard"
+cat >"$tmp/guard/kubectl" <<'K'
+#!/bin/sh
+case "$*" in
+  *"get pods -l app=nodeguard"*) echo "goim-t3-control-plane true 0" ;;
+  *logs*) [ -n "${NOLOG:-}" ] || printf '2026/11/28 12:00:00 INFO nodeguard: start threshold=2m0s\n2026/11/28 12:00:00 INFO nodeguard: first round nodes=8 gateway_pods=6\n2026/11/28 12:00:10 ERROR nodeguard: list nodes err=x\n' ;;
+  *"get nodes"*) printf 'goim-t3-control-plane node-role.kubernetes.io/control-plane\ngoim-t3-worker goim.io/role node.kubernetes.io/out-of-service\ngoim-t3-worker7 \n' ;;
+esac
+K
+chmod +x "$tmp/guard/kubectl"
+expect "nodeguard: pods, first round, errors, tainted nodes" "$(PATH=$tmp/guard:$PATH t3_nodeguard)" \
+  '{"pods": ["goim-t3-control-plane true 0"], "listed": true, "errors": ["2026/11/28 12:00:10 ERROR nodeguard: list nodes err=x"], "out_of_service": ["goim-t3-worker"]}'
+expect "nodeguard: no first round yet" "$(NOLOG=1 PATH=$tmp/guard:$PATH t3_nodeguard | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d["listed"], d["errors"])')" "False []"
+
+# The spare helpers with a fake kubectl (the spare is worker8, or none when
+# NOSPARE is set) and docker (node X's CPU set is 4,16).
+mkdir -p "$tmp/spare"
+cat >"$tmp/spare/kubectl" <<K
+#!/bin/sh
+echo "kubectl \$*" >>"$tmp/spare/calls"
+case "\$*" in *"get nodes -l goim.io/spare"*) [ -n "\${NOSPARE:-}" ] || echo goim-t3-worker8 ;; esac
+K
+cat >"$tmp/spare/docker" <<K
+#!/bin/sh
+echo "docker \$*" >>"$tmp/spare/calls"
+case "\$*" in "inspect -f {{.HostConfig.CpusetCpus}} X") echo 4,16 ;; "inspect "*) echo ;; esac
+K
+chmod +x "$tmp/spare"/*
+spare() { rm -f "$tmp/spare/calls"; PATH=$tmp/spare:$PATH "$@"; echo "rc=$? $(grep -v 'get nodes' "$tmp/spare/calls" 2>/dev/null | paste -sd';' -)"; }
+expect "spare: untaint" "$(spare t3_spare_untaint)" "rc=0 kubectl taint node goim-t3-worker8 goim.io/spare:NoSchedule-"
+expect "spare: pinned to X's CPUs" "$(spare t3_spare_pin X)" \
+  "rc=0 docker inspect -f {{.HostConfig.CpusetCpus}} X;docker update --cpuset-cpus 4,16 goim-t3-worker8"
+expect "spare: a node without a CPU set fails" "$(spare t3_spare_pin Y)" "rc=1 docker inspect -f {{.HostConfig.CpusetCpus}} Y"
+expect "spare: no spare, no untaint" "$(NOSPARE=1 spare t3_spare_untaint)" "rc=1 "
+expect "spare: no spare, no pin" "$(NOSPARE=1 spare t3_spare_pin X)" "rc=1 "
+
 # k8s-tools.sh: a failed kubectl download falls back to the node image,
diff --git a/scripts/tier3/restart.sh b/scripts/tier3/restart.sh
index ed1a65c..0c3c30f 100755
--- a/scripts/tier3/restart.sh
+++ b/scripts/tier3/restart.sh
@@ -248,3 +248,3 @@ lg_stop_all
 after=$(kubectl -n im get pods -o jsonpath='{range .items[*]}{.metadata.name} {.status.containerStatuses[0].ready} {.status.containerStatuses[0].restartCount}{"\n"}{end}')
-t2_check pods "$(t2_bool [ "$(awk '$2 == "true" && $3 == 0' <<<"$after" | wc -l)" = 8 ])" "\"pods\": $(t2_json_str "$after")"
+t2_check pods "$(t2_bool [ "$(awk '$2 == "true" && $3 == 0' <<<"$after" | wc -l)" = 9 ])" "\"pods\": $(t2_json_str "$after")"
 stack_down
diff --git a/scripts/tier3/smoke.sh b/scripts/tier3/smoke.sh
index db3dcf4..7e2ffa4 100755
--- a/scripts/tier3/smoke.sh
+++ b/scripts/tier3/smoke.sh
@@ -14,6 +14,11 @@
 #   About 6 minutes (kind create ~3 min).
+#   SMOKE_SPARE=1 adds the spare gateway node (Plan 6d3a): before the
+#   checks gw-0 moves there (spare untainted and pinned to gw-0's node,
+#   that node cordoned, gw-0 deleted).
 #
-# Checks: cluster, pinning, ready, redis_from_pods, admin_policy (#85),
-# online (SMOKE_CLIENTS, default 6,000), balance (each gateway within 10%
-# of the mean), ipvs (lc, 6 servers), pods (none restarted), processes.
+# Checks: cluster, spare (SMOKE_SPARE=1 only), pinning, ready,
+# redis_from_pods, admin_policy (#85), online (SMOKE_CLIENTS, default
+# 6,000), balance (each gateway within 10% of the mean), ipvs (lc, 6
+# servers), nodeguard (Ready on the control plane, has listed, no error,
+# no node out of service), pods (none restarted), processes.
 set -uo pipefail
@@ -30,2 +35,3 @@ STACK_REDIS_SERVER=$PWD/.cache/redis/bin/redis-server
 CLIENTS=${SMOKE_CLIENTS:-6000}
+T3_SPARE=${SMOKE_SPARE:-0}
 t2_not_covered "rolling restart and drain (Plan 6d2)" "node loss and disruption budgets (Plan 6d3)" \
@@ -55,3 +61,3 @@ proxy=$(kubectl -n kube-system get configmap kube-proxy -o jsonpath='{.data.conf
 mode=$(awk '/^mode:/ { print $2 }' <<<"$proxy") sched=$(awk '/^  scheduler:/ { print $2 }' <<<"$proxy")
-t2_check cluster "$([ "$ready" = 8 ] && [ "$mode" = ipvs ] && [ "$sched" = lc ] && echo true || echo false)" \
+t2_check cluster "$([ "$ready" = $((8 + T3_SPARE)) ] && [ "$mode" = ipvs ] && [ "$sched" = lc ] && echo true || echo false)" \
   "\"nodes_ready\": $ready, \"mode\": $(t2_json_str "$mode"), \"scheduler\": $(t2_json_str "$sched")"
@@ -62,5 +68,19 @@ t3_deploy >"$T2_OUT/deploy.log" 2>&1; rc=$?
 t2_duration deploy $((SECONDS - t))
+if [ "$T3_SPARE" = 1 ] && [ "$rc" = 0 ]; then
+  spare=$(t3_spare) node0=$(kubectl -n im get pod gw-0 -o jsonpath='{.spec.nodeName}')
+  spare_state() { echo "$(kubectl get node "$spare" -o jsonpath='{.spec.taints[*].key}' | tr ' ' '\n' | sort | paste -sd' ' -)|$(docker inspect -f '{{.HostConfig.CpusetCpus}}' "$spare")"; }
+  before=$(spare_state)
+  t3_spare_untaint && t3_spare_pin "$node0" && kubectl cordon "$node0" >/dev/null && kubectl -n im delete pod gw-0 --grace-period=1 >/dev/null
+  for _ in $(seq 60); do
+    [ "$(kubectl -n im get pod gw-0 -o jsonpath='{.spec.nodeName} {.status.containerStatuses[0].ready}' 2>/dev/null)" = "$spare true" ] && break
+    sleep 2
+  done
+  after=$(spare_state) gw0=$(kubectl -n im get pod gw-0 -o jsonpath='{.spec.nodeName}')
+  t2_check spare "$([ "$before" = "goim.io/role goim.io/spare|$T2_CPUS_LOGIC" ] &&
+    [ "$after" = "goim.io/role|$(docker inspect -f '{{.HostConfig.CpusetCpus}}' "$node0")" ] && [ "$gw0" = "$spare" ] && echo true || echo false)" \
+    "\"spare\": $(t2_json_str "$spare"), \"before\": $(t2_json_str "$before"), \"after\": $(t2_json_str "$after"), \"from\": $(t2_json_str "$node0"), \"gw_0_on\": $(t2_json_str "$gw0")"
+fi
 pods=$(kubectl -n im get pods -o jsonpath='{range .items[*]}{.metadata.labels.app} {.metadata.name} {.spec.nodeName} {.status.podIP} {.status.containerStatuses[0].ready}{"\n"}{end}')
 echo "$pods" >"$T2_OUT/pods.txt"
-gw_nodes=$(kubectl get nodes -l goim.io/role=gateway -o name | sed 's|node/||' | sort | paste -sd' ' -)
+gw_nodes=$(kubectl get nodes -l goim.io/role=gateway --field-selector spec.unschedulable=false -o name | sed 's|node/||' | sort | paste -sd' ' -)
 logic_node=$(kubectl get nodes -l goim.io/role=logic -o jsonpath='{.items[0].metadata.name}')
@@ -75,5 +95,7 @@ t2_check ready "$([ "$rc" = 0 ] && [ "$(awk '{ print $2 }' <<<"$gws" | sort | pa
 want="" have="" i=0
-for n in $(kubectl get nodes -l goim.io/role=gateway -o name | sed 's|node/||' | sort -V); do
+for n in $(kubectl get nodes -l 'goim.io/role=gateway,!goim.io/spare' -o name | sed 's|node/||' | sort -V); do
+  [ "$n" = "${node0:-}" ] && spare_cpus=${T3_GW_CPUS[i]}
   want+="$n=${T3_GW_CPUS[i]} " i=$((i + 1))
 done
+[ "$T3_SPARE" = 1 ] && want+="$spare=${spare_cpus:-} "
 for n in $T3_CLUSTER-control-plane $logic_node; do want+="$n=$T2_CPUS_LOGIC "; done
@@ -125,5 +147,8 @@ t2_check ipvs "$(lg_true - 'd is not None and d["scheduler"] == "lc" and d["serv
 
+g=$(t3_nodeguard)
+t2_check nodeguard "$(lg_true - "d['pods'] == ['$T3_CLUSTER-control-plane true 0'] and d['listed'] and not d['errors'] and not d['out_of_service']" <<<"$g")" "\"nodeguard\": $g"
+
 lg_stop
 after=$(kubectl -n im get pods -o jsonpath='{range .items[*]}{.metadata.name} {.status.containerStatuses[0].ready} {.status.containerStatuses[0].restartCount}{"\n"}{end}')
-t2_check pods "$(t2_bool [ "$(awk '$2 == "true" && $3 == 0' <<<"$after" | wc -l)" = 8 ])" "\"pods\": $(t2_json_str "$after")"
+t2_check pods "$(t2_bool [ "$(awk '$2 == "true" && $3 == 0' <<<"$after" | wc -l)" = 9 ])" "\"pods\": $(t2_json_str "$after")"
 stack_down
````

---

### Task 2: The manifests and the image

**Files:**
- Create: `deploy/k8s/base/nodeguard.yaml`, `deploy/k8s/overlays/local/nodeguard.yaml`
- Modify: `deploy/k8s/base/kustomization.yaml`, `deploy/k8s/overlays/local/kustomization.yaml`, `deploy/k8s/Dockerfile`
- Test: `deploy/k8s/manifests_test.go` (`TestNodeGuard`; the document count; the Logic checks select the Deployment `logic` by name)

**Interfaces:**
- Consumes: Task 1's binary at `/nodeguard`.
- Produces: in `im`: ServiceAccount `nodeguard`, Role and RoleBinding `nodeguard`, Deployment `nodeguard` (`app: nodeguard`); cluster-wide: ClusterRole and ClusterRoleBinding `goim-nodeguard`. The image `goim:tier3` holds `/gateway`, `/logic`, `/nodeguard`.

- [ ] **Step 1: The test**

`git apply --include=deploy/k8s/manifests_test.go PATCH`

- [ ] **Step 2: Run it to see it fail**

Run: `go test -count=1 ./deploy/k8s/`
Expected: FAIL: `TestManifestsDecodeStrictly` (`14 documents, want the base's 17 and the local overlay's 4`) and `TestNodeGuard` (`ClusterRoles [], Roles []; …`); the other five pass.

- [ ] **Step 3: The manifests and the Dockerfile**

```bash
git apply --include=deploy/k8s/base/nodeguard.yaml --include=deploy/k8s/overlays/local/nodeguard.yaml \
  --include=deploy/k8s/base/kustomization.yaml --include=deploy/k8s/overlays/local/kustomization.yaml --include=deploy/k8s/Dockerfile PATCH
```

- [ ] **Step 4: Run it to see it pass, three mutations, the rendered overlay**

`go vet ./deploy/k8s/`; `go test -count=1 ./deploy/k8s/`: PASS (7 tests). Then, with `gmut` from Task 1:
```bash
D=deploy/k8s/base/nodeguard.yaml
gmut $D 'verbs: ["list", "patch"]' 'verbs: ["list", "patch", "delete"]' rbac-verb ./deploy/k8s/
gmut $D '                  app: gateway
              topologyKey' '                  app: logic
              topologyKey' anti ./deploy/k8s/
gmut $D '    name: nodeguard
    namespace: im
---
apiVersion: apps/v1' '    name: nodeguard
    namespace: default
---
apiVersion: apps/v1' rb-ns ./deploy/k8s/
```
Expected: `rbac-verb: TestNodeGuard`, `anti: TestNodeGuard`, `rb-ns: TestNodeGuard`. Then `make k8s-tools` and `.cache/k8s/bin/kubectl kustomize deploy/k8s/overlays/local | grep -c -E '^kind: (ServiceAccount|ClusterRole|ClusterRoleBinding|Role|RoleBinding)$'` prints `5`. `git status --short deploy` shows four modified and two new files.

- [ ] **Step 5: Commit**

`git add deploy/k8s`, commit `feat(k8s): deploy nodeguard with minimal RBAC`, `Refs: R5S-O3, #154, Plan 6d3a`. `git diff proto-6d3a -- deploy` is empty.

---

### Task 3: The Tier 3 helpers, the spare node, the smoke

**Files:**
- Create: `scripts/tier3/kind-spare.yaml`
- Modify: `scripts/tier3/lib.sh` (`t3_build`, `t3_kind_config`, `t3_cluster_up`, `t3_deploy`; appended section "Node loss"), `scripts/tier3/smoke.sh`, `scripts/tier3/restart.sh`
- Test: `scripts/tier3/lib_test.sh`

**Interfaces:**
- Consumes: Task 1's binary (`./cmd/nodeguard` in `t3_build`), Task 2's Deployment (`rollout status deployment/nodeguard` in `t3_deploy`; the overlay test's `guard` key).
- Produces (for Task 4 and 6d3b): `T3_SPARE` (a scenario sets 1 before `t3_cluster_up`), `t3_kind_config FILE`, `t3_spare` (the spare's name, empty without), `t3_spare_untaint`, `t3_spare_pin NODE` (the spare on NODE's `docker inspect` CPU set), `t3_nodeguard` → `{"pods": ["node ready restarts"], "listed", "errors", "out_of_service"}`; `SMOKE_SPARE=1`; smoke checks `spare` (with the spare only) and `nodeguard`.

- [ ] **Step 1: The tests**

`git apply --include=scripts/tier3/lib_test.sh PATCH`

- [ ] **Step 2: Run them to see them fail**

Run: `make k8s-tools && scripts/tier3/lib_test.sh`
Expected: exit 1, `10 failure(s)`: the three `kind config:` lines, the two `nodeguard:` lines and the five `spare:` lines (`command not found`); 70 ok (the overlay line already passes: Task 2's manifests are in).

- [ ] **Step 3: The code**

`git apply --include=scripts/tier3/lib.sh --include=scripts/tier3/kind-spare.yaml --include=scripts/tier3/smoke.sh --include=scripts/tier3/restart.sh PATCH`. `bash -n` each of the three scripts; the `t2_bool` lint finds nothing: `grep -nE 't2_bool \[[^)]*\] *(&&|\|\|)' scripts/tier3/*.sh` prints nothing.

- [ ] **Step 4: Run them to see them pass, the mutations, the spare block dry run**

`scripts/tier3/lib_test.sh`: 80 ok, `0 failure(s)`. Then each mutation, run, restore:
```bash
mut() { cp "$1" "$S/m.bak"; python3 -c 'import sys; p, o, n = sys.argv[1:]; s = open(p).read(); assert s.count(o) == 1, o; open(p, "w").write(s.replace(o, n))' "$1" "$2" "$3" &&
  echo "$4: $(scripts/tier3/lib_test.sh 2>&1 | grep '^FAIL' | cut -d: -f1 | sed 's/^FAIL //' | paste -sd';' -)"; cp "$S/m.bak" "$1"; }
L=scripts/tier3/lib.sh
mut $L '[ "${T3_SPARE:-0}" != 1 ] || cat' '[ "${T3_SPARE:-0}" = 1 ] || cat' spare-config
mut $L 'goim.io/spare:NoSchedule-' 'goim.io/spare-' untaint
mut $L 'docker update --cpuset-cpus "$c" "$s"' 'docker update --cpuset-cpus "$T2_CPUS_LOGIC" "$s"' pin
mut $L '"listed": "nodeguard: first round" in log' '"listed": True' listed
mut scripts/tier3/kind-spare.yaml '            - key: goim.io/spare
              value: "true"
              effect: NoSchedule' '' spare-taint
mut deploy/k8s/overlays/local/nodeguard.yaml '        - key: node-role.kubernetes.io/control-plane
          effect: NoSchedule' '' toleration
git status --short scripts deploy
```
Expected: `spare-config: kind config;kind config`, `untaint: spare`, `pin: spare`, `listed: nodeguard`, `spare-taint: kind config`, `toleration: overlay` (a `tools` line too means the k8s-tools flake: run that mutation again). `git status` shows `lib.sh`, `lib_test.sh`, `smoke.sh`, `restart.sh` modified and `kind-spare.yaml` new.

The smoke's `SMOKE_SPARE=1` block on a fake kubectl and docker that keep the spare's taints, its CPU set and gw-0's node in files. Save as `$S/spare_dry.sh`, run `bash $S/spare_dry.sh $S/spare_dry` from the repository root:
```bash
# The smoke's SMOKE_SPARE block on a fake kubectl and docker that keep the
# spare's taints, CPU set and gw-0's node in files ($F).
set -uo pipefail
. scripts/tier2/lib.sh; . scripts/loadgen.sh; . scripts/tier3/lib.sh
F=$1; rm -rf "$F"; mkdir -p "$F/bin"
echo "goim.io/spare goim.io/role" >"$F/taints"; echo "10,11,22,23" >"$F/cpus"; echo "goim-t3-worker3 true" >"$F/gw0"
cat >"$F/bin/kubectl" <<K
#!/bin/sh
case "\$*" in
  "get nodes -l goim.io/spare"*) echo goim-t3-worker8 ;;
  "get node goim-t3-worker8"*) cat $F/taints ;;
  "taint node goim-t3-worker8 goim.io/spare:NoSchedule-") echo goim.io/role >$F/taints ;;
  "cordon goim-t3-worker3") ;;
  "-n im delete pod gw-0 --grace-period=1") echo "goim-t3-worker8 true" >$F/gw0 ;;
  "-n im get pod gw-0 -o jsonpath={.spec.nodeName}") cut -d' ' -f1 $F/gw0 ;;
  "-n im get pod gw-0 -o jsonpath={.spec.nodeName} {.status.containerStatuses[0].ready}") cat $F/gw0 ;;
  *) echo "unexpected kubectl \$*" >&2; exit 1 ;;
esac
K
cat >"$F/bin/docker" <<K
#!/bin/sh
case "\$*" in
  "inspect -f {{.HostConfig.CpusetCpus}} goim-t3-worker8") cat $F/cpus ;;
  "inspect -f {{.HostConfig.CpusetCpus}} goim-t3-worker3") echo 6,18 ;;
  "update --cpuset-cpus 6,18 goim-t3-worker8") echo 6,18 >$F/cpus ;;
  *) echo "unexpected docker \$*" >&2; exit 1 ;;
esac
K
chmod +x "$F/bin"/*
PATH=$F/bin:$PATH T2_CPUS_LOGIC=10,11,22,23 T3_SPARE=1 rc=0
t2_check() { echo "$1 $2 {$3}"; }
eval "$(sed -n '/^if \[ "\$T3_SPARE" = 1 \] && \[ "\$rc" = 0 \]; then$/,/^fi$/p' scripts/tier3/smoke.sh)"
```
Expected: one line, `spare true {"spare": "goim-t3-worker8", "before": "goim.io/role goim.io/spare|10,11,22,23", "after": "goim.io/role|6,18", "from": "goim-t3-worker3", "gw_0_on": "goim-t3-worker8"}`.

- [ ] **Step 5: The guard on the dev machine, the whole suites**

`GOIM_TEST_TIER=3 make test-tier3 SCENARIO=smoke TARGET=local` → `refused: Tier 3 needs >= 12 cores …`, exit 2, nothing started. `make test` and `go vet ./...` green; `make test-scripts` green.

- [ ] **Step 6: Commit**

`git add scripts/tier3`, commit `feat(tier3): add the spare node and the nodeguard check`, `Refs: #154, Plan 6d3a`. `git diff proto-6d3a -- go.mod go.sum cmd deploy scripts` is empty. Push.

---

### Task 4: The host run, the record

**Files:**
- Modify: this plan's *Execution Notes*, the roadmap (the Plan 6 row, #155's outcome)

- [x] **Step 1: The user runs the smoke twice on the host**

Ask the user to run, on the Tier 2 host, from a fresh pull of `feat/plan6d3`, with the desktop apps closed:
```bash
GOIM_TEST_TIER=3 make test-tier3 SCENARIO=smoke TARGET=local
SMOKE_SPARE=1 GOIM_TEST_TIER=3 make test-tier3 SCENARIO=smoke TARGET=local
```
and to send back both `tier3-results/smoke-<timestamp>.report.txt`. About 2 minutes each (6d1's run: 93s; the spare adds a node to create and gw-0's move, ~20–40s).

- [ ] **Step 2: Read the reports**

Expected, run 1: exit 0, **11/11** checks: 6d1's ten as in its run 6 (`cluster` 8 nodes, `pinning` as before, `ready` gw-0..5 one per gateway node, …, `pods` now **9** Ready, 0 restarts), and `nodeguard`: `pods` `["goim-t3-control-plane true 0"]`, `listed` true, `errors` [], `out_of_service` []. The nodeguard log in the report (`nodeguard-….log`, last 30 lines): `nodeguard: start threshold=2m0s interval=10s`, `nodeguard: first round nodes=8 gateway_pods=6`, nothing else.

Run 2: exit 0, **12/12**: `cluster` 9 nodes; `spare`: `before` `goim.io/role goim.io/spare|10,11,22,23`, `after` `goim.io/role|<gw-0's old node's CPUs>`, `gw_0_on` the spare (`goim-t3-worker8`); `pinning`: the six gateway nodes as before plus the spare on gw-0's old node's CPUs, `loops=2x6`; `ready`: the six gateways on the schedulable gateway nodes (the spare in, gw-0's old node out); `balance`, `ipvs` (6 servers) as run 1; `nodeguard`: as run 1 but `first round nodes=9`; `pods` 9.

A failing check: record it with its numbers and ask the user (AskUserQuestion) before any change; the premises not checked and Review Focus name the likely causes.

- [ ] **Step 3: Record and commit**

In this plan's *Execution Notes*: the dev checks and both host runs as in Step 2. In the roadmap: the Plan 6 row (6d3a executed, the runs and their result) and #155's outcome. Commit (docs), push.

---

## After this plan

- **Plan 6d3b** (#154.4, .7): the `nodeloss` scenario (`docker pause` of a gateway node, 150k SDK clients, the SLO, node NotReady to the new `gw-k` Ready within ~3 min, `docker unpause`, the taint removed) and the `drain` scenario (two gateway nodes drained in parallel; the Logic drain with a timeout), each with `T3_SPARE=1`; written against Task 4's runs.
- **Spec questions** from choices 4 and 5 (who does the force-delete fallback; a limit on mass tainting) and #154.2 (the spec's "stop the kubelet" leaves the gateway serving), with the next spec revision.

## Execution Notes

Executed 2026-11-28, subagent-driven (one implementer and one reviewer per task, a final whole-branch review on the most capable model, one fix wave, a scoped re-review). Commits: Task 1 `c284d0d`; Task 2 `de4a118`; Task 3 `6b9b754`; final-review fix wave `4a1ac4a`. Tasks 1–3 gave the prototype's tree (`git diff proto-6d3a` empty over `cmd`, `deploy`, `scripts`, `go.mod`, `go.sum`).

**Deviations from the plan's code (review-driven):**
- `4a1ac4a`: each round has its own 30s context (`roundTimeout`), so a hung API call cannot stop the loop; a test checks that the patch is a merge patch carrying the listed `resourceVersion` (removing it fails the test); a test comment fixed.
- Parked (reviews, not blocking): the pod list is not paged; a SIGTERM during a round logs one ERROR; one passing API error fails the smoke's `nodeguard` check (strict by choice 8); a Ready False → Unknown change restarts the countdown (inherent to choice 1); the smoke's spare chain fails late (after its 120s wait), not silently.
- For 6d3b (final review): the NoExecute out-of-service taint also evicts the lost node's DaemonSet pods that do not tolerate it (kube-proxy tolerates all; kindnet not checked); record the node's networking after unpause.

**Dev checks:** `go vet ./...`, `make test` (race), `make test-scripts` green; `cmd/nodeguard` 4 tests, `deploy/k8s` 7 tests, `scripts/tier3/lib_test.sh` 80 ok; 14 mutations caught (Tasks 1–3) plus the fix wave's one.

**Host runs** (`f3fc215`, both first time):
1. `smoke-20261128-222045`, plain: **pass 11/11**, 106s. `cluster` 8 nodes, IPVS `lc`; 6,000 online in 12.2s, 1,000 per gateway; `failed` `{"pre-handshake": 14}` (the gateways' `no_slot`, as 6d2); `pods` 9 Ready, 0 restarts; `nodeguard`: on `goim-t3-control-plane`, `listed` true, no errors, no out-of-service taint; its log: `start threshold=2m0s interval=10s`, `first round nodes=8 gateway_pods=6`, nothing else.
2. Run at 2026-11-29T06:24Z, `SMOKE_SPARE=1`: **pass 12/12**, 90s. `cluster` 9 nodes; `spare`: `goim-t3-worker8`, before `goim.io/role goim.io/spare|10,11,22,23`, after `goim.io/role|6,18` (gw-0's node `goim-t3-worker3`), `gw_0_on` `goim-t3-worker8`; `pinning` the six gateway nodes as before plus the spare on 6,18; `ready` gw-0 on the spare; balance 1,000 each, IPVS 6 live servers; `nodeguard` as run 1 with `first round nodes=9`; `failed` `{"pre-handshake": 11}`.
- Both runs: each gateway logs one or two `lease renewal failed … no children to pick from` in its first second (Logic's DNS not yet resolved at start), then nothing; the HPA warns that kind has no metrics API (known, #150).
