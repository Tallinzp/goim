# Plan 6d4: Logic Floor and Node-Guard Zone Limit Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The two code follow-ups of spec rev7 (#158): the Logic floor split (6d3-E4: HPA `minReplicas` = S + 1, PDB `minAvailable` = S) and nodeguard's zone limit (6d3-E6: at most one zone's share of gateway nodes tainted, the rest held, counted and alerted), checked on the dev machine and then by three Tier 3 runs on the host.

**Architecture:** Four tasks:
- **nodeguard's zone limit** (Task 1): each round untaints Ready nodes, counts the nodes that still carry the taint and are not Ready, and taints the gateway nodes lost past the threshold, the longest lost first, while that count is below `zoneShare` = ⌈gateway nodes / zones⌉. Gateway nodes are the nodes a gateway pod is bound to; zones are the distinct `topology.kubernetes.io/zone` values of all nodes, and nodes without the label are one zone. The lost nodes over the limit are held: one ERROR log line per round and the gauge `goim_nodeguard_held_nodes`, served on `/metrics` at `-admin-addr` (default `:9090`).
- **Manifests** (Task 2): Logic `replicas` and HPA `minReplicas` 3, PDB `minAvailable` 2 (S = 2, the current placeholder); nodeguard declares container port `admin` 9090 and gets a NetworkPolicy that admits 9090 from the `monitoring` namespace only, as the gateway and Logic have (#85).
- **Tier 3 scripts** (Task 3): every `pods` check counts 10 pods, every "Logic pods" stop wants 3; `t3_nodeguard` reads the held gauge, the smoke checks it is 0 and that nodeguard's 9090 is open from `monitoring` only; a spare Logic node (`kind-logic-spare.yaml`, appended when `T3_LOGIC_SPARE=1`, tainted `goim.io/logic-spare`) only in `drain`, untainted just before the Logic drain, so that drain now **finishes**: one eviction at a time, at least 2 Logic pods Ready in every round, 3 new pods on the spare Logic node at the end.
- **Host runs and record** (Task 4): `smoke`, `nodeloss`, `drain`.

**Tech Stack:** Go 1.27.1, `k8s.io/client-go` v0.37.0, `github.com/prometheus/client_golang` v1.24.1 (both already in `go.mod`), bash, python3; the 6d1 pins (kind v0.33.0, kubectl v1.37.0, `kindest/node:v1.37.0`).

**Spec:** `docs/superpowers/specs/2026-10-03-connection-session-core-design-rev7.md`: the Deployment row (l.47), *Deployment requirements → Disruption budgets* (l.73, 6d3-E4) and *Node-loss recovery* (l.74, 6d3-E6), Logic (l.243), the failure table's zone row (l.428) and voluntary-eviction row (l.435), *Observability → node-loss recovery* (l.461: "an alert when the controller stops at its one-zone tainting limit"), the Tier 3 disruption-budget assertion (l.555: "a drain of Logic nodes never leaves fewer than the storm need S Ready, and finishes"). Nothing here changes the spec.

Inputs: the roadmap's #158 (the follow-ups named), `objections/connection-session-core-06d3-node-loss-drain-dispositions.md` E4 and E6, **#159** (this plan's shape, below), Plans 6d3a and 6d3b (nodeguard, the spare node, the drain scenario).

**Premises checked:**
- **Both problems happen at the defaults** (the premise check before writing): with Logic replicas = `minReplicas` = PDB `minAvailable` = 2 the PDB allows 0 disruptions, and 6d3b's `drain` run saw the Logic drain time out at 60s; nodeguard (6d3a) taints every gateway node lost past 2 min with no limit, so a control plane cut off from all nodes taints all of them.
- **A single Logic node cannot show "finishes"**: with S + 1 = 3 replicas all on kind's one Logic node, the first eviction goes through but its replacement has no node (nodeSelector `goim.io/role: logic`, node cordoned) and stays Pending; then 2 are Ready = `minAvailable`, and the drain stops again. Hence the spare Logic node in `drain` (#159.2).
- **The prototype** `proto-6d4` (`b43190f` on `d5bb16f`) ran every dev step; its diff is the patch below (one line of context). On the dev machine: `go vet ./...` green; `go test -race ./cmd/nodeguard` 8 passed; `go test ./deploy/k8s` green; `scripts/tier3/lib_test.sh` 0 failures (97 ok); `scripts/tier2/lib_test.sh` all passed (its lint covers the new compound checks); `bash -n` on every `scripts/tier3/*.sh`; `kubectl kustomize deploy/k8s/overlays/local` renders 18 documents. Mutation: with the limit removed (`tainted >= limit+100`) `TestTaintsAtMostOneZoneShare` and `TestTaintedNodesCountTowardTheLimit` fail.

**Premises not checked (the host runs, Task 4):**
- The held gauge is readable from the `monitoring` probe pod and refused from `goim-other` (kindnet polices NetworkPolicy as for the gateway and Logic, #85).
- A Logic pod started on the spare Logic node becomes Ready (JWKS from the ConfigMap fallback, as on the Logic node) within kubectl's 5s eviction retries, so the 3 evictions fit the 180s timeout; gateways reach the new Logic pods through the headless Service (gRPC re-resolves; the population is online before the Logic drain and makes no new Logins, so a slow re-resolve shows only in the next Login).
- The extra Logic pod and kind node fit `drain`'s 16 GB budget (`t2_mem_budget 16`; a kind node is ~0.3–0.5 GB, a Logic pod at rest ~0.1 GB).

**Traps and how this plan handles them:**
- **Two spare labels:** `t3_spare` selects `-l goim.io/spare` (key exists); the spare Logic node uses a different key, `goim.io/logic-spare`, so `t3_spare` still names only the gateway spare.
- **Selectors that must not see the spare Logic node:** `T3_LB` (the NodePort target, `t3_sources`) and `T3_LOGIC_NODE` (`t3_setup`) take `items[0]` of `goim.io/role=logic`; both now select `goim.io/role=logic,!goim.io/logic-spare`. `restart.sh` has its own `logic_node` line but never sets `T3_LOGIC_SPARE`, so it is left alone. `t3_cluster_up` pins every non-gateway node to `T2_CPUS_LOGIC`, which covers the spare Logic node.
- **Pod counts in four scenarios:** the third Logic pod makes 10 pods in `im`; `smoke`, `restart`, `nodeloss`, `drain` all count them, and `t3_setup` and `restart.sh` stop unless they see the Logic pods (now 3).
- **The held line is an ERROR line:** `t3_nodeguard`'s `errors` collects it, so a held node already fails the smoke's `nodeguard` check; the `held` field adds the gauge (and `null` when `/metrics` cannot be read, which also fails it).
- **The tainted count:** a node that still has the taint and is not Ready counts, also once its gateway pod has gone (moved to a spare or Pending), so a second lost zone is not tainted while the first is still out. A Ready node with the taint is untainted in the same round and does not count.
- **Gateway nodes from pods only:** a Pending gateway pod (no `nodeName`) is not a node; the share is computed every round, so it can shrink while pods are being recreated (6 gateways over 3 zones: 2, or 2 with 4 bound — never more than 2).

**Implementation choices this plan makes (proposed, to be decided by the user before execution, as #160):**
1. **Order:** lost nodes sorted by the Ready condition's `lastTransitionTime`, oldest first (stable, so the list order breaks ties): the first zone to go is the one tainted. *Alt:* name order.
2. **Zones from all nodes**, not only gateway nodes: stable while gateway pods move (a zone whose gateways all moved still counts). *Alt:* zones of the gateway nodes only (the share grows when a zone empties).
3. **A failed taint patch counts toward the limit in its round** (the counter goes up on the attempt), so a Conflict never lets a further node through in that round; the next round lists again. *Alt:* count only successful patches.
4. **One gauge, `goim_nodeguard_held_nodes`** (alert: > 0), no tainted-nodes gauge or counters (the taints are visible on the nodes). Fixed admin flag `-admin-addr` default `:9090`, `/metrics` only, no pprof, no readiness probe. *Alt:* also `goim_nodeguard_tainted_nodes` and `goim_nodeguard_zone_share`.
5. **S = 2 is written in the manifest's comment as a placeholder** until load test (storm) sizes S on the production hardware; `TestDisruptionBudgets` pins `minReplicas` 3 and PDB = `minReplicas` − 1. *Alt:* pin only the relation (any S).
6. **Spare Logic node only in `drain`** (`T3_LOGIC_SPARE=1` set before `t3_setup`), tainted `goim.io/logic-spare=true:NoSchedule` at join so the 3 Logic pods start on the Logic node; untainted just before the Logic drain. Logic drain timeout 60s → 180s.
7. **`logic_drain` check:** the drain exits 0; in every round (once a second) at least 2 Logic pods Ready and not deleting; 6 distinct pod uids seen; at the end 3 Logic pods, all Ready, all on the spare Logic node. *Alt:* also check the PDB's `disruptionsAllowed` (sampled as for the gateways).
8. **The smoke's `admin_policy`** gains `mon_guard_admin` open and `other_guard_admin` closed (GET `/metrics` on nodeguard's pod IP). *Alt:* leave the smoke's policy check alone; only the manifest test.

**Branch:** `feat/plan6d4` (from `main` at `d5bb16f` or later).

**Size:** 4 tasks; nodeguard +70/−12, its test +119/−3 (Task 1); manifests +26/−4, `manifests_test.go` +15/−8 (Task 2); scripts +100/−39 over 7 files (Task 3).

## Global Constraints

- The dev machine never runs kind or Docker; `make test`, `go vet ./...`, `make test-scripts` stay green there.
- No change to the gateway or Logic code, the wire, Lua, `stack.sh`, `loadgen.sh` or the Tier 2 scenarios.
- nodeguard's RBAC stays exactly nodes `list`/`patch`, pods `list` in `im` (spec l.74, 6d3-E5); it still deletes no pods.
- Without `T3_LOGIC_SPARE=1` the kind cluster is 6d3's (same nodes, names and CPU sets).
- Values from the spec: zone label `topology.kubernetes.io/zone`; storm need S = 2 (placeholder), `minReplicas` S + 1 = 3, PDB `minAvailable` S = 2; taint `node.kubernetes.io/out-of-service=nodeshutdown:NoExecute`; threshold default 2m.

## Review Focus

1. **A control plane cut off from every node** (the case E6 exists for): 6 gateway nodes over 3 zones all NotReady → 2 tainted, 4 held, gauge 4, one ERROR line per round. Pinned by `TestTaintsAtMostOneZoneShare`.
2. **A second zone lost while the first is still tainted:** the first zone's nodes keep counting (also after their pods moved); one more node is tainted only up to the share. Pinned by `TestTaintedNodesCountTowardTheLimit`.
3. **The first zone comes back:** its nodes are untainted in the same round that a held node is then tainted, and the gauge returns to 0. Pinned by the second half of `TestTaintedNodesCountTowardTheLimit`.
4. **A cluster without zone labels** (kind, or a single-zone cluster): one zone, so nodeguard behaves as before 6d4 (all lost gateway nodes tainted). Pinned by `TestNodesWithoutAZoneAreOneZone` and `TestZoneShare`; the host's `nodeloss` checks it on kind.
5. **A Logic drain with nowhere for the replacements to go** (one Logic node): the drain still never drops below S Ready and stops; the spec's "finishes" needs Logic capacity elsewhere. Not a test here: `drain` provides the spare Logic node; recorded in *After this plan* as an operations note.

## File Structure

- `cmd/nodeguard/main.go`, `cmd/nodeguard/main_test.go` (Task 1).
- `deploy/k8s/base/logic.yaml`, `deploy/k8s/base/nodeguard.yaml`, `deploy/k8s/base/netpol.yaml`, `deploy/k8s/manifests_test.go` (Task 2).
- `scripts/tier3/kind-logic-spare.yaml` (new), `scripts/tier3/lib.sh`, `scripts/tier3/lib_test.sh`, `scripts/tier3/smoke.sh`, `scripts/tier3/restart.sh`, `scripts/tier3/nodeloss.sh`, `scripts/tier3/drain.sh` (Task 3).
- This plan's *Execution Notes*, the roadmap (Plan 6 row, #160's outcome) (Task 4).

---

### Task 1: nodeguard's zone limit

**Files:**
- Modify: `cmd/nodeguard/main.go`
- Test: `cmd/nodeguard/main_test.go`

**Interfaces:**
- Produces: `func newGuard(client kubernetes.Interface, threshold time.Duration, now func() time.Time, reg prometheus.Registerer) *guard` (registers the gauge); `guard.held prometheus.Gauge`; `func zoneShare(nodes []corev1.Node, gatewayNodes int) int`; the gauge `goim_nodeguard_held_nodes`; the log line `nodeguard: taint held at the zone limit` (keys `nodes`, `limit`, `tainted`); flag `-admin-addr` default `:9090` serving `/metrics`.

- [x] **Step 1: Write the failing tests**

Apply the patch's `cmd/nodeguard/main_test.go` hunks: the three existing guard constructions become `newGuard(c, 2*time.Minute, <clock>, prometheus.NewRegistry())`; new `zoned`, `TestTaintsAtMostOneZoneShare` (zones a/b/c, two nodes each, lost at 0,10,…,50s; at t0+5m: a1 and b1 tainted, 2 patches, held 4; a second round: still 2 patches, held 4), `TestTaintedNodesCountTowardTheLimit` (one tainted lost node `old` in zone a, its pod moved to the spare `s1`; b1 and c1 lost: b1 tainted, c1 held, 1 patch, held 1; then `old` and b1 Ready: both untainted, c1 tainted, held 0), `TestNodesWithoutAZoneAreOneZone` (6 unlabelled lost: 6 patches, held 0), `TestZoneShare` (table: 6 over a,b,c,a,b,c → 2; 7 over 3 zones → 3; 1 → 1; 6 over two unlabelled → 6; 6 over a and unlabelled → 3; none → 0).

- [x] **Step 2: Run them to see them fail**

Run: `go test ./cmd/nodeguard/`
Expected: FAIL to build (`undefined: newGuard`, `undefined: zoneShare`).

- [x] **Step 3: Implement** (the patch's `cmd/nodeguard/main.go` hunks)

`newGuard`, `zoneShare` and the new `round` as in *Architecture*; `run` builds a `prometheus.NewRegistry()`, serves `promhttp.HandlerFor(reg, …)` on `/metrics` at `-admin-addr` in a goroutine (an exit of the server is logged, nodeguard keeps running), and logs `admin` in its start line. Pods without `nodeName` are not gateway nodes.

- [x] **Step 4: Run the tests**

Run: `go test -race ./cmd/nodeguard/ && go vet ./cmd/nodeguard/`
Expected: PASS (8 tests).

- [x] **Step 5: Commit**

```bash
git add cmd/nodeguard
git commit   # "nodeguard: taint at most one zone's share" — body: E6, the held gauge; refs 6d3-E6, #159, #160
```

### Task 2: The manifests

**Files:**
- Modify: `deploy/k8s/base/logic.yaml`, `deploy/k8s/base/nodeguard.yaml`, `deploy/k8s/base/netpol.yaml`
- Test: `deploy/k8s/manifests_test.go`

**Interfaces:**
- Consumes: Task 1's `-admin-addr` default `:9090` (no args set in the manifest).
- Produces: Logic `replicas` 3, HPA `minReplicas` 3, PDB `minAvailable` 2; nodeguard container port `admin` 9090; NetworkPolicy `nodeguard` (ingress 9090 from namespace `monitoring` only). The base has 18 documents, base + local overlay 22.

- [x] **Step 1: Write the failing tests** (the patch's `manifests_test.go` hunks)

`TestManifestsDecodeStrictly`: 22 documents (base 18). `TestDisruptionBudgets`: `minReplicas` 3; Logic PDB `minAvailable` = `minReplicas` − 1 only; Logic `replicas` = `minReplicas` (kept). `TestAdminPortPolicy`: `want` gains `"nodeguard": nil` (no port open to all). `TestNodeGuard`: one container port, `admin` 9090.

- [x] **Step 2: Run them to see them fail**

Run: `go test ./deploy/k8s/`
Expected: FAIL (21 documents; `minReplicas 2, want 3`; no NetworkPolicy for nodeguard; nodeguard ports `[]`).

- [x] **Step 3: Change the manifests** (the patch's three YAML hunks, including the new comment at the top of `logic.yaml`).

- [x] **Step 4: Run the tests and render the overlay**

Run: `go test ./deploy/k8s/ && .cache/k8s/bin/kubectl kustomize deploy/k8s/overlays/local | grep -c '^kind:'`
Expected: PASS, then `18`.

- [x] **Step 5: Commit**

```bash
git add deploy/k8s
git commit   # "k8s: Logic at S + 1, PDB at S; nodeguard metrics port" — refs 6d3-E4, 6d3-E6, #85
```

### Task 3: The Tier 3 scripts

**Files:**
- Create: `scripts/tier3/kind-logic-spare.yaml`
- Modify: `scripts/tier3/lib.sh`, `scripts/tier3/smoke.sh`, `scripts/tier3/restart.sh`, `scripts/tier3/nodeloss.sh`, `scripts/tier3/drain.sh`
- Test: `scripts/tier3/lib_test.sh`

**Interfaces:**
- Consumes: Task 1's gauge; Task 2's 3 Logic pods and nodeguard port.
- Produces: `T3_LOGIC_SPARE=1` (read by `t3_kind_config`); `t3_logic_spare_untaint` (rc 1 without a spare Logic node); `t3_nodeguard`'s new `held` field (number, or `null` if `/metrics` is not read); the label/taint key `goim.io/logic-spare`.

- [x] **Step 1: Write the failing tests** (the patch's `lib_test.sh` hunks)

kind config with both spares: 10 nodes, the 9th the gateway spare, the last labelled `goim.io/role: logic`, `goim.io/logic-spare: "true"`, one taint `goim.io/logic-spare` NoSchedule, and the pinned kind accepts it (goes on to `docker info`). `t3_nodeguard` with a fake kubectl (pod IP `10.244.0.9`) and a fake `t3_metrics`: `"held": 4`; with `NOMETRICS=1`, `held` is `None`. `t3_logic_spare_untaint`: `kubectl taint node goim-t3-worker9 goim.io/logic-spare:NoSchedule-`, rc 0; none: rc 1.

- [x] **Step 2: Run them to see them fail**

Run: `scripts/tier3/lib_test.sh`
Expected: failures for the new kind-config, `held` and logic-spare expectations.

- [x] **Step 3: Change the scripts** (the patch's other `scripts/tier3` hunks)

`kind-logic-spare.yaml`; `t3_kind_config` appends it after the gateway spare; the two Logic-node selectors; Logic pods 3 in `t3_setup` and `restart.sh`; `t3_nodeguard`'s `held` and its comment; `t3_logic_spare_untaint`; `pods` checks 10 in four scenarios (and the two header comments); the smoke's `nodeguard` check (`d['held'] == 0`) and `admin_policy` pair; `drain.sh`: header (Logic paragraph, `logic_drain` check, ~14 minutes), `LOGIC_TIMEOUT=180`, `T3_LOGIC_SPARE=1`, untaint before the Logic drain, `LEND`, the new `logic_check`.

- [x] **Step 4: Run the script tests**

Run: `for f in scripts/tier3/*.sh; do bash -n "$f" || echo BAD "$f"; done; make test-scripts`
Expected: no `BAD`; `scripts/tier3/lib_test.sh` `0 failure(s)`; `scripts/tier2/lib_test.sh` `all passed`; exit 0.

- [x] **Step 5: Full dev check and commit**

Run: `make test && go vet ./...` — expected green.
```bash
git add scripts/tier3
git commit   # "tier3: 3 Logic pods, a spare Logic node for drain, held gauge" — refs 6d3-E4, 6d3-E6, #160
```

### Task 4: The host runs, the record

**Files:**
- Modify: this plan's *Execution Notes*, the roadmap (Plan 6 row, #160's outcome)

- [x] **Step 1: The user runs three scenarios on the host**

Ask the user to run on the Tier 2 host, from a fresh pull of `feat/plan6d4`, with the desktop apps closed, one after the other:
```bash
GOIM_TEST_TIER=3 make test-tier3 SCENARIO=smoke TARGET=local
GOIM_TEST_TIER=3 make test-tier3 SCENARIO=nodeloss TARGET=local
GOIM_TEST_TIER=3 make test-tier3 SCENARIO=drain TARGET=local
```
and to send back the three `tier3-results/<scenario>-<timestamp>.report.txt`. About 6, 15 and 14 minutes.

- [x] **Step 2: Read the reports**

Expected, `smoke`: exit 0, 11/11; `admin_policy` with `mon_guard_admin` open, `other_guard_admin` closed; `nodeguard` with `held` 0; `pods` 10.
Expected, `nodeloss`: exit 0, 13/13, as 6d3b's run (the taint ~120–130s after Ready→Unknown: kind has no zone labels, one zone, share 6); `nodeguard` field `held` 0; `pods` 10.
Expected, `drain`: exit 0, 13/13; the gateway checks as 6d3b's run; `logic_drain`: exit 0, `rounds` ≥ 5, `min` 2 (≥ 2), `uids` 6, `after` three lines `<spare Logic node> true`; `uncordon` and `pods` (10) pass.

A failing check: record it with its numbers and ask the user (AskUserQuestion) before any change; *Premises not checked* names the likely causes.

- [x] **Step 3: Record and commit**

In *Execution Notes*: the dev checks and the three runs (numbers as in Step 2). In the roadmap: the Plan 6 row (6d4 executed, the runs) and #160's outcome; #158's "Code follow-ups" marked done. Commit (docs only).

---

## After this plan

- **Operations note** (no spec change): "the drain finishes" (spec l.435, l.555) needs room for Logic replacements on another Logic-eligible node; with every Logic node drained at once, the drain still never drops below S and waits. The runbook for node upgrades should say so.
- **S is a placeholder** (2): the load test on the production hardware sizes it; then `minReplicas` S + 1 and the PDB follow.
- The alert rule itself (`goim_nodeguard_held_nodes > 0`) lives with the deployment's monitoring, as for the other alerts.

## The patch

The prototype's diff (`git diff -U1 d5bb16f b43190f`), applied task by task as named above.

```diff
diff --git a/cmd/nodeguard/main.go b/cmd/nodeguard/main.go
index ddd5819..f8898d9 100644
--- a/cmd/nodeguard/main.go
+++ b/cmd/nodeguard/main.go
@@ -5,3 +5,6 @@
 // then deletes the pod and the StatefulSet recreates gw-k on another node.
-// The taint is removed once the node is Ready again.
+// The taint is removed once the node is Ready again. At most one zone's
+// share of the gateway nodes carries the taint at a time (6d3-E6); a lost
+// node beyond that is held, logged and counted in goim_nodeguard_held_nodes
+// (an alert above 0).
 package main
@@ -14,2 +17,3 @@ import (
 	"log/slog"
+	"net/http"
 	"os"
@@ -20,2 +24,4 @@ import (
 
+	"github.com/prometheus/client_golang/prometheus"
+	"github.com/prometheus/client_golang/prometheus/promhttp"
 	corev1 "k8s.io/api/core/v1"
@@ -46,2 +52,3 @@ func run(args []string) error {
 	threshold := fs.Duration("threshold", 2*time.Minute, "taint a gateway node that has been NotReady longer than this (the node-loss threshold)")
+	adminAddr := fs.String("admin-addr", ":9090", "/metrics listen address")
 	if err := fs.Parse(args); err != nil {
@@ -60,6 +67,10 @@ func run(args []string) error {
 	}
+	reg := prometheus.NewRegistry()
+	g := newGuard(client, *threshold, time.Now, reg)
+	mux := http.NewServeMux()
+	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
+	go func() { slog.Error("nodeguard: admin server", "err", http.ListenAndServe(*adminAddr, mux)) }()
 	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
 	defer stop()
-	slog.Info("nodeguard: start", "threshold", *threshold, "interval", interval)
-	g := &guard{client: client, threshold: *threshold, now: time.Now}
+	slog.Info("nodeguard: start", "threshold", *threshold, "interval", interval, "admin", *adminAddr)
 	for {
@@ -81,8 +92,18 @@ type guard struct {
 	listed    bool // a round has listed the nodes and the gateway pods
+	held      prometheus.Gauge
 }
 
-// round lists the nodes and the gateway pods once, taints each gateway
-// node lost longer than the threshold and untaints each Ready node. The
-// time lost counts from the Ready condition's last transition, so a
-// restarted nodeguard keeps it. An error is logged; the next round retries.
+func newGuard(client kubernetes.Interface, threshold time.Duration, now func() time.Time, reg prometheus.Registerer) *guard {
+	held := prometheus.NewGauge(prometheus.GaugeOpts{Name: "goim_nodeguard_held_nodes",
+		Help: "Gateway nodes lost past the threshold but not tainted: the zone limit is reached (6d3-E6)."})
+	reg.MustRegister(held)
+	return &guard{client: client, threshold: threshold, now: now, held: held}
+}
+
+// round lists the nodes and the gateway pods once, untaints each Ready
+// node and taints each gateway node lost longer than the threshold, the
+// longest lost first, while fewer than zoneShare nodes carry the taint;
+// the rest are held. The time lost counts from the Ready condition's last
+// transition, so a restarted nodeguard keeps it. An error is logged; the
+// next round retries.
 func (g *guard) round(ctx context.Context) {
@@ -104,4 +125,8 @@ func (g *guard) round(ctx context.Context) {
 	for _, p := range pods.Items {
-		gateway[p.Spec.NodeName] = true
+		if p.Spec.NodeName != "" {
+			gateway[p.Spec.NodeName] = true
+		}
 	}
+	var lost []*corev1.Node
+	tainted := 0
 	for i := range nodes.Items {
@@ -112,10 +137,43 @@ func (g *guard) round(ctx context.Context) {
 		}
-		tainted := slices.ContainsFunc(n.Spec.Taints, isOutOfService)
+		has := slices.ContainsFunc(n.Spec.Taints, isOutOfService)
 		switch {
-		case c.Status == corev1.ConditionTrue && tainted:
+		case c.Status == corev1.ConditionTrue && has:
 			g.setTaints(ctx, n, slices.DeleteFunc(slices.Clone(n.Spec.Taints), isOutOfService), "removed")
-		case c.Status != corev1.ConditionTrue && !tainted && gateway[n.Name] && g.now().Sub(c.LastTransitionTime.Time) >= g.threshold:
-			g.setTaints(ctx, n, append(slices.Clone(n.Spec.Taints), outOfService), "added")
+		case c.Status != corev1.ConditionTrue && has:
+			tainted++
+		case c.Status != corev1.ConditionTrue && gateway[n.Name] && g.now().Sub(c.LastTransitionTime.Time) >= g.threshold:
+			lost = append(lost, n)
+		}
+	}
+	slices.SortStableFunc(lost, func(a, b *corev1.Node) int {
+		return readyCondition(a).LastTransitionTime.Compare(readyCondition(b).LastTransitionTime.Time)
+	})
+	limit := zoneShare(nodes.Items, len(gateway))
+	var held []string
+	for _, n := range lost {
+		if tainted >= limit {
+			held = append(held, n.Name)
+			continue
 		}
+		g.setTaints(ctx, n, append(slices.Clone(n.Spec.Taints), outOfService), "added")
+		tainted++
+	}
+	g.held.Set(float64(len(held)))
+	if len(held) > 0 {
+		slog.Error("nodeguard: taint held at the zone limit", "nodes", held, "limit", limit, "tainted", tainted)
+	}
+}
+
+// zoneShare is one zone's share of the gateway nodes: gatewayNodes over
+// the zones of all nodes (topology.kubernetes.io/zone; nodes without the
+// label count as one zone), rounded up.
+func zoneShare(nodes []corev1.Node, gatewayNodes int) int {
+	zones := map[string]bool{}
+	for _, n := range nodes {
+		zones[n.Labels[corev1.LabelTopologyZone]] = true
+	}
+	if len(zones) == 0 {
+		return 0
 	}
+	return (gatewayNodes + len(zones) - 1) / len(zones)
 }
diff --git a/cmd/nodeguard/main_test.go b/cmd/nodeguard/main_test.go
index 289238e..2821752 100644
--- a/cmd/nodeguard/main_test.go
+++ b/cmd/nodeguard/main_test.go
@@ -11,2 +11,4 @@ import (
 	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
+	"github.com/prometheus/client_golang/prometheus"
+	"github.com/prometheus/client_golang/prometheus/testutil"
 	"k8s.io/apimachinery/pkg/runtime"
@@ -79,3 +81,3 @@ func TestTaintsAGatewayNodeLostPastTheThreshold(t *testing.T) {
 	}...)
-	g := &guard{client: c, threshold: 2 * time.Minute, now: func() time.Time { return t0.Add(3 * time.Minute) }}
+	g := newGuard(c, 2*time.Minute, func() time.Time { return t0.Add(3 * time.Minute) }, prometheus.NewRegistry())
 	g.round(context.Background())
@@ -119,3 +121,3 @@ func TestTaintsAtTheThreshold(t *testing.T) {
 	now := t0.Add(2*time.Minute - time.Second)
-	g := &guard{client: c, threshold: 2 * time.Minute, now: func() time.Time { return now }}
+	g := newGuard(c, 2*time.Minute, func() time.Time { return now }, prometheus.NewRegistry())
 	g.round(context.Background())
@@ -142,3 +144,3 @@ func TestUntaintsAReadyNode(t *testing.T) {
 		pod("im", "gw-0", "gateway", "back"))
-	g := &guard{client: c, threshold: 2 * time.Minute, now: func() time.Time { return t0.Add(10 * time.Minute) }}
+	g := newGuard(c, 2*time.Minute, func() time.Time { return t0.Add(10 * time.Minute) }, prometheus.NewRegistry())
 	g.round(context.Background())
@@ -162 +164,115 @@ func TestRunRefusesANonPositiveThreshold(t *testing.T) {
 }
+
+// zoned: n's node in zone z (the label topology.kubernetes.io/zone).
+func zoned(n *corev1.Node, z string) *corev1.Node {
+	n.Labels = map[string]string{corev1.LabelTopologyZone: z}
+	return n
+}
+
+// Six gateway nodes over three zones, all lost: one zone's share (2) is
+// tainted, the two lost longest; the other four are held and counted. A
+// second round changes nothing.
+func TestTaintsAtMostOneZoneShare(t *testing.T) {
+	objs := []runtime.Object{}
+	for i, n := range []string{"c2", "a1", "b1", "a2", "c1", "b2"} {
+		at := map[string]time.Duration{"a1": 0, "b1": 10 * time.Second, "c1": 20 * time.Second, "a2": 30 * time.Second, "b2": 40 * time.Second, "c2": 50 * time.Second}[n]
+		objs = append(objs, zoned(node(n, corev1.ConditionUnknown, at), n[:1]), pod("im", "gw-"+string(rune('0'+i)), "gateway", n))
+	}
+	c := fake.NewClientset(objs...)
+	g := newGuard(c, 2*time.Minute, func() time.Time { return t0.Add(5 * time.Minute) }, prometheus.NewRegistry())
+	g.round(context.Background())
+	taints, patches := state(t, c)
+	for n, ts := range taints {
+		if want := n == "a1" || n == "b1"; (len(ts) == 1) != want {
+			t.Errorf("node %s: taints %v, tainted want %v", n, ts, want)
+		}
+	}
+	if patches != 2 || testutil.ToFloat64(g.held) != 4 {
+		t.Errorf("%d patches, held %v; want 2 and 4", patches, testutil.ToFloat64(g.held))
+	}
+	g.round(context.Background())
+	if _, p := state(t, c); p != 2 || testutil.ToFloat64(g.held) != 4 {
+		t.Errorf("after a second round %d patches, held %v; want 2 and 4", p, testutil.ToFloat64(g.held))
+	}
+}
+
+// A node that still carries the taint and is not Ready counts toward the
+// limit, also once its gateway pod has moved (here to the spare s1): with
+// six gateway nodes over three zones one more is tainted, one held. Once
+// the tainted nodes are Ready again they are untainted and nothing is held.
+func TestTaintedNodesCountTowardTheLimit(t *testing.T) {
+	oos := corev1.Taint{Key: corev1.TaintNodeOutOfService, Value: "nodeshutdown", Effect: corev1.TaintEffectNoExecute}
+	objs := []runtime.Object{zoned(node("old", corev1.ConditionUnknown, 0, oos), "a")}
+	for i, n := range []string{"s1", "a2", "b1", "b2", "c1", "c2"} {
+		st := corev1.ConditionTrue
+		if n == "b1" || n == "c1" {
+			st = corev1.ConditionUnknown
+		}
+		objs = append(objs, zoned(node(n, st, time.Duration(i)*time.Second), n[:1]), pod("im", "gw-"+string(rune('0'+i)), "gateway", n))
+	}
+	c := fake.NewClientset(objs...)
+	now := t0.Add(5 * time.Minute)
+	g := newGuard(c, 2*time.Minute, func() time.Time { return now }, prometheus.NewRegistry())
+	g.round(context.Background())
+	taints, patches := state(t, c)
+	if len(taints["b1"]) != 1 || len(taints["c1"]) != 0 || patches != 1 || testutil.ToFloat64(g.held) != 1 {
+		t.Errorf("b1 %v, c1 %v, %d patches, held %v; want b1 tainted, c1 held, 1 patch, held 1",
+			taints["b1"], taints["c1"], patches, testutil.ToFloat64(g.held))
+	}
+	for _, n := range []string{"old", "b1"} {
+		nd, err := c.CoreV1().Nodes().Get(context.Background(), n, metav1.GetOptions{})
+		if err != nil {
+			t.Fatal(err)
+		}
+		nd.Status.Conditions[0].Status = corev1.ConditionTrue
+		if _, err := c.CoreV1().Nodes().Update(context.Background(), nd, metav1.UpdateOptions{}); err != nil {
+			t.Fatal(err)
+		}
+	}
+	g.round(context.Background())
+	if taints, _ := state(t, c); len(taints["old"]) != 0 || len(taints["b1"]) != 0 || len(taints["c1"]) != 1 || testutil.ToFloat64(g.held) != 0 {
+		t.Errorf("old %v, b1 %v, c1 %v, held %v; want old and b1 untainted, c1 tainted, held 0",
+			taints["old"], taints["b1"], taints["c1"], testutil.ToFloat64(g.held))
+	}
+}
+
+// Nodes without the zone label are one zone (kind): every lost gateway
+// node is tainted.
+func TestNodesWithoutAZoneAreOneZone(t *testing.T) {
+	objs := []runtime.Object{}
+	for i := range 6 {
+		n := "n" + string(rune('0'+i))
+		objs = append(objs, node(n, corev1.ConditionUnknown, 0), pod("im", "gw-"+string(rune('0'+i)), "gateway", n))
+	}
+	c := fake.NewClientset(objs...)
+	g := newGuard(c, 2*time.Minute, func() time.Time { return t0.Add(5 * time.Minute) }, prometheus.NewRegistry())
+	g.round(context.Background())
+	if _, p := state(t, c); p != 6 || testutil.ToFloat64(g.held) != 0 {
+		t.Errorf("%d patches, held %v; want 6 and 0", p, testutil.ToFloat64(g.held))
+	}
+}
+
+func TestZoneShare(t *testing.T) {
+	ns := func(zones ...string) (out []corev1.Node) {
+		for _, z := range zones {
+			n := corev1.Node{}
+			if z != "-" {
+				n.Labels = map[string]string{corev1.LabelTopologyZone: z}
+			}
+			out = append(out, n)
+		}
+		return out
+	}
+	for _, tc := range []struct {
+		nodes []corev1.Node
+		gw    int
+		want  int
+	}{
+		{ns("a", "b", "c", "a", "b", "c"), 6, 2}, {ns("a", "b", "c"), 7, 3}, {ns("a", "b", "c"), 1, 1},
+		{ns("-", "-"), 6, 6}, {ns("a", "-"), 6, 3}, {nil, 0, 0},
+	} {
+		if got := zoneShare(tc.nodes, tc.gw); got != tc.want {
+			t.Errorf("zoneShare(%d nodes, %d) = %d, want %d", len(tc.nodes), tc.gw, got, tc.want)
+		}
+	}
+}
diff --git a/deploy/k8s/base/logic.yaml b/deploy/k8s/base/logic.yaml
index 93cadc1..d39e9b5 100644
--- a/deploy/k8s/base/logic.yaml
+++ b/deploy/k8s/base/logic.yaml
@@ -1,2 +1,4 @@
-# minReplicas covers the storm peak (R2-O7); the PDB keeps that many.
+# The storm need S = 2 (a placeholder until the load test sizes it, R2-O7):
+# minReplicas S + 1, the PDB keeps S, so one eviction is always allowed
+# (6d3-E4).
 apiVersion: apps/v1
@@ -6,3 +8,3 @@ metadata:
 spec:
-  replicas: 2
+  replicas: 3
   selector:
@@ -82,3 +84,3 @@ spec:
     name: logic
-  minReplicas: 2
+  minReplicas: 3
   maxReplicas: 8
diff --git a/deploy/k8s/base/netpol.yaml b/deploy/k8s/base/netpol.yaml
index 962bb68..b42a847 100644
--- a/deploy/k8s/base/netpol.yaml
+++ b/deploy/k8s/base/netpol.yaml
@@ -42 +42,18 @@ spec:
         - port: 9090
+---
+apiVersion: networking.k8s.io/v1
+kind: NetworkPolicy
+metadata:
+  name: nodeguard
+spec:
+  podSelector:
+    matchLabels:
+      app: nodeguard
+  policyTypes: ["Ingress"]
+  ingress:
+    - from:
+        - namespaceSelector:
+            matchLabels:
+              kubernetes.io/metadata.name: monitoring
+      ports:
+        - port: 9090
diff --git a/deploy/k8s/base/nodeguard.yaml b/deploy/k8s/base/nodeguard.yaml
index 9ba9334..0a73aba 100644
--- a/deploy/k8s/base/nodeguard.yaml
+++ b/deploy/k8s/base/nodeguard.yaml
@@ -1,3 +1,3 @@
 # The node-loss controller (R5S-O3, cmd/nodeguard): it lists the nodes and
-# the gateway pods and patches node taints, nothing else. It never runs
+# the gateway pods and patches node taints, nothing else; /metrics on 9090. It never runs
 # beside a gateway: a lost node would take its own controller with it.
@@ -81,2 +81,5 @@ spec:
           command: ["/nodeguard"]
+          ports:
+            - name: admin
+              containerPort: 9090
           resources:
diff --git a/deploy/k8s/manifests_test.go b/deploy/k8s/manifests_test.go
index 607a27b..daec034 100644
--- a/deploy/k8s/manifests_test.go
+++ b/deploy/k8s/manifests_test.go
@@ -85,4 +85,4 @@ func deployment(docs []any, name string) (out []*appsv1.Deployment) {
 func TestManifestsDecodeStrictly(t *testing.T) {
-	if n := len(load(t, ".")); n != 21 {
-		t.Fatalf("%d documents, want the base's 17 and the local overlay's 4", n)
+	if n := len(load(t, ".")); n != 22 {
+		t.Fatalf("%d documents, want the base's 18 and the local overlay's 4", n)
 	}
@@ -126,4 +126,5 @@ func TestNotReadyAddresses(t *testing.T) {
 
-// R5S-O5: one gateway at a time, Logic never below minReplicas, gateway
-// pods not evicted by the autoscaler.
+// R5S-O5: one gateway at a time; Logic keeps the storm need S =
+// minReplicas - 1 and runs minReplicas, so one eviction is allowed
+// (6d3-E4); gateway pods not evicted by the autoscaler.
 func TestDisruptionBudgets(t *testing.T) {
@@ -142,4 +143,7 @@ func TestDisruptionBudgets(t *testing.T) {
 	min := int(*hpa[0].Spec.MinReplicas)
-	if p := pdbs["logic"]; p == nil || p.Spec.MinAvailable == nil || p.Spec.MinAvailable.IntValue() != min || p.Spec.MaxUnavailable != nil {
-		t.Errorf("logic PDB %+v, want minAvailable %d (minReplicas) only", p, min)
+	if min != 3 {
+		t.Errorf("logic minReplicas %d, want 3 (S = 2, plus 1)", min)
+	}
+	if p := pdbs["logic"]; p == nil || p.Spec.MinAvailable == nil || p.Spec.MinAvailable.IntValue() != min-1 || p.Spec.MaxUnavailable != nil {
+		t.Errorf("logic PDB %+v, want minAvailable %d (minReplicas - 1) only", p, min-1)
 	}
@@ -186,3 +190,3 @@ func TestGatewayPods(t *testing.T) {
 func TestAdminPortPolicy(t *testing.T) {
-	want := map[string][]int{"gateway": {8000, 9100}, "logic": {9000, 9001}}
+	want := map[string][]int{"gateway": {8000, 9100}, "logic": {9000, 9001}, "nodeguard": nil}
 	for _, np := range only[*networkingv1.NetworkPolicy](load(t, "base")) {
@@ -218,3 +222,3 @@ func TestAdminPortPolicy(t *testing.T) {
 // nothing more; one replica under its own ServiceAccount, never on a node
-// with a gateway pod, at the default threshold (2 min).
+// with a gateway pod, at the default threshold (2 min), /metrics on 9090.
 func TestNodeGuard(t *testing.T) {
@@ -247,2 +251,5 @@ func TestNodeGuard(t *testing.T) {
 	}
+	if p := pod.Containers[0].Ports; len(p) != 1 || p[0].Name != "admin" || p[0].ContainerPort != 9090 {
+		t.Errorf("nodeguard ports %+v, want admin 9090 only", p)
+	}
 	var terms []corev1.PodAffinityTerm
diff --git a/scripts/tier3/drain.sh b/scripts/tier3/drain.sh
index c25d9ff..3c69776 100755
--- a/scripts/tier3/drain.sh
+++ b/scripts/tier3/drain.sh
@@ -3,3 +3,4 @@
 # budgets (R5S-O5) under 1M x TIER3_SCALE SDK clients, on the kind cluster
-# with the spare node (untainted at the start):
+# with the spare node (untainted at the start) and the spare Logic node
+# (Plan 6d4, tainted until the Logic drain):
 #   gateways  kubectl drain of gw-0's and gw-1's nodes, started together.
@@ -13,6 +14,8 @@
 #             the first pod is gone (drain-2): one SLO per eviction.
-#   Logic     kubectl drain --pod-selector=app=logic of the Logic node with a
-#             60s timeout: the PDB (minAvailable 2 = replicas) refuses every
-#             eviction, so the drain cannot finish (#154.3). Only Logic pods:
-#             the probe pods there belong to no controller (#156.3).
+#   Logic     the spare Logic node untainted, then kubectl drain
+#             --pod-selector=app=logic of the Logic node with a 180s
+#             timeout: 3 replicas, PDB minAvailable 2 (the storm need S),
+#             so one eviction at a time; each replacement starts on the
+#             spare Logic node, and the drain finishes (6d3-E4). Only Logic
+#             pods: the probe pods there belong to no controller (#156.3).
 #   uncordon  the Logic node and the second pod's node (it comes back
@@ -26,3 +29,3 @@
 #   Exit code: 0 if every check passes, 1 if any check fails, 2 if the host is refused.
-#   About 13 minutes (setup ~6, ramp ~2, gateway drains ~3, Logic ~1, uncordon ~1).
+#   About 14 minutes (setup ~6, ramp ~2, gateway drains ~3, Logic ~2, uncordon ~1).
 #
@@ -41,7 +44,8 @@
 #   drain_backoff   fewer than 1% of the clients reach backoff
-#   logic_drain     the drain fails (timeout, the budget named); 2 Logic pods
-#                   Ready in every round, the same two, none deleting
+#   logic_drain     the drain exits 0; at least 2 Logic pods Ready and not
+#                   deleting in every round; 6 pods seen (3 old, 3 new);
+#                   at the end 3 Ready, all on the spare Logic node
 #   uncordon        6 gateways Ready, the second on its own node, no node
 #                   cordoned
-#   pods, processes no pod restarted (9 Ready); Redis and loadgen ended well
+#   pods, processes no pod restarted (10 Ready); Redis and loadgen ended well
 set -uo pipefail
@@ -59,3 +63,4 @@ CLIENTS=${DRAIN_CLIENTS:-$(awk -v s="$T3_SCALE" 'BEGIN { printf "%d\n", 1000000
 RATE=${DRAIN_RATE:-2000}
-DRAIN_TIMEOUT=400 LOGIC_TIMEOUT=60 SETTLE=5
+DRAIN_TIMEOUT=400 LOGIC_TIMEOUT=180 SETTLE=5
+T3_LOGIC_SPARE=1
 t2_not_covered "rolling restart (Plan 6d2) and node loss (scenario nodeloss)" \
@@ -80,7 +85,9 @@ gateway_checks() {
 
-# logic_check: from RCL (the drain's exit), LOGIC_LOG, LA (t3_available).
+# logic_check: from RCL (the drain's exit), LOGIC_LOG, LA (t3_available),
+# LEND (the Logic pods' "node ready" lines after), LSPARE (that node).
 logic_check() {
-  t2_check logic_drain "$([ "$RCL" != 0 ] && grep -q 'disruption budget' <<<"$LOGIC_LOG" &&
-    [ "$(lg_true - 'd["rounds"] >= 10 and d["min"] == 2 and d["uids"] == 2 and d["deleting"] == 0' <<<"$LA")" = true ] && echo true || echo false)" \
-    "\"exit\": $RCL, \"logic\": $LA, \"drain_log\": $(t2_json_str "$(tail -n 4 <<<"$LOGIC_LOG")")"
+  t2_check logic_drain "$([ "$RCL" = 0 ] &&
+    [ "$(lg_true - 'd["rounds"] >= 5 and d["min"] >= 2 and d["uids"] == 6' <<<"$LA")" = true ] &&
+    [ "$(grep -c "^$LSPARE true$" <<<"$LEND")" = 3 ] && [ "$(wc -l <<<"$LEND")" = 3 ] && echo true || echo false)" \
+    "\"exit\": $RCL, \"logic\": $LA, \"after\": $(t2_json_str "$LEND"), \"drain_log\": $(t2_json_str "$(tail -n 4 <<<"$LOGIC_LOG")")"
 }
@@ -138,5 +145,8 @@ t2_field drain_steps "$STEPS"
 
-# The Logic node: its Logic pods only, a round a second while the drain runs.
+# The Logic node: its Logic pods only, a round a second while the drain
+# runs; the replacements go to the spare Logic node.
 lh=$T2_OUT/logic-host.txt
 : >"$lh"
+LSPARE=$(kubectl get nodes -l goim.io/logic-spare -o jsonpath='{.items[0].metadata.name}')
+t3_logic_spare_untaint >>"$T2_OUT/drain-logic.err" 2>&1
 kubectl drain "$T3_LOGIC_NODE" --pod-selector=app=logic --timeout=${LOGIC_TIMEOUT}s >"$T2_OUT/drain-logic.log" 2>&1 &
@@ -151,2 +161,3 @@ LA=$(t3_available "$lh")
 LA=${LA:-null}
+LEND=$(kubectl -n im get pods -l app=logic -o jsonpath='{range .items[*]}{.spec.nodeName} {.status.containerStatuses[0].ready}{"\n"}{end}')
 logic_check
@@ -168,3 +179,3 @@ lg_stop_all
 after=$(kubectl -n im get pods -o jsonpath='{range .items[*]}{.metadata.name} {.status.containerStatuses[0].ready} {.status.containerStatuses[0].restartCount}{"\n"}{end}')
-t2_check pods "$(t2_bool [ "$(awk '$2 == "true" && $3 == 0' <<<"$after" | wc -l)" = 9 ])" "\"pods\": $(t2_json_str "$after")"
+t2_check pods "$(t2_bool [ "$(awk '$2 == "true" && $3 == 0' <<<"$after" | wc -l)" = 10 ])" "\"pods\": $(t2_json_str "$after")"
 stack_down
diff --git a/scripts/tier3/kind-logic-spare.yaml b/scripts/tier3/kind-logic-spare.yaml
new file mode 100644
index 0000000..9085130
--- /dev/null
+++ b/scripts/tier3/kind-logic-spare.yaml
@@ -0,0 +1,16 @@
+  # Appended to kind.yaml when T3_LOGIC_SPARE=1 (Plan 6d4, 6d3-E4): the
+  # spare Logic node, for drain's Logic drain. goim.io/logic-spare keeps
+  # Logic off it until the scenario removes that taint
+  # (t3_logic_spare_untaint).
+  - role: worker
+    labels:
+      goim.io/role: logic
+      goim.io/logic-spare: "true"
+    kubeadmConfigPatches:
+      - |
+        kind: JoinConfiguration
+        nodeRegistration:
+          taints:
+            - key: goim.io/logic-spare
+              value: "true"
+              effect: NoSchedule
diff --git a/scripts/tier3/lib.sh b/scripts/tier3/lib.sh
index 15647c4..c4ede98 100644
--- a/scripts/tier3/lib.sh
+++ b/scripts/tier3/lib.sh
@@ -79,7 +79,9 @@ t3_stop() {
 
-# t3_kind_config FILE: kind.yaml, plus the spare node (kind-spare.yaml,
-# the last worker) when T3_SPARE=1.
+# t3_kind_config FILE: kind.yaml, plus the spare node (kind-spare.yaml)
+# when T3_SPARE=1, then the spare Logic node (kind-logic-spare.yaml) when
+# T3_LOGIC_SPARE=1, each after the workers before it.
 t3_kind_config() {
   cat scripts/tier3/kind.yaml >"$1" || return 1
-  [ "${T3_SPARE:-0}" != 1 ] || cat scripts/tier3/kind-spare.yaml >>"$1"
+  [ "${T3_SPARE:-0}" != 1 ] || cat scripts/tier3/kind-spare.yaml >>"$1" || return 1
+  [ "${T3_LOGIC_SPARE:-0}" != 1 ] || cat scripts/tier3/kind-logic-spare.yaml >>"$1"
 }
@@ -202,3 +204,3 @@ t3_sources() {
   sudo -n /usr/local/sbin/goim-srcaddr add "$T3_BRIDGE" "$1" || return 1
-  T3_LB=$(kubectl get nodes -l goim.io/role=logic -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}'):$T3_NODEPORT
+  T3_LB=$(kubectl get nodes -l 'goim.io/role=logic,!goim.io/logic-spare' -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}'):$T3_NODEPORT
   cat >"$STACK_DIR/stack.env" <<ENV
@@ -538,6 +540,7 @@ t3_logic_kicks() {
 # ...], "listed" (its log has a first round: it can list nodes and
-# pods), "errors" (its log's ERROR lines), "out_of_service" (the nodes
-# with the node.kubernetes.io/out-of-service taint)}.
+# pods), "held" (goim_nodeguard_held_nodes from its /metrics, null if
+# not read), "errors" (its log's ERROR lines), "out_of_service" (the
+# nodes with the node.kubernetes.io/out-of-service taint)}.
 t3_nodeguard() {
-  local pods log nodes
+  local pods log nodes held
   pods=$(kubectl -n im get pods -l app=nodeguard -o jsonpath='{range .items[*]}{.spec.nodeName} {.status.containerStatuses[0].ready} {.status.containerStatuses[0].restartCount}{"\n"}{end}')
@@ -545,6 +548,7 @@ t3_nodeguard() {
   nodes=$(kubectl get nodes -o jsonpath='{range .items[*]}{.metadata.name} {.spec.taints[*].key}{"\n"}{end}')
-  python3 - "$pods" "$log" "$nodes" <<'PY'
+  held=$(stack_metric_in "$(t3_metrics "$(kubectl -n im get pods -l app=nodeguard -o jsonpath='{.items[0].status.podIP}')")" goim_nodeguard_held_nodes)
+  python3 - "$pods" "$log" "$nodes" "$held" <<'PY'
 import json, sys
-pods, log, nodes = sys.argv[1:]
-print(json.dumps({"pods": pods.splitlines(), "listed": "nodeguard: first round" in log,
+pods, log, nodes, held = sys.argv[1:]
+print(json.dumps({"pods": pods.splitlines(), "listed": "nodeguard: first round" in log, "held": json.loads(held),
                   "errors": [l for l in log.splitlines() if " ERROR " in l],
@@ -554,2 +558,9 @@ PY
 
+# t3_logic_spare_untaint: Logic may land on the spare Logic node.
+t3_logic_spare_untaint() {
+  local s
+  s=$(kubectl get nodes -l goim.io/logic-spare -o jsonpath='{.items[*].metadata.name}') && [ -n "$s" ] || return 1
+  kubectl taint node "$s" goim.io/logic-spare:NoSchedule- >/dev/null
+}
+
 # t3_spare: the spare node's name (empty without one).
@@ -594,5 +605,5 @@ t3_setup() {
   t3_sources $((($1 + 4999) / 5000)) >"$T2_OUT/sources.log" 2>&1 || t3_stop "goim-srcaddr" "$T2_OUT/sources.log"
-  T3_LOGIC_NODE=$(kubectl get nodes -l goim.io/role=logic -o jsonpath='{.items[0].metadata.name}')
+  T3_LOGIC_NODE=$(kubectl get nodes -l 'goim.io/role=logic,!goim.io/logic-spare' -o jsonpath='{.items[0].metadata.name}')
   read -ra T3_LOGIC_IPS <<<"$(kubectl -n im get pods -l app=logic -o jsonpath='{.items[*].status.podIP}')"
-  [ "${#T3_LOGIC_IPS[@]}" = 2 ] || t3_stop "Logic pods: ${#T3_LOGIC_IPS[@]}, want 2" "$T2_OUT/deploy.log"
+  [ "${#T3_LOGIC_IPS[@]}" = 3 ] || t3_stop "Logic pods: ${#T3_LOGIC_IPS[@]}, want 3" "$T2_OUT/deploy.log"
   docker exec "$T3_LOGIC_NODE" cat /proc/net/ip_vs >"$T2_OUT/ip_vs-start.txt" 2>&1
diff --git a/scripts/tier3/lib_test.sh b/scripts/tier3/lib_test.sh
index c4ac22d..f34eec3 100755
--- a/scripts/tier3/lib_test.sh
+++ b/scripts/tier3/lib_test.sh
@@ -93,2 +93,15 @@ expect "kind config: 9 nodes, the 7th gateway node last, both taints" "$r" \
   "9 7 {'goim.io/role': 'gateway', 'goim.io/spare': 'true'} [('goim.io/role', 'NoSchedule'), ('goim.io/spare', 'NoSchedule')]"
+T3_SPARE=1 T3_LOGIC_SPARE=1 t3_kind_config "$tmp/kind2.yaml"
+out=$(KIND_EXPERIMENTAL_PROVIDER=docker PATH=$tmp/bin:$PATH "$K8S/kind" create cluster --name t3-test --config "$tmp/kind2.yaml" 2>&1)
+contains "kind config: both spares decode, kind goes on to docker" "$out" "docker info"
+r=$(python3 - "$tmp/kind2.yaml" <<'PY'
+import sys, yaml
+n = yaml.safe_load(open(sys.argv[1]))["nodes"]
+s = n[-1]
+taints = yaml.safe_load(s["kubeadmConfigPatches"][0])["nodeRegistration"]["taints"]
+print(len(n), n[-2]["labels"].get("goim.io/spare"), s["labels"], [(t["key"], t["effect"]) for t in taints])
+PY
+)
+expect "kind config: 10 nodes, the spare Logic node after the spare, its taint" "$r" \
+  "10 true {'goim.io/role': 'logic', 'goim.io/logic-spare': 'true'} [('goim.io/logic-spare', 'NoSchedule')]"
 
@@ -280,2 +293,3 @@ cat >"$tmp/guard/kubectl" <<'K'
 case "$*" in
+  *"app=nodeguard -o jsonpath={.items[0].status.podIP}"*) echo 10.244.0.9 ;;
   *"get pods -l app=nodeguard"*) echo "goim-t3-control-plane true 0" ;;
@@ -286,5 +300,8 @@ K
 chmod +x "$tmp/guard/kubectl"
-expect "nodeguard: pods, first round, errors, tainted nodes" "$(PATH=$tmp/guard:$PATH t3_nodeguard)" \
-  '{"pods": ["goim-t3-control-plane true 0"], "listed": true, "errors": ["2026/11/28 12:00:10 ERROR nodeguard: list nodes err=x"], "out_of_service": ["goim-t3-worker"]}'
+t3_metrics() { [ "$1" = 10.244.0.9 ] && [ -z "${NOMETRICS:-}" ] && printf '# TYPE goim_nodeguard_held_nodes gauge\ngoim_nodeguard_held_nodes 4\n'; }
+expect "nodeguard: pods, first round, held, errors, tainted nodes" "$(PATH=$tmp/guard:$PATH t3_nodeguard)" \
+  '{"pods": ["goim-t3-control-plane true 0"], "listed": true, "held": 4, "errors": ["2026/11/28 12:00:10 ERROR nodeguard: list nodes err=x"], "out_of_service": ["goim-t3-worker"]}'
 expect "nodeguard: no first round yet" "$(NOLOG=1 PATH=$tmp/guard:$PATH t3_nodeguard | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d["listed"], d["errors"])')" "False []"
+expect "nodeguard: metrics not read" "$(NOMETRICS=1 PATH=$tmp/guard:$PATH t3_nodeguard | python3 -c 'import json,sys; print(json.load(sys.stdin)["held"])')" "None"
+. scripts/tier3/lib.sh # t3_metrics back
 
@@ -296,3 +313,4 @@ cat >"$tmp/spare/kubectl" <<K
 echo "kubectl \$*" >>"$tmp/spare/calls"
-case "\$*" in *"get nodes -l goim.io/spare"*) [ -n "\${NOSPARE:-}" ] || echo goim-t3-worker8 ;; esac
+case "\$*" in *"get nodes -l goim.io/spare"*) [ -n "\${NOSPARE:-}" ] || echo goim-t3-worker8 ;;
+  *"get nodes -l goim.io/logic-spare"*) [ -n "\${NOSPARE:-}" ] || echo goim-t3-worker9 ;; esac
 K
@@ -311,2 +329,4 @@ expect "spare: no spare, no untaint" "$(NOSPARE=1 spare t3_spare_untaint)" "rc=1
 expect "spare: no spare, no pin" "$(NOSPARE=1 spare t3_spare_pin X)" "rc=1 "
+expect "logic spare: untaint" "$(spare t3_logic_spare_untaint)" "rc=0 kubectl taint node goim-t3-worker9 goim.io/logic-spare:NoSchedule-"
+expect "logic spare: none, no untaint" "$(NOSPARE=1 spare t3_logic_spare_untaint)" "rc=1 "
 
diff --git a/scripts/tier3/nodeloss.sh b/scripts/tier3/nodeloss.sh
index 2f57275..fe75d1f 100755
--- a/scripts/tier3/nodeloss.sh
+++ b/scripts/tier3/nodeloss.sh
@@ -51,3 +51,3 @@
 #                      gateway container left running on the node within 120s
-#   pods, processes    no pod restarted (9 Ready); Redis and loadgen ended well
+#   pods, processes    no pod restarted (10 Ready); Redis and loadgen ended well
 set -uo pipefail
@@ -181,3 +181,3 @@ lg_stop_all
 after=$(kubectl -n im get pods -o jsonpath='{range .items[*]}{.metadata.name} {.status.containerStatuses[0].ready} {.status.containerStatuses[0].restartCount}{"\n"}{end}')
-t2_check pods "$(t2_bool [ "$(awk '$2 == "true" && $3 == 0' <<<"$after" | wc -l)" = 9 ])" "\"pods\": $(t2_json_str "$after")"
+t2_check pods "$(t2_bool [ "$(awk '$2 == "true" && $3 == 0' <<<"$after" | wc -l)" = 10 ])" "\"pods\": $(t2_json_str "$after")"
 stack_down
diff --git a/scripts/tier3/restart.sh b/scripts/tier3/restart.sh
index 0c3c30f..f43cef4 100755
--- a/scripts/tier3/restart.sh
+++ b/scripts/tier3/restart.sh
@@ -115,3 +115,3 @@ logic_node=$(kubectl get nodes -l goim.io/role=logic -o jsonpath='{.items[0].met
 read -ra logic_ips <<<"$(kubectl -n im get pods -l app=logic -o jsonpath='{.items[*].status.podIP}')"
-[ "${#logic_ips[@]}" = 2 ] || t3_stop "Logic pods: ${#logic_ips[@]}, want 2" "$T2_OUT/deploy.log"
+[ "${#logic_ips[@]}" = 3 ] || t3_stop "Logic pods: ${#logic_ips[@]}, want 3" "$T2_OUT/deploy.log"
 docker exec "$logic_node" cat /proc/net/ip_vs >"$T2_OUT/ip_vs-start.txt" 2>&1
@@ -248,3 +248,3 @@ lg_stop_all
 after=$(kubectl -n im get pods -o jsonpath='{range .items[*]}{.metadata.name} {.status.containerStatuses[0].ready} {.status.containerStatuses[0].restartCount}{"\n"}{end}')
-t2_check pods "$(t2_bool [ "$(awk '$2 == "true" && $3 == 0' <<<"$after" | wc -l)" = 9 ])" "\"pods\": $(t2_json_str "$after")"
+t2_check pods "$(t2_bool [ "$(awk '$2 == "true" && $3 == 0' <<<"$after" | wc -l)" = 10 ])" "\"pods\": $(t2_json_str "$after")"
 stack_down
diff --git a/scripts/tier3/smoke.sh b/scripts/tier3/smoke.sh
index 7e2ffa4..3edc75f 100755
--- a/scripts/tier3/smoke.sh
+++ b/scripts/tier3/smoke.sh
@@ -22,3 +22,3 @@
 # servers), nodeguard (Ready on the control plane, has listed, no error,
-# no node out of service), pods (none restarted), processes.
+# none held, no node out of service), pods (none restarted), processes.
 set -uo pipefail
@@ -116,2 +116,3 @@ t2_check redis_from_pods "$(t2_bool [ "$pong" = "+PONG+OK+PONG+OK+PONG+OK+PONG+O
 gw_ip=$(awk '$2 == "gw-0" { print $4 }' <<<"$pods") logic_ip=$(awk '$1 == "logic" { print $4; exit }' <<<"$pods")
+guard_ip=$(kubectl -n im get pods -l app=nodeguard -o jsonpath='{.items[0].status.podIP}')
 reach() { if t3_exec "$1" "${@:2}" >/dev/null 2>&1; then echo open; else echo closed; fi; }
@@ -122,2 +123,4 @@ p=$(printf '"%s": "%s", ' \
   other_logic_admin "$(reach goim-other wget -q -T 3 -O /dev/null "http://$logic_ip:9090/readyz")" \
+  mon_guard_admin "$(reach monitoring wget -q -T 3 -O /dev/null "http://$guard_ip:9090/metrics")" \
+  other_guard_admin "$(reach goim-other wget -q -T 3 -O /dev/null "http://$guard_ip:9090/metrics")" \
   other_gw_client "$(reach goim-other sh -c "$T3_TCP" "$gw_ip" 8000)" \
@@ -127,3 +130,3 @@ p="{${p%, }}"
 t2_check admin_policy "$(lg_true - 'd == {"mon_gw_admin": "open", "mon_logic_admin": "open", "other_gw_admin": "closed",
-  "other_logic_admin": "closed", "other_gw_client": "open", "other_gw_kick": "open", "other_logic_grpc": "open"}' <<<"$p")" "\"reach\": $p"
+  "other_logic_admin": "closed", "mon_guard_admin": "open", "other_guard_admin": "closed", "other_gw_client": "open", "other_gw_kick": "open", "other_logic_grpc": "open"}' <<<"$p")" "\"reach\": $p"
 
@@ -148,3 +151,3 @@ t2_check ipvs "$(lg_true - 'd is not None and d["scheduler"] == "lc" and d["serv
 g=$(t3_nodeguard)
-t2_check nodeguard "$(lg_true - "d['pods'] == ['$T3_CLUSTER-control-plane true 0'] and d['listed'] and not d['errors'] and not d['out_of_service']" <<<"$g")" "\"nodeguard\": $g"
+t2_check nodeguard "$(lg_true - "d['pods'] == ['$T3_CLUSTER-control-plane true 0'] and d['listed'] and d['held'] == 0 and not d['errors'] and not d['out_of_service']" <<<"$g")" "\"nodeguard\": $g"
 
@@ -152,3 +155,3 @@ lg_stop
 after=$(kubectl -n im get pods -o jsonpath='{range .items[*]}{.metadata.name} {.status.containerStatuses[0].ready} {.status.containerStatuses[0].restartCount}{"\n"}{end}')
-t2_check pods "$(t2_bool [ "$(awk '$2 == "true" && $3 == 0' <<<"$after" | wc -l)" = 9 ])" "\"pods\": $(t2_json_str "$after")"
+t2_check pods "$(t2_bool [ "$(awk '$2 == "true" && $3 == 0' <<<"$after" | wc -l)" = 10 ])" "\"pods\": $(t2_json_str "$after")"
 stack_down
```

## Execution Notes

Executed 2026-11-30, Native (inline; one fresh whole-branch review on the most capable model, one fix pass). Choices #160 decided by the user 2026-11-30, all as proposed; (2) amended after the final review (below). Commits: Task 1 `1adadd3`; Task 2 `5561fb6`; Task 3 `37e556a` (all three equal to the prototype `b43190f`); final-review fixes `f3b668a`, `0c9b755`, `321ca9e`, `80bf853`; host-run fix `fcfed20`; deferred minors, fixed at the user's request, `a3bf6de`, `0895fe5`.

**Dev checks:** `go vet ./...` clean; `go test -race ./cmd/nodeguard` and `go test ./deploy/k8s` pass; `make test-scripts` and `make test` pass. Flaky, not caused by this plan (no change under `internal/` or `scripts/tier2/`): `internal/loadgen` `TestSDKResendsARefusedHandshake` failed once in one `make test` (passed `-count=5` alone and in the next full run); `scripts/tier2/lib_test.sh` "windows: two named windows pass" failed 1 of 3 runs on an unchanged tree (a `sleep 0.2` timing test on the 2-core dev box).

**Final review** (fresh reviewer): one Critical, two Important, six Minor.
- Critical, fixed `0c9b755`: the smoke's `ready` check still wanted 2 Logic pods (the plan's patch had the same gap). A script test now checks that every Logic pod count in the scenarios equals the base's replicas (RED 2,3,3 → GREEN).
- Important, fixed `f3b668a`, **#160 (2) amended by the user**: zones counted over all nodes made the share too small when a zone held no gateway node (12 gateway nodes over a, b, c and Logic in d: share 3, so a real zone loss would hold one gateway node). Zones now come from the gateway nodes and the nodes still tainted; `TestZoneShare` covers both cases (RED 3 → GREEN 4).
- Important, fixed `321ca9e` (no dev test; the host's `drain` run passed): `kubectl drain` exits once the last old Logic pod is gone, before its replacement is Ready; the Logic rounds now go on until 3 are Ready (≤ 60s).
- Minors: gofmt of the test's imports (`80bf853`); then, at the user's request (`a3bf6de`, `0895fe5`): a `/metrics` address that cannot be bound stops nodeguard (`TestRunRefusesAnAdminAddressInUse`); a test pins one held ERROR line per round; the spare in `TestTaintedNodesCountTowardTheLimit` sits in zone a; the held gauge is kept when a round cannot list (documented: a reset to 0 would end the alert during an API outage); `drain` fails `logic_drain` at once if the spare Logic node stays tainted.

**Host runs** (Tier 2 host, 24 cores, 30 GB):
- `smoke-20261130-014935` (`80bf853`): **pass 11/11**. 3 Logic pods Ready on `goim-t3-worker7`; `admin_policy` with `mon_guard_admin` open and `other_guard_admin` closed; nodeguard `held` 0, no errors, no taint; 10 pods; 6,000 online, every gateway at 1,000.
- `drain-20261130-015643` (`80bf853`): **pass 13/13**. `logic_drain`: exit 0, 13 rounds, at least 2 Logic pods Ready in each, 6 uids, at the end 3 Ready on the spare Logic node `goim-t3-worker9` (before 6d4 the drain stalled at `minReplicas`). Gateways as 6d3b: PDB never below 5, `allowed` [0, 1]; p99 back 4.98s / 5.94s; backoff 0; 10 pods.
- `nodeloss-20261130-015112` (`80bf853`): **fail 12/13**, `nodeloss_chain` with `ready_s` null. Cause: a race in 6d3b's wait loop, not in 6d4. The loop took its sampling round, then read the pod with kubectl and stopped when it was Ready on the spare. The last round (186s after the pause) showed the new uid not yet Ready, and the kubectl read in the same iteration saw it Ready. All clients were already back on the survivors, so gw-0's Ready was the only remaining stop condition. 6d3b's run passed because the pod turned Ready during the 1s sleep. Fixed in `fcfed20`: one more round after the loop.
- `nodeloss-20261130-020724` (`fcfed20`): **pass 13/13**. Ready→Unknown 51s after the pause; taint 129s, old pod gone 135s, new gw-0 Ready on the spare 136s after the transition; 25,000 lost by Pong timeout, p99 back 19.8s from detection, backoff 0; Kicks: 964 of 5,908 first attempts time out against the frozen pod; Logic goroutine growth 423–425 of 484 per pod (3 pods); recovery: back 10s, untaint 11s, stale gateway gone 2s; nodeguard `held` 0, no errors. kind has no zone labels, so the share is all gateway nodes, as before 6d4.

**Not shown on kind:** the zone limit itself (kind has no zone labels; the unit tests cover it); the alert rule `goim_nodeguard_held_nodes > 0` belongs to the deployment's monitoring.
