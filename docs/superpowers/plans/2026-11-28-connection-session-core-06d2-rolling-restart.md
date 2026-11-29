# Plan 6d2: Tier 3 Rolling Restart on kind Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The spec's Tier 3 rolling restart (`TARGET=local`): all 6 gateways restarted under 1M × `TIER3_SCALE` SDK clients on the 6d1 kind cluster, with the rolling-restart and drain assertions, and the fresh-gateway funnel (#132) measured on IPVS `lc` and `wlc`, in one scenario `restart`.

**Architecture:** Four tasks:
- **loadgen** (Task 1): `-uid-offset` (client i logs in as `<prefix>-<offset+i>`, so a second instance can take over a group of another's sessions, and Logic sends Kicks to the gateway that holds them); the SLO gains `lost_from_detection` (loss to login, over the lost members only).
- **Tier 3 library** (Task 2): the samplers (each gateway's counters from the `monitoring` probe by pod DNS name; the pods and the Logic node's `/proc/net/ip_vs` from the host), `t3_steps` (per-step results from both), the drain-window patch, the partition, the kube-proxy scheduler switch, the conntrack, counter and Kick readers; tests on the dev machine with fakes and the pinned kubectl.
- **The scenario** (Task 3): `scripts/tier3/restart.sh`: setup as the smoke, 150k SDK clients, 3,600 light victims, then three restarts on one population: `lc`, `lc_fast`, `wlc`. A local dry run of the Kick and Reconnect mechanics on a `stack.sh` stack.
- **Host run and record** (Task 4).

Each restart sets the StatefulSet's partition to 6, starts the restart (a template change), then lowers the partition 5..0: before each step loadgen marks every client, so each draining pod's clients are in that step's population. The controller still deletes, recreates and waits for readiness.

**Tech Stack:** Go 1.27.1, bash, python3; the 6d1 pins (kind v0.33.0, kubectl v1.37.0, `kindest/node:v1.37.0`, `busybox:1.37.0`, `redis-server` 7.4.11). No new dependency.

**Spec:** `docs/superpowers/specs/2026-10-03-connection-session-core-design-rev6.md`: *Verification → Load tests*, the Tier 3 rolling restart and drain assertions (l.544: R2-O2, R3-O5, R5S-O4, R4M-7); *Gateway → Graceful drain* (l.235); *Deployment requirements → Load balancer algorithm* (l.67, R5S-O4); the failure table's rolling-restart row (l.430); *Tier 3 target* `local` (l.482–486); the SDK's pre-handshake retry and backoff (l.141, l.497). Nothing here changes the spec; one spec follow-up is proposed (choice 5 below).

Inputs: the roadmap's **#152** (6d2's shape, decided 2026-11-28, followed here), #131, #132, #149, #150, #151; Plan 6d1's *Execution Notes* (the six host runs and "For 6d2").

**Premises checked in the prototype:**
- **Kicks reach a draining gateway and succeed** (dry run, Task 3 Step 4, on a `stack.sh` stack): 120 light victims on 2 gateways; gw-1 drains (SIGTERM, 5s window); 1s later a second instance logs in victims 60–119 again (`-uid-offset 60`, a new device each): Logic sent 46 first Kick attempts, all `ok`; gw-1 closed 16 Kicked connections while draining; the victims lost 46 `kicked`, 44 `reconnect`. The SDK population lost only `reconnect` (200), every one back, `lost_from_detection` p99 4,950ms. The replay gave 47, 17, 47 `kicked` and 43 `reconnect`, p99 4,908ms.
- **The mark must come before the drain:** the first Reconnect batch is sent at SIGTERM (1/60 of the clients at 60s, 1/5 at 5s), before a mark taken when the deletion is seen. Hence the partition steps.
- **The last restarted pod ends near 0** on least connections: every reconnect of a step lands while the drained pod is still terminating, so a restarted pod fills only from the next step's drain, and nothing fills the last one (SDK clients do not churn). Hence choice 5.
- `kubectl patch --local` applies the drain-window patches to the rendered StatefulSet (the remove is guarded by a JSON-patch `test`); kube-proxy's ConfigMap has one `  scheduler:` line under `ipvs:` (6d1's `cluster` check reads it).

**Traps and how this plan handles them:**
- **The drain window at a restart is the old pod's flag**, and changing `-drain-window` in the template is itself a restart. So `lc` starts by *adding* `-drain-window=5s` (its old pods drain over the default 60s; its new pods carry 5s), `lc_fast` starts by *removing* it (its old pods drain over 5s), and `wlc` is a `kubectl rollout restart` (old pods at the default again). `*_rollout` checks each phase's drain times (≥ 55s, or ≤ 40s for `lc_fast`), so a mix-up fails.
- **lc → wlc**: kube-proxy's ConfigMap is rewritten (`t3_proxy_scheduler`), kube-proxy's DaemonSet restarted, and the Logic node's `/proc/net/ip_vs` read until the client NodePort's virtual service says `wlc` (kube-proxy edits a live service whose scheduler differs; `wlc_switch` checks both, and the run stops if the ConfigMap did not change). `ip_vs_wlc` is loaded by `host-setup.sh` (6d1).
- **Kicks to a draining pod**: choice 1. Measured on both sides: the draining pod's `goim_gateway_kicks_total{result="closed"}` and Logic's `goim_logic_kick_attempts_total{attempt="first",result=…}`.
- **Run length**: ~25 minutes; each step is bounded (150s), each phase's sampler too; see Task 4.
- **6d1's host facts**: probes use busybox `wget` only (no `nc`); every compound check is `$(A && B && echo true || echo false)` (scripts/tier2/lib_test.sh's lint covers `restart.sh`); `t3_redis_up` exports `STACK_REDIS=cluster`; images only through `t3_build`/`t3_cluster_up`; nothing binds a non-internal address (the dry run uses loopback, the samplers bind nothing).

**Implementation choices this plan makes (proposed, to be decided by the user before execution, as #153):**
1. **Kick method:** 3,600 light victims (`t3kick-0..3599`) log in after the ramp; 5s into each `lc` step a second light instance logs in that step's group of 600 again (`-uid-offset`, new devices): Logic kicks the old sessions (`KICKED_BY_OTHER_DEVICE`), ~100 of them on the draining pod. Gate: each draining pod closed ≥ 1 Kicked connection, and every first Kick attempt in the 15s windows succeeded. *Alt:* rely on the SDK's own relogins racing their Logouts (not deterministic).
2. **Partition-stepped restarts** instead of a bare `kubectl rollout restart`: the mark comes before each drain. The controller would start the next pod as soon as the last one is Ready; the script lowers the partition at its next round, ~1–2s later. *Alt:* the bare rollout with a mark when the deletion is seen (misses the first Reconnect batch).
3. **Phases and the fast window:** `lc` (60s drains, Kicks) → `lc_fast` (5s drains) → switch → `wlc` (60s drains); `RESTART_FAST_WINDOW` 5s. *Alt:* the fast restart on `wlc`; a fresh cluster per phase.
4. **wlc switch** in the running cluster (ConfigMap, kube-proxy restart, IPVS read back). *Alt:* a second cluster with `scheduler: wlc` (+3 minutes and a new ramp).
5. **Balance:** gate the first five restarted pods within 10% of their mean; record the last pod's count (expected near 0, see the premises), and propose a spec follow-up for the assertion's wording. *Alt:* gate as written (fails by design); add client churn.
6. **Thresholds:** the LB has 5s after a deletion to stop sending to the pod (`RESTART_LB_SETTLE`); the SLO is "99% of the clients that lost a connection in a step log in again within 30s of the loss" (`lost_from_detection`, b1's 30s); backoff `< 1%` of clients per phase; step timeout 150s; ramp 2,000 clients/s.
7. **`lc_fast` gates only the invariants** (rollout, cap, LB, Reconnect only) and records the SLO, backoff and balance (#152.2: measure the funnel, no remedy).
8. **Pre-handshake failures** (#152.3): recorded, not gated: loadgen's `failed` kinds, each pod's rejects and handshakes by reason after the ramp, the Logic node's `/proc/net/stat/nf_conntrack` summed before and after the ramp and each phase.

**Branch:** `feat/plan6d2` (from `main` after 6d1's merge; #152 is `fc53aa2`). Execute from this plan's commit or later.

**Size:** 4 tasks; code +7/−1 Go and +52 Go tests (Task 1), +248 (`lib.sh`) and +115 (`lib_test.sh`) (Task 2), +246 (`restart.sh`) (Task 3). The prototype `proto-6d2` (`b541d7e`, `66204a2`, `b62b544` on `fc53aa2`) ran every dev step; its diff is the patch below, one line of context. On the dev machine (2 cores, 2GB, no Docker): `make test` (race) and `go vet ./...` green; every `make test-scripts` suite green (718 ok; `make k8s-tools` itself exits 141 about 1 run in 3, pre-existing, see Task 3 Step 5); `scripts/tier3/lib_test.sh` 59 ok; 10 mutations caught (2 Go, 8 shell); the record check on made-up results and the local Kick and Reconnect dry run as expected. **Replayed 2026-11-28** in a fresh worktree from `feat/plan6d2`: Tasks 1–3 as written give `proto-6d2`'s tree (empty `git diff`), and the mutations and dry runs gave the same results. Everything in kind is unverified until the user's host run (Task 4).

## Global Constraints

- The dev machine never runs kind or Docker; `make test`, `go vet ./...`, `make test-scripts` stay green there.
- No change to production Go code, the wire, Lua, the manifests, `stack.sh` or `loadgen.sh`; loadgen gains one flag and one SLO field.
- The scenario is `GOIM_TEST_TIER=3 make test-tier3 SCENARIO=restart TARGET=local` at its defaults: `TIER3_SCALE` 0.15 (150,000 SDK clients, cap 37,500), ramp 2,000/s, fast window 5s, kick group 600, LB settle 5s.
- Spec values: 6 gateways; per-gateway cap 250k × scale; drain jitter 5s and window 60s (the gateway's defaults); "fewer than 1% reach exponential backoff"; "within 10% of the mean"; the SDK retries a pre-handshake close after 0.5–1.5s, 10 in a row before backoff.
- result.json: `"tier": 3`, `"target": "local"`, `"scale"`, `not_covered` (the spec's three local gaps, node loss and disruption budgets, HPA scaling).

## Review Focus

1. **The sampler stream** (not run here): one `kubectl exec` per phase streams the probe's loop. If it dies, the phase's `*-metrics.txt` stops growing and every step after it has no samples: `*_lb` fails on `drain_samples` and `lc_kicks` on `kicks_closed`; neither passes. The `.err` file beside it says why.
2. **A draining pod's DNS name:** the sampler and Logic's Kicks rely on the headless Service publishing a terminating pod (`publishNotReadyAddresses`). If CoreDNS dropped it, `drain_samples` is 0 (`*_lb` fails) and Logic's Kicks fail (`lc_kicks`): a finding, not a script bug.
3. **IPVS graceful termination:** kube-proxy sets a terminating endpoint's weight to 0 and keeps it until its connections end. A weight > 0 after the settle is counted in `late_ipvs`; a real server re-weighted later (kube-proxy restarted for `wlc`) would show there too.
4. **kube-proxy editing a live virtual service:** `wlc_switch` waits 90s for `/proc/net/ip_vs` to say `wlc`. If only the ConfigMap changed, the check fails and `wlc` still runs on `lc`; record and ask.
5. **Clients left in backoff after `lc_fast`:** the `wlc` phase starts after at most 180s; clients still waiting (backoff up to 5 min) are not in its marks, and its backoff count includes theirs. `lc_fast_record` shows how many.

Lines 1 and 2 are pinned by `drain_samples` in `t3_steps` (Task 2's tests) and the `*_lb` check; 3–5 are read in Task 4 Step 2.

## File Structure

- `internal/loadgen/{runner,recorder}.go` and their tests, `cmd/loadgen/main.go`: `Config.UIDOffset`, `-uid-offset`, `SLO.LostFromDetection` (Task 1).
- `scripts/tier3/lib.sh`, `scripts/tier3/lib_test.sh`: the restart helpers (Task 2).
- `scripts/tier3/restart.sh` (new; Task 3).
- This plan's *Execution Notes*, the roadmap's Plan 6 row and #153's outcome (Task 4).

---

### Task 1: loadgen: `-uid-offset` and the SLO over lost members

**Files:**
- Modify: `internal/loadgen/runner.go`, `internal/loadgen/recorder.go`, `cmd/loadgen/main.go`
- Test: `internal/loadgen/runner_test.go` (`TestNewShiftsUIDsByAnOffset`), `internal/loadgen/recorder_test.go` (`TestRecorderSLOOverTheLostMembers`)

**Interfaces:**
- Produces: `Config.UIDOffset int` (≥ 0, else `New` fails with "UIDOffset must not be negative"); `Runner.uid(i)` = `<UIDPrefix>-<UIDOffset+i>`; flag `-uid-offset` (default 0); `SLO.LostFromDetection Dist` (JSON `lost_from_detection`): `FromDetection` over the `Lost` members only (`N` = lost, `Missing` = lost − back).
- Consumed by: Task 3 (`-uid-offset` for the kicker, `lost_from_detection` for `*_slo`).

- [ ] **Step 1: The tests**

Save the patch at the end of this task to a file in the session scratchpad (`PATCH`; `S` is the scratchpad). From the repository root: `git apply --include='internal/loadgen/*_test.go' PATCH`.

- [ ] **Step 2: Run them to see them fail**

Run: `go test -count=1 ./internal/loadgen/`
Expected: build failure: `LostFromDetection undefined` and `unknown field UIDOffset in struct literal`.

- [ ] **Step 3: The code**

`git apply --exclude='*_test.go' --include='internal/loadgen/*' --include=cmd/loadgen/main.go PATCH` (put `--exclude` first: the first matching pattern wins).

- [ ] **Step 4: Run them to see them pass, and two mutations**

`gofmt -l internal cmd` empty; `go vet ./internal/loadgen/ ./cmd/loadgen/`; `go test -count=1 ./internal/loadgen/ ./cmd/loadgen/` PASS. Then each mutation, run, restore:
```bash
gmut() { cp "$1" "$S/g.bak"; sed -i "$2" "$1"; echo "$3: $(go test -count=1 ./internal/loadgen/ 2>&1 | grep -- '--- FAIL' | awk '{print $3}' | paste -sd, -)"; cp "$S/g.bak" "$1"; }
gmut internal/loadgen/runner.go 's/strconv.Itoa(r.cfg.UIDOffset+i)/strconv.Itoa(i)/' offset
gmut internal/loadgen/recorder.go 's/fromDetect.dist(int64(s.Lost))/fromDetect.dist(n)/' lost
```
Expected: `offset: TestNewShiftsUIDsByAnOffset`; `lost: TestRecorderSLOOverTheLostMembers`. `git status --short internal` shows only this task's five files.

- [ ] **Step 5: Commit**

`git add internal/loadgen cmd/loadgen`, commit `feat(loadgen): add -uid-offset and the SLO over lost members`, `Refs: #152, Plan 6d2`. `git diff proto-6d2 -- internal cmd` is empty.

**The patch (Tasks 1–3):**

````diff
diff --git a/cmd/loadgen/main.go b/cmd/loadgen/main.go
index 7dbd679..d78f5f0 100644
--- a/cmd/loadgen/main.go
+++ b/cmd/loadgen/main.go
@@ -57,2 +57,3 @@ func run(ctx context.Context, args []string, stderr io.Writer) error {
 	fs.StringVar(&cfg.UIDPrefix, "uid-prefix", "lg", "uid prefix, distinct per run")
+	fs.IntVar(&cfg.UIDOffset, "uid-offset", 0, "client i logs in as <uid-prefix>-<uid-offset+i>")
 	fs.IntVar(&cfg.Sources, "sources", 0, "source addresses 127.0.<source-net>.2…; 0: one per 5,000 connections per gateway (floods: 253)")
diff --git a/internal/loadgen/recorder.go b/internal/loadgen/recorder.go
index 8bf9e83..c8b2cf7 100644
--- a/internal/loadgen/recorder.go
+++ b/internal/loadgen/recorder.go
@@ -338,2 +338,3 @@ type SLO struct {
 	FromDetection     Dist   `json:"from_detection"`
+	LostFromDetection Dist   `json:"lost_from_detection"` // FromDetection over the Lost members only (Tier 3 restart steps, Plan 6d2)
 	PassFromMark      bool   `json:"pass_from_mark"`
@@ -368,2 +369,3 @@ func (r *Recorder) SLO(name string, within time.Duration) (SLO, error) {
 	s.FromMark, s.Detection, s.FromDetection = fromMark.dist(n), detect.dist(n), fromDetect.dist(n)
+	s.LostFromDetection = fromDetect.dist(int64(s.Lost))
 	s.PassFromMark = n > 0 && s.FromMark.Within(s.WithinMs)
diff --git a/internal/loadgen/recorder_test.go b/internal/loadgen/recorder_test.go
index e018673..afa0cf1 100644
--- a/internal/loadgen/recorder_test.go
+++ b/internal/loadgen/recorder_test.go
@@ -144,2 +144,36 @@ func TestRecorderSLOReportsReassignedMembers(t *testing.T) {
 
+// A rolling restart's step marks every client behind the LB (Tier 3, Plan
+// 6d2), but only the draining pod's lose their connection: the SLO over the
+// lost members alone leaves the others out, and a lost member not back
+// still fails it.
+func TestRecorderSLOOverTheLostMembers(t *testing.T) {
+	r := NewRecorder(4, []string{"lb"})
+	for i := range 4 {
+		r.Online(i, 0, at(0), at(1))
+	}
+	r.Mark("step", 0, at(100))
+	r.Lost(0, "reconnect", at(200))
+	r.Lost(1, "reconnect", at(300))
+	r.Online(0, 0, at(1000), at(1200)) // back 1000ms after its loss
+	r.Online(1, 0, at(2000), at(2300)) // back 2000ms after its loss
+	s, _ := r.SLO("step", 30*time.Second)
+	if s.Population != 4 || s.Lost != 2 || s.PassFromDetection {
+		t.Fatalf("slo %+v", s)
+	}
+	if d := s.LostFromDetection; d.N != 2 || d.Missing != 0 || d.P50 != 1000 || d.P99 != 2000 {
+		t.Fatalf("lost from detection %+v", d)
+	}
+	r.Lost(2, "reconnect", at(400)) // lost, never back
+	if d := must(r.SLO("step", 30*time.Second)).LostFromDetection; d.N != 3 || d.Missing != 1 || d.P99 != -1 {
+		t.Fatalf("lost from detection, one not back: %+v", d)
+	}
+}
+
+func must(s SLO, err error) SLO {
+	if err != nil {
+		panic(err)
+	}
+	return s
+}
+
 // Clients that reach backoff (P6a2bI-2): each client once, every wait by kind.
diff --git a/internal/loadgen/runner.go b/internal/loadgen/runner.go
index a661881..5a41f50 100644
--- a/internal/loadgen/runner.go
+++ b/internal/loadgen/runner.go
@@ -37,2 +37,3 @@ type Config struct {
 	UIDPrefix  string        // distinct per loadgen run, so runs never replace each other's sessions
+	UIDOffset  int           // client i logs in as <UIDPrefix>-<UIDOffset+i>: an instance takes over another's sessions (Tier 3 Kicks, Plan 6d2)
 	Sources    int           // source addresses; 0: one per 5,000 connections per gateway, with one gateway gone or Down; flood modes: all 253
@@ -107,2 +108,4 @@ func New(cfg Config, env Env) (*Runner, error) {
 		return nil, errors.New("loadgen: Attempts must not be negative")
+	case cfg.UIDOffset < 0:
+		return nil, errors.New("loadgen: UIDOffset must not be negative")
 	case cfg.SourceNet < 0 || cfg.SourceNet > 255:
@@ -173,3 +176,3 @@ func (r *Runner) token(i int) (string, error) {
 
-func (r *Runner) uid(i int) string { return r.cfg.UIDPrefix + "-" + strconv.Itoa(i) }
+func (r *Runner) uid(i int) string { return r.cfg.UIDPrefix + "-" + strconv.Itoa(r.cfg.UIDOffset+i) }
 
diff --git a/internal/loadgen/runner_test.go b/internal/loadgen/runner_test.go
index cacdb50..bafebdb 100644
--- a/internal/loadgen/runner_test.go
+++ b/internal/loadgen/runner_test.go
@@ -99 +99,19 @@ func TestNewTakesSourcesFromACIDR(t *testing.T) {
 }
+
+// -uid-offset shifts the uids (Tier 3 Kicks, Plan 6d2): client i logs in
+// as <prefix>-<offset+i>, so a second instance can take over one group
+// of another's sessions.
+func TestNewShiftsUIDsByAnOffset(t *testing.T) {
+	env := Env{GatewayIDs: []string{"lb"}, GatewayAddrs: []string{"127.0.0.1:1"}}
+	r, err := New(Config{Mode: "light", Clients: 10, Rate: 1, UIDPrefix: "k", UIDOffset: 600, PingEvery: time.Second, Timeout: time.Second}, env)
+	if err != nil {
+		t.Fatal(err)
+	}
+	if r.uid(0) != "k-600" || r.uid(9) != "k-609" {
+		t.Fatalf("uids %s %s, want k-600 k-609", r.uid(0), r.uid(9))
+	}
+	_, err = New(Config{Mode: "light", Clients: 1, Rate: 1, UIDPrefix: "k", UIDOffset: -1, PingEvery: time.Second, Timeout: time.Second}, env)
+	if err == nil || !strings.Contains(err.Error(), "UIDOffset") {
+		t.Fatalf("err %v, want a UIDOffset error", err)
+	}
+}
diff --git a/scripts/tier3/lib.sh b/scripts/tier3/lib.sh
index a119ce7..9767ec0 100644
--- a/scripts/tier3/lib.sh
+++ b/scripts/tier3/lib.sh
@@ -239 +239,249 @@ PY
 }
+
+# ---- The rolling restart (Plan 6d2, #152) ----
+
+# T3_SAMPLER: run in the monitoring probe as sh -c "$T3_SAMPLER" SECONDS:
+# for SECONDS, about once a second, a "T <unix s>" line, then each
+# gateway's counters as "gw-k <sample line>". Read by pod DNS name: the
+# headless Service publishes NotReady pods, so a draining pod is read
+# too. The six reads run at once; each pod's lines are one short write.
+T3_SAMPLER='end=$(($(date +%s) + $0)); while [ "$(date +%s)" -lt "$end" ]; do echo "T $(date +%s)" || exit; for k in 0 1 2 3 4 5; do (wget -q -T 2 -O - "http://gw-$k.gateway.im.svc.cluster.local:9090/metrics" 2>/dev/null | grep -E "^(goim_gateway_(connections|admission_rejects_total|closes_total|kicks_total|ready|handshakes_total)|process_start_time_seconds)[{ ]" | sed "s/^/gw-$k /") & done; wait; sleep 1; done'
+
+# t3_sample_start FILE SECONDS: T3_SAMPLER in the background into FILE.
+t3_sample_start() {
+  kubectl -n monitoring exec probe -- sh -c "$T3_SAMPLER" "$2" >"$1" 2>"$1.err" &
+  T3_SAMPLER_PID=$!
+}
+t3_sample_stop() {
+  [ -n "${T3_SAMPLER_PID:-}" ] || return 0
+  kill "$T3_SAMPLER_PID" 2>/dev/null
+  wait "$T3_SAMPLER_PID" 2>/dev/null
+  T3_SAMPLER_PID=""
+}
+
+# t3_host_sample NODE: one round of the host's view: "T <unix s>", a line
+# "POD|name|uid|ip|ready|deletionTimestamp" per gateway pod, and NODE's
+# /proc/net/ip_vs as it is.
+t3_host_sample() {
+  echo "T $(date +%s)"
+  kubectl -n im get pods -l app=gateway -o jsonpath='{range .items[*]}POD|{.metadata.name}|{.metadata.uid}|{.status.podIP}|{.status.containerStatuses[0].ready}|{.metadata.deletionTimestamp}{"\n"}{end}'
+  docker exec "$1" cat /proc/net/ip_vs
+}
+
+# t3_steps HOST METRICS LB SETTLE: a restart from t3_host_sample's rounds
+# (HOST) and T3_SAMPLER's (METRICS), LB the client Service (IP:PORT). A
+# step is a pod whose uid went deleting; per step: when (t_s from the first
+# round), drain_s (until the old uid is gone), ready_s (until the new uid
+# is Ready), lb_out_s (until IPVS gives the old address weight 0 or drops
+# it), drain_samples (the old process's samples from the deletion on),
+# late_rejects (its draining rejects from SETTLE s after the deletion on),
+# late_ipvs (rounds from then on with weight > 0),
+# kicks_closed and drain_closes (the old process's, during its drain), each
+# pod's online count at the step's start and end (the next step's start, or
+# the last round), each pod's refusals in the step by reason (admission
+# rejects but draining, the limiter's no_slot and no_token), and the fresh
+# pod (the fewest online at the start, not the one restarted): its start,
+# end, peak admission rate (online per second between samples) and fill_s
+# (until 90% of its end). Also max_open (handshake + auth_pending + online,
+# the most in any sample) and end_counts per pod.
+t3_steps() {
+  python3 - "$@" <<'PY'
+import json, socket, struct, sys
+host, met, lb, settle = sys.argv[1], sys.argv[2], sys.argv[3], float(sys.argv[4])
+ip, port = lb.rsplit(":", 1)
+want = "%08X:%04X" % (struct.unpack("!I", socket.inet_aton(ip))[0], int(port))
+rounds, cur, insvc = [], None, False
+for line in open(host):
+    f = line.split()
+    if len(f) == 2 and f[0] == "T":
+        cur, insvc = {"t": int(f[1]), "pods": {}, "ipvs": {}}, False
+        rounds.append(cur)
+    elif cur is None or not f:
+        continue
+    elif line.startswith("POD|"):
+        p = line.rstrip("\n").split("|")
+        cur["pods"][p[1]] = {"uid": p[2], "ip": p[3], "ready": p[4] == "true", "deleting": p[5] != ""}
+    elif f[0] in ("TCP", "UDP"):
+        insvc = f[:2] == ["TCP", want]
+    elif insvc and f[0] == "->" and len(f) >= 6:
+        a = socket.inet_ntoa(struct.pack("!I", int(f[1].split(":")[0], 16)))
+        cur["ipvs"][a] = int(f[3])
+series, now = {}, None
+for line in open(met):
+    f = line.split()
+    if len(f) == 2 and f[0] == "T":
+        now = int(f[1])
+    elif now is not None and len(f) == 3:
+        s = series.setdefault(f[0], [])
+        if not s or s[-1]["t"] != now:
+            s.append({"t": now})
+        try:
+            s[-1][f[1]] = float(f[2])
+        except ValueError:
+            pass
+for s in series.values():
+    for x in s:
+        x["start"] = x.get("process_start_time_seconds")
+ON = 'goim_gateway_connections{state="online"}'
+def at(pod, t):
+    xs = [x for x in series.get(pod, []) if x["t"] <= t]
+    return xs[-1] if xs else None
+def online(pod, t):
+    x = at(pod, t)
+    return int(x.get(ON, 0)) if x else None
+def delta(pod, key, a, b):
+    n = 0
+    for st in {x["start"] for x in series.get(pod, []) if a <= x["t"] <= b}:
+        xs = [x for x in series[pod] if x["start"] == st]
+        base = [x for x in xs if x["t"] <= a]
+        last = [x for x in xs if x["t"] <= b]
+        n += last[-1].get(key, 0) - (base[-1].get(key, 0) if base else 0)
+    return int(n)
+REFUSE = ["at_capacity", "pending_mem", "handshake_rate", "login_queue", "handshake_timeout", "auth_timeout", "bad_version", "noise_unknown_key"]
+def refused(pod, a, b):
+    r = {k: delta(pod, 'goim_gateway_admission_rejects_total{reason="%s"}' % k, a, b) for k in REFUSE}
+    r.update({k: delta(pod, 'goim_gateway_handshakes_total{result="%s"}' % k, a, b) for k in ("no_slot", "no_token")})
+    return {k: v for k, v in r.items() if v}
+uids = {}
+for r in rounds:
+    for name, p in r["pods"].items():
+        u = uids.setdefault(p["uid"], {"pod": name, "ip": "", "first": r["t"], "last": r["t"], "del": None, "ready": None})
+        u["last"], u["ip"] = r["t"], p["ip"] or u["ip"]
+        if p["deleting"] and u["del"] is None:
+            u["del"] = r["t"]
+        if p["ready"] and u["ready"] is None:
+            u["ready"] = r["t"]
+olds = sorted((u for u in uids.values() if u["del"] is not None), key=lambda u: u["del"])
+pods = sorted({n for r in rounds for n in r["pods"]} | set(series))
+t_first = rounds[0]["t"] if rounds else 0
+t_last = max([rounds[-1]["t"] if rounds else 0] + [s[-1]["t"] for s in series.values()])
+steps = []
+for i, o in enumerate(olds):
+    a, b = o["del"], olds[i + 1]["del"] if i + 1 < len(olds) else t_last
+    new = next((u for u in uids.values() if u["pod"] == o["pod"] and u["first"] > a), None)
+    old = at(o["pod"], a)
+    st = old["start"] if old else None
+    xs = [x for x in series.get(o["pod"], []) if x["start"] == st and x["t"] >= a]
+    late = [x for x in xs if x["t"] >= a + settle]
+    R = 'goim_gateway_admission_rejects_total{reason="draining"}'
+    lr = int(xs[-1].get(R, 0) - late[0].get(R, 0)) if late else 0
+    gone = [r["t"] for r in rounds if a <= r["t"] and r["ipvs"].get(o["ip"], 0) == 0]
+    late_ipvs = sum(1 for r in rounds if a + settle <= r["t"] <= o["last"] and r["ipvs"].get(o["ip"], 0) > 0)
+    def drained(key):
+        return int(xs[-1].get(key, 0) - old.get(key, 0)) if xs and old else None
+    others = [p for p in pods if p != o["pod"] and online(p, a) is not None]
+    fresh = min(others, key=lambda p: online(p, a)) if others else None
+    fr = None
+    if fresh:
+        fx = [x for x in series[fresh] if a <= x["t"] <= b]
+        rate = max([(y.get(ON, 0) - x.get(ON, 0)) / (y["t"] - x["t"]) for x, y in zip(fx, fx[1:])
+                    if y["t"] > x["t"] and x["start"] == y["start"]] or [0])
+        end = online(fresh, b)
+        fill = next((x["t"] - a for x in fx if end and x.get(ON, 0) >= 0.9 * end), None)
+        fr = {"pod": fresh, "start": online(fresh, a), "end": end, "peak_rate": round(rate, 1), "fill_s": fill}
+    steps.append({"pod": o["pod"], "t_s": a - t_first, "drain_s": o["last"] - a,
+                  "ready_s": new["ready"] - a if new and new["ready"] else None,
+                  "lb_out_s": gone[0] - a if gone else None, "drain_samples": len(xs), "late_rejects": lr, "late_ipvs": late_ipvs,
+                  "kicks_closed": drained('goim_gateway_kicks_total{result="closed"}'),
+                  "drain_closes": drained('goim_gateway_closes_total{reason="drain"}'),
+                  "counts_start": {p: online(p, a) for p in pods}, "counts_end": {p: online(p, b) for p in pods},
+                  "refused": {p: r for p, r in ((p, refused(p, a, b)) for p in pods) if r}, "fresh": fr})
+STATES = ["handshake", "auth_pending", "online"]
+max_open = {p: int(max([sum(x.get('goim_gateway_connections{state="%s"}' % k, 0) for k in STATES) for x in series.get(p, [])] or [0])) for p in pods}
+print(json.dumps({"steps": steps, "max_open": max_open, "end_counts": {p: online(p, t_last) for p in pods}}))
+PY
+}
+
+# t3_conntrack FILE: a /proc/net/stat/nf_conntrack listing summed over the
+# CPUs ("entries" is the table's, the same on every line: the largest).
+t3_conntrack() {
+  python3 - "$1" <<'PY'
+import json, sys
+lines = [l.split() for l in open(sys.argv[1]) if l.strip()]
+try:
+    rows = [[int(v, 16) for v in l] for l in lines[1:]]
+    if not rows or any(len(r) != len(lines[0]) for r in rows):
+        raise ValueError
+    print(json.dumps({k: (max if k == "entries" else sum)(r[i] for r in rows) for i, k in enumerate(lines[0])}))
+except (ValueError, IndexError):
+    print("null")
+PY
+}
+
+# t3_drain_patch add|remove WINDOW: the JSON patch that adds
+# -drain-window=WINDOW as the gateway's second argument, or removes it
+# (tested first, so a patch on other arguments fails).
+t3_drain_patch() {
+  local p=/spec/template/spec/containers/0/args
+  case $1 in
+    add) echo "[{\"op\": \"add\", \"path\": \"$p/-\", \"value\": \"-drain-window=$2\"}]" ;;
+    remove) echo "[{\"op\": \"test\", \"path\": \"$p/1\", \"value\": \"-drain-window=$2\"}, {\"op\": \"remove\", \"path\": \"$p/1\"}]" ;;
+    *) return 1 ;;
+  esac
+}
+
+# t3_partition N: the gateway StatefulSet updates only pods gw-N and up.
+t3_partition() {
+  kubectl -n im patch statefulset gw -p "{\"spec\": {\"updateStrategy\": {\"type\": \"RollingUpdate\", \"rollingUpdate\": {\"partition\": $1}}}}" >/dev/null
+}
+
+# t3_proxy_scheduler NAME: kube-proxy's ConfigMap (JSON on stdin) with the
+# IPVS scheduler set to NAME; fails unless config.conf has exactly one
+# "  scheduler:" line.
+t3_proxy_scheduler() {
+  python3 -c '
+import json, re, sys
+cm = json.load(sys.stdin)
+conf, n = re.subn(r"(?m)^  scheduler: *\S*$", "  scheduler: " + sys.argv[1], cm["data"]["config.conf"])
+if n != 1:
+    sys.exit("kube-proxy config.conf: %d scheduler lines, want 1" % n)
+cm["data"]["config.conf"] = conf
+print(json.dumps(cm))' "$1"
+}
+
+# t3_scheduler NAME NODE: kube-proxy on scheduler NAME: its ConfigMap, its
+# pods restarted, then until NODE's /proc/net/ip_vs shows NAME on T3_LB's
+# virtual service (kube-proxy edits a service whose scheduler differs),
+# at most 90s. Prints that service (t3_ipvs).
+t3_scheduler() {
+  local f=$T2_OUT/kube-proxy-$1 i v=null
+  kubectl -n kube-system get configmap kube-proxy -o json >"$f.old.json" || return 1
+  t3_proxy_scheduler "$1" <"$f.old.json" >"$f.json" || return 1
+  kubectl replace -f "$f.json" >/dev/null || return 1
+  kubectl -n kube-system rollout restart daemonset/kube-proxy >/dev/null || return 1
+  kubectl -n kube-system rollout status daemonset/kube-proxy --timeout=90s >/dev/null || return 1
+  for i in $(seq 90); do
+    docker exec "$2" cat /proc/net/ip_vs >"$f.ip_vs" 2>&1
+    v=$(t3_ipvs "$f.ip_vs" "$T3_LB")
+    [ "$(lg_py - 'd["scheduler"]' <<<"$v")" = "\"$1\"" ] && break
+    sleep 1
+  done
+  echo "$v"
+}
+
+# t3_counters: a gateway's /metrics (stdin) as {"connections": {state: n},
+# "admission_rejects_total": {reason: n}, "handshakes_total": {result: n}};
+# null with none.
+t3_counters() {
+  python3 -c '
+import json, re, sys
+d = {}
+for l in sys.stdin:
+    m = re.match(r"goim_gateway_(connections|admission_rejects_total|handshakes_total)\{\w+=\"(\w+)\"\} (\S+)$", l.strip())
+    if m:
+        d.setdefault(m.group(1), {})[m.group(2)] = int(float(m.group(3)))
+print(json.dumps(d or None))'
+}
+
+# t3_logic_kicks IP...: Kick first attempts over the Logic pods at IP...:
+# {"first": all, "ok": succeeded}; null if a pod does not answer.
+t3_logic_kicks() {
+  local ip body first=0 ok=0 v w
+  for ip in "$@"; do
+    body=$(t3_metrics "$ip") || { echo null; return; }
+    v=$(stack_metric_in "$body" goim_logic_kick_attempts_total 'attempt="first"')
+    w=$(stack_metric_in "$body" goim_logic_kick_attempts_total 'attempt="first",result="ok"')
+    first=$((first + ${v/null/0})) ok=$((ok + ${w/null/0}))
+  done
+  echo "{\"first\": $first, \"ok\": $ok}"
+}
diff --git a/scripts/tier3/lib_test.sh b/scripts/tier3/lib_test.sh
index f7b63bd..7359b1f 100755
--- a/scripts/tier3/lib_test.sh
+++ b/scripts/tier3/lib_test.sh
@@ -102,2 +102,117 @@ expect "ipvs: no such service" "$(t3_ipvs "$tmp/ip_vs" 172.18.0.8:30800)" null
 
+# t3_steps (Plan 6d2): gw-1 restarted in one step beside gw-0. Host rounds
+# t=100..116: gw-1's old uid deleting from 102, gone after 110, the new one
+# Ready at 113; IPVS gives the old address weight 1 until 102, then 0, but
+# 1 again at 108 in the late case. Metrics: the old process (start 1000)
+# rejects 2 draining connections at 103 and 1 more at 109 (late, past
+# 102 + 5), closes 3 Kicked; the new one (start 2000) fills from 0 to 40;
+# gw-0 holds 100 and refuses 4 no_slot in the step.
+steps_fixture() { # LATE_IPVS
+  local t ip=0A000002 h=$tmp/host.txt m=$tmp/met.txt
+  : >"$h"; : >"$m"
+  for t in $(seq 100 116); do
+    echo "T $t" >>"$h"
+    echo "POD|gw-0|u0|10.0.0.1|true|" >>"$h"
+    if [ "$t" -le 110 ]; then
+      echo "POD|gw-1|u1|10.0.0.2|$([ "$t" -lt 102 ] && echo true || echo false)|$([ "$t" -ge 102 ] && echo 2026-11-28T00:00:00Z)" >>"$h"
+    elif [ "$t" -ge 112 ]; then
+      echo "POD|gw-1|u1b|10.0.0.3|$([ "$t" -ge 113 ] && echo true || echo false)|" >>"$h"
+    fi
+    printf 'IP Virtual Server version 1.2.1 (size=4096)\nProt LocalAddress:Port Scheduler Flags\n  -> RemoteAddress:Port Forward Weight ActiveConn InActConn\nTCP  AC120009:7850 lc\n  -> 0A000001:1F40 Masq 1 100 0\n' >>"$h"
+    if [ "$t" -le 110 ]; then
+      w=0; { [ "$t" -lt 102 ] || { [ "$1" = 1 ] && [ "$t" = 108 ]; }; } && w=1
+      echo "  -> $ip:1F40 Masq $w 50 0" >>"$h"
+    fi
+    echo "T $t" >>"$m"
+    echo "gw-0 process_start_time_seconds 500" >>"$m"
+    echo "gw-0 goim_gateway_connections{state=\"online\"} 100" >>"$m"
+    echo "gw-0 goim_gateway_handshakes_total{result=\"no_slot\"} $([ "$t" -ge 105 ] && echo 4 || echo 0)" >>"$m"
+    if [ "$t" -le 110 ]; then
+      echo "gw-1 process_start_time_seconds 1000" >>"$m"
+      echo "gw-1 goim_gateway_connections{state=\"online\"} $([ "$t" -lt 102 ] && echo 50 || echo $((50 - (t - 102) * 5)))" >>"$m"
+      echo "gw-1 goim_gateway_connections{state=\"handshake\"} 7" >>"$m"
+      echo "gw-1 goim_gateway_admission_rejects_total{reason=\"draining\"} $(((t >= 103) * 2 + (t >= 109)))" >>"$m"
+      echo "gw-1 goim_gateway_kicks_total{result=\"closed\"} $([ "$t" -ge 104 ] && echo 3 || echo 0)" >>"$m"
+    elif [ "$t" -ge 112 ]; then
+      echo "gw-1 process_start_time_seconds 2000" >>"$m"
+      echo "gw-1 goim_gateway_connections{state=\"online\"} $(((t - 112) * 10 < 40 ? (t - 112) * 10 : 40))" >>"$m"
+    fi
+  done
+}
+steps_fixture 0
+s=$(t3_steps "$tmp/host.txt" "$tmp/met.txt" 172.18.0.9:30800 5)
+expect "steps: one step, its times" "$(get "$s" '[(x["pod"], x["t_s"], x["drain_s"], x["ready_s"], x["lb_out_s"]) for x in d["steps"]]')" "[('gw-1', 2, 8, 11, 0)]"
+expect "steps: the drain's samples, the late draining reject, no late IPVS weight" "$(get "$s" '[(x["drain_samples"], x["late_rejects"], x["late_ipvs"], x["kicks_closed"]) for x in d["steps"]]')" "[(9, 1, 0, 3)]"
+expect "steps: counts at the start and the end" "$(get "$s" '(d["steps"][0]["counts_start"], d["steps"][0]["counts_end"])')" "({'gw-0': 100, 'gw-1': 50}, {'gw-0': 100, 'gw-1': 40})"
+expect "steps: refusals by pod" "$(get "$s" 'd["steps"][0]["refused"]')" "{'gw-0': {'no_slot': 4}}"
+expect "steps: max open and end counts" "$(get "$s" '(d["max_open"], d["end_counts"])')" "({'gw-0': 100, 'gw-1': 57}, {'gw-0': 100, 'gw-1': 40})"
+steps_fixture 1
+s=$(t3_steps "$tmp/host.txt" "$tmp/met.txt" 172.18.0.9:30800 5)
+expect "steps: weight back after the settle is late" "$(get "$s" 'd["steps"][0]["late_ipvs"]')" 1
+# The fresh pod: the fewest online at the start, gw-0 (100) when gw-1 is the step.
+expect "steps: the fresh pod" "$(get "$s" 'd["steps"][0]["fresh"]')" "{'pod': 'gw-0', 'start': 100, 'end': 100, 'peak_rate': 0.0, 'fill_s': 0}"
+expect "steps: no rounds" "$(: >"$tmp/empty"; t3_steps "$tmp/empty" "$tmp/empty" 172.18.0.9:30800 5)" \
+  '{"steps": [], "max_open": {}, "end_counts": {}}'
+
+# T3_SAMPLER under sh with a fake wget: only the counters it reads, each
+# prefixed with its pod; a T line per round.
+mkdir -p "$tmp/wget" && cat >"$tmp/wget/wget" <<'W'
+#!/bin/sh
+case "$*" in *gw-3.*) exit 1 ;; esac
+printf '# HELP x\ngoim_gateway_connections{state="online"} 5\ngoim_gateway_login_seconds_bucket{le="1"} 2\nprocess_start_time_seconds 1.7e+09\ngoim_gateway_ready 1\n'
+W
+chmod +x "$tmp/wget/wget"
+out=$(PATH=$tmp/wget:$PATH sh -c "$T3_SAMPLER" 2)
+r=$(grep -c '^T ' <<<"$out")
+expect "sampler: 1 or 2 rounds, 5 pods x 3 lines each (gw-3 does not answer)" "$([ "$r" -ge 1 ] && echo "$((r * 15))" || echo none)" "$(grep -c '^gw-' <<<"$out")"
+expect "sampler: lines as read" "$(grep '^gw-0 ' <<<"$out" | sort -u | paste -sd';' -)" \
+  'gw-0 goim_gateway_connections{state="online"} 5;gw-0 goim_gateway_ready 1;gw-0 process_start_time_seconds 1.7e+09'
+
+# t3_counters, t3_conntrack.
+expect "counters: by kind" "$(printf 'goim_gateway_connections{state="online"} 12\ngoim_gateway_admission_rejects_total{reason="draining"} 3\ngoim_gateway_handshakes_total{result="no_slot"} 1e+03\ngoim_gateway_ready 1\n' | t3_counters)" \
+  '{"connections": {"online": 12}, "admission_rejects_total": {"draining": 3}, "handshakes_total": {"no_slot": 1000}}'
+expect "counters: none" "$(echo x | t3_counters)" null
+printf 'entries clashres found insert_failed drop\n0000a000 00000001 00000002 00000000 00000003\n0000a000 00000000 00000010 00000001 00000000\n' >"$tmp/ct"
+expect "conntrack: summed over CPUs, entries once" "$(t3_conntrack "$tmp/ct")" '{"entries": 40960, "clashres": 1, "found": 18, "insert_failed": 1, "drop": 3}'
+echo garbage >"$tmp/ct"; expect "conntrack: unreadable" "$(t3_conntrack "$tmp/ct")" null
+
+# t3_drain_patch on the rendered StatefulSet, applied by the pinned kubectl.
+python3 -c 'import sys; print(next(d for d in open(sys.argv[1]).read().split("\n---\n") if "kind: StatefulSet" in d))' "$tmp/rendered.yaml" >"$tmp/sts.yaml"
+args() { "$K8S/kubectl" patch --local -f "$1" --type=json -p "$2" -o json 2>&1 >"$3"; }
+argv() { python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["spec"]["template"]["spec"]["containers"][0]["args"])' "$1" 2>&1; }
+args "$tmp/sts.yaml" "$(t3_drain_patch add 5s)" "$tmp/sts5.json"
+expect "drain patch: added" "$(argv "$tmp/sts5.json")" "['-max-conns=\$(MAX_CONNS)', '-drain-window=5s']"
+args "$tmp/sts5.json" "$(t3_drain_patch remove 5s)" "$tmp/sts0.json"
+expect "drain patch: removed" "$(argv "$tmp/sts0.json")" "['-max-conns=\$(MAX_CONNS)']"
+out=$(args "$tmp/sts5.json" "$(t3_drain_patch remove 9s)" "$tmp/stsx.json"); contains "drain patch: removing another window fails" "$out" "test"
+
+# t3_proxy_scheduler: kubeadm's kube-proxy ConfigMap, the ipvs scheduler only.
+cat >"$tmp/cm.json" <<'CM'
+{"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "kube-proxy", "namespace": "kube-system"},
+ "data": {"config.conf": "apiVersion: kubeproxy.config.k8s.io/v1alpha1\nipvs:\n  excludeCIDRs: null\n  scheduler: lc\n  strictARP: false\nmode: ipvs\n", "kubeconfig.conf": "x"}}
+CM
+expect "proxy scheduler: lc to wlc" "$(t3_proxy_scheduler wlc <"$tmp/cm.json" | python3 -c 'import json,sys; print(json.load(sys.stdin)["data"]["config.conf"])' | grep scheduler)" "  scheduler: wlc"
+sed 's/  scheduler: lc\\n//' "$tmp/cm.json" | t3_proxy_scheduler wlc >/dev/null 2>&1; expect "proxy scheduler: no scheduler line fails" "$?" 1
+
+# t3_scheduler with a fake kubectl (get prints the ConfigMap, replace keeps
+# the file) and docker (an ip_vs with wlc): the ConfigMap sent, then IPVS.
+mkdir -p "$tmp/sched"
+cat >"$tmp/sched/kubectl" <<K
+#!/bin/sh
+echo "\$*" >>"$tmp/sched/calls"
+case "\$*" in *"get configmap"*) cat "$tmp/cm.json" ;; replace*) cp "\$3" "$tmp/sched/replaced" ;; esac
+K
+printf '#!/bin/sh\nprintf "TCP  AC120009:7850 wlc\\n  -> 0A000001:1F40 Masq 1 0 0\\n"\n' >"$tmp/sched/docker"
+chmod +x "$tmp/sched"/*
+out=$(PATH=$tmp/sched:$PATH T2_OUT=$tmp T3_LB=172.18.0.9:30800 t3_scheduler wlc node)
+expect "scheduler: the service on wlc" "$out" '{"scheduler": "wlc", "servers": 1, "active": [0]}'
+contains "scheduler: the ConfigMap replaced with wlc" "$(cat "$tmp/sched/replaced")" 'scheduler: wlc'
+contains "scheduler: kube-proxy restarted" "$(cat "$tmp/sched/calls")" "rollout restart daemonset/kube-proxy"
+
+# t3_logic_kicks over two Logic pods (t3_metrics replaced).
+t3_metrics() { case $1 in a) printf 'goim_logic_kick_attempts_total{attempt="first",result="ok"} 7\ngoim_logic_kick_attempts_total{attempt="first",result="refused"} 2\ngoim_logic_kick_attempts_total{attempt="retry",result="ok"} 5\n' ;; b) echo 'up 1' ;; *) return 1 ;; esac; }
+expect "logic kicks: summed, a pod with none is 0" "$(t3_logic_kicks a b)" '{"first": 9, "ok": 7}'
+expect "logic kicks: a pod that does not answer" "$(t3_logic_kicks a c)" null
+. scripts/tier3/lib.sh # t3_metrics back
+
 # k8s-tools.sh: a failed kubectl download falls back to the node image,
diff --git a/scripts/tier3/restart.sh b/scripts/tier3/restart.sh
new file mode 100755
index 0000000..36e87ed
--- /dev/null
+++ b/scripts/tier3/restart.sh
@@ -0,0 +1,246 @@
+#!/usr/bin/env bash
+# Tier 3 TARGET=local: restart (Plan 6d2, #152), the spec's rolling restart
+# of all 6 gateways at 1M x TIER3_SCALE SDK clients with the drain
+# assertions (R4M-7, R2-O2, R3-O5, R5S-O4), and the fresh-gateway funnel on
+# IPVS (#132). Three restarts of the StatefulSet on one population:
+#   lc       IPVS lc. Started by adding -drain-window=FAST to the pod
+#            template, so its old pods drain over the default 60s and its
+#            new pods carry FAST: a pod drains with its own flags. Kicks
+#            to each draining pod: light victims logged in at the start,
+#            a group of them logged in again from a second instance.
+#   lc_fast  IPVS lc. Started by removing the flag again: its old pods
+#            drain over FAST (default 5s), ~25-30k Reconnects in seconds,
+#            so the funnel onto the fresh pod can appear. The SLO, backoff
+#            and balance are recorded, not gated (#152.2).
+#   wlc      kube-proxy switched to wlc (its ConfigMap, its pods restarted,
+#            /proc/net/ip_vs read back), then kubectl rollout restart:
+#            old pods drain over 60s.
+# Each restart is stepped with the StatefulSet's partition (6, then 5..0),
+# so loadgen's mark comes before each pod's drain; the controller still
+# deletes, recreates and waits for readiness. Samples once a second: each
+# gateway's counters from the monitoring probe (by pod DNS name), the pods
+# and the Logic node's IPVS table from the host.
+#
+# Usage (on the Tier 2 host, from the repo root), after the one-time
+#   sudo scripts/tier2/host-setup.sh, with the desktop apps closed:
+#   GOIM_TEST_TIER=3 make test-tier3 SCENARIO=restart TARGET=local
+#   Results: tier3-results/restart-<timestamp>/ (result.json, the samples,
+#   stack/ with logs and loadgen results), plus ONE file to send back:
+#   tier3-results/restart-<timestamp>.report.txt
+#   Exit code: 0 if every check passes, 1 if any check fails, 2 if the host is refused.
+#   About 30 minutes (lc and wlc ~9 each, lc_fast ~3, setup and ramp ~5).
+#
+# Settings:
+#   RESTART_CLIENTS      SDK clients (default 1M x TIER3_SCALE: 150,000)
+#   RESTART_RATE         clients started per second (default 2000)
+#   RESTART_FAST_WINDOW  lc_fast's drain window (default 5s)
+#   RESTART_KICK_GROUP   victims per step (default 600: ~100 on the
+#                        draining pod); 6 groups are logged in
+#   RESTART_KICK_AT      seconds into a step that the group is kicked (default 5)
+#   RESTART_LB_SETTLE    seconds after the deletion that the LB has to stop
+#                        sending to the draining pod (default 5)
+#
+# Checks (lc; lc_fast and wlc have the same with their own prefix, unless noted):
+#   cluster          IPVS lc on the client NodePort, 6 real servers
+#   online           every SDK client logs in; the ramp field records the
+#                    pre-handshake failures, each pod's rejects and handshakes,
+#                    and the Logic node's conntrack counters (#152.3)
+#   victims          the light victims log in
+#   lc_rollout       6 steps, gw-5 down to gw-0, each new pod Ready; old pods
+#                    drained over >= 55s (lc_fast: <= 40s)
+#   lc_cap           no gateway above the cap in any sample
+#   lc_lb            from SETTLE s after each deletion on, the draining pod
+#                    rejects no new connection and IPVS gives it no weight
+#                    (and it was read at least 3 times while draining)
+#   lc_reconnect     SDK clients lost their connections by Reconnect only
+#   lc_slo           (not lc_fast) per step, 99% of the clients that lost a
+#                    connection log in again within 30s of the loss
+#   lc_backoff       (not lc_fast) fewer than 1% of the clients reach backoff
+#   lc_balance       (not lc_fast) the first five restarted pods end within
+#                    10% of their mean (the last one comes up after every
+#                    reconnect; its count is recorded)
+#   lc_kicks         (lc only) each draining pod closed Kicked connections, and
+#                    no first Kick attempt failed in the kick windows
+#   wlc_switch       kube-proxy's ConfigMap and IPVS say wlc
+#   pods, processes  no pod restarted; Redis and loadgen ended well
+set -uo pipefail
+
+. "$(dirname "$0")/../tier2/lib.sh"
+. "$(dirname "$0")/../stack.sh"
+. "$(dirname "$0")/../loadgen.sh"
+. "$(dirname "$0")/lib.sh"
+t3_init restart
+t2_require_host_setup
+t2_mem_budget 16
+t2_nofile 1048576
+STACK_REDIS_SERVER=$PWD/.cache/redis/bin/redis-server
+CLIENTS=${RESTART_CLIENTS:-$(awk -v s="$T3_SCALE" 'BEGIN { printf "%d\n", 1000000 * s + 0.5 }')}
+RATE=${RESTART_RATE:-2000}
+FAST=${RESTART_FAST_WINDOW:-5s}
+GROUP=${RESTART_KICK_GROUP:-600}
+KICK_AT=${RESTART_KICK_AT:-5}
+SETTLE=${RESTART_LB_SETTLE:-5}
+STEP_TIMEOUT=150
+t2_not_covered "node loss and disruption budgets (Plan 6d3)" \
+  "HPA scaling (kind has no metrics-server; Logic stays at minReplicas)"
+t2_field settings "{\"clients\": $CLIENTS, \"rate\": $RATE, \"fast_window\": $(t2_json_str "$FAST"), \"kick_group\": $GROUP, \"kick_at_s\": $KICK_AT, \"lb_settle_s\": $SETTLE, \"cap\": $T3_CAP}"
+
+t2_report_extra() {
+  local f
+  [ -n "${T3_STOP_LOG:-}" ] && { t2_section "stopped: $T3_STOP_WHAT failed, $(basename "$T3_STOP_LOG") (last 30 lines)"; tail -n 30 "$T3_STOP_LOG"; }
+  for f in "$T2_OUT"/{lc,lc_fast,wlc,wlc-switch}.log "$STACK_DIR"/logs/*.log "$STACK_DIR"/logs/k8s/*.log; do
+    [ -s "$f" ] || continue
+    t2_section "$(basename "$f") (last 30 lines)"
+    tail -n 30 "$f"
+  done
+  [ -f "$STACK_DIR/logs/k8s/events.txt" ] && { t2_section "events (last 40)"; tail -n 40 "$STACK_DIR/logs/k8s/events.txt"; }
+}
+
+t=$SECONDS
+make redis-server >"$T2_OUT/redis-build.log" 2>&1 || t3_stop "make redis-server" "$T2_OUT/redis-build.log"
+t3_build >"$T2_OUT/build.log" 2>&1 || t3_stop "build" "$T2_OUT/build.log"
+t2_duration build $((SECONDS - t))
+t=$SECONDS
+t3_cluster_up >"$T2_OUT/cluster.log" 2>&1 || t3_stop "kind cluster" "$T2_OUT/cluster.log"
+t2_duration cluster $((SECONDS - t))
+t=$SECONDS
+t3_redis_up >"$T2_OUT/redis.log" 2>&1 || t3_stop "Redis Cluster" "$T2_OUT/redis.log"
+t3_deploy >"$T2_OUT/deploy.log" 2>&1 || t3_stop "deploy" "$T2_OUT/deploy.log"
+t2_duration deploy $((SECONDS - t))
+t3_probes >"$T2_OUT/probes.log" 2>&1 || t3_stop "probe pods" "$T2_OUT/probes.log"
+t3_sources $(((CLIENTS + 4999) / 5000)) >"$T2_OUT/sources.log" 2>&1 || t3_stop "goim-srcaddr" "$T2_OUT/sources.log"
+logic_node=$(kubectl get nodes -l goim.io/role=logic -o jsonpath='{.items[0].metadata.name}')
+read -ra logic_ips <<<"$(kubectl -n im get pods -l app=logic -o jsonpath='{.items[*].status.podIP}')"
+docker exec "$logic_node" cat /proc/net/ip_vs >"$T2_OUT/ip_vs-start.txt" 2>&1
+v=$(t3_ipvs "$T2_OUT/ip_vs-start.txt" "$T3_LB")
+t2_check cluster "$(lg_true - 'd is not None and d["scheduler"] == "lc" and d["servers"] == 6' <<<"$v")" "\"service\": $v"
+
+# pods_json: each gateway's connections, rejects and handshakes (t3_counters).
+pods_json() {
+  local k o=""
+  for k in 0 1 2 3 4 5; do o+="\"gw-$k\": $(t3_metrics "gw-$k.gateway.im.svc.cluster.local" | t3_counters), "; done
+  echo "{${o%, }}"
+}
+conntrack() { docker exec "$logic_node" cat /proc/net/stat/nf_conntrack >"$T2_OUT/conntrack-$1.txt" 2>&1; t3_conntrack "$T2_OUT/conntrack-$1.txt"; }
+
+# The population, then the victims.
+t2_on_exit 'lg_stop_all'
+t2_on_exit 't3_sample_stop'
+ct=$(conntrack ramp-before)
+lg_start main -mode sdk -clients "$CLIENTS" -rate "$RATE" -uid-prefix t3rr -source-cidr "$T3_SOURCE_CIDR"
+lg_wait_online "$CLIENTS" $((CLIENTS / RATE + 180)); rc=$?
+t2_check online "$(t2_bool [ "$rc" = 0 ])" "\"stats\": $(lg_get /stats '{k: d[k] for k in ("online", "logins", "failed", "lost", "backoff_clients", "login_latency")}')"
+t2_field ramp "{\"pods\": $(pods_json), \"conntrack\": {\"before\": $ct, \"after\": $(conntrack ramp-after)}}"
+[ "$rc" = 0 ] || exit 1
+lg_in kv lg_start victims -mode light -clients $((6 * GROUP)) -rate 1000 -uid-prefix t3kick -source-cidr "$T3_SOURCE_CIDR"
+lg_in kv lg_wait_online $((6 * GROUP)) 60; rc=$?
+t2_check victims "$(t2_bool [ "$rc" = 0 ])" "\"stats\": $(lg_in kv lg_get /stats '{"online": d["online"], "failed": d["failed"]}')"
+
+# phase NAME KICK CMD...: a restart started by CMD (with the partition at
+# 6, so no pod changes yet), then stepped gw-5..gw-0. Each step: a mark,
+# the partition, then a round a second (t3_host_sample) until the pod's
+# new uid is Ready; with KICK=1, the step's victims are logged in again
+# KICK_AT s in, and Logic's Kick counts read 15s later. Then the clients'
+# return, and the analysis: P_STEPS (t3_steps), P_DIFF (loadgen before
+# and after), P_SLOS (each step's mark), P_KICKS, P_OK (every step done).
+phase() {
+  local name=$1 kick=$2 host=$T2_OUT/$1-host.txt met=$T2_OUT/$1-metrics.txt k old r t0 kt k0 kicks=() slos=() before ct0
+  shift 2
+  before=$(lg_get /stats '{"lost": d["lost"], "backoff_clients": d["backoff_clients"]}')
+  ct0=$(conntrack "$name-before")
+  t3_sample_start "$met" $((6 * STEP_TIMEOUT + 300))
+  P_OK=false
+  t3_partition 6 && "$@" >"$T2_OUT/$name-start.log" 2>&1 || return 1
+  for k in 5 4 3 2 1 0; do
+    old=$(kubectl -n im get pod "gw-$k" -o jsonpath='{.metadata.uid}')
+    lg_post "/mark?gateway=lb&mark=$name-gw-$k" >/dev/null || return 1
+    t3_partition "$k" || return 1
+    t0=$SECONDS kt=""
+    while :; do
+      r=$(t3_host_sample "$logic_node" 2>>"$host.err")
+      echo "$r" >>"$host"
+      if [ "$kick" = 1 ] && [ -z "$kt" ] && [ $((SECONDS - t0)) -ge "$KICK_AT" ]; then
+        k0=$(t3_logic_kicks "${logic_ips[@]}") kt=$SECONDS
+        lg_in kick lg_start "kick-$k" -mode light -clients "$GROUP" -rate "$GROUP" -uid-prefix t3kick \
+          -uid-offset $(((5 - k) * GROUP)) -source-cidr "$T3_SOURCE_CIDR"
+      fi
+      if [ -n "$kt" ] && [ "$kt" != done ] && [ $((SECONDS - kt)) -ge 15 ]; then
+        kicks+=("{\"pod\": \"gw-$k\", \"before\": $k0, \"after\": $(t3_logic_kicks "${logic_ips[@]}"), \"kicker\": $(lg_in kick lg_get /stats '{"online": d["online"], "failed": d["failed"]}')}")
+        kt=done
+        lg_in kick lg_stop
+      fi
+      grep -q "^POD|gw-$k|" <<<"$r" && ! grep -q "^POD|gw-$k|$old|" <<<"$r" && grep -q "^POD|gw-$k|[^|]*|[^|]*|true|$" <<<"$r" &&
+        { [ "$kick" = 0 ] || [ "$kt" = done ]; } && break
+      [ $((SECONDS - t0)) -lt "$STEP_TIMEOUT" ] || { echo "phase $name: gw-$k not back in ${STEP_TIMEOUT}s" >&2; return 1; }
+      sleep 1
+    done
+  done
+  P_OK=true
+  lg_wait "d[\"online\"] >= $CLIENTS" 180
+  sleep 3
+  t3_sample_stop
+  P_STEPS=$(t3_steps "$host" "$met" "$T3_LB" "$SETTLE")
+  P_DIFF="{\"before\": $before, \"after\": $(lg_get /stats '{"lost": d["lost"], "backoff_clients": d["backoff_clients"]}')}"
+  P_KICKS="[$(t2_join "${kicks[@]}")]"
+  # Each step's SLO, once every client had time to come back.
+  for k in 5 4 3 2 1 0; do
+    slos+=("\"gw-$k\": $(lg_get "/slo?mark=$name-gw-$k&within=30s" '{k: d[k] for k in ("population", "lost", "back", "reassigned", "lost_from_detection")}')")
+  done
+  P_SLOS="{$(t2_join "${slos[@]}")}"
+  t2_field "${name}_conntrack" "{\"before\": $ct0, \"after\": $(conntrack "$name-after")}"
+}
+
+# record NAME DRAIN GATED: the phase's checks; DRAIN the drain_s bound
+# (">= 55" or "<= 40"); GATED=0 records the SLO, backoff and balance only.
+record() {
+  local name=$1 drain=$2 gated=$3 slo backoff balance
+  t2_check "${name}_rollout" "$($P_OK && lg_true - "[s['pod'] for s in d['steps']] == ['gw-5', 'gw-4', 'gw-3', 'gw-2', 'gw-1', 'gw-0'] and all(s['ready_s'] is not None and s['drain_s'] $drain for s in d['steps'])" <<<"$P_STEPS" || echo false)" \
+    "\"steps\": $(lg_py - '[{k: s[k] for k in ("pod", "t_s", "drain_s", "ready_s", "lb_out_s")} for s in d["steps"]]' <<<"$P_STEPS")"
+  t2_check "${name}_cap" "$(lg_true - "max(d['max_open'].values()) <= $T3_CAP" <<<"$P_STEPS")" \
+    "\"max_open\": $(lg_py - 'd["max_open"]' <<<"$P_STEPS"), \"at_capacity\": $(lg_py - 'sum(r.get("at_capacity", 0) for s in d["steps"] for r in s["refused"].values())' <<<"$P_STEPS")"
+  t2_check "${name}_lb" "$(lg_true - "len(d['steps']) == 6 and all(s['drain_samples'] >= 3 and s['late_rejects'] == 0 and s['late_ipvs'] == 0 and s['lb_out_s'] is not None for s in d['steps'])" <<<"$P_STEPS")" \
+    "\"late\": $(lg_py - '[[s["pod"], s["drain_samples"], s["late_rejects"], s["late_ipvs"]] for s in d["steps"]]' <<<"$P_STEPS")"
+  t2_check "${name}_reconnect" "$(lg_true - "d['after']['lost'].get('reconnect', 0) > d['before']['lost'].get('reconnect', 0) and all(v == d['before']['lost'].get(k, 0) for k, v in d['after']['lost'].items() if k != 'reconnect')" <<<"$P_DIFF")" \
+    "\"loadgen\": $P_DIFF, \"drain_closes\": $(lg_py - '[s["drain_closes"] for s in d["steps"]]' <<<"$P_STEPS")"
+  slo=$(lg_true - 'len(d) == 6 and all(s["lost"] > 0 and 0 <= s["lost_from_detection"]["p99_ms"] <= 30000 for s in d.values())' <<<"$P_SLOS")
+  backoff=$(lg_true - "d['after']['backoff_clients'] - d['before']['backoff_clients'] < 0.01 * $CLIENTS" <<<"$P_DIFF")
+  balance=$(t3_balance $(lg_py - '" ".join("%s=%s" % (s["pod"], d["end_counts"][s["pod"]]) for s in d["steps"][:5])' <<<"$P_STEPS" | tr -d '"'))
+  if [ "$gated" = 1 ]; then
+    t2_check "${name}_slo" "$slo" "\"steps\": $P_SLOS"
+    t2_check "${name}_backoff" "$backoff" "\"loadgen\": $P_DIFF"
+    t2_check "${name}_balance" "$(lg_true - 'd is not None and d["ok"]' <<<"$balance")" "\"restarted_first_five\": $balance, \"end_counts\": $(lg_py - 'd["end_counts"]' <<<"$P_STEPS")"
+  else
+    t2_field "${name}_record" "{\"slo_ok\": $slo, \"slo\": $P_SLOS, \"backoff_ok\": $backoff, \"balance\": $balance, \"end_counts\": $(lg_py - 'd["end_counts"]' <<<"$P_STEPS")}"
+  fi
+  t2_field "${name}_steps" "$P_STEPS"
+}
+
+stop_phase() { t2_check "${1}_rollout" false "\"error\": $(t2_json_str "$(tail -n 5 "$T2_OUT/$1.log")")"; exit 1; }
+
+phase lc 1 kubectl -n im patch statefulset gw --type=json -p "$(t3_drain_patch add "$FAST")" 2>"$T2_OUT/lc.log" || stop_phase lc
+record lc ">= 55" 1
+logic_ok=$(lg_true - 'len(d) == 6 and all(k["after"]["first"] - k["before"]["first"] == k["after"]["ok"] - k["before"]["ok"] for k in d)' <<<"$P_KICKS")
+closed_ok=$(lg_true - 'all((s["kicks_closed"] or 0) > 0 for s in d["steps"])' <<<"$P_STEPS")
+t2_check lc_kicks "$([ "$logic_ok" = true ] && [ "$closed_ok" = true ] && echo true || echo false)" \
+  "\"kicks_closed\": $(lg_py - '[s["kicks_closed"] for s in d["steps"]]' <<<"$P_STEPS"), \"logic\": $P_KICKS, \"victims_lost\": $(lg_in kv lg_get /stats 'd["lost"]')"
+lg_in kv lg_stop
+
+phase lc_fast 0 kubectl -n im patch statefulset gw --type=json -p "$(t3_drain_patch remove "$FAST")" 2>"$T2_OUT/lc_fast.log" || stop_phase lc_fast
+record lc_fast "<= 40" 0
+
+v=$(t3_scheduler wlc "$logic_node" 2>"$T2_OUT/wlc-switch.log")
+sched=$(awk '/^  scheduler:/ { print $2 }' <<<"$(kubectl -n kube-system get configmap kube-proxy -o jsonpath='{.data.config\.conf}')")
+t2_check wlc_switch "$([ "$sched" = wlc ] && [ "$(lg_true - 'd is not None and d["scheduler"] == "wlc" and d["servers"] == 6' <<<"$v")" = true ] && echo true || echo false)" \
+  "\"configmap\": $(t2_json_str "$sched"), \"service\": ${v:-null}"
+[ "$sched" = wlc ] || exit 1
+phase wlc 0 kubectl -n im rollout restart statefulset/gw 2>"$T2_OUT/wlc.log" || stop_phase wlc
+record wlc ">= 55" 1
+
+lg_stop_all
+after=$(kubectl -n im get pods -o jsonpath='{range .items[*]}{.metadata.name} {.status.containerStatuses[0].ready} {.status.containerStatuses[0].restartCount}{"\n"}{end}')
+t2_check pods "$(t2_bool [ "$(awk '$2 == "true" && $3 == 0' <<<"$after" | wc -l)" = 8 ])" "\"pods\": $(t2_json_str "$after")"
+stack_down
+problems=$(stack_health)
+t2_check processes "$([ -z "$problems" ] && [ "${LG_STATUSES[main]:-1}" = 0 ] && echo true || echo false)" \
+  "\"problems\": $(t2_json_str "$problems"), \"loadgen_exit\": $(t2_json_str "${LG_STATUSES[*]}")"
+t2_finish
````

---

### Task 2: The Tier 3 restart helpers

**Files:**
- Modify: `scripts/tier3/lib.sh` (appended section "The rolling restart")
- Test: `scripts/tier3/lib_test.sh`

**Interfaces:**
- Consumes: 6d1's `t3_metrics`, `t3_ipvs`, `T3_LB`, `T2_OUT`; `stack_metric_in` (stack.sh), `lg_py` (loadgen.sh).
- Produces (for Task 3):
  - `T3_SAMPLER` (busybox sh, `sh -c "$T3_SAMPLER" SECONDS`): rounds of `T <unix s>` then `gw-k <metric line>` for `goim_gateway_{connections,admission_rejects_total,closes_total,kicks_total,ready,handshakes_total}` and `process_start_time_seconds`; `t3_sample_start FILE SECONDS` (sets `T3_SAMPLER_PID`), `t3_sample_stop`.
  - `t3_host_sample NODE`: `T <unix s>`, `POD|name|uid|ip|ready|deletionTimestamp` per gateway pod, NODE's `/proc/net/ip_vs`.
  - `t3_steps HOST METRICS LB SETTLE` → `{"steps": [{"pod", "t_s", "drain_s", "ready_s", "lb_out_s", "drain_samples", "late_rejects", "late_ipvs", "kicks_closed", "drain_closes", "counts_start", "counts_end", "refused", "fresh": {"pod", "start", "end", "peak_rate", "fill_s"}}], "max_open", "end_counts"}`.
  - `t3_conntrack FILE` → `{field: sum}` (`entries` the largest) or `null`; `t3_counters` (stdin) → `{"connections", "admission_rejects_total", "handshakes_total"}` or `null`; `t3_logic_kicks IP...` → `{"first", "ok"}` or `null`.
  - `t3_drain_patch add|remove WINDOW` (a JSON patch on `args`; remove tests the value first), `t3_partition N`, `t3_proxy_scheduler NAME` (ConfigMap JSON stdin → stdout; fails unless one `  scheduler:` line), `t3_scheduler NAME NODE` (prints the client service's `t3_ipvs` once it shows NAME, at most 90s).

- [ ] **Step 1: The tests**

`git apply --include=scripts/tier3/lib_test.sh PATCH`

- [ ] **Step 2: Run them to see them fail**

Run: `scripts/tier3/lib_test.sh`
Expected: exit 1, 24 new lines fail (`steps:`, `sampler:`, `counters:`, `conntrack:`, `drain patch:`, `proxy scheduler:`, `scheduler:`, `logic kicks:`; `command not found`); the 6d1 lines still pass.

- [ ] **Step 3: The code**

`git apply --include=scripts/tier3/lib.sh PATCH`

- [ ] **Step 4: Run them to see them pass, and the mutations**

`scripts/tier3/lib_test.sh`: 59 ok, `0 failure(s)`. Then each mutation (a Python replace of one exact string), run, restore:
```bash
mut() { cp "$1" "$S/m.bak"; python3 -c 'import sys; p, o, n = sys.argv[1:]; s = open(p).read(); assert s.count(o) == 1, o; open(p, "w").write(s.replace(o, n))' "$1" "$2" "$3" &&
  echo "$4: $(scripts/tier3/lib_test.sh 2>&1 | grep '^FAIL' | cut -d: -f1 | sed 's/^FAIL //' | paste -sd';' -)"; cp "$S/m.bak" "$1"; }
L=scripts/tier3/lib.sh
mut $L 'x["t"] >= a + settle]' 'x["t"] >= a]' settle
mut $L 'r["ipvs"].get(o["ip"], 0) > 0)' 'r["ipvs"].get(o["ip"], 0) >= 0)' weight
mut $L '"drain_samples": len(xs)' '"drain_samples": len(late)' samples
mut $L '|process_start_time_seconds)[{ ]' ')[{ ]' sampler
mut $L '{\"op\": \"test\", \"path\": \"$p/1\", \"value\": \"-drain-window=$2\"}, ' '' patch-test
mut $L 'kubectl -n kube-system rollout restart daemonset/kube-proxy >/dev/null || return 1' ':' proxy-restart
mut $L '(max if k == "entries" else sum)' 'sum' conntrack
mut $L "'attempt=\"first\",result=\"ok\"'" "'result=\"ok\"'" kicks
git status --short scripts/
```
Expected (prototype): `settle: steps`, `weight: steps;steps`, `samples: steps`, `sampler: sampler;sampler`, `patch-test: drain patch`, `proxy-restart: scheduler`, `conntrack: conntrack`, `kicks: logic kicks` (a `tools` line too means the k8s-tools flake of Task 3 Step 5: run that mutation again). `git status` shows only `lib.sh` and `lib_test.sh` modified.

- [ ] **Step 5: Commit**

`git add scripts/tier3/lib.sh scripts/tier3/lib_test.sh`, commit `feat(tier3): add restart samplers, step analysis and wlc switch`, `Refs: #131, #132, #152, Plan 6d2`. `git diff proto-6d2 -- scripts/tier3/lib.sh scripts/tier3/lib_test.sh` is empty.

---

### Task 3: The `restart` scenario

**Files:**
- Create: `scripts/tier3/restart.sh` (mode 755)

**Interfaces:**
- Consumes: Task 1's `-uid-offset` and `lost_from_detection`; Task 2's helpers; 6d1's `t3_init`, `t3_build`, `t3_cluster_up`, `t3_redis_up`, `t3_deploy`, `t3_probes`, `t3_sources`, `t3_ipvs`, `t3_balance`, `t3_stop`; `lg_start`, `lg_in`, `lg_wait_online`, `lg_wait`, `lg_get`, `lg_post`, `lg_true`, `lg_py`, `lg_stop`, `lg_stop_all`.
- Produces: the scenario and its checks (25): `cluster`, `online`, `victims`; per phase `lc`, `wlc`: `_rollout`, `_cap`, `_lb`, `_reconnect`, `_slo`, `_backoff`, `_balance`; `lc_kicks`; `lc_fast_{rollout,cap,lb,reconnect}`; `wlc_switch`; `pods`, `processes`. Fields: `settings`, `ramp`, `<phase>_steps`, `<phase>_conntrack`, `lc_fast_record`.

- [ ] **Step 1: The script**

`git apply --include=scripts/tier3/restart.sh PATCH` (`git apply` keeps its mode 755). `bash -n scripts/tier3/restart.sh`; the `t2_bool` lint finds nothing: `grep -nE 't2_bool \[[^)]*\] *(&&|\|\|)' scripts/tier3/restart.sh` prints nothing.

- [ ] **Step 2: The guard on the dev machine**

Run: `GOIM_TEST_TIER=3 make test-tier3 SCENARIO=restart TARGET=local`
Expected: `refused: Tier 3 needs >= 12 cores …`, exit 2, nothing started.

- [ ] **Step 3: The checks on made-up phase results**

Save as `$S/rec.sh`, run `bash $S/rec.sh` from the repository root (a few seconds):
```bash
# record() from restart.sh on made-up phase results: a good phase (lc), the
# same scored with lc_fast's drain bound (x), and a bad phase (bad).
. scripts/tier2/lib.sh; . scripts/loadgen.sh; . scripts/tier3/lib.sh
eval "$(sed -n '/^record() {/,/^}/p' scripts/tier3/restart.sh)"
T3_CAP=37500 CLIENTS=150000 P_OK=true
phase_data() { # LATE_REJECT END_GW1 P99 LOST BACKOFF
  P_STEPS=$(python3 -c '
import json, sys
late, end1 = int(sys.argv[1]), int(sys.argv[2])
pods = ["gw-%d" % i for i in range(6)]
st = [{"pod": "gw-%d" % k, "t_s": 80 * (5 - k), "drain_s": 70, "ready_s": 75, "lb_out_s": 1, "drain_samples": 50,
       "late_rejects": late if k == 3 else 0, "late_ipvs": 0, "kicks_closed": 90, "drain_closes": 2,
       "counts_start": {}, "counts_end": {}, "refused": {"gw-0": {"no_slot": 3}}, "fresh": None} for k in (5, 4, 3, 2, 1, 0)]
print(json.dumps({"steps": st, "max_open": {p: 30100 for p in pods}, "end_counts": dict({p: 30000 for p in pods}, **{"gw-0": 3, "gw-1": end1})}))' "$1" "$2")
  P_SLOS="{$(for k in 5 4 3 2 1 0; do printf '"gw-%s": {"population": 150000, "lost": 25000, "back": 25000, "reassigned": 0, "lost_from_detection": {"p99_ms": %s}},' $k "$3"; done | sed 's/,$//')}"
  P_DIFF="{\"before\": {\"lost\": {}, \"backoff_clients\": 0}, \"after\": {\"lost\": $4, \"backoff_clients\": $5}}"
}
phase_data 0 30000 5100 '{"reconnect": 175000}' 12
record lc ">= 55" 1
record x "<= 40" 0
phase_data 1 20000 31000 '{"reconnect": 175000, "lost": 3}' 1500
record bad ">= 55" 1
printf '%s\n' "${T2_CHECKS[@]}" | sed 's/^"\([a-z_]*\)": {"pass": \([a-z]*\).*/\1 \2/' | paste -sd' ' -
printf '%s\n' "${T2_FIELDS[@]}" | grep -o '^"x_record": {"slo_ok": [a-z]*, ' 
```
Expected: `lc_rollout true lc_cap true lc_lb true lc_reconnect true lc_slo true lc_backoff true lc_balance true x_rollout false x_cap true x_lb true x_reconnect true bad_rollout true bad_cap true bad_lb false bad_reconnect false bad_slo false bad_backoff false bad_balance false`, then `"x_record": {"slo_ok": true, `.

- [ ] **Step 4: The Kick and Reconnect mechanics on a local stack**

Two gateways (`stack.sh`, 5s drain), 400 SDK clients, 120 light victims; gw-1 is marked (and taken out of loadgen's balancer, as IPVS takes a NotReady pod out), sent SIGTERM, and 1s later a kicker logs in victims 60–119 again. Save as `$S/mech.sh`, run `bash $S/mech.sh $S/mech` from the repository root (~1 minute):
```bash
set -uo pipefail
. scripts/tier2/lib.sh; . scripts/stack.sh; . scripts/loadgen.sh; . scripts/tier3/lib.sh
D=$1; rm -rf "$D"; mkdir -p "$D"
export STACK_DIR=$D/stack STACK_PORT_BASE=17700 STACK_PIN=0 STACK_GATEWAYS=2 STACK_DRAIN_WINDOW=5s
STACK_REDIS_SERVER=$PWD/.cache/redis/bin/redis-server
trap 'lg_stop_all; stack_down >/dev/null 2>&1' EXIT
stack_build >/dev/null && stack_up >"$D/up.log" 2>&1 || { tail "$D/up.log"; exit 1; }
lg_start main -mode sdk -clients 400 -rate 200 -uid-prefix t3dry && lg_wait_online 400 60 && echo "online 400"
lg_in kv lg_start victims -mode light -clients 120 -rate 200 -uid-prefix t3kick && lg_in kv lg_wait_online 120 30 && echo "victims 120"
echo "victims on: $(lg_in kv lg_get /stats 'd["online_by_gateway"]')"
pid=${STACK_PIDS[gw-1]}
lg_post "/mark?gateway=gw-1&mark=drain&down=1" >/dev/null
k0=$(stack_metric logic goim_logic_kick_attempts_total 'attempt="first"')
kill -TERM "$pid"; sleep 1
lg_in kick lg_start kick -down gw-1 -mode light -clients 60 -rate 60 -uid-prefix t3kick -uid-offset 60 && lg_in kick lg_wait_online 60 20 && echo "kicker 60"
sleep 2
echo "gw-1 kicks: $(stack_metric gw-1 goim_gateway_kicks_total 'result="closed"') draining rejects: $(stack_metric gw-1 goim_gateway_admission_rejects_total 'reason="draining"')"
echo "logic first kicks: $k0 -> $(stack_metric logic goim_logic_kick_attempts_total 'attempt="first"'), ok $(stack_metric logic goim_logic_kick_attempts_total 'attempt="first",result="ok"')"
sleep 12
echo "victims lost: $(lg_in kv lg_get /stats 'd["lost"]')"
echo "main lost: $(lg_get /stats 'd["lost"]') online $(lg_get /stats 'd["online"]')"
echo "slo: $(lg_get '/slo?mark=drain&within=30s' '{k: d[k] for k in ("population", "lost", "back", "lost_from_detection")}')"
```
Expected (prototype; the counts vary with where the victims landed): `online 400`, `victims 120`, `victims on: {"gw-0": 60, "gw-1": 60}` (about), `kicker 60`; `gw-1 kicks:` 10–30 and `draining rejects: 0`; `logic first kicks: null -> N, ok N` (every first attempt ok; prototype 46); `victims lost: {"kicked": N, "reconnect": M}` with N the Kick count; `main lost: {"reconnect": 200} online 400`; `slo:` population 200, lost 200, back 200, `lost_from_detection` missing 0 and p99 ≤ 5,500ms (the 5s jitter).

- [ ] **Step 5: Whole suites**

`make test` and `go vet ./...` green; `make test-scripts` green (one known flake: 6d1's swap flake in `scripts/tier2/lib_test.sh`; `make k8s-tools` exiting 141 on a closed pipe was fixed in `067cb66` before execution).

- [ ] **Step 6: Commit**

`git add scripts/tier3/restart.sh`, commit `feat(tier3): add the rolling restart scenario`, `Refs: R4M-7, R5S-O4, #132, #152, Plan 6d2`. `git diff proto-6d2 -- internal cmd scripts` is empty. Push.

---

### Task 4: The host run, the record

**Files:**
- Modify: this plan's *Execution Notes*, the roadmap (the Plan 6 row, #153's outcome)

- [ ] **Step 1: The user runs the scenario on the host**

Ask the user to run, on the Tier 2 host, from a fresh pull of `feat/plan6d2`, with the desktop apps closed (`host-setup.sh` is already done since 6d1):
```bash
GOIM_TEST_TIER=3 make test-tier3 SCENARIO=restart TARGET=local
```
and to send back `tier3-results/restart-<timestamp>.report.txt`. **About 25 minutes**: build, cluster, deploy and probes ~2; ramp ~1.5 (150k at 2,000/s); `lc` ~8 (6 steps × ~60s drain + fence, exit and a new pod Ready ~15–25s); `lc_fast` ~3 (6 × ~25s); the `wlc` switch ~1; `wlc` ~8; settles and teardown ~2. At most ~60 minutes: a step stops the run after 150s, the clients' return waits 180s per phase.

- [ ] **Step 2: Read the report**

Expected: exit 0, **25/25** checks, and:
- `cluster`: `lc`, 6 servers. `online`: 150,000 in ~80–100s; `failed` small (tens to hundreds of `pre-handshake`, recorded); `ramp`: each pod ~25,000 online, its rejects and `no_slot`/`no_token`, and the conntrack counters (`insert_failed`, `drop`, `early_drop` are the ones to compare with the failures).
- `lc_rollout`: gw-5..gw-0, `drain_s` ~61–70, `ready_s` ~70–90, `lb_out_s` 0–2. `lc_lb`: `drain_samples` ~40–60 each, no late reject or weight. `lc_cap`: `max_open` ≤ ~30,500. `lc_reconnect`: only `reconnect`, ~175,000 (25k for gw-5, then ~30k each); `drain_closes` near 0.
- `lc_steps` counts: before gw-5 ~25,000 each; after it the others ~30,000 and gw-5 0; each later step pours its ~30,000 onto the previous step's pod (the `fresh` pod, `peak_rate` ~500/s). `lc_balance`: gw-5..gw-1 ~30,000; gw-0 near 0 in `end_counts` (choice 5).
- `lc_slo`: per step lost ~25–30k, back = lost, `lost_from_detection` p99 ~5–6s. `lc_backoff`: 0 or nearly. `lc_kicks`: `kicks_closed` ~80–100 per step (a group's ~100 on the draining pod, less those already sent Reconnect); Logic `first` = `ok` in every window; `victims_lost` has `kicked` ~2,000 (each group's victims still on a pod not yet drained: 600 × 21/36).
- `lc_fast_rollout`: `drain_s` ~8–25. `lc_fast_steps`: the funnel: the fresh pod's `peak_rate` against its refusals (`no_slot`, `handshake_rate`, `pending_mem`) and `fill_s`; `lc_fast_record`: SLO, backoff, balance (recorded).
- `wlc_switch`: ConfigMap `wlc`, IPVS `wlc`. `wlc_*`: as `lc` (wlc with weight 1 everywhere is lc).
- `pods`: 8 Ready, 0 restarts. `processes`: no problem, loadgen exits 0.

A failing check: record it with its numbers and ask the user (AskUserQuestion) before any change; Review Focus names the likely causes.

- [ ] **Step 3: Record and commit**

In this plan's *Execution Notes*: the dry runs and the host run as in Step 2, the funnel's numbers, the pre-handshake failures with the conntrack counters. In the roadmap: the Plan 6 row (6d2 executed, the run and its result) and #153's outcome; the funnel's remedy (#132) and the balance wording (choice 5) go to the user. Commit (docs), push.

---

## After this plan

- **#132's remedy** is decided from `lc_fast`'s funnel numbers (#152.2): with kube-proxy's IPVS (weight 1, no slow start) only readiness near the cap applies, a gateway change.
- **The spec's balance wording** (choice 5) goes with the next spec revision if the host run confirms the last pod ends near 0.
- **6d3** (node loss, disruption budgets) is written against this run: the step timings, the sampler, the partition steps.

## Execution Notes

Executed 2026-11-28, subagent-driven (one implementer and one reviewer per task, a final whole-branch review on the most capable model, one fix wave, a scoped re-review). Commits: Task 1 `bcd5302`; Task 2 `3e64699`, review fix `08cba3f`; Task 3 `dc715da`, review fix `270f980`; final-review fix wave `e095039`; host-run fix `06bb936`. Before execution: `067cb66` (`k8s-tools.sh` exit 141 on a closed pipe).

**Deviations from the plan's code (all review- or run-driven):**
- `08cba3f`: `t3_steps` skips host rounds whose ip_vs has no wanted service; `lb_out_s` is null when no round has it (a failed capture read as "out at once").
- `270f980`: the run stops unless the whole `wlc_switch` check passes (overrides Review Focus 4's "record and ask": `wlc`-gated results on `lc` mislead); each phase records `<phase>_all_back` (the return wait finished in time).
- `e095039` (final review): `t3_sample_wait` before each phase's first step (the sampler could start after the first deletion); per-pod files in `T3_SAMPLER` (no mixed lines); `drained()` and `lr` take the max over samples; `lc_kicks` also needs a first-attempt delta > 0, the kicker's 600 online and no dropped first attempt; setup stops unless 2 Logic pods; the report shows `*-start.log` and the samplers' `.err`; kube-proxy rollout wait 180s; `P_STEPS` defaults to null; `late_samples` per step; a failed `cluster` check stops the run.
- `06bb936` (host run 1): `t3_ipvs` adds `live` (weight > 0) and `wlc_switch` needs 6 live servers; the conntrack counters come from `conntrack -S` and `conntrack -C`.
- Parked: a "before" IPVS weight sample per step (final review M2); the remote sampler loop outliving its `kubectl exec` (M7, harmless).

**Dev checks:** Task 3's made-up phase results gave the expected pass/fail per check; the local-stack mechanics run (2 gateways, gw-1 draining): 19 Kicked closes, 0 draining rejects, Logic's first Kicks all ok, the 200 SDK clients on gw-1 lost by Reconnect only and all back (p99 4.9s). `make test`, `go vet`, `make test-scripts` green.

**Host runs:**
1. `restart-20261128-200240` (`e095039`): `lc` and `lc_fast` ran, then the run stopped at `wlc_switch`: IPVS said `wlc` but listed 7 real servers. The 7th was gw-0's address before the `lc_fast` restart, at weight 0 with 2,558 closed connections left; IPVS keeps a terminated endpoint until they age out. The conntrack counters were null: the kind node has no `/proc/net/stat/nf_conntrack`. Fix `06bb936`.
2. `restart-20261128-202008` (`06bb936`, clean): **pass, all checks.** Total 1,057s.

**Run 2 results:**
- Ramp: 150,000 online; login p99 27ms; `failed` `{"pre-handshake": 3,599}`, equal to the gateways' `no_slot` refusals (557–665 per pod; `handshake_rate` counts the same refusals). The 6d1 smoke's 17–21 are the same cause: a gateway's handshake slots full for a moment; the SDK retries after 0.5–1.5s. Conntrack on the Logic node: `insert_failed` and `drop` 0 after the ramp.
- `lc` (60s drains): drains 60–61s, Ready 62–64s, `lb_out_s` 0, no late reject or weight (54–56 samples after the 5s settle). Reconnect only: 174,733 lost, all `reconnect`; backoff 0. Per step the lost clients' p99 back 4.97–6.00s, max 10.4s. Max open per pod 30,447 (cap 37,500). Balance: gw-5..gw-1 within 0.04% of 29,993; gw-0 (last) ends at 35 (choice 5). Kicks: 89–96 Kicked closes on each draining pod; Logic's first attempts all ok (597–601 per window, 0 dropped).
- `lc_fast` (5s drains, recorded): drains 5–6s, Ready 8s, LB and Reconnect invariants pass. **The funnel:** each fresh pod takes in at most 3,279–3,548/s (one gateway's handshake rate on its pinned core) and refuses 30k–88k handshakes (`no_slot`) per step; the lost clients' p99 back 12.8–44.3s, max 139.5s; **7,158 clients (4.8%) reached exponential backoff** (spec: < 1%). Conntrack: `insert_failed` 86, `drop` 86, `invalid` 1,256 over the phase.
- `wlc_switch`: ConfigMap and IPVS `wlc`, 8 servers of which 6 live (two terminated endpoints at weight 0).
- `wlc` (60s drains): as `lc`: drains 60–61s, Reconnect only (175,479), no new backoff, p99 back 4.98–5.94s, balance within 0.39%, gw-0 ends at 388. Fresh pod intake peak ~560/s with ~5,000 `no_slot` per step (`lc`: ~900/s, ~5,300).
- In normal drains the fresh pod also refuses ~5,000–5,600 handshakes per step (`no_slot`), but at ~500 reconnects/s the SDK's pre-handshake retries absorb them within the SLO.
- `pods`: 8 Ready, 0 restarts. `processes`: no problem, the three loadgens exit 0.
