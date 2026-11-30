# Plan 6d3b: Tier 3 Node Loss and Drain Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The spec's Tier 3 node loss (R5S-O3, R5S-O2) and disruption budgets (R5S-O5) on the 6d3a kind cluster with the spare node, as two scenarios at 150k SDK clients (`TIER3_SCALE` 0.15): `nodeloss` (`docker pause` of a gateway node, then `docker unpause`) and `drain` (two gateway nodes drained at once, then the Logic node), each its own run (#156).

**Architecture:** Four tasks:
- **Tier 3 library** (Task 1): `t3_setup` (restart.sh's setup with `T3_SPARE=1`, the spare untainted once the six gateways are placed, the `cluster` check), `t3_population` (the SDK clients and the `online` check), `t3_report_logs`; readers: `t3_node_line` (Ready status, its `lastTransitionTime`, taint keys), `t3_nodeloss` (the chain's times from host rounds), `t3_buckets` and `t3_login_buckets` (Login histograms summed over gateways), `t3_goroutines` (per-pod growth), `t3_kick_targets`, `t3_available` (pods Ready and not deleting per round, the PDB's `disruptionsAllowed`); `t3_logic_kicks` also counts `timeout` and `refused` first attempts. Dev tests with fakes and the pinned kubectl.
- **`nodeloss`** (Task 2): ramp, 6,000 light victims, the mark, `docker pause` of gw-0's node, the spare pinned to its CPUs, Logic's goroutines each second, a kicker 2s in, a host round each second until the new gw-0 is Ready on the spare and every client is back; the checks; `docker unpause` and a recovery round each second.
- **`drain`** (Task 3): ramp, the samplers, the mark `drain-1`, `kubectl drain` of gw-0's and gw-1's nodes in the background, a host round each second (pods, IPVS, the PDB), the spare pinned to the first evicted pod's node, the mark `drain-2` once that pod's old uid is gone; then the Logic node's `--pod-selector=app=logic` drain with a 60s timeout; then the uncordon.
- **Host runs and record** (Task 4).

The checks of both scenarios sit in functions (`loss_checks`, `recovery_check`, `gateway_checks`, `logic_check`), so a dry run scores them on made-up results.

**Tech Stack:** bash, python3; the 6d1/6d3a pins (kind v0.33.0, kubectl v1.37.0, `kindest/node:v1.37.0`, `busybox:1.37.0`). No Go change, no new dependency.

**Spec:** `docs/superpowers/specs/2026-10-03-connection-session-core-design-rev6.md`: the SLO table's node-loss row (l.22) and the node-loss recovery target (l.30); *Disruption budgets* and *Node-loss recovery* (l.68–72); *Graceful drain* (l.235); the Kick deadline (l.249); the failure table's node-loss and node-upgrade rows (l.422, l.430); the recovery metric (l.456); *Tier 3 target* `local` (l.482–483); load test (b2) (l.539) and the Tier 3 node-loss and disruption-budget assertions (l.549–550). Nothing here changes the spec; two spec questions come up (see *Found while writing*).

Inputs: the roadmap's **#156** (6d3b's shape, decided 2026-11-29, followed here), #154, #155, #152, #153; Plans 6d1's, 6d2's and 6d3a's *Execution Notes* (host facts; 6d3a's "For 6d3b").

**Premises checked in the prototype:**
- **A frozen gateway takes TCP connects but answers nothing** (Task 2 Step 5, a `stack.sh` stack, SIGSTOP as a stand-in for the cgroup freezer: in both the kernel still completes handshakes and ACKs data): 120 light victims on 2 gateways; gw-1 frozen and taken out of loadgen's balancer (as IPVS does at NotReady); 2s later a kicker logs in the 120 victims again. Logic's first Kick attempts: 60 `ok` (gw-0's), **60 `timeout`, 0 `refused`** (gw-1's); 120 retries by 27s (RetrySpacing 10s, while the lease is live); every timed-out attempt took 0.512–1.024s (the histogram's buckets). The 150 SDK clients on gw-1 lost only `pong-timeout` (heartbeat 30s: detection 37.5–38.5s), all back, `lost_from_detection` p99 19.8s (the 0–20s storm wait). After SIGCONT gw-1 renews its lease with result `missing` (Logic recreates its key), shows 0 online, and logs nothing. The replay gave the same counts.
- **Pods turn NotReady with the node** (read in v1.37.0 `pkg/controller/nodelifecycle/node_lifecycle_controller.go`): on the transition from Ready, `MarkPodsNotReady` sets every pod on the node NotReady, so `gateway-client` (Ready pods only) drops the frozen pod and IPVS gives it weight 0, ~40–55s after the pause (50s grace period, 10s lease renewals, 5s monitor period). The headless `gateway` Service publishes NotReady addresses, so Logic's Kicks still dial the frozen pod's IP until the pod is deleted.
- **PodGC needs no grace period** (v1.37.0 `pkg/controller/podgc/gc_controller.go`, `gcTerminating`): a terminating pod on a not-Ready node with the `out-of-service` key is force-deleted in the next 20s round, whatever its `terminationGracePeriodSeconds` (90s).
- **`kubectl drain` v1.37.0** (`k8s.io/kubectl@v0.37.0`, `pkg/cmd/drain`, `pkg/drain`): `RunDrain` cordons first, also with `--pod-selector`; an eviction answered 429 (PDB) is tried again every 5s (`EvictErrorRetryDelay`) until `--timeout`, then the drain fails with "global timeout reached". The gateway pods have no `emptyDir`, so `--ignore-daemonsets` is enough.
- **kindnet tolerates every taint** (kind v0.33.0 `pkg/build/nodeimage/const_cni.go`: `tolerations: - operator: Exists`), so the `out-of-service` NoExecute taint does not evict it; kube-proxy's kubeadm DaemonSet tolerates all too (6d3a's final review). Both are recorded anyway.
- **When clients detect the loss** (`internal/sdk/pinger.go`, `internal/gateway/config.go`): the SDK pings every heartbeat from its login, without jitter; the gateway's default heartbeat is 150s. With a 75s ramp the first Pings come 150–225s after the ramp's start, so a pause right after the ramp and the victims (~85s in) is detected from ~75s after it, after IPVS has dropped the pod (choice 1).
- **Logic's Kicks to the frozen pod come from the kicker, not from the SDK relogins:** the lease (TTL 30s, renewed every 10s) is gone ~20–30s after the pause and the dead epoch is swept soon after, before the first relogin (~75s); a relogin then has no old session to kick. Hence the kicker (choice 2), as 6d2's.
- **The checks** on made-up results (Task 3 Step 4): a good run passes all 16 gated checks, a run with one fault per check fails each; 15 mutations caught (7 in the readers, 8 in the checks).

**Premises not checked (kind only; the host runs):**
- `docker pause` of a kind node freezes its kubelet, containerd and the pods' processes (cgroup v2, nested cgroups), while the node's network namespace keeps answering TCP; Ready=Unknown 40–55s later; `docker exec` into the unpaused node works and its image has `crictl`.
- The chain's timing: taint 120–130s after Unknown (nodeguard polls every 10s), the pod force-deleted ≤ 20s later, gw-0 Ready on the spare ≤ ~15s after that; the merge patch with `resourceVersion` on the real API (6d3a Review Focus 1).
- IPVS on `lc`: a client that detects the loss before the node is NotReady would be sent to the frozen pod (its active count is the lowest) and hang there until its 10s connect timeout, maybe several times; not observed, only inferred (choice 1 avoids it, `first_ping_s` and `lb_out_s` record it).
- The kicker's clients that IPVS sends to the frozen pod (~1/6, before Unknown) log in after ~50s, within their 10 attempts.
- After `docker unpause`: the kubelet ends the stale gw-0 (its pod is gone from the API) within 120s, maybe through the SIGTERM drain; nodeguard removes the taint ≤ 10s after Ready.
- Two parallel evictions under `maxUnavailable: 1`: the API server lets exactly one through (the PDB status update), the other gets 429.
- The first drained gateway lands on the spare (6d3a's `SMOKE_SPARE=1` run showed the same with a cordon), the second stays Pending until its node is uncordoned.

**Traps and how this plan handles them:**
- **The ramp and the pause:** the pause must come before the first Ping band, or the clients that detect early meet `lc`'s preference for the frozen pod (choice 1). `NODELOSS_RATE` lower than ~1,300/s stretches the ramp past that: the default is 2,000/s, and `first_ping_s` (pause to the population's first Ping) is in `nodeloss_detection`'s detail.
- **The spare and the deploy:** untainted only after `t3_deploy` placed the six gateways (`t3_setup`); untainted before, a gateway could land on the spare's shared CPUs.
- **A frozen node at the run's end:** `t2_on_exit` unpauses it before the cluster's teardown (registered after `t3_cluster_up`, so it runs first).
- **Rounds without evidence:** a round whose kubectl failed has no POD lines and does not count as "pod gone" (`t3_nodeloss`) or as 0 pods up (`t3_available`); a round without the client Service's ip_vs does not count as "out of IPVS". A failed `docker exec` writes no `STALE` line.
- **The drain's marks:** `drain-2` is taken when the first evicted pod's old uid is gone, which is before its new pod can be Ready, so before the PDB can let the second eviction through; clients of the first pod still away stay in `drain-1` (a mark takes only online clients).
- **The Logic drain cordons the Logic node**, which carries the NodePort and the probes: a cordon changes neither; the uncordon follows.
- **6d1's host facts:** busybox `wget` only; compound checks as `$(A && B && echo true || echo false)` (the `t2_bool` lint covers both scripts); images only through `t3_build`/`t3_cluster_up`.

**Implementation choices this plan makes (proposed, to be decided by the user before execution, as #157):**
1. **The pause comes right after the ramp and the victims**, before the population's first Ping (heartbeat 150s, ramp ~75s): every client detects the loss ~75–160s after the pause, after the node is NotReady (~40–55s) and IPVS has dropped the pod. `first_ping_s` and `lb_out_s` are recorded beside `nodeloss_detection`. *Alt:* pause at any moment of the Ping cycle: clients that detect before NotReady are sent back to the frozen pod by `lc` (the least loaded), hang 10s per attempt until NotReady, and the 30s SLO very likely fails (a finding about the local LB, not the design); or the gateways at a 30s heartbeat (as Tier 2's b2): every detection then comes before NotReady.
2. **Kicks by a kicker:** 6,000 light victims log in after the ramp; 2s after the pause a second light instance logs all of them in again from new devices, so Logic kicks ~1,000 sessions on the frozen pod while its lease is live. Gates (as b2's): the five survivors' Login p99 after the pause ≤ 2× their p99 before it; each Logic pod's goroutines grow ≤ 64 × its Kick targets + 100 from the pause until every client is back (the Kicker starts up to 64 workers a target, and the kicker's victims sit on all 6 gateways, so ~6 targets and ~484 a pod; the targets are counted from the pod's `goim_logic_kick_queue_depth` at 20s, while all targets are alive; a target's series is deleted when its workers retire ~60s after its last Kick); first-attempt timeouts grew and refusals did not; the kicker ends fully online. *Alt:* rely on the SDK relogins (they come after the lease is gone, so no Kick reaches the frozen pod and the Kick gates test nothing).
3. **The Kubernetes chain is counted from the Ready condition's `lastTransitionTime`** (#156.1, 6d3a's finding): the taint not before 120s after it; the old pod gone and the new gw-0 Ready on the spare within **120s + 60s** (nodeguard's 10s poll, PodGC's 20s, the gateway's start, slack: the spec's 3 min); the pause-to-Unknown time recorded. *Alt:* a 30s margin (tight against the 10s + 20s rounds), or count from the pause (~+50s).
4. **Recovery bounds:** the taint gone within 30s of Ready again (#156.2); no gateway container running on the node within 120s of the unpause (the kubelet may give the stale pod its 85s drain); the node's kube-system pods (name, uid, restarts) and the stale gateway's last 40 log lines recorded. *Alt:* only "gone" within the 180s recovery wait.
5. **The drain:** gw-0's and gw-1's nodes; marks `drain-1` before the drains and `drain-2` when the first pod's old uid is gone (above); per mark the 6d2 checks (Reconnect only, 99% back within 30s of the loss, backoff < 1%, cap). `drain_pdb` is gated on the pods each second: at least 5 gateways Ready and not deleting; the PDB's `disruptionsAllowed` range is recorded. `drain_order`: the second deletion at or after the first pod's new uid is Ready, and that pod on the spare. *Alt:* a mark when the second deletion is seen (misses its first Reconnect batch); the PDB's own status as the gate (it lags the pods).
6. **The second drained gateway stays Pending** (one spare, both drained nodes cordoned) until the uncordon: the Logic node and the second pod's node first, that pod Ready there within 120s, then the first pod's node; gate `uncordon`: 6 gateways Ready, the second on its own node, no node cordoned. *Alt:* everything at once (the second pod may land on the first's node, whose core the spare now shares).
7. **The Logic drain** runs for 60s (`--timeout=60s`, ~12 refused evictions); gate: the drain fails naming the disruption budget, both Logic pods Ready in every round, the same two uids, none deleting. *Alt:* 30s or 120s.
8. **Shared helpers** `t3_setup`, `t3_population`, `t3_report_logs` in `lib.sh` for the two new scripts; `restart.sh` and `smoke.sh` keep their own setup. *Alt:* copy the setup into each new script (~30 lines each).
9. **Host runs:** `nodeloss` then `drain`, each once, ~15 and ~13 minutes.

**Found while writing (for the user; none contradicts #154 or #156):**
- The node-loss SLO depends on the local LB as much as on the design: before the node is NotReady, IPVS `lc` would send nearly every reconnect to the frozen pod, whose connection count drops as its clients leave. A cloud NLB's health checks (and its flow hash) behave differently; `not_covered` lists "a cloud LB's health checks on a frozen target". A spec question: name in l.22 how fast the LB must drop a silent node.
- The SDK relogins after a node loss never kick the lost pod at the default heartbeat (the lease and the sweep end first); #156.1's "each times out after ~1s" is exercised by the kicker.
- The woken stale gateway renews its old epoch's lease (result `missing`, the key recreated) until the kubelet ends it. Race 4 says this is harmless (another epoch); the stale log and Logic's lease state are recorded.
- The drain's second gateway is Pending until the uncordon; with one spare a node upgrade of two gateway nodes takes N−1 for the second node's whole upgrade. The spec's "a further eviction waits until it is Ready again" holds for the first one only when a spare node exists; a spec note.

**Branch:** `feat/plan6d3b` (from `main` after 6d3a's merge; #156 is `2fb4573`). Execute from this plan's commit or later.

**Size:** 4 tasks; +206/−6 `lib.sh`, +68/−3 `lib_test.sh` (Task 1); +179 `nodeloss.sh` (Task 2); +172 `drain.sh` (Task 3). The prototype `proto-6d3b` (`49856a7`, `23c3722`, `6ed8d02` on `2fb4573`) ran every dev step; its diff is the patch below, one line of context. On the dev machine (2 cores, 2GB, no Docker): `go vet ./...` and `make test` (race) green; `make test-scripts` green (750 ok, exit 0; 739 before); `scripts/tier3/lib_test.sh` 91 ok (80 before); 15 mutations caught; the checks' dry run as expected; the frozen-gateway mechanics as in the premises; the dev guard refuses both scenarios (exit 2). **Replayed 2026-11-29** in a fresh worktree from `feat/plan6d3b` at this plan's first commit (`85f7856`): Tasks 1–3 as written give `proto-6d3b`'s tree (`git diff proto-6d3b -- scripts` empty); the failing step (12 failures, 79 ok), the 15 mutations, the checks' dry run, the dev guards and the frozen-gateway mechanics gave the same results (`lost_from_detection` p99 19.6s against 19.8s); `go vet` and `make test-scripts` green there. Everything in kind is unverified until the user's host runs (Task 4).

## Global Constraints

- The dev machine never runs kind or Docker; `make test`, `go vet ./...`, `make test-scripts` stay green there.
- No change to the gateway, Logic or nodeguard code, the wire, Lua, the manifests, `stack.sh`, `loadgen.sh`, `restart.sh`, `smoke.sh`.
- Both scenarios at their defaults: `TIER3_SCALE` 0.15 (150,000 SDK clients, cap 37,500), ramp 2,000/s, `T3_SPARE=1`; nodeguard's threshold 2m and the gateway's heartbeat 150s as deployed.
- Spec values: 99% back within 30s of detection (node loss) or of the loss (drain); fewer than 1% reach backoff; detection within one heartbeat plus the Pong timeout (+5s slack, as b2); replacement within ~3 min of NotReady; one gateway unavailable at most; Logic never below `minReplicas` (2).
- result.json: `"tier": 3`, `"target": "local"`, `"scale"`, `not_covered` (the spec's three local gaps, the other scenarios, a cloud LB's health checks, HPA scaling).

## Review Focus

1. **Choice 1's timing:** if `nodeloss_detection`'s detail shows `lb_out_s` after the earliest detection (`detection.max_ms` is the latest; `first_ping_s` + 10 is the earliest), the SLO was measured against `lc`'s pull toward the frozen pod.
2. **The chain's clock:** `unknown_s` comes from the API's `lastTransitionTime` (whole seconds), the rest from host rounds (once a second); kind's API server and the host share the kernel clock.
3. **`t3_available`'s uid count** is used only for Logic (2 expected); for the gateways the minimum per round is the gate.
4. **The stale container check** counts running containers named `gateway` on the lost node; the new gw-0 runs on the spare, so any running one there is the stale one.

1 and 2 are read in Task 4; 3 and 4 are pinned by Task 1's tests and Task 2's code.

## File Structure

- `scripts/tier3/lib.sh`, `scripts/tier3/lib_test.sh` (Task 1).
- `scripts/tier3/nodeloss.sh` (new, Task 2).
- `scripts/tier3/drain.sh` (new, Task 3).
- This plan's *Execution Notes*, the roadmap's Plan 6 row and #157's outcome (Task 4).

Every task saves the patch at the end of Task 1 once, to a file `PATCH` in the session scratchpad (`S` is the scratchpad), and applies its part with `git apply --include`. Two helpers, defined here, are used in Tasks 1 and 3 (`S` set first): `mut FILE OLD NEW NAME lib|dry` replaces one exact string, then prints NAME and the failing test names (`lib`: `scripts/tier3/lib_test.sh`) or the bad run's passing checks (`dry`: `$S/checks_dry.sh`, Task 3 Step 4), and restores FILE. Save as `$S/mut.sh` and `. $S/mut.sh` in the shell that runs the mutations:
```bash
mut() { cp "$1" "$S/m.bak"; python3 -c 'import sys; p, o, n = sys.argv[1:]; s = open(p).read(); assert s.count(o) == 1, o; open(p, "w").write(s.replace(o, n))' "$1" "$2" "$3" &&
  case $5 in
    lib) echo "$4: $(scripts/tier3/lib_test.sh 2>&1 | grep '^FAIL' | cut -d: -f1 | sed 's/^FAIL //' | paste -sd';' -)" ;;
    dry) echo "$4: $(bash "$S/checks_dry.sh" 2>&1 | tail -n 1 | tr ' ' '\n' | paste -d' ' - - | grep ' true$' | cut -d' ' -f1 | paste -sd';' -)" ;;
  esac; cp "$S/m.bak" "$1"; }
```

---

### Task 1: The Tier 3 helpers

**Files:**
- Modify: `scripts/tier3/lib.sh` (`t3_logic_kicks`; new section *Node loss and drain: the scenarios*)
- Test: `scripts/tier3/lib_test.sh`

**Interfaces:**
- Produces: `t3_setup CLIENTS` (sets `T3_LOGIC_NODE`, `T3_LOGIC_IPS`; check `cluster`), `t3_population CLIENTS RATE PREFIX` (sets `T3_RAMP_T0`; check `online`), `t3_report_logs FILE...`, `t3_node_line NODE`, `t3_nodeloss ROUNDS POD LB PAUSE [UNPAUSE]` (`unknown_s`, `taint_s`, `gone_s`, `ready_s`, `lb_out_s`, `back_s`, `untaint_s`, `stale_gone_s`), `t3_buckets METRIC`, `t3_login_buckets POD...`, `t3_goroutines FILE` (`first`, `max`, `growth`, `samples`), `t3_available ROUNDS` (`rounds`, `min`, `at`, `uids`, `deleting`, `allowed`); `t3_logic_kicks` gains `timeout` and `refused` (restart.sh reads only `first`, `ok`, `dropped`).
- Consumed by: Tasks 2 and 3.

- [x] **Step 1: The tests**

Save the patch (end of this task) as `$S/PATCH`. From the repository root: `git apply --include=scripts/tier3/lib_test.sh $S/PATCH`.

- [x] **Step 2: Run them to see them fail**

Run: `make k8s-tools && scripts/tier3/lib_test.sh`
Expected: exit 1, `12 failure(s)`, 79 ok: `logic kicks: summed` (no `timeout`, `refused`), and `command not found` for the two `login buckets:`, the `node line:`, the three `nodeloss:`, the two `buckets:`, the two `goroutines:` and the `available:` lines.

- [x] **Step 3: The code**

`git apply --include=scripts/tier3/lib.sh $S/PATCH`; `bash -n scripts/tier3/lib.sh`.

- [ ] **Step 4: Run them to see them pass, and seven mutations**

`scripts/tier3/lib_test.sh`: 91 ok, `0 failure(s)`. Then (`. $S/mut.sh`):
```bash
L=scripts/tier3/lib.sh
mut $L 'lost = r["node"]["ltt"] if r else None' 'lost = r["t"] if r else None' ltt lib
mut $L 'first(lambda r: r["pods"] and (r["pod"] is None' 'first(lambda r: (r["pod"] is None' gone lib
mut $L 'r["ipvs"] is not None and r["ipvs"].get' 'r["ipvs"] is None or r["ipvs"].get' lb lib
mut $L 'cur["up"] += f[4] == "true" and f[5] == ""' 'cur["up"] += f[4] == "true"' up lib
mut $L 'first.setdefault(f[0], int(f[1]))' 'first[f[0]] = int(f[1])' first lib
mut $L 'result="timeout"'"'"')' 'result="ok"'"'"')' timeout lib
mut $L '      s[le] += $NF }
    END { if (!n) { print "null"; exit }
          out = ""
          for (i = 1; i <= n; i++) out = out (i > 1 ? ", " : "") "\"" order[i] "\": " sprintf("%.0f", s[order[i]])
          print "{" out "}" }'"'"'
}

# t3_login_buckets' '      s[le] = $NF }
    END { if (!n) { print "null"; exit }
          out = ""
          for (i = 1; i <= n; i++) out = out (i > 1 ? ", " : "") "\"" order[i] "\": " sprintf("%.0f", s[order[i]])
          print "{" out "}" }'"'"'
}

# t3_login_buckets' sum lib
git status --short scripts
```
Expected: `ltt: nodeloss;nodeloss`, `gone: nodeloss;nodeloss`, `lb: nodeloss;nodeloss;nodeloss`, `up: available`, `first: goroutines`, `timeout: logic kicks`, `sum: login buckets;buckets`. `git status` shows `lib.sh` and `lib_test.sh` modified.

- [ ] **Step 5: Commit**

`git add scripts/tier3/lib.sh scripts/tier3/lib_test.sh`, commit `feat(tier3): add the node loss and drain helpers`, `Refs: #154, #156, Plan 6d3b`. `git diff proto-6d3b -- scripts/tier3/lib.sh scripts/tier3/lib_test.sh` is empty.

**The patch (Tasks 1–3):**

````diff
diff --git a/scripts/tier3/drain.sh b/scripts/tier3/drain.sh
new file mode 100755
index 0000000..004571b
--- /dev/null
+++ b/scripts/tier3/drain.sh
@@ -0,0 +1,172 @@
+#!/usr/bin/env bash
+# Tier 3 TARGET=local: drain (Plan 6d3b, #154, #156), the spec's disruption
+# budgets (R5S-O5) under 1M x TIER3_SCALE SDK clients, on the kind cluster
+# with the spare node (untainted at the start):
+#   gateways  kubectl drain of gw-0's and gw-1's nodes, started together.
+#             The PDB (maxUnavailable 1) lets one eviction through; the
+#             other drain's evictions get 429 and retry every 5s. The first
+#             pod drains over 60s and comes back on the spare (pinned to its
+#             old node's CPUs once its eviction is seen); only then may the
+#             second go. The second has nowhere to go (one spare, both
+#             drained nodes cordoned) and stays Pending until the uncordon.
+#             loadgen marks every client before the drains (drain-1) and once
+#             the first pod is gone (drain-2): one SLO per eviction.
+#   Logic     kubectl drain --pod-selector=app=logic of the Logic node with a
+#             60s timeout: the PDB (minAvailable 2 = replicas) refuses every
+#             eviction, so the drain cannot finish (#154.3). Only Logic pods:
+#             the probe pods there belong to no controller (#156.3).
+#   uncordon  the Logic node and the second pod's node (it comes back
+#             there), then the first pod's node.
+#
+# Usage (on the Tier 2 host, from the repo root), after the one-time
+#   sudo scripts/tier2/host-setup.sh, with the desktop apps closed:
+#   GOIM_TEST_TIER=3 make test-tier3 SCENARIO=drain TARGET=local
+#   Results: tier3-results/drain-<timestamp>/, plus ONE file to send back:
+#   tier3-results/drain-<timestamp>.report.txt
+#   Exit code: 0 if every check passes, 1 if any check fails, 2 if the host is refused.
+#   About 13 minutes (setup ~6, ramp ~2, gateway drains ~3, Logic ~1, uncordon ~1).
+#
+# Settings: DRAIN_CLIENTS (default 1M x TIER3_SCALE), DRAIN_RATE (2000/s).
+#
+# Checks: cluster, online;
+#   drained         both gateway drains exit 0
+#   drain_pdb       in every round (once a second) at least 5 gateways Ready
+#                   and not deleting
+#   drain_order     two evictions; the second after the first pod was Ready
+#                   again, on the spare
+#   drain_cap       no gateway above the cap in any sample
+#   drain_reconnect clients lost their connections by Reconnect only
+#   drain_slo       per eviction, 99% of the clients that lost a connection
+#                   log in again within 30s of the loss
+#   drain_backoff   fewer than 1% of the clients reach backoff
+#   logic_drain     the drain fails (timeout, the budget named); 2 Logic pods
+#                   Ready in every round, the same two, none deleting
+#   uncordon        6 gateways Ready, the second on its own node, no node
+#                   cordoned
+#   pods, processes no pod restarted (9 Ready); Redis and loadgen ended well
+set -uo pipefail
+
+. "$(dirname "$0")/../tier2/lib.sh"
+. "$(dirname "$0")/../stack.sh"
+. "$(dirname "$0")/../loadgen.sh"
+. "$(dirname "$0")/lib.sh"
+t3_init drain
+t2_require_host_setup
+t2_mem_budget 16
+t2_nofile 1048576
+STACK_REDIS_SERVER=$PWD/.cache/redis/bin/redis-server
+CLIENTS=${DRAIN_CLIENTS:-$(awk -v s="$T3_SCALE" 'BEGIN { printf "%d\n", 1000000 * s + 0.5 }')}
+RATE=${DRAIN_RATE:-2000}
+DRAIN_TIMEOUT=400 LOGIC_TIMEOUT=60 SETTLE=5
+t2_not_covered "rolling restart (Plan 6d2) and node loss (scenario nodeloss)" \
+  "HPA scaling (kind has no metrics-server; Logic stays at minReplicas)"
+t2_field settings "{\"clients\": $CLIENTS, \"rate\": $RATE, \"logic_timeout_s\": $LOGIC_TIMEOUT, \"cap\": $T3_CAP}"
+t2_report_extra() { t3_report_logs "$T2_OUT"/*.log "$T2_OUT"/*.err; }
+
+# gateway_checks: from RCA and RCB (the drains' exits), AV (t3_available),
+# STEPS (t3_steps), FIRST_ON (the first pod's node after), SPARE, SLOS
+# (per mark), DIFF (loadgen before and after).
+gateway_checks() {
+  t2_check drained "$([ "$RCA" = 0 ] && [ "$RCB" = 0 ] && echo true || echo false)" "\"exits\": [$RCA, $RCB]"
+  t2_check drain_pdb "$(lg_true - 'd["rounds"] >= 60 and d["min"] >= 5' <<<"$AV")" "\"gateways\": $AV"
+  t2_check drain_order "$([ "$(lg_true - 'len(d["steps"]) == 2 and d["steps"][0]["ready_s"] is not None and d["steps"][1]["t_s"] >= d["steps"][0]["t_s"] + d["steps"][0]["ready_s"]' <<<"$STEPS")" = true ] &&
+    [ "$FIRST_ON" = "$SPARE" ] && echo true || echo false)" \
+    "\"steps\": $(lg_py - '[{k: s[k] for k in ("pod", "t_s", "drain_s", "ready_s", "lb_out_s")} for s in d["steps"]]' <<<"$STEPS"), \"first_on\": $(t2_json_str "$FIRST_ON")"
+  t2_check drain_cap "$(lg_true - "max(d['max_open'].values()) <= $T3_CAP" <<<"$STEPS")" "\"max_open\": $(lg_py - 'd["max_open"]' <<<"$STEPS")"
+  t2_check drain_reconnect "$(lg_true - "d['after']['lost'].get('reconnect', 0) > d['before']['lost'].get('reconnect', 0) and all(v == d['before']['lost'].get(k, 0) for k, v in d['after']['lost'].items() if k != 'reconnect')" <<<"$DIFF")" "\"loadgen\": $DIFF"
+  t2_check drain_slo "$(lg_true - 'len(d) == 2 and all(s["lost"] > 0 and 0 <= s["lost_from_detection"]["p99_ms"] <= 30000 for s in d.values())' <<<"$SLOS")" "\"marks\": $SLOS"
+  t2_check drain_backoff "$(lg_true - "d['after']['backoff_clients'] - d['before']['backoff_clients'] < 0.01 * $CLIENTS" <<<"$DIFF")" "\"loadgen\": $DIFF"
+}
+
+# logic_check: from RCL (the drain's exit), LOGIC_LOG, LA (t3_available).
+logic_check() {
+  t2_check logic_drain "$([ "$RCL" != 0 ] && grep -q 'disruption budget' <<<"$LOGIC_LOG" &&
+    [ "$(lg_true - 'd["rounds"] >= 10 and d["min"] == 2 and d["uids"] == 2 and d["deleting"] == 0' <<<"$LA")" = true ] && echo true || echo false)" \
+    "\"exit\": $RCL, \"logic\": $LA, \"drain_log\": $(t2_json_str "$(tail -n 4 <<<"$LOGIC_LOG")")"
+}
+
+t3_setup "$CLIENTS"
+SPARE=$(t3_spare)
+pa=gw-0 pb=gw-1
+na=$(kubectl -n im get pod $pa -o jsonpath='{.spec.nodeName}') nb=$(kubectl -n im get pod $pb -o jsonpath='{.spec.nodeName}')
+t2_on_exit 'lg_stop_all'
+t2_on_exit 't3_sample_stop'
+t3_population "$CLIENTS" "$RATE" t3dr
+
+# The gateway drains: both at once; a round a second (pods, IPVS, the PDB)
+# until both exit. The first deleting pod names the spare's CPUs; drain-2
+# once its old uid is gone.
+host=$T2_OUT/drain-host.txt met=$T2_OUT/drain-metrics.txt
+before=$(lg_get /stats '{"lost": d["lost"], "backoff_clients": d["backoff_clients"]}')
+t3_sample_start "$met" $((DRAIN_TIMEOUT + 300))
+t3_sample_wait "$met" 30 || { t2_check drained false "\"error\": \"sampler not up\""; exit 1; }
+lg_post "/mark?gateway=lb&mark=drain-1" >/dev/null || exit 1
+kubectl drain "$na" --ignore-daemonsets --timeout=${DRAIN_TIMEOUT}s >"$T2_OUT/drain-a.log" 2>&1 &
+da=$!
+kubectl drain "$nb" --ignore-daemonsets --timeout=${DRAIN_TIMEOUT}s >"$T2_OUT/drain-b.log" 2>&1 &
+db=$!
+first="" marked=false t0=$SECONDS
+while :; do
+  r=$({ t3_host_sample "$T3_LOGIC_NODE"; kubectl -n im get pdb gateway -o jsonpath='PDB|{.status.currentHealthy}|{.status.disruptionsAllowed}{"\n"}'; } 2>>"$host.err")
+  echo "$r" >>"$host"
+  if [ -z "$first" ]; then
+    first=$(grep -m 1 -E "^POD\|($pa|$pb)\|[^|]*\|[^|]*\|[^|]*\|.+$" <<<"$r" | cut -d'|' -f2,3)
+    [ -n "$first" ] && { [ "${first%|*}" = "$pa" ] && n=$na || n=$nb; t3_spare_pin "$n" >>"$host.err" 2>&1; }
+  fi
+  if [ -n "$first" ] && [ "$marked" = false ] && grep -q '^POD|' <<<"$r" && ! grep -q "^POD|$first|" <<<"$r"; then
+    lg_post "/mark?gateway=lb&mark=drain-2" >/dev/null && marked=true
+  fi
+  kill -0 "$da" 2>/dev/null || kill -0 "$db" 2>/dev/null || break
+  [ $((SECONDS - t0)) -lt $((DRAIN_TIMEOUT + 10)) ] || break
+  sleep 1
+done
+wait "$da"; RCA=$?
+wait "$db"; RCB=$?
+lg_wait "d[\"online\"] >= $CLIENTS" 180
+sleep 3
+t3_sample_stop
+fpod=${first%|*}
+[ "$fpod" = "$pa" ] && fnode=$na spod=$pb snode=$nb || fnode=$nb spod=$pa snode=$na
+FIRST_ON=$(kubectl -n im get pod "$fpod" -o jsonpath='{.spec.nodeName}' 2>/dev/null)
+AV=$(t3_available "$host")
+STEPS=$(t3_steps "$host" "$met" "$T3_LB" "$SETTLE")
+STEPS=${STEPS:-null}
+DIFF="{\"before\": $before, \"after\": $(lg_get /stats '{"lost": d["lost"], "backoff_clients": d["backoff_clients"]}')}"
+SLOS="{$(for m in drain-1 drain-2; do printf '"%s": %s,' $m "$(lg_get "/slo?mark=$m&within=30s" '{k: d[k] for k in ("population", "lost", "back", "reassigned", "lost_from_detection")}')"; done | sed 's/,$//')}"
+gateway_checks
+t2_field drain_steps "$STEPS"
+
+# The Logic node: its Logic pods only, a round a second while the drain runs.
+lh=$T2_OUT/logic-host.txt
+kubectl drain "$T3_LOGIC_NODE" --pod-selector=app=logic --timeout=${LOGIC_TIMEOUT}s >"$T2_OUT/drain-logic.log" 2>&1 &
+dl=$!
+while kill -0 "$dl" 2>/dev/null; do
+  { echo "T $(date +%s)"; kubectl -n im get pods -l app=logic -o jsonpath='{range .items[*]}POD|{.metadata.name}|{.metadata.uid}|{.status.podIP}|{.status.containerStatuses[0].ready}|{.metadata.deletionTimestamp}{"\n"}{end}'; } >>"$lh" 2>>"$lh.err"
+  sleep 1
+done
+wait "$dl"; RCL=$?
+LOGIC_LOG=$(cat "$T2_OUT/drain-logic.log")
+LA=$(t3_available "$lh")
+logic_check
+
+# Uncordon: the Logic node and the second pod's node, the second pod back
+# there, then the first pod's node.
+kubectl uncordon "$T3_LOGIC_NODE" "$snode" >"$T2_OUT/uncordon.log" 2>&1
+for _ in $(seq 120); do
+  [ "$(kubectl -n im get pod "$spod" -o jsonpath='{.spec.nodeName} {.status.containerStatuses[0].ready}' 2>/dev/null)" = "$snode true" ] && break
+  sleep 1
+done
+kubectl uncordon "$fnode" >>"$T2_OUT/uncordon.log" 2>&1
+gws=$(kubectl -n im get pods -l app=gateway -o jsonpath='{range .items[*]}{.metadata.name} {.spec.nodeName} {.status.containerStatuses[0].ready}{"\n"}{end}')
+cordoned=$(kubectl get nodes --field-selector spec.unschedulable=true -o name)
+t2_check uncordon "$([ "$(grep -c ' true$' <<<"$gws")" = 6 ] && grep -q "^$spod $snode true$" <<<"$gws" && [ -z "$cordoned" ] && echo true || echo false)" \
+  "\"gateways\": $(t2_json_str "$gws"), \"cordoned\": $(t2_json_str "$cordoned")"
+
+lg_stop_all
+after=$(kubectl -n im get pods -o jsonpath='{range .items[*]}{.metadata.name} {.status.containerStatuses[0].ready} {.status.containerStatuses[0].restartCount}{"\n"}{end}')
+t2_check pods "$(t2_bool [ "$(awk '$2 == "true" && $3 == 0' <<<"$after" | wc -l)" = 9 ])" "\"pods\": $(t2_json_str "$after")"
+stack_down
+problems=$(stack_health)
+t2_check processes "$([ -z "$problems" ] && [ "${LG_STATUSES[main]:-1}" = 0 ] && echo true || echo false)" \
+  "\"problems\": $(t2_json_str "$problems"), \"loadgen_exit\": $(t2_json_str "${LG_STATUSES[*]}")"
+t2_finish
diff --git a/scripts/tier3/lib.sh b/scripts/tier3/lib.sh
index 2595cd6..f8e5d8f 100644
--- a/scripts/tier3/lib.sh
+++ b/scripts/tier3/lib.sh
@@ -517,6 +517,6 @@ print(json.dumps(d or None))'
 # t3_logic_kicks IP...: Kick first attempts over the Logic pods at IP...:
-# {"first": all, "ok": succeeded, "dropped": dropped by a full queue};
-# null if a pod does not answer.
+# {"first": all, "ok": succeeded, "dropped": dropped by a full queue,
+# "timeout", "refused" (failed so)}; null if a pod does not answer.
 t3_logic_kicks() {
-  local ip body first=0 ok=0 dropped=0 v w d
+  local ip body first=0 ok=0 dropped=0 timeout=0 refused=0 v w d x y
   for ip in "$@"; do
@@ -526,5 +526,8 @@ t3_logic_kicks() {
     d=$(stack_metric_in "$body" goim_logic_kick_dropped_total 'attempt="first"')
+    x=$(stack_metric_in "$body" goim_logic_kick_attempts_total 'attempt="first",result="timeout"')
+    y=$(stack_metric_in "$body" goim_logic_kick_attempts_total 'attempt="first",result="refused"')
     first=$((first + ${v/null/0})) ok=$((ok + ${w/null/0})) dropped=$((dropped + ${d/null/0}))
+    timeout=$((timeout + ${x/null/0})) refused=$((refused + ${y/null/0}))
   done
-  echo "{\"first\": $first, \"ok\": $ok, \"dropped\": $dropped}"
+  echo "{\"first\": $first, \"ok\": $ok, \"dropped\": $dropped, \"timeout\": $timeout, \"refused\": $refused}"
 }
@@ -568 +571,202 @@ t3_spare_pin() {
 }
+
+# ---- Node loss and drain: the scenarios (Plan 6d3b, #156) ----
+
+# t3_setup CLIENTS: restart.sh's setup with the spare node (T3_SPARE=1),
+# untainted once the six gateways are placed, then the cluster check
+# (IPVS lc, 6 servers); a failed step or check stops the run. Sets
+# T3_LOGIC_NODE and T3_LOGIC_IPS.
+t3_setup() {
+  local t=$SECONDS v cl
+  T3_SPARE=1
+  make redis-server >"$T2_OUT/redis-build.log" 2>&1 || t3_stop "make redis-server" "$T2_OUT/redis-build.log"
+  t3_build >"$T2_OUT/build.log" 2>&1 || t3_stop "build" "$T2_OUT/build.log"
+  t2_duration build $((SECONDS - t))
+  t=$SECONDS
+  t3_cluster_up >"$T2_OUT/cluster.log" 2>&1 || t3_stop "kind cluster" "$T2_OUT/cluster.log"
+  t2_duration cluster $((SECONDS - t))
+  t=$SECONDS
+  t3_redis_up >"$T2_OUT/redis.log" 2>&1 || t3_stop "Redis Cluster" "$T2_OUT/redis.log"
+  t3_deploy >"$T2_OUT/deploy.log" 2>&1 || t3_stop "deploy" "$T2_OUT/deploy.log"
+  t2_duration deploy $((SECONDS - t))
+  t3_spare_untaint >>"$T2_OUT/deploy.log" 2>&1 || t3_stop "spare untaint" "$T2_OUT/deploy.log"
+  t3_probes >"$T2_OUT/probes.log" 2>&1 || t3_stop "probe pods" "$T2_OUT/probes.log"
+  t3_sources $((($1 + 4999) / 5000)) >"$T2_OUT/sources.log" 2>&1 || t3_stop "goim-srcaddr" "$T2_OUT/sources.log"
+  T3_LOGIC_NODE=$(kubectl get nodes -l goim.io/role=logic -o jsonpath='{.items[0].metadata.name}')
+  read -ra T3_LOGIC_IPS <<<"$(kubectl -n im get pods -l app=logic -o jsonpath='{.items[*].status.podIP}')"
+  [ "${#T3_LOGIC_IPS[@]}" = 2 ] || t3_stop "Logic pods: ${#T3_LOGIC_IPS[@]}, want 2" "$T2_OUT/deploy.log"
+  docker exec "$T3_LOGIC_NODE" cat /proc/net/ip_vs >"$T2_OUT/ip_vs-start.txt" 2>&1
+  v=$(t3_ipvs "$T2_OUT/ip_vs-start.txt" "$T3_LB")
+  cl=$(lg_true - 'd is not None and d["scheduler"] == "lc" and d["servers"] == 6' <<<"$v")
+  t2_check cluster "$cl" "\"service\": $v"
+  [ "$cl" = true ] || exit 1
+}
+
+# t3_population CLIENTS RATE PREFIX: the SDK clients (loadgen main) and the
+# online check; the run stops unless all log in. Sets T3_RAMP_T0 (unix s).
+t3_population() {
+  local rc
+  T3_RAMP_T0=$(date +%s)
+  lg_start main -mode sdk -clients "$1" -rate "$2" -uid-prefix "$3" -source-cidr "$T3_SOURCE_CIDR"
+  lg_wait_online "$1" $(($1 / $2 + 180)); rc=$?
+  t2_check online "$(t2_bool [ "$rc" = 0 ])" "\"stats\": $(lg_get /stats '{k: d[k] for k in ("online", "logins", "failed", "lost", "backoff_clients", "login_latency")}')"
+  [ "$rc" = 0 ] || exit 1
+}
+
+# t3_report_logs FILE...: the report's tail: the stopped step's log, each
+# non-empty FILE, the pods' logs (last 30 lines each), the events.
+t3_report_logs() {
+  local f
+  [ -n "${T3_STOP_LOG:-}" ] && { t2_section "stopped: $T3_STOP_WHAT failed, $(basename "$T3_STOP_LOG") (last 30 lines)"; tail -n 30 "$T3_STOP_LOG"; }
+  for f in "$@" "$STACK_DIR"/logs/*.log "$STACK_DIR"/logs/k8s/*.log; do
+    [ -s "$f" ] || continue
+    t2_section "$(basename "$f") (last 30 lines)"
+    tail -n 30 "$f"
+  done
+  [ -f "$STACK_DIR/logs/k8s/events.txt" ] && { t2_section "events (last 40)"; tail -n 40 "$STACK_DIR/logs/k8s/events.txt"; }
+}
+
+# t3_node_line NODE: "NODE|<Ready status>|<its lastTransitionTime>|<taint keys>".
+t3_node_line() {
+  kubectl get node "$1" -o jsonpath='NODE|{.status.conditions[?(@.type=="Ready")].status}|{.status.conditions[?(@.type=="Ready")].lastTransitionTime}|{.spec.taints[*].key}{"\n"}'
+}
+
+# t3_nodeloss ROUNDS POD LB PAUSE [UNPAUSE]: a node loss from rounds of
+# "T <unix s>", t3_host_sample's POD lines and ip_vs (LB the client
+# Service), t3_node_line's NODE line, and after the unpause
+# "STALE|<gateway containers running on the node>". In seconds, null when
+# not seen: unknown_s (PAUSE to the Ready condition's transition, read in
+# the first round where it is not True), taint_s (that transition to the
+# first round with the out-of-service taint), gone_s and ready_s (the
+# transition to the first round without POD's first uid, and with a new
+# uid Ready), lb_out_s (PAUSE to the first round where IPVS gives the old
+# address no weight); after UNPAUSE: back_s (UNPAUSE to the transition back
+# to True), untaint_s (that transition to the first round after it without
+# the taint), stale_gone_s (UNPAUSE to the first STALE|0).
+t3_nodeloss() {
+  python3 - "$@" <<'PY'
+import calendar, json, socket, struct, sys, time
+path, pod, lb, pause = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
+unpause = int(sys.argv[5]) if len(sys.argv) > 5 else None
+ip, port = lb.rsplit(":", 1)
+want = "%08X:%04X" % (struct.unpack("!I", socket.inet_aton(ip))[0], int(port))
+def ts(s):
+    try:
+        return calendar.timegm(time.strptime(s, "%Y-%m-%dT%H:%M:%SZ"))
+    except ValueError:
+        return None
+rounds, cur, insvc = [], None, False
+for line in open(path):
+    w, f = line.split(), line.rstrip("\n").split("|")
+    if len(w) == 2 and w[0] == "T":
+        cur, insvc = {"t": int(w[1]), "pods": False, "pod": None, "node": None, "stale": None, "ipvs": None}, False
+        rounds.append(cur)
+    elif cur is None or not w:
+        continue
+    elif f[0] == "POD" and len(f) >= 6:
+        cur["pods"] = True
+        if f[1] == pod:
+            cur["pod"] = {"uid": f[2], "ip": f[3], "ready": f[4] == "true"}
+    elif f[0] == "NODE" and len(f) >= 4:
+        cur["node"] = {"ready": f[1], "ltt": ts(f[2]), "oos": "node.kubernetes.io/out-of-service" in f[3].split()}
+    elif f[0] == "STALE" and len(f) == 2 and f[1].isdigit():
+        cur["stale"] = int(f[1])
+    elif w[0] in ("TCP", "UDP"):
+        insvc = w[:2] == ["TCP", want]
+        if insvc:
+            cur["ipvs"] = {}
+    elif insvc and w[0] == "->" and len(w) >= 6:
+        cur["ipvs"][socket.inet_ntoa(struct.pack("!I", int(w[1].split(":")[0], 16)))] = int(w[3])
+def first(ok, t0=0):
+    return next((r for r in rounds if r["t"] >= t0 and ok(r)), None)
+def sub(a, b):
+    return None if a is None or b is None else a - b
+old = next((r["pod"] for r in rounds if r["pod"]), {"uid": None, "ip": None})
+r = first(lambda r: r["node"] and r["node"]["ready"] != "True")
+lost = r["node"]["ltt"] if r else None
+at = lambda r: r["t"] if r else None
+out = {"unknown_s": sub(lost, pause),
+       "taint_s": sub(at(first(lambda r: r["node"] and r["node"]["oos"])), lost),
+       "gone_s": sub(at(first(lambda r: r["pods"] and (r["pod"] is None or r["pod"]["uid"] != old["uid"]))), lost),
+       "ready_s": sub(at(first(lambda r: r["pod"] and r["pod"]["uid"] != old["uid"] and r["pod"]["ready"])), lost),
+       "lb_out_s": sub(at(first(lambda r: r["ipvs"] is not None and r["ipvs"].get(old["ip"], 0) == 0)), pause),
+       "back_s": None, "untaint_s": None, "stale_gone_s": None}
+if unpause is not None:
+    r = first(lambda r: r["node"] and r["node"]["ready"] == "True", unpause)
+    back = r["node"]["ltt"] if r else None
+    out["back_s"] = sub(back, unpause)
+    if back is not None:
+        out["untaint_s"] = sub(at(first(lambda r: r["node"] and not r["node"]["oos"], max(back, unpause))), back)
+    out["stale_gone_s"] = sub(at(first(lambda r: r["stale"] == 0, unpause)), unpause)
+print(json.dumps(out))
+PY
+}
+
+# t3_buckets METRIC: METRIC's histogram buckets over the scrapes on stdin,
+# summed (stack_buckets' JSON); null without any.
+t3_buckets() {
+  awk -v m="$1_bucket" '
+    index($1, m "{") == 1 && match($1, /le="[^"]*"/) {
+      le = substr($1, RSTART + 4, RLENGTH - 5)
+      if (!(le in s)) order[++n] = le
+      s[le] += $NF }
+    END { if (!n) { print "null"; exit }
+          out = ""
+          for (i = 1; i <= n; i++) out = out (i > 1 ? ", " : "") "\"" order[i] "\": " sprintf("%.0f", s[order[i]])
+          print "{" out "}" }'
+}
+
+# t3_login_buckets POD...: the gateways' Login histograms summed
+# (t3_buckets); null if one does not answer.
+t3_login_buckets() {
+  local p b=""
+  for p in "$@"; do b+="$(t3_metrics "$p.gateway.im.svc.cluster.local")"$'\n' || { echo null; return; }; done
+  t3_buckets goim_gateway_login_seconds <<<"$b"
+}
+
+# t3_goroutines FILE: lines "IP N" (a Logic pod's go_goroutines) as
+# {"first": {IP: N}, "max": {IP: N}, "growth" (the most a pod grew over its
+# first sample), "samples"}; a line without a number is skipped.
+t3_goroutines() {
+  python3 - "$1" <<'PY'
+import json, sys
+first, top, n = {}, {}, 0
+for l in open(sys.argv[1]):
+    f = l.split()
+    if len(f) == 2 and f[1].isdigit():
+        first.setdefault(f[0], int(f[1]))
+        top[f[0]] = max(top.get(f[0], 0), int(f[1]))
+        n += 1
+print(json.dumps({"first": first, "max": top, "growth": max([top[k] - first[k] for k in top] or [None]), "samples": n}))
+PY
+}
+
+# t3_available ROUNDS: rounds of "T <unix s>" and POD lines (t3_host_sample's
+# format), maybe "PDB|<currentHealthy>|<disruptionsAllowed>": {"rounds" (with
+# a POD line), "min" (the fewest pods Ready and not deleting in one), "at"
+# (its time), "uids" (distinct), "deleting" (rounds with a deleting pod),
+# "allowed" ([min, max] disruptionsAllowed, null without PDB lines)}.
+t3_available() {
+  python3 - "$1" <<'PY'
+import json, sys
+rounds, cur, uids, allowed = [], None, set(), []
+for l in open(sys.argv[1]):
+    f = l.rstrip("\n").split("|")
+    if l.startswith("T "):
+        cur = {"t": int(l.split()[1]), "up": 0, "pods": 0, "del": False}
+        rounds.append(cur)
+    elif cur is None:
+        continue
+    elif f[0] == "POD" and len(f) >= 6:
+        uids.add(f[2])
+        cur["pods"] += 1
+        cur["up"] += f[4] == "true" and f[5] == ""
+        cur["del"] = cur["del"] or f[5] != ""
+    elif f[0] == "PDB" and len(f) == 3 and f[2].isdigit():
+        allowed.append(int(f[2]))
+seen = [r for r in rounds if r["pods"]]
+low = min(seen, key=lambda r: r["up"]) if seen else None
+print(json.dumps({"rounds": len(seen), "min": low["up"] if low else None, "at": low["t"] if low else None, "uids": len(uids),
+                  "deleting": sum(r["del"] for r in seen), "allowed": [min(allowed), max(allowed)] if allowed else None}))
+PY
+}
diff --git a/scripts/tier3/lib_test.sh b/scripts/tier3/lib_test.sh
index 6a3fb80..41001b3 100755
--- a/scripts/tier3/lib_test.sh
+++ b/scripts/tier3/lib_test.sh
@@ -266,5 +266,9 @@ contains "scheduler: kube-proxy restarted" "$(cat "$tmp/sched/calls")" "rollout
 # t3_logic_kicks over two Logic pods (t3_metrics replaced).
-t3_metrics() { case $1 in a) printf 'goim_logic_kick_attempts_total{attempt="first",result="ok"} 7\ngoim_logic_kick_attempts_total{attempt="first",result="refused"} 2\ngoim_logic_kick_attempts_total{attempt="retry",result="ok"} 5\n' ;; b) printf 'goim_logic_kick_dropped_total{attempt="first",target_lease="l1"} 1\ngoim_logic_kick_dropped_total{attempt="retry",target_lease="l1"} 4\n' ;; *) return 1 ;; esac; }
-expect "logic kicks: summed, a pod with none is 0" "$(t3_logic_kicks a b)" '{"first": 9, "ok": 7, "dropped": 1}'
+t3_metrics() { case $1 in a) printf 'goim_logic_kick_attempts_total{attempt="first",result="ok"} 7\ngoim_logic_kick_attempts_total{attempt="first",result="refused"} 2\ngoim_logic_kick_attempts_total{attempt="retry",result="ok"} 5\n' ;; b) printf 'goim_logic_kick_dropped_total{attempt="first",target_lease="l1"} 1\ngoim_logic_kick_dropped_total{attempt="retry",target_lease="l1"} 4\ngoim_logic_kick_attempts_total{attempt="first",result="timeout"} 3\ngoim_logic_kick_attempts_total{attempt="retry",result="timeout"} 6\n' ;;
+  gw-[0-9].gateway.im.svc.cluster.local) printf 'goim_gateway_login_seconds_bucket{le="0.005"} 3\ngoim_gateway_login_seconds_bucket{le="+Inf"} 10\n' ;; *) return 1 ;; esac; }
+expect "logic kicks: summed, a pod with none is 0" "$(t3_logic_kicks a b)" '{"first": 12, "ok": 7, "dropped": 1, "timeout": 3, "refused": 2}'
 expect "logic kicks: a pod that does not answer" "$(t3_logic_kicks a c)" null
+# t3_login_buckets: the gateways' Login histograms summed (Plan 6d3b).
+expect "login buckets: two gateways summed" "$(t3_login_buckets gw-1 gw-2)" '{"0.005": 6, "+Inf": 20}'
+expect "login buckets: a gateway that does not answer" "$(t3_login_buckets gw-1 gw-x)" null
 . scripts/tier3/lib.sh # t3_metrics back
@@ -308,2 +312,68 @@ expect "spare: no spare, no pin" "$(NOSPARE=1 spare t3_spare_pin X)" "rc=1 "
 
+# Plan 6d3b: t3_node_line's jsonpath, run by the pinned kubectl on a local
+# node object (a fake kubectl turns the get into kubectl patch --local).
+cat >"$tmp/node.json" <<'J'
+{"apiVersion": "v1", "kind": "Node", "metadata": {"name": "n1"},
+ "spec": {"taints": [{"key": "goim.io/role", "value": "gateway", "effect": "NoSchedule"}, {"key": "node.kubernetes.io/unreachable", "effect": "NoSchedule"}]},
+ "status": {"conditions": [{"type": "MemoryPressure", "status": "Unknown", "lastTransitionTime": "2026-11-29T10:00:00Z"},
+   {"type": "Ready", "status": "Unknown", "lastTransitionTime": "2026-11-29T10:00:50Z"}]}}
+J
+mkdir -p "$tmp/nl" && printf '#!/bin/sh\nexec %s patch --local -f %s --type=merge -p "{}" "$4" "$5"\n' "$K8S/kubectl" "$tmp/node.json" >"$tmp/nl/kubectl" && chmod +x "$tmp/nl/kubectl"
+expect "node line: Ready's status and transition, the taint keys" "$(PATH=$tmp/nl:$PATH t3_node_line n1)" \
+  "NODE|Unknown|2026-11-29T10:00:50Z|goim.io/role node.kubernetes.io/unreachable"
+
+# t3_nodeloss: paused at 1000; Ready Unknown since 1042 (seen from 1045),
+# the out-of-service taint from 1165, gw-0's uid u0 gone from 1181, its new
+# uid Ready from 1190; IPVS gives u0's address weight 0 from 1047. A round
+# without pods (1100) and one without the service (1030) are no evidence.
+# Unpaused at 1300: Ready since 1309 (seen from 1310), untainted from 1317,
+# the stale gateway running until 1330.
+python3 - "$tmp/nl.txt" <<'PY'
+import sys, time
+iso = lambda t: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))
+o = open(sys.argv[1], "w")
+for t in list(range(1000, 1200)) + list(range(1300, 1340)):
+    o.write("T %d\n" % t)
+    if t < 1200 and t != 1100:
+        if t <= 1180:
+            o.write("POD|gw-0|u0|10.0.0.2|%s|%s\n" % ("true" if t < 1045 else "false", "x" if t >= 1165 else ""))
+        elif t >= 1185:
+            o.write("POD|gw-0|u1|10.0.0.9|%s|\n" % ("true" if t >= 1190 else "false"))
+        o.write("POD|gw-1|u2|10.0.0.3|true|\n")
+    if t < 1200 and t != 1030:
+        o.write("TCP  AC120009:7850 lc\n  -> 0A000002:1F40 Masq %d 10 0\n  -> 0A000003:1F40 Masq 1 10 0\n" % (t < 1047))
+    taints = "goim.io/role" + (" node.kubernetes.io/unreachable" if 1045 <= t < 1310 else "") + (" node.kubernetes.io/out-of-service" if 1165 <= t < 1317 else "")
+    ready = "True|" + iso(0) if t < 1045 else ("Unknown|" + iso(1042) if t < 1310 else "True|" + iso(1309))
+    o.write("NODE|%s|%s\n" % (ready, taints))
+    if t >= 1300:
+        o.write("STALE|%d\n" % (t <= 1330))
+PY
+expect "nodeloss: the chain, the LB, the recovery" "$(t3_nodeloss "$tmp/nl.txt" gw-0 172.18.0.9:30800 1000 1300)" \
+  '{"unknown_s": 42, "taint_s": 123, "gone_s": 139, "ready_s": 148, "lb_out_s": 47, "back_s": 9, "untaint_s": 8, "stale_gone_s": 31}'
+expect "nodeloss: no unpause, no recovery" "$(t3_nodeloss "$tmp/nl.txt" gw-0 172.18.0.9:30800 1000 | cut -c1-95)" \
+  '{"unknown_s": 42, "taint_s": 123, "gone_s": 139, "ready_s": 148, "lb_out_s": 47, "back_s": null'
+echo "T 5" >"$tmp/nl0.txt"
+expect "nodeloss: nothing seen" "$(t3_nodeloss "$tmp/nl0.txt" gw-0 172.18.0.9:30800 1000 1300)" \
+  '{"unknown_s": null, "taint_s": null, "gone_s": null, "ready_s": null, "lb_out_s": null, "back_s": null, "untaint_s": null, "stale_gone_s": null}'
+
+# t3_buckets over two scrapes; t3_goroutines; t3_available.
+expect "buckets: two scrapes summed, other lines left out" "$(printf 'goim_gateway_login_seconds_bucket{le="0.005"} 3\ngoim_gateway_login_seconds_bucket{le="+Inf"} 10\ngoim_gateway_login_seconds_count 10\ngoim_gateway_login_seconds_bucket{le="0.005"} 1\ngoim_gateway_login_seconds_bucket{le="+Inf"} 5\n' | t3_buckets goim_gateway_login_seconds)" \
+  '{"0.005": 4, "+Inf": 15}'
+expect "buckets: none" "$(echo x | t3_buckets goim_gateway_login_seconds)" null
+printf '10.0.0.1 100\n10.0.0.2 90\n10.0.0.1 150\n10.0.0.2 \n10.0.0.2 95\n' >"$tmp/gr.txt"
+expect "goroutines: first, max, the most growth" "$(t3_goroutines "$tmp/gr.txt")" \
+  '{"first": {"10.0.0.1": 100, "10.0.0.2": 90}, "max": {"10.0.0.1": 150, "10.0.0.2": 95}, "growth": 50, "samples": 4}'
+expect "goroutines: none" "$(: >"$tmp/gr0.txt"; t3_goroutines "$tmp/gr0.txt")" '{"first": {}, "max": {}, "growth": null, "samples": 0}'
+python3 - "$tmp/av.txt" <<'PY'
+import sys
+o = open(sys.argv[1], "w")
+up = lambda k, u="u%d": "POD|gw-%d|%s|ip|true|\n" % (k, u % k)
+o.write("T 1\n" + "".join(up(k) for k in range(6)) + "PDB|6|1\n")
+o.write("T 2\nPOD|gw-0|u0|ip|true|2026-11-29T00:00:00Z\n" + "".join(up(k) for k in range(1, 6)) + "PDB|5|0\n")
+o.write("T 3\nPDB|5|0\n")
+o.write("T 4\nPOD|gw-0|n0|ip|false|\n" + "".join(up(k) for k in range(1, 6)) + "PDB||\n")
+PY
+expect "available: the fewest up, uids, deleting rounds, the PDB" "$(t3_available "$tmp/av.txt")" \
+  '{"rounds": 3, "min": 5, "at": 2, "uids": 7, "deleting": 1, "allowed": [0, 1]}'
+
 # k8s-tools.sh: a failed kubectl download falls back to the node image,
diff --git a/scripts/tier3/nodeloss.sh b/scripts/tier3/nodeloss.sh
new file mode 100755
index 0000000..ea8227d
--- /dev/null
+++ b/scripts/tier3/nodeloss.sh
@@ -0,0 +1,179 @@
+#!/usr/bin/env bash
+# Tier 3 TARGET=local: nodeloss (Plan 6d3b, #154, #156), the spec's node
+# loss (R5S-O3, R5S-O2) under 1M x TIER3_SCALE SDK clients, on the kind
+# cluster with the spare node (untainted at the start). gw-0's node is
+# frozen with docker pause: kubelet and gateway stop; the node's kernel
+# still completes TCP handshakes and ACKs data, but nothing answers. The
+# spare is pinned to the frozen node's CPUs at once.
+#   Kubernetes: Ready turns Unknown ~50s later (node-monitor-grace-period),
+#     and IPVS stops sending to the pod; nodeguard taints the node
+#     out-of-service after its 2m threshold; the pod is deleted, force-deleted
+#     (PodGC, 20s rounds), and gw-0 is created again on the spare.
+#   Clients: each detects the loss at its next Ping by the Pong timeout (the
+#     gateway's 150s heartbeat + 10s). The pause comes right after the ramp,
+#     before the first Ping, so no client detects it before IPVS drops the
+#     pod (Plan 6d3b choice 1).
+#   Kicks: 2s after the pause a kicker logs in the light victims again from
+#     new devices; Logic kicks their old sessions, ~1/6 of them on the frozen
+#     pod, where each attempt times out after 1s.
+#   Recovery: docker unpause; the node is Ready again, nodeguard removes the
+#     taint, the kubelet ends the stale gw-0 (it wakes with its old epoch).
+#
+# Usage (on the Tier 2 host, from the repo root), after the one-time
+#   sudo scripts/tier2/host-setup.sh, with the desktop apps closed:
+#   GOIM_TEST_TIER=3 make test-tier3 SCENARIO=nodeloss TARGET=local
+#   Results: tier3-results/nodeloss-<timestamp>/, plus ONE file to send back:
+#   tier3-results/nodeloss-<timestamp>.report.txt
+#   Exit code: 0 if every check passes, 1 if any check fails, 2 if the host is refused.
+#   About 15 minutes (setup ~6, ramp ~2, loss ~4, recovery ~2).
+#
+# Settings: NODELOSS_CLIENTS (default 1M x TIER3_SCALE), NODELOSS_RATE
+#   (2000/s), NODELOSS_VICTIMS (light victims, 6000), NODELOSS_POD (gw-0).
+#
+# Checks: cluster, online, victims;
+#   nodeloss_chain     Ready Unknown seen; the taint not before the 120s
+#                      threshold after it; the old pod gone and the new gw-0
+#                      Ready on the spare within 120s + 60s of it
+#   nodeloss_detection every client's loss by Pong timeout only, within one
+#                      heartbeat + 15s of the pause
+#   nodeloss_slo       99% of the lost clients back within 30s of detection
+#   nodeloss_backoff   fewer than 1% of the clients reach backoff
+#   nodeloss_login_p99 the survivors' Login p99 after the pause at most 2x
+#                      their p99 before it (R5S-O2, as Tier 2's b2)
+#   nodeloss_goroutines each Logic pod grows at most 500 goroutines
+#   nodeloss_kicks     first Kick attempts timed out, none refused; the
+#                      kicker fully online
+#   recovery           Ready again; the taint gone within 30s of it; no
+#                      gateway container left running on the node within 120s
+#   pods, processes    no pod restarted (9 Ready); Redis and loadgen ended well
+set -uo pipefail
+
+. "$(dirname "$0")/../tier2/lib.sh"
+. "$(dirname "$0")/../stack.sh"
+. "$(dirname "$0")/../loadgen.sh"
+. "$(dirname "$0")/lib.sh"
+t3_init nodeloss
+t2_require_host_setup
+t2_mem_budget 16
+t2_nofile 1048576
+STACK_REDIS_SERVER=$PWD/.cache/redis/bin/redis-server
+CLIENTS=${NODELOSS_CLIENTS:-$(awk -v s="$T3_SCALE" 'BEGIN { printf "%d\n", 1000000 * s + 0.5 }')}
+RATE=${NODELOSS_RATE:-2000}
+VICTIMS=${NODELOSS_VICTIMS:-6000}
+POD=${NODELOSS_POD:-gw-0}
+HB=150 THRESHOLD=120 MARGIN=60 GROWTH=500 LOSS_TIMEOUT=420 RECOVERY_TIMEOUT=180
+t2_not_covered "rolling restart (Plan 6d2) and drain (scenario drain)" "a cloud LB's health checks on a frozen target" \
+  "HPA scaling (kind has no metrics-server; Logic stays at minReplicas)"
+t2_field settings "{\"clients\": $CLIENTS, \"rate\": $RATE, \"victims\": $VICTIMS, \"pod\": \"$POD\", \"heartbeat_s\": $HB, \"threshold_s\": $THRESHOLD, \"margin_s\": $MARGIN}"
+t2_report_extra() { t3_report_logs "$T2_OUT"/*.log "$T2_OUT"/*.err; }
+
+# loss_checks: the loss's checks from CHAIN (t3_nodeloss), ON (the new
+# pod's node), SPARE, SLO, LOST (losses by reason since the pause), DIFF
+# (loadgen before and after), H0 and H1 (the survivors' Login buckets),
+# GR (t3_goroutines), K0 and K1 (t3_logic_kicks), KICKER (its online).
+loss_checks() {
+  local p99_ramp p99_storm
+  t2_check nodeloss_chain "$([ "$(lg_true - "d['unknown_s'] is not None and d['taint_s'] is not None and d['taint_s'] >= $THRESHOLD and d['gone_s'] is not None and d['ready_s'] is not None and d['ready_s'] <= $THRESHOLD + $MARGIN" <<<"$CHAIN")" = true ] &&
+    [ "$ON" = "$SPARE" ] && echo true || echo false)" "\"chain\": $CHAIN, \"on\": $(t2_json_str "$ON"), \"spare\": $(t2_json_str "$SPARE")"
+  t2_check nodeloss_detection "$(lg_true - "d['s']['lost'] > 0 and 0 <= d['s']['detection']['max_ms'] <= ($HB + 15) * 1000 and d['l'].get('pong-timeout', 0) >= d['s']['lost'] and all(v == 0 for k, v in d['l'].items() if k != 'pong-timeout')" <<<"{\"s\": $SLO, \"l\": $LOST}")" \
+    "\"max_s\": $((HB + 15)), \"first_ping_s\": $FIRST_PING, \"lb_out_s\": $(lg_py - 'd["lb_out_s"]' <<<"$CHAIN"), \"detection\": $(lg_py - 'd["detection"]' <<<"$SLO"), \"lost_since_pause\": $LOST"
+  t2_check nodeloss_slo "$(lg_true - 'd["lost"] > 0 and 0 <= d["lost_from_detection"]["p99_ms"] <= 30000' <<<"$SLO")" "\"slo\": $SLO"
+  t2_check nodeloss_backoff "$(lg_true - "d['after']['backoff_clients'] - d['before']['backoff_clients'] < 0.01 * $CLIENTS" <<<"$DIFF")" "\"loadgen\": $DIFF"
+  p99_ramp=$(stack_hist_quantile '{}' "$H0" 0.99) p99_storm=$(stack_hist_quantile "$H0" "$H1" 0.99)
+  t2_check nodeloss_login_p99 "$(lg_true - 'd["r"] is not None and d["s"] is not None and d["s"] <= 2 * d["r"]' <<<"{\"r\": $p99_ramp, \"s\": $p99_storm}")" \
+    "\"ramp_p99_ms\": $p99_ramp, \"storm_p99_ms\": $p99_storm, \"buckets\": {\"before\": $H0, \"after\": $H1}"
+  t2_check nodeloss_goroutines "$(lg_true - "d['samples'] > 0 and d['growth'] is not None and d['growth'] <= $GROWTH" <<<"$GR")" "\"max_growth\": $GROWTH, \"logic\": $GR"
+  t2_check nodeloss_kicks "$([ "$(lg_true - 'd["a"] is not None and d["b"] is not None and d["b"]["timeout"] > d["a"]["timeout"] and d["b"]["refused"] == d["a"]["refused"]' <<<"{\"a\": $K0, \"b\": $K1}")" = true ] &&
+    [ "$KICKER" = "$VICTIMS" ] && echo true || echo false)" "\"logic\": {\"before\": $K0, \"at_60s\": $K1}, \"kicker_online\": ${KICKER:-null}"
+}
+
+# recovery_check: from REC (t3_nodeloss with the unpause), DS0 and DS1 (the
+# node's kube-system pods before the pause and after the recovery).
+recovery_check() {
+  t2_check recovery "$(lg_true - 'd["back_s"] is not None and d["untaint_s"] is not None and d["untaint_s"] <= 30 and d["stale_gone_s"] is not None and d["stale_gone_s"] <= 120' <<<"$REC")" \
+    "\"times\": $REC, \"daemonsets\": {\"before\": $(t2_json_str "$DS0"), \"after\": $(t2_json_str "$DS1")}"
+}
+
+t3_setup "$CLIENTS"
+node=$(kubectl -n im get pod "$POD" -o jsonpath='{.spec.nodeName}') SPARE=$(t3_spare)
+survivors=()
+for k in 0 1 2 3 4 5; do [ "gw-$k" = "$POD" ] || survivors+=("gw-$k"); done
+ds() { kubectl -n kube-system get pods --field-selector "spec.nodeName=$node" -o jsonpath='{range .items[*]}{.metadata.name} {.metadata.uid} {.status.containerStatuses[0].restartCount}{"\n"}{end}'; }
+DS0=$(ds)
+t2_on_exit 'lg_stop_all'
+t2_on_exit 'docker unpause "$node"' # before the cluster's teardown
+
+t3_population "$CLIENTS" "$RATE" t3nl
+lg_in kv lg_start victims -mode light -clients "$VICTIMS" -rate 1000 -uid-prefix t3kick -source-cidr "$T3_SOURCE_CIDR"
+lg_in kv lg_wait_online "$VICTIMS" 60; rc=$?
+t2_check victims "$(t2_bool [ "$rc" = 0 ])" "\"stats\": $(lg_in kv lg_get /stats '{"online": d["online"], "failed": d["failed"]}')"
+[ "$rc" = 0 ] || exit 1
+
+# The loss: the mark, the pause, the spare pinned; Logic's goroutines each
+# second; the kicker 2s in; a host round a second until the new pod is
+# Ready on the spare and every client is back.
+H0=$(t3_login_buckets "${survivors[@]}")
+K0=$(t3_logic_kicks "${T3_LOGIC_IPS[@]}")
+before=$(lg_get /stats '{"lost": d["lost"], "backoff_clients": d["backoff_clients"]}')
+lg_post "/mark?gateway=lb&mark=nodeloss" >/dev/null || exit 1
+pause=$(date +%s)
+docker pause "$node" >"$T2_OUT/pause.log" 2>&1 || { t2_check nodeloss_chain false "\"error\": \"docker pause $node failed\""; exit 1; }
+t3_spare_pin "$node" >>"$T2_OUT/pause.log" 2>&1
+FIRST_PING=$((T3_RAMP_T0 + HB - pause))
+(while :; do
+  for ip in "${T3_LOGIC_IPS[@]}"; do echo "$ip $(stack_metric_in "$(t3_metrics "$ip")" go_goroutines)"; done
+  sleep 1
+done) >"$T2_OUT/goroutines.txt" 2>/dev/null &
+gpid=$!
+t2_on_exit "kill $gpid"
+sleep 2
+lg_in kick lg_start kick -mode light -clients "$VICTIMS" -rate 1000 -uid-prefix t3kick -source-cidr "$T3_SOURCE_CIDR"
+host=$T2_OUT/nodeloss-host.txt K1=null
+while :; do
+  { t3_host_sample "$T3_LOGIC_NODE"; t3_node_line "$node"; } >>"$host" 2>>"$host.err"
+  s=$(($(date +%s) - pause))
+  [ "$K1" = null ] && [ "$s" -ge 60 ] && K1=$(t3_logic_kicks "${T3_LOGIC_IPS[@]}")
+  [ "$K1" != null ] && [ "$(kubectl -n im get pod "$POD" -o jsonpath='{.spec.nodeName} {.status.containerStatuses[0].ready}' 2>/dev/null)" = "$SPARE true" ] &&
+    [ "$(lg_get /stats "d['online'] >= $CLIENTS")" = true ] && break
+  [ "$s" -lt "$LOSS_TIMEOUT" ] || break
+  sleep 1
+done
+kill "$gpid" 2>/dev/null
+GR=$(t3_goroutines "$T2_OUT/goroutines.txt")
+H1=$(t3_login_buckets "${survivors[@]}")
+DIFF="{\"before\": $before, \"after\": $(lg_get /stats '{"lost": d["lost"], "backoff_clients": d["backoff_clients"]}')}"
+LOST=$(lg_py - '{k: v - d["before"]["lost"].get(k, 0) for k, v in d["after"]["lost"].items()}' <<<"$DIFF")
+SLO=$(lg_get "/slo?mark=nodeloss&within=30s" '{k: d[k] for k in ("population", "lost", "back", "reassigned", "detection", "lost_from_detection")}')
+CHAIN=$(t3_nodeloss "$host" "$POD" "$T3_LB" "$pause")
+ON=$(kubectl -n im get pod "$POD" -o jsonpath='{.spec.nodeName}')
+KICKER=$(lg_in kick lg_get /stats 'd["online"]')
+loss_checks
+t2_field nodeloss "{\"node\": \"$node\", \"pause\": $pause, \"survivors_end\": $(for p in "${survivors[@]}" "$POD"; do printf '"%s": %s\n' "$p" "$(stack_metric_in "$(t3_metrics "$p.gateway.im.svc.cluster.local")" goim_gateway_connections 'state="online"')"; done | paste -sd, - | sed 's/^/{/; s/$/}/'), \"nodeguard\": $(t3_nodeguard)}"
+
+# The recovery: unpause; a round a second (the node, the gateway containers
+# still running on it, the stale gateway's log while it is there).
+unpause=$(date +%s)
+docker unpause "$node" >>"$T2_OUT/pause.log" 2>&1
+while :; do
+  echo "T $(date +%s)" >>"$host"
+  t3_node_line "$node" >>"$host" 2>>"$host.err"
+  c=$(docker exec "$node" crictl ps -q --name gateway 2>>"$host.err") && echo "STALE|$(grep -c . <<<"$c")" >>"$host"
+  docker exec "$node" sh -c 'for c in $(crictl ps -a -q --name gateway); do crictl logs --tail 40 "$c" 2>&1; done' >"$T2_OUT/stale.tmp" 2>&1 &&
+    [ -s "$T2_OUT/stale.tmp" ] && mv "$T2_OUT/stale.tmp" "$T2_OUT/stale-gateway.log"
+  REC=$(t3_nodeloss "$host" "$POD" "$T3_LB" "$pause" "$unpause")
+  [ "$(lg_true - 'None not in (d["back_s"], d["untaint_s"], d["stale_gone_s"])' <<<"$REC")" = true ] && break
+  [ $(($(date +%s) - unpause)) -lt "$RECOVERY_TIMEOUT" ] || break
+  sleep 1
+done
+DS1=$(ds)
+recovery_check
+t2_field cpusets "$(t2_json_str "$(for n in "$node" "$SPARE"; do echo "$n=$(docker inspect -f '{{.HostConfig.CpusetCpus}}' "$n")"; done | paste -sd' ' -)")"
+
+lg_stop_all
+after=$(kubectl -n im get pods -o jsonpath='{range .items[*]}{.metadata.name} {.status.containerStatuses[0].ready} {.status.containerStatuses[0].restartCount}{"\n"}{end}')
+t2_check pods "$(t2_bool [ "$(awk '$2 == "true" && $3 == 0' <<<"$after" | wc -l)" = 9 ])" "\"pods\": $(t2_json_str "$after")"
+stack_down
+problems=$(stack_health)
+t2_check processes "$([ -z "$problems" ] && [ "${LG_STATUSES[main]:-1}" = 0 ] && echo true || echo false)" \
+  "\"problems\": $(t2_json_str "$problems"), \"loadgen_exit\": $(t2_json_str "${LG_STATUSES[*]}")"
+t2_finish
````

### Task 2: The `nodeloss` scenario

**Files:**
- Create: `scripts/tier3/nodeloss.sh`

**Interfaces:**
- Consumes: Task 1's helpers; 6d3a's `t3_spare`, `t3_spare_pin`, `t3_nodeguard`; 6d2's `t3_host_sample`, `t3_metrics`, `t3_logic_kicks`.
- Produces: `GOIM_TEST_TIER=3 make test-tier3 SCENARIO=nodeloss TARGET=local`; checks `cluster`, `online`, `victims`, `nodeloss_chain`, `nodeloss_detection`, `nodeloss_slo`, `nodeloss_backoff`, `nodeloss_login_p99`, `nodeloss_goroutines`, `nodeloss_kicks`, `recovery`, `pods`, `processes`; fields `nodeloss`, `cpusets`; files `nodeloss-host.txt`, `goroutines.txt`, `stale-gateway.log`, `pause.log`.

- [x] **Step 1: The script**

`git apply --include=scripts/tier3/nodeloss.sh $S/PATCH` (mode 755). `bash -n scripts/tier3/nodeloss.sh`; `grep -nE 't2_bool \[[^)]*\] *(&&|\|\|)' scripts/tier3/*.sh` prints nothing.

- [x] **Step 2: The guard on the dev machine**

Run: `GOIM_TEST_TIER=3 TARGET=local scripts/tier3/nodeloss.sh`
Expected: `refused: Tier 3 needs >= 12 cores and >= 24GB RAM (have 2 cores, …)`, exit 2, nothing started.

- [x] **Step 3: The frozen-gateway mechanics on a local stack**

Two gateways (`stack.sh`, heartbeat 30s), 300 SDK clients, 120 light victims; gw-1 is marked and taken out of loadgen's balancer (as IPVS takes a NotReady pod out), frozen with SIGSTOP, and 2s later a kicker logs in the 120 victims again. Save as `$S/mech.sh`, run `bash $S/mech.sh $S/mech` from the repository root (~2 minutes):
```bash
# A frozen gateway on a local stack (SIGSTOP: the kernel still completes
# TCP handshakes, as under docker pause): Kicks to it, the SDK clients'
# detection and return, its state after SIGCONT.
set -uo pipefail
. scripts/tier2/lib.sh; . scripts/stack.sh; . scripts/loadgen.sh; . scripts/tier3/lib.sh
D=$1; rm -rf "$D"; mkdir -p "$D"
export STACK_DIR=$D/stack STACK_PORT_BASE=17700 STACK_PIN=0 STACK_GATEWAYS=2
STACK_GATEWAY_ARGS=(-heartbeat 30s)
STACK_REDIS_SERVER=$PWD/.cache/redis/bin/redis-server
trap 'kill -CONT "${STACK_PIDS[gw-1]:-0}" 2>/dev/null; lg_stop_all; stack_down >/dev/null 2>&1' EXIT
stack_build >/dev/null && stack_up >"$D/up.log" 2>&1 || { tail "$D/up.log"; exit 1; }
kicks() { local b; b=$(stack_metrics logic); for r in ok timeout refused error; do printf '%s=%s ' $r "$(stack_metric_in "$b" goim_logic_kick_attempts_total "attempt=\"first\",result=\"$r\"")"; done
  printf 'retries=%s giveups=%s attempts_le_0.512s=%s le_1.024s=%s all=%s\n' "$(stack_metric_in "$b" goim_logic_kick_attempts_total 'attempt="retry"')" "$(stack_metric_in "$b" goim_logic_kick_giveups_total)" \
    "$(stack_metric_in "$b" goim_logic_kick_attempt_seconds_bucket 'le="0.512"')" "$(stack_metric_in "$b" goim_logic_kick_attempt_seconds_bucket 'le="1.024"')" "$(stack_metric_in "$b" goim_logic_kick_attempt_seconds_count)"; }
lg_start main -mode sdk -clients 300 -rate 150 -uid-prefix t3nl && lg_wait_online 300 60 && echo "online 300"
lg_in kv lg_start victims -mode light -clients 120 -rate 200 -ping-every 30s -uid-prefix t3kick && lg_in kv lg_wait_online 120 30 && echo "victims 120"
echo "victims on: $(lg_in kv lg_get /stats 'd["online_by_gateway"]')"
echo "kicks before: $(kicks)"
lg_post "/mark?gateway=gw-1&mark=loss&down=1" >/dev/null
kill -STOP "${STACK_PIDS[gw-1]}"; echo "gw-1 stopped"
sleep 2
lg_in kick lg_start kick -down gw-1 -mode light -clients 120 -rate 120 -ping-every 30s -uid-prefix t3kick && lg_in kick lg_wait_online 120 20 && echo "kicker 120"
sleep 25
echo "kicks at 27s: $(kicks)"
lg_wait_back loss 90 && echo "all back"
echo "main lost: $(lg_get /stats 'd["lost"]')"
echo "slo: $(lg_get '/slo?mark=loss&within=30s' '{k: d[k] for k in ("population", "lost", "back", "detection", "lost_from_detection")}')"
kill -CONT "${STACK_PIDS[gw-1]}"; echo "gw-1 continued"; sleep 15
b=$(stack_metrics gw-1); echo "gw-1 after SIGCONT: lease calls $(for r in first live missing error; do printf '%s=%s ' $r "$(stack_metric_in "$b" goim_gateway_lease_calls_total "result=\"$r\"")"; done)online=$(stack_metric_in "$b" goim_gateway_connections 'state="online"')"
echo "gw-1 log after SIGCONT:"; tail -n 8 "$STACK_DIR/logs/gw-1.log" | cut -c1-240
```
Expected (prototype; counts follow where the victims landed): `online 300`, `victims 120`, `victims on: {"gw-0": 60, "gw-1": 60}` (about), `kicks before:` all null and `all=0`, `kicker 120`; `kicks at 27s: ok=60 timeout=60 refused=null error=null retries=120 giveups=null attempts_le_0.512s=120 le_1.024s=240 all=240` (gw-1's first attempts all time out, between 0.512 and 1.024s); `all back`; `main lost: {"pong-timeout": 150}`; `slo:` population 150, lost 150, back 150, detection max ≤ 40,000ms, `lost_from_detection` missing 0 and p99 ≤ 20,000ms; `gw-1 after SIGCONT: lease calls first=1 live=1 missing=1 error=null online=0`; its log ends at its start lines (nothing after the freeze).

- [ ] **Step 4: Commit**

`make test-scripts` green (the lint now sees `nodeloss.sh`). `git add scripts/tier3/nodeloss.sh`, commit `feat(tier3): add the nodeloss scenario`, `Refs: R5S-O2, R5S-O3, #154, #156, Plan 6d3b`. `git diff proto-6d3b -- scripts/tier3/nodeloss.sh` is empty.

### Task 3: The `drain` scenario, the checks' dry run

**Files:**
- Create: `scripts/tier3/drain.sh`

**Interfaces:**
- Consumes: Task 1's helpers; 6d2's `t3_sample_*`, `t3_host_sample`, `t3_steps`; 6d3a's `t3_spare`, `t3_spare_pin`.
- Produces: `GOIM_TEST_TIER=3 make test-tier3 SCENARIO=drain TARGET=local`; checks `cluster`, `online`, `drained`, `drain_pdb`, `drain_order`, `drain_cap`, `drain_reconnect`, `drain_slo`, `drain_backoff`, `logic_drain`, `uncordon`, `pods`, `processes`; field `drain_steps`; files `drain-host.txt`, `drain-metrics.txt`, `logic-host.txt`, `drain-{a,b,logic}.log`.

- [x] **Step 1: The script**

`git apply --include=scripts/tier3/drain.sh $S/PATCH` (mode 755). `bash -n scripts/tier3/drain.sh`; the `t2_bool` lint prints nothing.

- [x] **Step 2: The guard on the dev machine**

Run: `GOIM_TEST_TIER=3 make test-tier3 SCENARIO=drain TARGET=local`
Expected: `refused: Tier 3 needs >= 12 cores …`, `test-tier3: drain exited 2`, nothing started.

- [x] **Step 3: The whole suites**

`make test` (race) and `go vet ./...` green; `make test-scripts` green (750 ok).

- [ ] **Step 4: The checks of both scenarios on made-up results, and eight mutations**

Save as `$S/checks_dry.sh`, run `bash $S/checks_dry.sh` from the repository root (a few seconds):
```bash
# The checks of nodeloss.sh and drain.sh on made-up results: a good run
# (each check true), then a bad one (each check false).
. scripts/tier2/lib.sh; . scripts/stack.sh; . scripts/loadgen.sh; . scripts/tier3/lib.sh
for f in loss_checks recovery_check; do eval "$(sed -n "/^$f() {/,/^}/p" scripts/tier3/nodeloss.sh)"; done
for f in gateway_checks logic_check; do eval "$(sed -n "/^$f() {/,/^}/p" scripts/tier3/drain.sh)"; done
CLIENTS=150000 VICTIMS=6000 HB=150 THRESHOLD=120 MARGIN=60 WPT=64 SLACK=100 T3_CAP=37500 SPARE=goim-t3-worker8 FIRST_PING=65
run() { # GOOD: 1 or 0
  local g=$1
  CHAIN="{\"unknown_s\": 45, \"taint_s\": $([ $g = 1 ] && echo 125 || echo 118), \"gone_s\": 140, \"ready_s\": 150, \"lb_out_s\": 46}"
  ON=$SPARE SLO="{\"population\": 150000, \"lost\": 25000, \"back\": 25000, \"detection\": {\"max_ms\": $([ $g = 1 ] && echo 158000 || echo 158000)}, \"lost_from_detection\": {\"p99_ms\": $([ $g = 1 ] && echo 21000 || echo 31000)}}"
  LOST="{\"pong-timeout\": 25000$([ $g = 1 ] || echo ', "reconnect": 3')}"
  DIFF="{\"before\": {\"lost\": {}, \"backoff_clients\": 0}, \"after\": {\"lost\": $([ $g = 1 ] && echo '{"reconnect": 50000}' || echo '{"reconnect": 50000, "kicked": 2}'), \"backoff_clients\": $([ $g = 1 ] && echo 10 || echo 1500)}}"
  H0='{"0.01": 149000, "0.025": 150000, "+Inf": 150000}'
  H1="{\"0.01\": $([ $g = 1 ] && echo 174000 || echo 150000), \"0.025\": 175000, \"+Inf\": 175000}"
  GR="{\"growth\": 430, \"growth_by\": {\"10.0.0.1\": $([ $g = 1 ] && echo 430 || echo 900), \"10.0.0.2\": 300}, \"samples\": 200}" TG='{"10.0.0.1": 6, "10.0.0.2": 5}'
  K0='{"timeout": 0, "refused": 0}' K1="{\"timeout\": 900, \"refused\": $([ $g = 1 ] && echo 0 || echo 5)}" KICKER='{"online": 6000, "failed": {}}'
  REC="{\"back_s\": 12, \"untaint_s\": $([ $g = 1 ] && echo 9 || echo 41), \"stale_gone_s\": 70}" DS0=a DS1=a
  RCA=0 RCB=$([ $g = 1 ] && echo 0 || echo 1) AV="{\"rounds\": 150, \"min\": $([ $g = 1 ] && echo 5 || echo 4)}"
  STEPS="{\"steps\": [{\"pod\": \"gw-1\", \"t_s\": 0, \"drain_s\": 61, \"ready_s\": 70, \"lb_out_s\": 0}, {\"pod\": \"gw-0\", \"t_s\": $([ $g = 1 ] && echo 72 || echo 30), \"drain_s\": 61, \"ready_s\": null, \"lb_out_s\": 0}], \"max_open\": {\"gw-0\": $([ $g = 1 ] && echo 31000 || echo 38000)}}"
  FIRST_ON=$SPARE SLOS="{\"drain-1\": {\"lost\": 25000, \"lost_from_detection\": {\"p99_ms\": 5900}}, \"drain-2\": {\"lost\": $([ $g = 1 ] && echo 25000 || echo 0), \"lost_from_detection\": {\"p99_ms\": 6000}}}"
  RCL=$([ $g = 1 ] && echo 1 || echo 0) LOGIC_LOG="error when evicting pods/\"logic-x\" -n \"im\" (will retry after 5s): Cannot evict pod as it would violate the pod's disruption budget."
  LA='{"rounds": 60, "min": 2, "uids": 2, "deleting": 0}'
  T2_CHECKS=()
  loss_checks; recovery_check; gateway_checks; logic_check
  printf '%s\n' "${T2_CHECKS[@]}" | sed 's/^"\([a-z_0-9]*\)": {"pass": \([a-z]*\).*/\1 \2/' | paste -sd' ' -
}
(run 1); (run 0)
```
Expected, two lines: `nodeloss_chain true nodeloss_detection true nodeloss_slo true nodeloss_backoff true nodeloss_login_p99 true nodeloss_goroutines true nodeloss_kicks true recovery true drained true drain_pdb true drain_order true drain_cap true drain_reconnect true drain_slo true drain_backoff true logic_drain true`, then the same names, each `false`. Then (`. $S/mut.sh`):
```bash
N=scripts/tier3/nodeloss.sh D=scripts/tier3/drain.sh
mut $N "d['taint_s'] >= \$THRESHOLD and " "" threshold dry
mut $N "and all(v == 0 for k, v in d['l'].items() if k != 'pong-timeout')" "" pong-only dry
mut $N '<= 30000'"'"' <<<"$SLO"' '<= 40000'"'"' <<<"$SLO"' slo dry
mut $N ' and d["b"]["refused"] == d["a"]["refused"]' '' refused dry
mut $N 'd["untaint_s"] <= 30' 'd["untaint_s"] <= 60' untaint dry
mut $D 'd["min"] >= 5' 'd["min"] >= 4' pdb dry
mut $D 'd["steps"][1]["t_s"] >= d["steps"][0]["t_s"] + d["steps"][0]["ready_s"]' 'True' order dry
mut $D '[ "$RCL" != 0 ] && ' '' logic-exit dry
git status --short scripts
```
Expected: `threshold: nodeloss_chain`, `pong-only: nodeloss_detection`, `slo: nodeloss_slo`, `refused: nodeloss_kicks`, `untaint: recovery`, `pdb: drain_pdb`, `order: drain_order`, `logic-exit: logic_drain` (each the one check that now passes the bad run); `git status` clean but `drain.sh` new.

- [ ] **Step 5: Commit**

`git add scripts/tier3/drain.sh`, commit `feat(tier3): add the drain scenario`, `Refs: R5S-O5, #154, #156, Plan 6d3b`. `git diff proto-6d3b -- scripts` is empty. Push.

### Task 4: The host runs, the record

**Files:**
- Modify: this plan's *Execution Notes*, the roadmap (the Plan 6 row, #157's outcome)

- [x] **Step 1: The user runs both scenarios on the host**

Ask the user to run, on the Tier 2 host, from a fresh pull of `feat/plan6d3b`, with the desktop apps closed, one after the other:
```bash
GOIM_TEST_TIER=3 make test-tier3 SCENARIO=nodeloss TARGET=local
GOIM_TEST_TIER=3 make test-tier3 SCENARIO=drain TARGET=local
```
and to send back both `tier3-results/<scenario>-<timestamp>.report.txt`. About 15 and 13 minutes.

- [x] **Step 2: Read the reports**

Expected, `nodeloss`: exit 0, **13/13**. `cluster` and `online` as 6d2's (150,000 online in ~80s); `victims` 6,000. `nodeloss_chain`: `unknown_s` 40–55, `taint_s` 120–130, `gone_s` 120–155, `ready_s` 125–170 (gate ≤ 180), `on` the spare (`goim-t3-worker8`). `nodeloss_detection`: `first_ping_s` ~65, `lb_out_s` ~40–57 (before it), lost ~25,000 (gw-0's share), all `pong-timeout`, detection max ≤ 165,000ms (~150,000). `nodeloss_slo`: `lost_from_detection` p99 ~20,000ms (the 0–20s storm wait; the survivors take ~170/s). `nodeloss_backoff`: ~0. `nodeloss_login_p99`: both ~25–50ms, storm ≤ 2× ramp. `nodeloss_goroutines`: growth ~410–450 against a limit ~484 with 6 targets per pod (64 workers a target plus overhead), `targets` and `limit` recorded per pod. `nodeloss_kicks`: first attempts grew by ~6,000, `timeout` by ~1,000 (the victims on gw-0), `refused` 0, kicker 6,000 online. `recovery`: `back_s` ~10–20, `untaint_s` ≤ 10, `stale_gone_s` ≤ ~90; the daemonsets' uids the same before and after (kindnet and kube-proxy not evicted). `pods` 9 Ready, 0 restarts.

Expected, `drain`: exit 0, **13/13**. `drained` `[0, 0]`. `drain_pdb`: ~150 rounds, `min` 5, `allowed` `[0, 1]`. `drain_order`: two steps, `drain_s` 60–62 each, the first `ready_s` ~65–70, the second `t_s` ≥ that (within 5s of it: kubectl retries every 5s), `ready_s` null (Pending), `first_on` the spare. `drain_cap`: max open ≤ 37,500 (~31,000: the fresh pod on the spare takes the second pod's clients). `drain_reconnect`: ~50,000 lost, all `reconnect`. `drain_slo`: both marks lost ~25,000, p99 5–7s (6d2's `lc`: 4.97–6.00s). `drain_backoff` ~0. `logic_drain`: exit 1, `rounds` ~60, `min` 2, `uids` 2, `deleting` 0, the log naming the disruption budget. `uncordon`: 6 Ready, the second on its node, none cordoned. `pods` 9, 0 restarts.

A failing check: record it with its numbers and ask the user (AskUserQuestion) before any change; the premises not checked and Review Focus name the likely causes.

- [x] **Step 3: Record and commit**

In this plan's *Execution Notes*: the dev checks and both host runs as in Step 2, and what was recorded (the node's kube-system pods, the stale gateway's log, the CPU sets after the unpause). In the roadmap: the Plan 6 row (6d3b executed, the runs and their result) and #157's outcome. Commit (docs), push.

---

## After this plan

- **Spec questions** for the next revision: how fast the LB must drop a silent node for the l.22 SLO (choice 1, *Found while writing*); a two-node upgrade with one spare runs the second node's whole upgrade at N−1; "a node upgrade stalls while Logic is at `minReplicas`" (#154.3, decided after the `drain` run); 6d3a's open questions (who does the force-delete fallback; a limit on mass tainting) and #154.2 (the spec's "stop the kubelet").
- Plan 6 then closes with its record; what follows is decided with the roadmap.

## Execution Notes

Executed 2026-11-29, subagent-driven (one implementer and one reviewer per task, a final whole-branch review on the most capable model, one fix wave, a scoped re-review). Commits: Task 1 `437183e`; Task 2 `7058758`; Task 3 `8f21f4f`; fix wave `645db75`, `0f0f4ff`. Tasks 1–3 gave the prototype's tree (`git diff proto-6d3b -- scripts` empty).

**Deviations from the plan's code (review-driven):**
- `645db75` (final review, decided by the user, #157 amended): the goroutine gate is per Logic pod growth ≤ 64 × its Kick targets + 100 (targets: distinct `target` labels of `goim_logic_kick_queue_depth`, recorded); `drain.sh` creates `logic-host.txt` before its loop and defaults the Logic reading to null; the kicker's detail adds its `failed` kinds (key `kicker`).
- `0f0f4ff`: the targets are read 20s after the pause, not with the 60s Kick reading: Logic deletes a target's series when it retires, ~60s after its last Kick.
- Parked (reviews, not blocking): `t3_population` divides by the rate (0 not guarded); fractional goroutine values skipped; `docker unpause`'s status not checked (`pause.log` shows it); on a failing drain path an empty first pod picks a wrong uncordon target (costs ≤ 120s); the target count is read once (a failed scrape fails the check, no retry); a Logic pod with no goroutine samples is not checked if the other has some.

**Dev checks:** `go vet ./...`, `make test` (race), `make test-scripts` green (one run under load showed one script-test failure once; two quiet reruns green, not reproduced); `scripts/tier3/lib_test.sh` 0 failures; the checks' dry run all true on the good run and all false on the bad run; 15 mutations caught (Tasks 1–3) plus the fix wave's.

**Host runs** (`2d78f7c`, both first time, both pass):
1. `nodeloss-20261129-172514`: **pass, all checks**, 336s. gw-0 on `goim-t3-worker5` (CPUs 8,20), paused after the ramp (150,000 online, login p99 27ms; `pre-handshake` 3,803 = `no_slot`, as 6d2).
   - Chain: Ready→Unknown 43s after the pause; IPVS dropped gw-0 at 43s (the same round); the out-of-service taint 129s after Unknown (gate ≥ 120); the old pod gone and the new gw-0 Ready on the spare `goim-t3-worker8` 146s after Unknown (gate ≤ 180; spec 2–3 min), 189s after the pause. The spare was pinned to 8,20.
   - Clients: 25,000 lost, all `pong-timeout`; first Ping 64s after the pause, after the LB dropped the pod (43s, choice 1); detection max 151s; back 25,000 of 25,000, `lost_from_detection` p99 19.8s (max 21.4s); backoff 0; end 31,200 on each survivor.
   - Kicks: 6,000 first attempts, 5,000 `ok`, 958 `timeout` (the victims on gw-0), 0 refused, 0 dropped; the survivors' Login p99 64ms against 32ms in the ramp (gate ≤ 2×); Logic goroutine growth 422 on both pods against 484 (6 targets). The kicker ended 6,000 online; 777 `handshake` and 101 `pre-handshake` failures on the way (its logins that IPVS sent to the frozen pod before 43s: the final review's R1, absorbed by the retries).
   - Recovery after unpause: node Ready 10s later, nodeguard removed the taint 1s after that, the stale gateway container gone 3s after the unpause; kindnet and kube-proxy on the node kept their uids and 0 restarts (not evicted: both tolerate the taint). `pods` 9 Ready, 0 restarts.
2. `drain-20261129-173054`: **pass, all checks**, 323s. Both `kubectl drain`s exit 0.
   - PDB: 111 one-second rounds, never fewer than 5 gateways Ready and not deleting; `disruptionsAllowed` 0 or 1.
   - Order: gw-0 evicted 2s in, drained 59s, Ready on the spare 61s; gw-1 evicted at 67s (after gw-0 Ready), drained 60s, then Pending until the uncordon (choice 6), back on its node `goim-t3-worker3`.
   - Clients: 54,938 lost, all `reconnect`; mark 1: 25,000 back, p99 4.98s; mark 2: 29,938 back, p99 5.89s; backoff 0; max open 30,004 (cap 37,500). The fresh gw-0 on the spare took gw-1's clients at ≤ 561/s with 5,008 `no_slot` refusals, as 6d2's normal drains.
   - Logic drain: exit 1 after 60s (`global timeout reached`, the evictions refused by the disruption budget), the same 2 Logic pods Ready in all 58 rounds, none deleting (#154.3: a node upgrade stalls while Logic is at `minReplicas`; spec question).
   - Uncordon: 6 gateways Ready, none cordoned. `pods` 9 Ready, 0 restarts.
