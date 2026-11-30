# Plan 98: Review Minors Cleanup Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Close the 25 open review minors that roadmap #161 (5) lists before sub-project 1 closes: fix 17 and a half, and record 7 and a half as "by design" once the user agrees.

**Architecture:** Five tasks, each small and independent:
- **Logic and its store** (Task 1, Go): the Redis pool covers the group slots (6c2c M1); two test hygiene fixes (6c2c M4, M5); the `login_queue_wait_seconds` help text (6c2c M6, second half).
- **nodeguard** (Task 2, Go): a round stopped by SIGTERM logs no ERROR (6d3a).
- **Tier 2 scripts** (Task 3): `failover` (6c2b M1, M2, M4, M5), `t2_lease` (same gap as 6c2b M4), `gwconns` (6c3, `stale`).
- **Tier 3 scripts** (Task 4): `t3_cluster_down` (6d1), `t3_steps` (6d2 M2), `smoke` (6d3a, spare chain), `nodeloss` and `drain` and `lib.sh` (6d3b, five items).
- **Record** (Task 5): the suites, the roadmap, this plan's *Execution Notes*.

**Tech Stack:** Go 1.27.1, go-redis v9.11.0, client-go v0.37.0 (all already in `go.mod`), bash, python3.

**Spec:** `docs/superpowers/specs/2026-10-03-connection-session-core-design-rev7.md`. No item changes a spec rule; each item is a review minor of a finished plan.

Inputs: roadmap #161 (5) (the list, checked 2026-11-30), and the source of each item:
- 6c2b: `2026-11-25-connection-session-core-06c2b-failover-scenario.md`, *Execution Notes*, "Deferred minors".
- 6c2c: `2026-11-25-connection-session-core-06c2c-stalled-shard-logins.md`, *Execution Notes*, "Minors, deferred"; *Review Focus* 4 and 5.
- 6c3: `2026-11-25-connection-session-core-06c3-gwconns-shard-load.md`, *Execution Notes*, Task 1's review; *Review Focus* 1.
- 6d1: `2026-11-25-connection-session-core-06d1-k8s-foundation.md`, *Execution Notes*, "Parked".
- 6d2: `2026-11-28-connection-session-core-06d2-rolling-restart.md`, *Execution Notes*, "Parked".
- 6d3a, 6d3b: `2026-11-28-...-06d3a-node-guard.md`, `2026-11-29-...-06d3b-node-loss-drain.md`, *Execution Notes*, "Parked".

## The 25 items and their dispositions

"Fix" = a task below changes it. "By design" = no change. The user agreed to every disposition below at the plan review (2026-11-30), and chose native execution (one implementer, a whole-branch review at the end) in a fresh session. 6d3b's sixth parked note (below) stays out.

| # | Item | Disposition | Where |
|---|---|---|---|
| 1 | 6c2b M1: a null `at_ms_since_renewal` (the worst time not reached) is recorded, not failed | Fix: `<phase>_failover` fails on null | Task 3 |
| 2 | 6c2b M2: the flow's `t2_sessions` overwrites main's raw files in `artifacts/` | Fix: a loadgen instance other than `main` writes `<inst>-` files | Task 3 |
| 3 | 6c2b M4: `P_lease` passes on an empty gateway map | Fix: the map must be non-empty (also in `t2_lease`) | Task 3 |
| 4 | 6c2b M5: `t2_sessions`' bulk `redis-cli` has no timeout | Fix: 60s per node | Task 3 |
| 5 | 6c2c M1: the 1s group bound also counts the wait for a pool connection (no `PoolSize`; 64 groups per master) | Fix: `PoolSize` = `-workers` + go-redis's default | Task 1 |
| 6 | 6c2c M2: shutdown drops batches waiting for tokens | By design: only at shutdown; the batcher drops its unsent queue then too, and the process ends | — |
| 7 | 6c2c M3: the slot map never shrinks; keys with no resolved master share `""` | By design: one channel per master address ever seen, bounded by the node count (3–6) | — |
| 8 | 6c2c M4: `TestLoginFreesItsWorkerBeforeTheStore` can hang if it fails before `close(gate.release)` | Fix: close in `t.Cleanup` | Task 1 |
| 9 | 6c2c M5: `silentRedis` calls `t.Cleanup` from its accept goroutine | Fix: one cleanup, registered before the goroutine | Task 1 |
| 10 | 6c2c M6: Login sends rejected entries while it holds the shared worker; `LoginQueueSeconds` includes the token wait | Half by design: a rejected result is a few bytes; `Send` blocks only on a full 64 KB flow-control window. Half fix: the metric's help text names the token wait | Task 1 |
| 11 | 6c3: ~1s of the delete phase in the pass window | By design: the gate (`pexpire` and the probe) does not see it; only the recorded `hgetall`/`sscan` numbers carry that second; the script comment says so | — |
| 12 | 6c3: `t2_sessions 0` never flags `stale` | Fix: the mark is the ramp's start | Task 3 |
| 13 | 6d1: the pod listing in `t3_cluster_down` has no timeout | Fix: `--request-timeout=20s` | Task 4 |
| 14 | 6d2 M2: no "before" IPVS weight sample per step | Fix: each step records `lb_before` (recorded, not gated) | Task 4 |
| 15 | 6d2 M7: the remote sampler loop outlives its `kubectl exec` | By design: the loop ends by itself at its SECONDS bound; it only writes into the probe pod's `/tmp` | — |
| 16 | 6d3a: the pod list is not paged | By design: a `List` without `Limit` returns every item; a few gateway pods and nodes | — |
| 17 | 6d3a: a SIGTERM during a round logs one ERROR | Fix: a cancelled round logs at INFO | Task 2 |
| 18 | 6d3a: one passing API error fails the smoke's `nodeguard` check | By design: strict by 6d3a's choice 8 | — |
| 19 | 6d3a: a Ready False → Unknown change restarts the countdown | By design: inherent to 6d3a's choice 1 (the time counts from the condition's `lastTransitionTime`) | — |
| 20 | 6d3a: the smoke's spare chain fails late (after its 120s wait) | Fix: no wait when the chain failed | Task 4 |
| 21 | 6d3b: `t3_population` does not guard a 0 rate | Fix: refuse RATE < 1 | Task 4 |
| 22 | 6d3b: fractional goroutine values skipped | Fix: parse as a number | Task 4 |
| 23 | 6d3b: `docker unpause`'s status not checked | Fix: `recovery` fails when it failed | Task 4 |
| 24 | 6d3b: a failing drain path can pick a wrong uncordon target | Fix: an empty first pod uncordons both nodes at once | Task 4 |
| 25 | 6d3b: the target count is read once | Fix: re-read while a pod is unanswered, up to 40s | Task 4 |

Not in #161's list: 6d3b's sixth parked note ("a Logic pod with no goroutine samples is not checked if the other has some"). This plan leaves it as it is.

## Global Constraints

- No spec rule changes. No scenario's gate changes, except items 1, 3, 23 (a check that passed on a broken reading now fails).
- No Tier 2 or Tier 3 run in this plan: the dev machine has no Docker. The script changes are checked by the script tests and `bash -n`; the next host run of each scenario uses them.
- Commits: STE style (imperative subject ~60 chars; short-sentence body; refs on their own line), ending with the session's Co-Authored-By line.
- Known flakes on the 2-core dev box (not this plan's): `scripts/tier2/lib_test.sh` "windows: two named windows pass", `internal/loadgen` `TestSDKResendsARefusedHandshake`. Re-run once before reading a failure there as real.

## Review Focus

1. **`<inst>-` artifact names (item 2).** `stack_failover_test.sh` calls `lg_in a t2_sessions 0` and `lg_in b …`: after the fix their files are `a-clients.json`, `b-clients.json`. A reader of `clients.json` or `sessions.txt` for a non-main instance would now miss it. Task 3 Step 1 greps for readers; the test checks main's names stay.
2. **`PoolSize` changes Logic's connection count (item 5).** Up to `-workers` + 10 × GOMAXPROCS connections per Redis node per Logic pod (64 + 20 on a 2-CPU pod), against 20 before. Redis's `maxclients` is 10,000; 3 Logic pods × 84 = 252 per node. go-redis opens them on demand (`MinIdleConns` 0).
3. **The ramp mark (item 12).** `login_ms` is the gateway's clock, the mark the script's; both on one host. A client that logs in again in the run is not `stale` (its `login_ms` is later), so the check can only fail on a session older than the ramp: a leftover from another run.
4. **`recovery` now fails on a failed unpause (item 23).** A failed unpause also leaves the node frozen, so `back_s` stays null and the check failed already in practice; the change makes the cause visible in the detail.
5. **The re-read of the Kick targets (item 25).** Targets retire after Kicks end; a read after ~40s may see fewer. The loop stops re-reading at 40s, and keeps the last reading.

---

### Task 1: Logic's Redis pool, two test fixes, a help text

**Files:**
- Modify: `cmd/logic/main.go:119-136` (`newRedis`), `cmd/logic/main.go:143` (its caller)
- Modify: `cmd/logic/main_test.go:40-58` (`TestRedisClientTimeouts`)
- Modify: `internal/logic/login_test.go:427-454` (`TestLoginFreesItsWorkerBeforeTheStore`)
- Modify: `internal/store/group_test.go:19-50` (`silentRedis`)
- Modify: `internal/gateway/metrics.go:104` (help text)

**Interfaces:**
- Produces: `newRedis(o options, groupWorkers int) redis.UniversalClient`. Nothing else uses it.

- [ ] **Step 1: The failing test (item 5)**

In `TestRedisClientTimeouts`, call `newRedis(o, 64)` (both calls) and add after each client's timeout check:

```go
want := 64 + 10*runtime.GOMAXPROCS(0)
if co.PoolSize != want { t.Fatalf("cluster: pool %d, want %d", co.PoolSize, want) }
// … and for the single client:
if so.PoolSize != want { t.Fatalf("single: pool %d, want %d", so.PoolSize, want) }
```

- [ ] **Step 2: Run it**

Run: `go test ./cmd/logic -run TestRedisClientTimeouts -count=1`
Expected: FAIL (build error: too many arguments to `newRedis`).

- [ ] **Step 3: Implement**

`newRedis(o options, groupWorkers int)`: set `PoolSize: groupWorkers + 10*runtime.GOMAXPROCS(0)` on both `redis.Options` and `redis.ClusterOptions`. Comment, one sentence each: each master's groups take up to `-workers` connections at once (store `GroupWorkers`); go-redis's default (10 per CPU) stays for the other calls, so a group never waits for a connection inside its 1s bound (6c2c M1). The caller in `run` passes `sc.Workers`.

- [ ] **Step 4: Run it**

Run: `go test ./cmd/logic -count=1`
Expected: `ok`.

- [ ] **Step 5: The two test fixes (items 8, 9)**

- `TestLoginFreesItsWorkerBeforeTheStore`: right after `gate` is made, `t.Cleanup(func() { close(gate.release) })`, as `TestLogoutFreesItsWorkerBeforeTheStore` does; remove the `close(gate.release)` at the end. (`gatedLogin` also ends its wait after 2s, but `newEnvWith`'s cleanup then waits for the stalled logins; the cleanup closes it first.)
- `silentRedis`: keep the accepted connections in a slice under a `sync.Mutex`; register one `t.Cleanup` before the accept goroutine starts that closes the listener and then every connection. The accept goroutine only appends; it calls no `t` method.

Run: `go test -race -count=3 ./internal/logic -run 'FreesItsWorker' && go test -race -count=3 ./internal/store -run 'Group|Silent|Stalled'`
Expected: `ok` twice.

- [ ] **Step 6: The help text (item 10, second half)**

`internal/gateway/metrics.go:104`, `login_queue_wait_seconds`: "A Login entry's wait in the gateway, its RPC's send minus recv_ms: the batcher's queue and the wait for inflight tokens." The field comment on line 36 says the same in short.

- [ ] **Step 7: Verify and commit**

Run: `go vet ./... && make test`
Expected: clean; every package `ok`.

```bash
git add cmd/logic internal/logic/login_test.go internal/store/group_test.go internal/gateway/metrics.go
git commit   # subject: "fix: size Logic's Redis pool for the group slots"
             # body: the pool, the two tests, the help text; refs "6c2c M1, M4, M5, M6. Roadmap #161." on their own line
```

---

### Task 2: nodeguard logs a stopped round at INFO

**Files:**
- Modify: `cmd/nodeguard/main.go:119-130` (`round`), `:205-221` (`setTaints`)
- Test: `cmd/nodeguard/main_test.go`

**Interfaces:**
- Produces: `logFailure(ctx context.Context, msg string, args ...any)` in `cmd/nodeguard/main.go`: `slog.Info(msg+" (stopped)", args...)` when `errors.Is(ctx.Err(), context.Canceled)`, else `slog.Error(msg, args...)`. A round's own `roundTimeout` gives `DeadlineExceeded`: that stays an ERROR.

- [ ] **Step 1: The failing test**

`TestStoppedRoundLogsNoError`: capture `slog` as `TestTaintsAtMostOneZoneShare` does (lines 201-202); a fake clientset whose `list nodes` reactor returns `context.Canceled`; call `g.round(ctx)` with a cancelled `ctx`. Assert the log has no `level=ERROR` and has `stopped`. A second case, ctx not cancelled and the same reactor error: the log has `level=ERROR` (a real API error still logs ERROR).

- [ ] **Step 2: Run it**

Run: `go test ./cmd/nodeguard -run TestStoppedRoundLogsNoError -count=1`
Expected: FAIL (`level=ERROR` in the first case).

- [ ] **Step 3: Implement** `logFailure` and use it for the three error logs: `list nodes`, `list gateway pods`, `taint not <what>`. The held-at-limit ERROR and the admin server's ERROR stay as they are.

- [ ] **Step 4: Run and commit**

Run: `go test -race ./cmd/nodeguard -count=1 && go vet ./cmd/nodeguard`
Expected: `ok`, clean.

Commit subject: "fix(nodeguard): log a round stopped by SIGTERM at INFO"; refs "6d3a review. Roadmap #161."

---

### Task 3: Tier 2 scripts

**Files:**
- Modify: `scripts/tier2/lib.sh` (`t2_sessions` ~l.692, `t2_lease` ~l.502)
- Modify: `scripts/tier2/failover.sh:376-378` (`_failover` check), `:397` (`_lease` check)
- Modify: `scripts/tier2/gwconns.sh:294` (before the ramp), `:382`
- Test: `scripts/tier2/lib_test.sh` (near l.355, the `t2_lease` block)

**Interfaces:**
- Produces: `t2_sessions MARK_MS` unchanged; its files are `clients.json`, `sessions.txt`, `sessions.err`, dir `sessions/` when `LG_INST` is `main`, else `$LG_INST-clients.json`, `$LG_INST-sessions.txt`, `$LG_INST-sessions.err`, dir `$LG_INST-sessions/`.

- [ ] **Step 1: Readers of the raw files (Review Focus 1)**

Run: `grep -rn 'clients\.json\|sessions\.txt\|sessions\.err\|/sessions\b' scripts --include=*.sh | grep -v 'scripts/tier2/lib.sh'`
Expected: no reader of a non-main instance's files. If one exists, it gets the `$LG_INST-` name in this task; record it in *Execution Notes*.

- [ ] **Step 2: The failing tests (item 3)**

In `lib_test.sh`'s `t2_lease` block:

```bash
expect "lease: no gateways" "$(t2_lease p '{}' 66 '{"lease_error": 0}')" "p_lease false"
```

- [ ] **Step 3: Run it**

Run: `scripts/tier2/lib_test.sh 2>&1 | grep -E 'no gateways|failures'`
Expected: the new line FAIL (`got [p_lease true]`).

- [ ] **Step 4: Implement**

- Item 3: `t2_lease`'s expression and `failover.sh`'s `_lease` expression start with `d["g"] and all(…)`.
- Item 1: `failover.sh`'s `${name}_failover` check passes only when `[ "$at_ms" != null ]` too; the detail is unchanged (it carries `at_ms_since_renewal`).
- Item 2: `t2_sessions` takes its names from `p=${LG_INST:-main}`: `n=""` if `$p = main`, else `n="$p-"`; the files above. The comment says why: a second instance's read must not overwrite main's (6c2b M2).
- Item 4: the bulk call becomes `STACK_REDIS_TIMEOUT=60 stack_redis_node_cli "$name" --raw <"$f" …`. A timed-out node leaves a short `.out`, and `t2_sessions_join` then prints null (its existing rule).
- Item 12: `gwconns.sh`: `ramp_ms=$(date +%s%3N)` right before `lg_start main …` (l.294); `sessions=$(t2_sessions "$ramp_ms")`. The header's `sessions` line says "found on gw-0 with login_ms at or after the ramp's start; none stale".

- [ ] **Step 5: Run the suites**

Run: `bash -n scripts/tier2/lib.sh scripts/tier2/failover.sh scripts/tier2/gwconns.sh && make test-scripts`
Expected: no syntax error; 0 failures (the known flake aside, see *Global Constraints*). `stack_failover_test.sh`'s "sessions: every client of a and b found after the failover" still gives `30,30` (it reads the printed JSON, not the files).

- [ ] **Step 6: Commit**

Subject: "fix(tier2): fail empty lease maps and unreached worst times"; body: the five changes, one sentence each; refs "6c2b M1, M2, M4, M5; 6c3 review. Roadmap #161."

---

### Task 4: Tier 3 scripts

**Files:**
- Modify: `scripts/tier3/lib.sh` (`t3_cluster_down` l.120; `t3_steps` ~l.399 and l.416; `t3_population` l.618; `t3_goroutines` l.748)
- Modify: `scripts/tier3/smoke.sh:73-77`
- Modify: `scripts/tier3/nodeloss.sh:99-101` (`recovery_check`), `:142`, `:166-167`
- Modify: `scripts/tier3/drain.sh:135-136`, `:176-183`
- Test: `scripts/tier3/lib_test.sh` (l.186 the steps block; l.391 the goroutines block)

**Interfaces:**
- Produces: `t3_steps` adds per step `lb_before`: the weight of the old address in the last round with the service before the deletion (`t < a`), null if there is none. Recorded, not gated.

- [ ] **Step 1: The failing tests**

```bash
# after l.187, steps fixture without LATE_IPVS: weight 1 at t=101
expect "steps: the old address's weight before the deletion" "$(get "$s" '[x["lb_before"] for x in d["steps"]]')" "[1]"
# goroutines: a value written as a float counts
printf '10.0.0.1 100\n10.0.0.1 1.5e+02\n' >"$tmp/grf.txt"
expect "goroutines: a float value counts" "$(get "$(t3_goroutines "$tmp/grf.txt")" '(d["growth"], d["samples"])')" "(50, 2)"
# population: a 0 rate is refused before loadgen starts
expect "population: rate 0 refused" "$( (lg_start() { echo started; }; t3_population 10 0 x) 2>&1; echo "rc=$?")" \
  "t3_population: RATE must be at least 1
rc=1"
```

- [ ] **Step 2: Run them**

Run: `scripts/tier3/lib_test.sh 2>&1 | grep -E 'lb_before|weight before|float value|rate 0|failures'`
Expected: the three new lines FAIL.

- [ ] **Step 3: Implement**

- Item 14: in `t3_steps`, `before = [r for r in seen if r["t"] < a]`; `"lb_before": before[-1]["ipvs"].get(o["ip"], 0) if before else None` beside `lb_out_s`. The function's header comment names `lb_before` with the others.
- Item 22: `t3_goroutines` reads `float(f[1])` in a `try`/`except ValueError: continue`, and stores `int(v)`; the empty value of the existing fixture (`10.0.0.2 ` has one field) is still skipped.
- Item 21: `t3_population` starts (before `T3_RAMP_T0` and `lg_start`) with `[ "$2" -ge 1 ] 2>/dev/null || { echo "t3_population: RATE must be at least 1" >&2; exit 1; }`.
- Item 13: `t3_cluster_down`'s `kubectl -n im get pods -o name` gets `--request-timeout=20s`, as its other calls have.
- Item 20: `smoke.sh`: the 60 × 2s wait for gw-0 on the spare runs only when the chain (`t3_spare_untaint && … && kubectl -n im delete pod gw-0 …`) succeeded: `if <chain>; then for …; done; fi`. The `spare` check after it is unchanged and fails on its own readings.
- Item 23: `nodeloss.sh:167` becomes `docker unpause "$node" >>"$T2_OUT/pause.log" 2>&1 && UNPAUSED=true || UNPAUSED=false`. `recovery_check` passes only when `$UNPAUSED = true` too; the detail adds `"unpaused": $UNPAUSED`.
- Item 25: `nodeloss.sh:142` re-reads while a value is null: `[ "$s" -ge 20 ] && { [ "$TG" = null ] || { [ "$s" -le 40 ] && [ "$(lg_true - 'None in d.values()' <<<"$TG")" = true ]; }; } && TG=$(t3_kick_targets …)`. The header's `TG` line says "at 20s, read again while a pod is unanswered, up to 40s".
- Item 24: `drain.sh`: when `fpod` is empty (`first` never set: a failing path), `fnode=""`, `spod=""`, `snode=""`; the uncordon step runs `kubectl uncordon "$T3_LOGIC_NODE" "$na" "$nb"` at once and skips the 120s wait for the second pod. The `uncordon` check then fails on its `spod` test, as the run failed already. A comment names the case (6d3b review).

- [ ] **Step 4: Run the suites**

Run: `bash -n scripts/tier3/*.sh && scripts/tier3/lib_test.sh && make test-scripts`
Expected: no syntax error; 0 failures.

- [ ] **Step 5: Commit**

Subject: "fix(tier3): close the parked review minors"; body: one sentence per change; refs "6d1, 6d2 M2, 6d3a, 6d3b reviews. Roadmap #161."

---

### Task 5: Record

**Files:**
- Modify: `docs/superpowers/plans/2026-10-07-connection-session-core-00-roadmap.md` (#161, and a new numbered choice for the user's dispositions if any differ from the table)
- Modify: this plan's *Execution Notes*

- [ ] **Step 1: The whole suite**

Run: `go vet ./... && make test && make test-redis-local && make test-scripts`
Expected: clean; all `ok`; 0 script failures (known flakes re-run once).

- [ ] **Step 2: Record**

- *Execution Notes* (this plan): the commits per task, any reader found in Task 3 Step 1, the suite results, deviations.
- Roadmap #161 (5): "done 2026-MM-DD, `98-cleanup`: 17 fixed and the M6 help text; by design (decided by the user at the plan review): items 6, 7, 10 (first half), 11, 15, 16, 18, 19". The order line stays: next the Mac run, then the record and the README.

- [ ] **Step 3: Commit and push**

Subject: "docs: record the review minors cleanup"; refs "Roadmap #161." Push `feat/sp1-closeout`.

---

## Execution Notes

Executed 2026-11-30 natively (superpowers:executing-plans), on `feat/sp1-closeout`.

- Task 1: `0368036`. One deviation: `TestLoginFreesItsWorkerBeforeTheStore` registers `close(gate.release)` right after `newEnvWith`, not right after `gate` is made. `t.Cleanup` runs last-in first-out, so only this place closes the gate before `srv.Stop`, as Step 5 says it should.
- Task 2: `cd578fa`.
- Task 3: `ab96c15`. Step 1 found no reader of a non-main instance's raw files: `reconnect_test.sh` reads its own fixtures; `stack_cluster_test.sh` reads main's `sessions/`.
- Task 4: `65e5f44`.
- Suites at `65e5f44`: `go vet ./...` clean; `make test` all `ok`; `make test-redis-local` all `ok`; `make test-scripts` 0 failures. The known flake "windows: two named windows pass" failed once in Task 3 and passed on the re-run.
- Final review (a fresh reviewer): no Critical or Important finding. Its first minor was graded up and fixed: the Kick-target re-read in `nodeloss` replaced the whole reading, so a pod answered at 20s could turn null in a later read and fail the goroutine check. `t3_kick_targets_merge` now keeps each answer and fills only the null pods (test "kick targets merge", red then green; `make test-scripts` 0 failures). Deferred minors: `silentRedis` can leave one connection open when one is accepted during the cleanup; `lb_before` gives 0, not null, for an address missing from IPVS (recorded only); `t3_goroutines` does not catch `OverflowError` for an `inf` value (a gauge never reports it).
- - No Tier 2 or Tier 3 run (no Docker on the dev machine). The next host run of each scenario uses the changed scripts.
