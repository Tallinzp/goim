# Messaging Core Plan 6c2 — Loadgen Messaging Mode: the Dev-Box Probe Phase — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `make test-load-probe` gets a fourth phase that runs loadgen's messaging mode (plan 6c1) end to end on a real `stack.sh` stack with `msg` and the sharded MongoDB of plan 6a, then restarts loadgen with the same uid prefix, and checks that messages flow, nothing is duplicated or lost, and the start-up re-pull is counted and not timed. Plan 6c is then done.

**Architecture:** One task. `scripts/load-probe.sh` keeps phases 1–3 as they are. After phase 3's `stack_down`, phase 4 starts the stack again in the same `STACK_DIR` with `STACK_MSG=1` (1 member per replica set, 0.25 GB cache per `mongod`), runs loadgen `msgrun` (300 clients, 120s of sends), reads `msg`'s Notify call histogram, runs loadgen `msgrestart` with the same uid prefix (40s), and stops the stack. The checks read the result JSON's `messaging` part (plan 6c1's `MsgStats`).

**Tech Stack:** bash, python3 (`lg_json`), `scripts/stack.sh` (`STACK_MSG`, `STACK_MONGO_MEMBERS`, `STACK_MONGO_CACHE_GB`, `STACK_MONGOD`, `stack_metric`), `scripts/loadgen.sh` (`lg_start`, `lg_wait_online`, `lg_stop`, `lg_json`), the pinned MongoDB 8.3.17 (`make mongod`).

**Spec:** `docs/superpowers/specs/2026-12-11-messaging-core-06c-loadgen-messaging-design.md` (*the design*), section *Dev-box probe*. Plan 6c1 (`docs/superpowers/plans/2026-12-11-messaging-core-06c1-loadgen-messaging.md`) built everything this phase runs; read its *Interfaces* for `MsgStats` and `EndCheck`. Roadmap: `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md`, row 6.

**Branch:** `feat/sp2-6c`, after plan 6c1 is executed and recorded.

**Runs where:** the dev box (2 cores, about 1.2 GB free, no Docker).

## Global Constraints

- Phases 1–3 keep their steps, numbers and checks. Only the header comment, the stack settings of phase 4, and the closing line change around them.
- Dev-box MongoDB (design, *Dev-box probe*): `STACK_MSG=1`, `STACK_MONGO_MEMBERS=1`, `STACK_MONGO_CACHE_GB=0.25` (MongoDB's minimum; the default 0.5 GB × 3 `mongod` exceeds the free memory). This starts 2 shards, the config server set and one `mongos`, as in 6a's `stack_msg_test.sh`.
- Load (builder's call, within the dev box): 300 clients at `-rate 100`, `-send-every 5s`, the default mix (`-one2one 0.5`, `-group-size 10`, `-body-bytes 100`): about 60 sends/s, 30 groups. 120s of sends, then a restart run of 40s (the SDK's start-up catch-up runs within the 20s storm window).
- No latency threshold. The latencies are printed for the record only; dev-box numbers are not performance (design, anti-goals).
- `make test-load-probe` needs `mongod` now: the Makefile passes `STACK_MONGOD=$(MONGOD)`. Without it phase 4 fails with the hint `make mongod`; phases 1–3 still run first.
- No `while pgrep` wait loops. Waits use `lg_wait_online`, `lg_wait`, `sleep` and `lg_stop`, as the existing phases do.
- `make test`, `make test-local`, `make test-scripts` and `go vet ./...` stay green.
- Commits: STE style (imperative subject ~60 chars, short sentences, refs on their own line), ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

The inputs most likely to bite a user that the design implies but does not spell out. Each one has a check or a step in Task 1.

1. **A machine without `mongod`** (the dev box before `make mongod`). Expected: phases 1–3 run and pass; phase 4 fails at once with `stack: ... not found (make mongod)` in its FAIL line, and the probe exits 1. → Step 4.
2. **Phase 3 killed `gw-1` on purpose.** Expected: phase 4's health check sees only phase 4's processes (`stack_up` removes the old `exit-status`), so the killed gateway does not fail it. → check "msg: processes stopped cleanly".
3. **The restart run with the same uid prefix.** Expected: no group created again, history re-pulled and counted, none of it timed. → check "msg-restart: history re-pulled, not timed, groups reused".
4. **The end check inside `lg_stop`'s 60s wait.** Expected: loadgen writes the result after its end check (at most 30s) and exits 0; `lg_stop` never needs its SIGKILL. → checks "msg: loadgen exited 0" and "msg-restart: loadgen exited 0".
5. **Memory pressure on the dev box** (4 MongoDB processes, the stack and 300 SDK clients in about 1.2 GB). Expected: failed or skipped sends show in the printed line and in the Execution Notes, never as a silent pass; the group and gap checks still hold. → Step 3 records `pswpin` and the printed line.

---

## File Structure

| File | Responsibility |
|---|---|
| `scripts/load-probe.sh` | phase 4: the messaging stack, two loadgen runs, the checks |
| `Makefile` | `test-load-probe` passes `STACK_MONGOD=$(MONGOD)`; its comment names phase 4, `make mongod`, and the new run time |

---

### Task 1: Phase 4 of the load probe

**Files:**
- Modify: `scripts/load-probe.sh`, `Makefile` (`test-load-probe`), this plan (*Execution Notes*), the roadmap (row 6)

**Interfaces:**
- Consumes: plan 6c1's loadgen flags `-send-every`, `-one2one`, `-group-size`, `-body-bytes` and the result's `messaging` object (`groups_created`, `groups_failed`, `sends_ok`, `sends_failed`, `skipped`, `received`, `pulls`, `repull_msgs`, `repull_pulls`, `duplicates`, `timed_before_start`, `ack_to_body_inline`, `ack_to_body_pulled`, `ack_to_body_catchup`, `end_check` with `done`, `unsynced`, `caught_up`, `gap_convs`, `gap_msgs`, `ms`); plan 6c1's `goim_msg_notify_rpc_seconds`; plan 6a's `STACK_MSG` settings; `stack_up`, `stack_down`, `stack_health`, `stack_snapshot`, `stack_metric`; `lg_start`, `lg_wait_online`, `lg_stop`, `lg_json`, `LG_STATUS`.
- Produces: phase 4 of `make test-load-probe`; its two result files `artifacts/loadgen-msgrun.json` and `artifacts/loadgen-msgrestart.json`; the snapshot `artifacts/msg/`. Plans 6d–6g copy its loadgen arguments and checks for the Tier 2 host.

- [ ] **Step 1: Write phase 4** after phase 3's health check and before the closing line. In the checks below, `m` is `d["messaging"]` of the current result (`lg_json`). Each check is a `check NAME BOOL DETAIL` line, as in phases 1–3.
  - Header comment: add item 4 in the style of items 1–3: "msg (messaging core plan 6c): the stack again with msg and the sharded MongoDB (1 member per set, 0.25 GB cache); 300 SDK clients send every 5s, half one-to-one, half to groups of 10, for 120s; then loadgen again with the same uid prefix for 40s: messages flow, no duplicate, no gap at the end; after the restart the start-up history is re-pulled and counted, never timed, and no group is created again". The usage line names `make mongod`.
  - Stack: set `STACK_MSG=1 STACK_MONGO_MEMBERS=1 STACK_MONGO_CACHE_GB=0.25` as shell variables (the script sources `stack.sh`; `stack_up` reads them). `stack_up 2>"$STACK_DIR/stack-up-msg.err"`; on failure `bad "msg: $(cat "$STACK_DIR/stack-up-msg.err")"` and skip the rest of phase 4 (the closing line still runs). On success `ok "msg: stack with msg and MongoDB Ready"`.
  - Run 1: `lg_start msgrun -mode sdk -clients 300 -rate 100 -uid-prefix msgp -send-every 5s`. Checks:
    1. "msg: 300 online" — `lg_wait_online 300 60`.
    2. Then `sleep 120`, `stack_snapshot msg`, and read `notify=$(stack_metric msg goim_msg_notify_rpc_seconds_count 'result="ok"')` before `lg_stop`.
    3. "msg: loadgen exited 0" — `LG_STATUS` is 0.
    4. "msg: 30 groups, sends both ways" — `m["groups_created"] == 30 and m["groups_failed"] == {} and m["sends_ok"].get("one2one", 0) > 0 and m["sends_ok"].get("group", 0) > 0`.
    5. "msg: inline deliveries timed" — `m["received"].get("inline", 0) > 0 and m["ack_to_body_inline"]["n"] > 0`.
    6. "msg: no duplicates" — `m["duplicates"] == 0`.
    7. "msg: no gaps at the end" — `m["end_check"]["done"] and m["end_check"]["unsynced"] == 0 and m["end_check"]["gap_msgs"] == 0`; the detail prints `m["end_check"]`.
    8. "msg: the Notify call histogram has samples" — `notify` is a number above 0.
    9. Print one line, not a check: sends ok, failed and skipped; received by kind; pulls by cause; pulls per live message (`sum(m["pulls"].values()) / sum(m["received"].values())`, 2 decimals, `n/a` when no message); p50/p99/max of each of the three `ack_to_body_*`; `end_check.ms` and `caught_up`.
  - Run 2 (restart): `lg_start msgrestart -mode sdk -clients 300 -rate 100 -uid-prefix msgp -send-every 5s`. Checks:
    10. "msg-restart: 300 online" — `lg_wait_online 300 60`; then `sleep 40`; `lg_stop`.
    11. "msg-restart: loadgen exited 0".
    12. "msg-restart: history re-pulled, not timed, groups reused" — `m["repull_msgs"] > 0 and m["repull_pulls"] > 0 and m["timed_before_start"] == 0 and m["groups_created"] == 0`.
    13. "msg-restart: no duplicates, no gaps" — `m["duplicates"] == 0 and m["end_check"]["done"] and m["end_check"]["unsynced"] == 0 and m["end_check"]["gap_msgs"] == 0`.
    14. Print one line: `repull_msgs`, `repull_pulls`, `pulls`, the three `ack_to_body_*` p50/p99/max.
  - Stop: `stack_down`; check 15 "msg: processes stopped cleanly" — `stack_health` prints nothing.
  - `Makefile`: `test-load-probe` becomes `STACK_REDIS_SERVER=$(REDIS_SERVER) STACK_MONGOD=$(MONGOD) scripts/load-probe.sh`; its comment adds "then sdk with messaging on a stack with msg and the sharded MongoDB (messaging core plan 6c)", "needs mongod (make mongod)", and the run time measured in Step 3 in place of "about 2 minutes".

- [ ] **Step 2: Check the script without running it.**
Run: `bash -n scripts/load-probe.sh` → no output.
Run: `git diff -U0 scripts/load-probe.sh | grep '^-' | grep -v '^---'` → only the header comment's usage line and nothing in the bodies of phases 1–3.

- [ ] **Step 3: Run the probe** (nothing else running; first `make redis-server mongod` if the binaries are missing).
Run: `T=$(mktemp -d); grep pswpin /proc/vmstat; /usr/bin/time -v make test-load-probe 2>"$T/time.txt"; echo "rc=$?"; grep pswpin /proc/vmstat; grep -E 'Elapsed|Maximum resident' "$T/time.txt"`
Expected: every line `ok`, `load-probe: all passed`, `rc=0`. Write down the wall time, the `pswpin` rise, the two printed `msg` lines, and the run's `skipped` and `sends_failed` in the Execution Notes.
A failed check: keep the run directory (`PROBE_KEEP=1`), read `logs/loadgen-msgrun.log`, `logs/msg.log` and the result JSON, and debug (superpowers:systematic-debugging). A fault in loadgen or the SDK gets a failing Go test first (in the style of plan 6c1). If `pswpin` rose a lot and the failures are timeouts (`sends_failed["timeout"]`, `groups_failed`), lower the load once (`-clients 200`, and 20 groups in check 4), rerun, and record both runs and the reason.

- [ ] **Step 4: Check Review Focus 1** (no `mongod`).
Run: `STACK_REDIS_SERVER=$(command -v redis-server || echo .cache/redis/bin/redis-server) STACK_MONGOD=/nonexistent/mongod scripts/load-probe.sh; echo "rc=$?"`
Expected: phases 1–3 `ok`; one `FAIL msg: stack: /nonexistent/mongod or its mongos not found (make mongod)`; no other phase-4 line; `load-probe: 1 failed`; `rc=1`.

- [ ] **Step 5: Run the other gates.**
Run: `make test-scripts` → PASS (its scripts source `stack.sh` and `loadgen.sh`, which this plan does not change; the run proves that).
Run: `make test` and `go vet ./...` → PASS.

- [ ] **Step 6: Commit**

```bash
git add scripts/load-probe.sh Makefile
git commit -m "test: add a messaging phase to the load probe" \
  -m "Phase 4 starts the stack with msg and the sharded MongoDB. 300 SDK clients send for 120s, and loadgen runs again with the same uid prefix. It checks that messages flow without duplicates or gaps, and that the start-up history is re-pulled but not timed. make test-load-probe now needs mongod." \
  -m "Refs: messaging core plan 6c2, Task 1" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

- [ ] **Step 7: Final review** of the whole branch (6c1 and 6c2) by one fresh reviewer (superpowers:requesting-code-review); fix critical and important findings, each with a test or a check that failed first; list the minors.

- [ ] **Step 8: Record.** Replace the *Execution Notes* placeholder below with: the date, the commits, the probe run (wall time, `pswpin` rise, peak RSS, the printed lines, any lowered load and why), the Step 4 result, the other gates with wall times, the review's result, decisions made while executing, and anything not verified. In the roadmap, row 6 status: replace the `6c1 done (...)` entry with `6c done (<date>, <commit>)`, and leave "6b, 6d–6g to write". Commit — subject `docs: record plan 6c2 of the messaging core`. Do not merge or push: the user decides.

---

## Decisions this plan makes (for the user's review)

1. **Phase 4 reuses the probe's `STACK_DIR` and port base** after phase 3's `stack_down`. `stack_up` starts MongoDB fresh there (6a, "a reused STACK_DIR starts fresh"), and the logs of phases 1–3 stay for a failed run.
2. **300 clients, a send every 5s, 120s, then a 40s restart.** About 60 sends/s and 300 notifies/s through the sharded MongoDB on 2 cores; 120s gives each client about 24 sends after its ramp; 40s covers the 20s storm window of the start-up catch-up.
3. **No `mongod` is a phase-4 failure, not a skip.** The probe is the dev-box gate of 6c; a silent skip would let it pass without the messaging path. `stack_msg_test.sh` skips because `make test-scripts` also runs on machines without MongoDB.
4. **The restart checks `groups_created == 0`.** It proves the creator found its group from the first run, which 6d–6g rely on when they run a scenario with a fixed uid prefix.

## Not verified here

- Any number as performance: the dev box has 2 cores. Plan 6d runs the load on the Tier 2 host.
- Several loadgen instances with messaging on one stack (6f, 6g).
- Messaging with failures (`/kill`, `/reset`, MongoDB failover): 6e–6g.

## Execution Notes

Executed 2026-12-11 on `feat/sp2-6c` after 6c1 (base `3bac1ac`), subagent-driven.

**Commits:** `5bcbd28` phase 4 in `scripts/load-probe.sh` and `STACK_MONGOD` in the Makefile target; `aa940d4` review fix (phase 1–3 stack logs moved to `logs-1-3` before phase 4, as decision 1 says).

**Probe runs** (dev box, 2 cores; not performance). Both runs used 300 clients; the load was not lowered.
- First run (`5bcbd28` before two echo-only edits): all passed, wall 4:19, `pswpin` +1918 pages (about 7.5 MB), largest single process RSS 486 MB. Phase 4: sends ok group 3616, one2one 3722, none failed or skipped; received inline 36127, pulled 138; pulls per live message 0.01; inline p50/p99/max 27/67/164 ms, pulled 58/190/190 ms. Restart: 43904 history messages re-pulled in 900 pulls, 0 groups created, 0 duplicates, 0 gaps, 0 timed before start; inline 27/364/611 ms, pulled 464/1212/1374 ms, catchup 369/912/912 ms. End check 2230 ms, 300 clients, 0 unsynced.
- Rerun at `aa940d4` (the committed script): all passed, rc 0, wall 259 s, `pswpin` +13726 pages (about 54 MB). Phase 4: sends group 3695, one2one 3636; inline 36737, pulled 154; pulls per live message 0.01; inline 26/66/159 ms, pulled 53/174/179 ms. Restart: 44522 re-pulled in 900 pulls; inline 26/162/282 ms, pulled 184/465/501 ms, catchup 140/222/222 ms. `logs-1-3` present.
- Phases 1–3 passed in both runs with their results unchanged (6c1's anti-goal: messaging off keeps `sdk` mode as it was).
- The restart's latencies are higher: the re-pull of about 44k history messages runs at the same time on 2 cores.

**Step 4** (no `mongod`): phases 1–3 ok, then one FAIL "msg: stack: /nonexistent/mongod or its mongos not found (make mongod)", `load-probe: 1 failed`, rc 1, 1m15s.

**Other gates:** `make test-scripts` 235 s, `go vet ./...` 2 s, `make test` 106 s, all rc 0.

**Pre-flight:** 3 findings, ruled: memory is tight (about 1.5 GB needed, 1.2 GB free), keep 300 clients and lower only on swap; the trailer names the model that wrote the code; check 8 guards a `null` metric.

**Review** (one review as task and final review; 6c1 had its own whole-branch review): 0 critical, 0 important, 3 minors. Minor 1 (phase 4 truncated the phase 1–3 stack logs) fixed in `aa940d4`. Minor 2: the comment rewrap removed 3 lines where Step 2 expected 1 (harmless). Minor 3: a failed online wait still sleeps its 120 s or 40 s, as in phases 1–3.

**Not verified:** anything on the Tier 2 host.
