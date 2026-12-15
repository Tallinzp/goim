---
spec: docs/superpowers/plans/2026-12-15-messaging-core-06d1-measurement.md
design: docs/superpowers/specs/2026-12-12-messaging-core-06d-steady-load-design.md
date: 2026-12-15
mode: spec
target_commit: dcd2633
diaboli_model: claude-opus-5-5
objections:
  - id: O1
    category: risk
    severity: important
    claim: "The command monitor makes the driver copy every msg MongoDB command, so 6d2's msg per-core figure includes an observer cost that nobody measures or states."
    evidence: "driver v2.10.1 x/mongo/driver/operation.go:2150-2193 and :182-230 (redactStartedInformationCmd); plan Task 3 Step 3"
    disposition: pending
    disposition_rationale: null
  - id: O2
    category: implementation
    severity: important
    claim: "The two write-conflict tests depend on a fixed 300 ms race window, so on the 2-core dev box under -race they can see no conflict and stop the session."
    evidence: "plan Task 1 Step 1b"
    disposition: pending
    disposition_rationale: null
  - id: O3
    category: specification quality
    severity: important
    claim: "The summary drops counters with a zero delta, so a window with no retries has no retry key at all; this undoes the pre-created zero series."
    evidence: "plan Task 5 Interfaces, summary JSON; Review Focus 5; Decision 5"
    disposition: pending
    disposition_rationale: null
  - id: O4
    category: risk
    severity: important
    claim: "The background sampler keeps a copy of STACK_PIDS from when it started. After any restart, it reads the old PID, so it loses that process's CPU. The plan says 6e and 6f reuse the sampler across restarts."
    evidence: "scripts/stack.sh:130, :610; plan Review Focus 2, Decision 9, Task 5 Step 3"
    disposition: pending
    disposition_rationale: null
  - id: O5
    category: specification quality
    severity: minor
    claim: "An opcounter rate with skipped steps is divided by the whole window, so the fixture makes an understated rate a requirement."
    evidence: "plan Task 5 Step 1, check 4"
    disposition: pending
    disposition_rationale: null
  - id: O6
    category: risk
    severity: minor
    claim: "The sampler is not pinned and its own CPU is not recorded. On the host it can run on the loadgen or server CPU sets, and nothing records that cost."
    evidence: "plan Task 5 Step 3; scripts/loadgen.sh:111; design Anti-goals"
    disposition: pending
    disposition_rationale: null
  - id: O7
    category: risk
    severity: minor
    claim: "If the sampler loop dies, nothing reports it. stack_sample_stop and the summary do not show missing ticks."
    evidence: "plan Task 5 Interfaces (stack_sample_stop), Step 3"
    disposition: pending
    disposition_rationale: null
  - id: O8
    category: scope
    severity: minor
    claim: "The summary is unfiltered, and the report file holds result.json as raw text, so 6d2's report (one summary per window) can get very large."
    evidence: "scripts/tier2/lib.sh:15, :194; plan Decision 11, Task 5 Interfaces"
    disposition: pending
    disposition_rationale: null
  - id: O9
    category: specification quality
    severity: minor
    claim: "The 11000 run hides its exit code behind grep and loses its log. The record does not name the run conditions, so a dev-box null result can look like it settles plan 1's question."
    evidence: "plan Task 6 Step 1, Step 4; internal/msgstore/send_test.go:81-83; shard_test.go:59"
    disposition: pending
    disposition_rationale: null
  - id: O10
    category: specification quality
    severity: minor
    claim: "busy_cores has no definition, and the cpu-set fixture is not scaled by CLK_TCK. One natural formula fails the check."
    evidence: "plan Task 5 Step 1 (cpu-set.txt fixture, check 5)"
    disposition: pending
    disposition_rationale: null
---

# Objections: plan 6d1 (measurement)

Target: `docs/superpowers/plans/2026-12-15-messaging-core-06d1-measurement.md` (commit `dcd2633`).
Design: `docs/superpowers/specs/2026-12-12-messaging-core-06d-steady-load-design.md`, section *6d1*.
Counts: 0 critical, 4 important, 6 minor.

I checked these facts against the code, and they are true:

- The driver passes the caller's context values to the monitor for the commit. In `mongo/session.go:217`, `CommitTransaction` gets `newBackgroundContext(ctx)`. `Value` forwards to the caller's context (`mongo/background_context.go:32`). The operation calls `CommandMonitor.Started(ctx, …)` (`x/mongo/driver/operation.go:2193`).
- The per-call tally is sound when transactions run at the same time. Each `Send` or `Group` has its own context and tally. The callback, the commit and `Started` all run on the caller's goroutine.
- Line references are correct: `send.go:63-88`, `group.go:51-80`, `fanout.go:112-132`, `index.go:36-48`.
- These exist: `stack_admins`, `stack_ticks`, `stack_redis_node_cli` and `STACK_REDIS_TIMEOUT`.
- `shards` has `listShards` and `parseShard`. `stack_build` builds `shards`. mongos is at base + 40.
- The dashboard series names are right: `goim_msg_groups_total`, and `goim_gateway_msg_requests_total` with `cmd="group"`.
- The dev box has python3 3.12.3 and `mongod` v8.3.17. lib.sh already needs python3, so the host has it too.

---

## O1 — risk — important — The command monitor copies every msg command

**Claim.** Task 3 installs `msgstore.CommandMonitor()` on msg's only MongoDB client. The callback reads only `CommandName`. But the driver builds the full event before it calls the callback, and that event holds a copy of the command. The copy happens for every command: dedup `find`, `findAndModify`, the message `insert` (body up to 6 KB), every fan-out bulk update (one entry per member), pulls, syncs and read marks. 6d2 divides msg's rates by msg's CPU to get per-core throughput (design, *Extrapolation*). That figure would then include a monitoring cost that production may not have. The plan does not name, measure or label this cost.

**Evidence.**
- `x/mongo/driver/operation.go:2150-2151`: `canPublishStartedEvent` is true when `CommandMonitor.Started != nil`.
- `operation.go:2182-2193`: `started := &event.CommandStartedEvent{Command: redactStartedInformationCmd(info), …}` is built before `op.CommandMonitor.Started(ctx, started)`.
- `operation.go:182-230`: `redactStartedInformationCmd` makes "a copy of the command". If the command has type-1 payloads (insert, update or bulk-write documents), it turns them into a new BSON array.
- Plan Task 3 Step 3: `options.Client().ApplyURI(o.mongoURI).SetMonitor(msgstore.CommandMonitor())`, always on.
- The plan says itself that `commit_unknown` cannot be made to happen on the dev box (*Not verified here*). So we pay the cost on every command for a cause we have never seen.

**Proposed fix.** Pick one:
(a) A `msg` flag that installs the monitor, for example `-count-commit-retries`. 6d2 states whether it was on. The steady phase runs with the flag in the setting that 6d2 reports.
(b) Keep the monitor always on. Add a Go benchmark of `Send` with and without the monitor against the local replica set. Record the allocation and CPU difference in the Execution Notes, so that 6d2 can label its msg figure.
Either way, *For 6d2* should say that the monitor is on.

**Cost if ignored.** The msg per-core figure and the full-scale core estimate contain a hidden cost. Nobody can tell its size later without another host run.

---

## O2 — implementation — important — The write-conflict tests use a 300 ms race window

**Claim.** Step 1b: "a goroutine runs a second `Send` … after 300 ms the holder commits." For a conflict, the second `Send` must reach the head's `findAndModify` within 300 ms of the goroutine's start. On the 2-core dev box this can fail. Reasons: `-race` slows each step, the goroutine may start late, and `make test-mongo-cluster-local` runs the same test through mongos. There, the first transaction on a new database also refreshes the routing table. If the second `Send` arrives after the commit, it sees no conflict. The plan then says "stop and report it (do not weaken the assertion)". So one slow scheduling turn stops the session. The test does not depend on how the server behaves; it depends on a timer.

**Evidence.**
- Plan Task 1 Step 1b, quoted above. The Global Constraints set the 100 ms floor because of the 2 cores.
- `internal/msgstore/group_test.go:132-160` and `send_test.go:81-150` are the existing concurrent tests. They avoid timers because they use many goroutines that race each other.
- Driver backoff: `backoffInitial = 5ms`, `backoffMax = 500ms` (`mongo/session.go:32-33`). Once a conflict happens, retries are frequent, so the first conflict is the only fragile event.

**Proposed fix.** Commit the holder when the first conflict has been seen, not after a fixed time. `retryLog` signals a channel on its first `write_conflict`. The holder waits on that channel for at most 10 s, then commits. If the 10 s pass, the test fails and says no conflict was seen. This keeps the "do not weaken" rule, and the test can no longer flake because of timing.

**Cost if ignored.** The tests flake in Task 1 Step 6, in the `make test-mongo-cluster-local` gate, or in a later plan's gate. The session stops on a false "no conflict" report.

---

## O3 — specification quality — important — The summary drops zero-delta counters

**Claim.** Decision 5 and Review Focus 5 create the 8 retry series at 0, "so a window's delta is 0, not missing". But the summary rule in Task 5 *Interfaces* says: "Counters are series whose name … ends in `_total`, `_count` or `_sum`, *with a nonzero delta*". A steady window with no retries, the normal case, has no `goim_msg_txn_retries_total{…}` key in `counters.msg`. The same is true for `sends_failed`-like counters in `counters.gw-I`. 6d2 and 6d3 must then treat "missing" as 0. A missing key also has a second meaning: the source was not scraped. With this rule the two cases look the same, and the pre-created series do not help.

**Evidence.** Plan Task 5 *Interfaces*, the summary JSON paragraph. Review Focus 5: "the retry series are there at 0 … so a window's delta is 0, not missing". Live check 3 greps only the raw file, not the summary.

**Proposed fix.** Keep every counter series that was seen in both edge ticks, also when the delta is 0. If size matters, drop zero deltas only outside `goim_*` (see O8). Add a fixture check: a counter with a constant value appears with `{"delta": 0, "per_s": 0}`. A source with no samples shows up only in `missed`.

**Cost if ignored.** 6d2's verdict code has to guess about missing keys. Each `.get(k, 0)` hides a scrape gap. This is the silent gap that Review Focus 3 says must not happen.

---

## O4 — risk — important — The sampler keeps the PIDs it saw at start

**Claim.** `stack_sample_start` runs `while :; do … stack_sample_tick …; done` in the background (Task 5 Step 3). That is a subshell, so it has a copy of `STACK_ORDER` and `STACK_PIDS` from the moment it started. Later changes in the parent shell never reach it. These include `stack_redis_restart` (`stack.sh:610`), any later `stack_start` (`stack.sh:130` sets `STACK_PIDS[$name]=$!` in the parent only), and `stack_forget`. After a restart, the sampler reads `/proc/<old pid>/stat`. It writes a `cpu-NAME` miss on every tick, or the CPU of an unrelated process if the PID is reused. The plan says 6e and 6f reuse the sampler for failovers and kills (Review Focus 2 and 3, Decision 9: "6e reuses it in a failover"). It also says "a process restarts … inside a window" is covered. But only the counter-reset rule of the summary is tested, and only with fixtures.

**Evidence.**
- `scripts/stack.sh:121-133`: `stack_start` updates the arrays in the calling shell.
- `scripts/stack.sh:610`: `stack_redis_restart` exists today.
- Plan Task 5 Step 3: the loop takes "every `STACK_ORDER` process".
- Plan *Not verified here*: "The sampler across a failover or a process kill (6e, 6f): only the summary rules are fixture-tested."

**Proposed fix.** One of these:
(a) `stack_start` also writes `$STACK_DIR/pids/NAME`, and each tick reads that directory, not the arrays.
(b) Say in the header and in *For 6d2/6e* that a restart needs `stack_sample_stop`, then `stack_sample_start`, and keep the 6e and 6f reuse claim out of Review Focus 2.
For (a), add a live check: restart Redis in the dev-box run and see that `cpu-redis` has the new PID after the restart.

**Cost if ignored.** 6e, 6f and 6g lose CPU data for exactly the processes they restart. A reused PID can give wrong CPU figures without any warning.

---

## O5 — specification quality — minor — An opcounter rate with skipped steps uses the whole window

**Claim.** Check 4 sets `mongo.s1.per_s.insert == 10/30`. Only 10 s of the 30 s window count, because both steps that touch `none` are skipped. That rate is a third of the measured rate. The same happens for s0: 20 counted over 20 s, but divided by 30 s. The fixture makes this formula a requirement. In a failover window (6e), the reported write rate falls only because the sampler could not read it.

**Evidence.** Plan Task 5 Step 1, check 4, and the rule "a step counts only between two answering samples of the same primary".

**Proposed fix.** Divide by the seconds of the steps that count, and report them as `covered_s` per shard. Change the fixture to `per_s.insert == 1.0` and `covered_s == 10` for s1, and `per_s.insert == 1.0`, `covered_s == 20` for s0.

**Cost if ignored.** Per-shard rates during a primary change are too low. 6e could read that as lost throughput.

---

## O6 — risk — minor — The sampler is not pinned, and its own CPU is not recorded

**Claim.** On the host, each tick starts `curl` for every admin, python3 for each loadgen's `/stats`, the Go binary `shards ops`, which connects to 2 replica sets of 3 members, and one `redis-cli` per Redis node (6 nodes). None of this is pinned: `taskset` is used only for stack processes and loadgen (`loadgen.sh:111`, `stack.sh:124`). So it can run on the loadgen set or on the server sets that 6d2 measures. Its CPU is not in `cpu-proc.txt`. The design's anti-goals forbid a server process on loadgen's CPUs, and a 20% idle floor on the loadgen set decides whether a run counts.

**Evidence.** Plan Task 5 Step 3. `scripts/loadgen.sh:111`. The design's *Anti-goals* and *Steady phase* (the loadgen idle floor).

**Proposed fix.** Add `STACK_SAMPLE_CPUS`. If it is set, the loop runs under `taskset -c`. 6d2 sets it to a CPU outside the measured sets, or states which set it uses. Record the sampler's own CPU per tick, for example its ticks and its children's ticks (`cutime` + `cstime`) in `ticks.txt`.

**Cost if ignored.** Some of the CPU in the measured sets comes from the sampler, and nobody can see it. On the loadgen set this can push the run under the idle floor and refuse it.

---

## O7 — risk — minor — If the sampler dies, nothing says so

**Claim.** The loop runs in a subshell of a script that runs with `set -u`, like the other scripts. Its curl, awk and python3 pipelines can also fail in unexpected ways. If the loop exits early, for example on an unset variable in a new code path, the files just stop growing. `stack_sample_stop` "kills and reaps the loop; no-op when none runs". The summary reports `ticks` but not the largest gap between ticks. A 40-minute host run could lose its later windows with no message.

**Evidence.** Plan Task 5 *Interfaces* (`stack_sample_stop`) and Step 3. The summary JSON has no gap field.

**Proposed fix.** `stack_sample_stop` returns 1 with a message if the loop had already ended before the kill. The summary adds `max_gap_s`, the largest step between ticks. Add a fixture check where a missing tick shows up in `max_gap_s`.

**Cost if ignored.** A host run is wasted, or a window with too few ticks is read as a full one.

---

## O8 — scope — minor — The summary is unfiltered and goes into the one report file

**Claim.** The design wants the summary in "`result.json` fields and the report file". The plan meets this, because `t2_write_report` prints `result.json` as raw text into the report (`lib.sh:194`). But the summary keeps every gauge (`last` and `max`) of every `go_*` and `process_*` series of every process, and every counter that changed. 6d2 has a steady window plus about 6 ramp steps, so it puts about 7 summaries into `result.json`. The report is "the ONE file to send back" (`lib.sh:15`), and it becomes a large single JSON block. The design's "report" means something a person reads. Here there is no short per-window view.

**Evidence.** `scripts/tier2/lib.sh:15`, `:194`. Plan Decision 11: "no second text format". Plan Task 5 Step 5 prints the summary size but sets no limit.

**Proposed fix.** Keep the full summary as a file in the artifacts directory. In `result.json`, put a smaller summary: the `goim_*` counters, `cpu`, `cpusets`, `mongo`, `redis` and `loadgen`, plus a short list of named `go_*` gauges such as heap and goroutines. Or leave the decision to 6d2, but write the summary size per window into *For 6d2*.

**Cost if ignored.** 6d2's report is hard to read and to send back. 6d2 must redesign the summary format during a host session.

---

## O9 — specification quality — minor — The 11000 record: exit code, log and run conditions

**Claim.** Task 6 Step 1 sends `go test … | tee "$(mktemp -d)/11000.log" | grep -E …` without `pipefail`. The background notification then shows grep's exit code, not the test's, and the log goes to an unnamed temporary directory. Step 4 also allows the sentence "If the finding settles plan 1's open 11000 question…". But the run is on the dev box: 2 cores, `-race`, 1-member replica sets (`GOIM_MONGO_MEMBERS` default 1), and every chunk on one shard. The concurrent tests use `newStore` and never call `SpreadChunks` (`send_test.go:81-83`, against `shard_test.go:59`). "Not seen in 20 runs" under these conditions is weak evidence for the Tier 2 cluster with 3-member sets.

**Evidence.** Plan Task 6 Step 1 (the command), Step 4 (the roadmap sentence). `internal/msgstore/send_test.go:81-83`, `shard_test.go:59`. `scripts/mongo-cluster-local.sh:17` (`members=${GOIM_MONGO_MEMBERS:-1}`).

**Proposed fix.** Use `set -o pipefail` or check `${PIPESTATUS[0]}`. Write the log to a named path and give that path in the notes. Record the conditions with N (cores, `-race`, members per set, chunk placement). Word the roadmap line as "not seen in 20 dev-box runs (conditions…)", not as settled. Optional: one more 20-run pass with `SpreadChunks` called first.

**Cost if ignored.** A failed run can be reported as passed. A weak null result can close plan 1's question.

---

## O10 — specification quality — minor — `busy_cores` has no definition, and the fixture does not match one formula

**Claim.** The cpu-set fixture uses raw ticks 0/10/20/30, not scaled by `hz` (`cpu-proc` is scaled). Check 5 expects `busy_cores == 0.5`. If `busy_cores` = busy share × number of CPUs, the result is 0.5. If it is busy ticks ÷ `hz` ÷ `window_s`, the same formula as the process `cores`, the result is 0.01 when `hz` is 100. On real `/proc/stat` data both formulas agree, but the plan defines neither. An executor who picks the process-style formula fails check 5, and may then change the code to fit the fixture.

**Evidence.** Plan Task 5 Step 1: the `cpu-set.txt` fixture and check 5. Task 5 *Interfaces* lists `busy_cores` with no formula.

**Proposed fix.** Define `busy_cores` = (user + sys + softirq share) × the number of CPUs in the set, or scale the fixture by `hz`. Write the formula in the *Interfaces* text.

**Cost if ignored.** The executor loses time on a check that fails on a correct formula, or the plan's numbers depend on which formula was chosen.

---

## Explicitly not objecting to

- **Decision 4, "seen equals retried".** The driver checks for a timeout only through its own 120 s timer (`session.go:156`, `:182-185`). Its backoff sleep does not watch the caller's context (`:159-165`). So within msg's 3 s deadline, each conflict that the callback sees starts a new, counted run. The only exception is the 120 s limit, which msg never reaches. Context errors are not labelled transient (`x/mongo/driver/operation_test.go:606-647`), so a dead context cannot cause endless runs that would be counted.
- **Decision 3's cause buckets.** Transient errors that are not code 112 (for example `LockTimeout` or `NoSuchTransaction`) go to `other`. A commit that fails as transient also goes to `other` (`last == nil`). Nothing is misfiled, which is what the design asks for.
- **Whether a second transaction gets WriteConflict at once on 8.3.** I cannot prove this from the code. Step 1b's "stop and report, do not weaken" rule is the right guard. O2 deals only with the timing.
- **`commit_unknown` with no real fault injection.** The plan says so in *Not verified here*, and the unit test of the monitor logic is sound. I did not ask for fault injection, because the local `mongod` runs without test commands.
- **`uconv` writes counted in msg.** `len(uids)` after `FanOut`, `ChangeTargets` after `FanOutChange` (`fanout.go:118-124`) and 1 after `MarkRead` match the documents written (`uconv.go:70-82`, `:121`). A partial bulk failure counts 0, which the plan states.
- **The sampler in `stack-sample.sh`, not `lib.sh`.** It must run without `t2_init` and needs `STACK_PIDS`. This is a reasonable placement and causes no failure.
- **`shards ops` instead of `mongosh`.** `make mongod` fetches only `mongod` and `mongos`. `serverStatus` `repl.me` names the member that answered.
- **Project rules.** No Docker, background waits with notification, and no `while pgrep` (the sampler's sleep loop is not a pgrep wait). No change to `load-probe.sh` or SP1 scenarios. The new test's port base is 17300, apart from the others. All of these hold.
- **Disk size at 200k clients.** loadgen `/stats` is a set of totals and is not per client (`internal/loadgen/runner.go:54-76`, `msgrec.go:16-32`). The metric files hold no per-connection labels. The live run prints bytes per tick for 6d2 to scale. I did not object to the bucket lines that the files keep.
- **Session size.** Six tasks and about 450 lines, with long gates run in the background, one at a time. This is near the limit but fits one session. I did not object.
