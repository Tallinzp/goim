# Messaging Core Plan 6d1 — Steady Load: Measurement (Counters and Sampling) — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** `msg` counts transaction retries by cause and `uconv` writes by operation, can turn on mutex profiling, and a scenario can sample every component (metrics, loadgen stats, per-shard MongoDB opcounters, Redis command stats, per-process and per-CPU time) every 10 s into time-series files and summarize any time window into one JSON object. The code-11000 question of plan 1 is answered on the local sharded cluster. Everything runs on the dev box; plan 6d2 uses it on the Tier 2 host.

**Architecture:** Six tasks.
- **`msgstore` retries** (Task 1): a `runTxn` wrapper around `WithTransaction` counts each run beyond the first and each repeated commit, and calls a hook `Config.OnRetry(op, cause)`. `msgstore` stays free of Prometheus.
- **`msg` counters** (Task 2): `goim_msg_txn_retries_total{op, cause}` (fed by the hook) and `goim_msg_uconv_writes_total{op}` (counted in `msg`, which knows the uids).
- **Wiring and mutex flag** (Task 3): `cmd/msg` installs the hook and the command monitor, and gets `-mutex-profile-fraction`; `stack.sh` gets `STACK_MSG_ARGS`.
- **Shard opcounters** (Task 4): `shards ops` prints each shard primary's `serverStatus` opcounters, one line per shard, primary looked up each call.
- **Sampler and summary** (Task 5): `scripts/stack-sample.sh` (sourced by `stack.sh`): `stack_sample_start`, `stack_sample_stop`, `stack_sample_tick`, `stack_sample_summary`; fixture tests and one live dev-box run in `scripts/stack_sample_test.sh`.
- **Code 11000 and record** (Task 6): the three concurrent tests 20 times on the local sharded cluster, the counts by cause, the gates, the final review, the Execution Notes and the roadmap.

**Tech Stack:** Go 1.27, `go.mongodb.org/mongo-driver/v2` v2.10.1 (`Session.WithTransaction`, `event.CommandMonitor`), `prometheus/client_golang`, bash, awk, python3, curl; tests: `internal/testmongo`, `scripts/mongo-cluster-local.sh`, `prometheus/testutil`.

**Spec:** `docs/superpowers/specs/2026-12-12-messaging-core-06d-steady-load-design.md` (*the design*), section *6d1: measurement (dev box)*, Goals 1–2, and the roadmap-items table rows marked 6d1. Parent spec: `docs/superpowers/specs/2026-11-30-messaging-core-design.md` (*Observability*: transaction retries). Roadmap: `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md`, row 6, the 6d line. Plan 1 (`2026-12-01-messaging-core-01-msgs-store.md`, Execution Notes: "Code 11000 never appears. Plan 6 shows whether a sharded cluster reports 11000").

**Branch:** `feat/sp2-6d` from `main` at the commit that adds this plan. Plans 6d2 and 6d3 continue on it or on a later branch (the user decides at merge).

**Runs where:** the dev box (2 cores, about 1.2 GB free, no Docker). No Tier 2 host step. No performance figure comes from it.

## Decisions for review

The design left these to the builder. Each is used below.

1. **`msgstore` reports retries through a hook, `Config.OnRetry func(op, cause string)`, not a count in the result.** A result is lost when the call fails, and a call that fails after retries is exactly the contention case 6d3 wants. A nil hook counts nothing; `msgstore` imports no Prometheus.
2. **`WithTransaction` stays; a wrapper counts around it.** Re-running the callback is counted inside the callback (run 2, 3, …). A repeated commit happens inside the driver, so a client `event.CommandMonitor` counts `commitTransaction` starts against a per-call tally that `runTxn` puts in the context (the driver passes context values to the monitor, also for the commit). No copy of the driver's retry rules.
3. **Causes: `write_conflict`, `dup_key`, `commit_unknown`, `other`.** A re-run after a callback error with code 112 is `write_conflict`; after any other transient error, or after a commit that failed with `TransientTransactionError`, it is `other` (so nothing is misfiled). `commit_unknown` counts every repeated `commitTransaction` in one run: the driver's `UnknownTransactionCommitResult` loop and its one retryable-write retry.
4. **No separate "write conflicts seen" counter.** `WithTransaction` retries every `TransientTransactionError` until its 120 s limit, so each conflict the callback sees starts a counted run: seen equals retried (the design allows one counter with a cause label).
5. **Metric names:** `goim_msg_txn_retries_total{op="send"|"group", cause}`, its 8 series created at 0 so every scrape shows them before the first retry; `goim_msg_uconv_writes_total{op="fanout"|"change"|"read"}` (fan-out of a user message, of a membership change, a read position), in documents.
6. **`uconv` writes are counted in `msg`, not `msgstore`:** `len(uids)` after a successful `FanOut`, `len(ChangeTargets(...))` after a successful `FanOutChange`, 1 after a successful `MarkRead`. A failed bulk write counts nothing (it is in `fanouts_total{error}`). Repair's fan-outs go through the same `fanOut`, so they count too.
7. **Mutex profiling: `msg -mutex-profile-fraction N`** (default 0: off; `runtime.SetMutexProfileFraction(N)`). `msg` already serves `/debug/pprof/mutex`, but it is empty at fraction 0. `stack.sh` gets `STACK_MSG_ARGS` (an array of extra `msg` flags, like `STACK_LOGIC_ARGS`); 6d2 sets it. CPU profiles of `msg` already come from `stack_profile`.
8. **The sampler lives in a new `scripts/stack-sample.sh`, sourced by `stack.sh`** (as `mongo-cluster.sh` is). It needs `STACK_PIDS` and the port layout of `stack.sh`, and must run on the dev box without `t2_init`, so not `lib.sh`; `stack.sh` is already 52 KB.
9. **Opcounters through a new `shards ops` subcommand,** not `mongosh` (`make mongod` fetches only `mongod` and `mongos`). Each call connects to each shard's replica set from `listShards`, so the primary is found again at every sample (6e reuses it in a failover).
10. **File format: one text line per value, `T …`** (T = the tick's unix seconds, the same in every file of a tick); loadgen stats as JSON lines. Histogram buckets stay in the metrics files; the summary leaves them out (6d2 reads quantiles with `stack_buckets` / `stack_hist_quantile` at step edges).
11. **The summary is python3 inside `stack_sample_summary T0 T1 [SET=CPULIST...]`.** Counter deltas handle resets (a lower value is a restart: the new value counts); opcounter deltas skip a step where the primary changed. It prints one JSON object; a scenario puts it in `result.json` with `t2_field`, and the report shows it through `result.json` (no second text format).
12. **The dev-box run is a new `scripts/stack_sample_test.sh` in `make test-scripts`** (skips without `mongod`, as `stack_msg_test.sh`), port base 17300, a tick every 5 s (`STACK_SAMPLE_EVERY=5`) so a 40 s run has enough ticks. Not a load-probe phase: the design forbids changes to `make test-load-probe`.
13. **Code 11000:** the three concurrent tests (same-cmid sends, first sends, same-cmid group creates) log their retries by cause; Task 6 runs them `-count=20` on the local sharded cluster. The outer duplicate-key loop stays as it is, whatever the count (design).

## Global Constraints

- `msgstore` imports no Prometheus package (design).
- No change to SP1 scenarios, to `scripts/load-probe.sh`, or to `make test-load-probe` results (design, anti-goals).
- No performance number from the dev box. The live run checks that files have samples and the summary has rates above 0, nothing more (design, *Checks on the dev box*).
- Sampling period: 10 s by default (`STACK_SAMPLE_EVERY`), every source in the same tick (design).
- Kept metric families: every sample line whose name starts with `goim_`, `go_` or `process_` (the design's minimum: `goim_msg_*`, `goim_gateway_*`, Go runtime). The scraped files must hold `goim_msg_groups_total{op,code}` and `goim_gateway_msg_requests_total{cmd="group",…}` (roadmap dashboard series).
- Opcounter fields, in this order: insert, query, update, delete, getmore, command (design).
- `make test`, `make test-local`, `make test-mongo-cluster-local`, `make test-race-suite`, `make test-scripts` and `go vet ./...` stay green. No test asserts a time below 100 ms (2 cores).
- **Waits:** no `while pgrep` loops, in commands or scripts. Long commands (`make test-local`, `make test-mongo-cluster-local`, `make test-race-suite`, `make test-scripts`, the Task 6 runs) run in the background with a completion notification (`run_in_background`), never polled with `pgrep`. Before the final report, list leftover shells and processes (`jobs`, `ps -u "$USER" -o pid,cmd | grep -E 'mongod|mongos|redis-server|loadgen|/msg|gateway|logic'`) and stop only your own.
- Real Redis and MongoDB run locally through the make targets (`make redis-server mongod` first if `.cache` lacks them). No Docker.
- Commits: STE style (imperative subject ~60 chars, short sentences, refs on their own line), ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

The inputs most likely to bite a user that the design implies but does not spell out. Each one has a test in the task named.

1. **A call that fails after retries** (a send that hits its 3 s deadline while a busy group's head is in conflict). Expected: every run beyond the first is still counted, though the call returns an error. → Task 1, `TestSendCountsAWriteConflict` (the hook fires before the result exists) and Decision 1.
2. **A process restarts or a primary changes inside a window** (6e, 6f reuse the sampler). Expected: a counter that drops counts its new value, not a negative delta; an opcounter step across a primary change is skipped; the summary lists both primaries. → Task 5, fixture checks "summary: a counter reset" and "summary: a primary change".
3. **A source does not answer in a tick** (a killed gateway, a shard without a primary). Expected: the tick goes on with the other sources; the miss is a line in `missed.txt` (or `T SHARD none` in `mongo-ops.txt`) and a count in the summary, never a silent gap. → Task 5, fixture check "summary: misses counted"; Task 4, `TestFormatOpsNoPrimary`.
4. **The stack stops while the sampler runs** (an exit trap mid-run). Expected: `stack_down` stops the sampler first, so no background loop outlives the stack. → Task 5, live check "down: sampler stopped".
5. **A scrape before any retry or any group call.** Expected: the retry series are there at 0 (pre-created), so a window's delta is 0, not missing. → Task 2, `TestTxnRetriesStartAtZero`.

---

## File Structure

| File | Task | Responsibility |
|---|---|---|
| `internal/msgstore/txn.go` (new), `txn_test.go` (new) | 1 | `runTxn`, `txnTally`, `retryCause`, `CommandMonitor`, the cause and op names |
| `internal/msgstore/store.go`, `send.go`, `group.go` | 1 | `Config.OnRetry`; `Send` and `Group` through `runTxn`; `dup_key` in their outer loops |
| `internal/msgstore/helpers_test.go`, `send_test.go`, `group_test.go` | 1 | `newCountingStore`; retries logged by the three concurrent tests |
| `internal/msg/metrics.go`, `fanout.go`, `index.go`, `metrics_test.go` (new) | 2 | `TxnRetries`, `TxnRetry`, `UconvWrites`; the counts |
| `cmd/msg/main.go`, `main_test.go` | 3 | hook, monitor, `-mutex-profile-fraction` |
| `scripts/stack.sh` | 3, 5 | `STACK_MSG_ARGS`; source `stack-sample.sh`; `stack_down` stops the sampler; header lines |
| `internal/testmongo/shards/main.go`, `main_test.go` | 4 | `shards ops`, `ShardOps`, `readOps`, `formatOps` |
| `scripts/stack-sample.sh` (new) | 5 | the sampler and the summary |
| `scripts/stack_sample_test.sh` (new), `Makefile` (`test-scripts`) | 5 | fixture checks; the live dev-box run |
| this plan, the roadmap | 6 | Execution Notes; row 6 status |

---

### Task 1: Transaction retries in `msgstore`

**Files:**
- Create: `internal/msgstore/txn.go`, `internal/msgstore/txn_test.go`
- Modify: `internal/msgstore/store.go` (`Config`), `send.go:63-88` (`Send`'s session and loop), `group.go:51-80` (`Group`'s session and loop), `helpers_test.go`, `send_test.go` (`TestConcurrentDuplicateSendsStoreOnce`, `TestConcurrentFirstSendsShareOneHead`), `group_test.go` (`TestConcurrentGroupCreatesMakeOneGroup`)

**Interfaces:**
- Consumes: `Store.Send`, `Store.Group`, `sendTxn`, `groupTxn`, `newStoreWith`, `single`, `uid`, `putGroupHead`, `testmongo.DB`.
- Produces (for Task 2, 3 and 6):
  - `Config.OnRetry func(op, cause string)` — called once per transaction run beyond the first and once per repeated commit; nil: not counted. `DefaultConfig` leaves it nil.
  - Constants `OpSend = "send"`, `OpGroup = "group"`; `RetryWriteConflict = "write_conflict"`, `RetryDupKey = "dup_key"`, `RetryCommitUnknown = "commit_unknown"`, `RetryOther = "other"`; `var RetryOps = []string{OpSend, OpGroup}`, `var RetryCauses = []string{RetryWriteConflict, RetryDupKey, RetryCommitUnknown, RetryOther}`.
  - `func CommandMonitor() *event.CommandMonitor` — install with `options.Client().SetMonitor(msgstore.CommandMonitor())`; without it `commit_unknown` is never counted.
  - Internal: `func (s *Store) runTxn(ctx context.Context, sess *mongo.Session, op string, fn func(context.Context) (any, error)) (any, error)`; `type txnTally struct { op string; hook func(op, cause string); run, commitRun int }`; `func tallyFrom(ctx context.Context) *txnTally`; `func retryCause(err error) string`; `func onCommandStarted(ctx context.Context, e *event.CommandStartedEvent)`.
  - Test helper: `func newCountingStore(t testing.TB) (*Store, *retryLog)`; `retryLog` has `counts() map[string]int` keyed `"op/cause"`. It connects its own client to `GOIM_MONGO_URI` with `CommandMonitor()`, opens `New(client.Database(testmongo.DB(t).Name()), cfg)` with `cfg.OnRetry` = the log's add, runs `EnsureIndexes`, and disconnects the client in `t.Cleanup` (registered after `testmongo.DB`, so it runs before the drop).

- [ ] **Step 1: Write the failing tests** in `txn_test.go`.

```go
// Decision 3: a re-run's cause comes from the error that ended the run before it.
func TestRetryCause(t *testing.T) {
	wc := mongo.CommandError{Code: 112, Labels: []string{"TransientTransactionError"}}
	other := mongo.CommandError{Code: 251, Labels: []string{"TransientTransactionError"}}
	// retryCause(wc) == RetryWriteConflict; retryCause(fmt.Errorf("x: %w", wc)) == RetryWriteConflict
	// retryCause(other) == RetryOther; retryCause(nil) == RetryOther (the commit failed, not the callback)
}

// Decision 2: the monitor counts a second commitTransaction in the same run, not the first.
func TestCommandMonitorCountsRepeatedCommits(t *testing.T) {
	var got []string
	tl := &txnTally{op: OpSend, hook: func(op, cause string) { got = append(got, op+"/"+cause) }, run: 1}
	ctx := context.WithValue(context.Background(), tallyKey{}, tl)
	commit := &event.CommandStartedEvent{CommandName: "commitTransaction"}
	onCommandStarted(ctx, commit)                                            // first commit of run 1: nothing
	onCommandStarted(ctx, &event.CommandStartedEvent{CommandName: "insert"}) // other commands: ignored
	onCommandStarted(ctx, commit)                                            // repeated: one commit_unknown
	tl.run = 2
	onCommandStarted(ctx, commit)                                            // first commit of run 2: nothing
	onCommandStarted(context.Background(), commit)                           // no tally: nothing, no panic
	// got == []string{"send/commit_unknown"}
}

// The monitor sees the real driver's commit through the context.
func TestRunTxnSeesOneCommit(t *testing.T) {
	s, log := newCountingStore(t)
	// sess from s.msgs.Database().Client().StartSession(); var tl *txnTally
	// s.runTxn(ctx, sess, OpSend, func(ctx) { tl = tallyFrom(ctx); _, err := s.msgs.InsertOne(ctx, bson.D{{Key: "conv", Value: "t:1"}, {Key: "seq", Value: int64(1)}}); return nil, err })
	// err == nil; tl != nil; tl.run == 1; tl.commitRun == 1; log.counts() is empty
}

// Review Focus 1: a run that ends in a write conflict is counted, by op.
func TestSendCountsAWriteConflict(t *testing.T)  // see Step 1b
func TestGroupCountsAWriteConflict(t *testing.T) // see Step 1b
```

- [ ] **Step 1b: Write the two write-conflict tests.** Both with `newCountingStore`. Send: one `Send` creates the one-to-one head; then a holder session starts a transaction and runs `UpdateOne({conv, seq: 0}, {$set: {hold: 1}})` on that head; a goroutine runs a second `Send` (new cmid) with a 10 s context; after 300 ms the holder commits. Assert: the second `Send` returns no error and seq 2; `log.counts()["send/write_conflict"] >= 1`; no key outside `RetryOps × RetryCauses`. Group: the same around a `putGroupHead` head with members `{a: 0}`, the call `Group(GroupReq{AppID: "app", Actor: a, ActorDev: "d", Op: GROUP_OP_ADD, Conv: conv, UIDs: []string{b}})`; assert `"group/write_conflict" >= 1` and seq 1. Plan 1 saw concurrent sends fail as write conflicts that `WithTransaction` retries; if either test sees no conflict, stop and report it (do not weaken the assertion).

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/msgstore/ -run 'TestRetryCause|TestCommandMonitor'`
Expected: build failure, `txnTally`, `onCommandStarted`, `retryCause` undefined.

- [ ] **Step 3: Implement `txn.go`.**
  - `runTxn`: builds the transaction options now in `Send` (snapshot read concern, majority write concern); puts a new `*txnTally{op, hook: s.cfg.OnRetry}` in the context under `tallyKey{}`; calls `sess.WithTransaction` with a callback that does `tl.run++`, and if `tl.run > 1` calls the hook with `retryCause(last)`; then runs `fn`, stores its error in `last` (nil on success) and returns it. A nil hook is never called.
  - `retryCause`: `RetryWriteConflict` when `errors.As(err, &se)` with `se mongo.ServerError` and `se.HasErrorCode(112)`; else `RetryOther`.
  - `onCommandStarted`: only `e.CommandName == "commitTransaction"` and a tally in `ctx`; if `tl.commitRun == tl.run` the hook gets `RetryCommitUnknown`; then `tl.commitRun = tl.run`. No lock: the callback, the commit and the monitor run on the caller's goroutine one after another (say so in a comment).
  - `CommandMonitor` returns `&event.CommandMonitor{Started: onCommandStarted}`.
  - The package comment of `txn.go` says: the hook is the only way out; no Prometheus here.

- [ ] **Step 4: Use it in `Send` and `Group`.** `Send` and `Group` keep `StartSession` and `defer EndSession`, and call `s.runTxn(ctx, sess, OpSend|OpGroup, …)` in place of `sess.WithTransaction`; the local `txn` options go. In each outer loop, before `continue` on `mongo.IsDuplicateKeyError(err) && try < sendTries`, call the hook with `RetryDupKey` (if non-nil). Add `OnRetry` to `Config` with the comment from *Interfaces*.

- [ ] **Step 5: Log retries in the three concurrent tests.** Add `newCountingStore` and `retryLog` (a mutex and a map) to `helpers_test.go`. In `TestConcurrentDuplicateSendsStoreOnce`, `TestConcurrentFirstSendsShareOneHead` and `TestConcurrentGroupCreatesMakeOneGroup`, use `newCountingStore` in place of `newStore`; at the end `t.Logf("retries: %v", log.counts())` and fail on any key outside `RetryOps × RetryCauses`. Their other assertions do not change.

- [ ] **Step 6: Run the tests**

Run: `go test -race ./internal/msgstore/` → PASS (the MongoDB tests skip).
Run in the background with notification: `make test-mongo-local` → PASS; then `go test -race -count=1 -run 'Retry|Monitor|RunTxn|WriteConflict|Concurrent' -v ./internal/msgstore/` under `scripts/mongo-local.sh "$(command -v mongod || echo .cache/mongodb/bin/mongod)"` → PASS, and the three `retries:` lines are printed.

- [ ] **Step 7: Commit**

```bash
git add internal/msgstore/
git commit -m "feat: count msgstore transaction retries by cause" \
  -m "Send and Group run their transaction through runTxn. It reports each run after the first, with the cause, to Config.OnRetry. A command monitor counts repeated commits. A duplicate key in the outer loop counts as dup_key. msgstore stays free of Prometheus." \
  -m "Refs: messaging core plan 6d1, Task 1" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 2: Retry and `uconv` write counters in `msg`

**Files:**
- Modify: `internal/msg/metrics.go`, `internal/msg/fanout.go:112-132` (`fanOut`), `internal/msg/index.go:36-48` (`Read`)
- Create: `internal/msg/metrics_test.go`

**Interfaces:**
- Consumes: Task 1's `msgstore.RetryOps`, `msgstore.RetryCauses`; `msgstore.ChangeTargets`; test helpers `newRig`, `fakeMsgs`, `caller`, `own`, `toUID`, `removeReq`, `groupConv`, `testutil`.
- Produces: `Metrics.TxnRetries *prometheus.CounterVec // op, cause` (`goim_msg_txn_retries_total`, help "Transaction runs after the first, by operation and cause."); `func (m *Metrics) TxnRetry(op, cause string)` (the `OnRetry` hook; Task 3 passes `m.TxnRetry`); `Metrics.UconvWrites *prometheus.CounterVec // op: fanout | change | read` (`goim_msg_uconv_writes_total`, help "uconv documents written, by operation.").

- [ ] **Step 1: Write the failing tests** in `metrics_test.go`.

```go
// Review Focus 5: every op × cause series exists at 0 before the first retry.
func TestTxnRetriesStartAtZero(t *testing.T) {
	m := NewMetrics(prometheus.NewRegistry())
	// testutil.CollectAndCount(m.TxnRetries) == 8
	m.TxnRetry("send", "write_conflict")
	// testutil.ToFloat64(m.TxnRetries.WithLabelValues("send", "write_conflict")) == 1
	// testutil.ToFloat64(m.TxnRetries.WithLabelValues("group", "dup_key")) == 0
}

// Decision 6: documents, by operation; a failure counts none.
func TestUconvWritesCountDocuments(t *testing.T) {
	// send fan-out: r := newRig(t, DefaultConfig(), &fakeMsgs{}); a := caller("a"); own(t, r.rdb, a)
	//   r.send(t, a, toUID("b")); r.svc.WaitFanOuts() → UconvWrites{fanout} == 2 (a and b)
	// change: a fakeMsgs whose group returns Members {a, c} and Change REMOVE b (as TestGroupFanOutUsesTheChange)
	//   → after WaitFanOuts UconvWrites{change} == 3 (ChangeTargets: a, b, c)
	// read: markRead returns nil → UconvWrites{read} == 1; returns msgstore.ErrNotMember → still 1
	// failed fan-out: fanOut returns errors.New("x") → UconvWrites{fanout} unchanged
}
```

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/msg/ -run 'TestTxnRetries|TestUconvWrites'`
Expected: build failure, `TxnRetry`, `UconvWrites` undefined.

- [ ] **Step 3: Implement.** Register both vectors in `NewMetrics`; after registering, call `WithLabelValues(op, cause)` for every pair of `msgstore.RetryOps × msgstore.RetryCauses`. `TxnRetry` increments one. In `fanOut`, after the `FanOut` / `FanOutChange` call returns nil (before `MarkFanned`), add `len(uids)` to `fanout` or `change` (for `change`, `uids` is already `ChangeTargets(...)` at that point). In `Read`, add 1 to `read` when `err == nil`.

- [ ] **Step 4: Run the tests**

Run: `go test -race ./internal/msg/` → PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/msg/
git commit -m "feat: count msg transaction retries and uconv writes" \
  -m "Add goim_msg_txn_retries_total by op and cause, created at 0, and goim_msg_uconv_writes_total by op. A uconv write is one document: a member of a fan-out, a target of a change, or one read position." \
  -m "Refs: messaging core plan 6d1, Task 2" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 3: `msg` wiring, the mutex flag, `STACK_MSG_ARGS`

**Files:**
- Modify: `cmd/msg/main.go` (`opts`, `parseFlags`, `run`), `cmd/msg/main_test.go`, `scripts/stack.sh` (header settings, the `stack_start msg` line in `stack_up`)

**Interfaces:**
- Consumes: Task 1's `msgstore.CommandMonitor`, `Config.OnRetry`; Task 2's `Metrics.TxnRetry`.
- Produces: flag `-mutex-profile-fraction` (int, default 0, help "mutex profile: 1 in N contention events (0: off; runtime.SetMutexProfileFraction)"; negative rejected with an error naming the flag); `opts.mutexFraction int`; `STACK_MSG_ARGS` (array of extra `msg` flags, read by `stack_up`). 6d2 sets `STACK_MSG_ARGS=(-mutex-profile-fraction 5)` and reads `/debug/pprof/mutex` on `MSG_ADMIN`.

- [ ] **Step 1: Write the failing tests** in `main_test.go`.

```go
func TestParseFlagsMutexProfileFraction(t *testing.T) {
	// parseFlags({"-mongo-uri", "x"}) → o.mutexFraction == 0
	// parseFlags({"-mongo-uri", "x", "-mutex-profile-fraction", "5"}) → 5, no error
	// parseFlags({"-mongo-uri", "x", "-mutex-profile-fraction", "-1"}) → error containing "-mutex-profile-fraction"
}
```

- [ ] **Step 2: Run it to see it fail**

Run: `go test ./cmd/msg/ -run TestParseFlagsMutexProfileFraction` → build failure, `mutexFraction` undefined.

- [ ] **Step 3: Implement.** In `run`: `if o.mutexFraction > 0 { runtime.SetMutexProfileFraction(o.mutexFraction) }`; build `m := msg.NewMetrics(reg)` before the store (move the registry up), set `o.store.OnRetry = m.TxnRetry`, connect with `options.Client().ApplyURI(o.mongoURI).SetMonitor(msgstore.CommandMonitor())`, and pass `m` to `msg.New`. In `stack.sh`: add `"${STACK_MSG_ARGS[@]}"` at the end of the `stack_start msg …` command, and a header line under `STACK_GATEWAY_ARGS, STACK_LOGIC_ARGS`: `STACK_MSG_ARGS       array of extra msg flags (6d1: e.g. (-mutex-profile-fraction 5))`.

- [ ] **Step 4: Run the tests**

Run: `go test -race ./cmd/msg/` → PASS. Run: `bash -n scripts/stack.sh` → no output.

- [ ] **Step 5: Commit**

```bash
git add cmd/msg/ scripts/stack.sh
git commit -m "feat: wire msg retry counting and add mutex profiling" \
  -m "msg passes its retry counter to msgstore and installs the command monitor. The new -mutex-profile-fraction flag turns the mutex profile on. stack.sh passes STACK_MSG_ARGS to msg." \
  -m "Refs: messaging core plan 6d1, Task 3" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 4: `shards ops`: each shard primary's opcounters

**Files:**
- Modify: `internal/testmongo/shards/main.go` (usage, the argument check in `main`, `run`), `internal/testmongo/shards/main_test.go`

**Interfaces:**
- Consumes: `listShards`, `parseShard` (in `main.go`), `testmongo.Sharded`, `testmongo.DB`.
- Produces:
  - `shards ops -mongos HOST:PORT` (no `-db`): one line per shard, sorted by shard name, `SHARD PRIMARY INSERT QUERY UPDATE DELETE GETMORE COMMAND` (space-separated integers); a shard whose primary does not answer within 2 s prints `SHARD none`. Exit 0 when `listShards` answered, 1 otherwise. Task 5 calls it every tick.
  - `type ShardOps struct { Shard, Primary string; Insert, Query, Update, Delete, Getmore, Command int64 }` (`Primary` "" when none); `func readOps(ctx context.Context, c *mongo.Client) ([]ShardOps, error)`; `func formatOps(o ShardOps) string`.

- [ ] **Step 1: Write the failing tests.**

```go
func TestFormatOps(t *testing.T) {
	// formatOps(ShardOps{Shard: "s0", Primary: "127.0.0.1:1", Insert: 1, Query: 2, Update: 3, Delete: 4, Getmore: 5, Command: 6})
	//   == "s0 127.0.0.1:1 1 2 3 4 5 6"
}

// Review Focus 3: a shard without a primary is a line, not a failure.
func TestFormatOpsNoPrimary(t *testing.T) {
	// formatOps(ShardOps{Shard: "s1"}) == "s1 none"
}

// On the local cluster: two shards, each with a primary, and inserts show up.
func TestOpsOnTheLocalCluster(t *testing.T) {
	// skip unless testmongo.Sharded(); db := testmongo.DB(t); c := db.Client()
	// before := readOps(ctx, c); 5 InsertOne into db.Collection("ops")
	// after := readOps(ctx, c)
	// len == 2, shards "s0", "s1", each Primary != ""; sum over shards of (after.Insert - before.Insert) >= 5
}
```

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/testmongo/shards/ -run 'TestFormatOps'` → build failure.

- [ ] **Step 3: Implement.** `readOps`: `listShards`, then per shard `parseShard` its host string, connect `mongodb://H1,H2/?replicaSet=NAME` with `SetServerSelectionTimeout(2*time.Second)`, `RunCommand(serverStatus)` (primary read preference, the default), decode `opcounters` and `repl.me` (the answering member: the primary); a failed connect or command gives `ShardOps{Shard: name}`; disconnect each client. `main`: `-db` is required for `spread` and `info` only; `ops` takes no arguments; `run` prints `formatOps` per shard for `ops`. The package comment's usage gets `shards ops -mongos HOST:PORT    # SHARD PRIMARY insert query update delete getmore command, per shard`.

- [ ] **Step 4: Run the tests**

Run: `go test -race ./internal/testmongo/shards/` → PASS (the cluster test skips).
Run in the background with notification: `scripts/mongo-cluster-local.sh "$(command -v mongod || echo .cache/mongodb/bin/mongod)" go test -race -count=1 -run TestOpsOnTheLocalCluster -v ./internal/testmongo/shards/` → PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/testmongo/shards/
git commit -m "feat: print each shard primary's opcounters" \
  -m "shards ops finds each shard's primary through its replica set at each call. It prints one line per shard with the serverStatus opcounters. A shard without a primary prints none." \
  -m "Refs: messaging core plan 6d1, Task 4" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 5: The sampler, the summary, and the dev-box run

**Files:**
- Create: `scripts/stack-sample.sh`, `scripts/stack_sample_test.sh` (executable)
- Modify: `scripts/stack.sh` (source `stack-sample.sh` next to `mongo-cluster.sh`; `stack_down` calls `stack_sample_stop` first; header: one block naming the four functions), `Makefile` (`test-scripts`: add `STACK_REDIS_SERVER=$(REDIS_SERVER) STACK_MONGOD=$(MONGOD) scripts/stack_sample_test.sh` after `stack_msg_test.sh`; its comment adds "the sampler (messaging core plan 6d1)")

**Interfaces:**
- Consumes: `stack_admins`, `STACK_ORDER`, `STACK_PIDS`, `stack_ticks`, `stack_redis_names`, `stack_redis_node_cli`, `STACK_REDIS_TIMEOUT`, `$STACK_DIR/bin/shards ops` (Task 4), `STACK_MSG_ARGS` (Task 3); `lg_start`, `lg_wait_online`, `lg_stop`, `lg_control`, `LG_PID` (loadgen.sh).
- Produces (6d2 and 6e consume these names and formats):
  - `stack_sample_start [NAME=PID[@ADDR]...]` — starts the background loop after `stack_up`; each extra `NAME=PID` adds a process to the CPU file, `@ADDR` also samples `http://ADDR/stats` (a loadgen control API, e.g. `loadgen=$LG_PID@$(lg_control)`). Refuses (returns 1, message on stderr) if a sampler already runs. Sets `STACK_SAMPLER` (its pid).
  - `stack_sample_stop` — kills and reaps the loop; no-op when none runs.
  - `stack_sample_tick T [SPECS...]` — one tick at unix second T (the loop calls it; usable alone).
  - `stack_sample_summary T0 T1 [SET=CPULIST...]` — one JSON object for the ticks with T0 ≤ T ≤ T1.
  - Settings: `STACK_SAMPLE_EVERY` (seconds, default 10), `STACK_SAMPLE_DIR` (default `$STACK_DIR/artifacts/samples`).
  - Files in `STACK_SAMPLE_DIR` (T = the tick's unix seconds, the same in every file of one tick):

| File | One line per | Fields |
|---|---|---|
| `ticks.txt` | tick | `T DURATION_MS` |
| `metrics-NAME.txt` | kept sample line of NAME's `/metrics` (NAME from `stack_admins`: `logic`, `msg`, `gw-I`) | `T SERIES VALUE` (SERIES as in the scrape, labels included) |
| `loadgen-NAME.jsonl` | tick | `{"t": T, "stats": <GET /stats>}` |
| `mongo-ops.txt` | shard | `T SHARD PRIMARY INSERT QUERY UPDATE DELETE GETMORE COMMAND`, or `T SHARD none` (only with `STACK_MSG=1`) |
| `redis.txt` | Redis node and command | `T NODE CMD CALLS USEC` (from `INFO commandstats`) |
| `cpu-proc.txt` | process | `T NAME PID TICKS RSS_KB` (utime + stime; VmRSS) |
| `cpu-set.txt` | CPU | `T cpuN USER SYSTEM IDLE SOFTIRQ STEAL` (user + nice, system, idle + iowait, irq + softirq, steal; as `t2_cpustat_snap`) |
| `missed.txt` | failed source | `T SOURCE` (`metrics-NAME`, `loadgen-NAME`, `mongo`, `redis-NODE`, `cpu-NAME`) |

  - Summary JSON (`window_s` = last tick − first tick in the window; `per_s` = delta / `window_s`):
    `{"window_s", "ticks", "missed": {SOURCE: n}, "counters": {NAME: {SERIES: {"delta", "per_s"}}}, "gauges": {NAME: {SERIES: {"last", "max"}}}, "cpu": {NAME: {"cpu_s", "cores", "rss_mb_max"}}, "cpusets": {SET: {"cpus", "user_pct", "sys_pct", "softirq_pct", "idle_pct", "busy_cores"}}, "mongo": {SHARD: {"primaries": [...], "no_primary": n, "per_s": {"insert", "query", "update", "delete", "getmore", "command"}}}, "redis": {NODE: {CMD: {"calls_per_s", "usec_per_call"}}}, "loadgen": {NAME: {KEY: {"delta", "per_s"}}}}`.
    Counters are series whose name (before `{`) ends in `_total`, `_count` or `_sum`, with a nonzero delta; `_bucket` series are left out; the rest are gauges. Loadgen KEYs are the numeric leaves under `messaging.sends_ok`, `messaging.sends_failed`, `messaging.received`, `messaging.pulls`, `messaging.skipped`, named like `sends_ok.group`. A window with fewer than 2 ticks prints `{"window_s": 0, "ticks": N}` and nothing else.

- [ ] **Step 1: Write the fixture part of `stack_sample_test.sh`** (always runs; no stack). Style of `stack_msg_test.sh`: `set -uo pipefail`, `cd` to the repo, source `scripts/tier2/lib.sh` and `scripts/stack.sh`, `ok`/`bad`/`expect`/`get`. Write fixture files into `STACK_SAMPLE_DIR=$(mktemp -d)` with ticks T = 100, 110, 120, 130 and `hz=$(getconf CLK_TCK)`:
  - `metrics-msg.txt`: `goim_msg_sends_total{code="OK"}` 10, 30, 5, 25; `go_goroutines` 7, 9, 8, 8; one `goim_msg_send_seconds_bucket{phase="total",le="0.001"}` line per tick.
  - `mongo-ops.txt`: s0 `h1` insert 100, 110, then `h2` insert 3, 13 (other fields 0); s1 `h3` insert 0, 10, then `none` at 120, then `h3` 30.
  - `cpu-proc.txt`: `msg` ticks 0, hz, 2·hz, 3·hz; RSS 1024, 2048, 1024, 1024.
  - `cpu-set.txt`: `cpu0` user 0/10/20/30, system 0, idle 0/10/20/30, softirq 0, steal 0.
  - `redis.txt`: `redis hgetall` calls 0, 10, 20, 30, usec 0, 100, 200, 300.
  - `loadgen-lg.jsonl`: `{"t": T, "stats": {"messaging": {"sends_ok": {"group": 0|10|20|30}}}}`.
  - `missed.txt`: `120 metrics-logic`.
  Checks on `s=$(stack_sample_summary 100 130 all=0)`:
  1. "summary: window" — `window_s == 30 and ticks == 4`.
  2. "summary: a counter reset" (Review Focus 2) — `counters.msg['goim_msg_sends_total{code="OK"}']` is `{"delta": 45, "per_s": 1.5}` (20, then 5 after the reset, then 20).
  3. "summary: gauges, no buckets" — `gauges.msg.go_goroutines == {"last": 8, "max": 9}`, and no key containing `_bucket` anywhere in `counters` or `gauges`.
  4. "summary: a primary change" (Review Focus 2) — `mongo.s0.primaries == ["h1", "h2"]`, `mongo.s0.per_s.insert == 20/30` (the step across the change skipped); `mongo.s1.no_primary == 1`, `mongo.s1.per_s.insert == 10/30` (only 100 → 110 counts: both steps that touch `none` are skipped; the rule, stated in a comment: a step counts only between two answering samples of the same primary).
  5. "summary: process and set CPU" — `cpu.msg == {"cpu_s": 3.0, "cores": 0.1, "rss_mb_max": 2}`; `cpusets.all.user_pct == 50.0 and idle_pct == 50.0 and busy_cores == 0.5`.
  6. "summary: redis and loadgen" — `redis.redis.hgetall == {"calls_per_s": 1.0, "usec_per_call": 10.0}`; `loadgen.lg["sends_ok.group"].per_s == 1.0`.
  7. "summary: misses counted" (Review Focus 3) — `missed == {"metrics-logic": 1}`.
  8. "summary: a sub-window" — `stack_sample_summary 110 120` gives `window_s == 10` and the sends delta 5.
  9. "summary: one tick" — `stack_sample_summary 100 100` is `{"window_s": 0, "ticks": 1}`.

- [ ] **Step 2: Run it to see it fail**

Run: `scripts/stack_sample_test.sh` → FAIL lines: `stack_sample_summary: command not found`.

- [ ] **Step 3: Implement `stack-sample.sh`** and source it from `stack.sh`.
  - Header comment: what the sampler is, the functions and settings, and the file table above (6d2 reads it there).
  - `stack_sample_tick T SPECS...`: one `curl -sf -m 5` per `stack_admins` line, filtered with awk to lines whose first field starts with `goim_`, `go_` or `process_` (no `#` lines), each prefixed with `T`; each `@ADDR` spec: `/stats` compacted to one JSON line with python3; with `STACK_MSG=1`: `timeout 5 "$STACK_DIR/bin/shards" ops -mongos 127.0.0.1:$((STACK_PORT_BASE + 40))`; every `stack_redis_names` node: `STACK_REDIS_TIMEOUT=2 stack_redis_node_cli NODE info commandstats`, parsed from `cmdstat_CMD:calls=N,usec=M,…`; every `STACK_ORDER` process and every extra `NAME=PID`: `stack_ticks` and `VmRSS`; `/proc/stat`'s `cpuN` lines. A failed source writes its `missed.txt` line and the tick goes on. Last: `T DURATION_MS` to `ticks.txt`.
  - `stack_sample_start`: refuse if `STACK_SAMPLER` is set and alive; `mkdir -p "$STACK_SAMPLE_DIR"`; run `while :; do t=$(date +%s); stack_sample_tick "$t" "$@"; sleep for the rest of STACK_SAMPLE_EVERY (none if the tick overran); done` in the background; `STACK_SAMPLER=$!`. (A background loop that sleeps is fine; the constraint forbids `while pgrep` waits.)
  - `stack_sample_stop`: `kill` and `wait` `STACK_SAMPLER` if set; unset it.
  - `stack_sample_summary T0 T1 SETS...`: one `python3 - "$STACK_SAMPLE_DIR" T0 T1 SETS... <<'PY'` program with the rules of *Interfaces* (hz from `os.sysconf("SC_CLK_TCK")`; CPU lists as `t2_cpulist_expand` reads them: `4-9,16-21`; numbers rounded to 3 decimals).
  - `stack_down`: first line `stack_sample_stop`.

- [ ] **Step 4: Run the fixture part**

Run: `scripts/stack_sample_test.sh` with `STACK_MONGOD=/nonexistent` → the 9 fixture checks `ok`, then `skip` for the live part, exit 0.

- [ ] **Step 5: Write the live part** (after the fixtures; skip with exit 0 when `redis-server`, `mongod` or `mongos` is missing, as `stack_msg_test.sh`). Settings: `STACK_PORT_BASE=${STACK_PORT_BASE:-17300} STACK_GATEWAYS=1 STACK_PIN=0 STACK_MSG=1 STACK_MONGO_MEMBERS=1 STACK_MONGO_CACHE_GB=0.25 STACK_SAMPLE_EVERY=5 STACK_MSG_ARGS=(-mutex-profile-fraction 5)`; `unset STACK_SAMPLE_DIR` (default dir); `. scripts/loadgen.sh`; trap `lg_stop; stack_down; rm -rf "$STACK_DIR"`. Steps: `stack_build`; `stack_up` (check "up: msg stack Ready"); `lg_start smp -mode sdk -clients 100 -rate 100 -uid-prefix smp -send-every 2s`; `stack_sample_start "loadgen=$LG_PID@$(lg_control)"`; `t0=$(date +%s)`; `lg_wait_online 100 60` (check "loadgen: 100 online"); `sleep 40`; `t1=$(date +%s)`; `stack_sample_stop`; read the mutex profile (check 6) and `lg_stop`; then the checks; `stack_down`; checks 7–8. `d=$STACK_DIR/artifacts/samples`.
  1. "sample: every file has samples" — `ticks.txt` has at least 5 lines; `metrics-logic.txt`, `metrics-msg.txt`, `metrics-gw-0.txt`, `loadgen-loadgen.jsonl`, `mongo-ops.txt`, `redis.txt`, `cpu-proc.txt`, `cpu-set.txt` each non-empty; `missed.txt` absent or empty (detail: its content).
  2. "sample: dashboard series" — `grep -q ' goim_msg_groups_total{' metrics-msg.txt` and `grep -q ' goim_gateway_msg_requests_total{cmd="group"' metrics-gw-0.txt`.
  3. "sample: retry and uconv series" — `' goim_msg_txn_retries_total{'` and `' goim_msg_uconv_writes_total{op="fanout"}'` in `metrics-msg.txt`.
  4. "sample: both shards with a primary" — `mongo-ops.txt` has `s0` and `s1` lines whose primary is not `none`.
  5. "summary: rates" — over `s=$(stack_sample_summary "$t0" "$t1" all=0-$(($(nproc) - 1)))`: `counters.msg['goim_msg_sends_total{code="OK"}'].per_s > 0`, `counters.msg['goim_msg_uconv_writes_total{op="fanout"}'].per_s > 0`, `mongo.s0.per_s.insert > 0 and mongo.s1.per_s.insert > 0` (one-to-one and group messages sit on different shards, 6a decision 19), `redis.redis.hgetall.calls_per_s > 0`, `cpu.msg.cores > 0 and cpu.loadgen.cores > 0`, `loadgen.loadgen["sends_ok.group"].per_s > 0`, `"all" in cpusets`; the detail prints the failing keys.
  6. "mutex: msg profile on" — `curl -sf "http://$MSG_ADMIN/debug/pprof/mutex?debug=1"` (after `. "$STACK_DIR/stack.env"`) contains `sampling period=5`.
  7. "down: clean" — `stack_health` prints nothing.
  8. "down: sampler stopped" (Review Focus 4) — just before `stack_down`, call `stack_sample_start` again and keep `$STACK_SAMPLER`; after `stack_down`, `kill -0` on that pid fails.
  Print, not checks: the summary's size in bytes, each file's bytes per tick (`wc -c` / ticks), the mean tick duration, and the run's wall time. (6d2 sizes its disk use from them.)

- [ ] **Step 6: Run the whole test** (nothing else running) in the background with notification.
Run: `STACK_REDIS_SERVER=$(command -v redis-server || echo .cache/redis/bin/redis-server) STACK_MONGOD=$(command -v mongod || echo .cache/mongodb/bin/mongod) scripts/stack_sample_test.sh; echo "rc=$?"`
Expected: every line `ok`, `stack_sample_test: all passed`, `rc=0`. Write down the printed sizes, the tick duration and the wall time for the Execution Notes.
A failed check: keep `STACK_DIR` (comment out the `rm -rf` for the run), read `logs/` and the sample files, debug (superpowers:systematic-debugging). A summary fault gets a fixture check first.

- [ ] **Step 7: Run the script gates.**
Run: `bash -n scripts/stack.sh scripts/stack-sample.sh scripts/stack_sample_test.sh` → no output.
Run in the background with notification: `make test-scripts` → PASS (its other scripts source `stack.sh`; the run proves the sampler's source line and `stack_down` change break nothing).

- [ ] **Step 8: Commit**

```bash
git add scripts/stack-sample.sh scripts/stack_sample_test.sh scripts/stack.sh Makefile
git commit -m "feat: sample a stack every 10s and summarize a window" \
  -m "stack_sample_start samples each process's metrics, loadgen stats, each shard primary's opcounters, Redis command stats and CPU into time-series files. stack_sample_summary turns a time window into one JSON object with rates, CPU per process and per CPU set, and counter deltas. stack_down stops the sampler." \
  -m "Refs: messaging core plan 6d1, Task 5" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 6: Code 11000 on the sharded cluster, gates, record

**Files:**
- Modify: this plan (*Execution Notes*), `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md` (row 6 status)

**Interfaces:**
- Consumes: Task 1's `retries:` log lines; every earlier task.
- Produces: the 11000 finding for plan 1 and the roadmap; the record 6d2 starts from.

- [ ] **Step 1: Run the three concurrent tests 20 times on the local sharded cluster** (nothing else running), in the background with notification.
Run: `scripts/redis-local.sh "$(command -v redis-server || echo .cache/redis/bin/redis-server)" scripts/mongo-cluster-local.sh "$(command -v mongod || echo .cache/mongodb/bin/mongod)" go test -race -count=20 -p 1 -run 'TestConcurrentDuplicateSendsStoreOnce|TestConcurrentFirstSendsShareOneHead|TestConcurrentGroupCreatesMakeOneGroup' -v ./internal/msgstore/ 2>&1 | tee "$(mktemp -d)/11000.log" | grep -E 'retries:|^(ok|FAIL|---)'`
Expected: PASS; 60 `retries:` lines. Sum them per test and cause. The finding: `dup_key` seen (how often: per test, in N of 20 runs, total count) or "not seen in 20 runs" per test. Also the `write_conflict`, `commit_unknown` and `other` sums. The `dup_key` loop is not changed either way (design).

- [ ] **Step 2: Run the gates,** each in the background with notification, one at a time (2 cores).
Run: `make test`, `make test-local`, `make test-mongo-cluster-local`, `make test-race-suite`, `go vet ./...` → each rc 0. Record the wall times. (`make test-scripts` ran in Task 5.)

- [ ] **Step 3: Final review** of the whole branch by one fresh reviewer (superpowers:requesting-code-review), with the design's *6d1* section and this plan; fix critical and important findings, each with a test or a check that failed first; list the minors.

- [ ] **Step 4: Record.** Replace the *Execution Notes* placeholder with: the date, the base and the commits; the Task 5 live run (the printed sizes, bytes per tick per file, mean tick duration, wall time); the 11000 finding in the wording of Step 1, with the other causes' sums; the gate wall times; the review's result; decisions made while executing; a *For 6d2* list (at least: the sampler's bytes per tick scaled to a 40-minute run; whether a 10 s tick on the host stays under 10 s with 2 gateways and 6 Redis nodes; anything found about `/stats` cost); and anything not verified. In the roadmap, row 6 status: after `6c done (2026-12-11, \`aa940d4\`);` insert `6d1 done (<date>, \`<last commit>\`);` and change `6b, 6d–6g to write` to `6b, 6d2–6g to write`. If the finding settles plan 1's open 11000 question, add one sentence to the 6d bullet below the table: "11000 on the sharded cluster: <finding> (plan 6d1)". Commit — subject `docs: record plan 6d1 of the messaging core`. Do not merge or push: the user decides.

- [ ] **Step 5: Clean up.** List leftover shells and processes (Global Constraints) and stop only those this session started.

---

## Not verified here

- Any number as performance, the sampler's cost at 200k clients, the `/stats` cost at that size: plan 6d2 on the Tier 2 host.
- `commit_unknown` from a real driver commit retry: no fault injection here (the local MongoDB runs without test commands). The monitor is unit-tested and seen on a real commit (`TestRunTxnSeesOneCommit`).
- The sampler on a Redis Cluster (`STACK_REDIS=cluster`, 6 nodes) and with 3-member replica sets: the code paths are the same loops over `stack_redis_names` and `listShards`; 6d2 runs them.
- The sampler across a failover or a process kill (6e, 6f): only the summary rules are fixture-tested.

## Execution Notes

(To be filled in by Task 6.)
