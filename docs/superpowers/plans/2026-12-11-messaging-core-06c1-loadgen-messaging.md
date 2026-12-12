# Messaging Core Plan 6c1 — Loadgen Messaging Mode: Traffic, Latency and Counters — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** loadgen's `sdk` mode can send one-to-one and group messages at a set per-client rate with auto-sync on, measures ack-to-body latency as three separate histograms (inline, pulled, catch-up), counts pulls by cause, the start-up re-pull, duplicates and end-of-run gaps, and `msg` gets a histogram of the `Gateway.Notify` call. Plan 6c2 adds the dev-box probe phase on top.

**Architecture:** Five tasks.
- **`msg`** (Task 1): `goim_msg_notify_rpc_seconds{result}` around the `Notify` call in `notifier.flush` (4a M5).
- **SDK hook** (Task 2): `sdk.Config.Trace` with two callbacks, `Pull(conv, after, cause)` before each PULL of the pull loop and `SyncDone(err)` at the end of each sync run. It changes no behaviour. It gives loadgen the pull causes (4b O9) and the end of the first sync (4b minor 10).
- **Message record** (Task 3): `internal/loadgen/msgrec.go`. One `msgClient` per client classifies each delivered message (history, inline, pulled, catch-up, own, system), finds duplicates, and keeps the delivered and own seqs above the start-up `Last` for the gap count. One `msgRec` per run aggregates counters and three `hist`s into `MsgStats`.
- **Config and wiring** (Task 4): four new `Config` fields and flags, the pairing and block functions, the SDK config with auto-sync and `Trace` when messaging is on, the events into the record, `Stats.Messaging`.
- **Traffic and end check** (Task 5): one sender goroutine per client after its first sync (group create, ticks, sends), `Runner.Finish` (stop, final sync, catch-up, gap count) called by `cmd/loadgen` before it writes the result, and an end-to-end test on an in-process stack with `msg` on MongoDB.

**Tech Stack:** Go 1.27, `internal/sdk`, `internal/msg`, `prometheus/client_golang`, `math/rand/v2`; tests: `testing/synctest` (SDK), `internal/testmongo`, `internal/testredis`.

**Spec:** `docs/superpowers/specs/2026-12-11-messaging-core-06c-loadgen-messaging-design.md` (*the design*; this plan implements it, split into 6c1 and 6c2). Parent spec: `docs/superpowers/specs/2026-11-30-messaging-core-design.md`, *Success criteria* (online delivery latency, no duplicates) and *Observability* (loadgen: ack-to-body latency for inline messages and for pulled ones). Roadmap: `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md`, row 6, the 6c line.

**Branch:** `feat/sp2-6c` from `main` at the commit that adds this plan. Plan 6c2 continues on the same branch.

**Runs where:** the dev box (2 cores, about 1.2 GB free, no Docker). No Tier 2 host step.

**Why split (6c1 / 6c2):** 6c1 is five tasks of new Go code with an end-to-end test on MongoDB. The probe phase (6c2) runs the sharded MongoDB stack and two loadgen runs of several minutes on the dev box, and its failures need debugging there. Together they would bring one execution session near half a context (project rule: keep sessions small). Each part ends with working, tested software: 6c1 a loadgen that sends and measures, tested in process; 6c2 the probe phase that runs it on a real stack.

## Global Constraints

- Anti-goal (design): with `-send-every 0` (the default), `sdk` mode behaves exactly as today: `NoAutoSync: true`, no `Trace`, no sender, and `/stats` and the result JSON have no `messaging` key (`omitempty`). SP1 scenarios and `make test-load-probe` phases 1–3 keep their results.
- Anti-goal (design): no latency figure mixes inline and pulled messages. Only `ack_to_body_inline` is held to the SLO, and plan 6c judges no SLO: no latency threshold anywhere in 6c.
- Latency (design, *Decided by the user*): `time.Now().UnixMilli() − Message.Ts`, at the `EventMessages` event, for messages not sent by this client (`Message.From != uid`) of kind `MSG_KIND_USER`. A negative value counts as 0.
- Flags and defaults (design; values the design left to the builder are fixed here): `-send-every` 0 (off); `-one2one` 0.5 (0..1); `-group-size` 10 (2..500, the spec's group limit); `-body-bytes` **100** (1..6144, `msgstore` `MaxBody`; 100 is a short text message and stays inline, `msg` `InlineMax` 1024). Send and group-create timeout **10s**. End check timeout **30s** (inside `lg_stop`'s 60s wait).
- The SDK hook changes no behaviour: every existing `internal/sdk` test passes unchanged; the hook's callbacks run on the client's run loop and must not block or call `Client` methods (as `OnEvent`).
- Metric: `goim_msg_notify_rpc_seconds{result="ok"|"error"}`, buckets `prometheus.ExponentialBuckets(0.0005, 2, 14)` (the style of `goim_msg_send_seconds`).
- No dev-box figure is presented as performance (2 cores).
- `make test`, `make test-local`, `make test-race-suite`, `make test-mongo-cluster-local` and `go vet ./...` stay green on the dev box. Timeouts honest for 2 cores: no test asserts a time below 100ms.
- No `while pgrep` wait loops in any command or script.
- Commits: STE style (imperative subject ~60 chars, short sentences, refs on their own line), ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

The inputs most likely to bite a user that the design implies but does not spell out. Each one has a test in the task named.

1. **Messaging off** (`-send-every 0`, every SP1 scenario). Expected: the SDK config is today's (`NoAutoSync` true, no `Trace`), no sender starts, and the stats JSON has no `messaging` key. → Task 4, `TestMessagingOffKeepsSDKModeAsItWas`.
2. **A restart with the same `-uid-prefix`** (6c2's restart, and any scenario run twice). Expected: a block's creator finds its group in the index after the first sync and creates no second group; the history is counted as re-pull, not timed. → Task 5, `TestE2EMessagingRestartRepullsAndReusesGroups` (`groups_created == 0` in the second run).
3. **A connection lost mid-run** (6f gateway kill, 6e failover). Expected: messages pulled after the loss go to `ack_to_body_catchup` until the next completed sync; inline messages stay inline; nothing goes to `ack_to_body_pulled` meanwhile. → Task 3, `TestLossSendsPullsToCatchupUntilTheNextSync`.
4. **An odd client count or a partial last block** (`-clients 21 -group-size 10`). Expected: the last client of an odd count pairs with the one before it; a last block of 2 or more makes a smaller group; a last block of 1 makes no group and its client sends one-to-one only. → Task 4, `TestPeerOf`, `TestBlockOf`.
5. **A client offline when the run ends.** Expected: the end check counts it as `unsynced`, not as a gap, and ends within its timeout. → Task 5, `TestFinishCountsOfflineClientsAsUnsynced`.

---

## File Structure

| File | Task | Responsibility |
|---|---|---|
| `internal/msg/metrics.go`, `notify.go`, `notify_test.go` | 1 | `NotifyRPCSeconds`, observed in `flush` |
| `internal/sdk/trace.go` (new), `client.go`, `notify.go`, `index.go`, `trace_test.go` (new) | 2 | `Trace`, `PullCause`, the cause per queued conversation, the two calls |
| `internal/loadgen/msgrec.go`, `msgrec_test.go` (new) | 3 | `msgClient`, `msgRec`, `seqSet`, `MsgStats`, `EndCheck` |
| `internal/loadgen/runner.go`, `sdkclient.go`, `msgtraffic.go` (new), `msgtraffic_test.go` (new), `cmd/loadgen/main.go`, `main_test.go` | 4, 5 | config, flags, pairing, wiring; sender and `Finish` |
| `internal/loadgen/e2e_test.go`, `msg_e2e_test.go` (new), `Makefile` | 5 | a stack with `msg`; the end-to-end tests; `MONGO_TEST_PKGS` |

---

### Task 1: The `Notify` call histogram in `msg`

**Files:**
- Modify: `internal/msg/metrics.go`, `internal/msg/notify.go:233-262` (`flush`)
- Test: `internal/msg/notify_test.go`

**Interfaces:**
- Consumes: `newNotifyEnv`, `notifyCfg`, `mkMsg`, `fakeGateway`, `startGateway`, `blackhole`, `refA` (existing test helpers).
- Produces: `Metrics.NotifyRPCSeconds *prometheus.HistogramVec // result: ok | error`, name `goim_msg_notify_rpc_seconds`, help "Gateway Notify call latency by result.". Plan 6c2 reads `goim_msg_notify_rpc_seconds_count`.

- [ ] **Step 1: Write the failing test**

```go
// 4a M5: every Notify call is timed, by result.
func TestNotifyRPCSecondsByResult(t *testing.T) {
	g := &fakeGateway{}
	cfg := notifyCfg(func(c *Config) { c.NotifyTimeout = 300 * time.Millisecond })
	env := newNotifyEnv(t, cfg, map[string]string{"gw-a": startGateway(t, g), "gw-b": blackhole(t)})
	m := mkMsg(1, 10)
	env.n.enqueue(refA, notifyEntry{connID: 1, uid: "u", m: m})
	env.n.enqueue(notifyRef{gw: "gw-b", epoch: 1}, notifyEntry{connID: 2, uid: "u", m: m})
	// waitFor 3s: rpcCount(env, "ok") == 1 and rpcCount(env, "error") >= 1
	// rpcCount reads the sample count of NotifyRPCSeconds.WithLabelValues(result)
	// through dto.Metric (as gateway's histDTO does)
}
```

- [ ] **Step 2: Run it to see it fail**

Run: `go test ./internal/msg/ -run TestNotifyRPCSecondsByResult`
Expected: build failure, `NotifyRPCSeconds` undefined.

- [ ] **Step 3: Implement.** Add the field and register it in `NewMetrics`. In `flush`, take `start := time.Now()` just before `t.client.Notify`, and after it observe `time.Since(start).Seconds()` with label `ok` or `error` (the same `err` test as `NotifyBatches`).

- [ ] **Step 4: Run the tests**

Run: `go test -race ./internal/msg/` → PASS (the MongoDB tests skip).

- [ ] **Step 5: Commit**

```bash
git add internal/msg/metrics.go internal/msg/notify.go internal/msg/notify_test.go
git commit -m "feat: time the msg Notify call to the gateway" \
  -m "Add goim_msg_notify_rpc_seconds by result, ok or error. It measures the Notify RPC in flush." \
  -m "Refs: messaging core plan 6c1, Task 1; plan 4a M5" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 2: The SDK `Trace` hook

**Files:**
- Create: `internal/sdk/trace.go`, `internal/sdk/trace_test.go`
- Modify: `internal/sdk/client.go` (`Config.Trace`, `Client.pullCause`), `internal/sdk/notify.go` (`queuePull` and its four callers, `pullRun`, `pullDone`), `internal/sdk/index.go` (`syncDone`, `clearIndex`)

**Interfaces:**
- Consumes: the test helpers `newConvGW`, `testClient`, `newFake`, `syncing`, `stormWindow`, `syncResp`, `convEntryPB`, `pullAfters`, `wantDelivered`, `convA`, `convB` (existing).
- Produces (Tasks 3–5 use them):

```go
// internal/sdk/trace.go

// PullCause is what queued a conversation for the pull loop (Trace.Pull).
type PullCause int

const (
	PullNotify  PullCause = iota + 1 // a NOTIFY above Held + 1, or one without its message inline
	PullSend                         // the device's own Send or group change above Held + 1 (plan 4b O9)
	PullCatchup                      // the catch-up after a sync, or Catchup
)

func (p PullCause) String() string // "notify", "send", "catchup"; "" for another value

// Trace is instrumentation (loadgen, plan 6c). It changes no behaviour. Its
// funcs run on the client's run loop, like OnEvent: they must not block or
// call Client methods. A nil func is skipped.
type Trace struct {
	// Pull: the pull loop sends one PULL of conv after seq after. cause is
	// what queued the conversation's current turn.
	Pull func(conv string, after int64, cause PullCause)
	// SyncDone: a sync run ended; err nil means every page merged.
	SyncDone func(err error)
}

// internal/sdk/client.go: Config.Trace Trace
```

- [ ] **Step 1: Write the failing tests** in `trace_test.go`. Each records its calls through a mutex-guarded slice.

```go
// The cause is the one that first queued the conversation: a plain notify,
// then the device's own Send above Held + 1. The pulls are the same as
// without the hook.
func TestTracePullNamesNotifyAndSend(t *testing.T) {
	// synctest; g := newConvGW(); g.add(convA, 1); Trace.Pull records "a/<after>/<cause>"
	// push plain(convA, 1) -> delivered [1/p]
	// g.add(convA, 2, 3); g.acks = [OK seq 3]; c.Send(convA) -> delivered [2/p 3/p]
	// want trace [a/0/notify a/1/send]; pullAfters(g) == "[a/0 a/1]"
}

// The catch-up a sync schedules is named catchup (TestSyncSchedulesCatchup's setup).
func TestTracePullNamesCatchup(t *testing.T) {
	// syncing + stormWindow(10s, 10s); onSync ver 0 -> convA last 3
	// after 10s: trace [a/0/catchup]; delivered [1/p 2/p 3/p]
}

// SyncDone runs once per sync run: nil after the login sync, the final
// error after a refused one.
func TestTraceSyncDone(t *testing.T) {
	// syncing; first onSync answers OK -> SyncDone calls [nil]
	// c.Sync(ctx) with onSync answering MSG_CODE_BAD_REQUEST -> calls [nil, err], err is *MsgError BAD_REQUEST
}

func TestPullCauseString(t *testing.T) {
	// "notify", "send", "catchup"; PullCause(0).String() == ""
}
```

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/sdk/ -run 'Trace|PullCause'`
Expected: build failure, `Trace` and `PullCause` undefined.

- [ ] **Step 3: Implement.**
- `queuePull(conv string, seq int64, cause PullCause)`: when `conv` has no `pullWant` entry yet, set `c.pullCause[conv] = cause` (make the map on first use). Callers: `onNotify` → `PullNotify`; `sentSeq` → `PullSend`; the `scheduleCatchup` timer and `Catchup` → `PullCatchup`.
- `pullRun`: in its first `c.do` of each page (where it reads `after`), when the account matches and `c.cfg.Trace.Pull` is set, call it with `conv`, `after` and `c.pullCause[conv]`.
- `pullDone`: delete `c.pullCause[conv]` where it deletes `c.pullWant[conv]`. `clearIndex`: `c.pullCause = nil` with `pullWant`.
- `syncDone`: first line, call `c.cfg.Trace.SyncDone(err)` when set.
- Doc comment on `Config.Trace`: "Instrumentation for loadgen (plan 6c); changes no behaviour."

- [ ] **Step 4: Run the tests**

Run: `go test -race ./internal/sdk/` → PASS, every existing test unchanged.
Run: `make test-local` → PASS (the SDK's MongoDB e2e tests run too).

- [ ] **Step 5: Commit**

```bash
git add internal/sdk/trace.go internal/sdk/trace_test.go internal/sdk/client.go internal/sdk/notify.go internal/sdk/index.go
git commit -m "feat: add an SDK trace hook for pulls and syncs" \
  -m "Config.Trace calls Pull before each PULL with the cause that queued the conversation: notify, send or catchup. It calls SyncDone at the end of each sync run. Behaviour does not change. Loadgen counts pulls and finds its first sync with it." \
  -m "Refs: messaging core plan 6c1, Task 2; plan 4b O9 and minor 10" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 3: The message record

**Files:**
- Create: `internal/loadgen/msgrec.go`, `internal/loadgen/msgrec_test.go`

**Interfaces:**
- Consumes: `hist`, `newHist`, `Dist` (`hist.go`); `sdk.Conv`, `sdk.PullCause`; `clientpb.Message`, `clientpb.MsgKind_MSG_KIND_SYSTEM`.
- Produces (Tasks 4–5 use them):

```go
// MsgStats is the messaging part of Stats (sdk mode with SendEvery > 0).
type MsgStats struct {
	GroupsCreated    int64            `json:"groups_created"`
	GroupsFailed     map[string]int64 `json:"groups_failed"`      // by reason, as SendsFailed
	SendsOK          map[string]int64 `json:"sends_ok"`           // "one2one", "group"
	SendsFailed      map[string]int64 `json:"sends_failed"`       // final code name, "timeout", "closed", "error"
	Skipped          map[string]int64 `json:"skipped"`            // ticks: "offline", "in_flight"
	Received         map[string]int64 `json:"received"`           // live messages: "inline", "pulled", "catchup" (timed), "own", "system" (not timed)
	Pulls            map[string]int64 `json:"pulls"`              // PULL requests by sdk.PullCause name
	RepullMsgs       int64            `json:"repull_msgs"`        // history: seq <= the conv's start-up Last; not timed
	RepullPulls      int64            `json:"repull_pulls"`       // PULLs with after below the start-up Last (also in Pulls)
	Duplicates       int64            `json:"duplicates"`         // a delivered seq at or below the highest delivered
	TimedBeforeStart int64            `json:"timed_before_start"` // self-check: a timed message with Ts before its client started
	Inline           Dist             `json:"ack_to_body_inline"`
	Pulled           Dist             `json:"ack_to_body_pulled"`
	Catchup          Dist             `json:"ack_to_body_catchup"`
	End              EndCheck         `json:"end_check"`
}

// EndCheck is Runner.Finish's result.
type EndCheck struct {
	Done     bool  `json:"done"`
	Clients  int64 `json:"clients"`   // clients checked
	Unsynced int64 `json:"unsynced"`  // no first sync, or the final sync failed: not checked
	CaughtUp int64 `json:"caught_up"` // conversations the end check had to pull (Catchup)
	GapConvs int64 `json:"gap_convs"`
	GapMsgs  int64 `json:"gap_msgs"`
	Ms       int64 `json:"ms"`
}

type msgRec struct{ /* one mutex; counters; three *hist */ }
func newMsgRec() *msgRec
func (r *msgRec) sendOK(kind string)
func (r *msgRec) sendFailed(reason string)
func (r *msgRec) skip(reason string)
func (r *msgRec) groupCreated(err error)    // nil: created; else failReason(err)
func (r *msgRec) end(e EndCheck)
func (r *msgRec) stats() MsgStats           // copies; every map non-nil; Dist over the samples (dist(h.n))
func failReason(err error) string           // *sdk.MsgError: its Code.String(); context.DeadlineExceeded: "timeout";
                                            // sdk.ErrClosed or sdk.ErrLoggedOut: "closed"; else "error"

// msgClient is one client's record. Every method takes mu: the client's
// run loop, its sender and the end check call them.
type msgClient struct{ /* mu, rec, uid, startMs, online, steady, synced, base, early, cause, convs, group, target */ }
func newMsgClient(rec *msgRec, uid string, startMs int64) *msgClient
func (m *msgClient) setOnline(on bool)                       // false: also steady = false
func (m *msgClient) synced(page []sdk.Conv)                  // EventSynced
func (m *msgClient) syncDone(err error) (first bool)         // Trace.SyncDone; first: the first completed sync
func (m *msgClient) pull(conv string, after int64, cause sdk.PullCause) // Trace.Pull
func (m *msgClient) messages(conv string, msgs []*clientpb.Message, byPull bool, nowMs int64) // EventMessages
func (m *msgClient) sent(conv string, seq int64)             // own Send or GroupCreate OK
func (m *msgClient) isOnline() bool
func (m *msgClient) firstSynced() bool
func (m *msgClient) groupConv() string                       // "" until known
func (m *msgClient) setGroup(conv string)
func (m *msgClient) endTarget(convs []sdk.Conv) (behind []string) // after the final sync
func (m *msgClient) missing() (convs, msgs int64)            // against the end target

// seqSet holds seqs above lo, as bits.
type seqSet struct{ lo int64; bits []uint64 }
func (s *seqSet) add(seq int64)               // seq <= lo is ignored
func (s *seqSet) count(from, to int64) int64  // members in [from, to]
```

Rules `msgClient` applies (the design's *Measurement*, made exact):
- **Start-up `Last` (`base`)**: before the first completed sync, `synced` sets `base[conv] = max(base[conv], Conv.Last)` for each page entry. After it, `base` does not change. A conversation absent from it has base 0.
- **Group**: `synced` (any time) remembers the smallest `ID` with prefix `"g:" + AppID + ":"` whose `Conv.Active()` holds, unless a group is already set.
- **`syncDone(nil)`**: `steady = online`. The first time: `synced = true`, then the early messages and early pulls are applied in arrival order by the rules below, and it returns true.
- **`pull`**: `Pulls[cause]++`; `cause[conv] = cause`. When synced and `after < base[conv]`: `RepullPulls++`. Before the first sync: kept as an early pull.
- **`messages`**, each message: before the first sync, kept as an early message with its latency and the current `steady` and `cause[conv]`. Else: a seq at or below the conv's highest delivered seq is a duplicate (not counted further); a seq at or below `base[conv]` is history (`RepullMsgs`); otherwise it is live: it is added to the conv's `seqSet` (`lo = base[conv]`), then `From == uid` → `received["own"]`; kind system → `received["system"]`; else timed: not by pull → inline; by pull and (`cause[conv] == PullCatchup` or not `steady`) → catchup; else pulled. `Ts < startMs` adds `TimedBeforeStart`.
- **`sent`**: adds seq to the conv's `seqSet`.
- **`endTarget`**: for each `Active` conv: `lo = max(base[conv], Join − 1)`, target `(lo, Last]`; returns the convs where `missing` is above 0. **`missing`**: per target conv, `(Last − lo) − seqSet.count(lo+1, Last)`, floored at 0; `convs` counts those above 0.

- [ ] **Step 1: Write the failing tests** (`msgrec_test.go`; messages built with a helper `um(seq, from, ts)` for a user message; `uid "me"`, `startMs 1000`):

```go
func TestSeqSetAddAndCount(t *testing.T) {
	// lo 10: add 11, 12, 75, 10 (ignored), 12 again -> count(11, 75) == 3, count(13, 74) == 0, count(1, 100) == 3
}

// Live messages are timed by path; own and system ones are counted, not timed.
func TestMessagesAreTimedByPath(t *testing.T) {
	// online, syncDone(nil) (first: true), now 5000
	// messages("s:im:a:b", [um(1,"u2",4900)], false) -> Inline.N 1, Inline.Max 100, received inline 1
	// messages(conv, [um(2,"u2",4800)], true) with cause[conv] = PullNotify -> Pulled.N 1, Max 200
	// messages(conv, [um(3,"me",4900)], true) -> received own 1, no new sample
	// messages(conv, [system seq 4]) -> received system 1
	// a Ts of 6000 (later than now) -> a sample of 0
}

// 4b minor 10: history up to the start-up Last is counted, never timed.
func TestStartupHistoryIsCountedNotTimed(t *testing.T) {
	// synced([{ID: conv, Last: 5}]); pull(conv, 0, PullCatchup) before syncDone -> early
	// syncDone(nil) -> RepullPulls 1, Pulls["catchup"] 1
	// messages(conv, seqs 1..6 by pull) -> RepullMsgs 5, Catchup.N 1 (seq 6), TimedBeforeStart 0
	// a later pull(conv, 5, PullNotify) -> RepullPulls still 1
}

// Messages delivered before the first sync completes are classified once it does.
func TestEarlyMessagesAreClassifiedAtTheFirstSync(t *testing.T) {
	// messages(conv, [um(3,"u2",900)], false) before any sync -> no counter moves yet
	// synced([{ID: conv, Last: 2}]); syncDone(nil) -> Inline.N 1; TimedBeforeStart 1 (Ts 900 < 1000)
	// and with Last 3 instead: RepullMsgs 1, Inline.N 0
}

// Review Focus 3.
func TestLossSendsPullsToCatchupUntilTheNextSync(t *testing.T) {
	// online, syncDone(nil); setOnline(false); setOnline(true)
	// by pull (cause notify) -> Catchup.N 1; inline -> Inline.N 1
	// syncDone(nil) -> by pull (cause notify) -> Pulled.N 1
	// by pull with cause catchup while steady -> Catchup.N 2
}

func TestDuplicatesAreCountedOnce(t *testing.T) {
	// delivered 1, 2, then 2 and 1 again -> Duplicates 2, Inline.N 2
}

// The gap count: own sends fill their seqs; join bounds a group joined late.
func TestEndTargetAndMissing(t *testing.T) {
	// one-to-one conv: delivered 1, 2, 4; sent(conv, 3); Last 5 -> behind [conv], missing (1, 1)
	// then delivered 5 -> missing (0, 0)
	// group conv: Join 7, Last 9, delivered 8, 9 -> missing (1, 1) (seq 7, the add message)
	// a left conv (Left > Join) is not a target
	// base 4 from the first sync, Last 6, delivered 5, 6 -> no gap
}

func TestGroupIsTheSmallestActiveGroupConv(t *testing.T) {
	// synced pages with "s:im:a:b", "g:im:bbb", "g:im:aaa" (Left > Join), "g:im:ccc" -> groupConv() == "g:im:bbb"
	// setGroup("g:im:zzz") before any page -> stays "g:im:zzz"
}

func TestFailReason(t *testing.T) {
	// &sdk.MsgError{Code: NOT_MEMBER} -> "MSG_CODE_NOT_MEMBER"; context.DeadlineExceeded (wrapped too) -> "timeout";
	// sdk.ErrClosed, sdk.ErrLoggedOut -> "closed"; errors.New("x") -> "error"
}
```

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/loadgen/ -run 'SeqSet|Timed|Startup|Early|Loss|Duplicates|EndTarget|GroupIsThe|FailReason'`
Expected: build failure, `seqSet`, `msgClient`, `msgRec` undefined.

- [ ] **Step 3: Implement** `msgrec.go` as the Interfaces and rules say. `msgRec` takes one mutex per call, as `Recorder` does. `msgClient` calls into `msgRec` while it holds its own `mu` (lock order: `msgClient.mu`, then `msgRec.mu`; `msgRec` never calls back). Check the `sdk.MsgError` code names against `clientpb.MsgCode` (`MsgCode.String()`).

- [ ] **Step 4: Run the tests**

Run: `go test -race ./internal/loadgen/ -run 'SeqSet|Timed|Startup|Early|Loss|Duplicates|EndTarget|GroupIsThe|FailReason'` → PASS.
Run: `go vet ./internal/loadgen/` → no output.

- [ ] **Step 5: Commit**

```bash
git add internal/loadgen/msgrec.go internal/loadgen/msgrec_test.go
git commit -m "feat: record loadgen message deliveries and latency" \
  -m "A per-client record sorts each delivered message by position and path. History up to the start-up Last is counted, not timed. Inline, pulled and catch-up latencies go to three histograms. It also counts duplicates and the gaps at the end." \
  -m "Refs: messaging core plan 6c1, Task 3" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 4: Messaging config, flags and wiring

**Files:**
- Create: `internal/loadgen/msgtraffic.go`, `internal/loadgen/msgtraffic_test.go`
- Modify: `internal/loadgen/runner.go` (`Config`, `New`, `Runner.msgs`, `Stats`), `internal/loadgen/sdkclient.go` (`sdkClient.m`, `newSDK`, `event`), `cmd/loadgen/main.go`, `cmd/loadgen/main_test.go`

**Interfaces:**
- Consumes: Task 2's `sdk.Trace`; Task 3's `msgRec`, `msgClient`, `MsgStats`.
- Produces (Task 5 uses them):

```go
// internal/loadgen/runner.go: new Config fields
SendEvery time.Duration // sdk: each client sends one message every SendEvery after its first sync; 0: no messaging (plan 6c)
One2One   float64       // the share of sends that are one-to-one, 0..1
GroupSize int           // clients per group block, 2..500
BodyBytes int           // message body bytes, 1..6144

// Stats: Messaging *MsgStats `json:"messaging,omitempty"` // nil without messaging

// internal/loadgen/msgtraffic.go
// msgRun is a run's messaging state; Runner.msgs is nil without messaging.
type msgRun struct {
	rec  *msgRec
	body []byte          // BodyBytes of 'x'
	stop chan struct{}   // closed by Finish: no more ticks (Task 5)
	// Task 5 adds the run context, the sends WaitGroup and the Finish once.
}

// peerOf is client i's one-to-one peer of n (n >= 2): i^1, or i-1 when i^1 is n.
func peerOf(i, n int) int
// blockOf is the group block of client i among n in blocks of size: its
// first client and its client count (the last block may be smaller).
// count < 2 means no group.
func blockOf(i, n, size int) (first, count int)

// internal/loadgen/sdkclient.go
// sdkConfig is the SDK config of client sc (newSDK uses it; tests read it).
func (r *Runner) sdkConfig(sc *sdkClient) sdk.Config
// sdkClient.m *msgClient: nil without messaging
// sdkClient.firstSync(): called once, from Trace.SyncDone, when m.syncDone returns true.
//   Task 4: empty body with a comment "the sender starts here (Task 5)"; Task 5 fills it.
```

- [ ] **Step 1: Write the failing tests**

`internal/loadgen/msgtraffic_test.go`:

```go
// Review Focus 4.
func TestPeerOf(t *testing.T) {
	// n 4: 0->1, 1->0, 2->3, 3->2; n 5: 4->3; n 2: 0->1, 1->0
}

func TestBlockOf(t *testing.T) {
	// n 25, size 10: 0->(0,10), 9->(0,10), 10->(10,10), 24->(20,5)
	// n 21, size 10: 20->(20,1) (no group); n 3, size 10: 2->(0,3)
}

func TestNewRefusesBadMessaging(t *testing.T) {
	// with SendEvery 1s, each refused, the error naming the field:
	//   Mode "light" -> "sdk mode"; Clients 1 -> "2 clients"; One2One -0.1 and 1.1 -> "one2one";
	//   GroupSize 1 and 501 -> "group size"; BodyBytes 0 and 6145 -> "body bytes"
	// SendEvery -1s -> "send-every"
	// SendEvery 0 with GroupSize 0, BodyBytes 0 -> accepted (fields unused)
}

// Review Focus 1: the anti-goal.
func TestMessagingOffKeepsSDKModeAsItWas(t *testing.T) {
	// New(Config{Mode: "sdk", Clients: 2, Rate: 1, UIDPrefix: "x"}, env)
	// cfg := r.sdkConfig(&sdkClient{r: r, i: 0}): cfg.NoAutoSync true, cfg.Trace.Pull nil, cfg.Trace.SyncDone nil
	// r.msgs == nil; json.Marshal(r.Stats()) has no "messaging" key
}

func TestMessagingOnSyncsAndTraces(t *testing.T) {
	// SendEvery 1s, One2One 0.5, GroupSize 10, BodyBytes 100
	// cfg.NoAutoSync false, both Trace funcs set; len(r.msgs.body) == 100
	// Stats().Messaging != nil with empty maps
}

// The events reach the record.
func TestEventsFeedTheMessageRecord(t *testing.T) {
	// sc := &sdkClient{r: r, i: 0, m: newMsgClient(r.msgs.rec, r.uid(0), 0)}
	// sc.event(EventOnline), cfg.Trace.SyncDone(nil), sc.event(EventMessages inline, from "x-1", Ts now-50)
	// -> Stats().Messaging.Received["inline"] == 1, Inline.N == 1
	// sc.event(EventWaiting after online) then a by-pull message -> Catchup.N == 1
}
```

`cmd/loadgen/main_test.go`, `TestRunRefusesBadFlags`, new rows:

```go
{[]string{"-env", "ENV", "-send-every", "1s"}, "sdk mode"},
{[]string{"-env", "ENV", "-mode", "sdk", "-send-every", "1s", "-group-size", "501"}, "group size"},
{[]string{"-env", "ENV", "-mode", "sdk", "-send-every", "1s", "-one2one", "2"}, "one2one"},
{[]string{"-env", "ENV", "-mode", "sdk", "-send-every", "1s", "-body-bytes", "0"}, "body bytes"},
```

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/loadgen/ ./cmd/loadgen/`
Expected: build failures (`peerOf`, `blockOf`, `sdkConfig`, `SendEvery` undefined).

- [ ] **Step 3: Implement.**
- `New`: when `SendEvery != 0`, check in this order and refuse with `loadgen: ...` errors that contain the words the tests name: `SendEvery < 0` ("send-every must not be negative"), mode not `sdk` ("send-every needs sdk mode"), `Clients < 2` ("messaging needs at least 2 clients"), `One2One` outside [0, 1] ("one2one %v, want 0–1"), `GroupSize` outside [2, 500] ("group size %d, want 2–500"), `BodyBytes` outside [1, 6144] ("body bytes %d, want 1–6144"). Then `r.msgs = &msgRun{rec: newMsgRec(), body: bytes.Repeat([]byte("x"), BodyBytes), stop: make(chan struct{})}`.
- `sdkConfig`: today's `newSDK` config, moved; when `r.msgs != nil`: `NoAutoSync: false` and `Trace{Pull: sc.m.pull, SyncDone: sc.syncDone}`, where `sc.syncDone(err)` calls `sc.m.syncDone(err)` and, when it returns true, `sc.firstSync()`. The `NoAutoSync` comment: "the SP1 scenarios run no msg service; with -send-every, plan 6c syncs".
- `newSDK`: when `r.msgs != nil`, `sc.m = newMsgClient(r.msgs.rec, r.uid(i), time.Now().UnixMilli())` before `sdk.New`.
- `event`: when `sc.m != nil`: `EventOnline` → `m.setOnline(true)`; the branch where an online client is lost → `m.setOnline(false)`; `EventSynced` → `m.synced(e.Convs)`; `EventMessages` → `m.messages(e.Conv, e.Msgs, e.ByPull, now.UnixMilli())`.
- `Stats`: `Messaging` from `r.msgs.rec.stats()` when `r.msgs != nil`.
- `cmd/loadgen`: flags `-send-every` (0, "sdk: each client sends one message every this long after its first sync, with auto-sync on; 0: no messaging"), `-one2one` (0.5, "sdk messaging: share of one-to-one sends; the rest go to the client's group"), `-group-size` (10, "sdk messaging: clients per group, 2–500"), `-body-bytes` (100, "sdk messaging: message body bytes, 1–6144"). The package doc names the messaging flags and plan 6c.

- [ ] **Step 4: Run the tests**

Run: `go test -race ./internal/loadgen/ ./cmd/loadgen/` → PASS (every existing loadgen test unchanged).
Run: `go vet ./...` → no output.

- [ ] **Step 5: Commit**

```bash
git add internal/loadgen/msgtraffic.go internal/loadgen/msgtraffic_test.go internal/loadgen/runner.go internal/loadgen/sdkclient.go cmd/loadgen/main.go cmd/loadgen/main_test.go
git commit -m "feat: add the loadgen messaging flags and wiring" \
  -m "-send-every turns messaging on in sdk mode, with -one2one, -group-size and -body-bytes. Auto-sync and the SDK trace go on only then. The events feed the message record, and /stats gets a messaging part. With -send-every 0 nothing changes." \
  -m "Refs: messaging core plan 6c1, Task 4" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 5: Traffic, the end check, and the end-to-end tests

**Files:**
- Modify: `internal/loadgen/msgtraffic.go`, `internal/loadgen/runner.go` (`Run` sets the messaging context), `internal/loadgen/sdkclient.go` (`firstSync`), `cmd/loadgen/main.go`, `internal/loadgen/e2e_test.go` (stack with `msg`), `Makefile` (`MONGO_TEST_PKGS`), this plan (*Execution Notes*), the roadmap (row 6)
- Create: `internal/loadgen/msg_e2e_test.go`
- Test: `internal/loadgen/msgtraffic_test.go`, `internal/loadgen/msg_e2e_test.go`, `cmd/loadgen/main_test.go`

**Interfaces:**
- Consumes: Task 4's `msgRun`, `peerOf`, `blockOf`, `sdkClient.m`, `firstSync`; Task 3's `msgClient` methods, `msgRec.sendOK`/`sendFailed`/`skip`/`groupCreated`/`end`, `failReason`; `sdk.Client.Send`, `GroupCreate`, `Sync`, `Conversations`, `Catchup`; `Runner.eachSDK`.
- Produces (plan 6c2 and 6d–6g use them):

```go
// internal/loadgen/msgtraffic.go
const sendTimeout = 10 * time.Second // each Send and GroupCreate

// msgRun gains: ctx context.Context (Run's, set before the first client
// starts), sends sync.WaitGroup (sends in flight), once sync.Once (Finish).

// talk is client sc's sender, started by firstSync. The first client of a
// block of 2 or more (blockOf) creates the block's group with the others'
// uids unless it knows a group already (a restart); a failed create is
// counted (groups_failed) and not retried. Then a tick every SendEvery, the
// first at a random point in [0, SendEvery). A tick is skipped ("offline")
// when the client is not online, and ("in_flight") while its last send
// runs; else one send starts: one-to-one to peerOf (kind "one2one") with
// probability One2One, or when no group is known or its block has none;
// else to its group (kind "group"). It ends when msgRun.stop closes or ctx ends.
func (sc *sdkClient) talk()

// Finish ends the traffic and runs the end check once (later calls and a
// run without messaging return at once). Within timeout: close the ticks;
// wait for the sends in flight; wait 2s for the notifies in flight; then for
// every started client: a client never synced, or whose Sync(ctx) fails, is
// unsynced; else m.endTarget(Conversations()), and Catchup for each conv
// behind (caught_up). Then wait, polling every 200ms, until no checked
// client is missing a message or the deadline; then count the gaps. The
// result goes to MsgStats.End with Done true.
func (r *Runner) Finish(timeout time.Duration)

// cmd/loadgen: endCheckTimeout = 30 * time.Second; after <-ctx.Done(),
// r.Finish(endCheckTimeout), then writeResult.
```

```go
// internal/loadgen/e2e_test.go: startStack's body moves into
// startStackWith(t, n, withMsg, opts...) (env Env, stop []func(), msgReg *prometheus.Registry).
// startStack calls it with false and is otherwise unchanged. withMsg:
// testmongo.Require(t); one testredis client shared by Logic's and msg's
// store; msgstore on testmongo.DB(t) with EnsureIndexes; msg.NewServer
// (GRPCAddr and AdminAddr "127.0.0.1:0") dialing gateways through the kicks
// map; it starts after Logic and before the gateways; each gateway gets
// MsgTarget = msg's gRPC address.
```

- [ ] **Step 1: Write the failing tests**

`msgtraffic_test.go`:

```go
// Review Focus 5: no stack answers, so no client ever syncs.
func TestFinishCountsOfflineClientsAsUnsynced(t *testing.T) {
	// New(Config{Mode: "sdk", Clients: 2, Rate: 100, UIDPrefix: "x", SendEvery: time.Second,
	//   One2One: 0.5, GroupSize: 10, BodyBytes: 10}, env with gateway 127.0.0.1:1); stop := run(r)
	// waitFor 2 started; begin := time.Now(); r.Finish(time.Second)
	// End: Done true, Clients 2, Unsynced 2, GapMsgs 0; time.Since(begin) < 5s
	// a second Finish returns at once with the same End; stop()
}

func TestFinishWithoutMessagingDoesNothing(t *testing.T) {
	// sdk run, SendEvery 0: Finish(time.Second) returns, Stats().Messaging == nil
}
```

`msg_e2e_test.go` (each test calls `testmongo.Require(t)` through `startStackWith`; `r.cfg.windows = sdk.DefaultWindows()` with `Storm = sdk.Window{Lo: 0, Hi: time.Second}`, so catch-ups and the start-up re-pull run within 1s):

```go
// 6 clients, one gateway, -group-size 3 (2 groups), -one2one 0.5,
// -send-every 300ms: messages flow both ways, are timed, and the end check
// finds no gap.
func TestE2EMessagingSendsAndMeasures(t *testing.T) {
	// env, _, reg := startStackWith(t, 1, true); r := New(... UIDPrefix "m1" ...); stop := run(r)
	// waitFor 30s: SendsOK["one2one"] >= 6 and SendsOK["group"] >= 6
	// r.Finish(20s); m := r.Stats().Messaging
	// GroupsCreated == 2; GroupsFailed empty; SendsFailed empty
	// Received["inline"] > 0; Inline.N > 0; Duplicates == 0; TimedBeforeStart == 0
	// End: Done, Clients 6, Unsynced 0, GapMsgs 0
	// sum of Pulls == Pulls["notify"] + Pulls["send"] + Pulls["catchup"] (no other key)
	// reg: goim_msg_notify_rpc_seconds sample count (result ok) > 0
	// stop()
}

// Review Focus 2 and 4b minor 10: a second run with the same uid prefix
// re-pulls the first run's history, does not time it, and reuses the groups.
func TestE2EMessagingRestartRepullsAndReusesGroups(t *testing.T) {
	// the same stack; run 1 as above for 3s of sends, Finish, stop
	// run 2: a new Runner with UIDPrefix "m1"; waitFor 20s: SendsOK["group"] >= 3
	// Finish(20s): RepullMsgs > 0, RepullPulls > 0, TimedBeforeStart == 0,
	//   GroupsCreated == 0, Duplicates == 0, End.GapMsgs == 0, End.Unsynced == 0
}
```

`cmd/loadgen/main_test.go`: `TestRunWritesTheResultAtTheEnd` keeps passing (light mode: `Finish` returns at once). Add `TestRunFinishesMessagingBeforeTheResult`: an sdk run with `-send-every 1s` against the closing listener of that test, `-duration 1s`: the result has `"messaging"` with `end_check.done` true and `unsynced` 3.

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/loadgen/ ./cmd/loadgen/ -run 'Finish|Messaging'`
Expected: build failures (`Finish`, `startStackWith` undefined).

- [ ] **Step 3: Implement**, as the Interfaces say.
- `Run`: when `r.msgs != nil`, set `r.msgs.ctx` to a context that ends with `Run`'s `ctx`, before the first client starts.
- `firstSync`: `go sc.talk()`. It runs on the run loop: it only starts the goroutine.
- `talk`: the group create uses `context.WithTimeout(r.msgs.ctx, sendTimeout)`; on OK, `m.setGroup(res.Conv)` and `m.sent(res.Conv, res.Seq)`. Each send: `r.msgs.sends.Add(1)` before its goroutine; `Outgoing{ToUID: r.uid(peerOf(i, n))}` or `Outgoing{Conv: group}`, `Body: r.msgs.body`, a fresh `Cmid` from the SDK; on OK `m.sent(sent.Conv, sent.Seq)` and `rec.sendOK(kind)`; else `rec.sendFailed(failReason(err))`. Random draws from `math/rand/v2` top-level functions (safe for concurrent use). A per-client in-flight flag (`atomic.Bool`) guards the one send in flight.
- `Finish`: the deadline covers every step; `Sync` and the in-flight wait take a context with that deadline; the client work uses `eachSDK`. `Ms` is the whole check's wall time.
- `cmd/loadgen`: `r.Finish(endCheckTimeout)` before `writeResult`; the package doc says the result is written after the end check (at most 30s).
- `Makefile`: add `./internal/loadgen/` to `MONGO_TEST_PKGS` (its comment asks for this).

- [ ] **Step 4: Run the tests**

Run: `go test -race ./internal/loadgen/ ./cmd/loadgen/` → PASS (the MongoDB e2e tests skip).
Run: `REDIS=$(command -v redis-server || echo .cache/redis/bin/redis-server); MONGOD=$(command -v mongod || echo .cache/mongodb/bin/mongod); scripts/redis-local.sh "$REDIS" scripts/mongo-local.sh "$MONGOD" go test -race -count=1 -v -run 'TestE2EMessaging' ./internal/loadgen/` → both tests PASS, none SKIP.
Run: `make test-local` → PASS.
Run: `make test` → PASS.

- [ ] **Step 5: Commit**

```bash
git add internal/loadgen/msgtraffic.go internal/loadgen/msgtraffic_test.go internal/loadgen/runner.go internal/loadgen/sdkclient.go internal/loadgen/e2e_test.go internal/loadgen/msg_e2e_test.go cmd/loadgen/main.go cmd/loadgen/main_test.go Makefile
git commit -m "feat: send loadgen messages and check for gaps at the end" \
  -m "Each client starts a sender after its first sync. A block's first client creates the group once. Ticks are skipped, not queued, when the client is offline or a send is in flight. At the end, Finish stops the traffic, syncs each client, catches up and counts the gaps before the result is written." \
  -m "Refs: messaging core plan 6c1, Task 5" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

- [ ] **Step 6: The full dev-box gate.**
Run: `make test-race-suite` → PASS.
Run: `make test-mongo-cluster-local` (alone, nothing else running) → PASS, the loadgen package included. Write down the wall time.
A failure only on the cluster that is a deadline while `pswpin` rose is memory pressure on the dev box (6a Execution Notes): rerun that package alone before you debug.

- [ ] **Step 7: Final review** of the branch by one fresh reviewer (superpowers:requesting-code-review); fix critical and important findings, each with a test that failed first; list the minors.

- [ ] **Step 8: Record.** Replace the *Execution Notes* placeholder below with: the date, the commits, each make target with its wall time, the e2e results (counts and the three `Dist`s of `TestE2EMessagingSendsAndMeasures`, from a `-v` log line the test prints), the review's result, decisions made while executing, and anything not verified. In the roadmap, row 6 status: add `6c1 done (<date>, <commit>)` after the 6a entry; in the 6c line under the table, add "(split into 6c1: loadgen traffic and measurement, and 6c2: the dev-box probe phase)". Commit — subject `docs: record plan 6c1 of the messaging core`.

---

## Decisions this plan makes (for the user's review)

The design left these to the builder; each is used above.

1. **Split into 6c1 and 6c2** (header, *Why split*).
2. **`-body-bytes` 100, send timeout 10s, end check 30s.** 100 bytes is a short text and stays below `InlineMax` 1024; 10s is the SDK's `RequestTimeout`; 30s holds the 2s settle, the syncs and a catch-up pull, inside `lg_stop`'s 60s.
3. **The SDK hook is `Config.Trace` with `Pull` and `SyncDone`, not new events.** A new `EventKind` would change the event stream every app and test sees; a config hook is invisible when nil.
4. **A pull's cause is the cause that first queued the conversation's turn.** "Pulls from own `Send` above `Held + 1`" then counts the pulls a Send started, not those a notify had already asked for (4b O9).
5. **A by-pull message goes to `catchup` also when its pull's cause is `catchup` while the client is steady** (a refinement of the design's rule; see *Design and code*).
6. **History is decided by position against the `Last` of the first completed sync; messages delivered before it are held and classified then.** The SDK pulls a conversation as soon as a notify arrives, so pulls can deliver before the first sync ends.
7. **Traffic starts after the client's first completed sync** (one-to-one too). The start-up `Last` is then known before any own send, and the creator sees a group from an earlier run (restart) before it creates one.
8. **One-to-one peer `i^1`, or `i-1` for the last of an odd count; a last block of 1 makes no group.** Both stay inside the instance (the design: the peer is online).
9. **A failed group create is not retried;** its block sends one-to-one. The count shows it.
10. **Gap count by a bit set per client and conversation** (`seqSet`), over the delivered and the own seqs above `max(start-up Last, Join − 1)`. Own messages may come back by pull (4b O9), so counting cannot be by sums. Memory: one bit per message per member; 100k clients with 2 conversations at 1 message/s for 30 minutes is about 90 MB (6d sizes its run with this).
11. **The end check runs `Catchup` for the conversations behind after the final sync**, instead of waiting for the SDK's catch-up timers (up to 20s each). A gap then means a message the server reports and the client cannot get, which is the loss the check is for; `caught_up` shows how much the end check had to fetch.
12. **`timed_before_start` as a self-check counter.** It makes "no history message timed" checkable in 6c2's restart run.
13. **`./internal/loadgen/` joins `MONGO_TEST_PKGS`;** its messaging e2e tests use `internal/testmongo`.

## Design and code

Places where the design and the code did not match, and the resolution:
- The design says "`ack_to_body_catchup`: `ByPull` true, after a reconnect or relogin, until the next sync completes". In the SDK, the catch-up pulls a sync schedules run 0–20s (the storm window) after that sync completes (`scheduleCatchup`). With the literal rule they would land in `pulled` with their offline time. Resolution: the rule is kept, and a pull whose cause is `catchup` also goes to `catchup` (decision 5). The intent of the design (keep the offline time out of the pull cost 6d needs for O9) holds.
- The design says members learn their group "from `Conversations()` after sync". The record learns it from the `EventSynced` pages instead (same data, no call into the client per tick); the creator takes it from `GroupCreate`'s answer.
- The design's gap rule ("highest delivered seq below `Last`, minus the client's own sends") assumes own messages never arrive as events. With a Send above `Held + 1` the SDK pulls the device's own message and hands it over (`TestSendMovesHeld`: the device sends seq 6 while it holds 4, and gets `[5/p 6/p]`: its own seq 6 comes back by pull). Resolution: decision 10 (a set, not a highest seq).

## Not verified here

- Any figure at scale: the end check's time with 100k clients, the bit sets' memory, the sender goroutines' cost. Plan 6d.
- A real stack with the sharded MongoDB and loadgen's messaging: plan 6c2.
- Messaging with failures (`/kill`, `/reset`, store failover): 6e–6g. The catch-up rules are unit-tested only (Task 3).

## Execution Notes

Executed 2026-12-11 on `feat/sp2-6c` (base `a0dd069`), subagent-driven: one implementer and one task review per task, then one whole-branch review.

**Commits:** `b7ff7c7` Task 1 (`goim_msg_notify_rpc_seconds`); `32189e7` Task 2 (SDK `Trace` hook); `756fcaa` Task 3 (message record); `4f2b18f` Task 4 (flags, pairing, wiring); `9594178` Task 5a (sender, `Finish`, `cmd/loadgen` wiring); `e451bf1` Task 5b (test stack, two messaging e2e tests, `MONGO_TEST_PKGS`); `7ca2e8e` final-review fix.

**Task 5 split.** The pre-flight scan found Task 5 too big for one implementer. It ran as 5a (sender, `Finish`, unit tests) and 5b (test stack, e2e tests, Makefile).

**Dev-box gate (at `7ca2e8e`):** `make test` 105s, `make test-local` 130s, `make test-race-suite` 279s, `make test-mongo-cluster-local` 184s (loadgen 71.7s), `go vet ./...` 3s. All rc=0.

**E2E results** (dev box, 2 cores, `-race`; not performance). `TestE2EMessagingSendsAndMeasures`, one-node replica set: sends ok group 6, one2one 13; received inline 18, pulled 2, system 3; pulls notify 2; end check done, 6 clients, 0 unsynced, 0 gaps; inline p50/p99 22/25 ms, pulled 26/28 ms, catchup N 0. Sharded cluster: sends group 6, one2one 10; inline 12 (p50/p99 24/27 ms); pulled N 0; catchup N 0; 0 gaps. Restart test run 2: 0 groups created, re-pulled 162 messages in 12 pulls, 0 gaps. The restart e2e passed 3 of 3 after the fix; both e2e tests passed 4 of 4 on the one-node set.

**Pre-flight scan:** 12 findings (1 critical: a field and a method with the same name; 3 important). All ruled before Task 1 (F1–F12 in the ledger): field renamed `firstDone`; the sender returns at once with a nil context; `Finish` waits min(2s, time left); only `MSG_KIND_USER` is timed; Task 5 split; the sender checks `stop` before the group create; e2e Rate 1000.

**Decisions while executing:** `queuePull` gets a cause argument, so one existing SDK test changes one call (no behaviour change). `msgRun` has a lock and `begin()` so that no send starts after `Finish`; the group create counts as a send in flight. After its deadline `Finish` counts every client not yet checked as unsynced. The sends e2e also waits for both groups: under `-race` the gateway's handshake limit can delay a creator's login, and `Finish` then correctly skips its group create.

**Reviews:** each task review clean (0 critical, 0 important). Final review: 1 important (the restart e2e checked 2 groups after a fixed 3s sleep), fixed in `7ca2e8e`.

**For later plans (final review minors):**
- 6e–6g: a message held across a connection loss can land in `ack_to_body_pulled` instead of catchup when a notify-caused pull ends after the reconnect's sync. Fix: a pulled message with a timestamp before the latest reconnect goes to catchup.
- 6d: the end check runs 64 workers, one Sync per client; at about 200k clients per instance it may not end within 30s. Read `end_check.unsynced` before trusting `gap_msgs == 0`.
- 6d: latency percentiles are per loadgen instance and do not merge. Judge each instance, or the worst instance's p99.
- The catch-up class and the end check's catch-up path are unit-tested only; no e2e reconnects.

**Not verified:** SP1 scenarios and `make test-load-probe` phases 1–3 with messaging off (6c2 runs the probe); anything on the Tier 2 host.
