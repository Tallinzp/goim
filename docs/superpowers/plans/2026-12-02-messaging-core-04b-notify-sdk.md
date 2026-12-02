# Messaging Core Plan 4b — Notify in the SDK — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The Go SDK acts on `NOTIFY` frames by the spec's gap rule: per conversation it keeps the last `seq` it holds; an inline message at last + 1 is handed to the app at once; any other notify above it makes the SDK pull the conversation after that `seq`; a notify at or below it is ignored; a notify for a conversation the index does not know starts a sync; after a sync, every conversation whose `Last` is above `held` is pulled, each after a random delay in the storm-wait window (spec, *Failures*: "pulls the SDK spreads over the storm wait"). Each message reaches the app once, in `seq` order. End-to-end tests over TCP prove online delivery inline and by pull, a missed inline notify pulled at the next one, and a slow reader that gets plain notifies and is not closed.

**Architecture:** The attempt's read loop stops dropping `CMD_NOTIFY`: it decodes the frame and reports it to the client's run loop, like a Kick. The run loop applies the gap rule against a new persisted field `ConvState.Held` and emits a new `EventMessages` event. Pulls go through one queue per client: at most one conversation is pulled at a time, each conversation is queued at most once with the highest `seq` asked for, and the loop pages until `more` is false and re-checks that `seq` before it ends; one turn takes at most 4 pages, then the conversation goes to the back of the queue. A public `Catchup(conv)` uses the same queue. A successful `Send` moves `Held` when its `seq` is the next one, so a device does not pull its own messages back. The end-to-end tests use the stack of plans 2b–4a; the slow-reader test lowers the gateway's `MaxOutbound` and pauses the client's reads.

**Tech Stack:** Go, protobuf, `testing/synctest` (unit tests on fake time), real Redis + MongoDB (end-to-end, `make test-local`), Prometheus client (counters read in tests).

**Spec:** `docs/superpowers/specs/2026-11-30-messaging-core-design.md` (*the spec*): *Notify path* (the SDK rule, hybrid delivery, backpressure), *Sync, pull and read position* (when a device syncs; `Pull`), *Send path* (*Gaps*: `seq`s are consecutive inside the window, a gap at the old end is not loss), *Verification* (the two notify correctness rows), *Success criteria* (catch-up bound, peak pulls). Roadmap: `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md`, row 4b and choices M10, M13, M14. Plan 4a: `docs/superpowers/plans/2026-12-02-messaging-core-04a-notify-server.md` (*What plan 4b gets from this plan*, decisions 6, 8, 14). Plan 3: `docs/superpowers/plans/2026-12-02-messaging-core-03-uconv-sync.md` (decision 7, *Execution Notes*: `NoAutoSync`, deferred minors). Plan 2b: `docs/superpowers/plans/2026-12-02-messaging-core-02b-owner-missing-sdk.md` (the retry rule, `requestAs`).

## Global Constraints

- The gap rule (spec, *Notify path*, SDK rule), per conversation, with `held` = the last `seq` the device holds:
  - `Notify{seq ≤ held}` → ignored.
  - `Notify{msg set, seq == held + 1}` → the message is handed to the app and `held = seq`.
  - Any other `Notify` (no `msg`, or `seq > held + 1`) → pull the conversation after `held`.
  - A message also present in a pull result is handed over once, by `seq`: a page's messages with `seq ≤ held` are skipped.
- A gap at the old end (expiry, or a group `join` above `held + 1`) is not loss: a pull page whose first `seq` is above `held + 1` is accepted as it is (spec, *Gaps*).
- A notify for a conversation the index does not know starts a sync (spec, *Sync*: "after a `Notify` that names a conversation it does not know"), unless `Config.NoAutoSync` is set (plan 3; loadgen and the race suite set it, and must keep working unchanged).
- Notifies of one conversation can arrive out of `seq` order (plan 4a: different batches and paths). The SDK never pulls once per notify: one pull loop per client, each conversation queued once, re-checked after.
- Pulls use the plan 2b retry rule (`requestAs`, same request after the retryable-reject wait) and stop at `Logout` or `SwitchAccount` (`ErrLoggedOut`): a pull made as one account never goes out as the next.
- The gateway allows 2 `PULL`/`SYNC` in flight per connection (plan 2a); the SDK uses at most one for pulls, so its sync always has room.
- `PullReq.limit` is 0 (the server's limit: 100 messages, 32KB). One pull turn takes at most **4** pages (`pullPagesPerTurn`); a conversation with more goes to the back of the queue, so one long history does not starve the others. A device with `held` 0 pulls from the start, as the spec says ("pulls `conv` after its last `seq`").
- Catch-up after a sync (spec, *Failures*, login storm; *Success criteria*, peak pulls "from … sync and login"): when a sync run ends without error, every active entry with `Last > Held` that is not queued, pulled or scheduled already gets a timer of a random delay drawn from the storm-wait window (`c.pol.w.Storm`, 0–20s by default, the server may set it in `LoginResp`), which then queues its pull. `NoAutoSync` turns this off too.
- `Catchup(conv)` is the app's way to fetch what it does not hold: it goes through the pull queue and moves `held`. The raw `Pull` is a history read: it moves nothing and its messages are not handed over by event.
- `NOTIFY` is `CMD_NOTIFY = 20`, `req_id` 0, body `clientpb.Notify{conv, seq, msg}`; `msg.seq == seq` when inline (plan 4a).
- `held` is the highest `seq` handed to the app (or sent by this device). It is persisted with the index (`ConvState.Held`, JSON `held`), **saved before** the `EventMessages` event, and cleared with the index at `Logout` and `SwitchAccount` (M10: "the per-conversation last `seq`"). A crash between the save and the app's own store can lose messages the app did not persist; acceptable for this test and load client, and stated in the `Held` comment.
- An entry made or moved by a notify or a `Send` keeps `Last ≥ Held`: `Last = max(Last, seq)` there too (the server's `Last` only grows, so `mergeSync` stays right).
- `OnEvent` runs on the run loop and must not block (existing rule); `EventMessages` follows it.
- End-to-end tests (2-core dev box, `-race`): no assertion on a time below 100ms; events within 5s (`liveRec.next`), the slow-reader phases within 60s and 30s; counters are polled, never read once (the gateway counts after it queues the frame).
- The gateway's port 9100 stays unauthenticated here (plan 6 restricts ingress); this plan adds no auth.
- Commits: STE style (imperative subject ~60 chars, short sentences, refs on their own line), ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

The inputs most likely to bite a user that the spec implies but does not spell out. Each one has a test in the task named.

1. **Two inline notifies of one conversation arrive out of order** (`seq` 3, then 2). Expected: 2 is handed over at once, 3 comes by one pull, and each message reaches the app exactly once, in `seq` order. → Task 2, `TestOutOfOrderNotifiesDeliverOnce`.
2. **The device was added to a group late, or its `held` is below the retention window**: the pull's first message is above `held + 1`. Expected: the page is accepted, `held` moves to its last `seq`, no endless pull. → Task 2, `TestPullPageStartingAheadIsAccepted`.
3. **A `NOTIFY` arrives while `Logout` waits for `LogoutResp`.** Expected: `Logout` keeps waiting for the `LogoutResp` (today any frame report other than a note ends the wait). → Task 1, `TestNotifyDuringLogoutDoesNotEndTheWait`.
4. **A chat turn: the device sends, the other side replies.** Expected: the reply arrives inline and is handed over without a pull (the device's own `Send` moved `held`). → Task 2, `TestSendMovesHeld`; over TCP in Task 4.
5. **The user was removed from a group and a plain notify still arrives** (Repair, or a notify in flight). Expected: the pull gets `NOT_MEMBER`, the pull loop ends quietly (no anomaly, no retry loop), and the next conversation's pull runs. → Task 2, `TestPullNotMemberStops`.

---

## File Structure

| File | Task | Responsibility |
|---|---|---|
| `internal/sdk/state.go`, `state_test.go` | 1 | `ConvState.Held`; the stale `Index` comment; `MemStore` copies the index (plan 3 minor 1) |
| `internal/sdk/attempt.go` | 1 | route `CMD_NOTIFY` to the run loop |
| `internal/sdk/client.go` | 1, 2, 3 | `EventMessages`, `Event.Conv/Msgs/ByPull`, notify handling in `handle` and `logout`, pull state, catch-up timers (stopped at Close) |
| `internal/sdk/index.go` | 1, 2, 3 | `Conv.Held`; `mergeSync` keeps `Held`; `clearIndex` clears the pull queue and the catch-up timers; `syncDone` schedules catch-up |
| `internal/sdk/index_test.go` | 3 | `idxGW` answers a `PULL` with an empty page by default |
| `internal/sdk/notify.go`, `notify_test.go` | 1, 2, 3 | the gap rule, the pull queue, `Send`'s `held` step, catch-up and `Catchup`; the fake gateway `convGW` |
| `internal/sdk/fake_test.go` | 1 | `fakeConn` writes under a mutex (the test pushes `NOTIFY` while the fake answers) |
| `internal/sdk/messaging.go` | 2, 3 | `Send` reports its `seq` to the run loop; `Pull`'s comment (moves nothing) |
| `internal/sdk/e2e_test.go` | 4 | `st.gatewayTCP` (a `tcp.Config` modifier) |
| `internal/sdk/notify_e2e_test.go` | 4 | the end-to-end notify tests and their helpers |
| roadmap (row 4b, M10), this plan | 5 | record |

---

### Task 1: Route `NOTIFY`, the inline half of the gap rule, sync on an unknown conversation

**Files:**
- Create: `internal/sdk/notify.go`, `internal/sdk/notify_test.go`
- Modify: `internal/sdk/state.go` (`ConvState.Held`; the `Index` comment now says messages are handed to the app by `EventMessages` and kept nowhere in the SDK), `internal/sdk/state_test.go`, `internal/sdk/attempt.go` (`attemptMsg`, `serve`), `internal/sdk/client.go` (`EventKind`, `Event`, `eventNames`, `handle`, `logout`), `internal/sdk/index.go` (`Conv`, `Conversations`, `mergeSync`), `internal/sdk/fake_test.go` (`fakeConn.wmu`)

**Interfaces:**
- Consumes: plan 4a `clientpb.Cmd_CMD_NOTIFY`, `clientpb.Notify`; plan 3 `triggerSync`, `save`, `Index`, `ConvState`, `Config.NoAutoSync`; test helpers `newFake`, `testClient`, `syncing`, `idxGW`, `syncResp`, `expect`, `rec.take`, `convA`, `convB`.
- Produces:

```go
// state.go
type ConvState struct {
	Last, Read, Join, Left, V int64 // as today (JSON last, read, join, left, v)
	// Held is the highest seq handed to the app (EventMessages) or sent by
	// this device; 0: none. It is saved before the event, so a crash before
	// the app stored the messages loses them for the app.
	Held int64 `json:"held"`
}
// MemStore.Save and Load copy Index.Convs (plan 3 minor 1), so a later change
// of the client's map does not change the stored State.

// index.go
type Conv struct{ ID string; Last, Read, Join, Left, Held int64 }
// mergeSync keeps the entry's Held (the server's values never carry it).

// client.go
const EventMessages EventKind = ... // after EventSynced; String "messages"
type Event struct {
	...
	Conv   string              // EventMessages: the conversation
	Msgs   []*clientpb.Message // EventMessages: in seq order, each seq once
	ByPull bool                // EventMessages: true when they came by PULL
}

// attempt.go
type attemptMsg struct { ...; notify *clientpb.Notify } // a NOTIFY, at any time while online

// notify.go
// onNotify applies the gap rule to one NOTIFY. Run loop only.
func (c *Client) onNotify(n *clientpb.Notify)
// queuePull asks for conv to be pulled up to at least seq. Task 1 records
// pullWant only; Task 2 starts the pull loop.
func (c *Client) queuePull(conv string, seq int64)

// client.go — Client grows (run loop):
pullWant map[string]int64 // conversations waiting for or in a pull: the highest seq asked for
```

Rules the tests pin:
- `serve`: `CMD_NOTIFY` is decoded on the attempt's goroutine and reported as `attemptMsg{a, notify}`; a body that does not decode is reported as a `note` (`sdk: undecodable NOTIFY: …`); the connection stays.
- `handle`: a `notify` message calls `onNotify` and returns (after the `note` check, before the `resp` check). `logout`'s wait loop drops a `notify` of the attempt and keeps waiting (today `m.resp == nil` ends the wait).
- `onNotify`: `conv == ""` or `seq ≤ 0` → `EventAnomaly` (`sdk: bad NOTIFY`), nothing else. The entry is `c.st.Index.Convs[conv]`, created when absent (all zero). If the entry was absent or has `V == 0` (never synced) and `!NoAutoSync` → `triggerSync(nil)` (the plan 3 coalescing makes a burst one extra run at most). `Last = max(Last, seq)`. Then: `seq ≤ Held` → nothing; `msg != nil && msg.Seq == seq && seq == Held + 1` → `Held = seq`, `save()`, then `EventMessages{Conv, Msgs: [msg], ByPull: false}`; else `queuePull(conv, seq)`. An inline `msg` whose `Seq` differs from `seq` is treated as plain.
- `fakeConn` gets `wmu sync.Mutex`; `send` holds it, and `recvFrame` answers a Ping through `send`, so a test may push frames from its own goroutine.

- [ ] **Step 1: Write the failing tests.** In `notify_test.go`, first the fake gateway (Task 2 extends it):

```go
// convGW is a fake gateway with a message log per conversation. It answers
// SYNC through idxGW, PULL from the log, and SEND with the next ack of acks;
// push writes a NOTIFY on the live connection.
type convGW struct {
	idxGW
	mu    sync.Mutex
	conn  *fakeConn                       // the live connection
	log   map[string][]*clientpb.Message  // per conv, in seq order
	page  int                             // PULL page size (0: 100)
	pulls []*clientpb.PullReq             // every PULL, in order
	hold  chan struct{}                   // non-nil: each PULL's answer is written by its own goroutine after a receive
	onPull func(r *clientpb.PullReq) clientpb.MsgCode // nil or OK: a page; else that code, no page
	inflight, maxInflight int             // PULLs read and not answered yet
	acks  []*clientpb.SendAck
}
func newConvGW() *convGW // wires idxGW.other to PULL and SEND
func (g *convGW) serve(n int, c *fakeConn) // records c as conn, then runs idxGW.serve
func (g *convGW) push(n *clientpb.Notify)
func (g *convGW) pushRaw(body []byte)   // a NOTIFY frame with this body (undecodable tests)
func (g *convGW) add(conv string, seqs ...int64) // log messages {Seq, From "u2", Body "m<seq>"}
func (g *convGW) pullReqs() []*clientpb.PullReq
func msgOf(seq int64) *clientpb.Message // {Seq: seq, From: "u2", Body: "m<seq>"}
func inline(conv string, seq int64) *clientpb.Notify // with msgOf(seq)
func plain(conv string, seq int64) *clientpb.Notify
// delivered flattens conv's EventMessages events to "seq/how" strings, e.g. ["1/i", "2/p", "3/p"].
func delivered(evs []Event, conv string) []string
```

The PULL answer: the log's messages with `Seq > after_seq`, at most `page`, `More` when more remain, computed when the PULL is read (so a message added while a PULL waits is not in its page). With `hold` set, the answer is written by a new goroutine after it receives from `hold` (through `send`, under `wmu`), while `serve` goes on reading: a second PULL sent meanwhile is read and counted, and a `LOGOUT` is read. `inflight` grows when a PULL is read and shrinks when its answer is written (or dropped because the connection closed); `maxInflight` keeps the highest value.

Tests (each in `synctest.Test`, `g := newConvGW()`, the client from `testClient(t, newFake(t, g.serve), store, mod)`, `Connect`, then `r.take()`):

```go
func TestInlineNotifyIsDelivered(t *testing.T)
// push inline(convA,1) → events [messages]: Conv convA, Msgs [seq 1, "m1"], ByPull false;
// Conversations() has convA with Held 1 and Last 1 (Last ≥ Held); store.Load() Index.Convs[convA].Held == 1.
// push inline(convA,2) → delivered ["2/i"]; no PULL at all.
func TestNotifyAtOrBelowIsIgnored(t *testing.T)
// after inline 1 and 2: push inline(convA,2), plain(convA,1), plain(convA,2) → no event; pullReqs() empty.
func TestInlineWithAnotherSeqIsPlain(t *testing.T)
// push {convA, seq 1, msg {Seq 2}} → no EventMessages; Held 0. (Task 2 adds: one PULL after 0.)
func TestUnknownConvTriggersSync(t *testing.T)
// syncing(nil); the login SYNC (ver 0) answers convB at V 3 (ver 3); later SYNCs answer convA at V 4 (ver 4).
// push inline(convA,1) → delivered ["1/i"]; syncVers() == [0 3]; Conversations() convA has Last from the page and Held 1.
// push inline(convA,2) → syncVers() still [0 3] (convA known now).
func TestUnknownConvWithoutAutoSync(t *testing.T)
// NoAutoSync (testClient's default): push inline(convA,1) → delivered; syncVers() empty.
func TestBadNotifyIsAnAnomaly(t *testing.T)
// pushRaw([]byte{0xff}) → EventAnomaly; push {Conv "", Seq 1} → EventAnomaly; push {convA, 0} → EventAnomaly;
// no EventWaiting (the connection stays); push inline(convA,1) → delivered.
func TestSyncKeepsHeld(t *testing.T)
// syncing; after inline 1 and 2 on convA, Sync(ctx) whose page has convA {Last 5, V 9} → Conversations() convA Last 5, Held 2.
func TestNotifyDuringLogoutDoesNotEndTheWait(t *testing.T)
// The fake, on LOGOUT: push inline(convA,1), sleep 500ms (fake time), send LOGOUT_RESP and record its write error.
// Logout() → the recorded error is nil (the client still read the socket); events end with EventLoggedOut;
// no EventMessages after the Logout began.

// state_test.go
func TestMemStoreCopiesTheIndex(t *testing.T)
// Save a State with Convs {convA: {Held 1}}, change the caller's map → Load still has Held 1;
// change the loaded map → a second Load still has Held 1.
```

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/sdk/ -run 'Notify|Inline|UnknownConv|SyncKeepsHeld|MemStoreCopies'`
Expected: build failure — `EventMessages`, `Event.Msgs`, `ConvState.Held` undefined.

- [ ] **Step 3: Implement** the Interfaces block and the rules. `Conversations` copies `Held` into `Conv`. `clearIndex` also sets `pullWant = nil`.

- [ ] **Step 4: Run**

Run: `go test -race -count=3 ./internal/sdk/ -run 'Notify|Inline|UnknownConv|SyncKeepsHeld|MemStoreCopies'`, then `make test`.
Expected: PASS; the existing SDK tests pass unchanged (a `Conv` printed with `fmt.Sprint` grows a zero on both sides); `internal/loadgen` and `internal/racetest` build and pass.

- [ ] **Step 5: Commit** — subject `feat: deliver inline NOTIFY messages in the SDK`.

---

### Task 2: The pull queue, and `Send` moves `held`

**Files:**
- Modify: `internal/sdk/notify.go`, `internal/sdk/notify_test.go`, `internal/sdk/client.go` (pull fields), `internal/sdk/index.go` (`clearIndex`), `internal/sdk/messaging.go` (`Send`)

**Interfaces:**
- Consumes: Task 1 `onNotify`, `queuePull`, `pullWant`, `convGW`, `delivered`; plan 2b `requestAs`, `MsgError`, `accountDone`; plan 3 `quiet`, `save`.
- Produces:

```go
// client.go — Client grows (run loop):
pullQueue []string // conversations waiting for the pull loop, FIFO, each at most once
pulling   string   // the conversation the loop pulls now; "" none

// notify.go
const pullPagesPerTurn = 4 // pages of one conversation before it goes to the back of the queue

// notify.go
// queuePull raises pullWant[conv] to seq and queues conv unless it is queued
// or being pulled, then calls pumpPull. Run loop only.
func (c *Client) queuePull(conv string, seq int64)
// pumpPull starts pullRun for the first queued conversation when none runs.
func (c *Client) pumpPull()
// pullRun pulls conv for account until pullNext says stop, then reports pullDone.
func (c *Client) pullRun(account chan struct{}, conv string)
// mergePull hands the page's messages with seq > Held to the app in one
// EventMessages{ByPull: true}, moves Held to the last one, saves, and
// reports whether Held moved. A page of an account that logged out is dropped
// (ErrLoggedOut). Run loop only.
func (c *Client) mergePull(account chan struct{}, conv string, msgs []*clientpb.Message) (advanced bool, err error)
// pullDone ends the loop's turn on conv: pulling = "". requeue (the turn
// used pullPagesPerTurn pages and work remains) appends conv to the back
// of pullQueue; otherwise pullWant[conv] is deleted when Held ≥ it or the
// turn ended on an error or without progress. Then pumpPull. A call for an
// old account does nothing. Run loop only.
func (c *Client) pullDone(account chan struct{}, conv string, requeue bool, err error)
// sentSeq is Send's step after an OK: Last = max(Last, seq); seq == Held + 1 → Held = seq, save (no
// event: the app has the message it sent); seq > Held + 1 → queuePull(conv,
// seq); else nothing. A call for an old account does nothing. Run loop only.
func (c *Client) sentSeq(account <-chan struct{}, conv string, seq int64)
```

The loop, the one algorithm the tests do not fully fix:

```
pullRun(account, conv):
  pages = 0
  loop:
    on the run loop: stop with ErrLoggedOut if c.account != account; after = Index.Convs[conv].Held
    page, err = requestAs(c.bg, account, PULL_RESP, PULL, {conv, after, limit 0})   // the retry rule
    err → break
    on the run loop: advanced, err = mergePull(account, conv, page.Msgs); err → break
    pages++
    work = advanced and (page.More or Held < pullWant[conv])                         // more pages, or a notify came meanwhile
    work and pages == pullPagesPerTurn → requeue, break
    work → continue
    break
  on the run loop: pullDone(account, conv, requeue, err)
```

`pullDone`'s error handling: a `*MsgError` (a final code such as `NOT_MEMBER`) and a `quiet` error (logged out, closed) are not anomalies; any other error emits `EventAnomaly`. A conversation queued again while it was being pulled (`queuePull` during the turn only raises `pullWant`) is covered by the re-check; one whose turn ended without progress is dropped, so a notify the server cannot satisfy never loops.

`Send` takes the account with `accountDone` and calls `requestAs` (as `request` does), then on OK runs `c.do(func() { c.sentSeq(account, sent.Conv, sent.Seq) })`. `clearIndex` also clears `pullQueue` and `pulling` (the old loop ends with `ErrLoggedOut`; its `pullDone` does nothing).

- [ ] **Step 1: Write the failing tests** in `notify_test.go` (same setup as Task 1):

```go
// TestInlineWithAnotherSeqIsPlain (Task 1) gains: one PULL after 0.
func TestGapNotifyPulls(t *testing.T)
// log convA 1..3; after inline 1: push inline(convA,3) → pullReqs() == [{convA, after 1, limit 0}];
// delivered == ["1/i", "2/p", "3/p"] (2 and 3 in one event); Held 3; no second event for 3.
func TestPlainNotifyPulls(t *testing.T)
// log convA 1; push plain(convA,1) → one PULL after 0; delivered ["1/p"].
func TestPullsCoalesce(t *testing.T)
// page 2, hold set; log convA 1..4, convB 1. Push plain(convA,2), plain(convA,4), plain(convA,3), plain(convB,1),
// then release each held PULL in turn → pullReqs() == [(convA,0), (convA,2), (convB,0)]; maxInflight == 1 (the fake reads
// on while a PULL is held, so a second PULL in flight would be counted);
// delivered for convA ["1/p","2/p","3/p","4/p"], for convB ["1/p"].
func TestPullRechecksAfterANotifyDuringIt(t *testing.T)
// hold set; log convA 1. push plain(convA,1); while the PULL waits: add(convA, 2), push plain(convA,2); release
// → the first page is [1] (more false), then a PULL after 1 → [2]; delivered ["1/p","2/p"]; 2 PULLs.
func TestPullStopsWhenNothingNew(t *testing.T)
// log convA 1; push plain(convA,9) → PULLs (convA,0) then (convA,1) and no third; delivered ["1/p"];
// pullWant has no convA; a later plain(convA,9) pulls once more (after 1).
func TestPullPagesUntilNoMore(t *testing.T)
// page 2; log convA 1..5; push plain(convA,5) → PULLs after 0, 2, 4; delivered 1..5 pulled, in order.
func TestPullPageStartingAheadIsAccepted(t *testing.T)
// log convA 50, 51 only (join 50); push inline(convA,51) with Held 0 → one PULL after 0; delivered ["50/p","51/p"];
// Held 51; no second PULL.
func TestLongHistoryDoesNotStarveOthers(t *testing.T)
// page 2; log convA 1..20, convB 1. push plain(convA,20), then plain(convB,1) → pullReqs() in order:
// (convA,0),(convA,2),(convA,4),(convA,6), (convB,0), (convA,8),(convA,10),(convA,12),(convA,14), (convA,16),(convA,18);
// delivered for convA 1..20 pulled, each once, ascending; for convB ["1/p"].
func TestOutOfOrderNotifiesDeliverOnce(t *testing.T)
// hold set; log convA 1..3; after inline 1: push inline(convA,3) (PULL after 1 waits), push inline(convA,2)
// → "2/i" at once; release → "3/p"; delivered == ["1/i","2/i","3/p"].
func TestPullNotMemberStops(t *testing.T)
// onPull: NOT_MEMBER for convA, OK otherwise; log convB 1. push plain(convA,1) → one PULL, no EventAnomaly,
// no EventMessages; push plain(convB,1) → delivered ["1/p"] for convB; push plain(convA,1) again → a new PULL for convA.
func TestPullRetriesUnavailable(t *testing.T)
// onPull answers the first PULL UNAVAILABLE, the next OK; log convA 1 → 2 PULLs, the second 1–3s after the first
// (fake time); delivered ["1/p"] once.
func TestPullEndsAtLogout(t *testing.T)
// hold set; push plain(convA,1); Logout while the PULL waits; release → no EventMessages, no EventAnomaly;
// Connect again; push plain(convA,1) → a PULL after 0 (the index was cleared) and "1/p".
func TestSendMovesHeld(t *testing.T)
// after inline 1 and 2 on convA: Send acked {convA, seq 3} → Conversations() convA Held 3, no EventMessages, no PULL;
// push inline(convA,4) → "4/i" with no PULL; Send acked {convA, seq 6} → one PULL after 4; Conversations() convA Last ≥ 6.
// A Send acked {convA, seq 2} (≤ Held) changes nothing.
```

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/sdk/ -run 'Pull|Gap|OutOfOrder|SendMovesHeld|LongHistory'`
Expected: FAIL — no PULL is sent (Task 1's `queuePull` only records), and `Held` does not move on `Send`.

- [ ] **Step 3: Implement** the Interfaces block, the loop and the rules.

- [ ] **Step 4: Run**

Run: `go test -race -count=5 ./internal/sdk/`, then `make test` and `go vet ./...`.
Expected: PASS, no race; plan 2b's `Send` tests pass unchanged (`TestSendDoesNotCrossSwitchAccount`, `TestSendEndsAtLogout`). Then, for one run, let `pumpPull` start a loop even while one runs: `TestPullsCoalesce` fails (`maxInflight` 2); restore it.

- [ ] **Step 5: Commit** — subject `feat: pull a conversation once per gap in the SDK`.

---

### Task 3: Catch-up after a sync, and `Catchup`

**Files:**
- Modify: `internal/sdk/notify.go`, `internal/sdk/notify_test.go`, `internal/sdk/index.go` (`syncDone`, `clearIndex`), `internal/sdk/client.go` (`catchups`, `Close` path in `run`), `internal/sdk/messaging.go` (`Pull`'s comment), `internal/sdk/index_test.go` (`idxGW` answers `PULL`)

**Interfaces:**
- Consumes: Task 2 `queuePull`, `pullWant`, `pullQueue`, `pulling`; plan 3 `syncDone`, `Conv.Active`; `c.pol.w.Storm` (`Window.Sample(c.cfg.Rand)`).
- Produces:

```go
// client.go — Client grows (run loop):
catchups map[string]*time.Timer // conversations waiting for their catch-up delay

// notify.go
// scheduleCatchup runs after a sync run that ended without error, unless
// NoAutoSync: for every entry with Active(), Last > Held, and no pullWant,
// no pull turn and no timer, it arms a timer of c.pol.w.Storm.Sample(c.cfg.Rand).
// When it fires (on the run loop, the same timer still in catchups, the same
// account): delete it, and queuePull(conv, Last) if Last > Held still. Run loop only.
func (c *Client) scheduleCatchup()

// Catchup pulls conv up to its index's Last through the pull queue (at least
// one PULL after Held, even when Last ≤ Held) and hands the new messages to
// the app by EventMessages{ByPull: true}, moving Held. A timer waiting for
// conv is stopped. It returns at once.
func (c *Client) Catchup(conv string)

// messaging.go — Pull's comment gains: Pull is a history read; it does not
// move Held and its messages are not handed over by EventMessages: use
// Catchup to fetch what the device does not hold.
```

Rules: `syncDone` calls `scheduleCatchup` when `err == nil` and `!NoAutoSync` (a sync run of any cause: login, heartbeat, a notify, `Sync`). `clearIndex` and the `quit` path of `run` stop every catch-up timer and clear `catchups`. Inactive entries (`Left ≥ Join`) are skipped: a removed member cannot pull (plan 5 decides how its device shows the removal). `idxGW` answers a `PULL` it does not otherwise handle with an empty `OK` page, so the index tests whose syncs bring `Last > 0` keep their exact event lists (a pull with no messages emits nothing).

- [ ] **Step 1: Write the failing tests** in `notify_test.go`:

```go
func TestSyncSchedulesCatchup(t *testing.T)
// syncing; Windows.Storm {10s, 10s} (fixed delay). The login SYNC answers convA {Last 3, V 1} and convB {Last 1, Left 1, Join 0, V 2};
// log convA 1..3. → no PULL right after the sync; after 10s (fake time) one PULL (convA, 0) and delivered ["1/p","2/p","3/p"];
// none for convB (inactive).
func TestCatchupDelaysAreSpread(t *testing.T)
// syncing; Windows.Storm {0, 20s}; the login SYNC answers 20 conversations with Last 1; each log has seq 1.
// → all 20 delivered within 20s (fake time); the PULLs' times (recorded by the fake) are not all equal
// and all lie in [sync time, sync time + 20s].
func TestCatchupSkipsWhatIsQueuedOrHeld(t *testing.T)
// syncing; Storm {10s,10s}. After inline 1 and 2 on convA, a Sync whose page has convA {Last 2, V 5} → no timer, no PULL in 15s.
// A plain(convA,3) with hold set (pull in flight), then a Sync with convA {Last 3, V 6} → no second PULL for convA after 15s.
func TestNoCatchupWithoutAutoSync(t *testing.T)
// NoAutoSync; Sync(ctx) whose page has convA {Last 3, V 1} → no PULL within 30s.
func TestCatchupMovesHeld(t *testing.T)
// log convA 1..10. After inline 1..3 (Held 3), a Sync with convA {Last 10} (Storm {60s,60s}, so the timer waits),
// then Catchup(convA) → one PULL after 3 at once; delivered "4/p".."10/p"; the timer is stopped (no second PULL after 60s);
// push inline(convA,11) → "11/i" with no PULL. Catchup(convA) again with Last ≤ Held → one PULL after 11, no event.
func TestCatchupTimersStopAtLogout(t *testing.T)
// Storm {10s,10s}; a sync schedules convA; Logout before 10s → no PULL after 20s.
```

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/sdk/ -run 'Catchup'`
Expected: build failure — `Catchup` undefined.

- [ ] **Step 3: Implement** the Interfaces block and the rules.

- [ ] **Step 4: Run**

Run: `go test -race -count=5 ./internal/sdk/`, then `make test`.
Expected: PASS; plan 3's index tests pass unchanged (the fake answers their catch-up pulls with empty pages).

- [ ] **Step 5: Commit** — subject `feat: catch up after a sync, spread over the storm wait`.

---

### Task 4: End to end — inline and by pull, a missed notify, a slow reader

**Files:**
- Create: `internal/sdk/notify_e2e_test.go`
- Modify: `internal/sdk/e2e_test.go` (`gatewayTCP`)

**Interfaces:**
- Consumes: plan 2b/3/4a `newStack`, `st.startMsg`, `st.gateway`, `st.client`, `st.rdb`, `counter`, `liveRec`, `testmongo.Require`, `msgstore.SingleConv`, `auth.Sign`; plan 4a gateway counters `goim_gateway_notifies_total{result}`, the transport's `goim_gateway_closes_total{reason="slow_consumer"}`, `msg`'s `goim_msg_notify_msgs_total{result}`; `wire.HeaderLen`, `wire.MaxLength`; Tasks 1–3.
- Produces (test helpers):

```go
// e2e_test.go
// gatewayTCP is gateway with a tcp.Config modifier too; gateway(mod) calls gatewayTCP(mod, nil).
func (st *stack) gatewayTCP(mod func(*gateway.Config), tmod func(*tcp.Config)) *gw

// notify_e2e_test.go
// device starts an SDK client for uid on platform p through g (the token for p, as onlineOn),
// applies mod, and waits until it is online.
func (st *stack) device(uid string, p clientpb.Platform, g *gw, mod func(*Config)) (*Client, *liveRec)
// messages waits up to d until r's EventMessages for conv hold n messages in all and returns
// those events (r.got is not moved; it scans r.evs).
func (r *liveRec) messages(t *testing.T, conv string, n int, d time.Duration) []Event
// synced waits up to d for an EventSynced whose Convs name conv (scans r.evs).
func (r *liveRec) synced(t *testing.T, conv string, d time.Duration)
// seqs flattens events to "seq/how" ("i" inline, "p" pulled) as delivered does.
func seqs(evs []Event) []string
// poll waits up to d until f() is true, every 10ms; it fails t with what.
func poll(t *testing.T, what string, d time.Duration, f func() bool)

// gate is a client Dial whose connections read only while the gate is open
// and have a 4,096-byte receive buffer (set in the dialer's Control, before
// connect), so a paused reader fills the gateway's outbound buffer fast.
type gate struct{ mu sync.Mutex; open chan struct{} /* closed: reads run */ }
func newGate() *gate                                         // open
func (g *gate) dial(ctx context.Context, addr string) (net.Conn, error)
func (g *gate) pause()
func (g *gate) resume()
```

A gated `Read` waits until the gate is open or the connection is closed (its `Close` closes a channel the wait selects on, so the attempt's cancel still ends a paused read), then calls the socket's `Read`. The receive buffer is set with `syscall.SetsockoptInt(fd, SOL_SOCKET, SO_RCVBUF, 4096)` in `net.Dialer.Control`.

- [ ] **Step 1: Write the tests** (each skips without both URIs, as the other messaging end-to-end tests):

```go
func TestE2ENotifyInlineAndByPull(t *testing.T)
// startMsg(nil); g := st.gateway(nil). A = device(ua, MOBILE), A2 = device(ua, PC), B = device(ub, MOBILE) (auto sync on).
// 1. A sends "hi" to ub → B: messages(conv, 1, 5s) == one event, Msgs [seq 1, from ua, from_dev A.DeviceID(), body "hi"],
//    ByPull false; A2 the same. B.synced(conv, 5s) with no Sync call by the test (the notify named an unknown
//    conversation); then B.Conversations() has conv with Last 1 and Held 1. A has no EventMessages after 1s
//    (excluded; its Send moved Held to 1).
// 2. A sends a 2,000-byte body → B: seq 2 with ByPull true; poll g's goim_gateway_notifies_total{plain} ≥ 1.
// 3. B sends "yo" to conv → A: seq 3, ByPull false (A's Held was 2: its own Send moved it); A2: seq 3, ByPull false.
//    Over the whole test: B's seqs == ["1/i","2/p"], A's == ["3/i"], A2's == ["1/i","2/p","3/i"].
func TestE2EMissedInlineNotifyIsPulledAtTheNext(t *testing.T)
// reg := startMsg(nil); A, B as above (one device each).
// A sends m1 → B gets "1/i". Save B's sess field (HGET sess:{ub} app:mobile) and HDEL it: B's notify target is gone,
// as after a lost sess write. A sends m2; poll reg's goim_msg_notify_msgs_total{inline} == 2 (msg read the sessions);
// HSET the field back. Within 1s B has no event for seq 2. A sends m3 → B: one event with seqs 2 and 3, ByPull true;
// B's seqs over the test == ["1/i","2/p","3/p"] (3 is not handed over twice).
func TestE2ECatchupFetchesAMissedMessage(t *testing.T)
// As above up to the missed m2 (field written back). B.Sync(ctx) → B's Conversations() conv Last 2, Held 1;
// B.Catchup(conv) → "2/p" within 5s; B's seqs == ["1/i","2/p"]. (The timed catch-up after a sync is pinned on fake time in Task 3.)
func TestE2ESlowReaderIsStrippedNotClosed(t *testing.T)
// startMsg(nil); g := st.gatewayTCP(nil, func(c *tcp.Config) { c.MaxOutbound = wire.HeaderLen + wire.MaxLength })
// (65,541, the floor: strip above 32,770; the threshold follows the cap, plan 4a).
// A = device(ua); gt := newGate(); B = device(ub, func(c *Config) { c.Dial = gt.dial }).
// A sends m1 → B "1/i"; B.synced(conv, 5s) (the sync this notify triggered has its answer before the pause). gt.pause().
// 8 goroutines send 800-byte bodies (inline: under 1,024 encoded) from A until poll sees
// goim_gateway_notifies_total{stripped} ≥ 1 on g.reg, or 60s pass (fail). Each Send must succeed;
// record the highest seq N and the time to the first strip when they have stopped.
// goim_gateway_closes_total{slow_consumer} == 0. gt.resume().
// B: messages(conv, N, 30s) → seqs cover 1..N, each once, ascending; at least one event ByPull true after seq 1.
// B's recorder holds no EventWaiting and no second EventOnline (the connection was never lost);
// closes_total{slow_consumer} is still 0.
```

- [ ] **Step 2: Run them**

Run: `make test-local` (real Redis and MongoDB), then `go test -race -count=3 -run 'TestE2ENotify|TestE2EMissed|TestE2ECatchup|TestE2ESlowReader' ./internal/sdk/` with both URIs set, and `go test ./internal/sdk/` (they skip).
Expected: PASS; note N and the time to the first strip. Then, for one run each: make `onNotify` send inline messages to `queuePull` always → `TestE2ENotifyInlineAndByPull` fails at step 1 (`ByPull` true); and set the gate's receive buffer back to the default with the default cap (262,164) → note whether the slow-reader test passes (slower) or fails at 60s. Restore both.

- [ ] **Step 3: Commit** — subjects `test: deliver by NOTIFY end to end, inline and by pull`, then `test: a slow reader gets plain notifies and stays connected` (two commits: the first three tests, then the slow reader).

---

### Task 5: Full runs, review and record

**Files:**
- Modify: `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md` (row 4b: file name, status `done (<date>, <commit>)`; row 4a's status if the controller has not set it; M10's text), this plan

- [ ] **Step 1: Full runs.** `make test`, `make test-local`, `make test-race-suite`, `go vet ./...`. Expected: all pass; note the timings. The race suite and loadgen still set `NoAutoSync` and see no change (no `msg`, so no `NOTIFY`, and no catch-up).
- [ ] **Step 2: Final review** by one fresh reviewer over the whole branch; fix critical and important findings (each with a test that failed first); list minors.
- [ ] **Step 3: Amend roadmap M10.** Replace "and messages in memory only" with: "and keeps no messages: it hands each message to the app once by an event (`EventMessages`), and persists the highest `seq` handed over per conversation (`Held`) *(narrowed by plan 4b, decided by the controller (auto run), 2026-12-02)*". The rest of M10 stays.
- [ ] **Step 4: Execution Notes.** Append them to this plan: the date, the commits, the test runs with timings, the slow-reader send count N and time to the first strip, the review's result, decisions made while executing, and anything not verified. Update the roadmap row.
- [ ] **Step 5: Commit** — subject `docs: record plan 4b of the messaging core`.

---

## What plan 5 gets from this plan

- Group messages need no SDK change: a `system` message is delivered like a user one (inline when small). A member added late pulls from its `join` (Review Focus 2). A removed member's pull gets `NOT_MEMBER` and stops (Review Focus 5).
- Catch-up skips inactive entries (`Left ≥ Join`); plan 5 decides how a removed member's device gets the removal notice (its `last` is the removal's `seq`, and it cannot pull).
- `Conv.Held` beside `Last` (`Last ≥ Held` always): `Last > Held` means messages the device does not hold.

## What plan 6 gets from this plan

- After a login sync the SDK pulls every conversation with `Last > Held`, spread over the storm-wait window (Task 3). Plan 6 measures it in the login storm; loadgen must turn `NoAutoSync` off to create that load (plan 3 note).
- Loadgen's messaging mode must handle `EventMessages` (ack-to-body latency, inline vs. pulled by `Event.ByPull`).
- Count the pulls a `Send` above `Held + 1` adds in a busy group (review minor O9, deferred): if they matter, step `Held` over the device's own `seq`s instead.

## Earlier deferred minors

- Picked up: plan 3 minor 1 (`MemStore` shares `Index.Convs` with the client; Task 1 copies it in `Save` and `Load`, needed now that `Held` changes per message).
- Stay deferred: plan 3 minor 6 (the `reads` map grows until Logout), 2–4 (server side; 2 was taken by plan 4a); plan 2b minors 1 (`Busy` 0 resend loop: pulls are one at a time, so it does not grow here), 4 (`call` blocked in `cc.Send`), 5 (an offline `Send` polls every 1–3s), 6 (the give-up error loses `MsgError`: the pull loop sees final codes directly, not through it), 2, 3, 7 (tests and gateway).

---

## Decisions this plan makes (for the user's review)

The spec and roadmap leave these open; each is used above.

1. **The SDK hands messages to the app (`EventMessages`) and keeps no bodies; it persists `Held`, the highest `seq` handed over, saved before the event.** "Stores the message" in the spec is the app's store; keeping bodies would grow loadgen's memory with every message. A crash between the save and the app's store can lose messages for the app; acceptable for a test and load client. Roadmap M10 is amended to match (Task 5).
2. **`held` lives in `ConvState.Held`, beside the synced fields, and `mergeSync` keeps it.** One map, one save, cleared with the index at Logout (the SDK does not know the uid).
3. **"Unknown conversation" = no index entry, or an entry with `V == 0`** (created by a notify or a send, never synced). Every synced entry has `V ≥ 1`, so no extra flag is needed.
4. **One pull loop per client, conversations queued FIFO and once each, with the highest `seq` asked for; re-check after the last page.** The gateway allows 2 `PULL`/`SYNC` per connection, so one pull leaves room for sync; notifies arrive out of order (plan 4a), so a pull per notify would repeat work.
5. **A pull pages until `more` is false and repeats while `held` is below the `seq` asked for, but only while a page moves `held`.** A notify the server cannot satisfy (message expired) ends after one empty page instead of looping.
6. **`limit` 0 (the server's 100 / 32KB).** The server already bounds the page; a client limit adds nothing.
7. **Page messages with `seq ≤ held` are skipped; a page starting above `held + 1` is accepted.** The spec's store-once rule, and its rule that a gap at the old end (expiry, `join`) is not loss.
8. **An inline `msg` whose `seq` differs from the notify's `seq` is treated as plain.** The gateway never sends one; pulling is the safe answer.
9. **A successful `Send` moves `held` when its `seq` is `held + 1` (no event); above that it queues a pull.** Without it, every chat turn would pull the device's own message back (one extra pull per reply), against the pull budget. Messages of this device that come by pull (after a gap) are handed over; the app matches them by `cmid`.
10. **Pull errors:** a final code (`NOT_MEMBER`, `BAD_REQUEST`) ends that conversation's turn quietly; `ErrLoggedOut`/`ErrClosed` are quiet; anything else is an anomaly. Retryable codes follow plan 2b's rule inside `requestAs`.
11. **After every sync run that succeeds, each active conversation with `Last > Held` is pulled after a random delay drawn from the storm-wait window** (`c.pol.w.Storm`, 0–20s by default, set by the server in `LoginResp`). The spec's *Failures* row has the SDK spread login pulls over the storm wait; using the same window for every sync keeps one rule, and a conversation already queued, pulled or waiting is not scheduled twice.
12. **`NoAutoSync` also turns off the unknown-conversation sync and the catch-up after a sync; delivery by notify still works.** Plan 4a's note; loadgen and the race suite run no `msg`.
13. **One `Save` per notify or page that moves `held`.** The index is saved per sync page already; `MemStore` (loadgen) makes it free, `FileStore` is a test store.
14. **A bad `NOTIFY` (undecodable, empty `conv`, `seq ≤ 0`) is an anomaly and is ignored; the connection stays.** The gateway never sends one; closing would cost a reconnect for nothing.
15. **`logout` drops a `NOTIFY` report while it waits for `LogoutResp`.** Today any report that is not a note ends the wait early (Review Focus 3).
16. **The missed notify in the end-to-end test is made by deleting the recipient's `sess` field during one send and writing it back** after `msg` counted that notify. It is a real cause (a lost `sess` write) and needs no test hook in the SDK or the gateway.
17. **The slow reader is an SDK client whose reads are paused behind a gate, with a 4,096-byte receive buffer, against a gateway with `MaxOutbound` at its floor (65,541).** The gateway's buffer then passes half the cap after tens of messages beyond what the kernel holds, not hundreds; sends stop as soon as a strip is counted, so the cap is not reached. The receive buffer is set in the dialer's `Control`, before connect.
18. **No SDK metrics.** The SDK has none; tests read events, and the gateway's and `msg`'s counters.
19. **One pull turn takes at most 4 pages (`pullPagesPerTurn`), then the conversation goes to the back of the queue.** A device with `Held` 0 pulls from the start, as the spec says; the cap keeps one long history (400 messages per turn) from starving the others.
20. **`Catchup(conv)` is the public way to fetch what the device does not hold; `Pull` stays a raw history read that moves nothing.** An app that used `Pull` to catch up would get the same messages again from the next gap pull.
21. **`Last = max(Last, seq)` on entries made or moved by a notify or a `Send`.** So `Last ≥ Held` always, and `Last > Held` reads "messages not held" between syncs too.

### Review decisions — decided by the controller (auto run)

Adversarial review of 2026-12-02 (0 critical, 5 important, 4 minor). One line each: objection, ruling, reason.

- **O1** (no plan builds the SDK pulls after a sync that the spec's *Failures* row names): ACCEPT, no spec change. After a sync, each conversation with `Last > Held` is pulled after a random delay in the storm-wait window; `NoAutoSync` turns it off (Task 3, decision 11).
- **O2** (the raw `Pull` does not move `Held`, so an app's catch-up is handed over twice): ACCEPT. Public `Catchup(conv)` through the pull queue; `Pull`'s comment says it moves nothing (Task 3, decision 20).
- **O3** (a device with `Held` 0 pulls the whole history and starves other conversations): ACCEPT without a spec change. Keep "pull after the last `seq`"; at most 4 pages per turn, then requeue at the tail (Task 2, `TestLongHistoryDoesNotStarveOthers`, decision 19).
- **O4** (decision 1 narrows roadmap M10 without recording it; stale comment; durability): ACCEPT. Keep decision 1; Task 5 amends M10; Task 1 fixes the `state.go` comment; `Held` is defined as handed over, saved before the event, with the crash window stated.
- **O5** (the fake's held PULL blocks its reader: a logout deadlock and a vacuous `maxInflight`): ACCEPT. Held answers are written by their own goroutine while the fake reads on; Task 2 checks that a broken `pumpPull` fails `TestPullsCoalesce`.
- **O6** (a sync reset wipes `Held` and hands history over again): DEFER. The reset is rare (the server's `ver` went back); noted under *Not verified here*.
- **O7** (the slow-reader test may pause before the triggered sync is answered): ACCEPT. It waits for `EventSynced` naming the conversation before the pause; N and the time to the first strip go into the Execution Notes.
- **O8** (`Last` lags `Held` on entries made by a notify or `Send`): ACCEPT. `Last = max(Last, seq)` there (decision 21), pinned in `TestInlineNotifyIsDelivered` and `TestSendMovesHeld`.
- **O9** (a `Send` above `Held + 1` adds a pull in busy groups): DEFER to plan 6, which counts these pulls under load.

## Not verified here

- The pull rate at scale (budget ~20,000/s), the catch-up pulls of a login storm, and the ack-to-body latency for inline and pulled messages: plan 6 (loadgen messaging mode, Tier 2).
- A slow reader at the default cap (262,164) with default socket buffers: Task 4 notes one run; the measured gateway memory is plan 6's.
- `FileStore` cost with one `Save` per delivered notify: not measured (test store).
- A sync reset (the server's `ver` behind the device's) keeps `Held` (review O6, fixed in Task 1: `Last = Held`), so no history is handed over again. An entry the server no longer returns stays as an active entry with V 0; rare, not handled.
- The timed catch-up after a sync runs on fake time only (Task 3); end to end, `Catchup` is tested, not the storm-window timer.

## Execution Notes

**2026-12-02**, executed subagent-driven (superpowers:subagent-driven-development) on `feat/sp2-4b`, as an auto run: one implementer per task, one fresh reviewer per task, one fresh reviewer over the whole branch, one re-review of the fix wave. Open questions were decided by the controller (auto run), not by the user. The run paused once at a usage limit during Task 3. The partial work was dropped and Task 3 was restarted fresh from the Task 2 commit. Each decision is marked below.

**Commits:** `4706882` and `0e04b19` (plan and its review decisions), `fd469ce` (Task 1), `f84f4c9` (Task 2), `d86afd8` (Task 3), `591a114` and `96107b2` (Task 4, two commits), then the review fixes (below), then this record (Task 5).

**Review fixes:**
- `7bfe7f1`: a sync reset keeps `Held` (Task 1 review, important). See the decisions.
- `33c5621`: a pull want raised at the last page is never dropped. The test hook `pullGap` drives that window (Task 2 review, two important).
- `9eb2cfb`: a pull goes on when inline notifies moved `Held` during the request. Also the catch-up timer re-checks `Active()` when it fires. Also the Logout timer test now checks that no timer is left (final review, minors 1, 4, 5).
- `4378fd3`: `missed()` waits for the sync before it deletes the entry, and polls with `>= 2` (final review, minors 2, 3).
- `907b620`: plan text names `Event.ByPull` and says a sync reset keeps `Held` (final review, minor 10).
- `6a52385`: the PULL fake counts down before it writes the answer (the `TestPullsCoalesce` flake, below).

**Test runs** (all green at `6a52385`):
- `make test`: 103s.
- `make test-local`: 124s.
- `make test-race-suite`: 285s.
- `go vet ./...`: 5s, clean.
- Slow-reader test (`-race -count=5`, 4KB receive buffer, floor cap): first strip after 0.72 to 0.81s, N = 64 to 68 sends. With a 212,992-byte buffer and the default cap 262,164 it still passes, but the first strip comes at 6.9s with N = 546.
- Fix wave tests failed first: `TestPullGoesOnWhenInlineNotifiesOvertakeThePage` (delivered `[1/i 2/i]`, wanted `3/p 4/p 5/p`) and `TestCatchupTimerRechecksActive` (a PULL went out for a left conversation). `TestCatchupTimersStopAtLogout` fails when `stopCatchups` is removed. The `missed()` change has no red run, because the e2e tests need Redis and Mongo.
- Task 4 mutations: with inline delivery switched off, three e2e tests fail. With `onNotify` returning at once, all four fail.

**Decisions made while executing** (each one decided by the controller (auto run)):
- F1 (Task 1): `idxGW.other` takes `req_id` and body, and `fakeConn.send` can return an error. The fake could not answer PULL and SEND otherwise.
- F2 (Task 2): `pullDone` decides the requeue on the run loop. `Held` and `pullWant` are read only on the run loop. This closes a real race and a lost catch-up.
- F3 (Task 3): `mergeSync` keeps `Last = max(old, new)`, so `Last >= Held` always.
- F4 (Task 3): an in-memory `pulledTo` guard stops catch-up from re-pulling, at every heartbeat, a conversation whose `Last` a pull cannot reach (expired). Cost: an expired gap is not retried until restart.
- F5 (Task 4): `TestE2ENotifyInlineAndByPull` waits for A2's seq 2 before step 3 (flake).
- F6 (Task 2, Task 4): a held PULL is answered inside the fake's LOGOUT handler. Every held-PULL test releases all holds, so no goroutine is blocked at the end.
- F7 (Task 3): the storm window comes from `Config.Windows`, not a fixed 10s/60s. The SDK respects the `LoginResp` clamp.
- F8: `convGW` records PULL times (`pullAt`) as tests need.
- F9: a notify-made entry (`V == 0`) triggers at most one sync in flight. The fakes' SYNC answer includes that conversation. This avoids a sync per notify.
- F10 (Task 4): the catch-up e2e test sets a small storm window, so there is no 0 to 20s wait.
- F11 (Task 4): the slow-reader test sends bodies near 1KB (850 bytes), with a generous deadline (2 min) and a count bound (20000 sends).
- F12: one helper (`delivered`), not both `delivered` and `seqs`.
- F13: the Event field that clashed with the `Pulled` type is `ByPull`. `EventSynced`'s `Conv` includes `Held`.
- The sync reset keeps `Held` (Task 1 fix, `7bfe7f1`). This overrides the plan's deferral of review minor O6. The reviewer showed that a reset would hand the whole history to the app a second time once a pull lands. Cost: none. Kept entries have `V == 0`, so notifies on them can start a sync (one in flight) until a sync page fills `V`.
- Progressed on a raised want (Task 2): an empty page counts as progress when `pullWant` rose during the request. This keeps a message whose notify arrives mid-pull. It is bounded by new notifies. Cost: one extra pull in such a race.
- The test hook `pullGap` is an unexported field on `sdk.Client` (Task 2 fix). It is the only way to hit the last-page window deterministically. Nil means no behaviour. Cost: a test seam in production code.
- Final wave: fix minors 1 to 5 and 10 (they are listed under review fixes). Defer the rest.
- Each subagent commit carries its own model's `Co-Authored-By` line.
- Task 5: the controller ran the final review, the verification and this record.

**Final review** (fresh reviewer, `30416fa..96107b2`): 0 critical, 0 important, 11 minor. Fixed: 1 (a stale page ended the pull below the want), 2 and 3 (two e2e flake risks in `missed()`), 4 (vacuous Logout timer test), 5 (the timer did not re-check `Active()`), 10 (stale plan text). The re-review of the fix wave (`96107b2..907b620`): all addressed, no new critical or important.

**The `TestPullsCoalesce` flake.** The fix-wave implementer saw `maxInflight 2, want 1` when the test ran alone (5/12 on the old code, 2/12 after the fix). A debug run found a bug in the test fake, not in the SDK. The fake answered a held PULL in a goroutine: it wrote the answer, then counted `inflight` down. In between, the client read the answer and sent the next page's PULL. The fake counted 2 while the client never had two open. The fix (`6a52385`, 3 lines in `notify_test.go`) counts down before the write. With the `c.pulling` guard removed from `pumpPull`, the fixed test fails 10/10. After the fix: 0 failures in 300 runs alone and 0 in 800 under load (4 test binaries at once).

**Deferred minors** (all not fixed):
1. The catch-up after every sync, the heartbeat sync too, waits a storm window (0 to 20s, up to the clamp). So the spec's bound for a lost Notify (one heartbeat) becomes heartbeat + `Storm.Hi`. This is plan decision 11, deliberate. Plan 6 should measure it, or use the full wait only after a login sync and a short one after a tick.
2. `pulledTo` is cleared only at Logout. No test shows that a higher `Last` re-arms catch-up. Extend `TestCatchupDoesNotRepeatAPullThatCannotReachLast` with a third sync.
3. Entries kept by a sync reset that the server no longer returns stay as phantom active conversations (`V` 0, `Join` and `Left` 0). They show in `Conversations()`. Rare: the server's `ver` went back.
4. Dead defence: `c.account == nil` (twice) and the `NoAutoSync` repeat in the catch-up timer.
5. The catch-up spread assertion is weak ("not all equal"). Better: count distinct times, at least 5.
6. A held PULL is never released in one catch-up test (`holdPulls` cleanup).
7. `sentSeq` can make a `V == 0` entry without a sync. The tick sync or the next notify fills it.
8. `pong()` in the fake writes outside `wmu`. `convGW` ignores a PULL decode error. Both are harmless.
9. In the e2e tests: A2 checks only `Seq` and `ByPull`. The slow-reader pause has no bound tied to the SDK pong deadline (with the default cap the strip takes about 7s). The Catchup test relies on a 10-minute storm window. The negative-assertion sleeps (1s, 500ms) are slow but not flaky.
10. With `MemStore` (loadgen), each process start re-pulls the retained history of every conversation once `NoAutoSync` is off. Plan 6 should know this.

**For plan 5** (groups):
- Open question: an offline device that was removed from a group. Catch-up skips left conversations, and a plain notify for it gets `NOT_MEMBER` and is dropped quietly. So the device never gets the messages between `Held` and `Left`, the removal `system` message included. Plan 5 must decide. Either the server lets a pull go up to `left` (the SDK caps the want of an inactive entry at `Left`, and catch-up covers `Held < Left`), or the removal notice comes another way.
- Rejoin: `Held` from the old membership stays below the new `Join`. The pull after `Held` must return messages from `join` on, and must not answer `NOT_MEMBER` because `after_seq < join`. The SDK already accepts a gap at the old end.
- Join pull: a new member's first notify (the `join` system message at seq J, `Held` 0) is not inline-eligible (J is not 1), so it costs one pull from 0. Option: when `Join` is known, treat `Join - 1` as the floor of `Held`.
- `GROUP_RESP`: if it carries the seq of the system message it wrote, the calling device should step `Held` like `sentSeq`, so it does not pull its own system message back.
- `pulledTo`: a conversation that a join made readable again needs `Last` above the old `pulledTo`. It gets that, because the join is a new seq.

**Not verified:**
- Load at Tier 2 (pull load from fresh devices, notify rates).
- A login storm: catch-up at scale, and the real spread of the storm wait.
- Real slow mobile networks. The slow-reader test uses a paused reader on loopback, not a real link.
