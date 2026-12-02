# Messaging Core Plan 4b — Notify in the SDK — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The Go SDK acts on `NOTIFY` frames by the spec's gap rule: per conversation it keeps the last `seq` it holds; an inline message at last + 1 is handed to the app at once; any other notify above it makes the SDK pull the conversation after that `seq`; a notify at or below it is ignored; a notify for a conversation the index does not know starts a sync. Each message reaches the app once, in `seq` order. End-to-end tests over TCP prove online delivery inline and by pull, a missed inline notify pulled at the next one, and a slow reader that gets plain notifies and is not closed.

**Architecture:** The attempt's read loop stops dropping `CMD_NOTIFY`: it decodes the frame and reports it to the client's run loop, like a Kick. The run loop applies the gap rule against a new persisted field `ConvState.Held` and emits a new `EventMessages` event. Pulls go through one queue per client: at most one conversation is pulled at a time, each conversation is queued at most once with the highest `seq` asked for, and the loop pages until `more` is false and re-checks that `seq` before it ends. A successful `Send` moves `Held` when its `seq` is the next one, so a device does not pull its own messages back. The end-to-end tests use the stack of plans 2b–4a; the slow-reader test lowers the gateway's `MaxOutbound` and pauses the client's reads.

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
- `PullReq.limit` is 0 (the server's limit: 100 messages, 32KB).
- `NOTIFY` is `CMD_NOTIFY = 20`, `req_id` 0, body `clientpb.Notify{conv, seq, msg}`; `msg.seq == seq` when inline (plan 4a).
- `held` is persisted with the index (`ConvState.Held`, JSON `held`) and cleared with it at `Logout` and `SwitchAccount` (M10: "the per-conversation last `seq`").
- `OnEvent` runs on the run loop and must not block (existing rule); `EventMessages` follows it.
- End-to-end tests (2-core dev box, `-race`): no assertion on a time below 100ms; events within 5s (`liveRec.next`), the slow-reader phases within 60s and 30s; counters are polled, never read once (the gateway counts after it queues the frame).
- The gateway's port 9100 stays unauthenticated here (plan 6 restricts ingress); this plan adds no auth.
- Commits: STE style (imperative subject ~60 chars, short sentences, refs on their own line), ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

The inputs most likely to bite a user that the spec implies but does not spell out. Each one has a test in the task named.

1. **Two inline notifies of one conversation arrive out of order** (`seq` 3, then 2). Expected: 2 is handed over at once, 3 comes by one pull, and each message reaches the app exactly once, in `seq` order. → Task 2, `TestOutOfOrderNotifiesDeliverOnce`.
2. **The device was added to a group late, or its `held` is below the retention window**: the pull's first message is above `held + 1`. Expected: the page is accepted, `held` moves to its last `seq`, no endless pull. → Task 2, `TestPullPageStartingAheadIsAccepted`.
3. **A `NOTIFY` arrives while `Logout` waits for `LogoutResp`.** Expected: `Logout` keeps waiting for the `LogoutResp` (today any frame report other than a note ends the wait). → Task 1, `TestNotifyDuringLogoutDoesNotEndTheWait`.
4. **A chat turn: the device sends, the other side replies.** Expected: the reply arrives inline and is handed over without a pull (the device's own `Send` moved `held`). → Task 2, `TestSendMovesHeld`; over TCP in Task 3.
5. **The user was removed from a group and a plain notify still arrives** (Repair, or a notify in flight). Expected: the pull gets `NOT_MEMBER`, the pull loop ends quietly (no anomaly, no retry loop), and the next conversation's pull runs. → Task 2, `TestPullNotMemberStops`.

---

## File Structure

| File | Task | Responsibility |
|---|---|---|
| `internal/sdk/state.go`, `state_test.go` | 1 | `ConvState.Held`; `MemStore` copies the index (plan 3 minor 1) |
| `internal/sdk/attempt.go` | 1 | route `CMD_NOTIFY` to the run loop |
| `internal/sdk/client.go` | 1, 2 | `EventMessages`, `Event.Conv/Msgs/Pulled`, notify handling in `handle` and `logout`, pull state |
| `internal/sdk/index.go` | 1, 2 | `Conv.Held`; `mergeSync` keeps `Held`; `clearIndex` clears the pull queue |
| `internal/sdk/notify.go`, `notify_test.go` | 1, 2 | the gap rule, the pull queue, `Send`'s `held` step; the fake gateway `convGW` |
| `internal/sdk/fake_test.go` | 1 | `fakeConn` writes under a mutex (the test pushes `NOTIFY` while the fake answers) |
| `internal/sdk/messaging.go` | 2 | `Send` reports its `seq` to the run loop |
| `internal/sdk/e2e_test.go` | 3, 4 | `st.gatewayTCP` (a `tcp.Config` modifier) |
| `internal/sdk/notify_e2e_test.go` | 3, 4 | the end-to-end notify tests and their helpers |
| roadmap, this plan | 5 | record |

---

### Task 1: Route `NOTIFY`, the inline half of the gap rule, sync on an unknown conversation

**Files:**
- Create: `internal/sdk/notify.go`, `internal/sdk/notify_test.go`
- Modify: `internal/sdk/state.go`, `internal/sdk/state_test.go`, `internal/sdk/attempt.go` (`attemptMsg`, `serve`), `internal/sdk/client.go` (`EventKind`, `Event`, `eventNames`, `handle`, `logout`), `internal/sdk/index.go` (`Conv`, `Conversations`, `mergeSync`), `internal/sdk/fake_test.go` (`fakeConn.wmu`)

**Interfaces:**
- Consumes: plan 4a `clientpb.Cmd_CMD_NOTIFY`, `clientpb.Notify`; plan 3 `triggerSync`, `save`, `Index`, `ConvState`, `Config.NoAutoSync`; test helpers `newFake`, `testClient`, `syncing`, `idxGW`, `syncResp`, `expect`, `rec.take`, `convA`, `convB`.
- Produces:

```go
// state.go
type ConvState struct {
	Last, Read, Join, Left, V int64 // as today (JSON last, read, join, left, v)
	// Held is the last seq the device holds: every message up to it was
	// handed to the app (EventMessages) or sent by this device. 0: none.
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
	Pulled bool                // EventMessages: true when they came by PULL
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
- `onNotify`: `conv == ""` or `seq ≤ 0` → `EventAnomaly` (`sdk: bad NOTIFY`), nothing else. The entry is `c.st.Index.Convs[conv]`, created when absent (all zero). If the entry was absent or has `V == 0` (never synced) and `!NoAutoSync` → `triggerSync(nil)` (the plan 3 coalescing makes a burst one extra run at most). Then: `seq ≤ Held` → nothing; `msg != nil && msg.Seq == seq && seq == Held + 1` → `Held = seq`, `save()`, `EventMessages{Conv, Msgs: [msg], Pulled: false}`; else `queuePull(conv, seq)`. An inline `msg` whose `Seq` differs from `seq` is treated as plain.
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
	hold  chan struct{}                   // non-nil: each PULL waits for a receive before its answer is written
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

The PULL answer: the log's messages with `Seq > after_seq`, at most `page`, `More` when more remain, computed when the PULL is read, then written after `hold` (so a message added while a PULL waits is not in its page).

Tests (each in `synctest.Test`, `g := newConvGW()`, the client from `testClient(t, newFake(t, g.serve), store, mod)`, `Connect`, then `r.take()`):

```go
func TestInlineNotifyIsDelivered(t *testing.T)
// push inline(convA,1) → events [messages]: Conv convA, Msgs [seq 1, "m1"], Pulled false;
// Conversations() has convA with Held 1; store.Load() Index.Convs[convA].Held == 1.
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
// queuePull raises pullWant[conv] to seq and queues conv unless it is queued
// or being pulled, then calls pumpPull. Run loop only.
func (c *Client) queuePull(conv string, seq int64)
// pumpPull starts pullRun for the first queued conversation when none runs.
func (c *Client) pumpPull()
// pullRun pulls conv for account until pullNext says stop, then reports pullDone.
func (c *Client) pullRun(account chan struct{}, conv string)
// mergePull hands the page's messages with seq > Held to the app in one
// EventMessages{Pulled: true}, moves Held to the last one, saves, and
// reports whether Held moved. A page of an account that logged out is dropped
// (ErrLoggedOut). Run loop only.
func (c *Client) mergePull(account chan struct{}, conv string, msgs []*clientpb.Message) (advanced bool, err error)
// pullDone ends the loop's turn on conv: pulling = "", pullWant[conv] is
// deleted when Held ≥ it or the turn ended on an error or without progress,
// then pumpPull. A call for an old account does nothing. Run loop only.
func (c *Client) pullDone(account chan struct{}, conv string, err error)
// sentSeq is Send's step after an OK: seq == Held + 1 → Held = seq, save (no
// event: the app has the message it sent); seq > Held + 1 → queuePull(conv,
// seq); else nothing. A call for an old account does nothing. Run loop only.
func (c *Client) sentSeq(account <-chan struct{}, conv string, seq int64)
```

The loop, the one algorithm the tests do not fully fix:

```
pullRun(account, conv):
  loop:
    on the run loop: stop with ErrLoggedOut if c.account != account; after = Index.Convs[conv].Held
    page, err = requestAs(c.bg, account, PULL_RESP, PULL, {conv, after, limit 0})   // the retry rule
    err → break
    on the run loop: advanced, err = mergePull(account, conv, page.Msgs); err → break
    continue when advanced and (page.More or Held < pullWant[conv])                  // more pages, or a notify came meanwhile
    break
  on the run loop: pullDone(account, conv, err)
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
// then release each held PULL in turn → pullReqs() == [(convA,0), (convA,2), (convB,0)]; maxInflight == 1;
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
// push inline(convA,4) → "4/i" with no PULL; Send acked {convA, seq 6} → one PULL after 4.
// A Send acked {convA, seq 2} (≤ Held) changes nothing.
```

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/sdk/ -run 'Pull|Gap|OutOfOrder|SendMovesHeld'`
Expected: FAIL — no PULL is sent (Task 1's `queuePull` only records), and `Held` does not move on `Send`.

- [ ] **Step 3: Implement** the Interfaces block, the loop and the rules.

- [ ] **Step 4: Run**

Run: `go test -race -count=5 ./internal/sdk/`, then `make test` and `go vet ./...`.
Expected: PASS, no race; plan 2b's `Send` tests pass unchanged (`TestSendDoesNotCrossSwitchAccount`, `TestSendEndsAtLogout`).

- [ ] **Step 5: Commit** — subject `feat: pull a conversation once per gap in the SDK`.

---

### Task 3: End to end — online delivery inline and by pull, a missed inline notify

**Files:**
- Create: `internal/sdk/notify_e2e_test.go`
- Modify: `internal/sdk/e2e_test.go` (`gatewayTCP`)

**Interfaces:**
- Consumes: plan 2b/3/4a `newStack`, `st.startMsg`, `st.gateway`, `st.client`, `st.rdb`, `counter`, `liveRec`, `testmongo.Require`, `msgstore.SingleConv`, `auth.Sign`; Tasks 1–2.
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
// seqs flattens events to "seq/how" ("i" inline, "p" pulled) as delivered does.
func seqs(evs []Event) []string
// poll waits up to d until f() is true, every 10ms; it fails t with what.
func poll(t *testing.T, what string, d time.Duration, f func() bool)
```

- [ ] **Step 1: Write the tests** (each skips without both URIs, as the other messaging end-to-end tests):

```go
func TestE2ENotifyInlineAndByPull(t *testing.T)
// startMsg(nil); g := st.gateway(nil). A = device(ua, MOBILE), A2 = device(ua, PC), B = device(ub, MOBILE) (auto sync on).
// 1. A sends "hi" to ub → B: messages(conv, 1, 5s) == one event, Msgs [seq 1, from ua, from_dev A.DeviceID(), body "hi"],
//    Pulled false; A2 the same. Within 3s B.Conversations() has conv with Last 1 and Held 1, with no Sync call by the test
//    (the notify named an unknown conversation). A has no EventMessages after 1s (excluded; its Send moved Held to 1).
// 2. A sends a 2,000-byte body → B: seq 2 with Pulled true; poll g's goim_gateway_notifies_total{plain} ≥ 1.
// 3. B sends "yo" to conv → A: seq 3, Pulled false (A's Held was 2: its own Send moved it); A2: seq 3, Pulled false.
//    Over the whole test: B's seqs == ["1/i","2/p"], A's == ["3/i"], A2's == ["1/i","2/p","3/i"].
func TestE2EMissedInlineNotifyIsPulledAtTheNext(t *testing.T)
// reg := startMsg(nil); A, B as above (one device each).
// A sends m1 → B gets "1/i". Save B's sess field (HGET sess:{ub} app:mobile) and HDEL it: B's notify target is gone,
// as after a lost sess write. A sends m2; poll reg's goim_msg_notify_msgs_total{inline} == 2 (msg read the sessions);
// HSET the field back. Within 1s B has no event for seq 2. A sends m3 → B: one event with seqs 2 and 3, Pulled true;
// B's seqs over the test == ["1/i","2/p","3/p"] (3 is not handed over twice).
```

- [ ] **Step 2: Run them**

Run: `make test-local` (real Redis and MongoDB), and `go test ./internal/sdk/` (they skip).
Expected: PASS. Then, for one run, make `onNotify` drop inline messages into `queuePull` always: `TestE2ENotifyInlineAndByPull` fails at step 1 (`Pulled` true); restore it.

- [ ] **Step 3: Commit** — subject `test: deliver by NOTIFY end to end, inline and by pull`.

---

### Task 4: End to end — a slow reader is stripped and not closed

**Files:**
- Modify: `internal/sdk/notify_e2e_test.go`

**Interfaces:**
- Consumes: Task 3 `gatewayTCP`, `device`, `messages`, `seqs`, `poll`; plan 4a gateway counters `goim_gateway_notifies_total{result}` and the transport's `goim_gateway_closes_total{reason="slow_consumer"}`; `wire.HeaderLen`, `wire.MaxLength`.
- Produces:

```go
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

- [ ] **Step 1: Write the test:**

```go
func TestE2ESlowReaderIsStrippedNotClosed(t *testing.T)
// startMsg(nil); g := st.gatewayTCP(nil, func(c *tcp.Config) { c.MaxOutbound = wire.HeaderLen + wire.MaxLength })
// (65,541, the floor: strip above 32,770; the threshold follows the cap, plan 4a).
// A = device(ua); B = device(ub, func(c *Config) { c.Dial = gt.dial }).
// A sends m1 → B "1/i" (the conversation is known and synced). gt.pause().
// 8 goroutines send 800-byte bodies (inline: under 1,024 encoded) from A until poll sees
// goim_gateway_notifies_total{stripped} ≥ 1 on g.reg, or 60s pass (fail). Each Send must succeed;
// record the highest seq N when they have stopped.
// goim_gateway_closes_total{slow_consumer} == 0. gt.resume().
// B: messages(conv, N, 30s) → seqs cover 1..N, each once, ascending; at least one event Pulled true after seq 1.
// B's recorder holds no EventWaiting and no second EventOnline (the connection was never lost);
// closes_total{slow_consumer} is still 0.
```

- [ ] **Step 2: Run it**

Run: `make test-local`, then `go test -race -count=3 -run TestE2ESlowReader ./internal/sdk/` with both URIs set; note the send count N and the time.
Expected: PASS. Then, for one run, set the gate's receive buffer back to the default and keep the cap at the default (262,164): the test still passes, only slower, or fails at 60s — note which; restore.

- [ ] **Step 3: Commit** — subject `test: a slow reader gets plain notifies and stays connected`.

---

### Task 5: Full runs, review and record

**Files:**
- Modify: `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md` (row 4b: file name, status `done (<date>, <commit>)`; row 4a's status if the controller has not set it), this plan

- [ ] **Step 1: Full runs.** `make test`, `make test-local`, `make test-race-suite`, `go vet ./...`. Expected: all pass; note the timings. The race suite and loadgen still set `NoAutoSync` and see no change (no `msg`, so no `NOTIFY`).
- [ ] **Step 2: Final review** by one fresh reviewer over the whole branch; fix critical and important findings (each with a test that failed first); list minors.
- [ ] **Step 3: Execution Notes.** Append them to this plan: the date, the commits, the test runs with timings, the slow-reader send count, the review's result, decisions made while executing, and anything not verified. Update the roadmap row.
- [ ] **Step 4: Commit** — subject `docs: record plan 4b of the messaging core`.

---

## What plan 5 gets from this plan

- Group messages need no SDK change: a `system` message is delivered like a user one (inline when small). A member added late pulls from its `join` (Review Focus 2). A removed member's pull gets `NOT_MEMBER` and stops (Review Focus 5).
- `Conv.Held` beside `Last`: a device can see that a conversation has messages it does not hold (`Last > Held`) after a sync.

## What plan 6 gets from this plan

- A sync does not pull: after a login the app sees `Last > Held` and pulls when it opens the conversation; the spec's "pulls the SDK spreads over the storm wait" is plan 6's loadgen work (the login storm with sync), measured there.
- Loadgen's messaging mode must handle `EventMessages` (ack-to-body latency, inline vs. pulled by `Event.Pulled`), and turn `NoAutoSync` off (plan 3 note).

## Earlier deferred minors

- Picked up: plan 3 minor 1 (`MemStore` shares `Index.Convs` with the client; Task 1 copies it in `Save` and `Load`, needed now that `Held` changes per message).
- Stay deferred: plan 3 minor 6 (the `reads` map grows until Logout), 2–4 (server side; 2 was taken by plan 4a); plan 2b minors 1 (`Busy` 0 resend loop: pulls are one at a time, so it does not grow here), 4 (`call` blocked in `cc.Send`), 5 (an offline `Send` polls every 1–3s), 6 (the give-up error loses `MsgError`: the pull loop sees final codes directly, not through it), 2, 3, 7 (tests and gateway).

---

## Decisions this plan makes (for the user's review)

The spec and roadmap leave these open; each is used above.

1. **The SDK hands messages to the app (`EventMessages`) and keeps no bodies; it persists `held` per conversation.** "Stores the message" in the spec is the app's store; M10's "messages in memory only" would grow loadgen's memory with every message, and an app keeps its own store anyway. `held` is M10's "per-conversation last `seq`".
2. **`held` lives in `ConvState.Held`, beside the synced fields, and `mergeSync` keeps it.** One map, one save, cleared with the index at Logout (the SDK does not know the uid).
3. **"Unknown conversation" = no index entry, or an entry with `V == 0`** (created by a notify or a send, never synced). Every synced entry has `V ≥ 1`, so no extra flag is needed.
4. **One pull loop per client, conversations queued FIFO and once each, with the highest `seq` asked for; re-check after the last page.** The gateway allows 2 `PULL`/`SYNC` per connection, so one pull leaves room for sync; notifies arrive out of order (plan 4a), so a pull per notify would repeat work.
5. **A pull pages until `more` is false and repeats while `held` is below the `seq` asked for, but only while a page moves `held`.** A notify the server cannot satisfy (message expired) ends after one empty page instead of looping.
6. **`limit` 0 (the server's 100 / 32KB).** The server already bounds the page; a client limit adds nothing.
7. **Page messages with `seq ≤ held` are skipped; a page starting above `held + 1` is accepted.** The spec's store-once rule, and its rule that a gap at the old end (expiry, `join`) is not loss.
8. **An inline `msg` whose `seq` differs from the notify's `seq` is treated as plain.** The gateway never sends one; pulling is the safe answer.
9. **A successful `Send` moves `held` when its `seq` is `held + 1` (no event); above that it queues a pull.** Without it, every chat turn would pull the device's own message back (one extra pull per reply), against the pull budget. Messages of this device that come by pull (after a gap) are handed over; the app matches them by `cmid`.
10. **Pull errors:** a final code (`NOT_MEMBER`, `BAD_REQUEST`) ends that conversation's turn quietly; `ErrLoggedOut`/`ErrClosed` are quiet; anything else is an anomaly. Retryable codes follow plan 2b's rule inside `requestAs`.
11. **A sync never pulls; `Conv.Held` shows what is missing.** The spec's SDK rule pulls on notifies only; pulling after a login sync is the storm spreading plan 6 measures.
12. **`NoAutoSync` also turns off the unknown-conversation sync; delivery still works.** Plan 4a's note; loadgen and the race suite run no `msg`.
13. **One `Save` per notify or page that moves `held`.** The index is saved per sync page already; `MemStore` (loadgen) makes it free, `FileStore` is a test store.
14. **A bad `NOTIFY` (undecodable, empty `conv`, `seq ≤ 0`) is an anomaly and is ignored; the connection stays.** The gateway never sends one; closing would cost a reconnect for nothing.
15. **`logout` drops a `NOTIFY` report while it waits for `LogoutResp`.** Today any report that is not a note ends the wait early (Review Focus 3).
16. **The missed notify in the end-to-end test is made by deleting the recipient's `sess` field during one send and writing it back** after `msg` counted that notify. It is a real cause (a lost `sess` write) and needs no test hook in the SDK or the gateway.
17. **The slow reader is an SDK client whose reads are paused behind a gate, with a 4,096-byte receive buffer, against a gateway with `MaxOutbound` at its floor (65,541).** The gateway's buffer then passes half the cap after tens of messages, not hundreds; sends stop as soon as a strip is counted, so the cap is not reached. The receive buffer is set in the dialer's `Control`, before connect.
18. **No SDK metrics.** The SDK has none; tests read events, and the gateway's and `msg`'s counters.

## Not verified here

- The pull rate at scale (budget ~20,000/s) and the ack-to-body latency for inline and pulled messages: plan 6 (loadgen messaging mode, Tier 2).
- A slow reader at the default cap (262,164) with default socket buffers: Task 4 notes one run; the measured gateway memory is plan 6's.
- `FileStore` cost with one `Save` per delivered notify: not measured (test store).
