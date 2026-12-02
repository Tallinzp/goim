# Plan 2b: `OWNER_MISSING` Recovery and SDK `Send`/`Pull` — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** When `msg` answers `OWNER_MISSING`, the gateway at once sends Logic a one-entry `Reconcile` chunk for that connection, so the lost `sess:{uid}` field is written back; the Go SDK gets `Send` (with a client message ID, retried with the same `cmid` after the retryable-reject wait) and `Pull`; an end-to-end test over TCP proves send, pull, dedup on resend, and `OWNER_MISSING` → Reconcile → successful resend.

**Architecture:** In the gateway, `forwardDone` puts a connection whose `SendAck` is `OWNER_MISSING` into a bounded queue (one entry per connection at a time). A worker goroutine builds a one-entry chunk on the connection's loop with SP1's `buildChunk` (so fence (c) and the chunk deadline work as for a pass chunk), and sends it with SP1's `call`; no `ReconcileEnd` follows, and the pass controller never hears of it. In the SDK, an online attempt keeps a table of requests by `req_id`; `serve` routes `SEND_ACK`, `PULL_RESP` and a `BUSY` with a known `req_id` to the waiting call; `Client.Send` and `Client.Pull` loop over the current connection with the retry rule. Logic and `msg` do not change.

**Tech Stack:** Go 1.27.1; gRPC and protobuf as in SP1 (no proto change); `testing/synctest` for the SDK unit tests (as `internal/sdk/client_test.go`); MongoDB 8.3.17 and Redis for the end-to-end test (`make test-local`).

**Spec:** `docs/superpowers/specs/2026-11-30-messaging-core-design.md` (*the spec*): *Send path* step 1 (`OWNER_MISSING`), *Errors*, *Failures* (Redis failover lost a `sess` write), *Inherited constraints* 7, *Observability* (gateway: triggered Reconciles from `OWNER_MISSING`). Roadmap: `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md`, row 2b and choices M8, M10, M13, M14. Plan 2a: `docs/superpowers/plans/2026-12-01-messaging-core-02a-msg-service.md` (its Task 4 *Interfaces*, decision 2, and *Execution Notes* minor 3). SP1 rev7: *Reconcile* rule 4, fence (c).

## Global Constraints

- Triggered Reconcile (spec *Send path* step 1, M8): one `ReconcileChunk` with **one entry** (the connection's current session fields, as a pass chunk builds them), sent outside any pass, **with no `ReconcileEnd`**. At most **one** queued or in-flight one-entry chunk per connection. Queue cap **1,024** (`Reconcile.MissingQueue`); a full queue drops the request and counts it. The periodic pass controller is untouched: it never sees these chunks.
- At most **16** one-entry chunks in flight per gateway (`Reconcile.MissingInFlight`) *(writer: bounds the RPC burst a Redis failover causes; one-entry chunks cost Logic about one Login each)*.
- Fence (c) holds for a one-entry chunk exactly as for a pass chunk: the connection is `inChunk` until the reply or `sent_ms + login_deadline + 1s`, and a Logout waits for that.
- No one-entry chunk is sent while the gateway drains (the drain stops Reconcile).
- SDK retry rule (spec *Errors*): `NOT_OWNER`, `OWNER_MISSING`, `UNAVAILABLE`, a `Busy` for the request, a lost connection, no reply within `RequestTimeout`, and "not online" are retried **with the same `cmid`**; `NOT_MEMBER`, `TOO_LARGE`, `BAD_REQUEST` and any unknown code are final. The wait before a retry is a sample of the retryable-reject window (`Windows.Retryable`, default **1–3s**, server-settable and clamped as in SP1), or the `Busy`'s `retry_after` capped at `Backoff.Max`. Retries go on until the caller's `ctx` ends.
- `Busy` by state (plan 2a minor 3): before Login OK a `Busy` ends the attempt (unchanged); after Login OK a `Busy` refuses only the request with its `req_id`, and the connection stays.
- SDK request IDs: from **2³¹** up, per connection, so they never equal Login's `1` or the pinger's small counter.
- SDK scope (M10): no persistence of messages, `ver` or `seq` here (plans 3 and 4b).
- Layer rule unchanged: the gateway imports neither Redis nor MongoDB packages.
- Commits: STE style (`commit-message-style`), with the attribution line the session gives.

## Review Focus

The inputs most likely to bite a user that the spec implies but does not spell out. Each one has a test in the task named.

1. **A burst of sends from one connection all get `OWNER_MISSING`** (the app flushes 10 queued messages after a Redis failover). Expected: one one-entry chunk, not ten; the others are counted as `coalesced`. → Task 1, `TestOwnerMissingCoalescesPerConnection`.
2. **The client logs out while its one-entry chunk is in flight.** Expected: the Logout to Logic waits until the chunk is resolved (fence (c)), so the chunk cannot write the field back after the Logout deleted it. → Task 1, `TestOneEntryChunkHoldsTheLogout`.
3. **A Redis failover hits thousands of connections at once.** Expected: at most `MissingInFlight` RPCs, at most `MissingQueue` waiting, the rest dropped and counted; each dropped client's next resend gets `OWNER_MISSING` again and queues again. → Task 1, `TestOwnerMissingQueueIsBounded`.
4. **A reply arrives after its caller gave up** (`RequestTimeout` passed, or the caller's `ctx` ended). Expected: the reply is dropped quietly, no anomaly event, the connection stays. → Task 2, `TestLateReplyIsDropped`.
5. **The connection is lost between `SEND` and `SEND_ACK`** (the commit may have happened). Expected: after the reconnect the SDK resends the same `cmid` and returns the first `seq`; the message is stored once. → Task 3, `TestSendSurvivesAReconnect` (fake gateway) and Task 4, `TestE2ESendPullAndDedup` (the resend is a dedup hit).

---

## File Structure

| File | Task | Responsibility |
|---|---|---|
| `internal/gateway/missing.go`, `missing_test.go` | 1 | the `OWNER_MISSING` queue and its worker |
| `internal/gateway/{reconcile,forward,config,conn,gateway,server,metrics}.go`, `config_test.go` | 1 | shared chunk IDs, `chunkRec.pass`, the trigger in `forwardDone`, config, `Conn` flag, metric, worker start |
| `internal/sdk/request.go`, `request_test.go` | 2 | the per-connection request table, `call`, reply routing |
| `internal/sdk/{attempt,client}.go`, `fake_test.go` | 2 | `serve` routes replies; `RequestTimeout`; `fakeConn.recvFrame` |
| `internal/sdk/messaging.go`, `messaging_test.go` | 3 | `Send`, `Pull`, the retry rule |
| `internal/sdk/msg_e2e_test.go`, `e2e_test.go` | 4 | `msg` in the end-to-end stack; the messaging tests |
| roadmap, this plan | 5 | record |

---

### Task 1: The gateway's one-entry Reconcile on `OWNER_MISSING`

**Files:**
- Create: `internal/gateway/missing.go`, `internal/gateway/missing_test.go`
- Modify: `internal/gateway/reconcile.go`, `forward.go`, `config.go`, `config_test.go`, `conn.go`, `gateway.go`, `server.go`, `metrics.go`

**Interfaces:**
- Consumes: SP1 `buildChunk`, `reconciler.call`, `resolveChunk`, `settle`, `kickConn`; plan 2a `forwardDone`, `fakeMsg`, `withMsg`; test harness `newLive`, `live.loginLive`, `live.blockChunks`, `logoutCalls`, `replyAll`, `chunkIDs`, `passes`, `waitFor`, `get`.
- Produces:

```go
// config.go — ReconcileConfig, added
MissingQueue    int // connections waiting for a one-entry chunk after OWNER_MISSING (1024)
MissingInFlight int // one-entry chunks sent and not answered, per gateway (16)
// Validate: both ≥ 1.

// gateway.go — Gateway, added
chunkSeq atomic.Uint64    // chunk IDs for pass and one-entry chunks (was reconciler.chunkSeq)
missing  chan missingItem // cap Reconcile.MissingQueue; made in New

// conn.go — Conn, added (loop-owned)
missingQueued bool // in g.missing, not yet taken by the worker

// reconcile.go — changed
type chunkRec struct { ids []uint64; timer timer; pass bool } // pass: report to the controller
func (g *Gateway) buildChunk(ls *loopState, id uint64, items []passItem, pass bool) built
// resolveChunk sends chunkDone to g.recon.resolved only when rec.pass.

// missing.go
type missingItem struct { ls *loopState; id uint64 }
// queueMissing runs on c's loop after an OWNER_MISSING SendAck.
func (g *Gateway) queueMissing(c *Conn)
// runMissing is the worker: started by Start, ends with ctx.
func (r *reconciler) runMissing(ctx context.Context)

// metrics.go
MissingReconciles *prometheus.CounterVec // goim_gateway_owner_missing_reconciles_total{result}: sent | coalesced | dropped | skipped
```

**`queueMissing`** (on the loop): if `c.missingQueued` or `c.inChunk` → `coalesced`; else a non-blocking send of `missingItem{c.ls, c.id}` to `g.missing`; full → `dropped`; sent → `c.missingQueued = true` (no count yet).

**`runMissing`**: first take one of `MissingInFlight` slots (a buffered channel used as a semaphore; wait while all are taken), then an item, so items wait in the queue and the cap counts them; on the item's loop (one `Execute`): clear `missingQueued`, then, unless `g.draining` is set, `buildChunk(ls, g.chunkSeq.Add(1), []passItem{{id: id}}, false)`. Nothing built (the connection closed, is not `ONLINE`, or is already `inChunk`), or draining → `skipped`, free the slot. Else `sent`, and a goroutine runs `r.call(ctx, ls, chunkID, b)` and frees the slot when it returns. An `Execute` error (loop shut down) frees the slot. `REFUSED` needs nothing: the SDK's resend gets `OWNER_MISSING` again.

**`forwardDone`**: after it writes a `SEND_ACK`, if the reply's code is `MSG_CODE_OWNER_MISSING`, call `g.queueMissing(c)`.

**`reconciler.send`**: take its ID from `g.chunkSeq.Add(1)` and build with `pass: true`; the field `reconciler.chunkSeq` goes.

**`Start`**: `g.goRun(func() { g.recon.runMissing(ctx) })`, beside the pass controller, on the run context (not `rctx`, which the drain cancels: the worker checks `draining` itself, so a queued item is counted, not left).

- [ ] **Step 1: Write the failing tests** in `missing_test.go`, on the `live` harness (fake Logic over gRPC). Each test sets `l.g.msgC` to a `fakeMsg` whose `send` returns `SendAck{Code: MSG_CODE_OWNER_MISSING}` (the run context is already set by `Start`). A helper `missing(l, result string) float64` reads the counter.
  - `TestOwnerMissingSendsAOneEntryChunk`: `k := l.loginLive(t, 0, "u1")`; `SEND req_id 5` → the client gets `SEND_ACK req_id 5` with `OWNER_MISSING`; Logic gets exactly one chunk, whose one entry is `k`'s connection with `uid "u1"`, `device_id`, `conn_seq`, `login_ms` and `tok_iat_ms` set (as in `TestChunksHoldOneLoopEachAndTakeLoopsInTurn`); `missing(l, "sent")` is 1; after 300ms `passes(l)` is still 0 (no `ReconcileEnd`); after the reply, `k`'s connection has `inChunk` false and `missingQueued` false.
  - `TestOwnerMissingCoalescesPerConnection` (Review Focus 1): `l.blockChunks(false)`; 5 `SEND`s on one connection → 5 `SEND_ACK`s, one chunk at Logic, `coalesced` 4; release; one more `SEND` → a second chunk, `sent` 2.
  - `TestOwnerMissingQueueIsBounded` (Review Focus 3): `MissingQueue: 1, MissingInFlight: 1`; `l.blockChunks(false)`; connection 1 sends one `SEND`; once its chunk reached Logic, connections 2 and 3 send one each → still one chunk at Logic, `dropped` 1, and the queued one is sent after release (`sent` 2, 2 chunks).
  - `TestOneEntryChunkHoldsTheLogout` (Review Focus 2): `l.blockChunks(false)`; `SEND` → chunk sent; the client sends `LOGOUT` → `logoutCalls(l, id)` stays 0 for 300ms; release (reply `WRITTEN`) → `logoutCalls` becomes 1.
  - `TestOneEntryNotOwnerIsKicked`: Logic answers the chunk `NOT_OWNER` with reason `KICK_REASON_REPLACED` → the client gets `KICK{REPLACED}` and the link closes (as `TestNotOwnerIsKickedWithItsReason`).
  - `TestOneEntryChunkIsNotAPassChunk`: after a one-entry chunk is answered, `len(l.g.recon.resolved)` is 0, and `l.pass(t)` then completes with one `ReconcileEnd` that tracks the connection.
  - `TestNoOneEntryChunkWhileDraining`: set `l.g.draining` → a `SEND` gets its `SEND_ACK`, no chunk reaches Logic within 300ms, `skipped` 1.
  - `TestPullNeverTriggers`: a `PULL` answered `PullResp{Code: OWNER_MISSING}` (impossible from `msg`, but the gateway must not care) → no chunk, all four results 0.
  - `config_test.go`: `MissingQueue` 0 and `MissingInFlight` 0 → `Validate` errors.

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/gateway/ -run 'OwnerMissing|OneEntry|Draining|PullNever|Validate'`
Expected: build failure (`missingQueued`, `MissingQueue`, `MissingReconciles` undefined).

- [ ] **Step 3: Implement** as above. `resolveChunk` keeps its signature; it reads `rec.pass` (a reply after the deadline finds no `rec` and reports nothing, as today).

- [ ] **Step 4: Verify**

Run: `go test -race -count=3 ./internal/gateway/ && go vet ./internal/gateway/`
Expected: `ok`; every SP1 Reconcile test still passes (the pass controller is unchanged apart from where its chunk IDs come from).

- [ ] **Step 5: Commit** — subject `feat: reconcile a connection at once on OWNER_MISSING`.

---

### Task 2: SDK requests on a logged-in connection

**Files:**
- Create: `internal/sdk/request.go`, `internal/sdk/request_test.go`
- Modify: `internal/sdk/attempt.go` (`attempt` gets `reqs`; `serve` routes), `internal/sdk/client.go` (`Config.RequestTimeout`, default and `New`; `conn`), `internal/sdk/fake_test.go` (`recvFrame`)

**Interfaces:**
- Consumes: `clientconn.Conn.Send`, `clientconn.Frame`, the run loop's `c.cur` / `c.online`.
- Produces (used by Task 3):

```go
// client.go — Config, added
RequestTimeout time.Duration // a request with no reply in this time is retried (10s; the gateway's msg deadline is 5s)

// ErrClosed: the Client was closed.
var ErrClosed = errors.New("sdk: client closed")
// conn returns the logged-in attempt, nil when not online, or ErrClosed.
// It runs on the run loop (c.do).
func (c *Client) conn() (*attempt, error)

// request.go
var errConnLost = errors.New("sdk: connection lost") // the connection ended, or the frame could not be sent
var errNoReply  = errors.New("sdk: no reply")        // RequestTimeout passed
// requests is an attempt's table of requests waiting for a reply.
type requests struct { /* mu, next uint32 (starts at 1<<31), wait map[uint32]chan clientconn.Frame, ended bool */ }
// call sends cmd with msg under a new req_id and waits for the frame with
// that req_id (the response, or BUSY), ctx, RequestTimeout or the end of the
// connection.
func (a *attempt) call(ctx context.Context, timeout time.Duration, cmd clientpb.Cmd, msg proto.Message) (clientconn.Frame, error)
func (r *requests) deliver(f clientconn.Frame) // drops a frame no call waits for
func (r *requests) end()                       // fails every waiting call with errConnLost; later calls fail at once

// fake_test.go
func (c *fakeConn) recvFrame() (cmd clientpb.Cmd, reqID uint32, body []byte, err error)
```

**`serve`**: `CMD_SEND_ACK`, `CMD_PULL_RESP` and `CMD_BUSY` go to `a.reqs.deliver(f)`; `serve` calls `a.reqs.end()` when it returns. `loginReply` is unchanged, so a `Busy` before Login OK still ends the attempt.

**`call`**: register the ID (a channel of cap 1) before `Send`, so a fast reply is not lost; remove it on every return path. An ended table or a `Send` error → `errConnLost`.

- [ ] **Step 1: Write the failing tests** in `request_test.go`, in `synctest` bubbles with `newFake` / `testClient`. A helper `online(t, c) *attempt` waits for `EventOnline` and returns `c.conn()`.
  - `TestCallMatchesRepliesByReqID`: two `call`s of `CMD_SEND` run at once; the fake reads both frames, checks both req_ids are ≥ 1<<31 and differ, and answers them in reverse order with `SendAck{Seq: <its req_id>}` → each call gets the ack with its own req_id.
  - `TestBusyAfterLoginRefusesOneRequest`: the fake answers a `SEND` with `BUSY` and the same req_id → `call` returns that frame; no `EventWaiting` follows and `f.dials()` is 1; a second `call` is answered `SEND_ACK` on the same connection.
  - `TestCallFailsWhenTheConnectionEnds`: the fake reads the `SEND` and closes → `errConnLost`; a `call` on the same attempt afterwards → `errConnLost` at once.
  - `TestCallTimesOut`: no reply → `errNoReply` after exactly `RequestTimeout` (fake time).
  - `TestLateReplyIsDropped` (Review Focus 4): `RequestTimeout` 1s; the fake answers after 2s → the call got `errNoReply`; no `EventAnomaly`; the connection stays (a following `call` is answered).
  - `TestConnIsNilWhenNotOnlineAndErrClosedAfterClose`.
  - The existing `TestEachEndingIsClassified` keeps passing (a `Busy` before Login OK ends the attempt).

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/sdk/ -run 'Call|Busy|LateReply|ConnIsNil'`
Expected: build failure (`call`, `conn`, `RequestTimeout` undefined).

- [ ] **Step 3: Implement** as above. `RequestTimeout` gets its 10s default in `DefaultConfig` and in `New`'s zero-field loop.

- [ ] **Step 4: Verify**

Run: `go test -race -count=3 ./internal/sdk/`
Expected: `ok` (the end-to-end tests that need MongoDB do not exist yet).

- [ ] **Step 5: Commit** — subject `feat: match SDK requests and replies by req_id`.

---

### Task 3: SDK `Send` and `Pull` with the retry rule

**Files:**
- Create: `internal/sdk/messaging.go`, `internal/sdk/messaging_test.go`

**Interfaces:**
- Consumes: Task 2 (`conn`, `call`, `errConnLost`, `errNoReply`, `ErrClosed`); `NewDeviceID` (for a cmid); `c.pol.w.Retryable`, `c.cfg.Rand`, `c.cfg.Backoff.Max` (run loop only).
- Produces (used by Task 4, plans 3, 4b and the plan 6 loadgen):

```go
// Outgoing is a message to send: exactly one of Conv and ToUID (the server
// checks), a Cmid (empty: Send makes one, 32 hex), and Body.
type Outgoing struct { Conv, ToUID, Cmid string; Body []byte }
// Sent is the server's acknowledgement; Cmid is the one used.
type Sent struct { Conv, Cmid string; Seq, Ts int64 }
// Pulled is one page of a conversation.
type Pulled struct { Msgs []*clientpb.Message; More bool }
// MsgError is a final result code: NOT_MEMBER, TOO_LARGE, BAD_REQUEST or a code this SDK does not know.
type MsgError struct{ Code clientpb.MsgCode }
func (e *MsgError) Error() string // "sdk: " + the code's name

// Send sends m and waits for its SendAck, retrying by the retry rule with the
// same cmid until ctx ends. A dedup hit returns the first seq.
func (c *Client) Send(ctx context.Context, m Outgoing) (Sent, error)
// Pull returns the messages of conv after afterSeq, at most limit, retrying
// like Send.
func (c *Client) Pull(ctx context.Context, conv string, afterSeq int64, limit uint32) (Pulled, error)
```

**The retry loop** (one helper used by both, e.g. `func (c *Client) request(ctx, cmd, msg, decode func(clientconn.Frame) (code clientpb.MsgCode, err error)) error`):
1. `c.conn()`: `ErrClosed` → return it; `nil` → wait (step 4).
2. `call(ctx, RequestTimeout, …)`; `ctx` ended → return `ctx.Err()` wrapped with the last retryable cause (`errors.Is(err, context.DeadlineExceeded)` holds); `errConnLost` / `errNoReply` → wait.
3. A `BUSY` frame → wait `min(retry_after, Backoff.Max)`; a response → `OK` returns; `NOT_OWNER`, `OWNER_MISSING`, `UNAVAILABLE` → wait; any other code → `*MsgError`.
4. Wait: a sample of `Windows.Retryable` taken on the run loop (`c.do`), unless step 3 gave a `retry_after`; the wait ends early only for `ctx` (→ step 2's return) or `Close` (→ `ErrClosed`).

- [ ] **Step 1: Write the failing tests** in `messaging_test.go`, in `synctest` bubbles with the fake gateway (fake time, so 1–3s waits cost nothing). The fake reads with `recvFrame` and records each `SendReq` with its arrival time.
  - `TestSendRetriesRetryableCodesWithTheSameCmid`: the fake answers `OWNER_MISSING`, `NOT_OWNER`, `UNAVAILABLE`, then `OK{conv "s:app:a:b", seq 3, ts 30}` → `Send` returns `Sent{Conv "s:app:a:b", Cmid "m1", Seq 3, Ts 30}`; four `SEND`s, all with `cmid "m1"` and the same body; each gap is in [1s, 3s].
  - `TestSendStopsAtFinalCodes`: for `NOT_MEMBER`, `TOO_LARGE`, `BAD_REQUEST` and code 99 → `errors.As(err, &me)` with that code, and one `SEND` only.
  - `TestSendWaitsTheBusyRetryAfter`: `BUSY{retry_after_ms 5000}` with the request's req_id, then `OK` → the second `SEND` arrives exactly 5s after the first.
  - `TestSendMakesACmidWhenEmpty`: `Cmid ""` → the frames carry one 32-hex cmid, the same in the retry after `UNAVAILABLE`, and `Sent.Cmid` equals it.
  - `TestSendSurvivesAReconnect` (Review Focus 5): connection 1 reads the `SEND` and closes; connection 2 (after the storm wait) answers it `OK` → `Send` returns `OK`; both `SEND`s carry the same cmid.
  - `TestSendWhileOfflineWaitsForTheConnection`: `Send` is called before `Connect`; the first `SEND` arrives on the first connection after `Connect`.
  - `TestSendGivesUpWhenCtxEnds`: always `UNAVAILABLE`, `ctx` 10s → `errors.Is(err, context.DeadlineExceeded)`, and the error text names `UNAVAILABLE`.
  - `TestSendAfterCloseIsErrClosed`: `Close` while `Send` waits to retry → `ErrClosed` at once.
  - `TestPullReturnsAPageAndRetriesUnavailable`: `UNAVAILABLE`, then `PullResp{OK, two messages, more true}` → `Pulled` with both messages and `More`; the fake saw `conv`, `after_seq`, `limit` unchanged in both `PULL`s; `NOT_MEMBER` → `*MsgError`.

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/sdk/ -run 'Send|Pull'`
Expected: build failure (`Send`, `Outgoing`, `MsgError` undefined).

- [ ] **Step 3: Implement** `messaging.go` as above.

- [ ] **Step 4: Verify**

Run: `go test -race -count=3 ./internal/sdk/ && go vet ./internal/sdk/`
Expected: `ok`.

- [ ] **Step 5: Commit** — subject `feat: add Send and Pull to the SDK`.

---

### Task 4: End-to-end over TCP

**Files:**
- Create: `internal/sdk/msg_e2e_test.go`
- Modify: `internal/sdk/e2e_test.go` (`stack` gets `msgAddr`; `gateway` passes `MsgTarget: st.msgAddr`)

**Interfaces:**
- Consumes: Tasks 1–3; plan 2a `msg.New`, `msg.NewServer`, `msg.DefaultConfig`, `msg.DefaultServerConfig`, `msg.NewMetrics`; plan 1 `msgstore.New`, `EnsureIndexes`, `DefaultConfig`; `store.New`; `testmongo.DB`; the SDK test `stack`.
- Produces (test helpers only):

```go
// startMsg runs a msg server on a fresh test database and st.rdb, with
// OwnerTTL 50ms so a deleted sess field is seen at once (the 30s cache would
// hide it), and sets st.msgAddr. Call it before st.gateway. It returns the
// msg registry, for the counters.
func (st *stack) startMsg() *prometheus.Registry
```

Every test in this file calls `testmongo.Require(t)` first: it runs under `make test-mongo-local` and `make test-local`, and skips under `make test`.

- [ ] **Step 1: Write the tests**
  - `TestE2ESendPullAndDedup` (Review Focus 5): clients `a` and `b` online through one gateway; `a.Send({ToUID "b", Cmid "m1", Body "hi"})` → `Conv "s:app:a:b"`, `Seq 1`; the same `Outgoing` again → `Seq 1` and the same `Ts`; `a.Send({Conv: <that conv>, Cmid "m2"})` → `Seq 2`; `b.Pull(conv, 0, 10)` → two messages, `seq` 1 and 2, `from "a"`, `from_dev` = `a.DeviceID()`, `MSG_KIND_USER`, bodies as sent, `More` false; `b.Pull(conv, 1, 10)` → only `seq` 2; a third client `c` → `Pull` gives `*MsgError{NOT_MEMBER}`.
  - `TestE2EOwnerMissingIsReconciledAndResent`: `a` online and has sent once (so `msg` cached its owner); wait 100ms (past `OwnerTTL`); `HDEL sess:{a} app:mobile`; `a.Send({ToUID "b", Cmid "m3"})` with a 15s `ctx` → `OK`, `Seq` 2, within 1–5s of the call (one retryable wait); `st.field("a")` is present again with the same `conn_seq` and `device_id` as before the delete; the `msg` registry shows `goim_msg_sends_total{code="OWNER_MISSING"}` 1; the gateway's `goim_gateway_owner_missing_reconciles_total{result="sent"}` is 1.
  - `TestE2EOwnerMissingThenLogoutLeavesNoField`: a scripted connection (`st.script(addr, "a", "dev-a", 1)`, so nothing resends); `HDEL sess:{a} app:mobile`; it sends `SEND{to_uid "b", cmid "m4"}` and, without waiting, `LOGOUT` → it gets `SEND_ACK{OWNER_MISSING}` and `LOGOUT_RESP`; after 2s `st.field("a")` is absent (whichever comes first at Logic, the Logout's delete is not undone by the chunk: fence (c) end to end).

- [ ] **Step 2: Run them**

Run: `make test-local 2>&1 | grep -E 'internal/sdk|FAIL'` (or, with a running local replica set, `GOIM_MONGO_URI=… go test -race -run E2E ./internal/sdk/`)
Expected: `ok  …/internal/sdk`; with `-v` the three tests run (not skipped). Under `go test ./internal/sdk/` (no `GOIM_MONGO_URI`) they skip.

- [ ] **Step 3: Commit** — subject `test: send, pull and OWNER_MISSING end to end`.

---

### Task 5: Record

**Files:**
- Modify: `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md`, this plan.

- [ ] **Step 1: Run every suite this plan touches**

Run: `make test && make test-local && make test-race-suite && go vet ./...`
Expected: all pass. The race suite shows the SP1 Reconcile and Logout races are unchanged by the shared chunk IDs and the `pass` flag.

- [ ] **Step 2: Roadmap.** Row 2b: the file name in full, status `done (<date>, <last commit>)`.

- [ ] **Step 3: Execution Notes.** Append *Execution Notes* to this plan: the date, the commits, the test runs (with timings of `make test-local`), the final review's result, decisions made while executing, and anything not verified.

- [ ] **Step 4: Commit** — subject `docs: record plan 2b of the messaging core`.

---

## Decisions this plan makes (for the user's review)

The spec and roadmap leave these open; each is used above.

1. **The one-entry chunk reuses SP1's chunk code** (`buildChunk`, `call`, `resolveChunk`), so fence (c), the chunk deadline, `NOT_OWNER` Kicks and the entry metrics behave as for a pass chunk. Only two things differ: the chunk is not reported to the pass controller (`chunkRec.pass`), and no `ReconcileEnd` follows.
2. **Chunk IDs move from the pass controller to one atomic counter on the gateway**, shared by both kinds of chunk, so their IDs never collide in a loop's chunk table.
3. **One one-entry chunk per connection at a time** (`missingQueued` and `inChunk`). A connection already in a pass chunk is `coalesced`: that chunk does the same work. A pass that meets a connection in a one-entry chunk skips it in that chunk, as SP1 does for any connection in a chunk; it stays in the tracked set, so `ReconcileEnd` does not delete it.
4. **At most 16 one-entry chunks in flight per gateway** (`MissingInFlight`, no flag, like the other Reconcile sizes). The spec says "at once"; this bound only matters in a failover burst.
5. **`REFUSED` and a failed RPC are not retried by the gateway**: the client's resend after 1–3s gets `OWNER_MISSING` again and queues the connection again.
6. **The SDK retries every retryable result until the caller's `ctx` ends**, with the retryable-reject window between tries; there is no retry count. `Pull` uses the same rule as `Send`.
7. **SDK request IDs start at 2³¹**, so a reply can never be taken for a Login or Ping reply.
8. **The SDK does not check `Outgoing` itself** (one of `Conv` / `ToUID`, sizes): the server's `BAD_REQUEST` / `TOO_LARGE` is final, so a bad message is not retried.
9. **The end-to-end test sets `msg`'s `OwnerTTL` to 50ms.** With the default 30s, a field deleted within 30s of the sender's last send is not seen; the spec accepts this (a cached check is allowed), so it is a test setting, not a change.

## Not verified here

- `OWNER_MISSING` after a real Redis failover, at scale (many connections at once): plan 6 (Tier 2, Redis failover scenario).
- Logic's load from one-entry chunks in a failover burst: plan 6.
- Loadgen use of `Send` / `Pull`: plan 6 (M11).

## Execution Notes

**2026-12-02**, executed inline (superpowers:executing-plans) on `feat/sp2-2b`, one fresh reviewer over the whole branch at the end.

**Commits:** `93f9e19` (Task 1), `59a549e` (Task 2), `b7997a7` (Task 3), `6d8d032` (Task 4), `28e79a9` (the final review's fix), then this record (Task 5).

**Test runs:**
- `go test -race -count=3 ./internal/gateway/`: `ok` (62s). `go test -race -count=3 ./internal/sdk/`: `ok` (32s) after Tasks 2 and 3.
- The three messaging end-to-end tests pass on the local replica set and skip without `GOIM_MONGO_URI`. With the gateway's `queueMissing` call removed for one run, `TestE2EOwnerMissingIsReconciledAndResent` fails (15s, last try `OWNER_MISSING`), so it proves the trigger.
- Task 5 Step 1: `make test` passes (115s); `make test-local` passes in 104s; `make test-race-suite` passes in 281s; `go vet ./...` is clean. After the fix, `make test-local` passes again.

**Decisions made while executing:**
- The live harness has no start-up pass (the first lease call after boot never triggers one), so the "no `ReconcileEnd`" check expects 0 passes.
- `fakeConn.recvFrame` answers Pings with Pongs and skips them, so the SDK tests need not handle the 150s heartbeat.
- `request` also takes the expected response command. A reply with another command (only a server bug sends one) is a final error, not a retry.
- The end-to-end tests use random uids (`testredis.UID`), as the other end-to-end tests do, because the Tier 2 Redis is shared. The expected conversation ID comes from `msgstore.SingleConv`.
- `TestE2EOwnerMissingThenLogoutLeavesNoField` sends `LOGOUT` just after it reads the `SEND_ACK`, not before it. The gateway closes the connection on `LOGOUT` and drops a later `msg` reply, so a `LOGOUT` sent first would never get the ack and never queue a chunk.

**Final review** (fresh reviewer): 0 critical, 1 important (fixed), 7 minor (deferred).
- Fixed: a `Send` that waited to retry survived `Logout` and `SwitchAccount`, so it could go out as the next account. Now `Logout` and `SwitchAccount` end every waiting `Send` and `Pull` with `ErrLoggedOut` (`TestSendEndsAtLogout`, `TestSendDoesNotCrossSwitchAccount`, both failed first).
- Minor, deferred:
  1. A `Busy` with `retry_after` 0 (or one that cannot be decoded) gives an immediate resend. A server that keeps answering `Busy` 0 makes the SDK loop tightly. A floor (a retryable-window sample) would stop that.
  2. `TestE2EOwnerMissingThenLogoutLeavesNoField` does not check whether the chunk was `sent` or `skipped`, so it may pass on the trivial path. `TestOneEntryChunkHoldsTheLogout` covers the fence.
  3. `TestOwnerMissingQueueIsBounded` has a small order race: connections 2 and 3 are on different loops, so connection 3 could queue first in theory.
  4. `call` cannot honour `ctx` or `RequestTimeout` while it is blocked in `cc.Send`: the connection has no write deadline. This was already true for Pings; large bodies make it more likely.
  5. An offline `Send` checks for a connection every 1–3s instead of waiting for `EventOnline`, so the first message after a reconnect can wait up to 3s.
  6. The give-up error keeps only the text of the last cause, so `errors.As(err, *MsgError)` does not find it.
  7. The one-entry chunk goroutines are not in the gateway's wait group at `Stop`, as for pass chunks. Their call fails and returns.

**Not verified here:** see *Not verified here* above.
