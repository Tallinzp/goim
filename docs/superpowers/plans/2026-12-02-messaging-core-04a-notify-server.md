# Messaging Core Plan 4a — Notify Path on the Server Side — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** After a fan-out, `msg` notifies every online device of every member (same appid, not the sending connection): it reads `sess:{uid}` with pipelined `HGETALL`, groups the targets by gateway epoch, and sends them in batches through a bounded queue per target to a new `Gateway.Notify` RPC; the gateway checks each entry against its connection table and writes a `NOTIFY` frame, inline when the message is small and the connection is not backed up, plain otherwise. The gateway's default `-max-outbound` rises to 262,164 bytes.

**Architecture:** `api/client.proto` gets `CMD_NOTIFY` and `Notify`; `api/internal.proto` gets `Gateway.Notify` with a batch shape that carries each message once. `internal/store` gets `SessOwners` (pipelined `HGETALL`, no lease read). `internal/msg` gets a notifier modelled on Logic's `Kicker` (one gRPC connection, one bounded queue and one batching sender per `gw|epoch`, idle targets retired) and a notify step at the end of `fanOut`. The gateway core serves `Notify` beside `Kick`, applies each loop's entries in one `Execute`, and asks the transport how many bytes are queued (`Link.Buffered`) to strip the inline message above half the cap; the transport reports its cap to the core, so the threshold is derived in one place.

**Tech Stack:** Go, gRPC, protobuf, go-redis v9 (Cluster pipelines split by node), gnet v2, Prometheus client.

**Spec:** `docs/superpowers/specs/2026-11-30-messaging-core-design.md` (*the spec*): *Notify path* (steps 1–3, hybrid delivery, backpressure), *Architecture* (msg → gateway), *Client protocol additions* (`NOTIFY`, outbound cap), *Inherited constraints* 3 and 4, *Failures* (Redis shard down, gateway dies, notify lost), *Observability* (notify queues, drops, inline/plain/stripped, notify latency). Roadmap: `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md`, row 4a and choices M3, M4, M13, M14. Plan 3: `docs/superpowers/plans/2026-12-02-messaging-core-03-uconv-sync.md` (its `fanOut`, decision 9, *Execution Notes*). SP1 Kick client: `internal/logic/kick.go`.

## Global Constraints

- Notify runs **after** the fan-out succeeded (`MarkFanned` returned nil), never before and never after a failed one (spec, Send path step 5). A fan-out that failed is notified by Repair later.
- Notify never holds a fan-out slot and never slows Repair: it runs on its own goroutine, at most **1,024** per pod (`NotifyInflight`); above that the message's notify is skipped and counted (the devices catch up by sync).
- Targets: for each member uid, `HGETALL sess:{uid}` (pipelined; go-redis splits a Cluster pipeline by node), fields `<appid>:<platform>` with exactly the message's appid; each value's `gw|epoch|conn_id`. **No lease read, no Logic call, no offline work** (constraints 2, 3). A uid whose read fails is skipped and counted.
- The sending connection (`Caller.owner`) gets no notify; the sender's other devices do (spec, Notify path).
- Batches per target `gw|epoch`: flushed at **10ms** after their first entry (`NotifyLinger`), **256** entries (`NotifyBatch`) or **65,536** bytes (`NotifyBatchBytes`), whichever comes first. A message travels once per batch.
- Queue per target: bounded (**4,096** entries, `NotifyQueue`); full → drop and count, never block the notify goroutine (spec: as the Kick queue).
- Inline: the encoded `Message{from, from_dev, cmid, kind, ts, body}` (no `seq`) is at most **1,024** bytes (`InlineMax`, flag `-notify-inline-max`); else plain. `InlineMax + 256 ≤ NotifyBatchBytes` is checked at startup.
- Gateway, per entry: same `gw` and `epoch` as this gateway, `conn_id` in its loop's table, `ONLINE`, not closing, logged in as `uid`. Anything else is counted and skipped.
- Strip: the gateway sends a plain `NOTIFY` when the connection's queued outbound bytes are **above** half the transport's `MaxOutbound` (131,082 at the default). At or below: inline. The threshold has no setting of its own: the transport reports its cap (`Gateway.SetMaxOutbound`).
- `-max-outbound` default **262,164** = 4 × (6 + 65,535). A frame that would pass it still closes the connection as `slow_consumer` (constraint 4, unchanged).
- New client command: `CMD_NOTIFY = 20`, server only, `req_id` 0.
- Layer rule unchanged: the gateway imports neither Redis nor MongoDB packages.
- Commits: STE style (imperative subject ~60 chars, short sentences, refs on their own line), ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

The inputs most likely to bite a user that the spec implies but does not spell out. Each one has a test in the task named.

1. **The user is also logged in to another appid, and on a second platform of the same appid.** Expected: only the same appid's devices get a `NOTIFY`; the sender's second device gets one; the sending connection gets none. → Task 4, `TestNotifyTargetsSameAppIDExceptTheSender`.
2. **One gateway is dead (a black hole) while others are healthy.** Expected: the healthy gateways' notifies arrive at once; the dead one's queue fills and drops; no notify goroutine waits on it. → Task 3, `TestDeadGatewayDoesNotStallOthers`.
3. **A notify for a connection that is gone, of an old epoch, or now logged in differently** (closed, AUTH_PENDING, other uid, gateway restarted). Expected: no frame, counted, nothing else changes. → Task 2, `TestNotifySkipsUnknownOrMismatched`.
4. **A slow reader in a busy conversation.** Expected: above half the cap it gets plain `NOTIFY` frames and stays connected; at exactly half it still gets inline ones. → Task 2, `TestNotifyStripsAboveHalfTheCap`.
5. **A message right at the inline limit** (1,024 encoded bytes, then 1,025). Expected: the first is inline, the second plain. → Task 4, `TestInlineLimit`.

---

## File Structure

| File | Task | Responsibility |
|---|---|---|
| `api/client.proto`, `api/internal.proto` (+ generated `api/clientpb`, `api/internalpb`) | 1 | `CMD_NOTIFY`, `Notify`; `Gateway.Notify`, `NotifyRequest`, `NotifyMsg`, `NotifyEntry`, `NotifyReply` |
| `internal/store/owner.go`, `owner_test.go` | 1 | `SessOwners` |
| `internal/gateway/notify.go`, `notify_test.go` | 2 | the `Notify` RPC, per-entry checks, `NOTIFY` frames, strip |
| `internal/gateway/conn.go`, `gateway.go`, `metrics.go`, `harness_test.go`, `tcp/conn.go`, `tcp/transport.go`, `cmd/gateway/main_test.go` | 2 | `Link.Buffered`, `SetMaxOutbound`, metrics, the 262,164 default |
| `internal/msg/notify.go`, `notify_test.go`, `notifygw_test.go` | 3 | the notifier: targets, queues, batching, dial, idle retire, close; fake gateway for tests |
| `internal/msg/service.go`, `fanout.go`, `server.go`, `metrics.go`, `owner.go`, `helpers_test.go`, `notifypath_test.go`, `cmd/msg/main.go`, `main_test.go` | 3, 4 | config, wiring, the notify step, flags, stop order |
| `internal/sdk/msg_e2e_test.go` | 4, 5 | `startMsg` dials the stack's gateways; one wire test |
| roadmap, this plan | 5 | record |

---

### Task 1: Protocol and the session read

**Files:**
- Modify: `api/client.proto`, `api/internal.proto`, generated `api/clientpb/*.pb.go`, `api/internalpb/*.pb.go` (`make proto`)
- Modify: `internal/store/owner.go`, `internal/store/owner_test.go`

**Interfaces:**
- Consumes: `clientpb.Message` (plan 2a), `pb.GatewayRef`, `session.ValidUID`, `sessKey`.
- Produces:

```proto
// client.proto
CMD_NOTIFY = 20; // server: Notify, req_id 0

// Notify tells a device that conv has a message at seq (spec: Notify path).
// msg is set only when the message travels inline; then msg.seq == seq.
message Notify {
  string conv = 1;
  int64 seq = 2;
  Message msg = 3;
}

// internal.proto, service Gateway (beside Kick)
// Notify writes one NOTIFY frame per entry whose connection is still this
// gateway's, ONLINE and logged in as uid; the rest are counted and skipped.
// It returns once the entries are handed to their loops.
rpc Notify(NotifyRequest) returns (NotifyReply);

message NotifyMsg {
  string conv = 1;
  int64 seq = 2;
  int64 ts = 3;                    // the message's ts (ms); 0: unknown (no latency observed)
  goim.client.v1.Message msg = 4;  // inline only
}
message NotifyEntry {
  fixed64 conn_id = 1;
  string uid = 2;
  uint32 msg = 3;                  // index into NotifyRequest.msgs
}
message NotifyRequest {
  GatewayRef gw = 1;
  repeated NotifyMsg msgs = 2;     // each message once per batch
  repeated NotifyEntry entries = 3;
}
message NotifyReply {}
```

```go
// internal/store/owner.go
// SessOwners reads sess:{uid} of every uid with HGETALL in one pipeline
// (no lease read: messaging spec, Notify path 1) and returns, per uid, the
// values of the fields "<appid>:<platform>" whose appid is exactly appid.
// A uid whose read failed, or that is not a valid uid, has nil owners and
// counts in failed.
func (s *Store) SessOwners(ctx context.Context, appid string, uids []string) (owners [][]string, failed int)
```

Also change the comment on `clientpb.Message` ("NOTIFY reuses it (plan 4a)") to say `Notify.msg` carries it.

- [ ] **Step 1: Write the failing test** in `owner_test.go`:

```go
func TestSessOwners(t *testing.T)
// u1: fields app:mobile = v1, app:pc = v2, app2:mobile = v3, app.x:web = v4; u2: no key; "a:b" (invalid uid).
// SessOwners(ctx, "app", [u1, u2, "a:b"]) → owners[0] sorted == [v1, v2]; owners[1] empty; owners[2] nil; failed 1.
// SessOwners(ctx, "app2", [u1]) → [v3]. An empty uids → empty, failed 0.
// After rdb.Close(): SessOwners(ctx, "app", [u1, u2]) → failed 2.
```

- [ ] **Step 2: Run it to see it fail**

Run: `go test ./internal/store/ -run TestSessOwners`
Expected: build failure — `SessOwners` undefined.

- [ ] **Step 3: Implement** the protos, run `make proto`, and `SessOwners` with `s.rdb.Pipelined` (one `HGetAll` per valid uid; per-command errors are read from each `MapStringStringCmd`; `redis.Nil` is an empty map). The field filter uses `strings.Cut(field, ":")` and compares the appid part for equality, so `app` never matches `app2` or `app.x`.

- [ ] **Step 4: Run**

Run: `go build ./... && go test ./internal/store/ ./api/...` and `make test-redis-local` for the store package on a real Redis.
Expected: PASS; the gateway still builds (`UnimplementedGatewayServer` covers `Notify`).

- [ ] **Step 5: Commit** — subject `feat: add the NOTIFY frame, Gateway.Notify and SessOwners`.

---

### Task 2: The gateway — `Notify` RPC, checks, `NOTIFY` frame, strip, outbound cap

**Files:**
- Create: `internal/gateway/notify.go`, `internal/gateway/notify_test.go`
- Modify: `internal/gateway/conn.go` (`Link.Buffered`), `gateway.go` (`SetMaxOutbound`, `NotifyStripAbove`), `metrics.go`, `kick.go` (comment: `kickServer` serves the whole `Gateway` service), `harness_test.go` (`fakeLink.buffered`), `internal/gateway/tcp/conn.go`, `tcp/transport.go` (`New` reports the cap), `tcp/transport_test.go`, `cmd/gateway/main_test.go`

**Interfaces:**
- Consumes: Task 1 protos; `kickServer`, `g.loops.byWorker`, `loopState.conns`, `g.cfg.GatewayID`, `g.cfg.Epoch`, the test helpers `newLive`, `kickClient`, `loginLive`, `waitFor`, `onLoop`, `fakeLink.last`.
- Produces:

```go
// conn.go — Link grows:
// Buffered returns the bytes queued for the client and not yet written to
// the socket (0 once closed).
Buffered() int

// gateway.go
// SetMaxOutbound is called by the transport before Start with its cap; the
// core strips inline notifies above n/2. Never called (core tests): 0, so a
// link with nothing buffered gets inline frames.
func (g *Gateway) SetMaxOutbound(n int)
func (g *Gateway) NotifyStripAbove() int // n/2, for tests

// notify.go
func (k kickServer) Notify(ctx context.Context, req *pb.NotifyRequest) (*pb.NotifyReply, error)
// notifyOnLoop applies one loop's entries; each item holds its message's
// encoded plain body and, when inline, its inline body.
func (g *Gateway) notifyOnLoop(ls *loopState, items []notifyItem)

// metrics.go, added
Notifies    *prometheus.CounterVec // goim_gateway_notifies_total{result}: inline | plain | stripped | unknown | ignored | bad
NotifyDelay prometheus.Histogram   // goim_gateway_notify_delay_seconds: frame write − NotifyMsg.ts (ts > 0 only,
                                   // a negative delay is observed as 0), buckets ExponentialBuckets(0.001, 2, 14)
```

Rules the tests pin:
- Another `gw` or `epoch`: every entry counts `ignored`, no frame. An entry whose `msg` index is out of range: `bad`.
- `Notify` encodes each `NotifyMsg` once on the RPC goroutine (a plain body always; an inline body when `msg` is set), groups the entries by `conn_id >> 48`, and runs one `Execute` per loop. An unknown worker or a failed `Execute` counts its entries `unknown`. The RPC returns without waiting for the loops.
- On the loop, per entry: `c == nil`, `c.closing`, `c.state != stateOnline` or `c.uid != uid` → `unknown`. Else: inline body and `c.link.Buffered() <= g.NotifyStripAbove()` → inline frame, `inline`; inline body and above → plain frame, `stripped`; no inline body → plain frame, `plain`. `c.link.Send(CMD_NOTIFY, 0, body)`; observe `NotifyDelay` when `ts > 0`, as `max(now − ts, 0)`.
- `tcp.conn.Buffered` returns `c.gc.OutboundBuffered()`, 0 when `c.gc` is nil.
- `tcp.DefaultConfig`'s `MaxOutbound` becomes `4 * (wire.HeaderLen + wire.MaxLength)`; its comment cites the messaging spec (two 32KB responses plus inline notifies and acks) instead of choice #46. `Validate`'s floor (one frame) stays.
- `tcp.New` calls `g.SetMaxOutbound(cfg.MaxOutbound)`, so every harness that builds a transport (`cmd/gateway`, the SDK stack, loadgen, the tcp tests) derives the threshold from the cap it actually uses; nothing else sets it.
- Picked-up minors: the `MsgBusy` help text says "SEND, PULL, SYNC and READ" (plan 3 minor 5); `MsgRequests`' comment lists `sync | read`; the gateway's `rpc_seconds` help text says "Gateway → Logic and msg" (plan 2a minor 5).

- [ ] **Step 1: Write the failing tests** in `notify_test.go` (live harness, gateway `gw-1`, epoch `0xE1`):

```go
func notify(t *testing.T, kc pb.GatewayClient, gw string, epoch uint64, msgs []*pb.NotifyMsg, entries []*pb.NotifyEntry)

func TestNotifyInlineAndPlainFrames(t *testing.T)
// u1, u2 online. msgs [ {conv c, seq 5, ts now, msg {seq 5, from "u9", body "hi"}}, {conv c, seq 6} ];
// entries [u1→0, u2→1] → u1: one CMD_NOTIFY, req_id 0, {conv c, seq 5, msg.body "hi", msg.seq 5};
// u2: {conv c, seq 6, msg nil}. notifies_total{inline} 1, {plain} 1; notify_delay_seconds count 1.
// A third msg with ts 10s in the future → observed as 0: the histogram's count grows by 1, its sum by 0.
func TestNotifySkipsUnknownOrMismatched(t *testing.T)
// entries: u1's conn_id with uid "other"; an unknown conn_id; a conn closed by the client; an AUTH_PENDING conn
// → no NOTIFY anywhere, notifies_total{unknown} 4. Epoch 0xE2 for u1 → {ignored} 1. Index 3 of 1 msg → {bad} 1.
func TestNotifyStripsAboveHalfTheCap(t *testing.T)
// g.SetMaxOutbound(2000) before Start. u1's fakeLink buffered 1000 → inline frame; buffered 1001 → plain (msg nil),
// notifies_total{stripped} 1; the link is not closed.
func TestNotifyManyEntriesOneConnKeepOrder(t *testing.T)
// 50 entries for u1, seq 1..50 (one NotifyMsg each) in one request → 50 NOTIFY frames in seq order.

// tcp/transport_test.go
func TestNewReportsTheOutboundCap(t *testing.T) // DefaultConfig → g.NotifyStripAbove() == 131082; MaxOutbound 70000 → 35000

// cmd/gateway/main_test.go — TestDefaultFlagsAreValid changes: tc.MaxOutbound == 262164 (was one frame).
```

`fakeLink` gets `buffered int` under its mutex and a `setBuffered(n int)`; `Buffered()` returns it.

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/gateway/... ./cmd/gateway/`
Expected: build failure — `SetMaxOutbound`, `Buffered`, `Notifies` undefined.

- [ ] **Step 3: Implement** the Interfaces block and the rules. `notifyItem` is `{connID uint64; uid string; inline, plain []byte; ts int64}`; the same byte slices are shared by every entry of one message (`Link.Send` does not keep them: `tcp` seals a copy, `fakeLink` copies).

- [ ] **Step 4: Run**

Run: `make test` and `go vet ./...`
Expected: PASS; `internal/gateway/tcp`'s slow-consumer test still passes (it sets its cap explicitly); the gateway layer test passes.

- [ ] **Step 5: Commit** — subject `feat: serve Gateway.Notify and raise the outbound cap`.

---

### Task 3: The notifier in `msg` — queues, batching, dial

**Files:**
- Create: `internal/msg/notify.go`, `internal/msg/notify_test.go`, `internal/msg/notifygw_test.go` (the fake gateway)
- Modify: `internal/msg/service.go` (`Config`, `DefaultConfig`, `Validate`), `internal/msg/metrics.go`

**Interfaces:**
- Consumes: Task 1 protos; `pb.GatewayClient`.
- Produces:

```go
// service.go — Config grows:
InlineMax        int           // 1024 (-notify-inline-max)
NotifyReadTimeout time.Duration // the sess reads of one message's notify (1s)
NotifyQueue      int           // entries per target (4096)
NotifyLinger     time.Duration // 10ms
NotifyBatch      int           // entries (256)
NotifyBatchBytes int           // 65,536
NotifyTimeout    time.Duration // one Notify RPC (1s, -notify-timeout)
NotifyIdle       time.Duration // a target with no work this long is dropped (1m)
NotifyInflight   int           // notify steps running at once per pod (1024); Task 4 uses it

// notify.go
// DialFunc opens a client connection to a gateway pod by name; it must not
// block (grpc.NewClient connects lazily).
type DialFunc func(gw string) (*grpc.ClientConn, error)
// PodDNSDial dials "dns:///" + fmt.Sprintf(addrFormat, gw), insecure, as Logic's Kick.
func PodDNSDial(addrFormat string) DialFunc

type notifyRef struct { gw string; epoch uint64 }
// notifyMsg is one message as every entry of it shares it; size is an upper
// bound of its encoded NotifyMsg plus 8 bytes of framing.
type notifyMsg struct { pb *pb.NotifyMsg; size int }
type notifyEntry struct { connID uint64; uid string; m *notifyMsg }

func newNotifier(cfg Config, m *Metrics, dial DialFunc) *notifier
// enqueue never blocks: a full queue, a failed dial or a closed notifier drops.
func (n *notifier) enqueue(ref notifyRef, e notifyEntry)
// close stops every sender (an RPC in flight is cancelled) and closes every
// connection; queued entries are dropped. Later enqueues drop.
func (n *notifier) close()
func (n *notifier) targetCount() int // tests

// metrics.go, added
NotifyEntries      *prometheus.CounterVec // goim_msg_notify_entries_total{result}: queued | dropped | sent | failed
NotifyBatches      *prometheus.CounterVec // goim_msg_notify_batches_total{result}: ok | error
NotifyBatchEntries prometheus.Histogram   // goim_msg_notify_batch_entries (1,2,5,10,20,50,100,256)
NotifyQueueDepth   *prometheus.GaugeVec   // goim_msg_notify_queue_depth{target="gw:epoch"}, deleted on retire
```

Structure (as `logic.Kicker`): `targets map[notifyRef]*notifyTarget` under a mutex; a target holds its own `*grpc.ClientConn` (one per epoch, so a restarted pod gets a fresh dial), its `chan notifyEntry` of `NotifyQueue`, and **one** sender goroutine. The sender's loop, the one algorithm the tests do not fully fix:

```
first = the carried entry if one is held (no wait); else wait for an entry
    (or NotifyIdle: retire only if the queue is empty AND no entry is carried; or close)
batch = [first]: the first entry is always admitted, whatever its size
start a NotifyLinger timer
until len == NotifyBatch: take the next entry or stop at the timer;
    an entry whose bytes would take the batch past NotifyBatchBytes is held as the carried entry, and the batch stops
send one NotifyRequest{gw, msgs (each *notifyMsg once, by first use), entries (index into msgs)} with NotifyTimeout
ok → batches{ok}, entries{sent} += n; error → batches{error}, entries{failed} += n, log once per distinct error per target (as Kicker, at most 8)
```

So every entry taken from the queue ends as `sent` or `failed`, and `queued = sent + failed + dropped` once the queues are empty; at `close`, the carried and queued entries count `dropped`.

Batch bytes count each entry as `8 + len(uid) + 8` and each message the first time as its `size`; this is an upper bound, so an encoded request stays under `NotifyBatchBytes` plus the `gw` field. Retire: as `Kicker.retire` (re-check the queue under the mutex, delete the target and its gauge, close the connection).

- [ ] **Step 1: Write the fake gateway** in `notifygw_test.go`: `fakeGateway` (a `pb.GatewayServer` recording every `NotifyRequest`, with an optional `block chan struct{}`), `startGateway(t, *fakeGateway) string`, `blackhole(t) string` (accepts and never answers, as in `internal/logic/kick_test.go`), and `staticDial(map[string]string) (DialFunc, *atomic.Int64 /* dials */)`.

- [ ] **Step 2: Write the failing tests** in `notify_test.go`:

```go
// Timing (2-core box, -race): the split tests set NotifyLinger 2s, so only the count or byte cap cuts a
// batch while the test enqueues; tails arrive after the linger. No test asserts a wall time below 100ms.
func TestNotifyBatchesBy256(t *testing.T)
// Linger 2s. 600 entries to one target, enqueued at once → requests of 256, 256 at once, then 88 within 5s,
// in enqueue order; notify_batches_total{ok} 3, notify_entries_total{sent} 600, {queued} 600.
func TestNotifyBatchByteCap(t *testing.T)
// Linger 2s. 100 entries, each its own message with a 1,000-byte inline body → every request's
// proto.Size ≤ 65,536 + 64, more than one request, all 100 entries arrive once within 5s.
func TestNotifyCarriedEntryIsSent(t *testing.T)
// NotifyBatchBytes 4,096, InlineMax 2,048, Linger 50ms, NotifyIdle 100ms: enqueue 2 entries of ~2,500 bytes
// each, then nothing → both arrive (two requests) within 2s; entries{sent} 2; the target retires only after.
// One entry of 4,000 bytes alone → sent (the first entry is always admitted).
func TestNotifyMessageOncePerBatch(t *testing.T)
// Linger 2s. 3 entries sharing one *notifyMsg → one request within 5s, len(Msgs) 1, every entry's Msg index 0.
func TestNotifyLinger(t *testing.T)
// NotifyLinger 500ms: enqueue one, 20ms later another → one request with both, within 2s.
func TestNotifyQueueFullDrops(t *testing.T)
// NotifyQueue 4, the gateway blocks: enqueue until entries{dropped} ≥ 1; queue_depth{target} 4;
// release → every queued (not dropped) entry arrives.
func TestDeadGatewayDoesNotStallOthers(t *testing.T)
// target A → blackhole, B → fake; NotifyTimeout 300ms. Enqueue 10 to A, then 1 to B → B gets it within 1s
// (before A's first timeout could matter); within 3s batches{error} ≥ 1 and entries{failed} ≥ 1;
// every enqueue call returns within 100ms.
func TestIdleTargetIsRemoved(t *testing.T)
// NotifyIdle 50ms: after a delivery, targetCount() → 0 within 1s and the queue_depth series is gone;
// the next enqueue dials again (dials 2) and is delivered.
func TestNewEpochGetsItsOwnConnection(t *testing.T)
// refs {gw-a, 1} and {gw-a, 2} → two targets, two dials.
func TestNotifierCloseStops(t *testing.T)
// the gateway blocks with a batch in flight: close() returns within 1s; enqueue after close → entries{dropped}.
func TestPodDNSDial(t *testing.T) // PodDNSDial("%s.gw.svc:9100")("gw-0") → cc.Target() == "dns:///gw-0.gw.svc:9100"
```

- [ ] **Step 3: Run them to see them fail**

Run: `go test ./internal/msg/ -run 'Notify|DeadGateway|IdleTarget|NewEpoch|PodDNS'`
Expected: build failure — `newNotifier`, `notifyEntry`, `PodDNSDial` undefined.

- [ ] **Step 4: Implement** the Interfaces block. `DefaultConfig` sets the new values; `Validate` requires each positive and `InlineMax + 256 ≤ NotifyBatchBytes` (an inline message and its entry always fit one batch).

- [ ] **Step 5: Run** `go test -race -count=3 ./internal/msg/ -run 'Notify|DeadGateway|IdleTarget|NewEpoch|PodDNS'`, then `make test`.
Expected: PASS, no race, no goroutine left after `close` (the tests' cleanup calls `close`).

- [ ] **Step 6: Commit** — subject `feat: add the batching notify client to msg`.

---

### Task 4: The notify step — targets, inline or plain, wiring, flags

**Files:**
- Create: `internal/msg/notifypath_test.go`
- Modify: `internal/msg/owner.go` (`Owners` grows `SessOwners`), `fanout.go` (`notice`, `startFanOut`, `fanOut`, `repairOnce`, `startNotify`, `notify`, `stopFanOuts`, `stopNotifies`), `service.go` (`New`, `send`), `server.go` (`Stop`), `metrics.go`, `helpers_test.go` (`errOwners`, `newRig` takes a dial), `cmd/msg/main.go`, `cmd/msg/main_test.go`, `internal/sdk/msg_e2e_test.go` (`startMsg` passes a dial)

**Interfaces:**
- Consumes: Task 1 `SessOwners`; Task 3 `notifier`, `DialFunc`, `PodDNSDial`, `notifyMsg`; plan 3 `fanOut`, `startFanOut`, `repairOnce`, `membersAt`; `session.Decode`, `session.Owner`.
- Produces:

```go
// owner.go
type Owners interface {
	SlotOwner(ctx context.Context, uid, appid string, p session.Platform) (string, bool, error)
	SessOwners(ctx context.Context, appid string, uids []string) ([][]string, int)
}

// service.go
// New returns a Service; cfg must be valid. dial nil turns the notify step
// off (msg tests that have no gateway).
func New(cfg Config, owners Owners, msgs Messages, m *Metrics, dial DialFunc) *Service

// fanout.go
// notice is what the notify step needs beyond (appid, conv, seq).
type notice struct {
	msg     *clientpb.Message // the stored message for inline; nil: plain (dedup redo, Repair)
	ts      int64             // the message's ts; 0 in Repair
	exclude string            // the sending connection's gw|epoch|conn_id; "" in Repair
}
func (s *Service) startFanOut(appid, conv string, seq, mver int64, n notice)
// fanOut stays index-only (FanOutSeconds measures only it) and returns the
// member uids it wrote, for the notify.
func (s *Service) fanOut(ctx context.Context, appid, conv string, seq, mver int64) ([]string, error)
// startNotify runs notify on a new goroutine behind notifySem
// (NotifyInflight); full or stopping → notify_msgs_total{skipped}, return.
func (s *Service) startNotify(appid, conv string, seq int64, uids []string, n notice)
// notify reads the members' sessions and queues one entry per online device.
func (s *Service) notify(appid, conv string, seq int64, uids []string, n notice)
// stopFanOuts sets stopping and waits for the running fan-outs (Server.Stop).
// stopping and every fanWG.Add / notifyWG.Add happen under stopMu;
// stopFanOuts releases stopMu before it waits. WaitFanOuts stays for tests.
func (s *Service) stopFanOuts()
// stopNotifies waits for the running notify steps, then closes the notifier.
func (s *Service) stopNotifies()

// metrics.go, added
NotifySeconds    prometheus.Histogram // goim_msg_notify_seconds: sess reads + enqueue, per message
NotifyMsgs       *prometheus.CounterVec // goim_msg_notify_msgs_total{result}: inline | plain | skipped
NotifySessErrors prometheus.Counter   // goim_msg_notify_sess_errors_total: uids whose HGETALL failed

// cmd/msg flags: -gateway-addr-format ("%s.gateway.im.svc.cluster.local:9100", must contain %s),
//                -notify-inline-max (1024, > 0), -notify-timeout (1s, > 0)
```

Rules the tests pin:
- `send` builds the notice: a new message → `msg = {From: uid, FromDev: device_id, Cmid, Kind: USER, Ts: res.TS, Body}`, `ts = res.TS`, `exclude = Caller.owner`; a dedup hit whose fan-out is unfinished → `msg = nil` (the request's body may differ from the stored one), `ts = 0` (the stored `ts` is old: it must not enter the latency histogram), same `exclude`. Repair → `notice{}`.
- The fan-out goroutine runs `fanOut`; when it returned nil, the goroutine **releases its `FanoutInflight` token first**, then calls `startNotify`. `repairOnce` calls `startNotify` after each successful `fanOut` and goes on at once. A notify problem never changes the fan-out's result.
- `notify` uses its own `NotifyReadTimeout` context, built from `context.Background()`. It never blocks on a queue (a full queue drops).
- Inline when `msg != nil` and `proto.Size(msg)` (with `seq` unset) ≤ `InlineMax`; the `NotifyMsg` then carries a copy of `msg` with `Seq = seq`. `NotifyMsgs{inline|plain}` counts once per message.
- Each owner value is decoded with `session.Decode`; a value that does not decode is skipped. `session.Owner(gw, epoch, conn_id) == exclude` is skipped. The rest are grouped by `notifyRef{gw, epoch}` and enqueued.
- `Server.Stop`: gRPC stop → `stopFanOuts` → admin shutdown → `s.wg.Wait()` (Repair has ended) → `stopNotifies` (at most `NotifyReadTimeout`). This picks up plan 3 minor 2: with the flag and the `Add` under one mutex, no `Add` can run after a wait begins.
- `startMsg` in `internal/sdk/msg_e2e_test.go` passes a dial that looks the gateway up in `st.kicks` at dial time (as `newStack`'s Logic dial; extract it as `st.dialGateway`), so every messaging end-to-end test now runs the notify path. The SDK ignores `NOTIFY` until plan 4b (its attempt loop drops unknown commands).

- [ ] **Step 1: Write the failing tests** in `notifypath_test.go` (miniredis by default; fake gateways from Task 3; `ownAs(t, rdb, uid, appid string, p session.Platform, gw string, epoch, conn uint64)` writes one session field):

```go
func TestNotifyTargetsSameAppIDExceptTheSender(t *testing.T)
// a = caller on gw-1/7 (own). a also on app:pc at gw-1/7 conn 900; on app2:mobile at gw-1/7 conn 901; b on app:mobile at gw-2/3 conn 5.
// fake msgs. Send a→b → gw-1 gets exactly one entry {900, a}; gw-2 one {5, b}; a's sending conn and 901 none.
// Both entries' NotifyMsg: conv, seq, ts = ack.Ts, msg {seq, from a, from_dev, cmid, kind USER, ts, body "hi"}.
func TestInlineLimit(t *testing.T)
// body length chosen so proto.Size(Message without seq) == 1024 → msg set; one byte more → msg nil.
// notify_msgs_total{inline} 1, {plain} 1.
func TestSlowSessReadsDoNotHoldFanOuts(t *testing.T)
// FanoutInflight 1; an Owners whose SessOwners blocks 2s. Two sends one after the other (the second after the
// first's MarkFanned) → fanouts_total{ok} 2, {skipped} 0. repairOnce (fake ClaimUnfanned of 3 messages)
// returns within 1s.
func TestNotifyInflightIsBounded(t *testing.T)
// NotifyInflight 1, SessOwners blocks: two sends → notify_msgs_total{skipped} 1; both fan-outs ok.
func TestNoNotifyBeforeOrWithoutAFanOut(t *testing.T)
// fake FanOut fails → no Notify request within 300ms and no SessOwners call (a counting Owners);
// fake FanOut succeeds → when the fake gateway's handler runs, fakeMsgs.marked already holds "conv/seq".
func TestDedupRedoNotifiesPlain(t *testing.T)
// fake Send {Dup: true, Fanned: false} → b's entry arrives with msg nil and ts 0; the sending conn excluded.
func TestSessReadFailureSkipsOnlyThatUser(t *testing.T)
// Owners wrapper returns nil owners and failed 1 for b, real owners for c (a group-like member list from fake Members):
// c is notified; notify_sess_errors_total 1.
func TestNotifyOffWithoutDial(t *testing.T)
// New(..., nil): a send fans out, no SessOwners call, no panic.
func TestStopFanOutsSkipsLaterStarts(t *testing.T)
// 8 goroutines call startFanOut in a loop while stopFanOuts runs → no panic, -race clean; every start after
// stopFanOuts returned counts skipped and FanOut is not called for it; startNotify after it counts skipped.
func TestRepairNotifiesPlain(t *testing.T) // real store
// store.Send with its now 11s back; b owns app:mobile on gw-2; repairOnce → gw-2 gets {conv, seq, msg nil, ts 0};
// the sender's own connection IS notified (Repair has no exclude).
func TestSendNotifiesAfterTheIndex(t *testing.T) // real store
// rig.send a→b; the fake gateway's handler reads b's uconv entry when the request arrives: Last == seq.

// cmd/msg/main_test.go
func TestParseFlagsNotify(t *testing.T)
// defaults: gateway addr format "%s.gateway.im.svc.cluster.local:9100", InlineMax 1024, NotifyTimeout 1s;
// -notify-inline-max 0, -notify-inline-max 65281 (> 65,536 − 256), -notify-timeout 0,
// -gateway-addr-format "x:9100" (no %s) → errors naming the flag.
```

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/msg/ ./cmd/msg/`
Expected: build failure — `notice`, `startNotify`, `stopFanOuts`, `SessOwners` on `Owners`, the new `New` signature.

- [ ] **Step 3: Implement** the Interfaces block and the rules. `cmd/msg` builds `msg.PodDNSDial(o.gatewayAddrFormat)` and passes it to `msg.New`. Every existing `newRig` caller passes nil (notify off); the new tests pass a `staticDial`.

- [ ] **Step 4: Run** `make test`, `make test-local`, then `go test -race -count=3 ./internal/msg/` with both URIs.
Expected: PASS, no race; plan 2b's and plan 3's end-to-end tests pass with the notify path on.

- [ ] **Step 5: Commit** — subject `feat: notify online devices after the fan-out`.

---

### Task 5: Over the wire, and record

**Files:**
- Modify: `internal/sdk/msg_e2e_test.go`
- Modify: `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md` (row 4a: file name, status `done (<date>, <commit>)`), this plan

**Interfaces:**
- Consumes: plan 2b `stack`, `startMsg`, `onlineAs`, `counter`; SP1 `st.script` (a scripted client over TCP and Noise that returns `*clientconn.Conn`); Tasks 1–4.

- [ ] **Step 1: Write the test** (skips without both URIs, as the other messaging end-to-end tests):

```go
func TestE2ENotifyReachesAScriptedClient(t *testing.T)
// startMsg(nil); g := st.gateway(nil); A = onlineAs(ua, g) (SDK); B = st.script(g.addr, ub, "dev-b", 1).
// A sends "hi" to ub → within 3s B receives a CMD_NOTIFY frame, req_id 0, body Notify{conv, seq 1,
// msg {seq 1, from ua, from_dev A.DeviceID(), kind USER, body "hi"}}; g's goim_gateway_notifies_total{inline} 1.
```

It proves the wiring that unit tests fake: `msg` dials the gateway by name, the gateway's RPC server, the loop, the frame through Noise. The SDK's handling of `NOTIFY` and the slow-reader test over TCP are plan 4b's.

- [ ] **Step 2: Run** `make test-local` (both servers) and `go test ./internal/sdk/` (skips).
Expected: PASS. Then make `fanOut` skip `notify` for one run: the test fails (no frame within 3s); restore it.

- [ ] **Step 3: Full runs.** `make test`, `make test-local`, `make test-race-suite`, `go vet ./...`. Expected: all pass; note the timings.
- [ ] **Step 4: Final review** by one fresh reviewer over the whole branch; fix critical and important findings (each with a test that failed first); list minors.
- [ ] **Step 5: Execution Notes.** Append them to this plan: the date, the commits, the test runs with timings, the review's result, decisions made while executing, and anything not verified. Update the roadmap row.
- [ ] **Step 6: Commit** — subjects `test: a NOTIFY frame end to end over TCP`, then `docs: record plan 4a of the messaging core`.

---

## What plan 4b gets from this plan

- `CMD_NOTIFY` and `clientpb.Notify{conv, seq, msg}` with `msg.seq == seq` when inline (Task 1). The SDK's attempt loop must route `CMD_NOTIFY` to the client (today it drops unknown commands).
- `msg` in the SDK test stack notifies the stack's gateways (`startMsg`, Task 4), so 4b's end-to-end tests need no new wiring.
- The strip threshold follows the transport's `MaxOutbound` (`tcp.New` reports it). To make a slow reader strip at a small queue, 4b lowers `tcp.Config.MaxOutbound` in its stack (for example by letting `st.gateway` take a `*tcp.Config` modifier); the threshold moves with it and cannot drift. 4b's slow-reader test is also the over-TCP proof of `tcp.conn.Buffered`.
- Gateway counters `goim_gateway_notifies_total{inline|plain|stripped|unknown}` to assert on.
- Notify latency (`notify_delay_seconds`) is observed only for live sends: dedup redos and Repair carry `ts` 0.
- Plan 3's `Config.NoAutoSync` is untouched: 4b's "sync on an unknown conversation" works for clients that sync (the default).

## What plan 6 gets from this plan

- Plan 6 adds a gateway address file flag to `msg` (as Logic's `-kick-addr-file`), for `stack.sh` and `make deploy`, where pod DNS does not exist. This plan gives `msg` only `-gateway-addr-format`.
- Plan 6 restricts ingress to the gateway's internal gRPC port 9100 to `logic` and `msg` pods in `deploy/k8s` (the netpol, with a manifest test). `Gateway.Notify` carries inline message content, so any other pod that reaches 9100 could forge a delivered message (final review I2).

## Earlier deferred minors

- Picked up: plan 3 minor 2 (`Server.Stop` and `fanWG`, Task 4), plan 3 minor 5 (`MsgBusy` help text, Task 2), plan 2a minor 5 (gateway `rpc_seconds` help text, Task 2), plan 2a minor 2 (two full `PULL_RESP` frames vs the 65,541-byte cap: the cap is now 262,164, Task 2).
- Stay deferred: plan 3 minors 1 and 6 (SDK, plan 4b may take them with its SDK changes), 3 (Repair store calls without a deadline) and 4 (Repair's fan-out deadline equals `RepairClaim`; the notify step does not change it: Repair hands each notify to its own goroutine and goes on); plan 2b minors 1–7 (SDK and tests); plan 2a minor 4 (owner cache sweep, a Tier 2 question).

---

## Decisions this plan makes (for the user's review)

The spec and roadmap leave these open; each is used above.

1. **Batch shape: messages once, entries by index.** `NotifyRequest{gw, msgs[], entries[]}` with `NotifyEntry{conn_id, uid, msg index}`. The spec says entries `{conn_id, uid, conv, seq}` and the message once per batch; putting `conv`, `seq` and `ts` in `NotifyMsg` sends them once too, and the spec leaves the message shapes to the builder.
2. **`NotifyMsg.ts` carries the message's `ts`** so the gateway can measure the notify latency the spec asks for (ack to frame write). `ts` is set at commit, so it stands for the ack; clocks of two pods differ, as for SP1's login metrics.
3. **Queue of 4,096 entries per target, one sender per target, RPC deadline 1s, idle target dropped after 1m.** About 2s of a gateway's share of the 100k/s peak (50 gateways); one sender is enough because a batch RPC takes about 1ms; the rest copies the Kick client, which the spec names as the model.
4. **The notify step runs on its own goroutine, at most 1,024 per pod (`NotifyInflight`), with its own 1s read deadline**; above the bound the message's notify is skipped and counted. The fan-out releases its token before it starts the notify, and Repair does not wait for it (review O1). 1,024 matches `FanoutInflight`: at 1,000 messages/s per pod it carries a 1s `HGETALL` stall, and a longer one only drops notifies, which sync covers.
5. **A dedup redo and Repair send plain notifies.** The dedup hit does not return the stored body (and the resent body may differ); Repair has only `conv`, `seq`, `kind`. Both cases are rare, and a plain notify costs one pull.
6. **Repair notifies every device, the sender's included**; it does not know the sending connection. The sender's SDK ignores a `NOTIFY` at or below its position (spec SDK rule), or pulls once.
7. **Inline size = `proto.Size` of `Message` without `seq`**, compared with `InlineMax` (1,024) using ≤. It is the spec's "encoded form" of the listed fields.
8. **Strip above half the transport's cap, measured by a new `Link.Buffered()`** (gnet's `OutboundBuffered`). `tcp.New` reports its `MaxOutbound` to the core (`SetMaxOutbound`), so the threshold has one source and no setting of its own (review O7): the spec ties it to half the cap.
9. **The gateway checks `uid` only, not `appid`**: a `conn_id` is never reused and `msg` reads it from a field of the message's appid. The spec names the `conn_id` and `uid` check.
10. **One `Execute` per loop per `Notify` RPC**, with the frames encoded once per message off the loop: a 256-entry batch becomes at most `NumLoops` closures, and loops do no protobuf work for notifies.
11. **A malformed session value is skipped without a counter.** Logic never writes one (SP1 PI-3 handles them in Reconcile); a new metric for it would always read 0.
12. **`msg.New` takes a `DialFunc`; nil turns the notify step off.** Existing `msg` unit tests have no gateway; production always passes `PodDNSDial(-gateway-addr-format)`, whose default is Logic's Kick address format.
13. **Metrics:** `msg`: `notify_seconds`, `notify_msgs_total{inline|plain|skipped}`, `notify_sess_errors_total`, `notify_entries_total{queued|dropped|sent|failed}`, `notify_batches_total{ok|error}`, `notify_batch_entries`, `notify_queue_depth{target}`; gateway: `notifies_total{inline|plain|stripped|unknown|ignored|bad}`, `notify_delay_seconds`. They cover the spec's notify queues, drops, inline/plain/stripped and notify latency.
14. **One TCP test in this plan** (Task 5, a scripted client), to prove the dial-by-name and frame path; every SDK-side and slow-reader test stays in plan 4b.
15. **A carried entry starts the next batch at once; a target with a carried entry never retires; the first entry of a batch is always admitted; startup checks `InlineMax + 256 ≤ NotifyBatchBytes`** (review O2). So every entry taken from a queue ends as `sent` or `failed`, and no single entry can be stuck.
16. **Batch-split tests use a 2s linger and bounds of seconds; no test asserts a wall time below 100ms** (review O3): the dev box has 2 cores and the tests run with `-race -count=3`.
17. **A dedup redo carries `ts` 0, like Repair; a negative delay is observed as 0** (review O5). `notify_delay_seconds` then covers live sends only, which is what the 300ms SLO is about.

### Review decisions — decided by the controller (auto run)

Adversarial review of 2026-12-02 (0 critical, 3 important, 5 minor). One line each: objection, ruling, reason.

- **O1** (notify holds the fan-out slot and slows Repair): ACCEPT. A slow Redis must not push the `uconv` index behind; notify gets its own bounded pool (decision 4).
- **O2** (a carried entry can be lost or stuck; one entry can exceed the batch cap): ACCEPT all four parts. Every queued entry must end counted; decision 15.
- **O3** (batch-split tests depend on a 10ms linger): ACCEPT. Long lingers and loose bounds keep them stable on 2 cores; decision 16.
- **O4** (`stopFanOuts` flag and `fanWG.Add` race): ACCEPT. The flag and every `Add` are under one mutex, released before the wait (Task 4).
- **O5** (redo samples skew `notify_delay_seconds`; negative delays): ACCEPT. Redo and Repair carry `ts` 0; negatives clamp to 0; decision 17.
- **O6** (`msg` has no gateway address file for `stack.sh` and deploy): DEFER to plan 6, which owns `msg` in `stack.sh` and `make deploy`; noted under *What plan 6 gets*.
- **O7** (the strip threshold is set apart from the cap in harnesses): ACCEPT. The transport reports its cap and the core derives the threshold in one place (decision 8).
- **O8** (`enqueue` locks once per entry): REJECT. One lock per entry is cheap at this scale; plan 6's load run measures it.

## Not verified here

- The notify rate (100,000/s), the `HGETALL` rate (~300,000/s) on a Redis Cluster and gateway downlink: plan 6 (Tier 2).
- Gateway memory with the 262,164-byte cap at 200k connections (the spec asks for a measurement): plan 6.
- Notify to a gateway that is killed, and `sess` reads during a Redis failover: plan 6 scenarios.
- `SessOwners` on a Redis Cluster pipeline across nodes: covered by `make test-redis-cluster-local` if run; the plan's own runs use one node.

## Execution Notes

**2026-12-02**, executed subagent-driven (superpowers:subagent-driven-development) on `feat/sp2-4a`, as an auto run: one implementer per task, one fresh reviewer per task, one fresh reviewer over the whole branch, one re-review of the fix wave. Open questions were decided by the controller (auto run), not by the user. Each decision is marked below.

**Commits:** `72d486f` and `e18e8eb` (plan and its review decisions), `8c4ddcd` (Task 1), `8ef39de` (Task 2), `5ed8da9` (Task 3), `c932233` (Task 4), `ac3833e` (Task 5), then the review fixes (below), then this record (Task 6). `b0c5895` is the Task 4 review fix.

**Review fixes:**
- `b0c5895`: `NotifyReadTimeout` 3s in two tests, so the blocked `sess` read lasts as long as the test says (Task 4 review, flake margin).
- `2b5fe82`: a test that proves the dedup redo skips the sending connection (final review, minor).
- `46c4e24`: a stopping `msg` pod still notifies the running fan-outs and drains the notify queues (final review, important I1). Also removes the dead `carried` branch.
- `098246b`: `TestValidateNotifyRules` covers the notify rules of `Config.Validate` (final review, minor).
- `1f1b25f`: a plan line: plan 6 restricts ingress to gateway port 9100 (final review, important I2).
- `0e41469`: a test-only fix for a loadgen flake that was already there (see below).

**Test runs** (all green at `0e41469`):
- `make test`: 105s.
- `make test-local`: 115s.
- `make test-race-suite`: 290s.
- `go vet ./...`: 4s, clean.
- Task 4 review fix: `go test -race -count=10` of the notify tests, 115s, green.
- I1 fix: the new tests failed first (`gw-2 entries after stop = 0, want 1`; `gateway entries 0, sent 0, dropped 3; want 3, 3, 0`), then passed with `-race -count=5`.
- Dedup exclusion test: with the exclusion compare broken for one run, it fails (`gw-1 conns [1 900], want only [900]`). `TestValidateNotifyRules` fails with the inline rule disabled.
- Loadgen fix: `TestSDKResendsARefusedHandshake` under contention (4 test binaries at once, `-race`): before 5/240 failures on the branch and 1/240 on main; after the fix 0/240.

**Decisions made while executing** (each one decided by the controller (auto run)):
- F1 (Task 4): a test waits for `fanouts_total{ok}` = 1 before its second send. The token is released before `ok` is counted, so this avoids a flake.
- F2 (Task 4): add a `newRigWith` helper. `countingOwners` also counts `SessOwners`. Add a `ClaimUnfanned` knob. The tests need them.
- F3 (Task 2): the strip test sets the cap with the `startLive` pre hook. The plan text was wrong.
- F4 (Task 3): the `queued` counter means "accepted into the queue", as the tests say. The plan sentence "queued = sent + failed + dropped" is ignored. The true rule is `queued + rejected = sent + failed + dropped`.
- F5 and F6 (Task 3): the dead-gateway test drops the claim "before A's first timeout". The queue-full test uses a long `NotifyTimeout`. The queue depth gauge updates at enqueue and at dequeue.
- F7 (Task 4): a fan-out that ends after `Stop` skips its notify. Superseded by I1.
- F8 (Task 2): add an entry for the third message, so its delay is observed.
- F9: the commit trailer in the plan stays "Opus 5.5" as the session instruction says. Superseded by the next line.
- Trailer: each subagent commit carries its own model's `Co-Authored-By` line (honest attribution).
- F10 (Task 4): the fan-out token is released exactly once (the defer is replaced by a guarded release).
- Task 5: the implementer did steps 1-2 only (end-to-end test and commit). The controller did the rest.
- I1 (final review): fix it. Fan-outs that run at stop still notify, and the notifier drains its queues (bounded by the RPC timeout) before it cancels. Supersedes F7. The reviewer showed that each rolling deploy delayed some messages by up to 150s. Cost if wrong: a msg pod stops about 1s slower.
- I2 (final review): a plan note only. Plan 6 restricts ingress to gateway port 9100 to `logic` and `msg` pods. It is a deployment detail, not a spec change. Until then, any pod in the cluster can forge an inline notify.
- Three minors fixed before merge (dedup exclusion test, dead `carried` branch, `Validate` tests). The rest are deferred.
- Loadgen flake: it was already there (main 1/240, branch 5/240). The test stack has `HandshakeConcurrency` 1, so two resent handshakes at once give `no_slot` and the SDK sends a fourth. The fix gives the test three handshake slots and touches no product code.

**Final review** (fresh reviewer, `05ec1ed..ac3833e`): 0 critical, 2 important (I1 fixed, I2 noted in the plan), 5 new minors. The re-review of the fix wave: all addressed, no new critical or important. One new minor (it is M4 below).

**Deferred minors:**
1. `SessOwners` test: assert that a missing key gives a non-nil empty slice (Task 1).
2. Gateway `Notify`: an entry is counted `inline`/`plain`/`stripped` even if `Send` closed the connection as a slow consumer. Document it or leave it (Task 2).
3. Gateway `Notify`: the branch for a failed `proto.Marshal` is dead. Drop it or cache the failure (Task 2).
4. Gateway notify tests: a redundant `GetBody() == nil` check, no `From` assertion on the inline message, and no test of the "unknown worker" path (Task 2).
5. Task 2 had no recorded RED step (tests and code were written in one pass).
6. `notifier.enqueue` logs a warning for every entry when the dial fails. Rate-limit it (Task 3).
7. `setDepth` takes the global `mu` and a label lookup for every entry. Cache the gauge child in `notifyTarget` if profiles ask for it (Task 3).
8. `TestNotifyCarriedEntryIsSent` does not really test the carry-then-retire claim (Task 3).
9. `cmd/msg` `TestParseFlagsNotify` uses a map key with a trailing space. Use a slice of cases (Task 4).
10. `TestInlineLimit` and `TestNoNotifyBeforeOrWithoutAFanOut` depend on `fakeMsgs` default `SendResult{Seq: 1, TS: 1000}`. Add a comment or use `ack.Seq` (Task 4).
11. M3: `-notify-inline-max` accepts up to 65,280, but a gateway's `-max-outbound` floor is one frame. With odd settings an inline frame can pass the strip check and still close the connection. Document it in the flag help or cap the flag at 8,192.
12. M4: at close, queued entries can count `failed` instead of `dropped`. Every entry is still counted once. Check `ctx.Err()` at the top of the sender loop or reword the `close` doc.
13. M5: no latency metric for the `Gateway.Notify` call itself. One histogram `notify_rpc_seconds{result}` in `flush`. Plan 6 may want it.

**Notes for plan 4b:**
- Notifies for one conversation can reach a device out of `seq` order. Each message has its own fan-out and notify goroutine. This is normal in busy groups. The SDK must coalesce pulls per conversation: one pull in flight and one "pull again" flag. Without it, the in-flight limit of 2 on `PULL` turns the extra pulls into `Busy`. The stripped slow-reader case needs the same coalescing.
- The SDK must ignore a notify at or below its stored `seq` (the rule is in the plan 4b row).
- Strip threshold: strip it from `tcp.Config.MaxOutbound`. Today `tcp.New` calls `g.SetMaxOutbound`.
- A single `maxOutbound` on the gateway will not fit a second transport such as wss. If wss has its own cap, it overwrites tcp's threshold. If it never calls `SetMaxOutbound`, the threshold is 0 and every `NOTIFY` to a connection with any byte queued is stripped. The wss plan must use the same cap or let a `Link` report its own.
- Plan 6 should measure pulls per delivered message.

**Not verified here:** see *Not verified here* above. Also:
- Tier 2 load: the notify rate, the `HGETALL` rate and the gateway downlink are not measured.
- A real multi-pod rolling deploy: the I1 drain is proven by unit tests with fake gateways, not by a real `msg` restart.
- Gateway port 9100 stays open to every pod until plan 6 adds the ingress rule.
- The loadgen fix was shown only under local contention (4 binaries at once on the 2-core box).
