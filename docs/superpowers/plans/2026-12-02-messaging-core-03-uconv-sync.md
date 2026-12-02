# Messaging Core Plan 3 — `uconv` Index, Fan-out, Repair, Sync and Read — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Every member's devices learn which conversations changed: after a send, `msg` writes each member's `uconv` entry; a device syncs the changed entries by version (after Login and once per heartbeat) and sends its read position; Repair finishes a fan-out that was cut short.

**Architecture:** `internal/msgstore` gets the `uconv` collection (one document per user and appid, entries updated only through "max" in an update pipeline built with `$getField` / `$setField`, a delta read with `$filter`), and the Repair claim. `internal/msg` acknowledges a send at commit and then fans out on a bounded goroutine with a 1s deadline, using a `(conv, mver)` member cache; a Repair loop in every pod redoes old unfanned messages; two new RPCs `Sync` and `Read`. The gateway forwards `SYNC` and `READ` as it forwards `SEND` and `PULL`. The SDK keeps the index (`ver` and the entries) in its persisted `State`, syncs after Login and once per heartbeat, and throttles `READ`.

**Tech Stack:** Go, MongoDB 8.3.17 (one-node replica set in tests), `go.mongodb.org/mongo-driver/v2` v2.10.1, gRPC, protobuf, Prometheus client.

**Spec:** `docs/superpowers/specs/2026-11-30-messaging-core-design.md` (*the spec*): *Data model* (`uconv`), *Send path* steps 3–4, *Repair*, *Sync, pull and read position*, *Client protocol additions* (`SYNC`, `READ`, in-flight limits), *Observability* (fan-out misses, Repair backlog, sync sizes), *Verification* (Repair, delta-sync paging, appids). Roadmap: `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md`, row 3 and choices M3, M4, M9, M10, M13, M14. Plan 1: `docs/superpowers/plans/2026-12-01-messaging-core-01-msgs-store.md`, *Open points* 1 (member list on a dedup hit and in Repair) and 2 (`.` in an appid). Plan 2a's decisions: in-flight limits; plan 2b's: the SDK retry rule.

## Global Constraints

- `uconv` document: `{ _id: "<appid>:<uid>", ver: <int64>, convs: { "<conv>": { last, read, join, left, v } } }`. Shard key `{_id: "hashed"}` (Tier 2 only; nothing to create here).
- Every `uconv` write is one update pipeline on one document: `ver` + 1, then the one entry gets `$max` on each named field and `v` = the new `ver`. Upsert. Only "max": any order and any repetition give the same entry, apart from `ver` steps.
- A conversation ID is a field **name** in `convs` and may contain `.` (an appid may: `^[A-Za-z0-9_.-]{1,64}$`). No dotted field path may contain a conversation ID: use `$getField` / `$setField` in pipelines and filters, `$objectToArray` to read (plan 1, Open point 2).
- An entry is **active** when `left` is 0 (absent) or `left < join`. A `seq` starts at 1, so `left` 0 always means absent.
- Write concern `majority` on `uconv`, read concern `majority`, as on `msgs`.
- Sync: entries with `v > ver`, sorted by `v`, at most **32,768** bytes per response (`MaxSyncBytes`) and at most **512** entries (`MaxSyncEntries`), at least one entry when one exists, `more` when entries remain.
- Fan-out (spec step 4): after the acknowledgement, never before; deadline **1s** (`-fanout-timeout`); on success `fanned: true`; on failure or deadline the message stays `fanned: false` for Repair. At most **1,024** fan-outs in flight per pod (`FanoutInflight`); a send above it is not fanned out now (counted `skipped`) and Repair takes it.
- Member list for a message at `seq`: one-to-one → the two uids of the conversation ID (no read); group → the head's members with `join ≤ seq`, from the `(conv, mver)` cache when `mver > 0`, else read from the head (plan 1, Open point 1).
- Repair (M9): every **5s**, messages `fanned: false` with `ts` older than **10s**, claimed when `claim` is absent or older than **30s**, at most **100** per scan, oldest `ts` first.
- `READ` has a result code (`ReadAck{code}`); `SYNC_RESP` has a code, `entries`, `more` and the document's current `ver`.
- In-flight limits (plan 2a): `SYNC` counts in the pair with `PULL` (at most 2), `READ` only in the 16.
- `Sync` and `Read` have no ownership check (like `Pull`); `Read` needs membership: one-to-one by the conversation ID, group by the head's `members.<uid>` (exact).
- SDK: sync after every Login OK and once per heartbeat interval (the `LoginResp` heartbeat, clamped); at most one sync in flight per client; `READ` at most once per conversation every **2s** (`ReadEvery`), carrying the highest position asked for.
- SDK retry rule (plan 2b) for `SYNC` and `READ`: as for `SEND`.
- New client commands: `CMD_SYNC = 16`, `CMD_SYNC_RESP = 17`, `CMD_READ = 18`, `CMD_READ_ACK = 19`.
- Layer rule unchanged: the gateway imports neither Redis nor MongoDB packages.
- Commits: STE style (`commit-message-style`), with the attribution line the session gives.

## Review Focus

The inputs most likely to bite a user that the spec implies but does not spell out. Each one has a test in the task named.

1. **An appid with dots** (`com.example.chat`). Expected: the entry is stored under the full conversation ID as one field name, not as nested sub-documents, and sync returns that exact ID. → Task 1, `TestFanOutAppIDWithDots`.
2. **The sender marks its own message read before the fan-out has written its entry** (the app calls `MarkRead` at once after `SEND_ACK`). Expected: the entry is created with `read`, the fan-out then sets `last`, and `read` stays. → Task 1, `TestMarkReadBeforeFanOut`.
3. **The device's stored `ver` is ahead of the server's** (an app data backup restored after a server reset, or a record of another deployment). Expected: the SDK sees `SyncResp.ver` below the `ver` it sent, drops its index and syncs from 0 once, instead of seeing no changes until the server catches up. → Task 4, `TestSyncResetsWhenServerVerIsBehind`.
4. **A sync page of the old account arrives after `SwitchAccount` or `Logout`.** Expected: it is dropped; the new account's index starts empty and holds only its own entries. → Task 4, `TestSyncOfOldAccountIsDropped`.
5. **A send burst while MongoDB is slow** (fan-outs pile up). Expected: at most `FanoutInflight` fan-out goroutines; the rest are counted `skipped` and finished by Repair; the senders' acknowledgements are not delayed. → Task 2, `TestFanOutInflightIsBounded`.

---

## File Structure

| File | Task | Responsibility |
|---|---|---|
| `internal/msgstore/uconv.go`, `uconv_test.go` | 1 | the `uconv` collection: entry pipeline, `FanOut`, `MarkRead`, `Sync` |
| `internal/msgstore/store.go`, `pull.go` | 1 | `uconv` handle and config; the membership read shared by `Pull` and `MarkRead` |
| `internal/msgstore/repair.go`, `repair_test.go` | 2 | `Members`, `ClaimUnfanned`, `Backlog` |
| `internal/msg/fanout.go`, `fanout_test.go` | 2 | async fan-out, the member cache, the Repair loop |
| `internal/msg/{service,server,metrics}.go`, `helpers_test.go`, `cmd/msg/main.go` | 2, 3 | wiring, config, metrics, flags |
| `api/client.proto`, `api/internal.proto` (+ generated) | 3 | `SYNC`, `READ` messages and RPCs |
| `internal/msg/index.go`, `index_test.go` | 3 | the `Sync` and `Read` RPCs |
| `internal/gateway/forward.go`, `gateway.go`, `conn.go`, `forward_test.go` | 3 | forwarding of `SYNC` and `READ` |
| `internal/sdk/index.go`, `index_test.go`, `state.go`, `client.go` | 4 | persisted index, auto sync, `MarkRead` throttle |
| `internal/sdk/msg_e2e_test.go` | 5 | end-to-end sync, read and Repair |
| roadmap, this plan | 6 | record |

---

### Task 1: The `uconv` store — fan-out writes, read position, delta sync

**Files:**
- Create: `internal/msgstore/uconv.go`, `internal/msgstore/uconv_test.go`
- Modify: `internal/msgstore/store.go` (collection, config), `internal/msgstore/pull.go` (extract the membership read)

**Interfaces:**
- Consumes: plan 1 `ParseConv`, `Conv.Has`, `head`, `ErrBadRequest`, `ErrNotMember`; test helpers `newStore`, `newStoreWith`, `single`, `group`, `putGroupHead`, `uid`.
- Produces:

```go
// store.go
type Config struct { ...; MaxSyncBytes int /* 32768 */; MaxSyncEntries int /* 512 */ }
type Store struct { msgs, uconv *mongo.Collection; ... } // uconv: same majority options as msgs

// uconv.go
// Entry is one conversation in a user's index (spec, Data model: uconv).
type Entry struct {
	Conv                         string `bson:"-"` // the field name in convs
	Last, Read, Join, Left, V    int64  // bson: last, read, join, left, v
}
func (e Entry) Active() bool // Left == 0 || Left < Join

func UconvID(appid, uid string) string // "<appid>:<uid>"

// FanOut sets last = max(last, seq) on conv's entry of every uid, one
// unordered bulk write of upserts; any failed write is an error.
func (s *Store) FanOut(ctx context.Context, appid, conv string, seq int64, uids []string) error

type ReadReq struct { AppID, UID, Conv string; Seq int64 }
// MarkRead sets read = max(read, Seq) on the caller's entry (upsert).
// Seq ≤ 0: ErrBadRequest; not a member (see Global Constraints): ErrNotMember.
func (s *Store) MarkRead(ctx context.Context, r ReadReq) error

type SyncReq struct { AppID, UID string; Ver int64 }
type SyncResult struct {
	Entries []Entry // v > Ver, by v
	More    bool
	Ver     int64   // the document's ver; 0 when there is no document
}
func (s *Store) Sync(ctx context.Context, r SyncReq) (SyncResult, error)

// pull.go — extracted from Pull, used by Pull and MarkRead
func (s *Store) memberJoin(ctx context.Context, c Conv, uid string) (join int64, found bool, err error)
```

The entry pipeline (the one algorithm the signatures do not fix), with `E` = `{$ifNull: [{$getField: {field: {$literal: conv}, input: "$convs"}}, {}]}`:

```go
mongo.Pipeline{
	{{"$set", bson.D{{"ver", bson.D{{"$add", bson.A{bson.D{{"$ifNull", bson.A{"$ver", 0}}}, 1}}}}}}},
	{{"$set", bson.D{{"convs", bson.D{{"$setField", bson.D{
		{"field", bson.D{{"$literal", conv}}},
		{"input", bson.D{{"$ifNull", bson.A{"$convs", bson.D{}}}}},
		{"value", bson.D{{"$mergeObjects", bson.A{E, bson.D{
			{"last", bson.D{{"$max", bson.A{"$$e.last", seq}}}}, // one such line per named field
			{"v", "$ver"},
		}}}}},
	}}}}}}},
}
```

(Bind `E` with `$let` as `e`, or repeat it; `$max` ignores a missing operand, so a new entry gets `seq`.) Sync's aggregation: `$match {_id}`, then `$project {ver, e: {$slice: [{$sortArray: {input: {$filter: {input: {$objectToArray: "$convs"}, cond: {$gt: ["$$this.v.v", Ver]}}}, sortBy: {"v.v": 1}}}, MaxSyncEntries + 1]}}`. The byte cap is applied in Go on the returned entries with `len(Conv) + 64` per entry (an upper bound of its protobuf form); `More` is true when an entry was cut by either cap.

- [ ] **Step 1: Write the failing tests** in `uconv_test.go` (they skip without `GOIM_MONGO_URI`, as the other store tests):

```go
func TestFanOutCreatesAndKeepsTheMax(t *testing.T)
// conv, a, b := single(t); FanOut(app, conv, 3, [a, b]) → for each: doc ver 1, entry {Last 3, V 1};
// FanOut(..., 2, [a]) → a: Last 3, ver 2, V 2 (a lower seq never lowers last).
func TestFanOutAppIDWithDots(t *testing.T)
// appid "com.example.chat": conv from SingleConv; FanOut; the raw document has convs[conv] as ONE key
// (decode convs as bson.M and look up the full ID); Sync returns Entries[0].Conv == conv.
func TestMarkRead(t *testing.T)
// after FanOut seq 5: MarkRead 3 → Read 3; MarkRead 2 → Read 3; each call steps ver and sets V = ver.
// Seq 0 → ErrBadRequest; a uid not in the one-to-one conv → ErrNotMember; appid not the conv's → ErrNotMember;
// group: member of putGroupHead → ok, non-member → ErrNotMember.
func TestMarkReadBeforeFanOut(t *testing.T)
// MarkRead(conv, 1) on a user with no document → entry {Read 1, Last 0}; FanOut seq 1 → {Read 1, Last 1}.
func TestSyncDelta(t *testing.T)
// three convs fanned out in order (V 1, 2, 3); Sync(Ver 1) → the convs of V 2 and 3 in that order, More false, Ver 3;
// Sync(Ver 3) → no entries, Ver 3; a user with no document → no entries, Ver 0.
func TestSyncPagesSeeChangesBetweenPages(t *testing.T)
// MaxSyncEntries 2; five convs; page 1 (Ver 0) → 2 entries, More; FanOut again on the FIRST conv;
// page 2 from the last V, page 3 ... until !More: the union holds all five convs, and the first conv appears
// again with its new V (spec: changes between pages arrive in a later page).
func TestSyncByteCap(t *testing.T)
// MaxSyncBytes 300, entries of ~70-byte conv IDs → a page holds 2 (each costs len+64), More true;
// MaxSyncBytes 10 → still one entry per page.
func TestAppIDsNeverMix(t *testing.T)
// the same uid in appids "app" and "app2": FanOut in "app"; Sync in "app2" → no entries, Ver 0.
```

- [ ] **Step 2: Run them to see them fail**

Run: `make test-mongo-local` (or `GOIM_MONGO_URI=... go test -race -count=1 -run 'FanOut|MarkRead|Sync|AppIDs' ./internal/msgstore/`)
Expected: build failure — `FanOut`, `MarkRead`, `Sync`, `Entry` undefined.

- [ ] **Step 3: Implement** the Interfaces block in `uconv.go`, `store.go` (defaults `MaxSyncBytes 32768`, `MaxSyncEntries 512`; `New` opens `uconv` with the `msgs` options) and `pull.go` (`Pull` calls `memberJoin`; behaviour unchanged). `MarkRead` checks the conversation with `ParseConv`, the appid, then one-to-one `Has` (no read) or group `memberJoin` (the head read). `FanOut` with an empty `uids` does nothing. No index to create on `uconv` (`_id` only).

- [ ] **Step 4: Run the package**

Run: `GOIM_MONGO_URI=... go test -race -count=1 ./internal/msgstore/` and `go test ./internal/msgstore/` (no URI: skips)
Expected: PASS; plan 1's tests unchanged.

- [ ] **Step 5: Commit** — subject `feat: add the uconv index to msgstore`.

---

### Task 2: Fan-out after the acknowledgement, the member cache, and Repair

**Files:**
- Create: `internal/msgstore/repair.go`, `repair_test.go`, `internal/msg/fanout.go`, `internal/msg/fanout_test.go`
- Modify: `internal/msg/service.go` (`Config`, `Messages`, `send`), `server.go` (start Repair, wait for fan-outs), `metrics.go`, `helpers_test.go` (`fakeMsgs` grows the new methods), `cmd/msg/main.go` (flag)

**Interfaces:**
- Consumes: Task 1 `FanOut`; plan 1 `MarkFanned`, `SendResult{Dup, Fanned, MVer, Type}`; `Store.now`.
- Produces:

```go
// msgstore/repair.go
// Members returns the uids that may read seq: one-to-one, the two uids of the ID
// (no read); group, the head's members with join ≤ seq, and the head's mver.
// A group without a head: no uids, no error.
func (s *Store) Members(ctx context.Context, conv string, seq int64) (uids []string, mver int64, err error)

type Unfanned struct { Conv string; Seq int64; Kind string }
// ClaimUnfanned claims the oldest message with fanned false, ts < now − age,
// and claim absent or < now − claimTimeout, by setting claim = now (ms).
func (s *Store) ClaimUnfanned(ctx context.Context, age, claimTimeout time.Duration) (Unfanned, bool, error)
// Backlog counts fanned:false messages and returns the oldest ts (0: none).
func (s *Store) Backlog(ctx context.Context) (n int64, oldestTS int64, err error)

// msg/service.go
type Config struct { ...
	FanoutTimeout  time.Duration // 1s (-fanout-timeout)
	FanoutInflight int           // 1024
	MemberCacheMax int           // 100,000 (conv, mver) lists
	RepairEvery    time.Duration // 5s
	RepairAge      time.Duration // 10s
	RepairClaim    time.Duration // 30s (M9)
	RepairBatch    int           // 100
}
type Messages interface { // grows:
	FanOut(ctx context.Context, appid, conv string, seq int64, uids []string) error
	MarkFanned(ctx context.Context, conv string, seq int64) error
	Members(ctx context.Context, conv string, seq int64) ([]string, int64, error)
	ClaimUnfanned(ctx context.Context, age, claimTimeout time.Duration) (msgstore.Unfanned, bool, error)
	Backlog(ctx context.Context) (int64, int64, error)
}

// msg/fanout.go
// startFanOut runs fanOut on a new goroutine with its own FanoutTimeout
// (not the RPC's ctx); above FanoutInflight it counts skipped and returns.
func (s *Service) startFanOut(appid, conv string, seq, mver int64)
// fanOut: members (cache when mver > 0 and the conversation is a group) →
// FanOut → MarkFanned. Plan 4a adds the notify after it.
func (s *Service) fanOut(ctx context.Context, appid, conv string, seq, mver int64) error
func (s *Service) RunRepair(ctx context.Context)        // every RepairEvery until ctx ends
func (s *Service) repairOnce(ctx context.Context) int   // claims up to RepairBatch, fans each out; returns the count
func (s *Service) WaitFanOuts()                         // waits for the running fan-out goroutines

// metrics.go, added
FanOuts        *prometheus.CounterVec // goim_msg_fanouts_total{result}: ok | deadline | error | skipped
FanOutSeconds  prometheus.Histogram   // goim_msg_fanout_seconds (members + write + mark)
MemberCache    *prometheus.CounterVec // goim_msg_member_cache_total{result}: hit | miss
Repaired       *prometheus.CounterVec // goim_msg_repaired_total{result}: ok | error
RepairBacklog  prometheus.Gauge       // goim_msg_repair_backlog (count, set each scan)
RepairOldest   prometheus.Gauge       // goim_msg_repair_oldest_seconds (now − oldest ts; 0: none)
```

`send` calls `startFanOut` after an OK store result when `!res.Fanned`: a new message with `res.MVer`, a dedup hit with mver 0 (the head read; plan 1 Open point 1). The appid is the caller's. The member cache is a map `(conv, mver) → uids` under a mutex; a full cache deletes one arbitrary entry before a put. A one-to-one conversation never uses it. `Server.Start` runs `RunRepair` beside the sweeper; `Server.Stop` calls `WaitFanOuts` after the gRPC server stopped (at most `FanoutTimeout`). `repairOnce` sets the two gauges from `Backlog` before it claims. A `system` message is fanned out like a user message here; plan 5 adds its membership effect.

- [ ] **Step 1: Write the failing store tests** in `repair_test.go`:

```go
func TestMembersAtSeq(t *testing.T)
// single: Members(conv, 9) → the two uids, mver 0, and no head exists afterwards (no read, no upsert).
// group head {a: 1, b: 1, c: 5}, mver 1: Members(conv, 4) → [a, b]; Members(conv, 5) → [a, b, c]; mver 1.
// a group conv without a head → no uids, no error.
func TestClaimUnfanned(t *testing.T)
// s.now moved back 11s, send → unfanned message; s.now restored: ClaimUnfanned(10s, 30s) → that message;
// again → none (claimed); s.now + 31s → claimed again; MarkFanned → none.
// A message 5s old → none. Two old messages → the older ts first.
func TestBacklog(t *testing.T)
// two unfanned messages → n ≥ 2 and oldestTS ≤ the older ts (other tests share the collection: use ≥ / ≤).
```

- [ ] **Step 2: Write the failing service tests** in `fanout_test.go` (fake store unless named "real"):

```go
func TestSendAckDoesNotWaitForFanOut(t *testing.T)
// fakeMsgs.FanOut blocks until released: Send returns OK at once; after release MarkFanned(conv, seq) is called.
func TestFanOutDeadlineLeavesItToRepair(t *testing.T)
// FanoutTimeout 50ms, FanOut blocks until ctx ends → fanouts_total{deadline} 1, MarkFanned not called.
func TestFanOutInflightIsBounded(t *testing.T)
// FanoutInflight 2, FanOut blocks: 5 sends all answer OK; FanOut called 2 times; fanouts_total{skipped} 3.
func TestDedupHitRedoesAnUnfinishedFanOut(t *testing.T)
// fake Send returns {Dup: true, Fanned: false, MVer: 0} → Members and FanOut called; {Dup: true, Fanned: true} → neither.
func TestMemberCacheByMVer(t *testing.T)
// group conv, two sends at MVer 3 → Members called once, member_cache{hit} 1; a send at MVer 4 → Members again.
// a one-to-one send calls Members (no read in the real store) and does not touch member_cache.
func TestRepairFinishesAnInterruptedFanOut(t *testing.T) // real store
// store.Send with its now 11s back (the pod died after commit: no fan-out); svc.repairOnce → 1;
// both users' Sync shows the conv with Last = seq; the message has fanned true; repaired_total{ok} 1.
func TestSendFansOutEndToEnd(t *testing.T) // real store + testredis owner
// rig.send OK → within 2s both uids' uconv entries have Last = seq and the message is fanned.
```

- [ ] **Step 3: Run them to see them fail**

Run: `make test-local` (or the two packages with both URIs set)
Expected: build failure — `Members`, `ClaimUnfanned`, `startFanOut`, `repairOnce` undefined.

- [ ] **Step 4: Implement** the Interfaces block. `Validate` requires every new duration and size positive. `cmd/msg` adds `-fanout-timeout` (the other new values have no flag, like the gateway's Reconcile sizes). `ClaimUnfanned` is a `FindOneAndUpdate` sorted by `ts` on the filter `{fanned: false, ts: {$lt}, $or: [{claim: {$exists: false}}, {claim: {$lt}}]}` (the partial `{fanned, ts}` index serves it).

- [ ] **Step 5: Run** `make test-local`, then `go test -race -count=3 ./internal/msg/` with both URIs.
Expected: PASS, no race.

- [ ] **Step 6: Commit** — subject `feat: fan out to uconv after the send ack, and repair`.

---

### Task 3: `SYNC` and `READ` — protocol, `msg` RPCs, gateway forwarding

**Files:**
- Modify: `api/client.proto`, `api/internal.proto` and the generated `api/clientpb`, `api/internalpb` (`make proto`)
- Create: `internal/msg/index.go`, `internal/msg/index_test.go`
- Modify: `internal/msg/service.go` (`Messages` grows `Sync`, `MarkRead`; `Config` grows `SyncTimeout`, `ReadTimeout`), `metrics.go`, `helpers_test.go`, `cmd/msg/main.go`, `internal/gateway/forward.go`, `gateway.go`, `conn.go`, `forward_test.go`

**Interfaces:**
- Consumes: Task 1 `Sync`, `MarkRead`, `Entry`; plan 2a `checkCaller`, `code`, `codeLabel`, `forward`, `forwardDone`, `msgBusy`, `fakeMsg`.
- Produces:

```proto
// client.proto
CMD_SYNC = 16;       // client: SyncReq
CMD_SYNC_RESP = 17;  // server: SyncResp
CMD_READ = 18;       // client: ReadReq
CMD_READ_ACK = 19;   // server: ReadAck

message SyncReq { int64 ver = 1; }
message ConvEntry { string conv = 1; int64 last = 2; int64 read = 3; int64 join = 4; int64 left = 5; int64 v = 6; }
message SyncResp {
  MsgCode code = 1;
  repeated ConvEntry entries = 2; // v > the request's ver, by v
  bool more = 3;
  int64 ver = 4; // the index's current ver; below the request's ver: the client resyncs from 0
}
message ReadReq { string conv = 1; int64 seq = 2; }
message ReadAck { MsgCode code = 1; }

// internal.proto, service Msg
rpc Sync(SyncRequest) returns (goim.client.v1.SyncResp);
rpc Read(ReadRequest) returns (goim.client.v1.ReadAck);
message SyncRequest { Caller caller = 1; goim.client.v1.SyncReq req = 2; }
message ReadRequest { Caller caller = 1; goim.client.v1.ReadReq req = 2; }
```

```go
// msg/index.go
func (s *Service) Sync(ctx context.Context, r *pb.SyncRequest) (*clientpb.SyncResp, error) // checkCaller(c, false); SyncTimeout
func (s *Service) Read(ctx context.Context, r *pb.ReadRequest) (*clientpb.ReadAck, error)   // checkCaller(c, false); ReadTimeout
// Config: SyncTimeout 3s (-sync-timeout), ReadTimeout 3s (-read-timeout)
// metrics: Syncs *CounterVec goim_msg_syncs_total{code}; SyncEntries Histogram goim_msg_sync_entries
//          (0 = an empty response; buckets 0,1,2,5,10,20,50,100,200,512); Reads *CounterVec goim_msg_reads_total{code}

// gateway/forward.go: one table drives forward and forwardDone
type msgCmd struct {
	label string       // "send" | "pull" | "sync" | "read" (MsgRequests label)
	resp  clientpb.Cmd
	heavy bool         // counts in MsgInflightPull: PULL and SYNC
	req   func() proto.Message
	reply func(clientpb.MsgCode) proto.Message // the BAD_REQUEST / UNAVAILABLE reply
	call  func(ctx context.Context, c pb.MsgClient, caller *pb.Caller, req proto.Message) (proto.Message, error)
}
var msgCmds = map[clientpb.Cmd]msgCmd{ /* SEND, PULL, SYNC, READ */ }
// conn.go: msgPulls is renamed msgHeavy ("PULL or SYNC in flight"). The Busy label stays "pull" for both.
// gateway.go: case CMD_SEND, CMD_PULL, CMD_SYNC, CMD_READ → g.forward.
```

`Sync` maps the store's entries to `ConvEntry` and sets `ver`; an error gives the mapped code and no entries. `Read` gives `OK`, `BAD_REQUEST`, `NOT_MEMBER` or `UNAVAILABLE`.

- [ ] **Step 1: Write the failing tests**

```go
// internal/msg/index_test.go
func TestSyncRPC(t *testing.T)   // real store: after a fan-out, Sync{ver 0} → OK, one ConvEntry {conv, last}, ver ≥ 1;
                                  // syncs_total{OK} 1, sync_entries observed 1; Sync{ver = that ver} → no entries.
func TestSyncAndReadRejectBadCallers(t *testing.T) // nil caller, bad uid → gRPC InvalidArgument (as Pull)
func TestReadRPC(t *testing.T)   // fake store: nil → OK; ErrNotMember → NOT_MEMBER; ErrBadRequest → BAD_REQUEST;
                                  // other error → UNAVAILABLE; reads_total by code.
// internal/gateway/forward_test.go
func TestForwardSyncAndRead(t *testing.T)    // SYNC and READ of an online conn reach fakeMsg with the caller;
                                              // replies go back as SYNC_RESP / READ_ACK with the req_id.
func TestSyncSharesThePullLimit(t *testing.T) // fakeMsg blocked: PULL + SYNC in flight → a third SYNC gets Busy
                                              // (msg_busy{pull}), a READ still goes through.
func TestForwardBadSyncBody(t *testing.T)    // undecodable SYNC body → SYNC_RESP{BAD_REQUEST}, conn stays.
```

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/gateway/ ./internal/msg/`
Expected: build failure — `CMD_SYNC`, `SyncResp`, `Service.Sync` undefined.

- [ ] **Step 3: Implement** the protos (regenerate), `index.go`, the gateway table, and the flags. The existing `SEND` and `PULL` tests must pass unchanged through the table.

- [ ] **Step 4: Run** `make test` and `make test-local`.
Expected: PASS; `go vet ./...` clean; the gateway layer test passes.

- [ ] **Step 5: Commit** — subject `feat: add SYNC and READ to msg and the gateway`.

---

### Task 4: The SDK index — persisted entries, auto sync, throttled `READ`

**Files:**
- Create: `internal/sdk/index.go`, `internal/sdk/index_test.go`
- Modify: `internal/sdk/state.go` (`State.Index`), `internal/sdk/client.go` (`Config.ReadEvery`, the `EventSynced` kind, the sync trigger in `handle` after `EventOnline`, the reset in `logout`, the stop in `run`'s quit path), `internal/sdk/messaging.go` (nothing but sharing `request`)

**Interfaces:**
- Consumes: plan 2b `request`, `accountDone`, `do`, `ErrLoggedOut`, `ErrClosed`; `Heartbeat.Of`; Task 3's protos.
- Produces:

```go
// state.go
type State struct { ...; Index Index `json:"index"` }
// Index is the device's copy of its uconv document (M10): persisted with
// device_id; messages are not (plan 4b keeps them in memory).
type Index struct {
	Ver   int64                `json:"ver"`
	Convs map[string]ConvState `json:"convs"`
}
type ConvState struct{ Last, Read, Join, Left, V int64 } // json: last, read, join, left, v

// index.go
type Conv struct{ ID string; Last, Read, Join, Left int64 }
func (c Conv) Active() bool                      // Left == 0 || Left < Join
func (c *Client) Conversations() []Conv          // a copy, sorted by ID
// Sync runs SYNC pages until more is false, merging each page into the index
// and saving it; it returns the changed entries. It runs one at a time with
// the automatic syncs (a call during one waits for it, then runs).
func (c *Client) Sync(ctx context.Context) ([]Conv, error)
// MarkRead raises conv's local read position at once and sends READ with
// the highest position asked for, at most once per conv every ReadEvery.
func (c *Client) MarkRead(conv string, seq int64)

// client.go
Config.ReadEvery time.Duration // 2s
EventSynced                     // a sync page changed the index (Convs)
Event.Convs []Conv              // EventSynced: the entries of the page
```

Rules the tests pin:
- After every `EventOnline`, a sync starts; then one every heartbeat (`c.cfg.Heartbeat.Of(resp)`) while that connection lasts. A trigger while a sync runs makes exactly one more run after it.
- A page merges on the run loop only if the account is the one the sync started with (the `account` channel is unchanged); otherwise it is dropped and the sync ends with `ErrLoggedOut`. A page overwrites each entry's `ConvState` with the server's (the server's values only grow), sets `Index.Ver` to the last entry's `v`, saves `State` (a Save failure is an `EventAnomaly`, the page still counts), and emits `EventSynced`.
- `SyncResp.ver` below the request's `ver`: clear `Index`, save, and continue from `ver` 0 — at most once per `Sync` call.
- `Logout` and `SwitchAccount` clear `Index` and save, and drop every pending `READ`.
- `MarkRead` with `seq` at or below the last `READ` acknowledged for `conv` sends nothing. A `READ` uses the retry rule; `NOT_MEMBER` and `BAD_REQUEST` drop that conversation's pending read.
- The automatic syncs and `READ`s use a context that `Close` cancels; their final errors (other than `ErrLoggedOut` and `ErrClosed`) are `EventAnomaly`.

- [ ] **Step 1: Write the failing tests** in `index_test.go` with `fakeGW` (`fakeConn.recvFrame` answers Pings):

```go
func TestSyncAfterLogin(t *testing.T)
// online → SYNC{ver 0}; answer 2 entries (v 4, 7), more → SYNC{ver 7}; answer none, ver 7 →
// Conversations() == both; store's Index.Ver 7; one EventSynced (only the page with entries).
func TestSyncEveryHeartbeat(t *testing.T)
// Heartbeat range Min 1s; LoginResp heartbeat_s 1 → a second SYNC within 1.5s, carrying the last ver.
func TestSyncCoalesces(t *testing.T)
// hold the first SYNC unanswered; call Sync(ctx) from two goroutines → after the answer, exactly one more SYNC.
func TestSyncResetsWhenServerVerIsBehind(t *testing.T)
// MemStore with Index{Ver 50, one conv}; answer SYNC{50} with ver 10 → next SYNC{0}; index holds only the new entries.
func TestSyncOfOldAccountIsDropped(t *testing.T)
// SYNC in flight; SwitchAccount; answer the old SYNC with an entry → the new account's Conversations() is empty.
func TestIndexPersistsAcrossRestart(t *testing.T)
// after a sync, Close; New on the same MemStore → Conversations() equal, first SYNC carries the saved ver.
func TestLogoutClearsTheIndex(t *testing.T)
func TestMarkReadIsThrottled(t *testing.T)
// ReadEvery 200ms: MarkRead(c,1), (c,2), (c,3) at once → READ{c,1} now, READ{c,3} after ~200ms, nothing else;
// Conversations() shows Read 3 at once. MarkRead(c,3) again → nothing sent.
func TestMarkReadStopsOnNotMember(t *testing.T)
// READ answered NOT_MEMBER → no retry, no further READ for c.
```

- [ ] **Step 2: Run them to see them fail**

Run: `go test -race -run 'Sync|Index|MarkRead|Logout' ./internal/sdk/`
Expected: build failure — `Conversations`, `MarkRead`, `EventSynced` undefined.

- [ ] **Step 3: Implement** the Interfaces block. The sync timer is a `time.AfterFunc` (no goroutine per idle client, as the pinger; loadgen runs many clients). A `READ` timer per conversation exists only while a read is waiting.

- [ ] **Step 4: Run** `go test -race -count=3 ./internal/sdk/`
Expected: PASS; plan 2b's SDK tests unchanged.

- [ ] **Step 5: Commit** — subject `feat: keep the conversation index in the SDK`.

---

### Task 5: End to end — fan-out, sync, read, Repair

**Files:**
- Modify: `internal/sdk/msg_e2e_test.go`

**Interfaces:**
- Consumes: plan 2b `stack`, `startMsg`, `onlineAs`, `counter`; Tasks 2–4.

- [ ] **Step 1: Write the tests** (they skip without both URIs, as the other messaging end-to-end tests):

```go
func TestE2ESyncShowsEveryDeviceTheConversation(t *testing.T)
// A on mobile and pc, B on mobile. A(mobile) sends to B → within 2s: B's Conversations() has conv with Last = seq;
// A(pc) has it too (the sender's other devices, spec Scope); A(mobile) has it after its next Sync.
func TestE2EReadReachesTheOtherDevices(t *testing.T)
// B(mobile) MarkRead(conv, seq); B(pc) logs in later → its sync after Login shows Read = seq.
func TestE2ERepairFinishesAFanOut(t *testing.T)
// msg with FanoutTimeout 1ns (every live fan-out misses its deadline), RepairEvery 100ms, RepairAge 1ms:
// after a send, B's Sync shows Last = seq within 3s; goim_msg_repaired_total{ok} ≥ 1.
```

`startMsg` takes a `func(*msg.Config)` to set the test values (the existing callers pass nil).

- [ ] **Step 2: Run** `make test-local` (both servers) and `go test ./internal/sdk/` (skips).
Expected: PASS. Then remove the `startFanOut` call in `send` for one run: the first test fails (no `Last` without Repair's 10s age within 2s); restore it.

- [ ] **Step 3: Commit** — subject `test: sync, read and Repair end to end`.

---

### Task 6: Record

**Files:**
- Modify: `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md` (row 3: file name, status `done (<date>, <commit>)`), this plan

- [ ] **Step 1: Full runs.** `make test`, `make test-local`, `make test-race-suite`, `go vet ./...`. Expected: all pass; note the timings.
- [ ] **Step 2: Final review** by one fresh reviewer over the whole branch; fix critical and important findings (each with a test that failed first); list minors.
- [ ] **Step 3: Execution Notes.** Append them to this plan: the date, the commits, the test runs with timings, the review's result, decisions made while executing, and anything not verified.
- [ ] **Step 4: Commit** — subject `docs: record plan 3 of the messaging core`.

---

## Decisions this plan makes (for the user's review)

The spec and roadmap leave these open; each is used above. **Approved by the user on 2026-12-02: all 10 as written; execution is Native.**

1. **Fan-out runs after the acknowledgement on its own goroutine**, bounded at 1,024 per pod; above that it is skipped and Repair finishes it (at most ~15s later). The spec wants the ack at commit; this is the smallest way. `Stop` waits up to the 1s deadline for the running ones.
2. **The member list at a `seq` is the head's members with `join ≤ seq`** on every path (live, dedup, Repair), as plan 1's Open point 1 proposed; the `(conv, mver)` cache only saves the head read on the live group path. One-to-one never reads.
3. **`READ` needs membership but not ownership** (like `PULL`): one-to-one by the ID, group by the head (exact). It is an upsert, so a read sent before the fan-out is kept (Review Focus 2).
4. **`READ_ACK` carries a result code**, though the spec says "empty": the SDK needs `NOT_MEMBER` to stop and `UNAVAILABLE` to retry.
5. **`SYNC_RESP` carries the index's current `ver`.** A device whose `ver` is ahead resyncs from 0 (Review Focus 3). It costs 8 bytes.
6. **The sync page cap is 512 entries and 32KB, counted as `len(conv) + 64` per entry.** It is an upper bound, so the response stays under 32KB.
7. **The SDK persists the whole index (`ver` and every entry) in `State`**, and clears it at Logout and SwitchAccount (the SDK does not know the uid, so it cannot keep one index per account). M10 says "`ver` and the per-conversation last `seq`"; the entries are that, plus `read`, `join`, `left`. Plan 4b adds the per-conversation held `seq`.
8. **Repair in this plan treats a `system` message like a user message** (only `last`); plan 5 adds the membership effects.
9. **No Notify yet:** `fanOut` ends after `MarkFanned`; plan 4a adds the notify there.
10. **`SYNC` shares the Busy label `pull`** with `PULL` (the limit is one pair); a new label would change plan 2a's metric for no gain.

## Not verified here

- `uconv` write rate and the cost of the update pipeline at ~300,000 writes/s, and the sharded `uconv`: plan 6 (Tier 2).
- A login storm with sync (~10k syncs/s): plan 6.
- Gateway memory with two 32KB responses queued per connection under the current `-max-outbound` (65,541): plan 4a raises the cap.
- Repair after a real `msg` pod kill and a MongoDB primary failover: plan 6.

## Execution Notes

**2026-12-02**, executed inline (superpowers:executing-plans) on `feat/sp2-3`, one fresh reviewer over the whole branch at the end.

**Commits:** `8bf7a6f` (Task 1), `7d04599` (Task 2), `6b1faeb` (Task 3), `aad19b8` (Task 4), `074daa7` (Task 5), `9c99102` (the final review's fix), then this record (Task 6).

**Test runs:**
- Task 1: `go test -race -count=1 ./internal/msgstore/` on a local replica set: `ok`; without `GOIM_MONGO_URI` the store tests skip.
- Task 2: `go test -race -count=3 ./internal/msg/` with real Redis and MongoDB: `ok`. `make test-local` passes (111s).
- Task 4: `go test -race -count=3` of the index tests: `ok`. With the account check in `mergeSync` removed for one run, `TestSyncOfOldAccountIsDropped` fails, so it proves the guard.
- Task 5: the three new end-to-end tests pass on the local replica set and skip without `GOIM_MONGO_URI`. With the live `startFanOut` call removed for one run, `TestE2ESyncShowsEveryDeviceTheConversation` fails (no entry within 2s), so it proves the live fan-out.
- Task 6 Step 1: `make test` passes (96s); `make test-local` passes (109s); `make test-race-suite` passes (287s); `go vet ./...` is clean. After the fix, `make test-local` passes again (113s).

**Decisions made while executing:**
- The member cache stores a list only when the head's `mver` equals the send's `mver`. A later `mver` may hold members who joined after `seq`, so a list cached under the older key could reach them.
- `repairOnce` returns the number of messages it claimed (fanned out or failed). `goim_msg_repair_oldest_seconds` uses the wall clock, because `ts` is wall time.
- Repair's fan-out deadline is `RepairClaim` (30s), not `FanoutTimeout`. The plan's end-to-end test sets `FanoutTimeout` 1ns and expects Repair to finish; `TestRepairFinishesAnInterruptedFanOut` now sets it too.
- The SDK has `Config.NoAutoSync` (the zero value syncs, as the plan says). Loadgen, the race suite, the old fake-gateway tests and the SDK end-to-end stack without `msg` set it, because they run no `msg` service: an automatic `SYNC` would get `UNAVAILABLE` and retry every 1–3s per client. **Plan 6 must turn it off in loadgen to measure sync load.**
- A sync page keeps `read` = max(the server's, the local one), because `MarkRead` raises the local `read` at once and a page sent before the `READ` landed must not lower it. The other fields take the server's values.
- A second "server `ver` behind" in one `Sync` run ends the run with an error (an anomaly), because the plan resets at most once per call.
- A `READ` answered `NOT_MEMBER` or `BAD_REQUEST` is not an anomaly (the app's own final code); other final `READ` errors are.
- `State` holds a map now, so three old tests compare it with `reflect.DeepEqual`.
- The end-to-end tests call `Sync` until the entry appears: there is no notify yet (plan 4a), and the heartbeat sync is at least 30s. `onlineOn` signs a token for its own platform.
- Two extra flag tests: `-fanout-timeout` (the plan's reject case passes even without the flag, because an unknown flag's error names it), `-sync-timeout` and `-read-timeout`.

**Final review** (fresh reviewer): 0 critical, 1 important (fixed), 6 minor (deferred).
- Fixed: a `READ` (or `SYNC`) queued as one account could go out as the next, because `request` read the account on its own goroutine, after a `SwitchAccount` could run. Now the run loop takes the account and passes it to `requestAs` (`TestMarkReadDoesNotCrossSwitchAccount`, 30 runs, failed first).
- Minor, deferred:
  1. `MemStore` shares `Index.Convs` with the client (a map in a value): after a Save, `MarkRead` changes the stored copy too. Test only; deep-copy in `Save` and `Load`.
  2. `msg` `Server.Stop` after a forced `grpc.Stop()` (the 5s path) may call `fanWG.Add` while `WaitFanOuts` runs. A `stopping` flag in `startFanOut` would stop it.
  3. `repairOnce` has no deadline per store call; a MongoDB that hangs without a failover stalls the scan.
  4. Repair's fan-out deadline equals `RepairClaim`, so another pod may claim the message just before it ends. The duplicate is harmless (writes only take the max).
  5. The gateway's `MsgBusy` help text still says "SEND and PULL".
  6. The SDK's `reads` map keeps one small entry per conversation ever marked, until Logout.
- Set aside by the reviewer, decided here: the server accepts a `READ` `seq` above `last` (only the caller's own entry changes); the sync cost at scale and the `len(conv) + 64` bound are plan 6's measurements; Repair fans out to the members as read at Repair time (plan 5 owns membership effects).

**Not verified here:** see *Not verified here* above. Also: the `uconv` pipeline and the Repair claim ran only on the one-node local replica set (MongoDB 8.3.17), not on Tier 2.
