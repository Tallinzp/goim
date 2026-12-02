# Plan 2a: The `msg` Service, `SEND`/`PULL` and Gateway Forwarding — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A logged-in client can send `SEND` and `PULL` frames; the gateway forwards them, with the connection's identity, to a new `msg` service; `msg` checks slot ownership in Redis (with a 30s positive cache), stores or reads messages through plan 1's `msgstore`, and answers `SEND_ACK` / `PULL_RESP` with a result code.

**Architecture:** `api/client.proto` gets the four commands, their bodies and `MsgCode`; `api/internal.proto` gets the `Msg` service, whose requests carry a `Caller` and the client's own request message, and whose replies are the client's response message. `internal/msg` is the service: ownership check (`store.SlotOwner`, one `HGET`), error mapping, metrics, and a small gRPC + admin server; `cmd/msg` wires it to MongoDB and Redis. The gateway decodes the client body, applies the in-flight limits on the connection's loop, calls `msg` from a goroutine, and writes the reply back on the loop. No fan-out, no notify, no SDK change (plans 2b, 3, 4a).

**Tech Stack:** Go 1.27.1; gRPC and protobuf as in SP1 (`make proto`: protoc 33.1 and the pinned plugins); `go.mongodb.org/mongo-driver/v2` v2.10.1; go-redis v9; miniredis in unit tests; MongoDB 8.3.17 (`make test-mongo-local`).

**Spec:** `docs/superpowers/specs/2026-11-30-messaging-core-design.md` (*the spec*): *Architecture*, *Send path* step 1 (and steps 2–3 through plan 1), *Errors*, *Pull*, *Client protocol additions*, *Inherited constraints* 1, 2, 5, 6, *Observability* (send side). Roadmap: `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md`, row 2a and choices M3, M4, M5, M7, M13, M14. Plan 1: `docs/superpowers/plans/2026-12-01-messaging-core-01-msgs-store.md` (its *Interfaces* blocks, *Open points* 3, and *Execution Notes* minors 1 and 2).

## Global Constraints

- Ownership rule (spec, constraint 1): a `Send` goes on only while the caller's `gw|epoch|conn_id` owns its slot field `<appid>:<platform>` in `sess:{uid}`: the stored value starts with `gw|epoch|conn_id|` (`session.Entry.OwnerPrefix`). The check is one `HGET`; it never reads a lease and never runs `HGETALL` + `EXISTS` (constraint 2).
- Ownership cache (M7): per `msg` pod, key `(uid, appid, platform)`, value the owner string `gw|epoch|conn_id` and an expiry **30s** after the `HGET`. A hit needs an equal owner string. At most **1,000,000** entries; expired entries swept once per second. Negative results (missing field, another owner, an error) are never cached.
- Result codes (spec, *Errors*; plan 1 open point 3): `msgstore.ErrBadRequest` → `BAD_REQUEST`, `ErrTooLarge` → `TOO_LARGE`, `ErrNotMember` → `NOT_MEMBER`; a Redis or MongoDB error or a deadline → `UNAVAILABLE`; ownership → `NOT_OWNER` or `OWNER_MISSING`. The SDK (plan 2b) retries `NOT_OWNER`, `OWNER_MISSING` and `UNAVAILABLE` with the same `cmid`.
- One-to-one addressing (M5): exactly one of `conv` and `to_uid`; both or neither → `BAD_REQUEST`; `to_uid` equal to the sender → `BAD_REQUEST`; `msg` builds `conv` with `msgstore.SingleConv` and returns it in every `OK` `SendAck`.
- Deadlines (plan 1 minor 1): `msg` bounds each `Send` (ownership + transaction) and each `Pull` by **3s** of its own (`-send-timeout`, `-pull-timeout`); the gateway bounds each call to `msg` by **5s** (`MsgTimeout`), longer than `msg`'s, so `msg`'s own `UNAVAILABLE` normally arrives first.
- In-flight limits (spec, *Client protocol additions*): per connection at most **16** forwarded requests in flight, of them at most **2** `PULL` (plan 3 adds `SYNC` to this pair). Above either limit the gateway answers `Busy{retry_after}` (uniform in `BusyRetry`, 1–3s) **with the request's `req_id`, and does not close the connection**. Responses echo the request's `req_id`.
- Frame sizes: client frames stay at most 8,192 bytes (constraint 5, unchanged); a `PULL_RESP` body is at most 32,768 bytes, so two of them fit the current `-max-outbound` of 65,541 bytes. The cap rises in plan 4a, not here.
- Layer rule (constraint 6, M3): the gateway imports neither `internal/store`, `internal/msgstore`, `github.com/redis/` nor `go.mongodb.org/`. Only `internal/msg` imports `internal/msgstore`.
- Ports *(writer)*: `msg` gRPC `:9200`, admin `:9090` (`/metrics`, `/healthz`, `/readyz`, pprof), as Logic's admin port. Gateway target default `dns:///msg.im.svc.cluster.local:9200`.
- Commits: STE style (`commit-message-style`), with the attribution line the session gives.

## Review Focus

The inputs most likely to bite a user that the spec implies but does not spell out. Each one has a test in the task named.

1. **A reply from `msg` arrives after the connection closed** (the client went away during a slow MongoDB commit). Expected: the reply is dropped, nothing is written to a closed link, no panic, and the in-flight count is not leaked into a later connection (conn_ids are never reused). → Task 4, `TestReplyAfterCloseIsDropped`.
2. **The in-flight limit is hit by a normal burst** (an app sends 20 queued messages after reconnecting). Expected: the 17th gets `Busy` with its own `req_id` and the connection stays open; the existing `busy()` helper closes the connection, so it must not be used here. → Task 4, `TestInflightLimitAnswersBusyAndStaysOpen`.
3. **A device re-logs in on the same slot and the same `msg` pod still caches its old connection.** Expected: the new connection's first send is not refused from the cache; a cache entry with a different owner string means "read Redis". → Task 2, `TestCachedOtherOwnerReadsRedis`.
4. **The field was missing and is restored** (Reconcile wrote it back after a Redis failover). Expected: the next resend succeeds at once, because `OWNER_MISSING` was never cached. → Task 2, `TestOwnerMissingIsNotCached`.
5. **A full pull page.** Plan 1 caps a page at 32KB of stored BSON. Expected: the encoded `PULL_RESP` is below 32,768 bytes, so two pages in flight fit the outbound cap and the connection is not closed as a slow consumer. → Task 2, `TestFullPullPageFitsTheResponseLimit`.

---

## File Structure

| File | Task | Responsibility |
|---|---|---|
| `api/client.proto`, `api/clientpb/*` | 1 | `CMD_SEND`…`CMD_PULL_RESP`, `MsgCode`, `MsgKind`, `SendReq`, `SendAck`, `PullReq`, `PullResp`, `Message` |
| `api/internal.proto`, `api/internalpb/*` | 1 | service `Msg`, `Caller`, `SendRequest`, `PullRequest` |
| `internal/session/session.go`, `session_test.go` | 1 | `Owner(gw, epoch, connID)` |
| `internal/store/owner.go`, `owner_test.go` | 1 | `SlotOwner`: the one `HGET` |
| `internal/msg/owner.go`, `owner_test.go` | 2 | ownership check and its cache |
| `internal/msg/service.go`, `service_test.go` | 2 | `Config`, `Service.Send`, `Service.Pull`, error mapping, conversions |
| `internal/msg/metrics.go` | 2 | `Metrics` |
| `internal/msg/store_test.go` | 2 | the service on a real MongoDB |
| `internal/msg/server.go`, `server_test.go` | 3 | gRPC + admin server |
| `cmd/msg/main.go`, `main_test.go` | 3 | the binary |
| `internal/gateway/forward.go`, `forward_test.go` | 4 | forwarding, in-flight limits, replies on the loop |
| `internal/gateway/{config,conn,gateway,server,metrics}.go`, `layer_test.go` | 4 | config, `Conn` counters, `Frame` cases, the `msg` channel, metrics, layer rule |
| `cmd/gateway/main.go` | 4 | `-msg`, `-msg-timeout`, `-msg-inflight`, `-msg-inflight-pull` |
| `Makefile`, `README.md`, roadmap, this plan | 5 | `make test-local`, record |

---

### Task 1: Protocol, owner string and the slot read

**Files:**
- Modify: `api/client.proto`, `api/internal.proto`, `api/clientpb/*`, `api/internalpb/*` (generated), `internal/session/session.go`, `internal/session/session_test.go`
- Create: `internal/store/owner.go`, `internal/store/owner_test.go`

**Interfaces:**
- Consumes: `session.Entry`, `store.Store`, `sessKey`.
- Produces:

```proto
// api/client.proto — added
enum Cmd { ...; CMD_SEND = 12; CMD_SEND_ACK = 13; CMD_PULL = 14; CMD_PULL_RESP = 15; }

// MsgCode is the result of a SEND or PULL (spec: Errors).
enum MsgCode {
  MSG_CODE_UNSPECIFIED = 0;
  MSG_CODE_OK = 1;
  MSG_CODE_NOT_OWNER = 2;     // another connection owns the slot: retry later, same cmid
  MSG_CODE_OWNER_MISSING = 3; // the slot field is missing (lost write): retry later, same cmid
  MSG_CODE_NOT_MEMBER = 4;
  MSG_CODE_TOO_LARGE = 5;
  MSG_CODE_BAD_REQUEST = 6;
  MSG_CODE_UNAVAILABLE = 7;   // Redis, MongoDB or msg failed or timed out: retry, same cmid
}
enum MsgKind { MSG_KIND_UNSPECIFIED = 0; MSG_KIND_USER = 1; MSG_KIND_SYSTEM = 2; }

message SendReq { string conv = 1; string to_uid = 2; string cmid = 3; bytes body = 4; } // conv or to_uid (M5)
message SendAck { MsgCode code = 1; string conv = 2; int64 seq = 3; int64 ts = 4; }      // conv, seq, ts: OK only
message PullReq { string conv = 1; int64 after_seq = 2; uint32 limit = 3; }
message Message { int64 seq = 1; string from = 2; string from_dev = 3; string cmid = 4;
                  MsgKind kind = 5; int64 ts = 6; bytes body = 7; }                        // NOTIFY reuses it (plan 4a)
message PullResp { MsgCode code = 1; repeated Message msgs = 2; bool more = 3; }

// api/internal.proto — added (import "api/client.proto")
service Msg {
  rpc Send(SendRequest) returns (goim.client.v1.SendAck);
  rpc Pull(PullRequest) returns (goim.client.v1.PullResp);
}
// Caller is the connection a request comes from (M4); owner is gw|epoch|conn_id.
message Caller { string uid = 1; string appid = 2; Platform platform = 3; string device_id = 4; string owner = 5; }
message SendRequest { Caller caller = 1; goim.client.v1.SendReq req = 2; }
message PullRequest { Caller caller = 1; goim.client.v1.PullReq req = 2; }
```

```go
// internal/session
func Owner(gw string, epoch, connID uint64) string // "gw|epoch|conn_id"; OwnerPrefix becomes Owner(...) + "|"

// internal/store — owner.go
// SlotOwner returns the stored value of field <appid>:<p> in sess:{uid}
// (one HGET, no lease read: spec, Send path step 1). found is false when the
// key or the field is absent. A bad uid, appid or platform is an error
// before any Redis call.
func (s *Store) SlotOwner(ctx context.Context, uid, appid string, p session.Platform) (value string, found bool, err error)
```

- [ ] **Step 1: Write the failing tests**
  - `session_test.go` `TestOwnerIsThePrefixWithoutTheBar`: for `Entry{Gateway: "gw-1", Epoch: 7, ConnID: 1<<48 | 5, …}`, `Owner("gw-1", 7, 1<<48|5) + "|" == e.OwnerPrefix()` and `Owner(...) == "gw-1|7|281474976710661"`.
  - `owner_test.go` (miniredis through the existing store test helpers): `TestSlotOwner` — no key → `found` false, no error; `HSET sess:{u} app:mobile <v>` → `(v, true, nil)`; field `app:web` → `found` false; uid `"a:b"` and platform `"tv"` → an error, and miniredis saw no command for them.

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/session/ ./internal/store/ -run 'Owner'`
Expected: build failure (`Owner`, `SlotOwner` undefined).

- [ ] **Step 3: Edit the protos as above, then `make proto`.** Keep the existing comment style: one comment line per new `Cmd` naming its body (`// client: SendReq`, `// server: SendAck`, …). The `Msg` service goes in a new section `// ---- Gateway -> msg (messaging core) ----` before the `Logic -> Gateway` section.

- [ ] **Step 4: Implement `session.Owner`** (and rewrite `OwnerPrefix` on it) **and `store.SlotOwner`** (`SlotField` for the field; `redis.Nil` → `found` false).

- [ ] **Step 5: Verify**

Run: `make proto && git status --short api/ && go build ./... && go test -race ./internal/session/ ./internal/store/`
Expected: only the four generated files and the two protos changed; the build and the tests pass.

- [ ] **Step 6: Commit** — subject `feat: add SEND and PULL to the client and msg protocols`.

---

### Task 2: The service — ownership, send, pull

**Files:**
- Create: `internal/msg/owner.go`, `owner_test.go`, `service.go`, `service_test.go`, `metrics.go`, `store_test.go`

**Interfaces:**
- Consumes: Task 1 (`pb.Caller`, `pb.SendRequest`, `pb.PullRequest`, `clientpb.SendAck`, `clientpb.PullResp`, `store.SlotOwner`); plan 1 (`msgstore.SendReq`, `SendResult`, `PullReq`, `PullResult`, `Message`, `SingleConv`, the three errors, `KindUser`, `KindSystem`).
- Produces:

```go
package msg // the messaging core's service (M3): the only importer of internal/msgstore

type Config struct {
	OwnerTTL      time.Duration // positive ownership cache entry life (30s)
	OwnerCacheMax int           // entries (1,000,000)
	SendTimeout   time.Duration // ownership + transaction (3s)
	PullTimeout   time.Duration // (3s)
}
func DefaultConfig() Config
func (c Config) Validate() error // every value positive

// Owners is the slot read (store.Store); Messages is the store (msgstore.Store).
type Owners interface {
	SlotOwner(ctx context.Context, uid, appid string, p session.Platform) (string, bool, error)
}
type Messages interface {
	Send(ctx context.Context, r msgstore.SendReq) (msgstore.SendResult, error)
	Pull(ctx context.Context, r msgstore.PullReq) (msgstore.PullResult, error)
}

type Service struct { pb.UnimplementedMsgServer; /* cfg, owners, msgs, cache, m, now */ }
func New(cfg Config, owners Owners, msgs Messages, m *Metrics) *Service
func (s *Service) Send(ctx context.Context, r *pb.SendRequest) (*clientpb.SendAck, error)
func (s *Service) Pull(ctx context.Context, r *pb.PullRequest) (*clientpb.PullResp, error)
// SweepOwners removes expired cache entries once per second until ctx ends.
func (s *Service) SweepOwners(ctx context.Context)

func NewMetrics(reg prometheus.Registerer) *Metrics
```

**Ownership check** (`owner.go`; spec *Send path* step 1, M7) — `func (s *Service) checkOwner(ctx, c *pb.Caller) clientpb.MsgCode`:
1. Cache hit (same key, equal owner, not expired) → `OK`, no Redis call.
2. Else `SlotOwner`. Error → `UNAVAILABLE`. Not found → `OWNER_MISSING`. Value starts with `c.Owner + "|"` → put in the cache, `OK`. Else → `NOT_OWNER`.
3. The cache is a mutex-guarded map; a `put` when it holds `OwnerCacheMax` entries is skipped (the next send reads Redis). `now` is a field so tests can move the clock.

**Send** (`service.go`):
1. A bad caller (uid fails `ValidUID`, appid fails `ValidAppID`, unknown platform, empty `device_id` or `owner`) is a gateway bug: return gRPC `InvalidArgument`, no reply code.
2. `ctx` gets `SendTimeout`.
3. Exactly one of `conv` / `to_uid` (M5); `to_uid` → `SingleConv(appid, uid, to_uid)`; a failure (including `to_uid == uid`) → `BAD_REQUEST` before any Redis call.
4. `checkOwner`; not `OK` → that code.
5. `msgs.Send` with `{AppID, From: uid, FromDev: device_id, Conv, Cmid, Body}`; map the error (Global Constraints); `OK` → `SendAck{OK, conv, seq, ts}`, the same for a dedup hit.

**Pull**: caller check as Send (owner may be empty: Pull has no ownership check, as the spec puts the check on the send path only; authorization is membership, exact, in `msgstore.Pull`); `ctx` gets `PullTimeout`; `msgs.Pull{AppID, UID, Conv, AfterSeq, Limit: int(limit)}`; map the error; convert each `msgstore.Message` to `clientpb.Message` (`KindUser` → `MSG_KIND_USER`, `KindSystem` → `MSG_KIND_SYSTEM`). The 32KB page stays counted on stored BSON, as plan 1 does (plan 1 minor 2: decided here; the stored form is larger than the protobuf one, so the response stays under 32,768 bytes).

**Metrics** (`goim_msg_` prefix; spec *Observability*, roadmap row 2a):
- `send_seconds{phase}` histogram, phases `owner`, `store`, `total`;
- `sends_total{code}` counter (the code's name without `MSG_CODE_`, e.g. `OWNER_MISSING`), `dedup_total`, `owner_cache_total{result="hit|miss"}`;
- `pulls_total{code}`, `pull_msgs` histogram (messages per OK pull).

- [ ] **Step 1: Write the failing tests** (no MongoDB: `owner_test.go` and `service_test.go` use miniredis through `store.New(testredis.New(t), store.DefaultConfig())` and a fake `Messages`; a helper `own(t, rdb, c *pb.Caller)` writes an encoded `session.Entry` for the caller's slot):
  - `TestOwnerChecks`: field holds the caller → `OK`; another connection's value → `NOT_OWNER`; no field → `OWNER_MISSING`; an `Owners` fake that returns an error → `UNAVAILABLE`.
  - `TestOwnerCacheHitSkipsRedis`: a counting `Owners` wrapper around the store; two sends within 30s → one `SlotOwner` call, `owner_cache_total{result="hit"}` is 1; after the service's clock moves 30s, the next send calls `SlotOwner` again.
  - `TestCachedOtherOwnerReadsRedis` (Review Focus 3): A's send is cached; the field now holds B; a send as B → `OK` (one `SlotOwner` call, and B replaces A in the cache); a send as A → `NOT_OWNER` (the cached owner is B, so it reads Redis, which shows B).
  - `TestOwnerMissingIsNotCached` (Review Focus 4): no field → `OWNER_MISSING`; write the field → the next send `OK`. And `NOT_OWNER` is not cached either: after the field moves to the caller, the next send `OK`.
  - `TestOwnerCacheIsBounded`: `OwnerCacheMax: 2`, three owners → the third send is `OK` but not cached (its next send reads Redis); `SweepOwners` removes expired entries (after a 31s clock move the map is empty).
  - `TestSendAddressing`: `to_uid` → the fake sees `Conv "s:app:a:b"` and the ack carries it; `conv` given → passed as is; both, neither, `to_uid == uid` → `BAD_REQUEST`, and the fake and Redis were not called.
  - `TestSendMapsStoreErrors`: fake returns `ErrBadRequest`, `ErrTooLarge`, `ErrNotMember`, a wrapped driver error, `context.DeadlineExceeded` → `BAD_REQUEST`, `TOO_LARGE`, `NOT_MEMBER`, `UNAVAILABLE`, `UNAVAILABLE`; `sends_total` counts each code.
  - `TestSendHasItsOwnDeadline` (plan 1 minor 1): `SendTimeout: 100ms`, the fake blocks until its `ctx` ends → `UNAVAILABLE` after 100–500ms, though the incoming `ctx` has no deadline.
  - `TestDedupHitIsOK`: fake returns `Dup: true, Seq: 4` → `SendAck{OK, conv, 4, ts}`, `dedup_total` 1.
  - `TestBadCallerIsInvalidArgument`: empty owner on Send, bad uid, `PLATFORM_UNSPECIFIED` → `status.Code(err) == codes.InvalidArgument`.
  - `TestPullConvertsAndMaps`: fake returns two messages (one `user`, one `system`) and `More: true` → `PullResp{OK, msgs, more}` with every field copied; fake errors map as in Send; Pull with an empty owner and no `sess` field is still `OK` (no ownership check).
- `store_test.go` (real MongoDB, `testmongo.Require`; miniredis for `sess`):
  - `TestSendAndPullThroughTheService`: `a` sends `to_uid: b` → `OK`, `seq` 1, `conv "s:app:a:b"`; the same `cmid` again → `seq` 1; `b` pulls `conv` after 0 → one message with `from a`, `from_dev`, `cmid`, `MSG_KIND_USER`, `body`; `c` pulls → `NOT_MEMBER`; `a` with no `sess` field → `OWNER_MISSING` and nothing stored.
  - `TestFullPullPageFitsTheResponseLimit` (Review Focus 5): 6 sends of 6,144-byte bodies with 64-byte cmids, a 64-byte `from_dev` and 64-byte uids; `proto.Size` of the first `PullResp` is at most 32,768 and `more` is true.

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/msg/`
Expected: build failure (`msg` package undefined).

- [ ] **Step 3: Implement** `owner.go`, `service.go`, `metrics.go` as above. The platform mapping `pb.Platform` → `session.Platform` is a 4-entry map in `service.go` (the same one Logic keeps unexported in `internal/logic/convert.go`).

- [ ] **Step 4: Verify**

Run: `go test -race ./internal/msg/` then `make test-mongo-local 2>&1 | grep -E 'internal/msg|FAIL'`
Expected: both `ok`; the two store tests skip under the first command and run under the second.

- [ ] **Step 5: Commit** — subject `feat: add the msg service with the send ownership check`.

---

### Task 3: The `msg` server and binary

**Files:**
- Create: `internal/msg/server.go`, `internal/msg/server_test.go`, `cmd/msg/main.go`, `cmd/msg/main_test.go`

**Interfaces:**
- Consumes: Task 2 (`Service`, `Config`, `NewMetrics`, `SweepOwners`); `store.New`; `msgstore.New`, `EnsureIndexes`, `DefaultConfig`.
- Produces:

```go
// internal/msg — server.go, in the style of internal/logic/server.go
type ServerConfig struct {
	GRPCAddr  string // Msg service (":9200")
	AdminAddr string // /metrics, /healthz, /readyz, /debug/pprof/ (":9090")
}
func DefaultServerConfig() ServerConfig
type Server struct { /* … */ }
func NewServer(svc *Service, sc ServerConfig, reg *prometheus.Registry) *Server
func (s *Server) Start(ctx context.Context) error // listens on both, serves, runs svc.SweepOwners; /readyz is 200 from then on
func (s *Server) Addrs() (grpcAddr, adminAddr string)
func (s *Server) Stop()                           // GracefulStop, at most 5s, then Stop; admin Shutdown 1s
```

gRPC server options: keepalive enforcement `MinTime: 10s, PermitWithoutStream: true` (the gateway pings every 20s, as to Logic); a unary interceptor that records `goim_msg_rpc_seconds{method, code}`.

`cmd/msg` flags (defaults from the Global Constraints and `DefaultConfig`s):

| Flag | Default | Into |
|---|---|---|
| `-grpc-addr`, `-admin-addr` | `:9200`, `:9090` | `ServerConfig` |
| `-mongo-uri` | `""` (required) | client options; write concern majority and read concern majority are set by `msgstore.New` |
| `-mongo-db` | `goim` | database name |
| `-retention` | `720h` | `msgstore.Config.Retention` |
| `-redis`, `-redis-cluster`, `-redis-read-timeout` | `127.0.0.1:6379`, `true`, `1s` | the Redis client, as `cmd/logic`'s `newRedis` (cluster or one node, read/write timeout); no reload flag: a `HGET` after a failover gets `MOVED` and go-redis reloads |
| `-owner-ttl`, `-owner-cache-max`, `-send-timeout`, `-pull-timeout` | `30s`, `1000000`, `3s`, `3s` | `msg.Config` |

`run`: parse; connect MongoDB (`mongo.Connect`), `EnsureIndexes` with a 30s timeout (a failure exits 1: `msg` does not serve without its indexes); build `store.New(rdb, store.DefaultConfig())`, `msgstore.New`, `msg.New`; `Start`; wait for SIGTERM or SIGINT; `Stop`; disconnect.

- [ ] **Step 1: Write the failing tests**
  - `server_test.go` (no MongoDB; a fake `Messages` and miniredis as in Task 2): `TestServerServesMsgOverGRPC` — `Start` on `127.0.0.1:0` for both addresses; a gRPC client calls `Send` with an owning caller → `OK`; `GET /readyz` → 200, `GET /metrics` contains `goim_msg_sends_total`; `Stop` returns within 6s.
  - `main_test.go`: `TestParseFlagsDefaults` (with `-mongo-uri mongodb://x`: the table's defaults land in the configs); `TestParseFlagsRejects` — no `-mongo-uri`; `-send-timeout 0`; `-owner-cache-max 0`; `-redis-read-timeout 0` → each an error naming the flag.

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/msg/ ./cmd/msg/`
Expected: build failure (`NewServer`, `cmd/msg` undefined).

- [ ] **Step 3: Implement** `server.go` and `cmd/msg/main.go` (package comment: "Command msg runs one msg pod (messaging core): the Msg service for the gateways, over MongoDB and SP1's Redis.").

- [ ] **Step 4: Verify**

Run: `go test -race ./internal/msg/ ./cmd/msg/ && go vet ./...` then `make test-mongo-local 2>&1 | grep -E 'msg|FAIL'`
Expected: all `ok`.

- [ ] **Step 5: Commit** — subject `feat: add the msg server and binary`.

---

### Task 4: Gateway forwarding and the in-flight limits

**Files:**
- Create: `internal/gateway/forward.go`, `internal/gateway/forward_test.go`
- Modify: `internal/gateway/config.go`, `conn.go`, `gateway.go` (`Frame`), `server.go` (`ServerConfig`, `Start`), `metrics.go`, `layer_test.go`, `config_test.go`, `cmd/gateway/main.go`, `cmd/gateway/main_test.go`

**Interfaces:**
- Consumes: Task 1 (`pb.MsgClient`, `pb.Caller`, `clientpb.SendReq/SendAck/PullReq/PullResp`, `session.Owner`).
- Produces (used by plan 2b, which adds the triggered Reconcile on `OWNER_MISSING`, and plan 3, which adds `SYNC` and `READ`):

```go
// Config — added
MsgTimeout      time.Duration // per call to msg (5s)
MsgInflight     int           // forwarded requests in flight per connection (16)
MsgInflightPull int           // of them PULL (and SYNC from plan 3) (2)
// Validate: MsgTimeout > 0; MsgInflight ≥ 1; 1 ≤ MsgInflightPull ≤ MsgInflight.

// ServerConfig — added
MsgTarget string // "dns:///msg.im.svc.cluster.local:9200", round_robin

// Conn — added (loop-owned)
msgInflight, msgPulls int

// forward.go
// forward handles a SEND or PULL frame of an ONLINE connection, on its loop.
func (g *Gateway) forward(c *Conn, cmd clientpb.Cmd, reqID uint32, body []byte)
// forwardDone runs on the loop when msg answered or the call failed.
func (g *Gateway) forwardDone(ls *loopState, id uint64, pull bool, cmd clientpb.Cmd, reqID uint32, reply proto.Message)
// caller is c's identity for msg: uid (Logic's verified one), appid, platform,
// device_id, owner = session.Owner(GatewayID, Epoch, c.id).
func (g *Gateway) caller(c *Conn) *pb.Caller
// msgBusy sends Busy{retry_after uniform in BusyRetry} with reqID; it does not close.
func (g *Gateway) msgBusy(c *Conn, reqID uint32, limit string)
```

**`forward`** (on the loop):
1. Limit: `c.msgInflight >= MsgInflight` → `msgBusy(…, "inflight")`; a `PULL` with `c.msgPulls >= MsgInflightPull` → `msgBusy(…, "pull")`. Return.
2. Decode the body (`SendReq` or `PullReq`); a decode error → answer `SEND_ACK` / `PULL_RESP` with `BAD_REQUEST` at once, no RPC.
3. Count it (`msgInflight++`, and `msgPulls++` for `PULL`); start a goroutine: `rpcCtx(ctx, MsgTimeout)`, call `Send` or `Pull`; a gRPC error (any code, including a deadline) → the reply is a `SendAck` / `PullResp` with `UNAVAILABLE`; then `ls.loop().Execute(func() { g.forwardDone(…) })`. An `Execute` error (loop shut down) drops the reply.
4. The goroutine's base context is the gateway's run context (cancelled by `Stop`); it is stored at `Start` beside the other server fields. Tests set it directly.

**`forwardDone`** (on the loop): `c := ls.conns[id]`; `nil` → return. Decrement the counters. If `c.closing` or `c.state != stateOnline` → drop (count `dropped`). Else `g.send(c, SEND_ACK or PULL_RESP, reqID, reply)`.

**`Frame`**: in `stateOnline`, `CMD_SEND` and `CMD_PULL` call `g.forward`. Every other state keeps today's behaviour (a `SEND` before Login OK closes as `protocol`).

**`Start`**: dial `sc.MsgTarget` as a third channel with the same options as `dial` but only the `observeUnary` interceptor (the fault interceptors are Logic's); `g.msgC = pb.NewMsgClient(cc)`. The `msg` channel is not a readiness condition: a gateway without `msg` still serves Login.

**Metrics** (`goim_gateway_` prefix): `msg_requests_total{cmd, result}`, `cmd` `send|pull`, `result` `ok|bad_request|unavailable|dropped` (`ok` means `msg` answered, whatever its code); `msg_busy_total{limit}`, `limit` `inflight|pull`. Call latency is the existing `rpc_seconds{method}`.

**Layer rule** (`layer_test.go`): also fail on `github.com/Tallinzp/goim/internal/msgstore`, `github.com/Tallinzp/goim/internal/msg` and the prefix `go.mongodb.org/`; rename the test `TestGatewayDoesNotImportTheStores` and say so in its comment.

**`cmd/gateway`**: flags `-msg` (`sc.MsgTarget`), `-msg-timeout`, `-msg-inflight`, `-msg-inflight-pull`.

- [ ] **Step 1: Write the failing tests** in `forward_test.go`, on the `core` harness (`newCore`, `h.online`, `h.frame`, `h.sync`). A `fakeMsg` implements `pb.MsgClient` (no gRPC): it records each request, and answers from a function the test sets, or blocks on a channel the test closes. Tests set `h.g.msgC` and the run context directly.
  - `TestSendIsForwardedWithTheCaller`: online `uid "u1"` (appid, platform and device_id from `loginReq`) sends `SEND req_id 9` → the fake sees `Caller{uid "u1", appid, PLATFORM_MOBILE, device_id, owner session.Owner(cfg.GatewayID, cfg.Epoch, connID)}` and the decoded `SendReq`; the client gets `SEND_ACK req_id 9` equal to the fake's reply.
  - `TestPullIsForwarded`: the same for `PULL` / `PULL_RESP`.
  - `TestInflightLimitAnswersBusyAndStaysOpen` (Review Focus 2): the fake blocks; 16 `SEND`s, then a 17th with `req_id 17` → `BUSY req_id 17` with `retry_after` in 1,000–3,000ms, the link is not closed, `msg_busy_total{limit="inflight"}` is 1; unblock → 16 `SEND_ACK`s; then one more `SEND` is forwarded.
  - `TestPullLimitIsTwo`: the fake blocks; 2 `PULL`s, a 3rd → `BUSY`, `limit="pull"`; a `SEND` is still forwarded (3 in flight).
  - `TestMsgFailureAnswersUnavailable`: the fake returns `status.Error(codes.Unavailable, …)` → `SEND_ACK{UNAVAILABLE}` and `PULL_RESP{UNAVAILABLE}`; with `MsgTimeout: 50ms` and a fake that blocks until its `ctx` ends → `SEND_ACK{UNAVAILABLE}`; the counters return to 0 (16 more sends are forwarded).
  - `TestBadBodyAnswersBadRequest`: a `SEND` body of `0xff 0xff` → `SEND_ACK{BAD_REQUEST}`, the fake was not called, the link stays open.
  - `TestReplyAfterCloseIsDropped` (Review Focus 1): the fake blocks; send, then the client closes; unblock; after `h.sync()` no frame was sent after the close, `msg_requests_total{result="dropped"}` is 1, and a new connection on the same loop forwards 16 requests without `Busy`.
  - `TestSendBeforeLoginClosesTheConnection`: `SEND` in `AUTH_PENDING` → closed, reason `protocol`; the fake was not called.
  - `config_test.go`: `MsgInflightPull` 0, `MsgInflightPull > MsgInflight`, `MsgTimeout` 0 → `Validate` errors.
  - `cmd/gateway/main_test.go`: the four flags land in the configs.

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/gateway/ ./cmd/gateway/`
Expected: build failure (`forward`, `msgC`, `MsgInflight` undefined).

- [ ] **Step 3: Implement** as above.

- [ ] **Step 4: Verify**

Run: `go test -race -count=3 ./internal/gateway/ && make test && go vet ./...`
Expected: all `ok` (the layer test included); `-count=3` shows the blocking-fake tests are stable on 2 cores.

- [ ] **Step 5: Commit** — subject `feat: forward SEND and PULL from the gateway to msg`.

---

### Task 5: A combined local target and the record

**Files:**
- Modify: `Makefile`, `README.md` (en and zh-CN *Development* sections), `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md`, this plan.

- [ ] **Step 1: `make test-local`** (roadmap, *Dev machine and test tiers*): every test against a local Redis primary and replica and a local MongoDB replica set, no Docker — `scripts/redis-local.sh $(REDIS_SERVER) scripts/mongo-local.sh $(MONGOD) go test -race -count=1 ./...`. Add it to `.PHONY` with a comment in the file's style. README: one line each (en, zh-CN) beside the `make test-mongo-local` line.

- [ ] **Step 2: Run every suite this plan touches**

Run: `make test && make test-local && make test-race-suite && go vet ./...`
Expected: all pass. The race suite shows that the gateway binary with a `msg` target nobody serves still logs in and reconciles as before (the channel connects lazily and is not a readiness condition).

- [ ] **Step 3: Roadmap.** Row 2a: status `done (<date>, <last commit>)`, the file name in full.

- [ ] **Step 4: Execution Notes.** Append *Execution Notes* to this plan: the date, the commits, the test runs (with timings of `make test-local`), the final review's result, decisions made while executing, and anything not verified.

- [ ] **Step 5: Commit** — subject `docs: record plan 2a of the messaging core`.

---

## Decisions this plan makes (for the user's review)

The spec and roadmap leave these open; each is used above.

1. **The `Msg` RPCs carry the client's own messages** (`SendReq` inside `SendRequest`; `SendAck` as the reply). The gateway decodes the client body once (a malformed body is answered `BAD_REQUEST` without an RPC) and needs no second set of message types.
2. **The in-flight `Busy` echoes the `req_id` and keeps the connection open.** SP1's `Busy` closes the connection (a connection-level reject). The SDK today treats any `Busy` as the end of the connection; plan 2b changes the SDK to read a `Busy` with a non-zero `req_id` as "this request was refused, retry it after `retry_after`".
3. **Pull has no ownership check.** The spec requires the check on the send path only; reading is authorized by membership. This saves one Redis read per pull.
4. **One goroutine per forwarded request**, at most 16 per connection. No batching of gateway → `msg` calls (M4: left until Tier 2 shows a need).
5. **The `msg` channel is not a gateway readiness condition**, so a `msg` outage never takes gateways out of service; requests then get `UNAVAILABLE`.
6. **`store.SlotOwner` lives in `internal/store`**, beside the other `sess:{uid}` code, so the key format stays in one package; `msg` imports `internal/store` for this one read.
7. **The 32KB pull page stays counted on stored BSON** (plan 1 minor 2): the encoded response is smaller, so it stays under 32,768 bytes (Review Focus 5).

## Not verified here

- `msg` on Redis Cluster and on the sharded MongoDB: plan 6 (Tier 2).
- `OWNER_MISSING` recovery end to end (triggered Reconcile, SDK resend): plan 2b.
- Gateway memory with 16 requests in flight per connection at 200k connections: plan 6.

## Execution Notes

**2026-12-01**, executed inline (superpowers:executing-plans) on `feat/sp2-2a`, one fresh reviewer over the whole branch at the end.

**Commits:** `e901244` and `0a726cc` (Task 1; the second regenerates the protos with the pinned protoc 33.1), `3e4db4e` (Task 2), `619d86c` (Task 3), `da88cdc` (Task 4), then this record (Task 5).

**Test runs:**
- `go test -race ./internal/msg/`: all pass; the two MongoDB tests skip without `GOIM_MONGO_URI` and pass on the local replica set (`TestSendAndPullThroughTheService`, `TestFullPullPageFitsTheResponseLimit`).
- `go test -race -count=3 ./internal/gateway/`: `ok` (57s), so the blocking-fake forwarding tests are stable on 2 cores.
- The built `msg` binary on the local replica set: indexes made, `/readyz` 200, SIGTERM exits 0.
- Task 5 Step 2: `make test` passes; `make test-local` passes in 95s; `make test-race-suite` passes in 284s (the gateway binary with a `msg` target nobody serves still logs in and reconciles); `go vet ./...` is clean.

**Decisions made while executing:**
- The system `protoc` (3.21.12) is first on `PATH`; `make proto` needs `PROTOC=~/.local/protoc/bin/protoc` (33.1) to keep the generated files byte for byte.
- `TestSlotOwner` does not check that no Redis command ran for a bad uid: `testredis` may be a real Redis. The code validates before the `HGET`.
- `cmd/msg` also refuses `-retention` ≤ 0 (a zero retention would expire every message at once).
- `forwardDone` takes the result label (`ok` or `unavailable`) as an extra argument, for `msg_requests_total{result}`.
- Forwarded-call goroutines are not tracked by the gateway's wait group; `Stop` cancels their context, and their reply finds the loop shut down.
- Task 3's `make test-mongo-local` run was replaced by the binary smoke run above; the full MongoDB suite ran in Task 5 (`make test-local`).

**Final review** (fresh reviewer): 0 critical, 0 important, 5 minor, all deferred. Verdict: ready to merge.
1. In `TestReplyAfterCloseIsDropped` the "no frame after the close" check cannot fail, because the fake link drops frames after a close; the `dropped` counter carries the proof. The branch where the connection was already untracked is not tested.
2. Two full `PULL_RESP` frames (each body about 32.1KB, plus 26 bytes of frame overhead) leave only about 1KB of the 65,541-byte outbound cap for acks. A slow client can be closed as `slow_consumer` until plan 4a raises the cap.
3. SP1's Login `Busy` also echoes the `req_id`, and closes. **Plan 2b must decide by state:** a `Busy` after Login OK refuses one request; a `Busy` before it ends the connection.
4. The ownership cache sweep holds its one mutex over up to 1,000,000 entries once per second. Shard it or sweep in chunks if Tier 2 shows send p99 spikes.
5. The gateway's `rpc_seconds` help text still says "Gateway → Logic"; it now also times `msg` calls.

**Not verified here:** see *Not verified here* above.
