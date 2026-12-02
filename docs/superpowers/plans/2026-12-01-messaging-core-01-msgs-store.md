# Plan 1: MongoDB Test Setup and the `msgs` Store — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A local one-node MongoDB replica set for tests (no Docker), and `internal/msgstore` with the `msgs` collection: conversation IDs, indexes, the send transaction (dedup, head `$inc`, monotonic `ts`, `NOT_MEMBER`), `Pull` with the `join` bound, and the `fanned` flag.

**Architecture:** `scripts/mongo-fetch.sh` installs a pinned `mongod`; `scripts/mongo-local.sh` starts it as a one-node replica set, initiates it with a small Go helper, and runs a command with `GOIM_MONGO_URI` set. `internal/testmongo` gives each test a fresh database, and skips when `GOIM_MONGO_URI` is unset, so `make test` stays Mongo-free. `internal/msgstore` is a library only: no service, no RPC, no `uconv` (plans 2a and 3). Nothing outside tests uses it yet.

**Tech Stack:** Go 1.27.1; `go.mongodb.org/mongo-driver/v2` v2.10.1 (new in `go.mod`); MongoDB 8.3.17 (Linux x86-64, Ubuntu 24.04 build); bash.

**Spec:** `docs/superpowers/specs/2026-11-30-messaging-core-design.md` (*the spec*): *Data model* (`msgs` only), *Send path* steps 2–3, *Why order is safe*, *Gaps*, *Sync, pull and read position* (Pull only), *Verification* (dev machine). Roadmap: `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md`, row 1 and choices M1, M2, M3, M5, M6, M13, M14.

## Global Constraints

- MongoDB: every write uses write concern `majority`; every read that answers a client uses read concern `majority` (spec, *Data model*). Transactions: read concern `snapshot`, write concern `majority`.
- `mongod`: 8.3.17, `https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-ubuntu2404-8.3.17.tgz`, SHA-256 `20d3027283f08569ac95042b43d3cb52ac1c3b092e5af07273ab7c89378af8fa` (checked against the published `.sha256` file on 2026-12-01). On macOS, the `mongod` on `PATH` is used (M2).
- Local replica set: one node, `127.0.0.1`, port `GOIM_MONGO_PORT` (default **27717**), set name `rs0`, `--wiredTigerCacheSizeGB 0.25`, data in a temporary directory removed at the end (M2). No Docker on the dev machine.
- Driver: `go.mongodb.org/mongo-driver/v2` v2.10.1 (M1).
- Package rule (M3): `internal/msgstore` holds every MongoDB access of the messaging core; only tests import it in this plan.
- Conversation IDs (spec, *Data model*; M5, M6): one-to-one `s:<appid>:<uidA>:<uidB>` with `uidA < uidB` (byte order), the two uids different; group `g:<appid>:<24 lowercase hex>` (a MongoDB ObjectID). `uid` matches `^[A-Za-z0-9_-]{1,64}$` (`session.ValidUID`), `appid` matches `^[A-Za-z0-9_.-]{1,64}$`. Neither contains `:`.
- Limits: `body` at most **6,144 bytes** (6KB); `cmid` 1 to **64 bytes**; a pull response at most **32,768 bytes** (32KB) of messages; retention **30 days** (`exp = ts + 30d`), configurable.
- `seq` starts at 1; the head document has `seq: 0`. `ts` is milliseconds since the Unix epoch.
- Commits: STE style (`commit-message-style`), with the attribution line the session gives.

## Review Focus

The inputs most likely to bite a user that the spec implies but does not spell out. Each one has a test in the task named.

1. **Two first sends to a new one-to-one conversation at the same time.** Both upsert the head. Expected: both succeed, with `seq` 1 and 2, and there is one head. → Task 3, `TestConcurrentFirstSendsShareOneHead`.
2. **Two resends with the same `cmid` at the same time** (a client retry that crosses its first try). Expected: one stored message, and both calls return its `seq`. → Task 3, `TestConcurrentDuplicateSendsStoreOnce`.
3. **The `msg` pod's clock goes back** (an NTP step, or a pod with a slow clock). Expected: `ts` never decreases with `seq`, so expiry still removes the oldest `seq`s first. → Task 3, `TestTimestampNeverDecreases`.
4. **A conversation ID from another appid**, used by a uid that is a member there. Expected: `NOT_MEMBER` for both send and pull; the appids never mix. → Task 3, `TestSendToAnotherAppidsConversationIsNotMember`; Task 4, `TestPullOtherAppidIsNotMember`.
5. **Large messages and the 32KB pull cap.** Six 6KB messages are more than 32KB. Expected: a pull returns whole messages only, sets `more`, and always returns at least one message when one is there, so a client loop always makes progress. → Task 4, `TestPullStopsAtTheByteCap`.

---

## File Structure

| File | Task | Responsibility |
|---|---|---|
| `scripts/mongo-fetch.sh` | 1 | Download and check the pinned `mongod` into `.cache/mongodb/bin` |
| `scripts/mongo-local.sh` | 1 | Run a command against a local one-node replica set |
| `internal/testmongo/rsinit/main.go` | 1 | Initiate the one-node replica set and wait for a primary (used by the script) |
| `internal/testmongo/testmongo.go`, `testmongo_test.go` | 1 | Per-test database; skip without `GOIM_MONGO_URI` |
| `Makefile` | 1 | `mongod`, `test-mongo-local` |
| `internal/session/session.go`, `session_test.go` | 2 | Export `ValidAppID` |
| `internal/msgstore/conv.go`, `conv_test.go` | 2 | Conversation IDs |
| `internal/msgstore/store.go`, `store_test.go` | 2 | `Config`, `Store`, documents, `EnsureIndexes`, errors |
| `internal/msgstore/send.go`, `send_test.go` | 3 | The send transaction |
| `internal/msgstore/pull.go`, `pull_test.go` | 4 | `Pull`, `MarkFanned` |
| `internal/msgstore/helpers_test.go` | 2 | Test helpers shared by the store tests |
| `README.md`, roadmap, this plan | 5 | Record |

---

### Task 1: Local MongoDB and `internal/testmongo`

**Files:**
- Create: `scripts/mongo-fetch.sh`, `scripts/mongo-local.sh`, `internal/testmongo/rsinit/main.go`, `internal/testmongo/testmongo.go`, `internal/testmongo/testmongo_test.go`
- Modify: `Makefile`, `go.mod`, `go.sum`

**Interfaces:**
- Consumes: nothing.
- Produces:
  - `make mongod`; `make test-mongo-local` (runs `go test -race -count=1 ./...` with `GOIM_MONGO_URI` set).
  - `MONGOD` make variable: `mongod` on `PATH`, else `$(CURDIR)/.cache/mongodb/bin/mongod` (as `REDIS_SERVER`).
  - `testmongo.Real() bool` — `GOIM_MONGO_URI` is set.
  - `testmongo.Require(t testing.TB)` — skips with `"needs a real mongod: set GOIM_MONGO_URI (make test-mongo-local)"` when not `Real()`.
  - `testmongo.DB(t testing.TB) *mongo.Database` — calls `Require`; connects to `GOIM_MONGO_URI` (2s ping timeout, `t.Fatalf` naming the URI and `make test-mongo-local` on failure); returns a database named `t_<12 hex>` that no other test uses; at cleanup drops it and disconnects.

- [ ] **Step 1: Write `scripts/mongo-fetch.sh [PREFIX]`** (default `.cache/mongodb`), in the style of `scripts/redis-build.sh`:
  - Exits 0 at once when `PREFIX/bin/mongod --version` prints `db version v8.3.17`.
  - Refuses (exit 2, one line on stderr) when `uname -s` is not `Linux` or `uname -m` is not `x86_64`: "on macOS install mongod (brew install mongodb-community) and put it on PATH".
  - Downloads the Global Constraints URL with `curl -fsSL --retry 3` to a temporary directory, checks the SHA-256 (`sha256sum -c`), extracts only `*/bin/mongod` into `PREFIX/bin`, and prints `mongod 8.3.17: <path>`. The temporary directory is removed on exit. The tarball is about 104MB.

- [ ] **Step 2: Write `internal/testmongo/rsinit/main.go`** — `go run ./internal/testmongo/rsinit -addr 127.0.0.1:27717 -set rs0`:
  - Connects with `directConnection=true`; runs `replSetInitiate` with one member `{_id: 0, host: <addr>}`. The error code 23 (`AlreadyInitialized`) is success.
  - Polls `hello` every 100ms until `isWritablePrimary` is true; gives up after 30s (exit 1 with the last error).

- [ ] **Step 3: Write `scripts/mongo-local.sh MONGOD COMMAND...`**, in the style of `scripts/redis-local.sh`:
  - Exit 2 when `MONGOD` is not executable ("make mongod") or the port is in use ("pick another with GOIM_MONGO_PORT").
  - Starts `MONGOD --replSet rs0 --bind_ip 127.0.0.1 --port $port --dbpath $dir/db --wiredTigerCacheSizeGB 0.25 --logpath $dir/mongod.log` in the background; a trap stops it (`kill`, then `wait`) and removes `$dir`.
  - Runs `go run ./internal/testmongo/rsinit -addr 127.0.0.1:$port -set rs0`; on failure prints the last 20 lines of `mongod.log` and exits 2.
  - Prints `mongo-local: mongod <version> replica set rs0 at 127.0.0.1:<port>`, then runs the command with `GOIM_MONGO_URI=mongodb://127.0.0.1:$port/?replicaSet=rs0`; its exit code is the script's.

- [ ] **Step 4: Add to `Makefile`** (with comments in the file's style; add both to `.PHONY`):
  - `export GOIM_MONGO_PORT ?= 27717` beside the Redis ports.
  - `MONGOD ?= $(or $(shell command -v mongod 2>/dev/null),$(CURDIR)/.cache/mongodb/bin/mongod)`.
  - `mongod:` → `scripts/mongo-fetch.sh .cache/mongodb`.
  - `test-mongo-local:` → `scripts/mongo-local.sh $(MONGOD) go test -race -count=1 ./...`.

- [ ] **Step 5: Write the failing test** `internal/testmongo/testmongo_test.go`:

```go
// A transaction commits: the local mongod is a replica set, which
// transactions need (spec, Verification).
func TestReplicaSetRunsATransaction(t *testing.T) {
	db := DB(t)
	// in a session: WithTransaction inserts {_id: 1} into "probe";
	// then FindOne({_id: 1}) on "probe" finds it.
}

// Two DB calls in one test give two different database names.
func TestDBNamesAreUnique(t *testing.T) { /* DB(t).Name() != DB(t).Name() */ }
```

- [ ] **Step 6: Run it to see it fail**

Run: `go test ./internal/testmongo/`
Expected: build failure (`DB` undefined).

- [ ] **Step 7: Implement `internal/testmongo/testmongo.go`** (package comment in the style of `internal/testredis`), then add the driver: `go get go.mongodb.org/mongo-driver/v2@v2.10.1 && go mod tidy`.

- [ ] **Step 8: Verify**

Run: `make mongod && make test-mongo-local 2>&1 | tail -5` and `go test ./internal/testmongo/ -v -run . 2>&1 | grep -c SKIP`
Expected: the first prints `mongod 8.3.17` and `mongo-local: mongod 8.3.17 replica set rs0`, and every package `ok` (no FAIL). The second prints `2` (without `GOIM_MONGO_URI` both tests skip). Then `make test` passes.

- [ ] **Step 9: Commit**

```bash
git add scripts/mongo-fetch.sh scripts/mongo-local.sh internal/testmongo Makefile go.mod go.sum
git commit   # subject: "test: run store tests on a local MongoDB replica set"
```

---

### Task 2: Conversation IDs and the store skeleton

**Files:**
- Modify: `internal/session/session.go`, `internal/session/session_test.go`
- Create: `internal/msgstore/conv.go`, `conv_test.go`, `store.go`, `store_test.go`, `helpers_test.go`

**Interfaces:**
- Consumes: `testmongo.DB` (Task 1), `session.ValidUID`.
- Produces:

```go
// internal/session
func ValidAppID(appid string) error // appidRe; SlotField uses it

// internal/msgstore — conv.go
const (TypeSingle = "single"; TypeGroup = "group")
type Conv struct {
	ID    string
	AppID string
	Type  string    // TypeSingle or TypeGroup
	UIDs  [2]string // TypeSingle only, UIDs[0] < UIDs[1]
	Group string    // TypeGroup only: 24 lowercase hex
}
func SingleConv(appid, a, b string) (string, error) // ErrBadRequest: bad appid or uid, a == b
func GroupConv(appid string, id bson.ObjectID) (string, error)
func ParseConv(id string) (Conv, error)              // ErrBadRequest on any other form
func (c Conv) Has(uid string) bool                    // TypeSingle: uid is one of UIDs; TypeGroup: false

// internal/msgstore — store.go
var (
	ErrBadRequest = errors.New("msgstore: bad request")
	ErrTooLarge   = errors.New("msgstore: too large")
	ErrNotMember  = errors.New("msgstore: not a member")
)
type Config struct {
	Retention    time.Duration // exp = ts + Retention; default 30 * 24h
	MaxBody      int           // default 6144
	MaxCmid      int           // default 64
	MaxPullBytes int           // default 32768
	MaxPullLimit int           // default 100; also the limit when a request gives 0 or less
}
func DefaultConfig() Config
type Store struct { /* msgs *mongo.Collection; cfg Config; now func() time.Time */ }
func New(db *mongo.Database, cfg Config) *Store // "msgs", write concern majority, read concern majority; now = time.Now
func (s *Store) EnsureIndexes(ctx context.Context) error
const (KindUser = "user"; KindSystem = "system")
type Message struct {
	Conv    string    `bson:"conv"`
	Seq     int64     `bson:"seq"`
	From    string    `bson:"from"`
	FromDev string    `bson:"from_dev"`
	Cmid    string    `bson:"cmid,omitempty"` // empty for KindSystem
	Kind    string    `bson:"kind"`
	Body    []byte    `bson:"body"`
	TS      int64     `bson:"ts"`
	Fanned  bool      `bson:"fanned"`
	Exp     time.Time `bson:"exp"`
}
type head struct { // seq: 0; unexported, plan 5 writes group heads
	Conv    string           `bson:"conv"`
	Seq     int64            `bson:"seq"`
	Next    int64            `bson:"next"`
	LastTS  int64            `bson:"last_ts"`
	Type    string           `bson:"type"`
	Members map[string]int64 `bson:"members"` // uid → join
	Owner   string           `bson:"owner,omitempty"`
	MVer    int64            `bson:"mver"`
}
```

- Test helpers (`helpers_test.go`): `newStore(t) *Store` (`testmongo.DB`, `DefaultConfig`, `EnsureIndexes`); `putGroupHead(t, s, conv string, members map[string]int64)` inserts a group head with `next: 0`, `mver: 1`, `owner` = the lowest uid. Plan 5 adds group creation; until then group tests use this helper.

- [ ] **Step 1: Write the failing tests**

`session_test.go`: `TestValidAppID` — `"app.x-1_"` passes; `""`, a 65-byte string, `"a:b"` and `"a b"` fail.

`conv_test.go` (no MongoDB):
- `TestSingleConvSortsTheUIDs`: `SingleConv("app", "bob", "alice")` == `SingleConv("app", "alice", "bob")` == `"s:app:alice:bob"`.
- `TestSingleConvRejects`: same uid twice, bad uid (`"a:b"`), bad appid (`""`) → `errors.Is(err, ErrBadRequest)`.
- `TestGroupConvForm`: `GroupConv("app", id)` == `"g:app:" + id.Hex()`.
- `TestParseConvRoundTrip`: `ParseConv` of both forms gives back `AppID`, `Type`, `UIDs` / `Group`.
- `TestParseConvRejects`: `""`, `"x:app:a:b"`, `"s:app:bob:alice"` (not sorted), `"s:app:a:a"`, `"s:app:a"`, `"g:app:XYZ"`, `"g:app:" + 24 uppercase hex`, a 4-part `g:` ID → `ErrBadRequest`.
- `TestConvHas`: single `Has` is true for both uids, false for a third; group `Has` is false.

`store_test.go` (MongoDB):
- `TestEnsureIndexesCreatesTheSpecIndexes`: after `EnsureIndexes` (called twice: idempotent), `msgs` lists the four spec indexes with these keys and options: unique `{conv: 1, seq: 1}`; unique `{conv: 1, from: 1, cmid: 1}` with partial filter `{kind: "user"}`; `{exp: 1}` with `expireAfterSeconds: 0`; `{fanned: 1, ts: 1}` with partial filter `{fanned: false}`.

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/session/ ./internal/msgstore/`
Expected: build failure (`ValidAppID`, `msgstore` undefined).

- [ ] **Step 3: Implement** `session.ValidAppID` (and use it in `SlotField`), `conv.go` and `store.go` as the Interfaces block gives. Index names are the driver's defaults. The package comment says: `msgstore` is the messaging core's only access path to MongoDB (M3); the gateway must never import it (the layer test comes in plan 2a).

- [ ] **Step 4: Verify**

Run: `go test -race ./internal/session/ ./internal/msgstore/` then `make test-mongo-local 2>&1 | grep -E 'msgstore|FAIL'`
Expected: both pass; the store test skips under the first command and runs under the second.

- [ ] **Step 5: Commit** — subject `feat: add msgstore conversation IDs and indexes`.

---

### Task 3: The send transaction

**Files:**
- Create: `internal/msgstore/send.go`, `internal/msgstore/send_test.go`

**Interfaces:**
- Consumes: Task 2.
- Produces:

```go
type SendReq struct {
	AppID   string // the connection's appid
	From    string // sender uid
	FromDev string // sender device_id
	Conv    string // a conversation ID; the service (plan 2a) builds it from to_uid with SingleConv
	Cmid    string
	Body    []byte
}
type SendResult struct {
	Seq    int64
	TS     int64
	Dup    bool  // a message with this {conv, from, cmid} was already stored; Seq, TS, Fanned are its own
	Fanned bool  // the stored message's fanned flag (false for a new message)
	MVer   int64 // the head's mver at this seq; 0 when Dup (see Open points)
	Type   string
}
func (s *Store) Send(ctx context.Context, r SendReq) (SendResult, error)
```

Errors: `ErrBadRequest` (bad conv, `ParseConv` fails; empty `From` or a `From` that fails `ValidUID`; `Cmid` empty or above `MaxCmid` bytes); `ErrTooLarge` (`len(Body) > MaxBody`); `ErrNotMember` (the conv's appid is not `AppID`; a single conv whose `Has(From)` is false; a group with no head or without `From` in `members`). Validation happens before any database call. Any other error is the driver's, wrapped with `%w` (plan 2a maps it to `UNAVAILABLE`).

**The transaction** (one session, `WithTransaction`, read concern `snapshot`, write concern `majority`; spec *Send path* step 2):
1. `FindOne {conv, from, cmid, kind: "user"}`. Found → return it as a `Dup` result (no write).
2. `FindOneAndUpdate` on `{conv, seq: 0}` with `ReturnDocument: After`, projecting `next`, `last_ts`, `mver`, `type`:
   - update `{$inc: {next: 1}, $max: {last_ts: now}}`, `now = s.now().UnixMilli()`;
   - single: `upsert: true`, plus `$setOnInsert: {type: "single", members: {<uidA>: 0, <uidB>: 0}, mver: 0}`;
   - group: filter adds `"members.<from>": {$exists: true}`, `upsert: false`; no document → `ErrNotMember` (the transaction aborts, so `next` is not used up).
3. `InsertOne` the message: `seq = next`, `ts = last_ts` (the value after `$max`, so `ts = max(now, previous last_ts)`), `kind: "user"`, `fanned: false`, `exp = time.UnixMilli(ts).Add(Retention)`.

A duplicate-key error (code 11000) from step 2 or 3 means a concurrent send won a race (the first head upsert, or the same `cmid`): run the whole transaction again, at most 3 times in total, so the next try sees the winner (a dedup hit, or the existing head). `WithTransaction` already retries the transient write conflicts that serialize concurrent sends on the head.

- [ ] **Step 1: Write the failing tests** in `send_test.go` (MongoDB; uids from `testredis.UID()`-style random names so no test needs cleanup — add `uid()` to `helpers_test.go`, 12 hex chars after a `u`):
- `TestSendAssignsConsecutiveSeqs`: three sends to a new single conv → `Seq` 1, 2, 3; `Dup` false; the head has `next: 3`, `type: "single"`, both uids at 0 in `members`, `mver: 0`; each message has `fanned: false`, `kind: "user"`, `exp` = `ts` + 30 days (to the millisecond).
- `TestSendDedupReturnsTheSameSeq`: send `cmid "c1"`, then a different body with `cmid "c1"` → the second returns `Dup: true` and the first's `Seq` and `TS`; the collection holds one message for that cmid; the head's `next` is still 1. The same `cmid` from the other uid in the same conv is a new message (`Seq` 2).
- `TestConcurrentDuplicateSendsStoreOnce` (Review Focus 2): 8 goroutines send the same `{conv, from, cmid}` to a new conv → all return the same `Seq` (1), exactly 7 have `Dup: true`, one message stored, `next` is 1.
- `TestConcurrentFirstSendsShareOneHead` (Review Focus 1): 8 goroutines, 8 different cmids, to a new single conv → no error; the `Seq`s are exactly 1..8; one head document.
- `TestTimestampNeverDecreases` (Review Focus 3): `s.now` returns T, then T − 5s, then T + 1ms → `TS`s are T, T, T + 1ms.
- `TestGroupSendNeedsMembership`: with `putGroupHead(conv, {a: 1, b: 1})`, `a` sends → `Seq` 1, `MVer` 1, `Type` "group"; `c` sends → `ErrNotMember`, and the head's `next` is still 1. A send to a group conv with no head → `ErrNotMember`.
- `TestSendToAnotherAppidsConversationIsNotMember` (Review Focus 4): a single conv of appid `"app1"` holding the sender, sent with `AppID: "app2"` → `ErrNotMember`; nothing stored.
- `TestSingleSendByAThirdUserIsNotMember`: a single conv `s:app:a:b` sent by `c` → `ErrNotMember`; no head is created.
- `TestSendRejectsBadInput`: `Body` of 6,145 bytes → `ErrTooLarge` (6,144 bytes passes); `Cmid` of 65 bytes, empty `Cmid`, `Conv` `"nope"` → `ErrBadRequest`.

- [ ] **Step 2: Run them to see them fail**

Run: `make test-mongo-local 2>&1 | grep -E 'msgstore'`
Expected: build failure (`Send` undefined).

- [ ] **Step 3: Implement `Send`** in `send.go` as above.

- [ ] **Step 4: Verify**

Run: `scripts/mongo-local.sh "$(command -v mongod || echo .cache/mongodb/bin/mongod)" go test -race -count=3 ./internal/msgstore/`
Expected: `ok` on three runs in a row, which shows the concurrent tests are stable on 2 cores.

- [ ] **Step 5: Commit** — subject `feat: store a message in one transaction with dedup`.

---

### Task 4: Pull and the `fanned` flag

**Files:**
- Create: `internal/msgstore/pull.go`, `internal/msgstore/pull_test.go`

**Interfaces:**
- Consumes: Tasks 2, 3.
- Produces:

```go
type PullReq struct {
	AppID    string
	UID      string
	Conv     string
	AfterSeq int64 // below 0 counts as 0
	Limit    int   // 0 or less, or above MaxPullLimit: MaxPullLimit
}
type PullResult struct {
	Msgs []Message // in seq order
	More bool      // messages after the last one returned exist
}
func (s *Store) Pull(ctx context.Context, r PullReq) (PullResult, error)
func (s *Store) MarkFanned(ctx context.Context, conv string, seq int64) error // $set fanned: true on {conv, seq}; seq 0 → ErrBadRequest
```

**Pull** (spec, *Pull*; read concern `majority` on both reads):
1. Validation as `Send`: `ParseConv`, the appid, `ValidUID(UID)` → `ErrBadRequest` / `ErrNotMember`.
2. Read the head `{conv, seq: 0}` projecting `members.<uid>`. Group: no head, or no entry → `ErrNotMember`. Single: `Has(UID)` false → `ErrNotMember`; no head yet → an empty result, no error (no message was sent yet).
3. `from = max(AfterSeq, join − 1)`. `Find {conv, seq: {$gt: from}}`, sort `{seq: 1}`, limit `Limit + 1`.
4. Add messages in order while the sum of their BSON sizes (`bson.Raw` length of each document as read) stays at or below `MaxPullBytes`; the first message is always added. `More` is true when a message was left out, by the byte cap or the limit.

`Pull` does not use the `exp` field: a message past its `exp` that the TTL monitor has not removed yet (it runs every 60s) is returned; that is harmless.

- [ ] **Step 1: Write the failing tests** in `pull_test.go`:
- `TestPullReturnsMessagesAfterSeq`: 5 sends; `Pull{AfterSeq: 2}` → `Seq` 3, 4, 5 with their `From`, `FromDev`, `Cmid`, `Body`, `TS`; `More` false. `Pull{AfterSeq: 0, Limit: 2}` → 1, 2 and `More` true. `AfterSeq: -7` acts as 0.
- `TestPullStopsAtTheByteCap` (Review Focus 5): 6 sends of 6,144-byte bodies → `Pull{}` returns 5 whole messages (5 × ~6.3KB ≤ 32KB < 6 ×) and `More` true; a second pull after the fifth returns the sixth, `More` false. With `MaxPullBytes` set to 100 in the test's `Config`, a pull still returns 1 message and `More` true.
- `TestPullHonoursJoin`: `putGroupHead(conv, {a: 1, b: 4})`, 6 sends by `a` → `b`'s `Pull{AfterSeq: 0}` returns `Seq` 4, 5, 6; `a`'s returns 1–6.
- `TestPullByANonMemberIsNotMember`: group without `c` → `ErrNotMember`; single `s:app:a:b` pulled by `c` → `ErrNotMember`; a group conv with no head → `ErrNotMember`.
- `TestPullOtherAppidIsNotMember` (Review Focus 4): the conv of appid `"app1"`, pulled with `AppID: "app2"` by a member → `ErrNotMember`.
- `TestPullOfASingleConvWithNoMessages`: `Pull` by `a` on `s:app:a:b` before any send → empty `Msgs`, `More` false, no error.
- `TestMarkFanned`: after `MarkFanned(conv, 2)`, message 2 has `fanned: true` and messages 1 and 3 are still `false`; the `{fanned, ts}` partial index no longer counts message 2 (`CountDocuments {fanned: false, conv}` is 2).
- `TestPullDuringConcurrentSendsSeesNoGap` (spec, *Why order is safe*, *Verification*): a group with 4 senders; each sends 25 messages from its own goroutine; one puller loops `Pull{AfterSeq: last}` until it holds 100 messages (deadline 60s). Every pull result must start at `last + 1` and be consecutive; the final `Seq`s are 1..100. Fails with the first gap it sees.

- [ ] **Step 2: Run them to see them fail**

Run: `make test-mongo-local 2>&1 | grep -E 'msgstore'`
Expected: build failure (`Pull` undefined).

- [ ] **Step 3: Implement `Pull` and `MarkFanned`** in `pull.go` as above.

- [ ] **Step 4: Verify**

Run: `make test-mongo-local` (and the package with `-count=3` as in Task 3), then `make test` and `go vet ./...`.
Expected: all `ok`; under `make test` every msgstore store test skips and the conv tests pass.

- [ ] **Step 5: Commit** — subject `feat: pull messages after a seq from the join on`.

---

### Task 5: Record

**Files:**
- Modify: `README.md` (en and zh-CN *Development* sections), `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md`, this plan.

- [ ] **Step 1: README.** In the English block that starts "Needs Go 1.27. The race suite…" and in its zh-CN copy, add one line each: `make mongod` fetches a pinned MongoDB 8.3.17 (Linux x86-64; on macOS use the `mongod` on `PATH`), and `make test-mongo-local` runs every test against a local one-node replica set; no Docker.

- [ ] **Step 2: Run every suite this plan touches**

Run: `make test && make test-mongo-local && make test-redis-local && go vet ./...`
Expected: all pass. `make test-redis-local` shows the msgstore tests skipped (no `GOIM_MONGO_URI`).

- [ ] **Step 3: Roadmap.** Row 1: status `done (<date>, <last commit>)`, the file name in full.

- [ ] **Step 4: Execution Notes.** Append a section *Execution Notes* to this plan: the date, the commits, the test runs (with timings of `make test-mongo-local`), the final review's result, and anything left unverified (see *Not verified here*).

- [ ] **Step 5: Commit** — subject `docs: record plan 1 of the messaging core`.

---

## Open points for later plans

Found while writing this plan. None changes plan 1; each one is a decision for the plan named.

1. **Plan 3, the member list on a dedup hit and in Repair.** The spec takes the fan-out's member list from a cache keyed by `(conv, mver)`, and "a miss reads the head". On the live path `Send` returns the `mver` read in its transaction, so the list matches. On a dedup hit and in Repair, the head may already be at a newer `mver`, and its `members` no longer give the list at the message's `seq`. A proposal for plan 3: use the current head's members with `join ≤ seq`. A member added later has a larger `join` and is left out, as the spec wants. A member removed since then is left out too; that is safe, because the removal's own system message (fanned to that member, finished by Repair) sets their `last` above this `seq`. `SendResult.MVer` is therefore 0 on a dedup hit.
2. **Plan 3, `uconv` field paths.** An appid may contain `.` (`session.ValidAppID`). In `uconv`, `convs.<conv>` uses the conversation ID as a field name, and a `.` in a field path means a sub-document. Plan 3 must build the updates with `$getField` / `$setField` in its update pipeline (or an encoded key), not with dotted paths. The head's `members.<uid>` paths in this plan are safe: a uid has no `.`.
3. **Plan 2a, mapping errors.** `ErrBadRequest`, `ErrTooLarge` and `ErrNotMember` map to `BAD_REQUEST`, `TOO_LARGE` and `NOT_MEMBER`; any other `Send` or `Pull` error, including a context deadline, maps to `UNAVAILABLE`.

## Not verified here

- The sharded cluster (spec: single-shard transactions on the shard key `{conv: 1}`; the unique indexes start with it). The local replica set has no shards. Plan 6 runs the store on the Tier 2 host's sharded MongoDB.
- A primary failover during a transaction (plan 6 scenario).
- The TTL monitor's deletion at `exp`: the test checks the index and the `exp` value, not a deletion 30 days later.

## Execution Notes

**2026-12-01**, executed inline (superpowers:executing-plans) on `feat/sp2-1`, one fresh reviewer over the whole branch at the end.

**Commits:** `0186fda` (Task 1), `97c3969` (Task 2), `c5326be` (Task 3), `23a6edf` (Task 4), then this record (Task 5).

**Test runs:**
- `make test-mongo-local`: every package `ok`, about 110–117s on the 2-core dev box (the msgstore package itself about 5s).
- `go test -race -count=3 ./internal/msgstore/` on the local replica set: `ok` three runs in a row (Task 3 and Task 4).
- Task 5 Step 2 (`make test && make test-mongo-local && make test-redis-local && go vet ./...`): all pass, 284s in total. Without `GOIM_MONGO_URI` the 18 msgstore store tests skip and the conv tests run.
- Mutation checks: `$set` in place of `$max` on `last_ts` fails `TestTimestampNeverDecreases`.

**Decisions made while executing:**
- `go get` of the driver raised `golang.org/x/text` from v0.40.0 to v0.41.0 (the driver's minimum). Kept.
- The duplicate-key retry in `Send` (3 tries) is kept as written, but no test reaches it. With 1 try, the concurrent tests still pass 15 times in a row. On the replica set, concurrent first sends and same-`cmid` sends fail inside the transaction as a write conflict, which `WithTransaction` retries itself. Code 11000 never appears. Plan 6 shows whether a sharded cluster reports 11000.

**Final review** (fresh reviewer): 0 critical, 0 important, 5 minor, all deferred:
1. `Send` with no context deadline can keep retrying for up to `WithTransaction`'s 120s. Plan 2a must give every Send a deadline.
2. The 32KB pull cap counts the stored BSON (with `_id`, `conv`, `exp`, `fanned`), so a page is smaller than it could be. Revisit when plan 2a defines the response.
3. `TestPullDuringConcurrentSendsSeesNoGap` shows a failed sender as a 60s timeout, and its pull loop does not pause.
4. The duplicate-key retry also retries a `{conv, seq}` duplicate. That can happen only after a bad restore, and then it ends as `UNAVAILABLE`.
5. The README lines were not committed at review time (this record commits them).

Points the reviewer left to the executor, decided:
- The head update does not return `members.<sender>`, though spec step 2 lists it. The group filter checks membership exactly, and plan 3 reads the member list.
- `MVer` is 0 on a dedup hit, as Open point 1 proposes. Plan 3 decides.
- An empty body and a `cmid` that is not valid UTF-8 are accepted. Both store and read back unchanged; plan 2a's protobuf strings check UTF-8.
- A removed group member who resends an old `cmid` gets a dedup hit, because the spec puts dedup first.

**Not verified here:** see *Not verified here* above (sharded cluster, failover in a transaction, TTL deletion). Also not run: `mongo-fetch.sh` on macOS (it refuses by design) and on a machine without `sha256sum`.
