# Messaging Core Plan 6a — Tier 2 Foundation: Sharded MongoDB, `msg` in the Stack and in `make deploy` — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The Tier 2 scenarios of plan 6 get their foundation: a sharded MongoDB (2 shards × 3-member replica sets, 3 config servers, `mongos`) as local processes, `msg` in `scripts/stack.sh` beside SP1's Redis Cluster, Logic and gateways, a small end-to-end messaging probe, and `msg` with a one-node MongoDB replica set in `make deploy`. The Go tests that use MongoDB also run on a local sharded cluster, and a test counts the transactions `mongos` commits, so the store's single-shard transactions are proven before any load.

**Architecture:** Four tasks.
- **Sharded MongoDB for tests** (Task 1). `scripts/mongo-cluster.sh` (sourced) holds the layout and the bring-up, as `scripts/redis-cluster.sh` does for Redis (SP1 plan 6c1). `scripts/mongo-cluster-local.sh` runs a command against a local cluster; `make test-mongo-cluster-local` runs the MongoDB tests on it, one package at a time. `msgstore.EnsureIndexes` shards `msgs` by `{conv: 1}` and `uconv` by `{_id: "hashed"}` when it talks to `mongos`, so `msg` and the tests need no separate sharding step. `shards spread` puts chunks of both collections on both shards.
- **`msg` in the stack** (Task 2). `msg` gets `-gateway-addr-file` (4a review O6). `cmd/msgprobe` logs in two SDK clients and proves one inline and one pulled delivery. `STACK_MSG=1` makes `stack_up` start the sharded MongoDB and one `msg` process, wired to the gateways.
- **`msg` in `make deploy`** (Task 3). `scripts/deploy.sh` starts `mongod` (one-node replica set, data kept in `$GOIM_HOME/mongo`) and `msg`, before the gateway (plan 5 note: deploy `msg` before the gateway).
- **The Tier 2 run** (Task 4). A new scenario `msgstack` on the Tier 2 host: the full layout (3 members per set), pinned, probed, recorded. Then the MongoDB tests on a 3-member local cluster on the host, and the record.

**Tech Stack:** Go 1.27, `go.mongodb.org/mongo-driver/v2`, the pinned MongoDB 8.3.17 (`mongod` and now `mongos`, `make mongod`), bash 5.2 (`deploy.sh` stays bash 3.2-safe), python3, the pinned `redis-server` 7.4.11.

**Spec:** `docs/superpowers/specs/2026-11-30-messaging-core-design.md` (*the spec*): *Data model* (sharded cluster, shard keys `{conv: 1}` ranged and `{_id: "hashed"}`, majority writes), *Architecture* (`msg` dials gateways like Kick), *Verification* (Tier 2: at least 2 shards of 3-member replica sets and Redis Cluster), *Left to the builder* (sharding layout and chunk settings on the Tier 2 host). Roadmap: `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md`, row 6 and its split (6a is this plan), choices M2, M12, M13, M14. Sub-project 1's tooling this plan builds on: plan 6a1 (`stack.sh`, `lib.sh`, the `foundation` scenario), 6c1 (the Redis Cluster as local processes, `STACK_REDIS=cluster`), the single-node deploy plan (`2026-10-18-single-node-deploy.md`).

**Branch:** `feat/sp2-6` (from `main` `b8a12c5`).

**Runs where:** Tasks 1–3 run on the dev box (2 cores, 2GB, no Docker): every MongoDB set there has **1** member. Task 4 needs the Tier 2 host.

## Global Constraints

- Layout (spec, *Verification*): 2 shards (replica sets `s0`, `s1`), 3 members each; a config server replica set `cfg` of 3 members; one `mongos`. `STACK_MONGO_MEMBERS` / `GOIM_MONGO_MEMBERS` set the members per set: **3** on the Tier 2 host, **1** on the dev box (memory).
- Shard keys (spec, *Data model*): `msgs` `{conv: 1}` (ranged), `uconv` `{_id: "hashed"}`. Both unique indexes of `msgs` start with `conv`. Chunk size and balancer settings stay MongoDB's defaults. The stack spreads both collections over both shards once at bring-up (`shards spread`, decision 19): `msgs` is split at `{conv: "s:"}` (groups below, one-to-one above) and the upper chunk moves to the other shard.
- MongoDB stop: every `mongod` and `mongos` this plan starts gets a signaled-shutdown quiesce of 1s (`--setParameter shutdownTimeoutMillisForSignaledShutdown=1000`, `mongos`: `mongosShutdownTimeoutMillisForSignaledShutdown=1000`; both names are in the 8.3.17 binary). The default is 15s.
- Write concern `majority` and read concern `majority` are unchanged; nothing here touches the send path.
- Ports: the stack's MongoDB at `STACK_PORT_BASE + 40` (`mongos`), `+41..+43` (`cfg`), `+50..+52` (`s0`), `+60..+62` (`s1`); `msg` gRPC `+10`, admin `+11`. All below the gateways' `+100` and apart from the Redis Cluster's `+20..+35` and loadgen's `+5..+8`. The local test cluster: base `GOIM_MONGO_CLUSTER_PORT` (default **27720**) with the same offsets. `make deploy`: `mongod` `GOIM_PORT_BASE + 5`, `msg` gRPC `+6`, admin `+7`.
- `STACK_MSG` defaults to `0`: every SP1 scenario keeps its processes, its ports and its numbers. No SP1 check changes.
- No Docker, no root, on both machines (M2). The tarball of `make mongod` gives `mongod` and `mongos`; on macOS both come from the user's install on `PATH`.
- Start order: MongoDB, then Logic, then `msg`, then the gateways. Stop order: gateways, `msg`, Logic, devtoken, `mongos`, the `mongod`s, Redis.
- `make test`, `make test-local`, `make test-race-suite`, `go vet ./...` and `make test-scripts` stay green on the dev box. Timeouts honest for 2 cores: no assertion on a time below 100ms.
- Commits: STE style (imperative subject ~60 chars, short sentences, refs on their own line), ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

The inputs most likely to bite a user that the roadmap row implies but does not spell out. Each one has a test in the task named.

1. **A `STACK_DIR` used again** (a scenario rerun in the same directory, an aborted run). Expected: `stack_up` starts a fresh MongoDB (old data directories removed), as it does for the Redis Cluster's `nodes.conf`. → Task 2, `stack_msg_test.sh` check "up: a reused STACK_DIR starts fresh".
2. **A leftover `mongod` holds a stack port.** Expected: `stack_up` refuses and names the port before it starts anything, as for every other port. → Task 2, check "ports: a busy MongoDB port refuses".
3. **A second `msg`, or a restarted one, runs `EnsureIndexes` on collections that are already sharded.** Expected: no error and no change. → Task 1, `TestEnsureIndexesShardsTheCollections` (calls it twice).
4. **`make deploy` after `make deploy-down`** (the normal daily cycle). Expected: the replica set is already initiated (no error), the messages stored before are still there, and a new probe passes. → Task 3, `deploy_test.sh` checks "up: restart keeps the messages" and "up: probe after restart".
5. **`make deploy` with a new `GOIM_PORT_BASE`** (a user moves the node off a busy port). Expected: the replica set's stored member address follows the new port, and the messages stored before are still there. → Task 3, check "up: a new port base keeps the messages".
6. **A machine without `mongod`** (a fresh macOS, or Ubuntu without `make mongod`). Expected: `make deploy` refuses at once with an install hint, before it builds or starts anything. → Task 3, check "preflight: no mongod names the fix".

---

## File Structure

| File | Task | Responsibility |
|---|---|---|
| `scripts/mongo-fetch.sh` | 1 | keep `bin/mongos` beside `bin/mongod` |
| `scripts/mongo-cluster.sh` (new, sourced) | 1, 2 | layout, `mongod`/`mongos` arguments, bring-up with a start callback |
| `scripts/mongo-cluster-local.sh` (new) | 1 | a local cluster around a command (`GOIM_MONGO_URI`, `GOIM_MONGO_SHARDED=1`) |
| `internal/testmongo/rsinit/main.go`, `main_test.go` | 1, 3 | `-members`, `-configsvr`; wait for a whole set; a one-member set follows a moved port (Task 3) |
| `internal/testmongo/shards/main.go`, `main_test.go` (new) | 1 | `shards add` (addShard), `shards spread` and `shards info` (layout JSON) |
| `internal/testmongo/testmongo.go`, `testmongo_test.go` | 1 | `Sharded()`, `SpreadChunks` |
| `internal/msgstore/store.go`, `store_test.go`, `shard_test.go` (new) | 1 | `EnsureIndexes` shards both collections on `mongos`; transactions are single-shard |
| `Makefile` | 1, 2, 3, 4 | `test-mongo-cluster-local`; `test-scripts` gets `stack_msg_test.sh` and `GOIM_MONGOD`; `deploy` gets `GOIM_MONGOD`; scenario list |
| `scripts/tier2/lib.sh`, `lib_test.sh` | 4 | the `msg` CPU set in `t2_cpusets_json` and `t2_clock_summary` |
| `internal/msg/notify.go`, `notify_test.go` | 2 | `FileDial` |
| `cmd/msg/main.go`, `main_test.go` | 2 | `-gateway-addr-file` |
| `cmd/msgprobe/main.go`, `main_test.go` (new) | 2 | the end-to-end messaging probe |
| `scripts/stack.sh` | 2 | `STACK_MSG`, MongoDB and `msg` processes, helpers |
| `scripts/stack_msg_test.sh` (new) | 2 | a real stack with `msg` on the dev box |
| `scripts/deploy.sh`, `scripts/deploy_test.sh`, `README.md` | 3 | `mongod` and `msg` in the single-node deploy |
| `scripts/tier2/msgstack.sh` (new) | 4 | the Tier 2 scenario |

---

### Task 1: A sharded MongoDB for the tests

Runs on the dev box (1 member per set). Nothing here needs the Tier 2 host.

**Files:**
- Modify: `scripts/mongo-fetch.sh`, `internal/testmongo/rsinit/main.go`, `internal/testmongo/testmongo.go`, `internal/msgstore/store.go:80-96`, `Makefile`
- Create: `scripts/mongo-cluster.sh`, `scripts/mongo-cluster-local.sh`, `internal/testmongo/shards/main.go`
- Test: `internal/testmongo/rsinit/main_test.go` (new), `internal/testmongo/shards/main_test.go` (new), `internal/testmongo/testmongo_test.go`, `internal/msgstore/store_test.go`, `internal/msgstore/shard_test.go` (new)

**Interfaces:**
- Consumes: `testmongo.DB`, `testmongo.Require`, `msgstore.New`, `Store.EnsureIndexes` (plan 1); `scripts/redis-local.sh` (SP1).
- Produces (Task 2 and the later sub-plans use them):

```go
// internal/testmongo
func Sharded() bool // GOIM_MONGO_SHARDED == "1": GOIM_MONGO_URI names a mongos

// SpreadChunks: for <db>.msgs and <db>.uconv (both sharded), when every chunk
// is on one shard, split at the middle (msgs: {conv: "s:"}, the bound between
// group and one-to-one IDs; uconv: {_id: NumberLong(0)}, the middle of the
// hashed range; no split when it is already a chunk bound) and move the chunk
// that starts there to the other shard (moveRange). Nothing when both shards
// already hold chunks of the collection, so a second call changes nothing.
func SpreadChunks(ctx context.Context, c *mongo.Client, db string) error

// internal/testmongo/rsinit (command)
//   rsinit -addr HOST:PORT -set NAME [-members HOST:PORT,...] [-configsvr]
func replConfig(set string, members []string, configsvr bool) bson.D

// internal/testmongo/shards (command)
//   shards add    -mongos HOST:PORT NAME/HOST:PORT[,HOST:PORT...]...
//   shards spread -mongos HOST:PORT -db DB    # testmongo.SpreadChunks
//   shards info   -mongos HOST:PORT -db DB    # one JSON object on stdout
func parseShard(arg string) (name string, hosts []string, err error)
type Info struct {
	Shards      map[string][]string `json:"shards"`      // shard name → member hosts
	Collections map[string]Coll     `json:"collections"` // "msgs", "uconv"; absent: not sharded
}
type Coll struct {
	Key    string         `json:"key"`    // "conv:1", "_id:hashed" (field:value, in order)
	Chunks map[string]int `json:"chunks"` // shard name → chunk count
}

// internal/msgstore: EnsureIndexes keeps its signature; on mongos, after the
// indexes, it runs shardCollection <db>.msgs {conv: 1} and <db>.uconv
// {_id: "hashed"}. {conv: 1, seq: 1} supports the msgs key, so no conv_1
// index is made.
```

```bash
# scripts/mongo-cluster.sh (sourced)
mongo_cluster_layout MEMBERS
#   one line per process, "NAME ROLE SET OFFSET", in start order:
#   mongo-cfg-J config cfg 1+J; mongo-s0-J shard s0 10+J; mongo-s1-J shard s1 20+J
#   (J = 0..MEMBERS-1); last: mongos mongos - 0
mongo_cluster_up MONGOD BIN BASE MEMBERS CACHE_GB DIR START
#   MONGOD: the mongod binary (mongos is beside it); BIN: a directory with
#   the built rsinit and shards; ports BASE + OFFSET; data in DIR/NAME
#   (removed and made fresh); START: a function called as START NAME CMD...
#   that launches one process in the background. Starts every mongod, runs
#   rsinit for cfg, s0, s1, starts mongos (--configdb cfg/<cfg hosts>), runs
#   shards add for s0 and s1. Returns 1 (with a message on stderr) on any failure.
#   Every mongod and mongos gets the 1s signaled-shutdown quiesce (Global Constraints).
mongo_cluster_uri BASE   # mongodb://127.0.0.1:BASE/
```

- [ ] **Step 1: Write the failing tests**

`internal/testmongo/rsinit/main_test.go`:

```go
func TestReplConfig(t *testing.T) {
	got := replConfig("s0", []string{"127.0.0.1:1", "127.0.0.1:2", "127.0.0.1:3"}, false)
	// want: {_id: "s0", members: [{_id: 0, host: "127.0.0.1:1"}, {_id: 1, ...}, {_id: 2, ...}]}, no configsvr field
	cfg := replConfig("cfg", []string{"127.0.0.1:4"}, true)
	// want: {_id: "cfg", configsvr: true, members: [{_id: 0, host: "127.0.0.1:4"}]}
}
```

`internal/testmongo/shards/main_test.go`:

```go
func TestParseShard(t *testing.T) {
	// "s0/127.0.0.1:1,127.0.0.1:2" → "s0", ["127.0.0.1:1", "127.0.0.1:2"], nil
	// "s0" , "/127.0.0.1:1", "s0/" → an error naming the argument
}

// On the local cluster (skips unless testmongo.Sharded()): after a store's
// EnsureIndexes and SpreadChunks in a fresh database, info lists 2 shards,
// both collections, and chunks of each collection on each shard.
func TestInfoOnTheLocalCluster(t *testing.T) {
	// db := testmongo.DB(t); msgstore.New(db, msgstore.DefaultConfig()).EnsureIndexes(ctx)
	// testmongo.SpreadChunks(ctx, client, db.Name()) twice: no error (the second changes nothing)
	// info, err := readInfo(ctx, client, db.Name())
	// want: len(info.Shards) == 2 (names s0, s1); info.Collections["msgs"].Key == "conv:1";
	//       info.Collections["uconv"].Key == "_id:hashed";
	//       chunk owners: msgs.Chunks["s0"] >= 1 and msgs.Chunks["s1"] >= 1;
	//                     uconv.Chunks["s0"] >= 1 and uconv.Chunks["s1"] >= 1
	// and a one-to-one conv "s:im:a:b" and a group conv "g:im:<24 hex>" sit on
	// different shards (config.chunks: the chunk whose min <= conv < max)
}
```

`internal/testmongo/testmongo_test.go`: `TestSharded` — with `t.Setenv("GOIM_MONGO_SHARDED", "1")` true; `""` and `"0"` false.

`internal/msgstore/shard_test.go` (new):

```go
// The spec's single-shard transactions, counted by mongos (O5 of the 6a
// review): with msgs spread over both shards, a Send, its resend (a dedup
// hit), a group CREATE and an ADD commit as single-shard transactions.
// Skips unless testmongo.Sharded(). make test-mongo-cluster-local runs one
// package at a time (-p 1) and msgstore has no parallel tests, so the
// counters move only by this test.
func TestTransactionsAreSingleShard(t *testing.T) {
	// s := newStore(t); testmongo.SpreadChunks(ctx, client, db)
	// commitTypes(t) reads serverStatus.transactions.commitTypes on mongos
	// (admin db of the test's client): twoPhaseCommit.initiated,
	// singleShard.successful + singleWriteShard.successful.
	// Control first: one transaction that inserts a doc with conv "g:..." and
	// one with conv "s:..." (they sit on different shards) raises
	// twoPhaseCommit.initiated by 1, so the counter can fail this test.
	// before := commitTypes(t)
	// conv, a, _ := single(t); send(t, s, conv, a, body); the same SendReq again (dedup)
	// s.Group(ctx, GroupReq{Op: clientpb.GroupOp_GROUP_OP_CREATE, ...}); then GROUP_OP_ADD of one more uid
	// after := commitTypes(t)
	// want: after.twoPhase - before.twoPhase == 0; single-shard successes rose by >= 4
}
```

`internal/msgstore/store_test.go`:

```go
// On mongos both collections are sharded with the spec's keys; a second
// call (another msg pod, a restart) changes nothing.
func TestEnsureIndexesShardsTheCollections(t *testing.T) {
	// skip unless testmongo.Sharded(); s := newStore(t) (calls EnsureIndexes once); call it again: no error
	// config.collections {_id: "<db>.msgs"}: key {conv: 1}, unique absent or false
	// config.collections {_id: "<db>.uconv"}: key {_id: "hashed"}
}
```

`TestEnsureIndexesCreatesTheSpecIndexes` keeps its count of 5 on both topologies. Add to it, when `testmongo.Sharded()`: no index has the key `conv:1` (the shard key uses `{conv: 1, seq: 1}`).

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/testmongo/... ./internal/msgstore/`
Expected: build failures (`replConfig`, `parseShard`, `Sharded`, `SpreadChunks` undefined).

- [ ] **Step 3: Implement**

- `mongo-fetch.sh`: extract `*/bin/mongod` and `*/bin/mongos`; the "already there" test passes only when both report `v8.3.17` (`mongos --version` prints `mongos version v8.3.17`). Same SHA-256, same tarball. The macOS hint (header comment and message) becomes `brew tap mongodb/brew && brew install mongodb-community` (the formula is in that tap).
- `rsinit`: `-members` (comma-separated; default: `-addr` alone), `-configsvr`. It initiates with `replConfig` (AlreadyInitialized is success, as today), then waits until `replSetGetStatus` on `-addr` shows exactly one `PRIMARY` and every other member `SECONDARY`; deadline 60s (was 30s; 3 members need an election). `scripts/mongo-local.sh` keeps working unchanged (one member, defaults).
- `shards`: `add` lists the shards first and skips a name already there with the same hosts; it runs `addShard` with `NAME/HOSTS` for the others, then waits (60s) until `listShards` names them all. It retries a connection error to `mongos` until the deadline (`mongos` may still be starting). `info` reads `listShards`, `config.collections` (`_id: "<db>.msgs"` and `"<db>.uconv"`: `key`, `uuid`) and counts `config.chunks` by `shard` for each `uuid`; it prints one JSON line of `Info`. `spread` calls `testmongo.SpreadChunks` (the same retry of a connection error).
- `testmongo.Sharded()` and `testmongo.SpreadChunks` (as the Interfaces say; admin commands `split` with `middle` and `moveRange` with `min` and `toShard`; the owner and the bounds from `config.chunks` by the collection's `uuid`; the other shard from `listShards`). Error text: `testmongo: spread <coll>: <err>`. The package doc names `make test-mongo-cluster-local`.
- `EnsureIndexes`: `CreateMany` as today, **then** one `hello` on the admin database; when its `msg` is `"isdbgrid"`, run `shardCollection` for `msgs` with `{conv: 1}` and for `uconv` with `{_id: "hashed"}`. The indexes come first so that `{conv: 1, seq: 1}` serves as the shard key index and the hottest write path keeps 5 indexes; `uconv` gets its `_id: hashed` index from the shard command. Error text: `msgstore: shard <coll>: <err>`. A replica set gets no shard command.
- `mongo-cluster.sh`: as the Interfaces say. `mongod` arguments: `--configsvr` or `--shardsvr`, `--replSet SET --bind_ip 127.0.0.1 --port PORT --dbpath DIR/NAME --wiredTigerCacheSizeGB CACHE_GB --setParameter shutdownTimeoutMillisForSignaledShutdown=1000`; `mongos`: `--configdb cfg/<cfg hosts> --bind_ip 127.0.0.1 --port BASE --setParameter mongosShutdownTimeoutMillisForSignaledShutdown=1000`. Logs go to the process's stdout (the START callback decides where).
- `mongo-cluster-local.sh MONGOD COMMAND...`: like `mongo-local.sh` (refuses a busy port with exit 2, temporary directory removed at the end, exit code = the command's). It builds `rsinit` and `shards` into the temporary directory, calls `mongo_cluster_up` with base `GOIM_MONGO_CLUSTER_PORT` (27720), members `GOIM_MONGO_MEMBERS` (1), cache 0.25, a START that runs the process in the background with its log in the temporary directory. Then the command with `GOIM_MONGO_URI=mongodb://127.0.0.1:27720/` and `GOIM_MONGO_SHARDED=1`. At the end: `mongos`, then every `mongod` together (SIGTERM, wait up to 10s and 30s, then SIGKILL), each stop timed. On a failed bring-up it prints the last 20 lines of each log and exits 2. Prints one line at the start, `mongo-cluster-local: mongod <version>, 2 shards x <members>, mongos at 127.0.0.1:<port>`, and one at the end, `mongo-cluster-local: stopped mongos in <s>s, mongod in <s>s` (`killed` in place of the time when the wait ran out).
- `Makefile`: `MONGO_TEST_PKGS := ./internal/msgstore/ ./internal/msg/ ./internal/sdk/ ./internal/testmongo/...` with the comment "the packages whose tests use internal/testmongo; add one here when its tests start to" (today: `grep -rl testmongo --include='*_test.go' internal` names only these). `test-mongo-cluster-local: scripts/redis-local.sh $(REDIS_SERVER) scripts/mongo-cluster-local.sh $(MONGOD) go test -race -count=1 -p 1 $(MONGO_TEST_PKGS)`, with a comment like `test-local`'s that says why `-p 1` (four MongoDB processes and race-built tests on a 2GB box); add it to `.PHONY`.

- [ ] **Step 4: Run the tests**

Run: `go test -race ./internal/testmongo/... ./internal/msgstore/` → PASS (the cluster tests skip).
Run: `make test-local` → PASS (the count test sees 5 on the replica set).
Run: `make mongod && grep pswpin /proc/vmstat && /usr/bin/time -v make test-mongo-cluster-local 2>"$T/time.txt"; grep pswpin /proc/vmstat` (`T` a scratch directory) → PASS. Write down the wall time, both lines it prints, `Maximum resident set size` from `time.txt` (the largest single process), and the `pswpin` rise (pages swapped in during the run) in the Execution Notes.
Write down whether `SpreadChunks` had to split `uconv` (how 8.3.17 lays out an empty hashed collection: `TestInfoOnTheLocalCluster`'s log names it).
Expected stop times on the end line: `mongos` ≤ 3s, `mongod` ≤ 5s, no `killed` (the 1s quiesce). Mutation, once: drop the two `--setParameter` arguments → the `mongos` stop takes about 15s (the default quiesce). Restore them. If the quiesce does not change the time, write down both times and why before going on: Task 2's `stack_down` waits 10s for `mongos`.
A test that fails only on the cluster is a finding of this plan: debug it (superpowers:systematic-debugging). First, if `pswpin` rose during the run and the failure is a deadline or a timeout, rerun the suite on the Tier 2 host before debugging: on the dev box that is memory pressure, not a product bug. Change a test only when the difference is the cluster's own; a product fix gets its own failing test. Record each one in the Execution Notes.

- [ ] **Step 5: Commit**

```bash
git add scripts/mongo-fetch.sh scripts/mongo-cluster.sh scripts/mongo-cluster-local.sh internal/testmongo internal/msgstore/store.go internal/msgstore/store_test.go internal/msgstore/shard_test.go Makefile
git commit -m "test: run the store tests on a sharded MongoDB" \
  -m "Add a local sharded cluster: 2 shards and a config set, with mongos. EnsureIndexes shards msgs and uconv when it talks to mongos. A test proves the transactions are single-shard. make test-mongo-cluster-local runs the MongoDB tests on it." \
  -m "Refs: messaging core plan 6a, Task 1" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 2: `msg` in the stack, and the messaging probe

Runs on the dev box (`STACK_MONGO_MEMBERS=1`).

**Files:**
- Modify: `internal/msg/notify.go`, `cmd/msg/main.go`, `scripts/stack.sh`, `Makefile`
- Create: `cmd/msgprobe/main.go`, `scripts/stack_msg_test.sh`
- Test: `internal/msg/notify_test.go`, `cmd/msg/main_test.go`, `cmd/msgprobe/main_test.go` (new), `scripts/stack_msg_test.sh`

**Interfaces:**
- Consumes: Task 1's `mongo_cluster_layout`, `mongo_cluster_up`, `mongo_cluster_uri`, `rsinit`, `shards`; `loadgen.LoadEnv`, `loadgen.AppID` (`"im"`), `auth.Sign` (as `Runner.token`); `sdk.New`, `Client.Connect`, `Client.Send`, `Event{Kind, Conv, Msgs, ByPull}`; `stack_start`, `stack_wait`, `stack_term` (SP1).
- Produces:

```go
// internal/msg: dials gateways by the address a JSON file ({"gw-0":
// "127.0.0.1:17101", ...}) maps their id to, read again at every dial.
// Same semantics as logic.FileDial (msg must not import logic).
func FileDial(path string) DialFunc

// cmd/msg: -gateway-addr-file PATH (default ""): when set, FileDial(PATH)
// replaces PodDNSDial(-gateway-addr-format).
```

```
msgprobe -env STACK_ENV [-timeout 30s] [-uid-prefix msgprobe-<8 hex>]
  stdout: one JSON line
    {"ok": true, "uid_prefix": "...", "conv": "s:im:<a>:<b>", "first_seq": N,
     "inline_path": "inline|pull", "inline_ms": N, "pull_ms": N}
    {"ok": false, "step": "online|send_inline|recv_inline|send_plain|recv_pulled", "error": "..."}
  exit 0 ok, 1 a step failed, 2 bad arguments or env file
```

```bash
# scripts/stack.sh — new settings and helpers
# STACK_MSG             1: the sharded MongoDB and one msg process (default 0: neither)
# STACK_MONGO_MEMBERS   members per replica set (default 3; dev tests 1)
# STACK_MONGO_CACHE_GB  each mongod's --wiredTigerCacheSizeGB (default 0.5)
# STACK_MONGOD          default: mongod on PATH, else .cache/mongodb/bin/mongod
# T2_CPUS_MSG           with STACK_PIN=1: msg and every MongoDB process (default: T2_CPUS_LOGIC)
stack_mongo_names        # the MongoDB processes in start order ("" when STACK_MSG is not 1)
stack_mongo_info         # shards info JSON of the stack's mongos (null: no answer)
stack_mongo_layout_ok M  # prints {"ok": bool, "info": <info>}: 2 shards (s0, s1) of M members,
                         #   msgs key conv:1, uconv key _id:hashed, each collection with
                         #   at least one chunk on each shard
# stack.env, when STACK_MSG=1, also has MSG_ADMIN and MONGO_URI
```

- [ ] **Step 1: Write the failing tests**

`internal/msg/notify_test.go`: `TestFileDialReadsTheFileAtEachDial` — the same cases as `logic.TestFileDialReadsTheFileAtEachDial`: no file → error; `{"gw-1": ...}` → a client; `gw-2` absent → error; the file changes → `gw-2` dials.

`cmd/msg/main_test.go`: `TestParseFlagsGatewayAddrFile` — default `o.gatewayAddrFile == ""`; `-gateway-addr-file /tmp/kick.json` sets it.

`cmd/msgprobe/main_test.go`:

```go
func TestRunRejectsBadArguments(t *testing.T) {
	// run([]string{}, &out) == 2, stderr names "-env"
	// run([]string{"-env", "/no/such/file"}, &out) == 2
	// run([]string{"-env", f, "-timeout", "0s"}, &out) == 2   (f: a valid env file)
}

// The small message must come inline only in a fresh conversation: in an
// old one (a reused -uid-prefix) the new device holds nothing, so its first
// notify starts a pull (the SDK gap rule).
func TestInlineRequiredOnlyForAFreshConversation(t *testing.T) {
	// inlineOK(1, false) == true; inlineOK(1, true) == false
	// inlineOK(3, false) == true; inlineOK(3, true) == true
}
```

`scripts/stack_msg_test.sh` (new; `make test-scripts` runs it with `STACK_REDIS_SERVER=$(REDIS_SERVER) STACK_MONGOD=$(MONGOD)`; skips with a line when either binary is missing). `STACK_PORT_BASE` default **17800**, `STACK_GATEWAYS=1`, `STACK_MSG=1`, `STACK_MONGO_MEMBERS=1`, `STACK_MONGO_CACHE_GB=0.25`, unpinned. Checks, each an `expect` or `ok`/`bad` line as in `stack_test.sh`:

1. "ports: msg and MongoDB" — `stack_ports` contains base+10, +11, +40, +41, +50, +60, and not +42 (1 member).
2. "ports: SP1 stacks unchanged" — with `STACK_MSG` unset, `stack_ports` contains none of +10, +40.
3. "ports: a busy MongoDB port refuses" — a listener on base+50 (python, as `deploy_test.sh` holds a port); `stack_up` fails, its stderr names the port, no process started.
4. "up: msg stack Ready" — `stack_up` returns 0.
5. "env: MSG_ADMIN and MONGO_URI" — `stack.env` has `MSG_ADMIN=127.0.0.1:<base+11>` and `MONGO_URI=mongodb://127.0.0.1:<base+40>/`.
6. "layout: 2 shards, keys, chunks" — `stack_mongo_layout_ok 1` prints `"ok": true` (`msgs` and `uconv` chunks on both shards).
7. "probe: inline and pulled" — `$STACK_DIR/bin/msgprobe -env $STACK_DIR/stack.env` exits 0 and prints `"ok": true`.
8. "metrics: msg sends" — `stack_metric msg goim_msg_sends_total 'code="OK"'` is 2; `stack_metric gw-0 goim_gateway_notifies_total 'result="inline"'` ≥ 1 and `'result="plain"'` ≥ 1.
9. "snapshot: msg and mongo" — after `stack_snapshot t`, `artifacts/t/msg.metrics` has a `# TYPE` line and `artifacts/t/mongo.json` parses with 2 shards.
10. "down: clean" — after `stack_down`: `stack_health` prints nothing (no MongoDB process `killed`) and `stack_busy_ports` prints nothing. Write down the time `stack_down` took.
11. "up: a reused STACK_DIR starts fresh" — `stack_up` again in the same `STACK_DIR` returns 0, the probe passes again, `stack_down`, health clean.

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/msg/ ./cmd/msg/ ./cmd/msgprobe/` → build failures (`FileDial`, `gatewayAddrFile`, package `msgprobe` missing).
Run: `STACK_REDIS_SERVER=.cache/redis/bin/redis-server STACK_MONGOD=.cache/mongodb/bin/mongod scripts/stack_msg_test.sh` → FAIL from check 1 on.

- [ ] **Step 3: Implement**

- `msg.FileDial` in `notify.go`, next to `PodDNSDial`; error texts `gateway address file <path>: ...`. `cmd/msg`: the flag, help text "JSON file mapping gateway id to address, read at each dial (stack.sh, make deploy; overrides -gateway-addr-format)".
- `cmd/msgprobe/main.go`: `func run(args []string, stdout io.Writer) int`, `main` calls `os.Exit(run(os.Args[1:], os.Stdout))`. Two SDK clients `<prefix>-a` and `<prefix>-b` (platform mobile, `MemStore`, the default `sdk.Config` otherwise, so they sync), `Addrs` = the env's `GatewayAddrs`, tokens as `loadgen.Runner.token` signs them (24h). `OnEvent` forwards to a buffered channel (256) without blocking. Steps, all inside `-timeout`:
  1. `online`: both reach `EventOnline`.
  2. `send_inline`: A sends 32 bytes to B (`ToUID`); its `Sent.Seq` is `first` (1 in a fresh conversation, higher when `-uid-prefix` names an old one).
  3. `recv_inline`: B gets `EventMessages` for `Sent.Conv` holding seq `first` with the same body; `inlineOK(first, ByPull)` must hold (`func inlineOK(first int64, byPull bool) bool`: `!byPull || first > 1`). Events for lower seqs (B's catch-up of an old conversation) are skipped. `inline_ms` = from just before A calls `Send` to the event (B's notify can arrive before A's `Send` returns, so the time is taken before the call); `inline_path` names the path.
  4. `send_plain`: A sends 2,048 bytes (above `InlineMax` 1,024, below the 6KB body limit); `Sent.Seq` must be `first + 1`.
  5. `recv_pulled`: B gets seq `first + 1` with `ByPull == true` and the same body. `pull_ms` likewise (from just before the second `Send` call).
  Then both clients `Logout` and `Close`.
- `stack.sh`:
  - `stack_build` also builds `./cmd/msg ./cmd/msgprobe ./internal/testmongo/rsinit ./internal/testmongo/shards`.
  - `stack_ports`: with `STACK_MSG=1`, add base+10, +11 and every MongoDB port of `mongo_cluster_layout $STACK_MONGO_MEMBERS` (offset + base+40).
  - `stack_up`: refuses `STACK_MSG=1` without an executable `STACK_MONGOD` or its `mongos` (message names `make mongod`). After Redis and before devtoken: `mongo_cluster_up` with base+40, `$STACK_DIR/bin`, `$STACK_DIR/mongo`, and a START that is `stack_start NAME ${T2_CPUS_MSG:-$T2_CPUS_LOGIC} CMD...` (so the processes are in `STACK_ORDER`, logged and counted as ours); on failure print the last 20 lines of each MongoDB log and return 1. After Logic is Ready: `msg` with `-grpc-addr 127.0.0.1:<base+10> -admin-addr 127.0.0.1:<base+11> -mongo-uri <mongo_cluster_uri> -redis <redis_addr> -redis-cluster=<single: false, cluster: true> -gateway-addr-file $STACK_DIR/kick.json`, pinned like MongoDB, `stack_wait msg http://127.0.0.1:<base+11>/readyz` (`msg` has run `EnsureIndexes`, so both collections are sharded). Then `$STACK_DIR/bin/shards spread -mongos 127.0.0.1:<base+40> -db goim` (a failure returns 1 with its message). Gateways get `-msg 127.0.0.1:<base+10>` when `STACK_MSG=1`. `stack.env` gets `MSG_ADMIN` and `MONGO_URI`.
  - `stack_admins` lists `msg` after `logic`. So `stack_snapshot`, `stack_profile`, `stack_metric msg ...` and `stack_usage_*` cover it. `stack_snapshot` also writes `mongo.json` (`stack_mongo_info`) when `STACK_MSG=1`.
  - `stack_down`: gateways (as today), then `msg` (`stack_term 10`), then Logic and devtoken, then `mongos` (`stack_term 10`), then every `mongod` together (`stack_term 30`), then Redis. The waits are outer bounds; with the 1s quiesce each role stops in a few seconds.
  - `stack_mongo_names`, `stack_mongo_info` (`$STACK_DIR/bin/shards info -mongos 127.0.0.1:<base+40> -db goim`, `null` on failure), `stack_mongo_layout_ok` (python over the info, as `lg_true` does).
  - The header comment lists the new settings, helpers, ports and stack.env keys.
- `Makefile`: `test-scripts` runs `STACK_REDIS_SERVER=$(REDIS_SERVER) STACK_MONGOD=$(MONGOD) scripts/stack_msg_test.sh` after `stack_failover_test.sh`; its comment names `make mongod`.

- [ ] **Step 4: Run the tests**

Run: `go test -race ./internal/msg/ ./cmd/msg/ ./cmd/msgprobe/` → PASS.
Run: `STACK_REDIS_SERVER=.cache/redis/bin/redis-server STACK_MONGOD=.cache/mongodb/bin/mongod scripts/stack_msg_test.sh` → `stack_msg_test: all passed`. Write down its wall time, the probe's `inline_ms` / `pull_ms` and the `stack_down` time of check 10.
Run: `make test-scripts` → green (the SP1 tests unchanged: `STACK_MSG` defaults to 0).
Mutation, once: drop `-gateway-addr-file` from the `msg` command line in `stack_up` → check 7 fails at `recv_inline` (the notify cannot dial `gw-0`; the message only comes by the heartbeat sync, after the timeout). Restore it.

- [ ] **Step 5: Commit**

```bash
git add internal/msg/notify.go internal/msg/notify_test.go cmd/msg cmd/msgprobe scripts/stack.sh scripts/stack_msg_test.sh Makefile
git commit -m "feat: run msg on a sharded MongoDB in the stack" \
  -m "STACK_MSG=1 starts the sharded MongoDB and one msg process. Both collections get chunks on both shards. msg reads gateway addresses from a file. msgprobe proves an inline and a pulled delivery." \
  -m "Refs: messaging core plan 6a, Task 2; plan 4a review O6" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 3: `msg` and MongoDB in `make deploy`

Runs on the dev box. `deploy.sh` must stay bash 3.2-safe (macOS); `deploy_test.sh`'s lint of commands that differ between the two systems must still pass.

**Files:**
- Modify: `scripts/deploy.sh`, `scripts/deploy_test.sh`, `internal/testmongo/rsinit/main.go`, `Makefile` (`deploy`, `test-scripts`, `deploy-logs` comment), `README.md` (*Run a node on your machine* and its 中文 counterpart)
- Test: `internal/testmongo/rsinit/main_test.go`, `scripts/deploy_test.sh`

**Interfaces:**
- Consumes: Task 2's `-gateway-addr-file` and `cmd/msgprobe`; `rsinit` (plan 1; idempotent: AlreadyInitialized is success).
- Produces: a node of six processes `redis mongod devtoken logic msg gateway`; `make deploy-logs NAME=msg|mongod`; `rsinit` that moves a one-member set to a new port:

```go
// internal/testmongo/rsinit: after AlreadyInitialized, when -members is not
// given, rsinit reads replSetGetConfig. A config of exactly one member whose
// host is not -addr (the node was restarted on a new port) is returned with
// that host set to -addr and true; anything else: nil, false. rsinit then runs
// replSetReconfig with force: true (safe: the set has one member) and waits
// for the primary as usual.
func movedConfig(cfg bson.M, addr string) (bson.M, bool)
```

- [ ] **Step 1: Write the failing tests**

`internal/testmongo/rsinit/main_test.go`: `TestMovedConfig` — one member `127.0.0.1:1`, addr `127.0.0.1:2` → host `127.0.0.1:2`, true, the other fields (`_id`, `version`, `members[0]._id`) unchanged; the same host → false; two members → false.

In `deploy_test.sh`:

Helpers part (no real node):
- "config: GOIM_MONGOD default" — with `GOIM_MONGOD` unset and no `mongod` on `PATH`, `D_MONGOD` is `$D_ROOT/.cache/mongodb/bin/mongod`.
- "mark: mongod and msg" — `deploy_mark mongod` is `$D_HOME/mongo`, `deploy_mark msg` is `127.0.0.1:$((D_BASE + 6))`.
- "preflight: no mongod names the fix" — `GOIM_MONGOD=/no/mongod deploy_preflight` returns 1 and its message contains `make mongod` and `brew tap mongodb/brew && brew install mongodb-community`.

Real-node part (skips, with one line, when `D_MONGOD` is not executable, as for Redis); `all_ports_free` also covers B+5, B+6, B+7:
- "up: node comes up" and "status: all running and ready" stay; `deploy_status` lists 6 processes and checks `msg`'s `/readyz` (port B+7).
- "up: msg ready" — `curl http://127.0.0.1:$((B + 7))/readyz`.
- "probe: inline and pulled" — a `stack.env`-style file in `$TMP` (`GATEWAY_ADDRS=127.0.0.1:$((B + 100))`, `GATEWAY_IDS=gw-0`, `NOISE_KEY_ID=1`, `NOISE_PUBLIC=$(cat "$GOIM_HOME/keys/noise-public")`, `JWT_KEY=$GOIM_HOME/keys/jwt.jwk`); `go build -o "$TMP/bin/" ./cmd/msgprobe` once; the probe exits 0 with `"ok": true`. Keep its `conv`.
- "down: msg and mongod status" — `run/msg.status` and `run/mongod.status` are 0 after `deploy_down`.
- "up: restart keeps the messages" and "up: probe after restart" — after `deploy_down` and `deploy_up`, the probe runs again with `-uid-prefix` set to the first run's `uid_prefix`: it prints `"ok": true` and `"first_seq": 3` (the conversation of the first run continues; Task 2's `inlineOK` lets its small message come by pull).
- "up: a new port base keeps the messages" — `deploy_down`, then `deploy_up` with `GOIM_PORT_BASE=B2` (a second free base found as for `B`; `all_ports_free` covers it), a second env file with `GATEWAY_ADDRS=127.0.0.1:$((B2 + 100))`; the probe with the same `-uid-prefix` prints `"ok": true` and `"first_seq": 5`; then `deploy_down`. Without `movedConfig` this fails at "up" (`rsinit` waits 60s for a primary that never comes).
- "up: failure rolls back", the signal rollbacks and the busy-port refusal stay; the SIGINT/TERM/HUP loop waits for `run/redis.pid` as today.

- [ ] **Step 2: Run to see them fail**

Run: `go test ./internal/testmongo/rsinit/` → build failure (`movedConfig` undefined).
Run: `GOIM_REDIS_SERVER=.cache/redis/bin/redis-server GOIM_MONGOD=.cache/mongodb/bin/mongod scripts/deploy_test.sh` → FAIL on the new checks (no `D_MONGOD`, no `msg`).

- [ ] **Step 3: Implement**

- `rsinit`: `movedConfig` and the forced reconfig, as the Interfaces say. A failed reconfig exits 1 with `rsinit: move <old host> to <addr>: <err>`.
- `deploy.sh`:
  - Header: `GOIM_MONGOD`; ports `mongod +5, msg gRPC +6, msg admin +7`; a changed `GOIM_PORT_BASE` keeps the data (`rsinit` moves the one-member set).
  - `deploy_config`: `D_MONGOD=${GOIM_MONGOD:-$(command -v mongod || echo "$D_ROOT/.cache/mongodb/bin/mongod")}`.
  - `deploy_preflight`: `[ -x "$D_MONGOD" ]` else `goim: mongod not found (Ubuntu: make mongod; macOS: brew tap mongodb/brew && brew install mongodb-community)`.
  - `deploy_mark`: `mongod` → `$D_HOME/mongo` (its `--dbpath`); `msg` → `127.0.0.1:$((D_BASE + 6))`.
  - `_deploy_up`: six names in the running check (`-eq 6`); port check adds base+5..+7; build adds `./cmd/msg ./internal/testmongo/rsinit`; after Redis: `mongod --replSet rs0 --bind_ip 127.0.0.1 --port $((base + 5)) --dbpath "$D_HOME/mongo" --wiredTigerCacheSizeGB 0.25 --setParameter shutdownTimeoutMillisForSignaledShutdown=1000` (spawned as `mongod`; `mkdir -p "$D_HOME/mongo"`), then `"$bin/rsinit" -addr 127.0.0.1:$((base + 5)) -set rs0` (a failure prints the last 20 lines of `logs/mongod.log`, returns 1). After Logic: `msg` with `-grpc-addr 127.0.0.1:$((base + 6)) -admin-addr 127.0.0.1:$((base + 7)) -mongo-uri "mongodb://127.0.0.1:$((base + 5))/?replicaSet=rs0" -redis 127.0.0.1:$base -redis-cluster=false -gateway-addr-file "$D_HOME/kick.json"`, ready on `/readyz` within 60s. The gateway gets `-msg 127.0.0.1:$((base + 6))`.
  - `deploy_down`: `gateway` ($D_WAIT), then `msg logic devtoken` (10s each), then `mongod` (30s), then `redis` (10s).
  - `deploy_status`, `deploy_logs`: the six names; `msg` shows ready/not ready like Logic.
  - The summary does not change (the app needs only the gateway).
- `Makefile`: `DEPLOY_MONGOD := $(if $(wildcard $(MONGOD)),GOIM_MONGOD=$(MONGOD))` beside `DEPLOY_REDIS`; `deploy: $(DEPLOY_REDIS) $(DEPLOY_MONGOD) scripts/deploy.sh up`; `test-scripts` runs `deploy_test.sh` with `GOIM_MONGOD=$(MONGOD)` too; the `deploy-logs` comment lists `mongod` and `msg`.
- `README.md`, both languages: the node now has MongoDB and `msg`; on Ubuntu run `make mongod` once (or install `mongod`), on macOS `brew tap mongodb/brew && brew install mongodb-community`; the stop order; messages persist in `~/.goim/mongo`, also across a new `GOIM_PORT_BASE`.

- [ ] **Step 4: Run the tests**

Run: `go test -race ./internal/testmongo/rsinit/` → PASS.
Run: `GOIM_REDIS_SERVER=.cache/redis/bin/redis-server GOIM_MONGOD=.cache/mongodb/bin/mongod scripts/deploy_test.sh` → `deploy_test: all passed`.
Run: `make test-scripts` → green.

- [ ] **Step 5: Commit**

```bash
git add scripts/deploy.sh scripts/deploy_test.sh internal/testmongo/rsinit Makefile README.md
git commit -m "feat: add msg and MongoDB to make deploy" \
  -m "The node starts a one-node replica set and msg before the gateway. Messages stay in GOIM_HOME/mongo across restarts. rsinit moves the set when the port base changes." \
  -m "Refs: messaging core plan 6a, Task 3; roadmap M12" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

---

### Task 4: The `msgstack` scenario on the Tier 2 host, and the record

Steps 1–4 run on the dev box; steps 5–7 need the Tier 2 host; step 8 anywhere.

**Files:**
- Create: `scripts/tier2/msgstack.sh`
- Modify: `scripts/tier2/lib.sh`, `scripts/tier2/lib_test.sh`, `Makefile` (`test-tier2` scenario list), this plan (*Execution Notes*), the roadmap (row 6, 6a line)

**Interfaces:**
- Consumes: `lib.sh` (`t2_init`, `t2_check`, `t2_field`, `t2_mem_budget`, `t2_nofile`, `t2_record_start`/`_end`, `t2_on_exit`, `t2_finish`, `t2_require_host_setup`), Task 2's stack settings and helpers, `stack_usage_start`/`stack_usage_json`, `stack_pinned`, `stack_snapshot`, `stack_health`.
- Produces: `GOIM_TEST_TIER=2 make test-tier2 SCENARIO=msgstack`; its `result.json` and `report.txt`; the baseline memory of the MongoDB processes for the later sub-plans' budgets.

- [ ] **Step 1: Count the `msg` CPU set in `lib.sh`, test first.**
  `lib_test.sh`, beside "cpusets: shares and softnet per set": "cpusets: the msg set when T2_CPUS_MSG is set" — the same snapshots with `T2_CPUS_MSG=2` give the same JSON plus `, "msg": {"cpus": 1, "user_pct": 0.0, "sys_pct": 0.0, "softirq_pct": 0.0, "idle_pct": 100.0, "softnet_dropped": 0, "softnet_squeezed": 0}` after `loadgen`; the existing check (no `T2_CPUS_MSG`) stays as it is. Run `scripts/tier2/lib_test.sh` → the new check fails.
  `lib.sh`: `t2_cpusets_json` adds ` msg=<expanded T2_CPUS_MSG>` to `sets` when `T2_CPUS_MSG` is set; `t2_clock_summary` loops over `msg` too when it is set (`list=$T2_CPUS_MSG`); both comments name the msg set. Run `scripts/tier2/lib_test.sh` → all passed. SP1 scenarios do not set `T2_CPUS_MSG`, so their `result.json` does not change.

- [ ] **Step 2: Write the scenario** `scripts/tier2/msgstack.sh`, modelled on `foundation.sh` (header with usage, results, exit codes and the check list).
  Settings: `STACK_GATEWAYS=2`, `STACK_REDIS=cluster`, `STACK_MSG=1`, `STACK_MONGOD=$PWD/.cache/mongodb/bin/mongod` (the pinned binary `make mongod` fetches, as `foundation` pins `STACK_REDIS_SERVER`; a `mongod` on the host's `PATH` must not replace it), `STACK_MONGO_MEMBERS=3`, `STACK_MONGO_CACHE_GB=${MSGSTACK_CACHE_GB:-0.5}`, `STACK_PIN=1`; CPU sets `T2_CPUS_GATEWAY=${MSGSTACK_CPUS_GATEWAY:-6-9,18-21}`, `T2_CPUS_LOGIC=${MSGSTACK_CPUS_LOGIC:-11,23}`, `T2_CPUS_MSG=${MSGSTACK_CPUS_MSG:-10,22}`; `t2_mem_budget 6`; `t2_nofile 65536`; setup `make redis-server`, `make mongod`, `stack_build`.
  Checks:
  1. `stack` — `stack_up` returns 0 (the error text in the check).
  2. `pinning` — every `gw-*` on `T2_CPUS_GATEWAY`; `msg`, `mongos` and every `mongo-*` on `T2_CPUS_MSG`; the rest on `T2_CPUS_LOGIC`.
  3. `mongo_layout` — `stack_mongo_layout_ok 3` (chunks of `msgs` and `uconv` on both shards); the info in the check; `"$STACK_MONGOD" --version` in a field.
  4. `probe` — `msgprobe` (unpinned) exits 0 with `"ok": true`; its JSON in the check.
  5. `artifacts` — after a 30s idle window (recorded with `t2_record_start`/`_end`, and `stack_usage_start`/`stack_usage_json` into a field `usage`), `stack_snapshot idle` has `# TYPE` in `logic`, `gw-0`, `gw-1`, `msg` metrics, a `mongo.json` with 2 shards, and `redis_version:` in each `redis-N.info`.
  6. `no_swap_in` — from `t2_record_end`, as in `foundation`.
  7. `processes` — `stack_down`, then `stack_health` prints nothing; the `stack_down` time in the check (3-member sets: the stop of each role, with the 1s quiesce, on the real binary).
  Teardown: `t2_on_exit 'stack_down'`. Report extra: the last 30 lines of each log, as `foundation`.

- [ ] **Step 3: Check it on the dev box** (no run there: the guard refuses it).
Run: `bash -n scripts/tier2/msgstack.sh` → no output.
Run: `scripts/tier2/msgstack.sh; echo $?` → the guard's refusal and `2`.
Add `msgstack` to the `test-tier2` comment's scenario list in the `Makefile`. Run `make test-scripts` → green.

- [ ] **Step 4: Commit**

```bash
git add scripts/tier2/msgstack.sh scripts/tier2/lib.sh scripts/tier2/lib_test.sh Makefile
git commit -m "test: add the msgstack scenario for the Tier 2 host" \
  -m "The scenario starts the full layout pinned, probes it and records a 30s idle window. It pins the fetched mongod. lib.sh counts the msg CPU set." \
  -m "Refs: messaging core plan 6a, Task 4" -m "Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

- [ ] **Step 5 (Tier 2 host): the scenario.**
Run: `GOIM_TEST_TIER=2 make test-tier2 SCENARIO=msgstack`
Expected: exit 0, all 7 checks true. Keep `tier2-results/msgstack-<ts>.report.txt` and `result.json`'s `usage` (RSS and CPU per process). A failed check: fix the cause (with a test on the dev box when the fault is in code), rerun, and record both runs.

- [ ] **Step 6 (Tier 2 host): the MongoDB tests on a 3-member cluster.**
Run: `GOIM_MONGO_MEMBERS=3 make test-mongo-cluster-local`
Expected: PASS. Write down the wall time and the stop line (3-member sets: `mongos` ≤ 3s, `mongod` ≤ 10s, no `killed`). Then `make test-local` and `make test-scripts` on the host → green.

- [ ] **Step 7: Final review** by one fresh reviewer over the whole branch; fix critical and important findings (each with a test that failed first); list minors.

- [ ] **Step 8: Record.** Append *Execution Notes* to this plan: the date, the commits, the test runs with wall times (dev box and host), the peak memory and `pswpin` rise of the dev-box cluster run (Task 1 Step 4), the MongoDB stop times, the `msgstack` run (checks, `usage` of `msg`, `mongos` and each `mongod`, probe latencies), the cluster suite result on the host, findings from Task 1 Step 4, the review's result, decisions made while executing, and anything not verified. In the roadmap, mark 6a done (`done (<date>, <commit>)`) in row 6 and in its line under the table. Commit — subject `docs: record plan 6a of the messaging core`.

---

## What the later sub-plans get from this plan

- `STACK_MSG=1` with `STACK_MONGO_MEMBERS=3`, `STACK_REDIS=cluster`: the spec's Tier 2 layout, pinned by `T2_CPUS_MSG`. The stack has **one** `msg` process: 6f adds more (`msg` pod kill) and decides how the gateways reach several (a gRPC target over several local addresses).
- `stack_mongo_names`, `stack_mongo_info`, `stack_mongo_layout_ok`: 6e adds the failover tools (`replSetStepDown`, kill and restart of a member, a primary query) on these names.
- `cmd/msgprobe`: a smoke check for 6b (Tier 3) and before each scenario.
- `msgstack`'s `usage`: the idle memory of MongoDB and `msg`, for the budgets of 6d–6g.
- `make test-mongo-cluster-local`: every store change in later plans can be checked through `mongos`.

## Earlier notes and deferred minors

Notes for plan 6 picked up here:
- Plan 4a O6 (*What plan 6 gets*): `msg` `-gateway-addr-file` (Task 2).
- Plan 5 note "deploy `msg` before the gateway": the start order of `stack.sh` and `deploy.sh` (Tasks 2, 3). 6b keeps it for `deploy/k8s`.
- Plan 2a, plan 3 *Not verified* "`msg` on Redis Cluster and the sharded MongoDB": `stack_msg_test.sh` (single Redis) and `msgstack` (Redis Cluster, 2 × 3 shards) run `msg` end to end; the MongoDB tests run on the cluster (Tasks 1, 4).
- Plan 1 *Not verified* "the sharded cluster" and plan 5 "the membership transaction on a sharded cluster": the store and group tests through `mongos` and `TestTransactionsAreSingleShard` (Task 1 Step 4, Task 4 Step 6).

Everything else in the plan 6 notes is assigned to a later sub-plan in the roadmap's split (6b–6g), or listed there as not taken with a reason. Deferred minors of plans 2a–5 that no sub-plan of 6 takes stay deferred: they are test or cosmetic issues with no load or deployment effect.

---

## Decisions this plan makes (for the user's review)

The spec and roadmap leave these open; each is used above.

1. **Split row 6 into 6a–6g** (roadmap, under the table). The row has a foundation, a k8s part, a loadgen mode and six scenarios; SP1's plan 6 needed 25 files. Each sub-plan stays under the size rule and is written after the one before it has run, because the numbers depend on its results.
2. **`deploy/k8s` is 6b, not part of 6a.** It needs a MongoDB on the host for kind, a new image, and changes to four Tier 3 scenarios' pod counts and reach checks; with it 6a would pass the size rule. Nothing in 6c–6g needs k8s.
3. **`EnsureIndexes` shards the collections when it talks to `mongos`.** The shard keys are fixed by the spec; `msg` already refuses to serve without its indexes; the tests then get sharded collections with no hook; `shardCollection` with the same key is a no-op the second time.
4. **The test and stack clusters have 1 member per set on the dev box, 3 on the host.** 10 MongoDB processes do not fit 2GB beside the stack; the 1-member layout still runs every transaction through `mongos` and the shard servers.
5. **One `mongo-cluster.sh` for both the test script and `stack.sh`, with a START callback.** The two differ only in how a process is launched (pinning, logs, ours); the layout and the init order are one code path, as `redis-cluster.sh` is for Redis.
6. **Port offsets: `mongos` +40, `cfg` +41..43, `s0` +50..52, `s1` +60..62, `msg` +10/+11; test cluster base 27720.** Free ranges in SP1's map (Redis Cluster +20..35, loadgen +5..8, gateways +100); 27720 is next to `make test-mongo-local`'s 27717.
7. **WiredTiger cache 0.5GB per stack `mongod` (`STACK_MONGO_CACHE_GB`), 0.25GB in tests and `make deploy`.** 9 × 0.5GB fits the host beside the gateways; 0.25GB is MongoDB's minimum and the dev box's limit. The load sub-plans may raise it from `msgstack`'s measured `usage`.
8. **`T2_CPUS_MSG` pins `msg` and MongoDB; it defaults to the Logic set.** The load scenarios need to size them apart from Logic; old scenarios do not set it.
9. **`rsinit` grows `-members` and `-configsvr` and waits for one primary and all other members secondary.** The existing tool and its AlreadyInitialized rule cover `make deploy`'s restarts; a 3-member set needs an election; majority writes stall until the secondaries are up.
10. **A new tool `internal/testmongo/shards` (`add`, `info`), with no `mongosh`.** The tarball's `mongosh` is not fetched (M2 keeps only what runs); Go with the pinned driver is already there; `info` gives the scenario JSON to check.
11. **Default MongoDB priorities; no fixed primary.** 6e, which kills and steps down primaries, decides whether it needs a start layout like the Redis Cluster's `restore`.
12. **`cmd/msgprobe` as its own binary: one inline message (32 bytes) and one pulled (2,048 bytes), both required on their path.** It proves the address file, the Notify path and the Pull path end to end, which the stack's health checks cannot. Loadgen's messaging mode is 6c and measures at scale; a probe keeps 6a independent of it.
13. **`msgprobe` accepts any first seq, and requires the inline path only in a fresh conversation** (`inlineOK`). `make deploy` keeps data, so its restart check continues the old conversation at seq 3; there the new device holds nothing, and the SDK gap rule pulls.
14. **`make deploy` gets a one-node replica set (M12) with data in `$GOIM_HOME/mongo` and `rsinit` built into `$GOIM_HOME/bin`.** Transactions need a replica set; `rsinit` is idempotent and already tested; one node is what a single machine can run.
15. **`deploy_mark mongod` is its `--dbpath`.** `mongod` does not put its address in its process title, but its arguments carry the data directory, which is unique per `GOIM_HOME`.
16. **Stop timeouts: `mongod` 30s, `mongos` and `msg` 10s, as outer bounds; signaled-shutdown quiesce 1s.** A `mongod` flushes WiredTiger at shutdown; 30s is well above a small node's checkpoint; the others hold no data. Since MongoDB 5.0 `mongos` and replica set members wait 15s by default after SIGTERM (quiesce), so without the 1s setting every `mongos` stop would be killed at 10s.
17. **`msgstack` scenario with 2 gateways and a 30s idle window, mem budget 6GB.** As `foundation`: the layout, pinning, artifacts and a baseline, no load. The 6GB holds at idle only: at a full cache the 9 `mongod` take 9 × 0.5GB = 4.5GB of cache plus about 0.1–0.2GB base each, about 6GB with `mongos` for MongoDB alone, before Redis Cluster, Logic and the gateways. The load sub-plans size their budget from `msgstack`'s `usage`, not from this number.
18. **`stack_snapshot` writes `mongo.json` (the `shards info`), not each `mongod`'s `serverStatus`.** It is what this plan checks; 6d adds per-shard statistics when it measures load.
19. **`msgs` is split once at `{conv: "s:"}` and the upper chunk moves to the other shard; `uconv` is split at the middle of its hashed range only if 8.3.17 left it on one shard** (`testmongo.SpreadChunks`, run by `shards spread` in `stack_up` and by the cluster tests). A ranged key on an empty collection gives one chunk on the primary shard, and the balancer moves ranged data only after hundreds of MB, so without a split every `msgs` write of 6d–6g would hit one shard. Conversation IDs are not uniform: group IDs are `g:<appid>:<24 hex>` (uniform), one-to-one IDs are `s:<appid>:<uid>:<uid>` (the uids' own order; loadgen's share one prefix). The bound between the two kinds is the one split point that does not depend on uid format: groups on one shard, one-to-one on the other, and both shards take writes whenever the traffic has both kinds (6c's loadgen sends both). 6d measures the per-shard write rates and owns any finer split. It is not a product change: `EnsureIndexes` only shards.

### Review rulings (decided by the controller (auto run))

The adversarial review of this plan (O1–O5 important, then the minors) and the controller's ruling on each. Format: objection — ruling — reason — cost if wrong.

1. O1, `shardCollection` before the indexes adds a redundant `conv_1` index to `msgs` — accepted: the indexes first, then the shard command; the count stays 5 and the test asserts no `conv_1` (Task 1) — `{conv: 1, seq: 1}` supports the shard key, so a sixth index on the hottest write path buys nothing — cost if wrong: none beyond a test number.
2. O2, no chunk settings puts every `msgs` write on one shard — accepted, done in 6a: `msgs` split at `{conv: "s:"}`, the upper chunk moved to the other shard, and a check that each shard owns a `msgs` chunk (Task 1 `TestInfoOnTheLocalCluster`, Task 2 `stack_mongo_layout_ok`; decision 19) — the 2 × 3 layout must take writes on both shards for 6d–6g to measure it — cost if wrong: 6d measures one hot shard.
3. O3, the 15s signaled-shutdown quiesce turns a `mongos` stop into a kill at 10s — accepted: 1s quiesce on every `mongod` and `mongos` (`shutdownTimeoutMillisForSignaledShutdown`, `mongosShutdownTimeoutMillisForSignaledShutdown`, both found in the 8.3.17 binary), a timed stop of each role on the real binary (Task 1 Step 4, Task 4 Steps 5–6), the 30s/10s waits kept as outer bounds (decision 16) — a stop that ends in SIGKILL fails the health checks — cost if wrong: stops slow by up to 15s.
4. O4, the cluster suite on the 2GB dev box (memory, all of `./...`) — accepted: the target runs only the packages that use `internal/testmongo`, with `-p 1`, and the run records peak memory (`/usr/bin/time -v`) and the swap-in rise; a timing failure while swapping is rerun on the host first (Task 1) — the other packages add memory and time and no coverage — cost if wrong: a slower test run.
5. O5, "single-shard transactions proven through `mongos`" had no test that could fail — accepted: `TestTransactionsAreSingleShard` reads `commitTypes` on `mongos` around a send, a resend and two membership changes, with a control transaction that does raise `twoPhaseCommit` (Task 1) — a cross-shard transaction also commits, so only the counter shows it — cost if wrong: one extra test.
6. Minor, a changed `GOIM_PORT_BASE` meets a replica set config with the old port — fixed by the smaller change: `rsinit` moves a one-member set to the new address with a forced reconfig (`movedConfig`), checked by "up: a new port base keeps the messages" (Task 3) — the deploy already reads the port from its config at each start; only the stored member address was stale — cost if wrong: a user's node does not come up after a port change.
7. Minor, the hashed pre-split of `uconv` on 8.3 is not pinned — fixed: the chunk owners of `uconv` are checked in the same test as O2, and `SpreadChunks` splits `uconv` too when 8.3.17 left it on one shard (decision 19) — the layout is made explicit, not assumed — cost if wrong: a check fails for a server reason.
8. Minor, `msgstack` does not pin the MongoDB binary, and the `msg` CPU set is not counted — fixed: `STACK_MONGOD` is the fetched binary in `msgstack`, and `t2_cpusets_json` and `t2_clock_summary` count the `msg` set when `T2_CPUS_MSG` is set (Task 4 Steps 1–2) — a `mongod` on `PATH` would silently replace 8.3.17, and the later budgets read the per-set numbers — cost if wrong: none for SP1 scenarios (they do not set it).
9. Minor, `inline_ms` from `Send`'s return can be negative — fixed: both probe times are taken from just before the `Send` call (Task 2) — the notify can arrive before the ack — cost if wrong: none.
10. Minor, some plan-6 notes had no sub-plan — fixed in the roadmap: plan 4a O8 (`enqueue` locks per entry), plan 5 pulls from former members and plan 5's new dashboard series go to 6d; plan 3 minor 4 (Repair's fan-out deadline equals `RepairClaim`) goes to 6f — each matters under the load or drain that sub-plan runs — cost if wrong: a note is measured one sub-plan late.
11. Minor, the order makes k8s (6b) block the load sub-plans — fixed in the roadmap: 6b depends only on 6a and is not a dependency of 6c–6g; the load scenarios run on `stack.sh` as in SP1; 6d states the CPU split of `msg` and MongoDB as its own decision — load numbers should not wait for k8s, and one shared core for `msg` and 10 MongoDB processes would measure the pinning — cost if wrong: 6b is written later than it could be.
12. Minor, two text errors — fixed: decision 17's memory arithmetic (idle only; about 6GB for MongoDB alone at a full cache), and the macOS hint `brew tap mongodb/brew && brew install mongodb-community` in the plan, `mongo-fetch.sh` (Task 1), `deploy.sh` and `README.md` (Task 3) — cost if wrong: none.

## Not verified here

- Any load on the sharded cluster, chunk balancing under writes, the per-shard write rates of the by-kind split (decision 19), and jumbo chunks of busy groups: 6d.
- `make test-mongo-cluster-local` covers only the packages whose tests use `internal/testmongo`; the other packages do not touch MongoDB.
- A primary failover in a 3-member set during sends: 6e.
- `msg` and MongoDB in Kubernetes: 6b.
- macOS: `make deploy` with `mongod` from Homebrew is written for, not run (the dev box and the host are Linux).

## Execution Notes — part 1, dev box (2026-12-11)

Status: Tasks 1–3 and Task 4 Steps 1–4 are done on the dev box. Task 4 Steps 5–8 (the `msgstack` run and the 3-member cluster suite on the Tier 2 host, the review of that part, the final record) are open. The branch `feat/sp2-6` is not merged.

**Commits**
- Task 1: `9188257` test: run the store tests on a sharded MongoDB.
- Task 2: `e0a9c6c` (shards add compares hosts as a set), `67a1ddb` (rsinit waits for a writable primary), `0d93ae4` (msg on a sharded MongoDB in the stack).
- Task 3: `b2e2796` (msg and MongoDB in make deploy), `18d9bb4` (review fix: movedConfig unit test uses `bson.D`).
- Task 4 Steps 1–4: `7c278f9` (msgstack scenario).
- Final review fix wave: `62ae1a5` (msgstack `layout` fallback; stack_msg_test skips without mongos).

**Test runs (dev box, 2 cores, ~1.2GB available)**
- At `62ae1a5`: `make test` 102s, `make test-local` 131s, `make test-race-suite` 283s, `go vet ./...` 3s; all pass.
- `make test-mongo-cluster-local` (1 member per set), run alone: pass in 3:29; 97,609 pages swapped in; largest process 1.2GB RSS.
- `stack_msg_test.sh`: 11 checks pass, 21s alone; probe `inline_ms` 38, `pull_ms` 28; `stack_down` 3s.
- `make test-scripts`: pass (236s in Task 2).
- MongoDB stop times with the 1s quiesce: mongos 1.0–1.1s, mongod 0.3–0.8s. Without it, mongos was still up at the 10s limit and was killed.
- 8.3.17 put one `uconv` chunk on each shard by itself; `SpreadChunks` split `msgs` at `conv: "s:"` and moved the upper part to the other shard.
- rsinit ready with a real 3-member set (by hand, dev box): 11s.

**Decisions taken in execution (decided by the controller (auto run))**
1. Disk was 99% full; the Go build cache and scratch test binaries were deleted. Cost if wrong: a slower first build.
2. `TestTransactionsAreSingleShard` counts `singleShard + singleWriteShard + readOnly` and asserts no rise of `twoPhaseCommit.initiated` (the dedup resend is read-only). Cost: none.
3. A deadline failure with a `pswpin` rise is recorded and rerun on the host, not fixed by loosening a deadline. Cost: a real bug could hide as swap noise until the host run.
4. Commit trailers name the model that wrote the code.
5. Task 1 review minors 1 and 2 (rsinit ready before a writable primary with 3 members; `shards add` rerun compared hosts in order) were fixed in Task 2, each with a failing test first.
6. `msg.FileDial` stays a copy of `logic.FileDial` (plan-mandated; msg must not import logic). Cost: the two copies may drift.
7. The whole-branch final review ran now, over the dev-box part, so faults show before the host session; the host steps get a scoped review later.

**Deferred minors**
- `msgprobe` writes to the global `os.Stderr`; two spellings of the msg/MongoDB pinning default (`stack.sh`); `newDevice` returns a device with a nil client on error.
- `deploy_test.sh`: the free-port loop has no bound; one temp dir is made outside `$TMP`; an unchecked type assertion.
- `msgstack.sh`: the Redis artifact loop does not check there are 6 node files; the `msg` branch of `t2_clock_summary` has no test; CPU-set precedence is not documented.
- Task 1: "stopped mongos in killed" wording; an error names only one missing shard.
- `addShard` is not retried; fix only if it fails on the host.
- Flakes seen, not caused here: `loadgen_test.sh` "Address already in use" (once); `lib_test.sh` "windows: two named windows pass" (once).

**Notes for later sub-plans**
- 6b: once auth is on, `EnsureIndexes` needs the right to shard, and several msg replicas run it at once.
- 6d: CPUs 10 and 22 are one physical core, so msgstack's idle baseline of msg plus MongoDB is measured on one shared core.

**Watch on the first host run (Task 4 Step 5)**
- Does the 3-member config server set elect a primary within rsinit's 60s on its 2 pinned CPUs?
- Does a stop of a primary together with its secondaries still exit 0?

**Not verified yet:** anything with 3 members per set or with pinning in the stack; the msgstack run; the cluster suite on the host; macOS `make deploy` with Homebrew `mongod`; shellcheck (not installed).

## Execution Notes — part 2, Tier 2 host (2026-12-11)

Status: Task 4 Steps 5–8 are done. Plan 6a is done. The host `make test-scripts` at `c82808a` passed, `deploy_test.sh` included (mongod `nofile` raised from a soft 256). The branch `feat/sp2-6` is not merged.

Dev-box verify before merge (`c82808a` + docs): `make test` 104s, `make test-local` 128s, `make test-race-suite` 277s, `go vet` 3s, all rc=0.

**Commits (host part)**
- `dcacee6` test: list loadgen profiles in a fixed order.
- `4e50b9b` fix: raise the open-file limit for the test MongoDB.
- `2497eb9` test: compare the nofile metric with the gateway's limit.
- `c82808a` fix: raise the open-file limit for the deploy mongod (Step 7 review fix).

**Step 5: `msgstack` on the host (at `6d4cccb`)**
- Pass, rc 0. Report: `tier2-results/msgstack-20261211-062455.report.txt` (on the host).
- Total 279s: setup 200s, stack up 43s, `stack_down` 4s. 2 gateways.
- Pinning: gateways CPUs 6–9 and 18–21, logic 11 and 23, msg and MongoDB 10 and 22.
- Layout: s0 and s1, 3 members each. `msgs` chunks s0:1, s1:1. `uconv` chunks s0:1, s1:1.
- Probe: `first_seq` 1, inline 46ms, pull 80ms. `swap_in` 0. Artifacts ok (2 shards).
- Usage after 30s idle: each mongod (9) 218–242MB RSS and about 0.015–0.021 cores; mongos 83MB; msg 26MB; logic 22MB; gateways 28–29MB; Redis 8MB each (6).
- `mem_budget`: wants 6GB, 27GB available. msg CPU clocks: mean 2241MHz.
- Watch items from part 1: msgstack passed with 3-member sets and pinning, and `stack_down` took 4s, so both held.

**Step 6: `GOIM_MONGO_MEMBERS=3 make test-mongo-cluster-local`**
- First run: FAIL after 32m52s. msgstore and msg passed. In sdk, `TestE2ERemovedWhileOfflineGetsTheNotice` failed ("could not find host matching read preference primary for set s0"); then sdk, testmongo and shards timed out at 10m. Two mongo processes ended with a segfault message from the starter.
- A rerun of sdk alone passed (42.5s). A full-suite rerun with the logs kept failed again: `mongo-s1-0` and `mongo-s1-1` aborted (fassert 50853 in WiredTiger), just after "Too many open files".
- Root cause: the open-file limit (EMFILE). Each test database adds WiredTiger files, and dropped ones close late, so open files grow over msgstore, msg and sdk. The host soft `nofile` is 1024 (hard 2097152); `host-setup.sh` raises only the hard limit. The dev box soft limit is 1,048,576, so it never hit this. Two members of one shard aborted, the shard lost its majority, and the later tests hung. `msgstack` passed because it uses one database.
- Fix `4e50b9b`: `mongo_raise_nofile` raises the soft limit before mongod and mongos start (target 64000, floor 16384). It refuses with a clear message if the hard limit is below the floor. `mongo-local.sh` gets the same fix. Dev-box shard peak: 1124 open files. Repro: soft limit 256 crashed at database 26.
- Rerun after `4e50b9b`: PASS, rc 0, 1m58.6s (msgstore 15.1s, msg 16.9s, sdk 41.9s, testmongo 1.1s, rsinit 1.0s, shards 1.3s). Stop: mongos 1.1s, mongod 1.4s. No segfault.

**Host-only test bugs (fixed, each RED then GREEN)**
- `dcacee6`: `loadgen_test.sh` expected the profile file order of the C locale; the host uses `en_US.UTF-8`. The test now lists with `LC_ALL=C`.
- `2497eb9`: `stack_test.sh` compared the gateway's `nofile` metric with the test shell's `ulimit -n`. Go raises its soft limit at start, so the two differ when soft and hard differ (host 1024/2097152). The test now reads the gateway's own `/proc` limits. Pre-existing since SP1.

**Other host runs**
- `make test-local`: pass (after `4e50b9b`).
- `make test-scripts` at `2497eb9`: pass, rc 0.

**Step 7: scoped review (`6d4cccb..2497eb9`)**
- 0 critical. 1 important: `deploy.sh` started mongod at the caller's soft `nofile` (the `deploy_test.sh` low-limit case started it at 256). Fixed in `c82808a`: `deploy.sh` calls `mongo_raise_nofile` before it starts mongod. RED: mongod `nofile` 256, want 64000. GREEN: `deploy_test.sh` all pass on the dev box and on the host.
- 4 minors, deferred:
  - `stack_msg_test.sh` expects exactly 64000; it fails if the hard limit is between 16384 and 64000.
  - On macOS the refusal message says "hard limit unlimited".
  - The `stack_test.sh` `nofile` check is weaker than a check against `ulimit -Hn`.
  - `stack_msg_test.sh` hides stderr.

**Deferred from part 1 (still open)**
- 6b: with auth on, `EnsureIndexes` needs the right to shard, and several msg pods run it at once.
- `addShard` is not retried. The host run did not need it, so it stays as is.
- 6d: CPUs 10 and 22 are one physical core, so the msgstack idle baseline of msg plus MongoDB is on one shared core.
- Flakes, not caused here: `loadgen_test.sh` "Address already in use"; `lib_test.sh` "windows: two named windows pass".
