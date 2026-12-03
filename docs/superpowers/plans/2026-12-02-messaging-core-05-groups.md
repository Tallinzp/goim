# Messaging Core Plan 5 — Groups — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Users create groups, add members, leave and remove members. Each change is one single-shard transaction that changes the head and writes a `system` message. Its fan-out applies the change to `uconv` (`join` on new members; `left` and `last` on the one who left or was removed). The owner is handed over when the owner leaves. Requests are limited to 100 uids and groups to 500 members. Every device of a removed member, also one that was offline at the removal, gets the removal notice and nothing after it: the head keeps former members, and a former member may pull up to its `left` (spec change `39700c5`, the user's option E). The SDK has the four group calls. Tests prove the spec's membership rows.

**Architecture:** Four new client commands (`GROUP_CREATE`/`ADD`/`LEAVE`/`REMOVE`) are forwarded by the gateway to one new RPC `Msg.Group` (M4) and answered with `GROUP_RESP{code, conv, seq, ts}`. `internal/msgstore` gets `Group` (the membership transaction; the system message body is a `clientpb.GroupChange`), `FanOutChange` (the index effects), and a **former-member pull**: the head's `former.<uid> = {join, left}`, written in the membership transaction, lets a former member pull `(join − 1, left]`; authorization stays exact and from the head. `internal/msg` checks slot ownership as for `SEND`, fans the system message out to the members **and** the removed user, notifies them (inline when small, the caller's connection excluded), and makes Repair redo a system message's effects from its body. The SDK's group calls step `Held` like `Send`. Catch-up after a sync pulls an inactive entry up to `Left`, so a device that was offline at its removal gets the notice.

**Tech Stack:** Go, MongoDB 8.x transactions (one-node replica set in tests), `go.mongodb.org/mongo-driver/v2`, gRPC, protobuf (`make proto`), Prometheus client, `testing/synctest` (SDK unit tests).

**Spec:** `docs/superpowers/specs/2026-11-30-messaging-core-design.md` (*the spec*, with the change of `39700c5`: head field `former`, former-member pull): *Groups*, *Data model* (`members`, `former`, `owner`, `mver`, `uconv` `join`/`left`, "active"), *Send path* step 4 (member list at `mver`), *Repair* (a system message's membership effect), *Sync, pull and read position* (*Pull*), *Client protocol additions* (`GROUP_*` / `GROUP_RESP`, 8,192-byte client frames), *Verification* (membership rows). Roadmap: `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md`, row 5, choices M4, M6, M13, M14. Plan 4b: `docs/superpowers/plans/2026-12-02-messaging-core-04b-notify-sdk.md` (*What plan 5 gets*). The final review of plan 4b, section *What plan 5 (groups) needs from the SDK*, is covered item by item (see *Decisions*).

## Global Constraints

- One membership change = one single-shard transaction on `msgs` (snapshot read, `majority` write, `WithTransaction`): it updates the head (`members`, `former`, `owner`, `mver + 1`, `next + 1`, `last_ts = max(now, last_ts)`) and inserts a message `{seq = next, kind: "system", from: actor, from_dev: actor's device_id, body: GroupChange, ts = last_ts, fanned: false, exp = ts + Retention}` with no `cmid`. Nothing else writes the head of a group.
- `GroupCreate`: the creator is the owner. The system message is `seq` 1 and every member's `join` is 1. `GroupAdd`: any member may add; a new member's `join` is the `seq` of the add's system message. `GroupLeave`, and `GroupRemove` (owner only): the user is deleted from `members` and `former.<uid>` is set to `{join: its join, left: seq}`. An add deletes the new members from `former`.
- `former` holds at most **500** entries (`MaxGroupFormer`): when a leave or removal would make it 501, the entry with the lowest `left` (ties: lowest uid) is deleted in the same write; that user then gets `NOT_MEMBER` on a pull.
- Owner hand-over: if the owner leaves, the member with the lowest `join` becomes owner, ties → the lowest uid. When the last member leaves, `owner` is `""` and the head stays (the conversation is left to expire).
- Limits: at most **100** uids per request (`MaxGroupUIDs`), at most **500** members per group (`MaxGroupMembers`); both in `msgstore.Config`.
- Fan-out of a system message at `seq`: targets = the members with `join ≤ seq` (the member list at the new `mver`) ∪ `ch.uids` (every op: the users the change names, also when they are no longer members, so a late Repair of an add still sets their `join`). New members: `join = max(join, seq)`, `last = max(last, seq)`. Users who left: `left = max(left, seq)`, `last = max(last, seq)`. The others: `last = max(last, seq)`. Every write is the existing "max" pipeline (`entryUpdate`), so order and repetition do not matter.
- Pull (spec, *Pull*, changed in `39700c5`): one exact read of the head's `members.<uid>` and `former.<uid>`. A member: `seq > max(after_seq, join − 1)`. A former member with `after_seq < left`: `max(after_seq, join − 1) < seq ≤ left`. Anyone else: `NOT_MEMBER`. A former member with `after_seq ≥ left`: OK with an empty page (ruling F1, spec `39700c5`). The user's `uconv` entry is never read for authorization.
- Group requests need slot ownership like `SEND` (the same cache, `NOT_OWNER` / `OWNER_MISSING` / `UNAVAILABLE`, `SendTimeout`).
- `NOTIFY` of a system message: like a user message (inline at most `InlineMax` 1,024 bytes, else plain), to every online device of the targets except the calling connection.
- Client frames stay at most 8,192 bytes: 100 uids of up to 64 bytes fit in a `GroupAdd` / `GroupCreate`.
- SDK: `Held` = the highest `seq` handed to the app or acknowledged to this device (`Send`, group calls). `Event.ByPull` marks pulled messages. `Config.NoAutoSync` keeps working unchanged: loadgen and the race suite make no group calls and see no catch-up.
- Tests on the 2-core dev box: no assertion on a time below 100ms; counters and events are polled with deadlines (5s for a step, 15s for a sync, 60s for a whole e2e test).
- Commits: STE style (imperative subject ~60 chars, short sentences, refs on their own line), ending with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

The inputs most likely to bite a user that the spec implies but does not spell out. Each one has a test in the task named.

1. **A `GROUP_CREATE` whose `GROUP_RESP` was lost is resent** (the SDK retries a lost connection with the same request). Expected: one group, the same `conv` and `seq` 1 in both answers. → Task 2, `TestGroupCreateIsIdempotent`; Task 5, `TestGroupCallRetriesWithTheSameRequest`.
2. **A device is offline when its user is removed, and comes back later.** Expected: after its login sync it gets the removal notice (by pull), never a message after it, and the conversation shows as inactive. → Task 3, `TestRemovedMemberPullsUpToLeft`; Task 5, `TestCatchupPullsALeftConversationUpToLeft`, `TestE2ERemovedWhileOfflineGetsTheNotice`.
3. **A user leaves and is added again.** Expected: the messages between the leave and the new add are never visible; the old `Held` makes one pull, which starts at the new `join`; the index entry is active again. → Task 3, `TestRejoinPullsFromTheNewJoin`; Task 5, `TestE2EGroupCreateAddLeaveRejoin`.
4. **`GroupAdd` names users who are members already, a uid twice, or the caller.** Expected: only the real newcomers join; when there is none, nothing is written and the answer is OK with `seq` 0. → Task 2, `TestGroupAddSkipsMembers`.
5. **The owner leaves.** Expected: the member with the lowest `join` (ties: lowest uid) becomes owner and can remove; the old owner cannot. When the last member leaves, the group is empty and nobody can add. → Task 2, `TestGroupLeaveHandsOverTheOwner`.

---

## File Structure

| File | Task | Responsibility |
|---|---|---|
| `api/client.proto`, `api/internal.proto`, generated `api/clientpb`, `api/internalpb` | 1 | `CMD_GROUP_*`, `GroupCreate/Add/Leave/Remove`, `GroupResp`, `GroupChange`, `GroupOp`, `MSG_CODE_NOT_GROUP_OWNER`; `Msg.Group`, `GroupRequest` |
| `internal/gateway/forward.go`, `gateway.go`, `metrics.go`, `forward_test.go` | 1 | forward the four commands; label `group`; help texts |
| `internal/msgstore/group.go`, `group_test.go` | 2, 3 | `GroupConvFor`, `Group` (the transaction), `DecodeChange`, `ChangeTargets`, `FanOutChange` |
| `internal/msgstore/store.go` | 2 | `Config.MaxGroupMembers`, `MaxGroupUIDs`, `MaxGroupFormer`; `head.Former`; `ErrNotGroupOwner` |
| `internal/msgstore/conv.go`, `conv_test.go`, `helpers_test.go` | 2 | `GroupConv` removed; tests use `GroupConvFor` |
| `internal/msgstore/pull.go`, `pull_test.go`, `uconv.go`, `uconv_test.go` | 3 | the former-member pull (`memberRange`); `MarkRead` members only |
| `internal/msgstore/repair.go`, `repair_test.go` | 3 | `Unfanned.Body` |
| `internal/msg/group.go`, `group_test.go` | 4 | `Service.Group` |
| `internal/msg/fanout.go`, `fanout_test.go` | 4 | fan-out and Repair of system messages |
| `internal/msg/service.go`, `metrics.go`, `helpers_test.go` | 4 | `Messages` interface, code mapping, `Groups` metric, `fakeMsgs` |
| `internal/sdk/group.go`, `group_test.go` | 5 | `GroupCreate/Add/Leave/Remove`, `GroupResult` |
| `internal/sdk/notify.go`, `notify_test.go` | 5 | `readTo`: catch-up and `Catchup` up to `Left` on an inactive entry; `convGW` answers `GROUP_*` |
| `internal/sdk/group_e2e_test.go` | 5 | the end-to-end group tests |

---

### Task 1: Protocol and gateway forwarding

**Files:**
- Modify: `api/client.proto`, `api/internal.proto`; regenerate with `make proto`
- Modify: `internal/gateway/forward.go`, `internal/gateway/gateway.go:164`, `internal/gateway/metrics.go:58-59,137-138`
- Test: `internal/gateway/forward_test.go`

**Interfaces:**
- Consumes: `msgCmd`, `msgCmds`, `forward` (plan 2a).
- Produces:

```proto
// client.proto, enum Cmd
CMD_GROUP_CREATE = 21; // client: GroupCreate
CMD_GROUP_ADD = 22;    // client: GroupAdd
CMD_GROUP_LEAVE = 23;  // client: GroupLeave
CMD_GROUP_REMOVE = 24; // client: GroupRemove
CMD_GROUP_RESP = 25;   // server: GroupResp, for any of the four

// enum MsgCode
MSG_CODE_NOT_GROUP_OWNER = 8; // GROUP_REMOVE by a member who is not the owner (final)

// GroupCreate makes a group of the caller (its owner) and uids. cmid
// (1-64 bytes) makes a resend return the same group.
message GroupCreate { repeated string uids = 1; string cmid = 2; }
message GroupAdd    { string conv = 1; repeated string uids = 2; }
message GroupLeave  { string conv = 1; }
message GroupRemove { string conv = 1; string uid = 2; }

// GroupResp: seq and ts are the system message's; seq 0 with OK means
// nothing changed (the uids were members already, or were not members).
message GroupResp {
  MsgCode code = 1;
  string conv = 2;
  int64 seq = 3;
  int64 ts = 4;
}

enum GroupOp {
  GROUP_OP_UNSPECIFIED = 0;
  GROUP_OP_CREATE = 1;
  GROUP_OP_ADD = 2;
  GROUP_OP_LEAVE = 3;
  GROUP_OP_REMOVE = 4;
}

// GroupChange is the body of a SYSTEM message (spec: Groups). uids: CREATE,
// every member (the creator first, then sorted); ADD, the new members
// (sorted); LEAVE, the actor; REMOVE, the removed user. owner: the owner
// after the change when it changed (CREATE: the creator), else "".
message GroupChange {
  GroupOp op = 1;
  string actor = 2;
  repeated string uids = 3;
  string owner = 4;
}

// internal.proto, service Msg
rpc Group(GroupRequest) returns (goim.client.v1.GroupResp);

message GroupRequest {
  Caller caller = 1;
  oneof op {
    goim.client.v1.GroupCreate create = 2;
    goim.client.v1.GroupAdd add = 3;
    goim.client.v1.GroupLeave leave = 4;
    goim.client.v1.GroupRemove remove = 5;
  }
}
```

- Gateway: four `msgCmds` entries, each `label: "group"`, `resp: CMD_GROUP_RESP`, not `heavy`, `reply` → `&clientpb.GroupResp{Code: code}`, `call` wraps the decoded body in its `GroupRequest` oneof and calls `c.Group`. `gateway.go:164` routes the four commands to `g.forward`.

- [ ] **Step 1: Write the failing tests** in `forward_test.go`. First give `fakeMsg` a `groups []*pb.GroupRequest` field and a `Group` method (records the request, waits like `Send`, then answers `GroupResp{OK, conv "g:app:" + 24×"a", seq 5, ts 50}`).

```go
func TestGroupCommandsAreForwarded(t *testing.T)
// online u1; frames GROUP_CREATE{uids [u2 u3], cmid "c1"} req 31, GROUP_ADD{conv g, uids [u4]} req 32,
// GROUP_LEAVE{conv g} req 33, GROUP_REMOVE{conv g, uid u2} req 34.
// → four GROUP_RESP frames with req_ids 31..34, each code OK, conv g, seq 5.
// f.groups[i] has the matching oneof (GetCreate().Uids == [u2 u3], GetCreate().Cmid == "c1", GetAdd().Uids == [u4],
//   GetLeave().Conv == g, GetRemove().Uid == "u2"), and Caller.Uid "u1" with a non-empty Owner.
// msg_requests_total{group,ok} == 4.

func TestGroupFailureAnswersUnavailable(t *testing.T)
// f.group returns a gRPC error → GROUP_RESP{code UNAVAILABLE} with the req_id; msg_requests_total{group,unavailable} == 1.

func TestGroupBadBodyAnswersBadRequest(t *testing.T)
// GROUP_ADD with body []byte{0xff} → GROUP_RESP{BAD_REQUEST}; msg not called; connection open.

func TestGroupIsNotHeavy(t *testing.T)
// f.block set; 2 PULLs in flight (the heavy limit); a GROUP_LEAVE is still forwarded (len(f.groups) == 1), no BUSY for it.
```

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/gateway/ -run 'Group'`
Expected: build failure (`clientpb.GroupCreate` undefined).

- [ ] **Step 3: Implement.** Add the protos and run `make proto`. Add the four `msgCmds` entries and the routing. Update the `MsgRequests` comment and help to "SEND, PULL, SYNC, READ and GROUP_*" and the `MsgBusy` help to "SEND, PULL, SYNC, READ and GROUP_* refused with Busy" (plan 3 minor 5). `msg.Service` still builds: `UnimplementedMsgServer` answers `Group` with `Unimplemented` until Task 4.

- [ ] **Step 4: Run**

Run: `go build ./... && go test ./internal/gateway/... ./api/...` and `go vet ./internal/gateway/`
Expected: PASS.

- [ ] **Step 5: Commit**

```
feat: add the group commands and forward them to msg

GROUP_CREATE, GROUP_ADD, GROUP_LEAVE and GROUP_REMOVE go to one
new RPC, Msg.Group, and come back as GROUP_RESP. The system message
body is a GroupChange. NOT_GROUP_OWNER is a new final code.

Refs: plan 5 Task 1; spec Groups, Client protocol additions; M4
Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
```

---

### Task 2: The membership transaction

**Files:**
- Create: `internal/msgstore/group.go`, `internal/msgstore/group_test.go`
- Modify: `internal/msgstore/store.go` (`Config`, `DefaultConfig`, errors, `head.Former`)
- Modify: `internal/msgstore/conv.go`, `conv_test.go`, `helpers_test.go` (`GroupConv` removed)

**Interfaces:**
- Consumes: `head`, `Message`, `ParseConv`, `KindSystem`, `TypeGroup`, the transaction options of `Send` (plan 1), `clientpb.GroupChange` / `GroupOp` (Task 1).
- Produces:

```go
// store.go
var ErrNotGroupOwner = errors.New("msgstore: not the group owner")
// Config gets:
MaxGroupMembers int // default 500
MaxGroupUIDs    int // default 100: uids in one request
MaxGroupFormer  int // default 500: former entries per head
// head gets:
Former map[string]Former `bson:"former,omitempty"` // uid → its last membership; group only
// Former is a former member's last membership (spec, Data model, 39700c5).
type Former struct {
	Join int64 `bson:"join"`
	Left int64 `bson:"left"`
}

// group.go
// conv.go: GroupConvFor replaces GroupConv(appid, bson.ObjectID), which is
// removed (it has no caller left; conv_test.go and helpers_test.go's group()
// use GroupConvFor with random uids).
// GroupConvFor returns the ID of the group creator makes with cmid:
// g:<appid>:<the first 24 hex digits of SHA-256(appid 0x00 creator 0x00 cmid)>.
// The same request always names the same group, so a resend is a dedup hit.
func GroupConvFor(appid, creator, cmid string) (string, error)

// GroupReq is one membership change.
type GroupReq struct {
	AppID    string
	Actor    string // the caller's uid
	ActorDev string // the caller's device_id
	Op       clientpb.GroupOp
	Conv     string   // ADD, LEAVE, REMOVE
	UIDs     []string // CREATE, ADD: the users to add; REMOVE: exactly one, the user to remove
	Cmid     string   // CREATE only, 1..MaxCmid bytes
}

// GroupResult is the change's system message. Seq 0: nothing changed (no
// message, no fan-out).
type GroupResult struct {
	Conv          string
	Seq, TS, MVer int64                 // MVer: the head's mver after the change; 0 when Dup
	Members       []string              // after the change, sorted; nil when Dup or Seq 0
	Change        *clientpb.GroupChange // the system message body; nil when Seq 0
	Dup           bool                  // CREATE resent: the group exists; Seq 1, its TS, its Fanned
	Fanned        bool
}

// Group applies one membership change in one transaction (spec: Groups).
func (s *Store) Group(ctx context.Context, r GroupReq) (GroupResult, error)

// DecodeChange decodes a system message body; an error is ErrBadRequest.
func DecodeChange(body []byte) (*clientpb.GroupChange, error)
```

Rules (each is a test below):
- Validation before the transaction: `ValidUID(Actor)`; every uid valid; `len(UIDs) ≤ MaxGroupUIDs`; CREATE `Cmid` 1..`MaxCmid` bytes; ADD at least one uid; REMOVE exactly one uid and not the actor; ADD/LEAVE/REMOVE `Conv` parses as a group (one-to-one → `ErrBadRequest`) of `AppID` (another appid → `ErrNotMember`). Duplicates in `UIDs` are dropped; CREATE and ADD drop the actor. CREATE with `1 + len(uids) > MaxGroupMembers` → `ErrTooLarge`.
- CREATE: `conv = GroupConvFor(...)`. The transaction first reads the head, as `sendTxn` reads its dedup key first: a head exists → read message `seq` 1: `kind system` and `from == Actor` → `Dup` result with its `TS`, `Fanned` and decoded `Change`; otherwise `ErrBadRequest` ("cmid clash"). No head → insert the head `{next 1, last_ts now, type group, members {actor and uids: 1}, owner actor, mver 1}` and the message `seq` 1. A duplicate key (a concurrent create of the same request) reruns the whole transaction, up to `sendTries`, like `Send`; the rerun takes the `Dup` path.
- ADD: no head, or the actor not in `members` → `ErrNotMember`. New = uids not in `members`; none → `GroupResult{Conv}` (Seq 0). New members are `$unset` from `former`. `len(members) + len(new) > MaxGroupMembers` → `ErrTooLarge`, nothing written.
- LEAVE: no head or the actor not a member → `GroupResult{Conv}` (Seq 0). `former.<actor> = {join, left: seq}`; the actor was owner → hand-over (Global Constraints).
- REMOVE: no head or the actor not a member → `ErrNotMember`; the actor not the owner → `ErrNotGroupOwner`; the target not a member → Seq 0. `former.<target> = {join, left: seq}`.
- LEAVE/REMOVE with `len(former) == MaxGroupFormer` before the change: the same write `$unset`s the entry with the lowest `left` (ties: lowest uid).
- The head write: read the head in the transaction, then one `FindOneAndUpdate` with filter `{conv, seq: 0, mver: <read mver>}` and `$inc {next: 1, mver: 1}`, `$max {last_ts: now}`, `$set` / `$unset` of `members.<uid>` and `former.<uid>` (a uid has no `.`), `$set owner`, returning the new `next`, `last_ts`, `mver`. No match → an error (a write conflict that `WithTransaction` did not retry; the caller sees `UNAVAILABLE`). New members' `join` is the read `next + 1`, which equals the returned `next` inside the snapshot transaction.

- [ ] **Step 1: Write the failing tests** in `group_test.go` (real MongoDB; skip without `GOIM_MONGO_URI` like the other store tests). Add a helper `grp(t, s, GroupReq) GroupResult` that fails `t` on an error, and use `AppID "app"`.

```go
func TestGroupDefaults(t *testing.T)
// DefaultConfig().MaxGroupMembers == 500, MaxGroupUIDs == 100, MaxGroupFormer == 500.

// conv_test.go: TestGroupConvForm becomes
func TestGroupConvForFormAndStability(t *testing.T)
// GroupConvFor("app", "u1", "k") == itself again, matches ^g:app:[0-9a-f]{24}$, ParseConv ok;
// another cmid or creator → another ID; a bad appid → ErrBadRequest.

func TestGroupCreate(t *testing.T)
// a, b, c fresh uids. Group(CREATE, actor a, uids [b c b a], cmid "k1") →
// Conv == GroupConvFor("app", a, "k1") and ParseConv(Conv).Type == TypeGroup; Seq 1, MVer 1, Members == sorted [a b c].
// head: next 1, type group, owner a, members {a:1 b:1 c:1}, mver 1.
// message seq 1: kind system, from a, from_dev "d-"+a, no cmid, fanned false, ts == head last_ts.
// DecodeChange(body) == {CREATE, actor a, uids [a, then b c sorted], owner a}; Change equals it.
// Group(CREATE, actor a, no uids, cmid "k2") → OK, members {a:1}.

func TestGroupCreateIsIdempotent(t *testing.T)
// the same (a, "k1") twice → second: Dup true, same Conv, Seq 1, same TS, Members nil;
// countMsgs(conv, {}) == 2 (head + seq 1). (a, "k3") → another Conv. (b, "k1") → another Conv.

func TestConcurrentGroupCreatesMakeOneGroup(t *testing.T)
// two goroutines run Group(CREATE, a, [b], "k9") at once, 10 rounds with fresh cmids:
// each round both return the same Conv and Seq 1, no error, exactly one of them Dup; countMsgs == 2.

func TestGroupRejectsBadRequests(t *testing.T)
// ErrBadRequest for: CREATE with 101 uids; CREATE with uid "a:b"; CREATE cmid "" and 65 bytes;
// ADD with no uids; ADD to a one-to-one conv; REMOVE with 0 or 2 uids; REMOVE of the actor.
// ErrNotMember for: ADD to a group conv of appid "app2" with AppID "app"; ADD to a group with no head.

func TestGroupAddSkipsMembers(t *testing.T)
// create (a: [b c]) seq 1; send twice from a (seq 2, 3).
// Group(ADD, actor b, uids [d c d b]) → Seq 4, MVer 2, Members sorted [a b c d]; head members d:4, c:1;
// Change {ADD, actor b, uids [d], owner ""}.
// Group(ADD, actor a, uids [c d]) → Seq 0, Conv set; head next 4, mver 2; no message seq 5.
// Group(ADD, actor e (not a member), uids [f]) → ErrNotMember.

func TestGroupMemberLimit(t *testing.T)
// newStoreWith(cfg MaxGroupMembers 4): create (a: [b c]); ADD [d] → OK (4 members);
// ADD [e] → ErrTooLarge; head members 4, next 2, mver 2 (unchanged).
// CREATE (x: 4 uids) → ErrTooLarge, no head.

func TestGroupLeaveHandsOverTheOwner(t *testing.T)
// create (a: [b c]) seq 1; ADD (a: [d]) seq 2. Let o = min(b, c).
// LEAVE by a → Seq 3, owner o, members {b:1 c:1 d:2}, Change {LEAVE, actor a, uids [a], owner o}.
// REMOVE by a of d → ErrNotMember. REMOVE by d of b → ErrNotGroupOwner.
// LEAVE by d (not owner) → Seq 4, owner still o, Change.Owner "".
// LEAVE by a again → Seq 0. LEAVE by the two left (owner first) → owner "" after the last, members {}.
// ADD by o → ErrNotMember. Send from o → ErrNotMember.
// head former: a {join 1, left 3}, d {join 2, left 4}, and the last two with their left seqs.

func TestGroupRemove(t *testing.T)
// create (a: [b c]); REMOVE by a of b → Seq 2, members {a:1 c:1}, owner a, Change {REMOVE, actor a, uids [b], owner ""}.
// REMOVE by a of b again → Seq 0. Send from b → ErrNotMember. head former b == {join 1, left 2}.
// ADD (a: [b]) → seq 3; former has no b; members b:3.

func TestGroupFormerIsCapped(t *testing.T)
// newStoreWith(cfg MaxGroupFormer 2): create (a: [b c d]); REMOVE b (seq 2), c (3), d (4)
// → former has c and d only (b, the lowest left, dropped).

func TestGroupChangesAndSendsKeepSeqsConsecutive(t *testing.T)
// create (a: [b]); 4 goroutines send 15 messages each (2 from a, 2 from b) while a 5th adds 5 new uids,
// one ADD each. After all: head next == 1 + 60 + 5; every seq 1..next exists once (countMsgs);
// each added uid's join equals the seq of the system message whose Change names it.
```

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/msgstore/ -run 'Group'`
Expected: build failure (`GroupReq` undefined).

- [ ] **Step 3: Implement** `group.go` and the `store.go` additions by the rules above. The system message is built as in `sendTxn` (`Exp = UnixMilli(last_ts) + Retention`), with `Cmid` empty (the partial dedup index covers `kind: user` only). `DecodeChange` uses `proto.Unmarshal` into a `clientpb.GroupChange` (msgstore now imports `api/clientpb`; the gateway's layer test is unaffected).

- [ ] **Step 4: Run**

Run: `GOIM_MONGO_URI=... go test -race -count=1 -run 'Group' ./internal/msgstore/` (or `make test-mongo-local`), then `go test ./internal/msgstore/` (no URI: they skip).
Expected: PASS.

- [ ] **Step 5: Commit**

```
feat: store group membership changes in one transaction

Create, add, leave and remove change the head and write a system
message in one transaction. The group ID comes from the creator
and cmid, so a resent create finds the same group. The owner is
handed over to the member with the lowest join.

Refs: plan 5 Task 2; spec Groups, Data model
Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
```

---

### Task 3: Membership effects in the index, and the former member's pull

**Files:**
- Modify: `internal/msgstore/group.go`, `internal/msgstore/group_test.go`
- Modify: `internal/msgstore/pull.go`, `internal/msgstore/pull_test.go`, `internal/msgstore/uconv.go`, `internal/msgstore/uconv_test.go`
- Modify: `internal/msgstore/repair.go`, `internal/msgstore/repair_test.go`

**Interfaces:**
- Consumes: `entryUpdate`, `UconvID`, `Entry.Active`, `memberJoin` (plan 3), `Group`, `DecodeChange` (Task 2).
- Produces:

```go
// group.go
// ChangeTargets returns uids ∪ ch.Uids (every op), sorted, each once: the
// fan-out and notify targets of ch's system message. A user the change
// names is a target even when it is no longer a member (a late Repair).
func ChangeTargets(uids []string, ch *clientpb.GroupChange) []string

// FanOutChange is FanOut for a system message: one unordered bulk write
// over ChangeTargets(uids, ch). ch's CREATE/ADD uids get last and join =
// max(·, seq); its LEAVE/REMOVE uids get last and left = max(·, seq); the
// others last = max(last, seq).
func (s *Store) FanOutChange(ctx context.Context, appid, conv string, seq int64, uids []string, ch *clientpb.GroupChange) error

// repair.go: Unfanned gets
Body []byte `bson:"body"` // a system message's GroupChange (the claim projects it)
```

- Pull (`pull.go`): `memberJoin` becomes `memberRange(ctx, c, uid) (join, left int64, found bool, err error)`, one head read projecting `members.<uid>` and `former.<uid>`: a member → `left` 0; a former member → its `join`, `left`; neither → not found. A former member with `AfterSeq ≥ left` → `ErrNotMember`. Else `from = max(AfterSeq, join − 1, 0)` and, for a former member, the find filter adds `seq ≤ left`; `More` means messages remain up to `left`. `MarkRead` keeps "members only" (a former member's `READ` is `NOT_MEMBER`, by design).

- [ ] **Step 1: Write the failing tests.** In `group_test.go` add a helper `entry(t, s, uid, conv) (Entry, bool)` that reads `Sync(ver 0)`. The pull tests need no fan-out: the head alone authorizes.

```go
func TestFanOutChangeSetsJoinAndLeft(t *testing.T)
// conv = group(t). FanOutChange(app, conv, 4, [a b], {ADD, uids [d]}) → d: last 4, join 4, left 0, active;
//   a, b: last 4, join 0. FanOutChange(app, conv, 6, [a d], {REMOVE, uids [b]}) → b: last 6, left 6, not active;
//   a, d: last 6. ChangeTargets([a d], {REMOVE, [b]}) == sorted [a b d].
// Applying the second write again changes only ver (entry fields equal).

func TestLateAddFanOutStillSetsJoin(t *testing.T)   // review O1
// create (a: [b]) seq 1; ADD d: seq 2, NOT fanned; REMOVE d: seq 3, FanOutChange(Members, Change).
// Then the late one, as Repair does it: uids = Members(conv, 2) (d is gone) and FanOutChange(..., 2, uids, ADD [d])
// → d's entry: join 2, left 3, last 3, not active.

func TestStaleFanOutKeepsARemovedMemberHidden(t *testing.T)   // spec Verification row
// create (a: [b]) seq 1 (fan out with FanOutChange); send from a: seq 2, NOT fanned yet (the stale fan-out).
// REMOVE b: seq 3, FanOutChange(..., result.Members, Change).
// Now the stale one: FanOut(app, conv, 2, [a b]) → b: last 3, left 3, not active. Sync for b after
// the stale write still shows Active false. The two writes in the other order give the same b entry.

// pull_test.go
func TestRemovedMemberPullsUpToLeft(t *testing.T)
// create (a: [b]) seq 1; sends from a: 2, 3; REMOVE b: seq 4; send from a: 5.
// Right after the removal commits (no fan-out at all): Pull(b, 0) → seqs [1 2 3 4], More false; Pull(b, 2) → [3 4];
// Pull(b, 4) → ErrNotMember; Pull(b, 9) → ErrNotMember. Pull(b, 0, limit 2) → [1 2] More true; Pull(b, 2, limit 2) → [3 4] More false.
// Seq 4's body decodes to {REMOVE, actor a, uids [b]}.

func TestNewMemberCannotPullBeforeJoin(t *testing.T)   // spec Verification row
// create (a: [b]); sends 2, 3; ADD c: seq 4; send 5. Pull(c, 0) → [4 5].

func TestRejoinPullsFromTheNewJoin(t *testing.T)
// create (a: [b]); send 2; REMOVE b: 3 (fanned); send 4; ADD b: 5 (fanned); send 6 (fanned).
// Pull(b, after 2) → [5 6]. b's entry: join 5, left 3, last 6, Active.
// LEAVE b: 7 → Pull(b, 2) → [5 6 7] (from the latest join to left); head former b == {join 5, left 7}.

func TestDroppedFormerMemberIsNotMember(t *testing.T)
// MaxGroupFormer 1: create (a: [b c]); REMOVE b (2); REMOVE c (3) → Pull(b, 0) → ErrNotMember; Pull(c, 0) → [1 2 3].

func TestOneToOneNonMemberStillNotMember(t *testing.T)
// a third uid pulling a one-to-one conversation → ErrNotMember.

// uconv_test.go
func TestFormerMemberCannotMarkRead(t *testing.T)
// after REMOVE b: MarkRead(b, conv, 1) → ErrNotMember (by design, review O7).

// repair_test.go
func TestClaimUnfannedReturnsTheBody(t *testing.T)
// a group create (unfanned, RepairAge 1ms) → ClaimUnfanned gives Kind system and DecodeChange(Body) == the Change.
```

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/msgstore/ -run 'FanOutChange|LateAdd|Stale|Removed|NewMember|Rejoin|DroppedFormer|OneToOneNonMember|FormerMemberCannot|ClaimUnfannedReturns'`
Expected: build failure (`FanOutChange` undefined).

- [ ] **Step 3: Implement** `ChangeTargets`, `FanOutChange` (one `UpdateOneModel` per target with `entryUpdate(conv, fields)`, upsert, unordered), `memberRange` and the pull rule (`MarkRead` calls `memberRange` and accepts members only), and `Body` in `ClaimUnfanned`'s projection.

- [ ] **Step 4: Run**

Run: `GOIM_MONGO_URI=... go test -race -count=1 ./internal/msgstore/`, then `go test ./internal/msgstore/`.
Expected: PASS, including the plan 1 tests `TestPullByANonMemberIsNotMember` and `TestPullHonoursJoin` unchanged.

- [ ] **Step 5: Commit**

```
feat: apply membership effects and let a former member read to left

A system message's fan-out sets join on new members and left and
last on the user who left, also when Repair runs late. The head's
former entry lets that user pull up to its left seq, so its devices
get the removal notice. Repair claims the body.

Refs: plan 5 Task 3; spec Groups, Pull, Verification (39700c5)
Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
```

---

### Task 4: `Msg.Group`, system-message fan-out and notify, Repair

**Files:**
- Create: `internal/msg/group.go`, `internal/msg/group_test.go`
- Modify: `internal/msg/service.go` (`Messages`, `code`), `internal/msg/fanout.go` (`startFanOut`, `fanOut`, `repairOnce`), `internal/msg/metrics.go`
- Modify: `internal/msg/helpers_test.go` (`fakeMsgs`), `internal/msg/fanout_test.go`

**Interfaces:**
- Consumes: `checkCaller`, `checkOwner`, `memberCache`, `notice`, `startNotify` (plans 2a–4a); `Group`, `FanOutChange`, `ChangeTargets`, `DecodeChange`, `ErrNotGroupOwner`, `Unfanned.Body` (Tasks 2–3).
- Produces:

```go
// service.go: Messages gets
Group(ctx context.Context, r msgstore.GroupReq) (msgstore.GroupResult, error)
FanOutChange(ctx context.Context, appid, conv string, seq int64, uids []string, ch *clientpb.GroupChange) error
// code(): errors.Is(err, msgstore.ErrNotGroupOwner) → MSG_CODE_NOT_GROUP_OWNER

// group.go
// Group checks the caller's slot ownership, then applies the change
// (spec: Groups). A change with a message is fanned out and notified like
// a send; the calling connection is not notified.
func (s *Service) Group(ctx context.Context, r *pb.GroupRequest) (*clientpb.GroupResp, error)

// fanout.go
// Repaired gets the result label bad_body (see Repair below).
func (s *Service) startFanOut(appid, conv string, seq, mver int64, ch *clientpb.GroupChange, n notice)
func (s *Service) fanOut(ctx context.Context, appid, conv string, seq, mver int64, ch *clientpb.GroupChange) ([]string, error)
// ch nil: as today. ch set: FanOutChange(members at seq, ch) and the
// returned targets are ChangeTargets(members, ch).

// metrics.go
Groups *prometheus.CounterVec // goim_msg_groups_total{op: create|add|leave|remove|unknown, code}
```

Flow of `Group`: `checkCaller(c, true)` (a bad caller is `InvalidArgument`); no oneof set → `GroupResp{BAD_REQUEST}`; `ctx` with `SendTimeout`; `checkOwner` (not OK → that code, store not called); `msgs.Group(GroupReq{AppID, Actor: uid, ActorDev: device_id, Op, Conv, UIDs, Cmid})`; error → `GroupResp{code(err)}`. OK with `Seq > 0`:
- not `Dup`: `s.members.put(memberKey{conv, MVer}, Members)`, then `startFanOut(appid, conv, Seq, MVer, Change, notice{exclude: owner, ts: TS, msg: &clientpb.Message{From: uid, FromDev: device_id, Kind: SYSTEM, Ts: TS, Body: <marshalled Change>}})`;
- `Dup` and not `Fanned`: `startFanOut(appid, conv, 1, 0, Change, notice{exclude: owner})` (plain, as a send's dedup redo).

Answer `GroupResp{OK, Conv, Seq, TS}`; count `Groups{op, code}` for every answer.

Repair: a claimed `kind: system` message gets `ch, err := msgstore.DecodeChange(u.Body)`; an error counts `repaired{bad_body}`, is logged, and the message is fanned out as a user message (`last` only, `ch` nil) and so marked fanned, never claimed again; else `fanOut(fctx, appid, conv, seq, 0, ch)` and a plain notify to the targets.

- [ ] **Step 1: Write the failing tests.** Give `fakeMsgs` `group func(ctx, msgstore.GroupReq) (msgstore.GroupResult, error)`, `lastGroup msgstore.GroupReq`, and `FanOutChange` that records `(seq, uids, ch)` in `changes` and calls `fanOutChange` if set. A rig helper `r.group(t, c, *pb.GroupRequest) *clientpb.GroupResp`.

```go
// group_test.go
func TestGroupRPCMapsOpsAndCodes(t *testing.T)
// own(a). Each oneof → lastGroup.Op CREATE/ADD/LEAVE/REMOVE with Conv, UIDs (REMOVE: [uid]), Cmid, ActorDev "dev-"+a.
// f.group returns ErrNotGroupOwner → NOT_GROUP_OWNER; ErrTooLarge → TOO_LARGE; ErrNotMember → NOT_MEMBER;
// ErrBadRequest → BAD_REQUEST; another error → UNAVAILABLE. No oneof → BAD_REQUEST, store not called.
// groups_total{op=remove,code=NOT_GROUP_OWNER} == 1, {op=unknown,code=BAD_REQUEST} == 1.

func TestGroupNeedsOwnership(t *testing.T)
// no sess field → OWNER_MISSING, store not called; a field of another connection → NOT_OWNER.
// A caller without owner → gRPC InvalidArgument.

func TestGroupNoChangeFansNothingOut(t *testing.T)
// f.group returns {Conv g, Seq 0} → GroupResp{OK, conv g, seq 0}; after WaitFanOuts: no FanOut, no FanOutChange, no MarkFanned.

func TestGroupFanOutUsesTheChange(t *testing.T)
// newRigWith a recording dial (as in notifypath_test). f.group returns {Seq 4, TS 40, MVer 3, Members [a c],
// Change {REMOVE, actor a, uids [b]}}; f.members fails the test if called.
// → after WaitFanOuts: changes == [(4, [a c], REMOVE [b])]; marked ["g/4"]; member_cache{hit} == 1;
// the notify step read sessions for [a b c]; an online device of b and of c get entries; a's calling
// connection does not, a's second connection does; the inline msg has Kind SYSTEM, From a, Seq 4 and
// a Body that DecodeChange reads back as the Change.

func TestGroupCreateResentRedoesAnUnfinishedFanOut(t *testing.T)
// f.group returns {Conv g, Seq 1, Dup, Fanned false, Change CREATE [a b]} → one FanOutChange at seq 1,
// f.members called once (mver 0: head read); the notify is plain. Fanned true → no fan-out.

// fanout_test.go (real MongoDB and Redis)
func TestGroupLifecycleThroughTheService(t *testing.T)
// own(a), own(b). create (a: [b c]) → seq 1; ADD (b: [d]) → 2; REMOVE (a: c) → 3. After WaitFanOuts and
// Backlog 0: entries a, b: last 3 active; d: join 2, last 3; c: left 3, last 3, not active.
// c's Pull after 0 → [1 2 3] OK; after 3 → OK, empty page; c's Read → NOT_MEMBER.

func TestAddDuringSendsGetsEveryMessageFromJoin(t *testing.T)   // spec Verification row
// own(a), own(b). create (a: [b]). 2 goroutines send 30 messages each (a and b) while the test adds d
// after the 10th message of a. WaitFanOuts. J = d's join (the ADD's seq), N = the last seq.
// d's Pull pages from 0 → exactly seqs J..N, consecutive; d's entry last == N; every user message with
// seq > J reached d's index (last == N) and no seq < J is in d's pull.

func TestRepairFinishesAMembershipChange(t *testing.T)
// RepairAge 1ms. Group(REMOVE) written straight to the store (no fan-out: the pod died).
// repairOnce → 1; the removed user's entry: left == seq, last == seq, not active; the others last == seq;
// Backlog 0; repaired_total{ok} == 1.

func TestRepairOfABadSystemBodyEnds(t *testing.T)   // review O8
// fakeMsgs claim returns {g, 5, system, Body []byte{0xff}} once → repaired{bad_body} == 1; one FanOut (not
// FanOutChange) at seq 5; marked ["g/5"]; a second repairOnce claims nothing.
```

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/msg/ -run 'Group|AddDuringSends|RepairFinishesAMembership|RepairOfABad'`
Expected: build failure (`fakeMsgs` lacks `Group`).

- [ ] **Step 3: Implement** `group.go`, the `startFanOut` / `fanOut` / `repairOnce` changes (update every caller: `send` passes `nil`), the `code` case and the `Groups` metric (registered with the others).

- [ ] **Step 4: Run**

Run: `go test -race ./internal/msg/ ./cmd/msg/`, then `make test-local` for the real-store tests.
Expected: PASS; the plan 3 and 4a fan-out and notify tests unchanged.

- [ ] **Step 5: Commit**

```
feat: serve Msg.Group with fan-out, notify and Repair

A group call needs the slot like a send. Its system message is
fanned out to the members and the user who left, and notified
inline when small. Repair redoes a system message from its body.

Refs: plan 5 Task 4; spec Groups, Repair, Verification
Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>
```

---

### Task 5: SDK group calls, catch-up to `Left`, end to end, record

**Files:**
- Create: `internal/sdk/group.go`, `internal/sdk/group_test.go`, `internal/sdk/group_e2e_test.go`
- Modify: `internal/sdk/notify.go` (`readTo`, `scheduleCatchup`, `Catchup`), `internal/sdk/notify_test.go` (`convGW`, two catch-up tests)
- Modify: `docs/superpowers/plans/2026-12-01-messaging-core-00-roadmap.md` (row 5, M6), this plan

**Interfaces:**
- Consumes: `accountDone`, `requestAs`, `sentSeq`, `queuePull`, `scheduleCatchup`, `Catchup`, `ConvState` (plan 4b); the protocol of Task 1.
- Produces:

```go
// group.go
// GroupResult is a group call's answer. Seq is the system message's seq;
// 0 means the group was already as asked: no message was written by this
// answer (an earlier try of the same call may have written one).
type GroupResult struct {
	Conv    string
	Seq, Ts int64
}

// GroupCreate makes a group of the user (its owner) and uids. It retries
// by the retry rule with the same request (one cmid per call), so a resend
// finds the same group.
func (c *Client) GroupCreate(ctx context.Context, uids []string) (GroupResult, error)
func (c *Client) GroupAdd(ctx context.Context, conv string, uids []string) (GroupResult, error)
func (c *Client) GroupLeave(ctx context.Context, conv string) (GroupResult, error)
// GroupRemove needs the owner; another member gets *MsgError NOT_GROUP_OWNER.
func (c *Client) GroupRemove(ctx context.Context, conv, uid string) (GroupResult, error)

// notify.go
// readTo is the highest seq the device may fetch in s: Last while the
// user is in the conversation, min(Last, Left) once it left (a former
// member reads up to its leave). Run loop only.
func readTo(s ConvState) int64
```

- Each call: `account, err := c.accountDone()`; `requestAs(ctx, account, CMD_GROUP_RESP, cmd, req, decode GroupResp)`; on OK with `Seq > 0`: `c.do(func() { c.sentSeq(account, res.Conv, res.Seq) })` (the caller's connection gets no notify for it). `GroupCreate` sets `cmid = NewDeviceID()`.
- `scheduleCatchup`: an entry is scheduled when `readTo(s) > s.Held` and `readTo(s) > c.pulledTo[conv]` (the `Active()` test goes); the timer queues `queuePull(conv, readTo(s))` when `readTo(s) > s.Held` still. `Catchup(conv)` queues `readTo(s)`. Update both comments.

- [ ] **Step 1: Write the failing unit tests.** In `notify_test.go`, give `convGW` `groupAcks []*clientpb.GroupResp` and `groups []clientpb.Cmd` with the decoded bodies in `groupReqs []proto.Message`, and answer `CMD_GROUP_CREATE..REMOVE` with the next ack (like `acks` for `SEND`).

```go
// group_test.go
func TestGroupCreateMovesHeld(t *testing.T)
// ack {OK, conv g, seq 1, ts 10} → GroupResult{g, 1, 10}; the request's uids [u2 u3] and a 32-hex cmid;
// convEntry(g): Last 1, Held 1; no EventMessages. A pushed inline(g, 2) is delivered without a PULL.

func TestGroupCallRetriesWithTheSameRequest(t *testing.T)
// synctest. acks UNAVAILABLE then OK → two GROUP_CREATE requests with equal uids and cmid; result seq 1.

func TestGroupNoChangeMovesNothing(t *testing.T)
// GroupAdd ack {OK, conv g, seq 0} → no index entry for g; no PULL.

func TestGroupRemoveNotOwnerIsFinal(t *testing.T)
// ack NOT_GROUP_OWNER → *MsgError{NOT_GROUP_OWNER}; one request.

func TestGroupLeaveAboveHeldPulls(t *testing.T)
// Held 2 on g (inline 1, 2); GroupLeave ack seq 4 → one PULL {g, after 2}; the log's 3, 4 delivered by pull
// (the server allows it at once: the head's former entry is written with the leave).

func TestGroupAddResentAnswersSeqZeroKnownLimit(t *testing.T)   // review O4, documented not fixed
// acks: the connection drops before the first answer, then {OK, conv g, seq 0} → GroupResult{g, 0, 0}, no error.
// The GroupResult comment says: Seq 0 means the group is already as asked (a resend may get it), not "nothing happened".

// notify_test.go
func TestCatchupPullsALeftConversationUpToLeft(t *testing.T)
// synctest, stormWindow(10s, 10s). log g: 1..3. Sync answers {g, Last 3, Join 1, Left 3, V 1}.
// After 10s: pulls [g/0]; delivered [1/p 2/p 3/p]; convEntry(g).Active() false.

// replaces TestCatchupTimerRechecksActive (its premise, "a left conversation is never pulled", is gone):
func TestCatchupTimerRechecksReadTo(t *testing.T)
// synctest. log a: 1..3. First sync {a, Last 3, V 1} arms a timer. Inline 1, 2, 3 are pushed (Held 3).
// A second Sync answers {a, Last 3, Join 1, Left 3, V 2}. After 20s: no PULL.
```

Also edit `TestSyncSchedulesCatchup`: drop its `convB` entry (a left conversation with `Held` 0 is now pulled; the new test pins that); its other assertions stay.

- [ ] **Step 2: Run them to see them fail**

Run: `go test ./internal/sdk/ -run 'Group|Catchup'`
Expected: build failure (`GroupCreate` undefined), then, after a stub, `TestCatchupPullsALeftConversationUpToLeft` fails with no PULL.

- [ ] **Step 3: Implement** `group.go` and `readTo` with its two users.

- [ ] **Step 4: Run**

Run: `go test -race -count=3 ./internal/sdk/`, then `make test`.
Expected: PASS; the plan 4b tests unchanged apart from the two edited above.

- [ ] **Step 5: Write the end-to-end tests** in `group_e2e_test.go` (`testmongo.Require`, `newStack`, `st.startMsg(nil)`, `st.gateway(nil)`, `st.device`). Wait for each step's events before the next step (a later message's notify can overtake an earlier one's). `B` below uses `seqs(evs)` = the delivered seqs, and `C` uses `delivered` ("seq/i|p").

```go
func TestE2EGroupCreateAddLeaveRejoin(t *testing.T)
// devices A, B, C (three uids, mobile). 
// 1. A.GroupCreate([B]) → seq 1; A has no EventMessages for g, A's Held 1. B gets seq 1, Kind SYSTEM,
//    GroupChange{CREATE, actor A, uids [A B], owner A}.
// 2. A.GroupAdd(g, [C]) → 2. B gets 2. C gets "2/p" (its first message, by pull: Held 0, seq 2).
// 3. A sends m3 → B and C get 3 ("3/i" for C).
// 4. C.GroupLeave(g) → 4. A and B get 4 ({LEAVE, uids [C]}); C has no event for 4 and Held 4.
// 5. A sends m5 → B gets 5; C gets nothing within 1s. C.Pull(g, 4, 0) → *MsgError NOT_MEMBER.
// 6. A.GroupAdd(g, [C]) → 6. C gets "6/p" (pull after 4 starts at the new join); then A sends m7 → C "7/i".
// C delivered == [2/p 3/i 6/p 7/i]; B seqs == [1..7]; convOf(C, g, Active and Join == 6): Left 4.

func TestE2ERemovedWhileOfflineGetsTheNotice(t *testing.T)
// A and B (B with a MemStore bs, cfg.Store = bs). A.GroupCreate([B]); B gets 1; A sends m2; B gets 2.
// B.Close(). A.GroupRemove(g, B) → 3; A sends m4.
// B2 = device(B, mobile, cfg.Store = bs): rb2.synced(g); convHeld(B2, g) → Last 3, Left 3, Held 2, not Active.
// B2.Catchup(g) → B2 delivered == [3/p] (the timed catch-up may get there first; either way once);
// the message is Kind SYSTEM, {REMOVE, actor A, uids [B]}. After 1s still [3/p] (no 4).
// B2.Pull(g, 0, 0) → seqs [1 2 3]; B2.Pull(g, 3, 0) → *MsgError NOT_MEMBER.

func TestE2EGroupLimits(t *testing.T)
// A.GroupCreate with 101 uids → *MsgError BAD_REQUEST (the frame of 101 short uids fits 8,192 bytes).
// B (a member, not owner) GroupRemove → *MsgError NOT_GROUP_OWNER.
```

- [ ] **Step 6: Run**

Run: `make test-local`, then `go test -race -count=3 -run 'TestE2EGroup|TestE2ERemoved' ./internal/sdk/` with both URIs set, and `go test ./internal/sdk/` (they skip).
Expected: PASS.

- [ ] **Step 7: Commit** — subject `feat: add the SDK group calls and catch up to a leave`, body as the other tasks (refs: plan 5 Task 5; spec Groups, Verification).

- [ ] **Step 8: Full runs.** `make test`, `make test-local`, `make test-race-suite`, `go vet ./...`. Expected: all pass; note the timings. Loadgen and the race suite set `NoAutoSync`, make no group calls, and see no change.

- [ ] **Step 9: Final review** by one fresh reviewer over the whole branch; fix critical and important findings (each with a test that failed first); list minors.

- [ ] **Step 10: Record.** Amend roadmap M6: after "made by `msg` at create", add "; plan 5 derives it from the create request instead: the first 24 hex digits of SHA-256(appid, creator, cmid), so a resent create finds the same group *(decided by plan 5, <date>)*". Set row 5 to `done (<date>, <commit>)`. Append *Execution Notes* to this plan (date, commits, test runs with timings, the review's result, decisions made while executing, not verified). Commit — subject `docs: record plan 5 of the messaging core`.

---

## What plan 6 gets from this plan

- Group traffic for the loadgen messaging mode: `GroupCreate` / `GroupAdd` up to 500 members (100 uids per call), then sends to `g:` conversations. The spec's "~10 online devices per group message" is a loadgen choice.
- Measure: the head write rate of busy groups (sends and changes share one document), the fan-out time of a 500-member message (`fanout_seconds`), and pulls from former members (rare).
- Head size with 500 members and 500 former entries (below 100KB, spec) under churn.

## Earlier deferred minors

- Picked up: plan 3 minor 5 (the gateway `MsgBusy` help text; Task 1 edits the same lines). From the plan 4b final review, *What plan 5 needs from the SDK*: removal (decisions 8, 9, 18), rejoin (decision 12), join notify (decision 11), group calls stepping `Held` (decision 10), `pulledTo` (no change needed: a join is a new `seq` above it).
- Stay deferred: plan 3 minors 2, 3, 4, 6; plan 4a minors 1–13; plan 2b minors 1–7; the plan 4b final review's minors that its own fix wave does not take.

---

## Decisions this plan makes (for the user's review)

The spec and roadmap leave these open; each is used above.

1. **Wire: four client commands (21–24) and one `GROUP_RESP` (25), one RPC `Msg.Group` with a `oneof`.** The roadmap row names the four commands; M4 names one RPC per client command family (`Group`).
2. **The system message body is a `clientpb.GroupChange{op, actor, uids, owner}`.** The server must read it back for Repair, and the app must show it; a protobuf is the existing body format.
3. **Group ID = `g:<appid>:` + the first 24 hex digits of SHA-256(appid, creator, cmid); `GroupCreate` carries a `cmid`.** The SDK resends a request after a lost connection; without a stable ID that makes a second group. A dedup index across groups cannot be single-shard. Narrows M6 (ObjectID); the ID keeps M6's form, loses its time order. Task 5 amends M6.
4. **Idempotent changes answer OK with `seq` 0:** an add of members only, a leave by a non-member, a remove of a non-member. A resend after a lost `GROUP_RESP` must not fail.
5. **Codes:** remove by a non-owner → new final `NOT_GROUP_OWNER` (8) (`NOT_OWNER` is the retryable slot code); a group above 500 → `TOO_LARGE`; above 100 uids, a bad uid, a one-to-one conversation, removing oneself, a missing or long `cmid` → `BAD_REQUEST`; a non-member actor (add, remove) → `NOT_MEMBER`; a create `cmid` clash → `BAD_REQUEST`.
6. **Group calls need slot ownership like `SEND`** (same cache and codes, `SendTimeout`). A group call acts as the user and writes; the spec's ownership rule applies to acting as the user.
7. **A create with no uids makes a group of one.** Nothing in the spec forbids it; members can be added later.
8. **A former member may pull up to its `left`, authorized by the head's `former.<uid> = {join, left}`** (spec change `39700c5`, the user's option E). The range is written in the membership transaction, so it is exact at once and never depends on a fan-out's order; Pull still reads one head document.
9. **`former` is capped at 500 (`MaxGroupFormer`); a leave or removal that passes it drops the lowest `left` (ties: lowest uid) in the same write; an add deletes the re-added user's entry.** The spec's cap and drop rule; the tie rule makes it deterministic; deleting on add keeps one source for a member's `join`.
10. **`GROUP_RESP` carries the system message's `seq` and `ts`; the SDK steps `Held` like `Send` (`sentSeq`), and the calling connection is not notified.** The same rule as `SEND`, so the caller never gets its own change by event and never pulls it back.
11. **No `Join − 1` floor for `Held`.** A new member's first notify costs one pull; the pull's page starting at `join` is accepted (plan 4b). Saves a rule for one pull per join.
12. **Rejoin:** the head's `join` becomes the new add's `seq`; `uconv` `join` rises above `left`, so the entry is active; the old `Held` stays; history is visible from the latest `join` only (also for a former member). The spec's "sees its own add notice and nothing older" for every add.
13. **The membership transaction reads the head, then writes it with a filter on the read `mver`.** Snapshot transactions turn a concurrent send's `$inc` into a write conflict, which `WithTransaction` retries; the filter makes a missed conflict an error, never a wrong `join`.
14. **The live fan-out of a system message takes its member list from the transaction (put in the `(conv, mver)` cache).** No extra head read on the live path; Repair reads the head (mver 0) as for user messages.
15. **Targets of a system message (fan-out and notify) = members at its `seq` ∪ the users it names (`ch.uids`, every op).** The spec: "the fan-out reaches the remaining members and the removed one"; naming the added users too makes a late Repair of an add set their `join` after they left (review O1).
16. **The last member's leave keeps the head with no members and owner `""`.** "Left to expire" (spec); nobody can add again.
17. **The SDK triggers no sync on a system message.** The app reads `GroupChange` from the message; the index gets `Join`/`Left` at the next sync (≤ one heartbeat). Membership changes are rare, but a 500-member add would cost 500 syncs.
18. **Catch-up and `Catchup` fetch an inactive entry up to `min(Last, Left)` (`readTo`).** Plan 4b skipped inactive entries; that left an offline removed device without its notice. Plan 4b's `TestCatchupTimerRechecksActive` is replaced, and `TestSyncSchedulesCatchup` loses its left entry.
19. **Metric `goim_msg_groups_total{op, code}`; the gateway counts `msg_requests_total{group, …}`; group commands are not "heavy".** The spec's "errors by code" for the new RPC; a group call is a write, like `SEND`.
20. **The limits are `msgstore.Config` fields (500, 100), with no flags.** The spec fixes both numbers; tests lower the member limit.
21. **The end-to-end removal test calls `Catchup` after the login sync.** The SDK clamps the storm window to at least 10s, so waiting for the timer would take up to 20s; the timer path for a left entry is pinned on fake time (`TestCatchupPullsALeftConversationUpToLeft`).
22. **`GroupConv(appid, ObjectID)` is removed; `GroupConvFor` replaces it in the tests.** It has no caller left (review minor O9).
23. **`CREATE` checks `1 + len(uids) ≤ MaxGroupMembers`.** The limit holds for every path, also when a test lowers it (review minor O9).
24. **Repair of a system message whose body does not decode counts `repaired{bad_body}` and fans it out as a user message, so it is marked fanned.** Otherwise it is reclaimed forever (review minor O8).

### Review decisions — decided by the controller (auto run)

Adversarial review of 2026-12-02 (`ad-5`: 1 critical, 2 important, 6 minor). One line each: objection, ruling, reason.

- **O1** (the former-member range from `uconv` can be stale or never set, and leak history): ACCEPT. `ChangeTargets` takes `ch.uids` for every op (decision 15, `TestLateAddFanOutStillSetsJoin`); the pull's range and authorization come from the head (option E, decision 8), not from the user's index entry.
- **O2**: the user chose option E; spec changed in `39700c5` (head field `former`, former-member pull, cap 500).
- **O3** (create dedup cannot read inside the aborted transaction; concurrent resend): ACCEPT. Create reads the head first and reruns on a duplicate key, as `Send` does (`TestConcurrentGroupCreatesMakeOneGroup`).
- **O4** (a resent add or leave answers seq 0): DEFER. The `GroupResult` comment says what seq 0 means; `TestGroupAddResentAnswersSeqZeroKnownLimit` pins it.
- **O5** (the leaver's own notice one heartbeat late): DEFER. With option E the head's `former` entry is written with the leave, so the leaver's pull succeeds at once; no work is left, noted only.
- **O6** (the index stays inactive after a rejoin, or active after a removal, until the next sync): DEFER. Decision 17 stands; the next heartbeat sync fixes the index.
- **O7** (a former member can pull but not `READ`): BY DESIGN. `MarkRead` stays members only; the SDK's `readDone` already treats `NOT_MEMBER` as quiet (`TestFormerMemberCannotMarkRead`).
- **O8** (an undecodable system body is reclaimed forever): ACCEPT. Counted `repaired{bad_body}` and marked fanned (decision 24, `TestRepairOfABadSystemBodyEnds`).
- **O9** (`GroupConv` orphaned; `CREATE` not checked against `MaxGroupMembers`): ACCEPT. `GroupConv` is removed (decision 22); `CREATE` checks the limit (decision 23).

## Not verified here

- 500-member groups under load, and many changes to one busy group: plan 6 (Tier 2).
- The membership transaction on a sharded cluster (single-shard by the shard key, as `Send`): plan 6.
- The `former` cap of 500 at its real size (tests lower it to 1 and 2).
- The `GroupChange` of a create with 100 long uids is above the 1KB inline limit and goes plain; only the small cases are run end to end.

---

## Execution Notes

**2026-12-02**, executed subagent-driven (superpowers:subagent-driven-development) on `feat/sp2-5`, as an auto run: one implementer per task, one fresh reviewer per task, one fresh reviewer over the whole branch, one re-review of the fix wave. Open questions were decided by the controller (auto run), not by the user. Each decision is marked below.

**Spec change decided by the user (2026-12-02, option E, commit `39700c5`, English and zh-CN).** The group head keeps former members, at most 500, and the lowest `left` is dropped first. A former member may pull up to and including its leave or removal. A re-add deletes the former entry. This is why Pull answers OK with an empty page past `left` (F1 below).

**Commits:** `d41202c` (plan), `39700c5` (spec change), `7283c9b` (review decisions applied to the plan), `8fbc1da` (Task 1), `530b690` (Task 2), `e14a745` (Task 3), `e0719e3` (Task 4), `f862f42` (Task 5), then the review fixes (below), then this record.

**Review fixes:**
- `2242500`: the SDK Send tests ack at seq 1 (the Send flake, below).
- `d9ff949`: a conversation the server refuses is not pulled again (`pulledTo` is set on a final error). Plus 3 minors from the Task 5 review.
- `2e075a9`: a leave works when the former cap is 0 (final review, minor 1). Test `TestGroupLeaveWithFormerCapZero`, red first.
- `5c72920`: the other final review fixes (minors 2 to 5, below).

**Test runs** (all green at `5c72920`):
- `make test`: 106s.
- `make test-local`: 135s.
- `make test-race-suite`: 279s.
- `go vet ./...`: 4s, clean.
- The final reviewer also ran two copies at once on the 2-core box, `-race -count=15`, over the group e2e tests and every `TestGroup*`, `TestCatchup*`, `TestRefused*` test: no failure.

**Decisions made while executing** (each one decided by the controller (auto run)):
- F1 (Task 3, Task 5): follow the spec. A former member with `after_seq >= left` gets OK with an empty page, not `NOT_MEMBER`. The plan text said `NOT_MEMBER`, and was corrected in the fix wave.
- F2 (Task 5): `TestCatchupTimerRechecksReadTo` uses Last 5, Left 3, so the test proves something.
- F3 (Task 4): `TestRepairFinishesAMembershipChange` expects both the CREATE and the change repaired. It uses a controllable age, with no 1ms `RepairAge` race.
- F4 (Task 4): `internal/msg/notifypath_test.go` follows the new `startFanOut` signature.
- F5 (Task 3): re-applying a fan-out changes only `ver` and `V`. Tests assert that.
- F6 (Task 4, Task 5): the resent-add test is renamed `TestGroupAddResentAnswersSeqZeroKnownLimit`, so the name says it documents the deferred behaviour. It was applied in the fix wave.
- F7: the `Active()` rule is shared with `readTo`, and the bulk loop is shared between `FanOut` and `FanOutChange`. No duplicated logic.
- F8 (Task 4): a bad system body counts only `repaired{bad_body}`. The metric comment is updated.
- F9: the two heavy tests write less and get a 60s context. Cost: weaker stress on a 2-core box.
- F10: subagent commits carry their own model's `Co-Authored-By` line (as in 4a and 4b).
- F11 (Task 5): use the existing `delivered` helper, no `seqs`.
- Empty group heads stay (Task 2). "Left to expire" means the messages expire by TTL. The spec gives heads no `exp`, and single heads stay too. Cost: tiny documents accumulate. Revisit if heads must be purged.
- `attempt.go` gets a `CMD_GROUP_RESP` case (Task 5, accepted). The implementer needed it so a group call can read its answer. It was reported as DONE_WITH_CONCERNS.
- `pulledTo` is set on a final `MsgError` (Task 5 review, important; fixed in `d9ff949`). Without it, a left conversation was re-pulled at every heartbeat after a final `NOT_MEMBER`. The controller checked that retryable codes reach `pullDone` wrapped with `%v`, so `errors.As` matches final codes only. Test: `TestRefusedCatchupIsNotRepeated`.
- Minor 5 of the final review: the removed-while-offline e2e test accepts `3/i` or `3/p` once (Held 2 or 3). B2 can get the REMOVE inline if the notify runs after it registers. The by-pull path stays covered by the SDK catch-up-to-Left unit tests and the msgstore former-pull tests. Cost: the e2e test no longer proves the offline pull path end to end.
- Task 5: the implementer did steps 1 to 7. The controller did steps 8 to 10 and this record.

**The Send-test flake (since plan 4b).** `TestSendWhileOfflineWaitsForTheConnection`, `TestSendMakesACmidWhenEmpty` and three more Send tests failed about 11% of the time under load. A debugger found a test bug, not an SDK bug. It is on main too (`a646c0c`) and came with plan 4b (`f84f4c9`). `okAck` answered seq 3 for a device that holds nothing (Held 0). Since 4b, `sentSeq` treats seq above Held + 1 as a gap and queues a PULL. The PULL goes out on its own goroutine, and the tests read the frames without waiting. So the extra frame was there or not by scheduling. Fix `2242500`: `okAck` answers seq 1. Failures: 36 of 1000 before, 0 of 1000 after. The gap rule has its own tests in `notify_test`.

**Final review** (fresh reviewer, `a646c0c..d9ff949`): 0 critical, 0 important, 13 minor. Fixed in `2e075a9` and `5c72920`: 1 (former cap 0), 2 (the hand-over test now uses a uid that sorts lowest, so join order decides), 3 (the F6 rename), 4 (plan text, F1), 5 (the e2e removal race). The re-review of the fix wave: all addressed, no new issues.

**Deferred minors** (all not fixed):
1. The gateway forward test never proves "not heavy" (`internal/gateway/forward_test.go`). Add a third PULL expecting BUSY while the group call is accepted.
2. The 3s step deadline in `internal/msg/group_test.go` is below the plan's 5s.
3. A `proto.Marshal` failure drops the inline notify silently (`internal/msg/group.go`). A `slog.Warn` would show it.
4. Proto enum indentation in `api/client.proto` (whitespace only).
5. Test gaps: re-add of a former member when `former` is at the cap; the concurrent-create test does not compare the loser's Change and TS with the winner's; no direct case for `ChangeTargets` dedupe; the `putGroupHead` comment ("until then") is stale.
6. `createDup` maps a corrupt stored seq-1 body to `BAD_REQUEST`. It is a server fault shown as a client error.
7. A dup-redo notify can reach a CREATE uid that was removed since. Harmless: that user can still pull up to its left.
8. The `convGW` fake ignores `proto.Unmarshal` errors.
9. A resent add or leave answers seq 0 (review O4, deferred). Index lag of one heartbeat after a rejoin or removal (O5, O6, deferred).

**Notes for plan 6:**
- Deploy `msg` before the gateway. An older `msg` answers gRPC Unimplemented, the gateway maps it to UNAVAILABLE, and the SDK retries until its context ends.
- One head document carries the sends and the changes of a group. A busy group serializes them by write conflicts and `WithTransaction` reruns. A change reads the whole head (up to 500 members and 500 former, about 90KB). Measure change latency under send load and the conflict-retry rate.
- A change answers UNAVAILABLE if the `mver` filter misses. On a single replica set that needs a missed write conflict. On a sharded cluster (mongos, single-shard transaction), check once in a failover test that no change is half applied and that the SDK retry finds it applied (a seq 0 answer).
- A create or add notifies every new member's devices, and each device syncs once. A 100-uid create is up to 100 times the devices in syncs. Its `GroupChange` is above the 1KB inline limit, so each device also pulls it.
- A fresh device pulls the whole history of left conversations too. Catch-up goes to `min(Last, Left)`, and Held is 0. Each left group costs a full pull from its last join to its left, bounded by Retention. Put users with many left groups into the login-storm scenario.
- The former cap of 500 is untested at its real size. Tests use 1 and 2.
- Group heads never expire. An emptied group's head stays.
- New series for dashboards: `goim_msg_groups_total{op, code}` and gateway `msg_requests_total{group, ...}`.

**Not verified:**
- Load at Tier 2: group fan-out of 500 members, head write rate of busy groups, `fanout_seconds`.
- The sharded-cluster behaviour of the `mver` filter.
- The former cap at 500 and the head size under churn (below 100KB, spec).
