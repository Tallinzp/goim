# Sub-project 2: Messaging Core — Design

> First revision. Decisions taken with the user in the brainstorming session of 2026-11-30 are marked *(user)*. Choices made by the writer, open to correction, are marked *(writer)*. Points changed after a builder's review of the first draft are marked *(review)*. Sub-project 1's spec, `2026-10-03-connection-session-core-design-rev7.md`, is cited as *SP1*. A Chinese translation is in `2026-11-30-messaging-core-design.zh-CN.md`; this English version is authoritative.

## Context and intent

goim is a Go IM backend for a WeChat-like social app (Android, iOS, web), ~1M concurrent users. The system has 5 sub-projects: 1 connection and session core (closed 2026-11-30), **2 messaging**, 3 push pipeline, 4 social feed, 5 scale and hardening. The work is built as small vertical slices of the production architecture, not as a demo that grows.

Sub-project 1 gives a client an authenticated, encrypted connection and an exact record of which connection owns each slot (`sess:{uid}`, slot = uid + appid + platform). Sub-project 2 lets users exchange messages over those connections: a client sends a message, the server orders and stores it, and every device of every recipient gets it, in real time when online, and on its next sync when not.

## Scope

**Goals**

- One-to-one chat and group chat; a group has at most **500 members** *(user)*.
- The full loop for online users: send → assign a per-conversation `seq` → store in MongoDB → notify the recipients' gateways directly from the service (gRPC, as Kick does) → the device gets the message *(user, boundary option A)*. Delivery is **hybrid** *(user)*: a small message travels inside the notification; a large one, or one after a gap, is pulled by the client.
- **Messaging is scoped per appid** *(user)*: each appid has its own conversations, messages and index, as if two products shared the backend. A user's conversations in appid X are seen by that user's slots of appid X only.
- Multi-device: within one appid a user has up to 4 slots (mobile, pad, web, pc); all of them see every conversation the same way, including the user's own sent messages *(writer, accepted)*.
- Server-side retention of **30 days**, configurable; a newly logged-in device can pull the last 30 days of any of its conversations *(user)*.
- Features *(user, as proposed)*: text messages; a message body the server does not parse (the client defines the type; images and files travel as URLs); send dedup by a client message ID; read position per conversation, synced to the user's other devices.
- Minimal group membership: create, add, leave, remove *(writer, accepted)*.
- The send-path ownership check and the session read path that SP1 left to this sub-project (see *Inherited constraints*).
- The wss transport, as the **last** plan of this sub-project, after the messaging core *(user)*.

**Non-goals** (later, or other sub-projects)

- RocketMQ and any asynchronous fan-out; offline push through APNs/FCM (sub-project 3). The direct gateway notify built here is replaced there.
- Read receipts to the other party, message recall, typing indicators, @mentions, group notices *(user)*.
- Friend relationships and any "who may message whom" policy: sending to any uid is allowed *(writer, accepted)*.
- Conversations across appids.
- File and media upload; the account service; spam and abuse limiting.
- Groups above 500 members; message history beyond the retention window; search.

**Anti-goals** (would make this a failure even if it works)

- A message the server acknowledged is lost, or two devices of the same user show one conversation in a different order.
- A device never learns about a message because one notification was lost.
- A login storm (SP1: 10k logins/s) turns into a sync storm that the store cannot carry.
- A Redis failover or an SP1 lease outage stops healthy users from sending for minutes, or triggers mass offline work.

## Success criteria *(user, as proposed; the last three rows (review))*

| Item | Target |
|---|---|
| Average send rate | ~600 messages/s (1M users × 50 messages/day) |
| Peak send rate (design point) | 10,000 messages/s |
| Peak notification rate (after fan-out) | 100,000 notifications/s (a group message reaches ~10 online devices on average) |
| Online delivery latency | p99 < 300ms from the server's send acknowledgement to the recipient's online device holding the **message body**, same region, for messages sent inline (see *Notify path*) *(user: measured to the body, not to the notification)*. A message delivered by pull adds one client round trip; its latency is reported, without a target |
| No loss | a message the server acknowledged survives any single failure: the acknowledgement follows a majority-acknowledged MongoDB commit |
| No duplicates | a resend with the same client message ID is stored once and answered with the same `seq` |
| Order | within a conversation, every device sees the same order (by `seq`) |
| Catch-up bound | a device that missed a notification learns of the message within one heartbeat interval (default 150s), or at its next login |
| Peak index writes (estimate, to be measured) | ~300,000 small `uconv` writes/s (fan-out to every member, online or not) |
| Peak session reads (estimate) | ~300,000 `HGETALL sess:{uid}`/s on SP1's Redis Cluster (one per member for notify) |
| Peak pulls (estimate, to be measured) | well below the notification rate: pulls come from large messages, gaps, stripped notifications, sync and login; budget ~20,000 pulls/s |
| Peak gateway downlink for notifications (estimate) | ~100,000 notifications/s × ~1KB at most ≈ 100MB/s across all gateways |

Storage: 50M messages/day × ~1KB × 30 days ≈ 1.5TB before replication.

## Inherited constraints (from SP1)

1. **Ownership rule**: a connection may act as the user only while its `gw|epoch|conn_id` owns its slot in `sess:{uid}`. This sub-project enforces it on the send path; a cached check is allowed.
2. **Session-validity read path**: must not be `HGETALL` + `EXISTS` per epoch.
3. **Validity depends on Logic and the lease shard**: during such an outage healthy sessions read as invalid; nothing here may trigger mass offline work on validity alone.
4. **Outbound cap**: the gateway's per-connection outbound buffer is capped at one maximum frame, 65,541 bytes (`-max-outbound`); a frame that would pass it is dropped and the connection closed.
5. **Inbound frame limit** *(review)*: the gateway closes a client frame whose `Length` is above `-max-client-frame` (default 8,192 bytes).
6. **Layer rule**: the gateway never touches Redis.
7. **Lost session writes**: a Redis failover can lose recent `sess:{uid}` writes; Reconcile restores a live connection's field within one cycle (~10 min), or at once in a triggered pass (SP1, Reconcile rule 4).

## Approaches considered

Three decisions shaped the design. The user picked each one.

**1. Where sub-project 2 ends.** (A) the full loop including a direct, synchronous notify to online recipients; (B) the same, but the notify goes through RocketMQ from the start; (C) store and pull only, no notify. **Picked: A.** It is the smallest scope that can be tested end to end; B makes this sub-project much larger and RocketMQ cannot run on the dev machine; C leaves clients polling and real-time delivery untested. The cost of A: sub-project 3 replaces the notify step with an asynchronous one.

Within A, the user then chose **hybrid delivery** over pure notify-then-pull: a pure pull adds one client round trip (50–200ms on a mobile network) to every message; carrying small messages inside the notification removes it for the common case (text in one-to-one chats and small groups), while the pull path stays the single fallback for large messages, gaps and catch-up. The cost: larger notification frames, more gateway downlink, and two arrival paths in the SDK, joined by `seq`.

**2. Who assigns `seq` and where messages live.** (1) MongoDB only: a per-conversation counter and the message in MongoDB; (2) Redis `INCR` for `seq`, MongoDB for messages; (3) each conversation owned by one `msg` pod, `seq` in memory, batched writes. **Picked: 1.** One source of truth; a majority-acknowledged write does not roll back on failover, so `seq` never goes backwards. (2) loses recent `INCR`s on a Redis failover, so `seq` can repeat and must be detected and repaired across two stores. (3) makes the service stateful with ownership hand-over, a new mechanism that 10k messages/s does not need. The cost of 1: a counter update and an insert in one transaction per message, ~2–5ms, far inside the 300ms budget, and a sharded cluster for the write rate.

**3. How a device learns which conversations changed.** (A) a per-user conversation index updated on every message (write fan-out of a small entry per member) plus a per-user version; (B) the index holds only membership and read positions, and a sync reads every conversation's latest `seq`. **Picked: A.** Its cost is on the send path and can be budgeted and batched (500 small writes for a full group message; ~300k/s at peak). B's cost is on the read path: ~200 document reads per sync, ~2M reads/s in a login storm, which needs a cache layer of its own, and a cheap periodic catch-up is impossible. With A, a sync returns only the entries changed since the device's version.

Also chosen: **one sequence per conversation, the message stored once** (single and group), not a per-user inbox with each group message copied to every member *(user, option B)*: a 500-member group would write every message 500 times.

## Architecture

```
client ─frame─► gateway ──gRPC Send/Sync/Pull/Read/Group──► msg (new; stateless Deployment, HPA)
                  ▲                                            │  │
                  │        gRPC Notify (pod DNS, batched)      │  ├─► Redis Cluster (SP1's): HGET/HGETALL sess:{uid}
                  └────────────────────────────────────────────┘  └─► MongoDB sharded cluster (majority writes)
```

- **New service `msg`** *(writer)*: a stateless Deployment with HPA. It is separate from Logic so that Logic's storm sizing (SP1's storm need S) stays valid and message load scales on its own. `msg` reads Redis (`sess:{uid}`) and owns all MongoDB access. Logic is unchanged.
- **Gateway → msg**: a gRPC client like the one to Logic (`dns:///` headless service, `round_robin`). The gateway forwards the new client commands of a logged-in connection and attaches the connection's identity: `uid` (from the Login result), `appid`, `platform`, `device_id`, and `gw|epoch|conn_id`. Commands before Login OK are refused as today.
- **msg → gateway**: a new `Notify` RPC on the gateway, dialed by StatefulSet pod DNS exactly like Kick, with the same per-target bounded queue that drops and counts when full (SP1, Kick queue).

## Data model (MongoDB)

MongoDB runs as a sharded cluster; every write uses write concern `majority`, every read used to answer a client uses read concern `majority`. Two collections *(writer; `convs` of the first draft folded into the head document (review))*.

**`msgs`** — messages and one head document per conversation. Shard key `{conv: 1}` (ranged).

Conversation IDs carry the appid: `s:<appid>:<uidA>:<uidB>` with `uidA < uidB` for one-to-one, `g:<appid>:<id>` for a group (`id` generated at create).

Head document (`seq: 0`), one per conversation:

| Field | Meaning |
|---|---|
| `conv`, `seq: 0` | key |
| `next` | the last assigned `seq` |
| `last_ts` | `ts` of the newest message; keeps `ts` monotonic in `seq` order *(review)* |
| `type` | `single` or `group` |
| `members` | map uid → `join` (the first `seq` that member may read). One-to-one: both uids → 0. Group: ≤ 500 entries |
| `former` | group only: map uid → `{join, left}` of each former member's last membership (`left` = the `seq` of its leave or removal). At most 500 entries; when a change would pass 500, the entry with the lowest `left` is dropped, and that user then gets `NOT_MEMBER` on a pull. A user added again is deleted from `former` *(user, 2026-12-02, plan 5 review)* |
| `owner` | group only |
| `mver` | membership version, incremented on every membership change |

Message documents:

| Field | Meaning |
|---|---|
| `conv`, `seq` | key; `seq` starts at 1 |
| `from`, `from_dev` | sender uid and device_id |
| `cmid` | client message ID (string, ≤ 64 bytes, unique per sender in the conversation) |
| `kind` | `user` or `system` (a membership change written by the server) |
| `body` | bytes, opaque to the server for `user`; at most **6KB** *(review)* |
| `ts` | `max(now, head.last_ts)` at commit (ms), so it never decreases with `seq` |
| `fanned` | false until the index fan-out has finished (see *Repair*) |
| `exp` | `ts` + 30 days; a TTL index deletes the message then. Because `ts` is monotonic, expiry removes the oldest `seq`s first |

Indexes: unique `{conv, seq}`; unique `{conv, from, cmid}` (partial: `kind: user`); TTL on `exp`; `{fanned, ts}` partial on `fanned: false`. Both unique indexes start with the shard key, as MongoDB requires.

Why everything about a conversation lives in `msgs`: the head and the messages share the shard key value, so they are always on one shard. Every write that must be atomic for a conversation — a send, a membership change — is a **single-shard transaction**.

Known limit: one conversation is one shard-key value, so it can never be split across chunks. The busiest 500-member group (say 10k messages/day × 1KB × 30 days ≈ 300MB) becomes one jumbo chunk; it is served, but the balancer cannot move it. Accepted. A group head holds at most 500 `members` and 500 `former` entries, below 100KB *(user, 2026-12-02, plan 5 review)*.

**`uconv`** — the per-user conversation index, one document per user and appid. Shard key `{_id: "hashed"}`.

```
{ _id: "<appid>:<uid>", ver: <int64>,
  convs: { "<conv>": { last: <seq>, read: <seq>, join: <seq>, left: <seq>, v: <int64> }, ... } }
```

- `last`: the newest `seq`; `read`: the user's read position; `join` / `left`: the `seq` of the user's latest add to / leave from a group (one-to-one: `join` 0, no `left`). The entry is **active** when `left` is absent or `left < join` *(review)*. Inactive entries are kept, so a stale write can never bring back an entry the user left.
- `ver` increases by one on every update of the document; the updated entry gets `v` = the new `ver` (an update pipeline does both in one write) *(review)*. One update changes one entry, so every `v` in a document is distinct.
- Every field changes only through "max": `$max` on `last`, `read`, `join`, `left`. Updates therefore commute: any order and any repetition give the same result, apart from extra `ver` steps.
- Size: ~60 bytes per conversation; 2,000 conversations ≈ 120KB. Users with many more conversations are a known limit of this revision.
- An entry stays after its conversation's messages expire.

## Send path

The client sends `Send{conv | to_uid, cmid, body}`; the appid is the connection's. `msg` handles it in this order:

1. **Ownership check** (constraint 1): read `HGET sess:{uid} <appid>:<platform>`. One key, one field, no lease read: the sender is plainly alive, so its lease does not matter (constraint 2). Each `msg` pod caches positive results for **30s** *(writer)*; a replaced connection whose Kick was lost can send for at most 30s after its cache entry was filled.
   - The field holds this connection: go on.
   - The field holds **another** connection: `NOT_OWNER`. The send fails; the SDK keeps the message unsent and retries it after the retryable-reject backoff. The connection's Kick, or Reconcile, follows (SP1).
   - The field is **missing** (a lost write, constraint 7): `OWNER_MISSING` *(user, review)*. The gateway at once sends Logic a **one-entry `Reconcile` chunk** for this connection, outside any pass and with no `ReconcileEnd`, which writes the field back (SP1 rule 4; SP1's one-pass-at-a-time rule concerns passes, and this is not one); the SDK resends with the same `cmid` after the retryable-reject backoff (default 1–3s). The ownership rule stays strict; a user waits a few seconds, not a Reconcile cycle.
2. **Transaction** (single shard, `majority`):
   - If `{conv, from, cmid}` exists, return its `seq` (a dedup hit; go to step 4 with that message).
   - Update the head: `$inc next`, `last_ts = max(now, last_ts)`, returning `next`, `last_ts`, `mver`, `type` and `members.<sender>`. One-to-one: upsert the head on the first send (members = both uids at 0). Group: if the sender is not in `members`, abort with `NOT_MEMBER`. This check is exact, not cached *(review)*.
   - Insert the message with `seq = next`, `fanned: false`.
3. **Acknowledge**: `SendAck{seq, ts}` to the sender as soon as the transaction commits. The sender's latency is the commit only *(review)*.
4. **Fan-out**: one unordered bulk write to `uconv`: for every member in the member list **at this `mver`**, upsert `last = max(last, seq)`, `ver + 1`, `v = ver`. The member list comes from a per-pod cache keyed by `(conv, mver)`; a cache miss reads the head *(review)*. Because the list is the one in force at the message's `seq`, a member added later is never in it and a removed member is never in it. The fan-out has a deadline (default 1s *(writer)*); on success the message is set `fanned: true`; members not done by then are left to *Repair*.
5. **Notify** (see *Notify path*), after the fan-out, so a device that syncs after a notify finds its index already updated *(review)*.

**Why order is safe.** Concurrent sends to one conversation all update the head document, so MongoDB serializes them (a write conflict makes the later transaction retry). A transaction that took `seq = n+1` therefore commits after the one that took `n`, on the same shard. A majority read that sees `n+1` also sees `n`. A device that pulls "after `seq` x" never skips a message that commits later.

**Gaps.** A transaction that aborts does not use up its `seq` (the `$inc` aborts with it), and expiry removes the oldest `seq`s first. So inside the retention window, and from a member's `join` on, the `seq`s of a conversation are **consecutive**. The SDK relies on this to detect a missed inline message (see *Notify path*); it must not treat a gap at the old end, caused by expiry, as loss.

Per-conversation throughput is bounded by serialized commits, roughly 100–200 messages/s for one conversation; far above what a 500-member group produces.

**Errors** in `SendAck`: `NOT_OWNER`, `OWNER_MISSING`, `NOT_MEMBER`, `TOO_LARGE`, `BAD_REQUEST`, `UNAVAILABLE` (Redis or MongoDB failed or timed out). All except `NOT_MEMBER`, `TOO_LARGE` and `BAD_REQUEST` are retried by the SDK with the same `cmid`.

## Repair

A goroutine in every `msg` pod scans `msgs` for `fanned: false` older than 10s *(writer)*, claims each one (`findOneAndUpdate` setting a claim time), redoes the fan-out (and, for a `system` message, its membership effect on `uconv`) and sets `fanned: true`. Because every `uconv` write is a "max", doing it twice changes nothing but `ver`. This covers a `msg` pod that dies between commit and fan-out, and a shard that missed the fan-out deadline. A client resend after a lost acknowledgement takes the dedup path, which also redoes the fan-out while `fanned` is still false.

## Sync, pull and read position

- **Sync** *(delta, review)*: the client sends `Sync{ver}`. `msg` reads the user's `uconv` document and returns only the entries with `v > ver`, sorted by `v`, at most **32KB** per response, with `more` set when entries remain. The device then sends `Sync{ver = the last v it got}`. Changes made between pages get higher `v`s and arrive in a later page, so paging needs no snapshot. A sync that finds nothing returns an empty response. The filter runs in the database (an aggregation `$filter`), so only changed entries cross the network.
- **When a device syncs**: after Login OK; after a `Notify` that names a conversation it does not know; and once per heartbeat interval (default 150s), which is the catch-up bound. At 1M users that is ~6,700 syncs/s in steady state.
- **Pull**: `Pull{conv, after_seq, limit}` reads the head's `members.<uid>` and `former.<uid>` (exact, one small read). A current member gets the messages with `seq > max(after_seq, join − 1)`; a former member gets those with `max(after_seq, join − 1) < seq ≤ left`, so its devices can fetch what they missed up to and including the removal notice *(user, 2026-12-02, plan 5 review)*; anyone else gets `NOT_MEMBER`. Messages come in `seq` order, at most `limit` and at most **32KB**, plus a `more` flag *(writer; authorization from the head (review))*.
- **Read position**: `Read{conv, seq}` does `read = max(read, seq)`, `ver + 1`, `v = ver`. The other devices learn it at their next sync. The SDK sends `Read` at most once per conversation every 2s *(writer)*.

## Notify path

After the fan-out, `msg` notifies every online device of every member in the same appid, including the sender's other devices and excluding the sending connection.

1. For each member, `HGETALL sess:{uid}` (pipelined by Redis node); keep the fields `<appid>:*`, up to 4 owners `gw|epoch|conn_id`. **No lease read** (constraint 2): a notify to a dead gateway fails fast or is dropped, and the device catches up by sync. Nothing here causes offline work (constraint 3); offline push is sub-project 3.
2. Group the targets by gateway and send them through that gateway's bounded queue. A batch holds entries `{conn_id, uid, conv, seq}` and, once per batch, the message itself when it is inline (below). Batches are flushed after at most 10ms, 256 entries or 64KB *(writer)*.
3. The gateway, per entry, checks that `conn_id` is still its connection, logged in as `uid`, and writes a `Notify` frame. Unknown connections are counted and skipped.

**Hybrid delivery** *(user)*:

- **Inline**: a `user` or `system` message whose encoded form (`from`, `from_dev`, `cmid`, `kind`, `ts`, `body`) is at most **1KB** *(writer; flag, default 1KB)* travels inside the notification: `Notify{conv, seq, msg}`.
- **Plain**: a larger message goes as `Notify{conv, seq}` without `msg`; the device pulls it.
- **Backpressure** *(writer)*: the gateway strips `msg` and sends a plain `Notify` when the connection's queued outbound bytes are above half of `-max-outbound`. A slow reader in a busy group then falls back to pull instead of being closed at the cap.
- **SDK rule**: the device keeps, per conversation, the last `seq` it holds. On a `Notify` with `msg` and `seq` = last + 1, it stores the message and moves its position; the message is delivered. On any other `Notify` (no `msg`, or a `seq` further ahead, which means it missed a message), it pulls `conv` after its last `seq`. A `Notify` at or below its position is ignored (a duplicate of what a pull already brought). A message also present in a pull result is stored once, by `seq`.

A lost `Notify` costs at most one heartbeat interval (the periodic sync), or less if a later inline message shows the gap.

## Groups

Every membership change is one single-shard transaction on the conversation: it changes the head (`members`, `owner`, `mver`, and `next` for the system message) and inserts a `system` message that records the change, `fanned: false` *(review)*. The fan-out of that message applies the change to `uconv`, and Repair finishes it if it is cut short. Nothing writes `convs` or the head outside that transaction.

- `GroupCreate{members}`: the creator becomes owner. The system message is `seq` 1; every member's `join` is 1.
- `GroupAdd{conv, uids}`: any member may add *(writer)*, up to 500 members in total. A new member's `join` is the `seq` of the add's system message, so the member sees its own add notice and nothing older. The fan-out sets `join = max(join, seq)` on the new members' entries.
- `GroupLeave{conv}` and `GroupRemove{conv, uid}` (owner only): the member is removed from `members` and recorded in `former` with its `join` and `left` = this change's `seq`, in the same transaction *(user, 2026-12-02, plan 5 review)*. The fan-out reaches the remaining members **and** the removed one, and on the removed one's entry sets `left = max(left, seq)` and `last`, so that device shows the removal notice and then hides the conversation. A device that missed the notice pulls it: a former member may pull up to its `left` (see *Pull*). If the owner leaves, the member with the lowest `join` (ties: lowest uid) becomes owner. When the last member leaves, the conversation is left to expire.
- A request carries at most **100 uids** *(review: constraint 5)*; a larger group is built with several `GroupAdd`s.

## Client protocol additions

New commands in `Cmd`, all with the existing frame header and AEAD (TCP) or plain WebSocket payload (web):

| Cmd | Direction | Body |
|---|---|---|
| `SEND` / `SEND_ACK` | client / server | `conv` or `to_uid`, `cmid`, `body` / `seq`, `ts`, or an error code |
| `SYNC` / `SYNC_RESP` | client / server | `ver` / changed entries, `more` |
| `PULL` / `PULL_RESP` | client / server | `conv`, `after_seq`, `limit` / messages, `more` |
| `READ` / `READ_ACK` | client / server | `conv`, `seq` / empty |
| `NOTIFY` | server | `conv`, `seq`, and the message (`from`, `from_dev`, `cmid`, `kind`, `ts`, `body`) when inline |
| `GROUP_*` / `GROUP_RESP` | client / server | as in *Groups* / result code, `conv` |

Responses echo the request's `req_id`.

**Frame sizes** *(review)*: client frames keep the 8,192-byte limit (constraint 5); a 6KB body plus `conv`, `cmid`, `req_id`, the AEAD tag and protobuf overhead fits, and so do 100 uids. Server responses are at most 32KB.

**In-flight limit and outbound cap** *(writer, review)*: a connection may have **16 requests in flight**, of which at most **2 are `PULL` or `SYNC`**; above either limit the gateway answers `Busy`. The default `-max-outbound` rises to **4 maximum frames (262,164 bytes)**, which holds 2 × 32KB of responses plus inline notifies (stripped to plain ones above half the cap) and acks, so a normal slow reader is not closed. The cap is a limit, not a reservation: memory is used only while a client has data queued. The value is to be confirmed by measuring gateway memory at 200k connections in Tier 2.

## Failures

| Failure | Behaviour |
|---|---|
| Redis shard down | Ownership check fails: `Send` returns `UNAVAILABLE`, the client retries with the same `cmid`. Notifies to members on that shard are skipped; those devices catch up by sync. |
| Redis failover lost a `sess` write | `OWNER_MISSING`, the gateway triggers Reconcile for that connection, the client resends after 1–3s. |
| SP1 lease outage (sessions read invalid) | No effect: this sub-project never reads leases. |
| MongoDB primary failover | In-flight transactions fail and return `UNAVAILABLE`; the client resends; dedup makes it safe. Majority commits survive. |
| `msg` pod dies after commit | No acknowledgement; the client resends (dedup hit) or Repair finishes the fan-out. |
| Gateway dies | Its notifies fail fast or drop at the full queue; its clients reconnect (SP1) and sync after Login. |
| Notify lost | Catch-up at the next periodic sync (≤ 150s) or Login. |
| Login storm (10k/s) | ~10k delta syncs/s, plus pulls the SDK spreads over the storm wait. |

## Observability *(writer)*

Per `msg` pod: send rate and latency by phase (ownership, transaction, fan-out, notify), dedup hits, transaction retries, errors by code and cause, `OWNER_MISSING` count, fan-out deadline misses, repair backlog (`fanned: false` count and age), sync responses (empty vs. changed, entries per response), pull sizes, notify queue depth per target and drops, notify end-to-end latency (ack to the gateway's frame write, using the gateway's metric). Gateway: triggered Reconciles from `OWNER_MISSING`, `Busy` by limit, notifies sent inline vs. plain vs. stripped by backpressure. Loadgen: ack-to-body latency for inline messages, and for pulled ones.

## Verification

- **Dev machine** (no Docker): unit tests, and store tests against a **real `mongod`** started locally as a one-node replica set (transactions need a replica set), like `make test-redis-local`. A make target fetches a pinned MongoDB 8.x release *(writer)*.
- **Correctness tests**: concurrent sends to one conversation never yield a skipped `seq` in a pull taken during the sends; a resend returns the same `seq`; a fan-out interrupted after commit is finished by Repair; a missing `sess` field leads to `OWNER_MISSING`, a triggered Reconcile, and a successful resend; a member removed while a stale fan-out is in flight stays hidden; a member added while sends are in flight gets every message from its `join` on; a removed member cannot pull past its `left`; a new member cannot pull before `join`; delta sync pages never miss an entry changed between pages; conversations of two appids never mix; a device that misses one inline `Notify` pulls the gap at the next one and stores every message once; a connection above half the outbound cap gets plain notifies and is not closed.
- **Tier 2 host**: a sharded MongoDB (at least 2 shards of 3-member replica sets) and Redis Cluster; loadgen grows a messaging mode. The host cannot carry the full design point, so runs use a scaled load with the per-component rates reported, and the full-scale figures are derived.
- **Scenarios**: steady load with the delivery-latency SLO; a MongoDB primary failover during sends (no acknowledged loss, no duplicates); a Redis failover during sends (`OWNER_MISSING` recovery); a `msg` pod kill (Repair backlog drains); a gateway kill (devices catch up after relogin); a login storm with sync.

## Suggested plan order *(writer)*

1. MongoDB test setup and the `msgs` store: send transaction, dedup, pull.
2. `msg` service, gateway forwarding, client commands `SEND`/`PULL`, ownership check with `OWNER_MISSING` and the triggered Reconcile, SDK and loadgen support.
3. `uconv` index: fan-out, delta `SYNC`, `READ`, Repair.
4. Notify path: `HGETALL` reads, `Notify` RPC and queue, `NOTIFY` frame with inline messages and the backpressure strip, the SDK's gap rule, in-flight limits and the raised outbound cap.
5. Groups.
6. Tier 2 scenarios.
7. wss transport *(user: last)*.

## Left to the builder

Exact gRPC message shapes and Go package layout; batching of gateway → `msg` calls; cache implementations; the Repair claim timeout; how the gateway queues a single connection into a triggered Reconcile; sharding layout and chunk settings on the Tier 2 host; SDK storage of `ver` and per-conversation `seq`.
