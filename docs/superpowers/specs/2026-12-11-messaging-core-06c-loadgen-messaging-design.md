# Plan 6c design: loadgen messaging mode

Date: 2026-12-11. Sub-project 2 (messaging core), roadmap row 6, part 6c.
Sources: the spec `2026-11-30-messaging-core-design.md` (*Success criteria*, *Observability*, *Verification*), the roadmap `plans/2026-12-01-messaging-core-00-roadmap.md` (6c bullet), plan 4a note M5, plan 4b notes O9 and minor 10.

## Intent

Plan 6d must check the delivery SLO on the Tier 2 host: p99 < 300 ms from the server's send acknowledgement to the recipient's online device holding the body, for inline messages. Plans 6e–6g must send messages while they break things. Today loadgen only connects: its `sdk` mode sets `NoAutoSync: true`, never sends, and ignores `EventMessages`. Plan 6c gives loadgen real message traffic and the measurements, so that 6d–6g can use it. Plan 6c itself runs no scaled load and judges no SLO.

## Goals

1. loadgen `sdk` mode can send one-to-one and group messages at a set rate, with auto-sync on.
2. loadgen measures ack-to-body latency, as two histograms: inline and pulled.
3. loadgen counts pulls per delivered message, the pulls caused by a device's own `Send` above `Held + 1` (4b O9), the re-pulls at process start (4b minor 10), lost messages and duplicates.
4. `msg` has a histogram of the `Gateway.Notify` call (4a M5).
5. A dev-box load probe phase proves the traffic works end to end.

## Non-goals

- Scaled load, the SLO verdict, the CPU split of `msg` and MongoDB: plan 6d.
- Failures (store failover, pod kills, login storm): plans 6e–6g.
- A fix for O9 (step `Held` over the device's own seqs). Plan 6c counts these pulls only. Plan 6d decides with the numbers.
- A bulk or admin path to create groups.
- A realistic distribution of group sizes or hot and cold senders. The spec gives none.

## Anti-goals

- With messaging off, `sdk` mode must behave exactly as today. SP1's scenarios and `make test-load-probe` phases 1–3 must not change their results.
- No latency figure that mixes inline and pulled messages. Only inline is held to the SLO.
- No numbers from the dev box presented as performance. The dev box has 2 cores.

## Constraints

- Groups are made only by a logged-in client (`GroupCreate(ctx, uids)`, CMD_GROUP_CREATE, `Msg.Group` needs a caller). The server assigns the conv id.
- One-to-one needs no setup: `Send` with `ToUID` makes the conversation.
- SDK events run on the client's run loop and must not block.
- `Message.Ts` and `Sent.Ts` are ms since the Unix epoch, set by `msg`. On the dev box and the Tier 2 host, `msg` and loadgen share one clock.
- `MemStore` is empty at each process start. With auto-sync on, each start re-pulls the retained history of every conversation (4b minor 10).
- The group limit is 500 members.

## Approaches

Considered:

- **A. Messaging inside the existing `sdk` mode** (chosen by the user). New flags turn it on; with a send rate of 0 nothing changes. Reuses login, relogin, `/kill`, `/mark`, several instances, the recorder, `/stats`, the result JSON and the `scripts/loadgen.sh` helpers. 6f and 6g need connection load and message load in one run, which this gives at once. Cost: one more branch in the `sdk` client path; a test must prove the old behaviour with messaging off.
- **B. A new `msg` mode.** Same code, separate mode. Keeps `sdk` untouched, but 6f/6g would need two modes in one run or a later merge, and the connection lifecycle would be copied or factored out.
- **C. A separate command (extend `cmd/msgprobe`).** Free to change, but loses the control API, the recorder, marks and the script helpers. 6d–6g need connections and messages in the same run, so this fits worst.

The user picked A.

## Decided by the user

- Traffic mix is configurable: the share of one-to-one messages, the group size and the per-client send rate. Defaults: half one-to-one, half group, groups of 10, a fixed per-client rate.
- Approach A.
- Latency is measured from `Message.Ts` (decided 2026-12-11 after the builder check). `msgstore` sets `Ts` inside the send transaction, before the commit (`internal/msgstore/send.go`), so the figure also holds the commit and the ack's trip. It is an upper bound of the spec's "from the server's send acknowledgement", which is safe for the SLO, and it works across loadgen instances.

## Design (proposed by the writer; the user accepted the outline on 2026-12-11)

### Flags (`cmd/loadgen`)

- `-send-every D` (default 0 = no messaging): each client sends one message every D, with jitter, after it is online. A non-zero value turns auto-sync on (`NoAutoSync: false`) and turns on the message handling below.
- `-one2one F` (default 0.5): the share of sends that are one-to-one; the rest are group sends.
- `-group-size N` (default 10, 2..500).
- `-body-bytes B` (default: a small text-sized body; the builder picks the value and states it).

Invalid combinations are refused at start, like the existing flag checks.

### Who talks to whom (writer's call)

- Clients are numbered as today (`<prefix>-<offset+i>`).
- One-to-one: client i's peer is a fixed client in the same instance (for example i XOR 1). The peer is online, so the latency is the online-device latency.
- Groups: the instance's clients are cut into blocks of N in order. The first client of each block creates the group with the block's uids, once, after its own login. The server does not need the members online. A client sends to a group conv it is a member of (it learns it from `Conversations()` after sync). Until a client knows its group, it sends one-to-one.
- A partial last block makes a smaller group (at least 2), or its clients send one-to-one only. Builder's call.

### Sending (writer's call, after the builder check)

- Each client has a fixed tick of `-send-every` (with jitter). At most one send is in flight per client. If the client is not online, or its last send is still in flight, the tick is skipped and counted as `skipped` (by reason). So under failures the sent rate drops, and the result shows by how much; loadgen never queues sends.
- Each send has a timeout (the builder picks it, about 10 s, and states it). A failure is counted by final code, and a timeout as its own reason.

### Measurement

- On `EventMessages`, for each message not sent by this client: latency = now (ms) − `Message.Ts` (see *Decided by the user*). Messages the client sent itself are not observed.
- Three histograms (writer's call, after the builder check):
  - `ack_to_body_inline`: `ByPull` false. The only one held to the SLO.
  - `ack_to_body_pulled`: `ByPull` true, while the client has been online without a break since its first sync completed.
  - `ack_to_body_catchup`: `ByPull` true, after a reconnect or relogin, until the next sync completes. These carry the offline time and the SDK's catch-up delay, so they are kept apart from the pull cost that 6d needs for O9.
- Start-up re-pull (4b minor 10), by position: a message whose seq is at or below the conv's `Last` as seen at the client's first completed sync is history. It is not timed. It is counted, in messages and in pull requests. A message above that `Last` is live and is timed as above, even when it arrives by pull during catch-up.
- Counters per instance: sends ok, sends failed (by code, timeout apart), ticks skipped (by reason), messages received inline, by pull, by catch-up, pull requests issued, pull requests caused by own `Send` above `Held + 1`, start-up re-pulled messages and pull requests, duplicates, gaps.
- Duplicates and gaps are checked by loadgen's own record, not only by the SDK's state: loadgen keeps, per client and conv, the highest seq it has seen delivered. A delivered seq at or below it is a duplicate (the SDK should never do this; the counter is a self-check). At the end of the run (traffic stopped, a final sync), a conv whose highest delivered seq is below the `Last` the sync reports, minus the client's own sends, is a gap, with the missing count.
- The histograms and counters go into the existing `/stats` and the result JSON, in the recorder's existing style (`Dist`: p50/p90/p99/max).
- Where the counters that need SDK internals (pulls issued, pulls from own `Send`) come from is the builder's call: a small hook or counter in `internal/sdk`, with no change in behaviour.

### `msg` (4a M5)

- One histogram `goim_msg_notify_rpc_seconds{result}` around the `Gateway.Notify` call in `flush` (`internal/msg/notify.go`), result `ok` or `error`. Buckets in the style of the existing `goim_msg_*` histograms.

### Dev-box probe

- A fourth phase in `scripts/load-probe.sh`, with `STACK_MSG=1`. This starts the sharded cluster of 6a (2 shards, the config server set, one `mongos`), not a single node. On the dev box use `STACK_MONGO_MEMBERS=1` and a small `STACK_MONGO_CACHE_GB` (the default 0.5 GB × 3 mongods exceeds the free memory); the builder states the value. A few hundred clients send for a few minutes with the default mix.
- Then loadgen is restarted with the same uid prefix, so the start-up re-pull counter is non-zero, and the probe checks it.
- Checks: messages flowed (inline count > 0, group and one-to-one sends > 0); no duplicates; no gaps at the end; the re-pull counter > 0 after the restart, and no history message timed; the inline histogram has samples; `goim_msg_notify_rpc_seconds` has samples. No latency threshold.
- Phases 1–3 keep their results.
- Exact client count and run length: builder's call, within the dev box's limits (2 cores, about 1.2 GB free).

## Left to the builder

- File layout inside `internal/loadgen` (a new file for the traffic, a hook in `sdkclient.go`).
- Jitter of the send timer; the body content (it may carry nothing more than padding).
- How the end-of-run gap check is triggered (on `-duration` end and on `/down`, or a control call), as long as the result JSON carries it.
- The SDK hook for the pull counters.
- Test layout: unit tests for the pairing and blocks, the latency split, duplicate and gap counting; an e2e test against a real stack in the style of `internal/loadgen/e2e_test.go`.
