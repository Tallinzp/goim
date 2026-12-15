# Plan 6d design: steady load with the delivery SLO

Date: 2026-12-12. Sub-project 2 (messaging core), roadmap row 6, part 6d.
Sources: the spec `2026-11-30-messaging-core-design.md` (*Success criteria*, *Observability*, *Verification*), the roadmap `plans/2026-12-01-messaging-core-00-roadmap.md` (6a, 6c and 6d bullets), the 6c design `2026-12-11-messaging-core-06c-loadgen-messaging-design.md`, the Execution Notes of plan 6c1 (*For later plans*), plan 6a decision 19, plan 1 (code 11000), plan 2a minor 4, plan 4a O8, plan 5 notes.

## Intent

The spec's SLO: p99 < 300 ms from the send acknowledgement to the recipient's online device holding the body, for inline messages. The design point is 600 messages/s on average, 10k messages/s at peak and 100k notifies/s after fan-out. The spec also asks for transaction retries in its observability list. The Tier 2 host cannot carry the design point, so the spec asks for a scaled load, the per-component rates, and derived full-scale figures. It does not say how far to scale or how to derive.

Plan 6c gave loadgen message traffic and the ack-to-body latency. Plan 6d uses it: it finds out whether the system meets the SLO at a known fraction of the peak on the host, where the knee is, which component limits it, and what full scale would need. Today three things are missing for that: the counters (transaction retries, write conflicts, `uconv` writes, per-shard MongoDB rates), a sane CPU split (6a put `msg` and all 9 mongods on one physical core, CPUs 10 and 22, for idle tests only), and a way to change the send rate without a restart.

## Split

6d is three plans, done in order. This one doc covers all three. Each plan is written after the one before it has run on the host.

- **6d1 measurement** (finished on the dev box): the missing counters and the sampling that the scenarios use.
- **6d2 steady load** (Tier 2 host): the CPU split, the steady phase with the SLO verdict, the ramp to the knee, the extrapolation, gateway memory.
- **6d3 group stress** (Tier 2 host): 500-member fan-out, busy-group write conflicts, head size under churn. This doc gives the outline only. Details are settled after 6d2 has run.

## Goals

1. `msg` counts transaction retries (by cause), write conflicts and `uconv` writes (6d1).
2. A scenario can record every component's metrics as time series and per-shard MongoDB read and write rates, with no new server-side tool (6d1).
3. A steady phase at a set fraction of the peak gives an SLO verdict (6d2).
4. A ramp from the steady rate finds the knee and names the limiting component (6d2).
5. Per-component rates and CPU give per-core throughput and a labelled full-scale estimate (6d2).
6. Gateway memory at 200k connections with messaging on is measured (6d2).
7. Group limits are measured under load (6d3).

## Non-goals

- Store failover, pod kills, login storm: 6e–6g.
- Kubernetes (`deploy/k8s`, Tier 3): 6b.
- A dashboard, Prometheus, Grafana, or any new exporter on the host.
- A fix for anything 6d finds. 6d measures and reports. A fix is a decision for the user with the numbers (for example O9, the pulls after a device's own `Send`, which 6c left to 6d's numbers).
- A realistic traffic shape (hot senders, a group size distribution). The spec gives none.
- A multi-host run. The full-scale figure is an estimate, not a test.

## Anti-goals

- No full-scale figure presented as measured. Every derived number is labelled an estimate, with its assumptions.
- No latency verdict from a loadgen whose own CPU set is saturated. Its timing is then the loadgen's, not the system's.
- No loadgen and server process on the same CPU.
- No latency figure that mixes the steady phase and the ramp, or two ramp steps.
- No "zero gaps" claim when the end check left clients unsynced.
- No change to SP1 scenarios or `make test-load-probe` results.

## Constraints

- Host: 12 cores / 24 threads. The fast cores are CPUs 0–3 and 12–15; the rest are smaller cores. 30 GB RAM. One clock for all processes, so `Message.Ts` latency is valid.
- The stack: 2 shards of 3-member replica sets, 3 config servers, one `mongos` (6a). All 9 mongods run on one host, so the secondaries' replication work shares the CPU with the primaries.
- 6a's split of `msgs` (decision 19): groups on one shard, one-to-one on the other. `uconv` is hashed over both.
- loadgen percentiles are per instance and do not merge (6c1 note). The end check runs 64 workers, one `Sync` per client; at about 200k clients per instance it may not end within 30 s (6c1 note).
- loadgen's message histograms are cumulative over the run. `POST /mark` today resets only the connection histograms; `GET /slo` is the relogin SLO after a mark, not message latency. So per-step message figures need a change (see 6d2).
- One send in flight per client; a tick is skipped, not queued (6c). The send rate of an instance is its online clients divided by `-send-every`.
- `WithTransaction` retries transient write conflicts inside itself, so today nothing outside it sees them (plan 1).
- No Docker on the dev box; the dev box has 2 cores. No performance number comes from it.

## Approaches to the ramp

The steady phase is fixed by the decisions. The open choice was how to raise the load to find the knee.

- **A. Change the send rate at run time** (chosen by the user). loadgen's control API gets a "set send rate" endpoint; the send tick picks up the new interval. The script runs the steady rate, then raises the rate one step every few minutes. At each step start it opens a new stats window with the mark endpoint, so each step has its own p99. It stops on p99 > 300 ms or errors. Connections stay online the whole time, so only the message rate changes. Cost: a small loadgen change and per-window message stats.
- **B. Restart loadgen per step at a higher rate.** No loadgen change. But each step costs 200k re-logins; the login storm pollutes the step's latency, and about 15 minutes is not enough for several steps.
- **C. Add a loadgen instance per step.** No loadgen change. But the connection count and the message rate change together, so the knee cannot be put on one of them.

The user picked A.

## Decided by the user

- The split into 6d1, 6d2, 6d3, in order, one doc, each plan written after the one before it has run.
- 6d1: `msg` counters for transaction retries, write conflicts and `uconv` writes. Per-shard MongoDB read and write counts, sampled by the scenario script from each shard primary's `serverStatus` opcounters into a file; no new exporter. No dashboard: the scenario scrapes each component's `/metrics` every 10 s with `curl` into time-series files and writes a summary at the end. That is where the roadmap's "dashboard series" live. No Prometheus on the host.
- 6d2: loadgen on its own cores, never shared with the server side; MongoDB gets the most cores; the exact split is the builder's, recorded in the result. Steady phase at 1/10 of peak: 1000 messages/s, 10k notifies/s, 200k connections, 10 minutes, SLO verdict; the fraction is a parameter. Then the ramp (approach A), about 15 minutes, until p99 > 300 ms or errors. If 1/10 is already past the knee, the verdict is a fail, and that is a finding. Extrapolation: each component's rate divided by the CPU it used gives per-core throughput; linear to full scale (1M users), labelled an estimate. Verdict per loadgen instance, the worst one counts. "Zero gaps" counts only if the end check has no unsynced clients. Gateway memory at 200k connections and the other roadmap items mapped to 6d2 below.
- 6d3: 500-member fan-out, busy-group write conflicts, group head size under member churn. Details after 6d2.
- Ramp approach A.

## Design

### 6d1: measurement (dev box)

`msg` counters (names follow `goim_msg_*`; exact names are the builder's call):

- Transaction runs beyond the first, by cause: `write_conflict` (a transient error that `WithTransaction` retried), `dup_key` (the outer 11000 loop in `Send`), `commit_unknown`, and by operation (`send`, `group`). How `msgstore` reports them to `msg` (a hook, or a count in the result) is the builder's call; `msgstore` stays free of Prometheus.
- Write conflicts seen, as a counter apart from the retries, if the driver lets the two differ (builder's call; one counter with a cause label is fine).
- `uconv` writes by fan-out, by operation (send fan-out, membership change, read position), counted in documents written.

Scenario sampling, in `scripts/tier2/lib.sh` or `scripts/stack.sh` helpers (builder's call where):

- Every 10 s: `curl` each gateway's, Logic's and `msg`'s `/metrics` and each loadgen's `/stats` into per-component time-series files under the run's artifacts. Only the families 6d needs are kept (builder's call which; at least the `goim_msg_*`, `goim_gateway_*` and Go runtime families).
- Every 10 s, the same tick: each shard primary's `serverStatus` opcounters (insert, query, update, delete, getmore, command) into one file, one line per shard per sample. The primary is looked up at each sample, so 6e can reuse it. Redis `INFO commandstats` per node (for `HGETALL` calls) and per-process CPU time from `/proc/<pid>/stat` go into the same tick (my call: the extrapolation needs CPU per process at the same instants as the rates).
- At the end: a summary per window (rates per component, CPU per process and per CPU set, deltas of every counter) into `result.json` fields and the report file.
- The series that the roadmap names for the dashboard are in the scraped files: `goim_msg_groups_total{op, code}` and the gateway's `msg_requests_total{cmd="group"}`.

`msg` profiles: 6d2 needs a CPU and a mutex profile of `msg` (owner-cache sweep, `enqueue` locking). If `msg` cannot give a mutex profile today, 6d1 adds a flag to turn mutex profiling on (builder's call how).

Code 11000 on a sharded cluster (plan 1): 6d1 runs the concurrent first-send and same-`cmid` tests against `make test-mongo-cluster-local` and reads the new retry counter by cause. The outer duplicate-key retry loop and its counter stay whatever the test finds (my call). The result goes into the Execution Notes: if 11000 is seen, how often; if not, "not seen in N runs" with N. (My call: this needs no load, so it fits the dev box.)

Checks on the dev box: unit tests for the counters; one run of the sampling against a small `STACK_MSG=1` stack (as in 6c2's probe) that shows every file has samples and the summary has rates. No performance figures.

### 6d2: steady load and the knee (Tier 2 host)

A new Tier 2 scenario (name builder's call, for example `steady`), on `stack.sh` with `STACK_MSG=1`, `STACK_REDIS=cluster` (my call: `HGETALL` goes to the cluster as in production) and `STACK_PIN=1`.

**CPU split.** loadgen gets its own CPU set and no server process runs on it. loadgen keeps the fast cores (CPUs 0–3 and 12–15); the server side runs on the small cores (my call). Per-core figures are labelled small-core figures, which makes the estimate conservative. MongoDB (9 mongods and `mongos`) gets the largest set, apart from `msg` (a new set, for example `T2_CPUS_MONGO`; my call: 6a's one shared set cannot show which of the two is the limit). Gateways, Logic, Redis and `msg` share the rest as the builder decides. The result records every set and its user, system, softirq and idle share (`t2_cpusets_json` gets the new set). Fast and small cores are not equal: the result names the core type of each set, and the per-core figures say which type they are for. The WiredTiger cache per mongod (`STACK_MONGO_CACHE_GB`) is the builder's call and is stated.

**Load.** A fraction F of peak, default 0.1: sends = F × 10k/s, notifies about F × 100k/s. 200k SDK clients, fixed (the connection count is set by the host, not by F). One or two loadgen instances (builder's call). The mix must give about 10 notifies per send: with 6c's default half one-to-one, groups of 20 give 0.5 × 1 + 0.5 × 19 = 10 (my call; the builder may pick another mix with the same ratio). The measured ratio, from `goim_msg_notify_entries_total` over `goim_msg_sends_total`, is reported; the verdict uses measured rates, not planned ones. `-send-every` = clients per instance / the instance's share of the send rate.

**Steady phase.** After every client is online and has synced, the steady window opens. loadgen gets a count of clients whose first sync is done; the window opens only when it equals the client count and `groups_created` equals the expected group count (my call). The window is opened with the message-stats window call below, not with `/mark`. 10 minutes. Then the verdict, per loadgen instance:

- `ack_to_body_inline` p99 ≤ 300 ms in the window, in every instance (the worst counts);
- no failed or timed-out sends, no duplicates, `timed_before_start` 0. Every failed send counts, including client-side closed, timeout and error; they are reported by kind (my call);
- delivery mix (decided by the user): the pulled share of delivered messages is at most 2× the steady phase's own pulled share, and the pulled p99 (`ack_to_body_pulled`) is at most 1 s. For the steady phase itself only the 1 s bound applies; its pulled share is the reference for the ramp. The pulled share and the pulled p99 are reported in every window;
- the achieved send rate is at least 95% of the target rate, and `skipped.in_flight` is reported (my call);
- loadgen's CPU set is not saturated: at least 20% idle in every window, ramp steps included (my call). If it is not, the run is refused as a measurement, not passed or failed; at a ramp step the ramp ends with the result "loadgen limit", not a system knee.

If the steady phase fails on latency, the ramp is skipped and the result says the knee is below F (my call: a ramp from a failing rate shows nothing new).

**Ramp (approach A).** New loadgen control endpoint to set the send interval at run time (for example `POST /send-every?d=…`). It is refused when messaging was off at start (auto-sync is fixed at start) and for 0. A rate change takes effect at once: every client's send timer is re-armed with the new interval and a new random phase (my call).

Per-window message stats: a new loadgen control endpoint opens a new window for the message histograms and counters; `/stats` shows the current window next to the run totals. A step's figures are its window only. It does not reuse `/mark` (my call): `/mark` also creates a relogin-SLO mark, and `/slo` would then show every client as never back. This is a loadgen change; the user's decision assumed the mark already did it. The script needs one call per step. The endpoint's name is the builder's call.

The script raises the rate one step every few minutes, marks each step, and reads the step's inline p99 and errors from `/stats` at its end. It stops at the first step that fails the steady verdict's rules in any instance: inline p99 > 300 ms, the delivery-mix bounds (decided by the user: pulled share above 2× the steady phase's, or pulled p99 above 1 s), any failed send, or an achieved rate below 95% of target. It also stops after about 15 minutes, or when loadgen's idle floor is broken (result "loadgen limit"). Step size and length are the builder's call (for example × 1.5 every 2.5 minutes reaches about 7.6× in 15 minutes; a short settle before each mark is allowed and stated). Every step reports the pulled share and the pulled p99. The knee is reported as the last passing rate and the first failing rate, with each CPU set's busy share and the msg phase latencies (`send_seconds` by phase, `notify_rpc_seconds`, `fanout_seconds`) at both, so the limiting component is named.

**End.** Traffic stops, then the end check. Its timeout is raised so 200k clients per instance can finish (builder's call; the 6c1 note says 30 s is not enough). Gaps count only if `end_check.unsynced` is 0; else the check is reported as not proven, not as passed.

**Per-component rates.** For the steady window and each step: sends, notifies (inline, plain, stripped), `HGETALL` calls, `uconv` writes, pulls (by cause, from loadgen and `goim_msg_pulls_total`), transaction retries by cause, per-shard opcounters, and downlink. Downlink is derived from the gateway's `notifies_total` by kind times the frame size (my call: no new gateway counter; the derivation is stated).

**Extrapolation.** For each process: each rate it serves ÷ the process's whole CPU (CPU seconds per second) = per-core throughput for that rate, on small cores. Full-scale need = the spec's peak figure (10k sends/s, 100k notifies/s, 300k `uconv` writes/s, 300k `HGETALL`/s, 20k pulls/s, 100 MB/s downlink) ÷ per-core throughput. The process's core need is the largest of its resulting needs, not the sum (my call; conservative). Linear, labelled an estimate. The estimate also scales by connections (decided by the user): gateway memory and CPU per connection, extrapolated to 1M connections, in addition to the peak rates. Stated assumptions: linear scaling; MongoDB includes the secondaries' CPU on this host; no cross-host network or replication latency; 200k connections, not 1M. The steady window and the last passing step each give one estimate; both are reported.

**Other 6d2 measurements.**

- Gateway memory at 200k connections with messaging on: RSS and Go heap of each gateway at the steady window and at the last passing step, next to SP1's light-client figure at 200k. SP1's figure is in the Execution Notes of `plans/2026-10-10-connection-session-core-06b1-capacity.md` (the `capacity` scenario, `scripts/tier2/capacity.sh`, phase `c200`): Go live heap after a forced GC, about 1,390 B per connection at 200k (about 278 MB per 200k). That run did not record RSS at 200k; its RSS figures are at 505k (854 MB, default GC), and the README's 600k row gives 1.18 GB RSS. So the 200k comparison is on Go heap; RSS is compared per connection against the 505k and 600k rows. The 6d2 run records both RSS and Go heap. This is the measurement the spec asks for to confirm the 262,164-byte outbound cap and the 16 in-flight limit.
- Owner-cache sweep (plan 2a minor 4) and `enqueue` locking once per entry (plan 4a O8): a CPU and a mutex profile of `msg` in the steady window and the last passing step; `send_seconds` by phase checked for spikes once a second.
- Per-shard write rates of the by-kind split (6a decision 19). If one shard is the limit at the knee, a finer split of the group range is proposed in the result, with the numbers (my call: 6d2 does not split further on its own; group ids are uniform, so the split is a one-line change for a later run).
- Pulls per delivered message, the pulled share and the pulled p99 per step (see the verdict), and the pulls after a device's own `Send` (O9), for the user's decision on an O9 fix.

The scenario runs about 40 minutes (stack up, logins, 10 min steady, up to 15 min ramp, end check).

### 6d3: group stress (outline)

Written after 6d2 has run, with its numbers. Expected content:

- 500-member fan-out time (`fanout_seconds`, notify spread) under the 6d2 steady load.
- Busy-group head write conflicts and transaction retries: many senders in one group, with the 6d1 counters.
- Membership change latency under send load.
- `former` at 500 and head size under member churn (plan 5 notes; the spec says below 100 KB).
- Pulls from former members (plan 5).

## Roadmap 6d items

| Roadmap item | Where |
|---|---|
| CPU split of `msg` and MongoDB | 6d2 |
| Scaled load with per-component rates (sends, notifies, `HGETALL`, `uconv` writes, pulls, downlink) and full-scale figures | 6d1 (counters, sampling), 6d2 (run, estimate) |
| Head write conflicts and transaction retries in busy groups | 6d1 (counters), 6d3 (busy group); 6d2 reports them at steady load |
| Change latency under send load | 6d3 |
| 500-member fan-out time | 6d3 |
| `former` at 500 and head size under churn | 6d3 |
| Whether a sharded cluster reports 11000 (plan 1) | 6d1 (dev-box cluster test) |
| Gateway memory at 200k with the 262,164-byte cap and 16 in flight | 6d2 |
| Owner-cache sweep (2a minor 4) | 6d2 (profiles, phase latency) |
| `enqueue` locking once per entry (4a O8) | 6d2 (mutex profile) |
| Pulls from former members (plan 5) | 6d3 |
| Per-shard write rates of the by-kind split, any finer split | 6d1 (sampler), 6d2 (rates; a finer split only proposed) |
| Dashboard series `goim_msg_groups_total{op, code}`, gateway `msg_requests_total{cmd="group"}` | 6d1 (in the scraped time series; no dashboard) |

Nothing is deferred out of 6d.

## Left to the builder

- Metric names and labels of the new `msg` counters; how `msgstore` reports retries (builder's call).
- Where the sampling helpers live, which metric families are kept, the file format (builder's call).
- The exact CPU sets, the WiredTiger cache, the loadgen instance count (builder's call; recorded in the result).
- The send-rate endpoint's name and argument; whether the message window rides on `/mark` (builder's call).
- Step size, step length, settle time, the end check's timeout (builder's call; stated in the result).
- The scenario's name and its settings, in the style of the other Tier 2 scripts (builder's call).
- Decided by the user: the delivery-mix rule in the verdict and the ramp; the connection-scaled estimate.
- My calls above, which the user may overrule: the separate MongoDB CPU set; Redis Cluster; groups of 20 for the notify ratio; the loadgen idle floor of 20%; any failed send stops the ramp; no ramp after a failed steady phase; the rate change re-arming every timer; the largest-need rule for per-core figures; a separate stats-window endpoint; the first-sync count gate; every failed send counted by kind; the 95% achieved-rate rule; fast cores for loadgen; the idle floor in every window with a "loadgen limit" result; the 11000 outcome wording; downlink derived, not counted; per-process CPU in the sampler; 11000 tested in 6d1; a finer shard split only proposed.
