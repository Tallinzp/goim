# Sub-project 1 Close-out Record

> The record that closes sub-project 1 (connection and session core). The user decided the close on 2026-11-30 (roadmap #161). This file is not a plan: it lists what was built, how it was verified, what was not run, and where each open item goes.

**Spec:** `docs/superpowers/specs/2026-10-03-connection-session-core-design-rev7.md` (authoritative since 2026-11-29, #158).
**Roadmap:** `2026-10-07-connection-session-core-00-roadmap.md`. The plans, the choices #1–#161 and their records are there.
**Closed:** 2026-11-30, on `feat/sp1-closeout`.

## What was built

- **Session store** (Plan 1): every Redis key and Lua script (login, logout, revoke, the Reconcile compare-and-set, the ReconcileEnd delete, the lease, the sweeper), on a single Redis and on Redis Cluster.
- **Logic** (Plan 2, 6c1, 6c2c, 6d4): JWT/JWKS checks, the login decision, Kicks, the lease, Reconcile, the sweeper; per-master script groups with a time bound.
- **Gateway** (Plans 3, 4): the Noise-encrypted TCP transport, admission and the handshake limits, the heartbeat, the lease, Reconcile, the drain.
- **Client SDK** (Plan 5a): login, reconnect with backoff, the Pong timeout, network-change handling.
- **Race suite** (Plan 5b): fault-injection scenarios against real processes and a real `redis-server`, with mutation checks.
- **Load generator and Tier 2 scenarios** (Plans 6a, 6b, 6c): light and SDK clients, capacity, gateway loss, floods, reconnect, a slowed Logic, Redis failover and the shard load.
- **Kubernetes** (Plan 6d): `deploy/k8s` manifests, `cmd/nodeguard` (the out-of-service taint for a lost gateway node, at most one zone's share), and Tier 3 scenarios on a local kind cluster.
- **Single-node deploy** (`2026-10-18-single-node-deploy.md`): `make deploy` on Ubuntu and macOS, without Docker.

The web transport (wss) is designed in the spec and not built (see *Open items*).

## How it was verified

- **Tier 1** (dev machine): `go vet ./...`, `make test` (race detector), `make test-redis-local` (a real Redis primary and replica), `make test-scripts`. All green at `a122057` (Plan 98's Execution Notes).
- **Race suite**: the race scenarios with mutation checks (Plan 5b).
- **Tier 2** (24-core host, all processes on one machine): the recorded runs behind README's *Measured results* table: 600,000 connections on one gateway, gateway loss at 200k and 600k, silent loss, a slowed Logic, floods, whole-population reconnect, Redis Cluster failover and zone loss, the gwconns shard load.
- **Tier 3, `TARGET=local`** (kind on the Tier 2 host): each scenario passed in its last run:
  - `smoke`: `smoke-20261130-014935`, pass 11/11 (with 3 Logic pods, Plan 6d4); with the spare node, pass 12/12 (Plan 6d3a).
  - `restart` (rolling restart): `restart-20261128-202008`, pass, all checks (Plan 6d2).
  - `nodeloss`: `nodeloss-20261130-020724`, pass 13/13 (Plan 6d4; first pass `nodeloss-20261129-172514`, Plan 6d3b). 25,000 clients lost by Pong timeout, back within p99 19.8s of detection; the new gateway Ready on the spare 136s after the node went Unknown.
  - `drain`: `drain-20261130-015643`, pass 13/13 (Plan 6d4). The Logic drain ends with 3 Logic pods Ready on the spare Logic node.
- **Review minors**: the 25 open minors were closed by `2026-11-30-connection-session-core-98-cleanup.md` (17 fixed and one help text; the rest by design, decided by the user).

## Single-node deploy on a real Mac (#161 (6))

The user ran `make deploy` on an Apple Silicon Mac on 2026-11-30 (branch `feat/sp1-closeout`; Redis 8.10.2 from Homebrew, found at `/opt/homebrew/bin/redis-server`). A fresh node passed every step:

- `make deploy` built, started Redis, devtoken, Logic and the gateway, and printed the gateway address and the Noise key. The Noise public key was the same as before the restart.
- A second `make deploy` printed "the node is already running" and changed nothing.
- `make deploy-status`: the four processes running, Logic and the gateway ready.
- `make deploy-token USER_ID=alice` printed a token.
- `make deploy-down` stopped the gateway, Logic, devtoken and Redis in that order, each cleanly.

One observation, not a goim bug. A Redis that had run for 43 days (since 2026-10-18, through many sleeps of the Mac) did not stop on SIGTERM. Its log showed "Received SIGTERM scheduling shutdown", and nothing after it. The process answered `PING`; its main thread waited in `kevent`, and its background threads were idle. But `lru_clock` (updated only by Redis's timer task, `serverCron`) did not change in 5 seconds, while `uptime_in_seconds` did. Redis's timer task had stopped, about 1.5 hours before the first SIGTERM, so the shutdown that SIGTERM schedules never ran. Redis on this machine times with the ARM counter (`monotonic clock: ARM CNTVCT`); a jump at a sleep or wake is the likely cause, not confirmed. `make deploy-down` behaved as designed: it reported "redis: still running after 10s" and exited 1. `make deploy-down FORCE=1` killed the process. No script change.

## Not run

- **Cloud Tier 3** (`TARGET=cloud`): the 1M rolling restart, the cloud LB's limits and drop speed, the Noise handshake cost on the target hardware (#158). Sub-project 1 closes without it. It goes to sub-project 5.

## Open items and where they go (#161)

1. **#111 and #131 with Plan 6b3b5** (a handshake that waits for a slot; a refused socket held briefly) → sub-project 5. Neither trigger was seen at the defaults. Branch `proto-6b3b5` is kept.
2. **#116 and #117** (a Login-queue cap from the measured reply rate; a token cache and cheaper Kicks) → sub-project 5. The static rule of #115 passed (run 29c); Logic's pace needs scaled-out Logic pods to measure.
3. **Cloud Tier 3** → sub-project 5 (above).
4. **The wss transport** (designed in the spec, not built) → sub-project 2.

Recorded only, already placed by the spec: the outbound cap (#46) and the send-path ownership rule → sub-project 2; the session-validity read path → sub-projects 2 and 3.

Deferred minors from Plan 98's final review (none changes a result): `silentRedis` can leave one connection open when it is accepted during the test's cleanup; `t3_steps`' `lb_before` gives 0, not null, for an address missing from IPVS; `t3_goroutines` does not catch `OverflowError` for an `inf` value.

Branches kept: `proto-6b3b5` (with #131), `origin/feat/imcli` (an unmerged gateway test client).
