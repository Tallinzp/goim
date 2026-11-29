# Dispositions: Plan 6d2 host-run findings (2026-11-28)

Findings of Plan 6d2's host run `restart-20261128-202008` (the plan's *Execution Notes*), decided by the user with AskUserQuestion. Both are spec follow-ups: the spec text is amended at the next revision (rev7), not in place.

## D1: the fresh-gateway funnel (#132) is a stated limit, no remedy

**Finding:** on IPVS `lc` and `wlc`, a restarted gateway gets every new dial until its count catches up.
- With the default 60s drain (~500 reconnects/s at 30k per gateway), the funnel does no harm. The fresh pod refuses ~5,000 handshakes per step (`no_slot`), and the SDK's 0.5–1.5s pre-handshake retries absorb them. The lost clients' p99 back is ≤ 6.0s, and no client reaches backoff.
- With a 5s drain (~6,000 reconnects/s), the reconnects exceed one gateway's handshake rate (≤ ~3.5k/s on its one pinned core in kind). The fresh pod refuses 30k–88k handshakes per step, the p99 back is up to 44s, and 4.8% of clients reach backoff (the spec allows < 1%).
- Production estimate: 250k per gateway over a 60s drain is ~4.2k/s, below the ~9k/s a 6-core gateway reaches on Tier 2 (#130).

**Decision (the user): record as a limit, no gateway or LB change.** Rule for rev7 (*Graceful drain* and R5S-O4's least-connections note): the drain window must be at least the per-gateway connection count divided by one gateway's handshake rate, with margin. The 60s default meets this at the 250k cap. A much shorter window, or a scale-out step larger than one gateway's handshake rate × the SDK's retry span, funnels onto the fresh pod. #132's LB-side remedies (readiness near the cap, slow start, weights) are not taken. kube-proxy's IPVS offers no slow start or per-pod weights, and none is needed at the default.

## D2: the rolling-restart balance assertion

**Finding:** on a StatefulSet rolling restart without client churn, each drain's clients move to the pod restarted just before (the one with the fewest connections). The last pod restarted comes back after all reconnects and ends near 0 (35 on `lc`, 388 on `wlc`). The first five end within 0.4% of their mean.

**Decision (the user):** the spec's "on a least-connections LB the restarted pods end within 10% of the mean" (*Verification*, Tier 3 rolling restart) is reworded at rev7: "on a least-connections LB, every restarted pod except the last ends within 10% of the mean of those pods; the last pod refills from later churn". This is the check Plan 6d2 runs (#153.5).
