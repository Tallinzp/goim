# Dispositions: Plan 6d3 findings (2026-11-29)

Findings of Plan 6d3 (6d3a's nodeguard and smoke runs; 6d3b's host runs `nodeloss-20261129-172514` and `drain-20261129-173054`, the plans' *Execution Notes*), decided by the user with AskUserQuestion. All are spec follow-ups: the spec text changes at rev7, not in place. E1 is #154(2), decided before 6d3a.

## E1: node loss is a frozen node, not a stopped kubelet (#154(2))

**Finding:** a stopped kubelet leaves the gateway serving its clients, so only the taint is tested, not the loss.

**Decision (the user, 2026-11-28):** *Verification*, Tier 3 node loss (l.549): `TARGET=local` freezes the gateway's node (`docker pause` of the kind node), so kubelet and gateway stop and TCP hangs silently.

## E2: the LB must drop a silent target in bounded time (#157)

**Finding:** before the node is NotReady, IPVS least-connections sends new connections to the frozen pod, whose kernel still completes the TCP handshake. In kind the LB dropped the pod 43s after the pause; the first client Ping came at 64s, so the SLO held (p99 back 19.8s from detection). The kicker's logins before 43s failed 878 times, all retried.

**Decision (the user):** a deployment requirement: the client LB stops sending new connections to an unresponsive gateway target within a bound X of about 30–45s, below the earliest normal detection plus the SDK's retry span. The node-loss SLO (l.22, l.422) names this assumption. Tier 3 `cloud` checks X; `local` records the measured value (43s).

## E3: with fewer spares than drained nodes, an upgrade runs at N−1 (#157)

**Finding:** with one spare, the second drained gateway stayed Pending until the uncordon. The PDB held: never fewer than 5 of 6 Ready; clients' p99 back 4.98s and 5.89s.

**Decision (the user):** the guarantee is the PDB's N−1: when more nodes are upgraded than there are spare gateway-eligible nodes, the fleet runs at N−1 until each node returns, which the design tolerates (l.69, l.430, l.550). Recommended for upgrade speed, not required: k spare gateway-eligible nodes, or a node-pool surge upgrade.

## E4: Logic's floor and its PDB are split (#154(3), #157)

**Finding:** with replicas = `minReplicas` = PDB `minAvailable`, `disruptionsAllowed` is 0 and a node drain that holds a Logic pod never finishes (the Logic drain timed out at 60s, both pods Ready throughout).

**Decision (the user):** name the storm need S (the replicas the 20k logins/s peak needs without scaling). HPA `minReplicas` = S + 1; Logic PDB `minAvailable` = S. One eviction is always allowed and the storm SLO's replicas stay Ready (l.45, l.71, l.239, l.430, l.550). Cost: one more Logic replica. The manifests follow in a later plan.

## E5: the force-delete fallback is an operator step (#155(4))

**Decision (the user):** if the out-of-service taint cannot be applied, the force-delete (`--grace-period=0 --force`) is an operator step triggered by the node-loss recovery alert (l.456), with a runbook; the controller does not delete pods (RBAC stays nodes `list`/`patch`, pods `list`) (l.72).

## E6: tainting is limited to one zone's share of gateway nodes (#155(5))

**Finding (not run):** a control plane cut off from every node would taint all gateway nodes; every gateway pod would be force-deleted while the old pods still serve, and on reconnection the whole population reconnects at once.

**Decision (the user):** the controller taints at most one zone's share of gateway nodes at a time (the designed zone loss, l.423); beyond that it stops and alerts, as Kubernetes throttles evictions in an unhealthy zone (l.72). nodeguard changes in a later plan.

## E7: a stale instance may renew its old lease (#157)

**Finding:** after `docker unpause`, the stale gateway woke and renewed its old epoch's lease for a moment; its container was gone 3s after the unpause, no pod restarted.

**Decision (the user):** one sentence in *Node-loss recovery* and race 4: a stale instance may renew (recreate) its old epoch's lease until its kubelet ends it; this is harmless by race 4.
