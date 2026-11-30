#!/usr/bin/env bash
# Tier 3 TARGET=local: drain (Plan 6d3b, #154, #156), the spec's disruption
# budgets (R5S-O5) under 1M x TIER3_SCALE SDK clients, on the kind cluster
# with the spare node (untainted at the start) and the spare Logic node
# (Plan 6d4, tainted until the Logic drain):
#   gateways  kubectl drain of gw-0's and gw-1's nodes, started together.
#             The PDB (maxUnavailable 1) lets one eviction through; the
#             other drain's evictions get 429 and retry every 5s. The first
#             pod drains over 60s and comes back on the spare (pinned to its
#             old node's CPUs once its eviction is seen); only then may the
#             second go. The second has nowhere to go (one spare, both
#             drained nodes cordoned) and stays Pending until the uncordon.
#             loadgen marks every client before the drains (drain-1) and once
#             the first pod is gone (drain-2): one SLO per eviction.
#   Logic     the spare Logic node untainted, then kubectl drain
#             --pod-selector=app=logic of the Logic node with a 180s
#             timeout: 3 replicas, PDB minAvailable 2 (the storm need S),
#             so one eviction at a time; each replacement starts on the
#             spare Logic node, and the drain finishes (6d3-E4). Only Logic
#             pods: the probe pods there belong to no controller (#156.3).
#   uncordon  the Logic node and the second pod's node (it comes back
#             there), then the first pod's node.
#
# Usage (on the Tier 2 host, from the repo root), after the one-time
#   sudo scripts/tier2/host-setup.sh, with the desktop apps closed:
#   GOIM_TEST_TIER=3 make test-tier3 SCENARIO=drain TARGET=local
#   Results: tier3-results/drain-<timestamp>/, plus ONE file to send back:
#   tier3-results/drain-<timestamp>.report.txt
#   Exit code: 0 if every check passes, 1 if any check fails, 2 if the host is refused.
#   About 14 minutes (setup ~6, ramp ~2, gateway drains ~3, Logic ~2, uncordon ~1).
#
# Settings: DRAIN_CLIENTS (default 1M x TIER3_SCALE), DRAIN_RATE (2000/s).
#
# Checks: cluster, online;
#   drained         both gateway drains exit 0
#   drain_pdb       in every round (once a second) at least 5 gateways Ready
#                   and not deleting
#   drain_order     two evictions; the second after the first pod was Ready
#                   again, on the spare
#   drain_cap       no gateway above the cap in any sample
#   drain_reconnect clients lost their connections by Reconnect only
#   drain_slo       per eviction, 99% of the clients that lost a connection
#                   log in again within 30s of the loss
#   drain_backoff   fewer than 1% of the clients reach backoff
#   logic_drain     the drain exits 0; at least 2 Logic pods Ready and not
#                   deleting in every round; 6 pods seen (3 old, 3 new);
#                   at the end 3 Ready, all on the spare Logic node
#   uncordon        6 gateways Ready, the second on its own node, no node
#                   cordoned
#   pods, processes no pod restarted (10 Ready); Redis and loadgen ended well
set -uo pipefail

. "$(dirname "$0")/../tier2/lib.sh"
. "$(dirname "$0")/../stack.sh"
. "$(dirname "$0")/../loadgen.sh"
. "$(dirname "$0")/lib.sh"
t3_init drain
t2_require_host_setup
t2_mem_budget 16
t2_nofile 1048576
STACK_REDIS_SERVER=$PWD/.cache/redis/bin/redis-server
CLIENTS=${DRAIN_CLIENTS:-$(awk -v s="$T3_SCALE" 'BEGIN { printf "%d\n", 1000000 * s + 0.5 }')}
RATE=${DRAIN_RATE:-2000}
DRAIN_TIMEOUT=400 LOGIC_TIMEOUT=180 SETTLE=5
T3_LOGIC_SPARE=1
t2_not_covered "rolling restart (Plan 6d2) and node loss (scenario nodeloss)" \
  "HPA scaling (kind has no metrics-server; Logic stays at minReplicas)"
t2_field settings "{\"clients\": $CLIENTS, \"rate\": $RATE, \"logic_timeout_s\": $LOGIC_TIMEOUT, \"cap\": $T3_CAP}"
t2_report_extra() { t3_report_logs "$T2_OUT"/*.log "$T2_OUT"/*.err; }

# gateway_checks: from RCA and RCB (the drains' exits), AV (t3_available),
# STEPS (t3_steps), FIRST_ON (the first pod's node after), SPARE, SLOS
# (per mark), DIFF (loadgen before and after).
gateway_checks() {
  t2_check drained "$([ "$RCA" = 0 ] && [ "$RCB" = 0 ] && echo true || echo false)" "\"exits\": [$RCA, $RCB]"
  t2_check drain_pdb "$(lg_true - 'd["rounds"] >= 60 and d["min"] >= 5' <<<"$AV")" "\"gateways\": $AV"
  t2_check drain_order "$([ "$(lg_true - 'len(d["steps"]) == 2 and d["steps"][0]["ready_s"] is not None and d["steps"][1]["t_s"] >= d["steps"][0]["t_s"] + d["steps"][0]["ready_s"]' <<<"$STEPS")" = true ] &&
    [ "$FIRST_ON" = "$SPARE" ] && echo true || echo false)" \
    "\"steps\": $(lg_py - '[{k: s[k] for k in ("pod", "t_s", "drain_s", "ready_s", "lb_out_s")} for s in d["steps"]]' <<<"$STEPS"), \"first_on\": $(t2_json_str "$FIRST_ON")"
  t2_check drain_cap "$(lg_true - "max(d['max_open'].values()) <= $T3_CAP" <<<"$STEPS")" "\"max_open\": $(lg_py - 'd["max_open"]' <<<"$STEPS")"
  t2_check drain_reconnect "$(lg_true - "d['after']['lost'].get('reconnect', 0) > d['before']['lost'].get('reconnect', 0) and all(v == d['before']['lost'].get(k, 0) for k, v in d['after']['lost'].items() if k != 'reconnect')" <<<"$DIFF")" "\"loadgen\": $DIFF"
  t2_check drain_slo "$(lg_true - 'len(d) == 2 and all(s["lost"] > 0 and 0 <= s["lost_from_detection"]["p99_ms"] <= 30000 for s in d.values())' <<<"$SLOS")" "\"marks\": $SLOS"
  t2_check drain_backoff "$(lg_true - "d['after']['backoff_clients'] - d['before']['backoff_clients'] < 0.01 * $CLIENTS" <<<"$DIFF")" "\"loadgen\": $DIFF"
}

# logic_check: from RCL (the drain's exit), LOGIC_LOG, LA (t3_available),
# LEND (the Logic pods' "node ready" lines after), LSPARE (that node).
logic_check() {
  t2_check logic_drain "$([ "$RCL" = 0 ] &&
    [ "$(lg_true - 'd["rounds"] >= 5 and d["min"] >= 2 and d["uids"] == 6' <<<"$LA")" = true ] &&
    [ "$(grep -c "^$LSPARE true$" <<<"$LEND")" = 3 ] && [ "$(wc -l <<<"$LEND")" = 3 ] && echo true || echo false)" \
    "\"exit\": $RCL, \"logic\": $LA, \"after\": $(t2_json_str "$LEND"), \"drain_log\": $(t2_json_str "$(tail -n 4 <<<"$LOGIC_LOG")")"
}

t3_setup "$CLIENTS"
SPARE=$(t3_spare)
pa=gw-0 pb=gw-1
na=$(kubectl -n im get pod $pa -o jsonpath='{.spec.nodeName}') nb=$(kubectl -n im get pod $pb -o jsonpath='{.spec.nodeName}')
t2_on_exit 'lg_stop_all'
t2_on_exit 't3_sample_stop'
t3_population "$CLIENTS" "$RATE" t3dr

# The gateway drains: both at once; a round a second (pods, IPVS, the PDB)
# until both exit. The first deleting pod names the spare's CPUs; drain-2
# once its old uid is gone.
host=$T2_OUT/drain-host.txt met=$T2_OUT/drain-metrics.txt
before=$(lg_get /stats '{"lost": d["lost"], "backoff_clients": d["backoff_clients"]}')
t3_sample_start "$met" $((DRAIN_TIMEOUT + 300))
t3_sample_wait "$met" 30 || { t2_check drained false "\"error\": \"sampler not up\""; exit 1; }
lg_post "/mark?gateway=lb&mark=drain-1" >/dev/null || exit 1
kubectl drain "$na" --ignore-daemonsets --timeout=${DRAIN_TIMEOUT}s >"$T2_OUT/drain-a.log" 2>&1 &
da=$!
kubectl drain "$nb" --ignore-daemonsets --timeout=${DRAIN_TIMEOUT}s >"$T2_OUT/drain-b.log" 2>&1 &
db=$!
first="" marked=false t0=$SECONDS
while :; do
  r=$({ t3_host_sample "$T3_LOGIC_NODE"; kubectl -n im get pdb gateway -o jsonpath='PDB|{.status.currentHealthy}|{.status.disruptionsAllowed}{"\n"}'; } 2>>"$host.err")
  echo "$r" >>"$host"
  if [ -z "$first" ]; then
    first=$(grep -m 1 -E "^POD\|($pa|$pb)\|[^|]*\|[^|]*\|[^|]*\|.+$" <<<"$r" | cut -d'|' -f2,3)
    [ -n "$first" ] && { [ "${first%|*}" = "$pa" ] && n=$na || n=$nb; t3_spare_pin "$n" >>"$host.err" 2>&1; }
  fi
  if [ -n "$first" ] && [ "$marked" = false ] && grep -q '^POD|' <<<"$r" && ! grep -q "^POD|$first|" <<<"$r"; then
    lg_post "/mark?gateway=lb&mark=drain-2" >/dev/null && marked=true
  fi
  kill -0 "$da" 2>/dev/null || kill -0 "$db" 2>/dev/null || break
  [ $((SECONDS - t0)) -lt $((DRAIN_TIMEOUT + 10)) ] || break
  sleep 1
done
wait "$da"; RCA=$?
wait "$db"; RCB=$?
lg_wait "d[\"online\"] >= $CLIENTS" 180
sleep 3
t3_sample_stop
fpod=${first%|*}
if [ -z "$fpod" ]; then # no pod went deleting (a failing path, 6d3b review)
  fnode="" spod="" snode=""
elif [ "$fpod" = "$pa" ]; then
  fnode=$na spod=$pb snode=$nb
else
  fnode=$nb spod=$pa snode=$na
fi
FIRST_ON=$(kubectl -n im get pod "$fpod" -o jsonpath='{.spec.nodeName}' 2>/dev/null)
AV=$(t3_available "$host")
STEPS=$(t3_steps "$host" "$met" "$T3_LB" "$SETTLE")
STEPS=${STEPS:-null}
DIFF="{\"before\": $before, \"after\": $(lg_get /stats '{"lost": d["lost"], "backoff_clients": d["backoff_clients"]}')}"
SLOS="{$(for m in drain-1 drain-2; do printf '"%s": %s,' $m "$(lg_get "/slo?mark=$m&within=30s" '{k: d[k] for k in ("population", "lost", "back", "reassigned", "lost_from_detection")}')"; done | sed 's/,$//')}"
gateway_checks
t2_field drain_steps "$STEPS"

# The Logic node: its Logic pods only, a round a second while the drain
# runs; the replacements go to the spare Logic node.
lh=$T2_OUT/logic-host.txt
: >"$lh"
LSPARE=$(kubectl get nodes -l goim.io/logic-spare -o jsonpath='{.items[0].metadata.name}')
t3_logic_spare_untaint >>"$T2_OUT/drain-logic.err" 2>&1 ||
  { t2_check logic_drain false "\"error\": \"the spare Logic node not untainted, see drain-logic.err\""; exit 1; }
kubectl drain "$T3_LOGIC_NODE" --pod-selector=app=logic --timeout=${LOGIC_TIMEOUT}s >"$T2_OUT/drain-logic.log" 2>&1 &
dl=$!
logic_round() {
  { echo "T $(date +%s)"; kubectl -n im get pods -l app=logic -o jsonpath='{range .items[*]}POD|{.metadata.name}|{.metadata.uid}|{.status.podIP}|{.status.containerStatuses[0].ready}|{.metadata.deletionTimestamp}{"\n"}{end}'; } >>"$lh" 2>>"$lh.err"
}
while kill -0 "$dl" 2>/dev/null; do
  logic_round
  sleep 1
done
wait "$dl"; RCL=$?
# The drain exits once the last old pod is gone; its replacement may still
# be starting. Rounds go on until 3 Logic pods are Ready, at most 60s.
for _ in $(seq 60); do
  logic_round
  [ "$(awk '/^T /{n=0} /^POD\|/{split($0, f, "|"); n += f[5] == "true" && f[6] == ""} END {print n}' "$lh")" = 3 ] && break
  sleep 1
done
LOGIC_LOG=$(cat "$T2_OUT/drain-logic.log")
LA=$(t3_available "$lh")
LA=${LA:-null}
LEND=$(kubectl -n im get pods -l app=logic -o jsonpath='{range .items[*]}{.spec.nodeName} {.status.containerStatuses[0].ready}{"\n"}{end}')
logic_check

# Uncordon: the Logic node and the second pod's node, the second pod back
# there, then the first pod's node. With no first pod (a failing path, 6d3b
# review), all three at once and no wait; the check fails on its spod test.
if [ -z "$fpod" ]; then
  kubectl uncordon "$T3_LOGIC_NODE" "$na" "$nb" >"$T2_OUT/uncordon.log" 2>&1
else
  kubectl uncordon "$T3_LOGIC_NODE" "$snode" >"$T2_OUT/uncordon.log" 2>&1
  for _ in $(seq 120); do
    [ "$(kubectl -n im get pod "$spod" -o jsonpath='{.spec.nodeName} {.status.containerStatuses[0].ready}' 2>/dev/null)" = "$snode true" ] && break
    sleep 1
  done
  kubectl uncordon "$fnode" >>"$T2_OUT/uncordon.log" 2>&1
fi
gws=$(kubectl -n im get pods -l app=gateway -o jsonpath='{range .items[*]}{.metadata.name} {.spec.nodeName} {.status.containerStatuses[0].ready}{"\n"}{end}')
cordoned=$(kubectl get nodes --field-selector spec.unschedulable=true -o name)
t2_check uncordon "$([ "$(grep -c ' true$' <<<"$gws")" = 6 ] && grep -q "^$spod $snode true$" <<<"$gws" && [ -z "$cordoned" ] && echo true || echo false)" \
  "\"gateways\": $(t2_json_str "$gws"), \"cordoned\": $(t2_json_str "$cordoned")"

lg_stop_all
after=$(kubectl -n im get pods -o jsonpath='{range .items[*]}{.metadata.name} {.status.containerStatuses[0].ready} {.status.containerStatuses[0].restartCount}{"\n"}{end}')
t2_check pods "$(t2_bool [ "$(awk '$2 == "true" && $3 == 0' <<<"$after" | wc -l)" = 10 ])" "\"pods\": $(t2_json_str "$after")"
stack_down
problems=$(stack_health)
t2_check processes "$([ -z "$problems" ] && [ "${LG_STATUSES[main]:-1}" = 0 ] && echo true || echo false)" \
  "\"problems\": $(t2_json_str "$problems"), \"loadgen_exit\": $(t2_json_str "${LG_STATUSES[*]}")"
t2_finish
