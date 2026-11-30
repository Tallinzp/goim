#!/usr/bin/env bash
# Tier 3 TARGET=local: nodeloss (Plan 6d3b, #154, #156), the spec's node
# loss (R5S-O3, R5S-O2) under 1M x TIER3_SCALE SDK clients, on the kind
# cluster with the spare node (untainted at the start). gw-0's node is
# frozen with docker pause: kubelet and gateway stop; the node's kernel
# still completes TCP handshakes and ACKs data, but nothing answers. The
# spare is pinned to the frozen node's CPUs at once.
#   Kubernetes: Ready turns Unknown ~50s later (node-monitor-grace-period),
#     and IPVS stops sending to the pod; nodeguard taints the node
#     out-of-service after its 2m threshold; the pod is deleted, force-deleted
#     (PodGC, 20s rounds), and gw-0 is created again on the spare.
#   Clients: each detects the loss at its next Ping by the Pong timeout (the
#     gateway's 150s heartbeat + 10s). The pause comes right after the ramp,
#     before the first Ping, so no client detects it before IPVS drops the
#     pod (Plan 6d3b choice 1).
#   Kicks: 2s after the pause a kicker logs in the light victims again from
#     new devices; Logic kicks their old sessions, ~1/6 of them on the frozen
#     pod, where each attempt times out after 1s.
#   Recovery: docker unpause; the node is Ready again, nodeguard removes the
#     taint, the kubelet ends the stale gw-0 (it wakes with its old epoch).
#
# Usage (on the Tier 2 host, from the repo root), after the one-time
#   sudo scripts/tier2/host-setup.sh, with the desktop apps closed:
#   GOIM_TEST_TIER=3 make test-tier3 SCENARIO=nodeloss TARGET=local
#   Results: tier3-results/nodeloss-<timestamp>/, plus ONE file to send back:
#   tier3-results/nodeloss-<timestamp>.report.txt
#   Exit code: 0 if every check passes, 1 if any check fails, 2 if the host is refused.
#   About 15 minutes (setup ~6, ramp ~2, loss ~4, recovery ~2).
#
# Settings: NODELOSS_CLIENTS (default 1M x TIER3_SCALE), NODELOSS_RATE
#   (2000/s), NODELOSS_VICTIMS (light victims, 6000), NODELOSS_POD (gw-0),
#   NODELOSS_WORKERS_PER_TARGET (64, the Kicker's workers a target),
#   NODELOSS_GOROUTINE_SLACK (100, goroutines beyond them).
#
# Checks: cluster, online, victims;
#   nodeloss_chain     Ready Unknown seen; the taint not before the 120s
#                      threshold after it; the old pod gone and the new gw-0
#                      Ready on the spare within 120s + 60s of it
#   nodeloss_detection every client's loss by Pong timeout only, within one
#                      heartbeat + 15s of the pause
#   nodeloss_slo       99% of the lost clients back within 30s of detection
#   nodeloss_backoff   fewer than 1% of the clients reach backoff
#   nodeloss_login_p99 the survivors' Login p99 after the pause at most 2x
#                      their p99 before it (R5S-O2, as Tier 2's b2)
#   nodeloss_goroutines each Logic pod grows at most 64 goroutines per Kick
#                      target it has, plus 100 (the Kicker's workers, up to
#                      64 a target; the kicker's victims sit on all 6 gateways)
#   nodeloss_kicks     first Kick attempts timed out, none refused; the
#                      kicker fully online
#   recovery           Ready again; the taint gone within 30s of it; no
#                      gateway container left running on the node within 120s
#   pods, processes    no pod restarted (10 Ready); Redis and loadgen ended well
set -uo pipefail

. "$(dirname "$0")/../tier2/lib.sh"
. "$(dirname "$0")/../stack.sh"
. "$(dirname "$0")/../loadgen.sh"
. "$(dirname "$0")/lib.sh"
t3_init nodeloss
t2_require_host_setup
t2_mem_budget 16
t2_nofile 1048576
STACK_REDIS_SERVER=$PWD/.cache/redis/bin/redis-server
CLIENTS=${NODELOSS_CLIENTS:-$(awk -v s="$T3_SCALE" 'BEGIN { printf "%d\n", 1000000 * s + 0.5 }')}
RATE=${NODELOSS_RATE:-2000}
VICTIMS=${NODELOSS_VICTIMS:-6000}
POD=${NODELOSS_POD:-gw-0}
WPT=${NODELOSS_WORKERS_PER_TARGET:-64} SLACK=${NODELOSS_GOROUTINE_SLACK:-100}
HB=150 THRESHOLD=120 MARGIN=60 LOSS_TIMEOUT=420 RECOVERY_TIMEOUT=180
t2_not_covered "rolling restart (Plan 6d2) and drain (scenario drain)" "a cloud LB's health checks on a frozen target" \
  "HPA scaling (kind has no metrics-server; Logic stays at minReplicas)"
t2_field settings "{\"clients\": $CLIENTS, \"rate\": $RATE, \"victims\": $VICTIMS, \"pod\": \"$POD\", \"heartbeat_s\": $HB, \"threshold_s\": $THRESHOLD, \"margin_s\": $MARGIN}"
t2_report_extra() { t3_report_logs "$T2_OUT"/*.log "$T2_OUT"/*.err; }

# loss_checks: the loss's checks from CHAIN (t3_nodeloss), ON (the new
# pod's node), SPARE, SLO, LOST (losses by reason since the pause), DIFF
# (loadgen before and after), H0 and H1 (the survivors' Login buckets),
# GR (t3_goroutines), TG (t3_kick_targets at 20s, before targets retire;
# read again while a pod is unanswered, up to 40s, keeping each answer), K0 and K1
# (t3_logic_kicks), KICKER (its online and failed).
loss_checks() {
  local p99_ramp p99_storm
  t2_check nodeloss_chain "$([ "$(lg_true - "d['unknown_s'] is not None and d['taint_s'] is not None and d['taint_s'] >= $THRESHOLD and d['gone_s'] is not None and d['ready_s'] is not None and d['ready_s'] <= $THRESHOLD + $MARGIN" <<<"$CHAIN")" = true ] &&
    [ "$ON" = "$SPARE" ] && echo true || echo false)" "\"chain\": $CHAIN, \"on\": $(t2_json_str "$ON"), \"spare\": $(t2_json_str "$SPARE")"
  t2_check nodeloss_detection "$(lg_true - "d['s']['lost'] > 0 and 0 <= d['s']['detection']['max_ms'] <= ($HB + 15) * 1000 and d['l'].get('pong-timeout', 0) >= d['s']['lost'] and all(v == 0 for k, v in d['l'].items() if k != 'pong-timeout')" <<<"{\"s\": $SLO, \"l\": $LOST}")" \
    "\"max_s\": $((HB + 15)), \"first_ping_s\": $FIRST_PING, \"lb_out_s\": $(lg_py - 'd["lb_out_s"]' <<<"$CHAIN"), \"detection\": $(lg_py - 'd["detection"]' <<<"$SLO"), \"lost_since_pause\": $LOST"
  t2_check nodeloss_slo "$(lg_true - 'd["lost"] > 0 and 0 <= d["lost_from_detection"]["p99_ms"] <= 30000' <<<"$SLO")" "\"slo\": $SLO"
  t2_check nodeloss_backoff "$(lg_true - "d['after']['backoff_clients'] - d['before']['backoff_clients'] < 0.01 * $CLIENTS" <<<"$DIFF")" "\"loadgen\": $DIFF"
  p99_ramp=$(stack_hist_quantile '{}' "$H0" 0.99) p99_storm=$(stack_hist_quantile "$H0" "$H1" 0.99)
  t2_check nodeloss_login_p99 "$(lg_true - 'd["r"] is not None and d["s"] is not None and d["s"] <= 2 * d["r"]' <<<"{\"r\": $p99_ramp, \"s\": $p99_storm}")" \
    "\"ramp_p99_ms\": $p99_ramp, \"storm_p99_ms\": $p99_storm, \"buckets\": {\"before\": $H0, \"after\": $H1}"
  t2_check nodeloss_goroutines "$(lg_true - "d['g']['samples'] > 0 and d['g']['growth_by'] and all(d['t'].get(k) is not None and v <= $WPT * d['t'][k] + $SLACK for k, v in d['g']['growth_by'].items())" <<<"{\"g\": $GR, \"t\": ${TG:-null}}")" \
    "\"workers_per_target\": $WPT, \"slack\": $SLACK, \"pods\": $(lg_py - "{k: {'growth': v, 'targets': d['t'].get(k), 'limit': None if d['t'].get(k) is None else $WPT * d['t'][k] + $SLACK} for k, v in d['g']['growth_by'].items()}" <<<"{\"g\": $GR, \"t\": ${TG:-null}}"), \"logic\": $GR"
  t2_check nodeloss_kicks "$([ "$(lg_true - 'd["a"] is not None and d["b"] is not None and d["b"]["timeout"] > d["a"]["timeout"] and d["b"]["refused"] == d["a"]["refused"]' <<<"{\"a\": $K0, \"b\": $K1}")" = true ] &&
    [ "$(lg_py - 'd["online"]' <<<"${KICKER:-null}")" = "$VICTIMS" ] && echo true || echo false)" "\"logic\": {\"before\": $K0, \"at_60s\": $K1}, \"kicker\": ${KICKER:-null}"
}

# recovery_check: from REC (t3_nodeloss with the unpause), UNPAUSED (docker
# unpause succeeded), DS0 and DS1 (the node's kube-system pods before the
# pause and after the recovery).
recovery_check() {
  t2_check recovery "$([ "$UNPAUSED" = true ] && [ "$(lg_true - 'd["back_s"] is not None and d["untaint_s"] is not None and d["untaint_s"] <= 30 and d["stale_gone_s"] is not None and d["stale_gone_s"] <= 120' <<<"$REC")" = true ] && echo true || echo false)" \
    "\"unpaused\": $UNPAUSED, \"times\": $REC, \"daemonsets\": {\"before\": $(t2_json_str "$DS0"), \"after\": $(t2_json_str "$DS1")}"
}

t3_setup "$CLIENTS"
node=$(kubectl -n im get pod "$POD" -o jsonpath='{.spec.nodeName}') SPARE=$(t3_spare)
survivors=()
for k in 0 1 2 3 4 5; do [ "gw-$k" = "$POD" ] || survivors+=("gw-$k"); done
ds() { kubectl -n kube-system get pods --field-selector "spec.nodeName=$node" -o jsonpath='{range .items[*]}{.metadata.name} {.metadata.uid} {.status.containerStatuses[0].restartCount}{"\n"}{end}'; }
DS0=$(ds)
t2_on_exit 'lg_stop_all'
t2_on_exit 'docker unpause "$node"' # before the cluster's teardown

t3_population "$CLIENTS" "$RATE" t3nl
lg_in kv lg_start victims -mode light -clients "$VICTIMS" -rate 1000 -uid-prefix t3kick -source-cidr "$T3_SOURCE_CIDR"
lg_in kv lg_wait_online "$VICTIMS" 60; rc=$?
t2_check victims "$(t2_bool [ "$rc" = 0 ])" "\"stats\": $(lg_in kv lg_get /stats '{"online": d["online"], "failed": d["failed"]}')"
[ "$rc" = 0 ] || exit 1

# The loss: the mark, the pause, the spare pinned; Logic's goroutines each
# second; the kicker 2s in; a host round a second until the new pod is
# Ready on the spare and every client is back.
H0=$(t3_login_buckets "${survivors[@]}")
K0=$(t3_logic_kicks "${T3_LOGIC_IPS[@]}")
before=$(lg_get /stats '{"lost": d["lost"], "backoff_clients": d["backoff_clients"]}')
lg_post "/mark?gateway=lb&mark=nodeloss" >/dev/null || exit 1
pause=$(date +%s)
docker pause "$node" >"$T2_OUT/pause.log" 2>&1 || { t2_check nodeloss_chain false "\"error\": \"docker pause $node failed\""; exit 1; }
t3_spare_pin "$node" >>"$T2_OUT/pause.log" 2>&1
FIRST_PING=$((T3_RAMP_T0 + HB - pause))
(while :; do
  for ip in "${T3_LOGIC_IPS[@]}"; do echo "$ip $(stack_metric_in "$(t3_metrics "$ip")" go_goroutines)"; done
  sleep 1
done) >"$T2_OUT/goroutines.txt" 2>/dev/null &
gpid=$!
t2_on_exit "kill $gpid"
sleep 2
lg_in kick lg_start kick -mode light -clients "$VICTIMS" -rate 1000 -uid-prefix t3kick -source-cidr "$T3_SOURCE_CIDR"
host=$T2_OUT/nodeloss-host.txt K1=null TG=null
while :; do
  { t3_host_sample "$T3_LOGIC_NODE"; t3_node_line "$node"; } >>"$host" 2>>"$host.err"
  s=$(($(date +%s) - pause))
  [ "$s" -ge 20 ] && { [ "$TG" = null ] || { [ "$s" -le 40 ] && [ "$(lg_true - 'None in d.values()' <<<"$TG")" = true ]; }; } && TG=$(t3_kick_targets_merge "$TG" "$(t3_kick_targets "${T3_LOGIC_IPS[@]}")")
  [ "$K1" = null ] && [ "$s" -ge 60 ] && K1=$(t3_logic_kicks "${T3_LOGIC_IPS[@]}")
  [ "$K1" != null ] && [ "$(kubectl -n im get pod "$POD" -o jsonpath='{.spec.nodeName} {.status.containerStatuses[0].ready}' 2>/dev/null)" = "$SPARE true" ] &&
    [ "$(lg_get /stats "d['online'] >= $CLIENTS")" = true ] && break
  [ "$s" -lt "$LOSS_TIMEOUT" ] || break
  sleep 1
done
# The loop ends on a kubectl read made after its round: one more round, so
# the rounds show what ended it (the new pod Ready).
{ t3_host_sample "$T3_LOGIC_NODE"; t3_node_line "$node"; } >>"$host" 2>>"$host.err"
kill "$gpid" 2>/dev/null
GR=$(t3_goroutines "$T2_OUT/goroutines.txt")
H1=$(t3_login_buckets "${survivors[@]}")
DIFF="{\"before\": $before, \"after\": $(lg_get /stats '{"lost": d["lost"], "backoff_clients": d["backoff_clients"]}')}"
LOST=$(lg_py - '{k: v - d["before"]["lost"].get(k, 0) for k, v in d["after"]["lost"].items()}' <<<"$DIFF")
SLO=$(lg_get "/slo?mark=nodeloss&within=30s" '{k: d[k] for k in ("population", "lost", "back", "reassigned", "detection", "lost_from_detection")}')
CHAIN=$(t3_nodeloss "$host" "$POD" "$T3_LB" "$pause")
ON=$(kubectl -n im get pod "$POD" -o jsonpath='{.spec.nodeName}')
KICKER=$(lg_in kick lg_get /stats '{"online": d["online"], "failed": d["failed"]}')
loss_checks
t2_field nodeloss "{\"node\": \"$node\", \"pause\": $pause, \"survivors_end\": $(for p in "${survivors[@]}" "$POD"; do printf '"%s": %s\n' "$p" "$(stack_metric_in "$(t3_metrics "$p.gateway.im.svc.cluster.local")" goim_gateway_connections 'state="online"')"; done | paste -sd, - | sed 's/^/{/; s/$/}/'), \"nodeguard\": $(t3_nodeguard)}"

# The recovery: unpause; a round a second (the node, the gateway containers
# still running on it, the stale gateway's log while it is there).
unpause=$(date +%s)
docker unpause "$node" >>"$T2_OUT/pause.log" 2>&1 && UNPAUSED=true || UNPAUSED=false
while :; do
  echo "T $(date +%s)" >>"$host"
  t3_node_line "$node" >>"$host" 2>>"$host.err"
  c=$(docker exec "$node" crictl ps -q --name gateway 2>>"$host.err") && echo "STALE|$(grep -c . <<<"$c")" >>"$host"
  docker exec "$node" sh -c 'for c in $(crictl ps -a -q --name gateway); do crictl logs --tail 40 "$c" 2>&1; done' >"$T2_OUT/stale.tmp" 2>&1 &&
    [ -s "$T2_OUT/stale.tmp" ] && mv "$T2_OUT/stale.tmp" "$T2_OUT/stale-gateway.log"
  REC=$(t3_nodeloss "$host" "$POD" "$T3_LB" "$pause" "$unpause")
  [ "$(lg_true - 'None not in (d["back_s"], d["untaint_s"], d["stale_gone_s"])' <<<"$REC")" = true ] && break
  [ $(($(date +%s) - unpause)) -lt "$RECOVERY_TIMEOUT" ] || break
  sleep 1
done
DS1=$(ds)
recovery_check
t2_field cpusets "$(t2_json_str "$(for n in "$node" "$SPARE"; do echo "$n=$(docker inspect -f '{{.HostConfig.CpusetCpus}}' "$n")"; done | paste -sd' ' -)")"

lg_stop_all
after=$(kubectl -n im get pods -o jsonpath='{range .items[*]}{.metadata.name} {.status.containerStatuses[0].ready} {.status.containerStatuses[0].restartCount}{"\n"}{end}')
t2_check pods "$(t2_bool [ "$(awk '$2 == "true" && $3 == 0' <<<"$after" | wc -l)" = 10 ])" "\"pods\": $(t2_json_str "$after")"
stack_down
problems=$(stack_health)
t2_check processes "$([ -z "$problems" ] && [ "${LG_STATUSES[main]:-1}" = 0 ] && echo true || echo false)" \
  "\"problems\": $(t2_json_str "$problems"), \"loadgen_exit\": $(t2_json_str "${LG_STATUSES[*]}")"
t2_finish
