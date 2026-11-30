#!/usr/bin/env bash
# Tier 3 TARGET=local: restart (Plan 6d2, #152), the spec's rolling restart
# of all 6 gateways at 1M x TIER3_SCALE SDK clients with the drain
# assertions (R4M-7, R2-O2, R3-O5, R5S-O4), and the fresh-gateway funnel on
# IPVS (#132). Three restarts of the StatefulSet on one population:
#   lc       IPVS lc. Started by adding -drain-window=FAST to the pod
#            template, so its old pods drain over the default 60s and its
#            new pods carry FAST: a pod drains with its own flags. Kicks
#            to each draining pod: light victims logged in at the start,
#            a group of them logged in again from a second instance.
#   lc_fast  IPVS lc. Started by removing the flag again: its old pods
#            drain over FAST (default 5s), ~25-30k Reconnects in seconds,
#            so the funnel onto the fresh pod can appear. The SLO, backoff
#            and balance are recorded, not gated (#152.2).
#   wlc      kube-proxy switched to wlc (its ConfigMap, its pods restarted,
#            /proc/net/ip_vs read back), then kubectl rollout restart:
#            old pods drain over 60s.
# Each restart is stepped with the StatefulSet's partition (6, then 5..0),
# so loadgen's mark comes before each pod's drain; the controller still
# deletes, recreates and waits for readiness. Samples once a second: each
# gateway's counters from the monitoring probe (by pod DNS name), the pods
# and the Logic node's IPVS table from the host.
#
# Usage (on the Tier 2 host, from the repo root), after the one-time
#   sudo scripts/tier2/host-setup.sh, with the desktop apps closed:
#   GOIM_TEST_TIER=3 make test-tier3 SCENARIO=restart TARGET=local
#   Results: tier3-results/restart-<timestamp>/ (result.json, the samples,
#   stack/ with logs and loadgen results), plus ONE file to send back:
#   tier3-results/restart-<timestamp>.report.txt
#   Exit code: 0 if every check passes, 1 if any check fails, 2 if the host is refused.
#   About 30 minutes (lc and wlc ~9 each, lc_fast ~3, setup and ramp ~5).
#
# Settings:
#   RESTART_CLIENTS      SDK clients (default 1M x TIER3_SCALE: 150,000)
#   RESTART_RATE         clients started per second (default 2000)
#   RESTART_FAST_WINDOW  lc_fast's drain window (default 5s)
#   RESTART_KICK_GROUP   victims per step (default 600: ~100 on the
#                        draining pod); 6 groups are logged in
#   RESTART_KICK_AT      seconds into a step that the group is kicked (default 5)
#   RESTART_LB_SETTLE    seconds after the deletion that the LB has to stop
#                        sending to the draining pod (default 5)
#
# Checks (lc; lc_fast and wlc have the same with their own prefix, unless noted):
#   cluster          IPVS lc on the client NodePort, 6 real servers
#   online           every SDK client logs in; the ramp field records the
#                    pre-handshake failures, each pod's rejects and handshakes,
#                    and the Logic node's conntrack counters (#152.3)
#   victims          the light victims log in
#   lc_rollout       6 steps, gw-5 down to gw-0, each new pod Ready; old pods
#                    drained over >= 55s (lc_fast: <= 40s)
#   lc_cap           no gateway above the cap in any sample
#   lc_lb            from SETTLE s after each deletion on, the draining pod
#                    rejects no new connection and IPVS gives it no weight
#                    (and it was read at least 3 times while draining)
#   lc_reconnect     SDK clients lost their connections by Reconnect only
#   lc_slo           (not lc_fast) per step, 99% of the clients that lost a
#                    connection log in again within 30s of the loss
#   lc_backoff       (not lc_fast) fewer than 1% of the clients reach backoff
#   lc_balance       (not lc_fast) the first five restarted pods end within
#                    10% of their mean (the last one comes up after every
#                    reconnect; its count is recorded)
#   lc_kicks         (lc only) each draining pod closed Kicked connections; in
#                    each kick window first Kick attempts happened, none failed
#                    or was dropped, and the kicker was fully online
#   wlc_switch       kube-proxy's ConfigMap and IPVS say wlc (6 live servers)
#   <phase>_all_back (field) every SDK client online again after the phase
#   pods, processes  no pod restarted; Redis and loadgen ended well
set -uo pipefail

. "$(dirname "$0")/../tier2/lib.sh"
. "$(dirname "$0")/../stack.sh"
. "$(dirname "$0")/../loadgen.sh"
. "$(dirname "$0")/lib.sh"
t3_init restart
t2_require_host_setup
t2_mem_budget 16
t2_nofile 1048576
STACK_REDIS_SERVER=$PWD/.cache/redis/bin/redis-server
CLIENTS=${RESTART_CLIENTS:-$(awk -v s="$T3_SCALE" 'BEGIN { printf "%d\n", 1000000 * s + 0.5 }')}
RATE=${RESTART_RATE:-2000}
FAST=${RESTART_FAST_WINDOW:-5s}
GROUP=${RESTART_KICK_GROUP:-600}
KICK_AT=${RESTART_KICK_AT:-5}
SETTLE=${RESTART_LB_SETTLE:-5}
STEP_TIMEOUT=150
t2_not_covered "node loss and disruption budgets (Plan 6d3)" \
  "HPA scaling (kind has no metrics-server; Logic stays at minReplicas)"
t2_field settings "{\"clients\": $CLIENTS, \"rate\": $RATE, \"fast_window\": $(t2_json_str "$FAST"), \"kick_group\": $GROUP, \"kick_at_s\": $KICK_AT, \"lb_settle_s\": $SETTLE, \"cap\": $T3_CAP}"

t2_report_extra() {
  local f
  [ -n "${T3_STOP_LOG:-}" ] && { t2_section "stopped: $T3_STOP_WHAT failed, $(basename "$T3_STOP_LOG") (last 30 lines)"; tail -n 30 "$T3_STOP_LOG"; }
  for f in "$T2_OUT"/{lc,lc_fast,wlc,wlc-switch}.log "$T2_OUT"/*-start.log "$T2_OUT"/*-host.txt.err "$T2_OUT"/*-metrics.txt.err "$STACK_DIR"/logs/*.log "$STACK_DIR"/logs/k8s/*.log; do
    [ -s "$f" ] || continue
    t2_section "$(basename "$f") (last 30 lines)"
    tail -n 30 "$f"
  done
  [ -f "$STACK_DIR/logs/k8s/events.txt" ] && { t2_section "events (last 40)"; tail -n 40 "$STACK_DIR/logs/k8s/events.txt"; }
}

t=$SECONDS
make redis-server >"$T2_OUT/redis-build.log" 2>&1 || t3_stop "make redis-server" "$T2_OUT/redis-build.log"
t3_build >"$T2_OUT/build.log" 2>&1 || t3_stop "build" "$T2_OUT/build.log"
t2_duration build $((SECONDS - t))
t=$SECONDS
t3_cluster_up >"$T2_OUT/cluster.log" 2>&1 || t3_stop "kind cluster" "$T2_OUT/cluster.log"
t2_duration cluster $((SECONDS - t))
t=$SECONDS
t3_redis_up >"$T2_OUT/redis.log" 2>&1 || t3_stop "Redis Cluster" "$T2_OUT/redis.log"
t3_deploy >"$T2_OUT/deploy.log" 2>&1 || t3_stop "deploy" "$T2_OUT/deploy.log"
t2_duration deploy $((SECONDS - t))
t3_probes >"$T2_OUT/probes.log" 2>&1 || t3_stop "probe pods" "$T2_OUT/probes.log"
t3_sources $(((CLIENTS + 4999) / 5000)) >"$T2_OUT/sources.log" 2>&1 || t3_stop "goim-srcaddr" "$T2_OUT/sources.log"
logic_node=$(kubectl get nodes -l goim.io/role=logic -o jsonpath='{.items[0].metadata.name}')
read -ra logic_ips <<<"$(kubectl -n im get pods -l app=logic -o jsonpath='{.items[*].status.podIP}')"
[ "${#logic_ips[@]}" = 3 ] || t3_stop "Logic pods: ${#logic_ips[@]}, want 3" "$T2_OUT/deploy.log"
docker exec "$logic_node" cat /proc/net/ip_vs >"$T2_OUT/ip_vs-start.txt" 2>&1
v=$(t3_ipvs "$T2_OUT/ip_vs-start.txt" "$T3_LB")
cl=$(lg_true - 'd is not None and d["scheduler"] == "lc" and d["servers"] == 6' <<<"$v")
t2_check cluster "$cl" "\"service\": $v"
[ "$cl" = true ] || exit 1

# pods_json: each gateway's connections, rejects and handshakes (t3_counters).
pods_json() {
  local k o=""
  for k in 0 1 2 3 4 5; do o+="\"gw-$k\": $(t3_metrics "gw-$k.gateway.im.svc.cluster.local" | t3_counters), "; done
  echo "{${o%, }}"
}
conntrack() { docker exec "$logic_node" sh -c 'conntrack -S && echo "entries=$(conntrack -C)"' >"$T2_OUT/conntrack-$1.txt" 2>&1; t3_conntrack "$T2_OUT/conntrack-$1.txt"; }

# The population, then the victims.
t2_on_exit 'lg_stop_all'
t2_on_exit 't3_sample_stop'
ct=$(conntrack ramp-before)
lg_start main -mode sdk -clients "$CLIENTS" -rate "$RATE" -uid-prefix t3rr -source-cidr "$T3_SOURCE_CIDR"
lg_wait_online "$CLIENTS" $((CLIENTS / RATE + 180)); rc=$?
t2_check online "$(t2_bool [ "$rc" = 0 ])" "\"stats\": $(lg_get /stats '{k: d[k] for k in ("online", "logins", "failed", "lost", "backoff_clients", "login_latency")}')"
t2_field ramp "{\"pods\": $(pods_json), \"conntrack\": {\"before\": $ct, \"after\": $(conntrack ramp-after)}}"
[ "$rc" = 0 ] || exit 1
lg_in kv lg_start victims -mode light -clients $((6 * GROUP)) -rate 1000 -uid-prefix t3kick -source-cidr "$T3_SOURCE_CIDR"
lg_in kv lg_wait_online $((6 * GROUP)) 60; rc=$?
t2_check victims "$(t2_bool [ "$rc" = 0 ])" "\"stats\": $(lg_in kv lg_get /stats '{"online": d["online"], "failed": d["failed"]}')"

# phase NAME KICK CMD...: a restart started by CMD (with the partition at
# 6, so no pod changes yet), then stepped gw-5..gw-0. Each step: a mark,
# the partition, then a round a second (t3_host_sample) until the pod's
# new uid is Ready; with KICK=1, the step's victims are logged in again
# KICK_AT s in, and Logic's Kick counts read 15s later. Then the clients'
# return, and the analysis: P_STEPS (t3_steps), P_DIFF (loadgen before
# and after), P_SLOS (each step's mark), P_KICKS, P_OK (every step done).
phase() {
  local name=$1 kick=$2 host=$T2_OUT/$1-host.txt met=$T2_OUT/$1-metrics.txt k old r t0 kt k0 kicks=() slos=() before ct0
  shift 2
  before=$(lg_get /stats '{"lost": d["lost"], "backoff_clients": d["backoff_clients"]}')
  ct0=$(conntrack "$name-before")
  t3_sample_start "$met" $((6 * STEP_TIMEOUT + 300))
  t3_sample_wait "$met" 30 || { echo "phase $name: sampler not up" >&2; return 1; }
  P_OK=false
  t3_partition 6 && "$@" >"$T2_OUT/$name-start.log" 2>&1 || return 1
  for k in 5 4 3 2 1 0; do
    old=$(kubectl -n im get pod "gw-$k" -o jsonpath='{.metadata.uid}')
    lg_post "/mark?gateway=lb&mark=$name-gw-$k" >/dev/null || return 1
    t3_partition "$k" || return 1
    t0=$SECONDS kt=""
    while :; do
      r=$(t3_host_sample "$logic_node" 2>>"$host.err")
      echo "$r" >>"$host"
      if [ "$kick" = 1 ] && [ -z "$kt" ] && [ $((SECONDS - t0)) -ge "$KICK_AT" ]; then
        k0=$(t3_logic_kicks "${logic_ips[@]}") kt=$SECONDS
        lg_in kick lg_start "kick-$k" -mode light -clients "$GROUP" -rate "$GROUP" -uid-prefix t3kick \
          -uid-offset $(((5 - k) * GROUP)) -source-cidr "$T3_SOURCE_CIDR"
      fi
      if [ -n "$kt" ] && [ "$kt" != done ] && [ $((SECONDS - kt)) -ge 15 ]; then
        kicks+=("{\"pod\": \"gw-$k\", \"before\": $k0, \"after\": $(t3_logic_kicks "${logic_ips[@]}"), \"kicker\": $(lg_in kick lg_get /stats '{"online": d["online"], "failed": d["failed"]}')}")
        kt=done
        lg_in kick lg_stop
      fi
      grep -q "^POD|gw-$k|" <<<"$r" && ! grep -q "^POD|gw-$k|$old|" <<<"$r" && grep -q "^POD|gw-$k|[^|]*|[^|]*|true|$" <<<"$r" &&
        { [ "$kick" = 0 ] || [ "$kt" = done ]; } && break
      [ $((SECONDS - t0)) -lt "$STEP_TIMEOUT" ] || { echo "phase $name: gw-$k not back in ${STEP_TIMEOUT}s" >&2; return 1; }
      sleep 1
    done
  done
  P_OK=true
  P_BACK=$(t2_bool lg_wait "d[\"online\"] >= $CLIENTS" 180)
  sleep 3
  t3_sample_stop
  P_STEPS=$(t3_steps "$host" "$met" "$T3_LB" "$SETTLE")
  P_STEPS=${P_STEPS:-null}
  P_DIFF="{\"before\": $before, \"after\": $(lg_get /stats '{"lost": d["lost"], "backoff_clients": d["backoff_clients"]}')}"
  P_KICKS="[$(t2_join "${kicks[@]}")]"
  # Each step's SLO, once every client had time to come back.
  for k in 5 4 3 2 1 0; do
    slos+=("\"gw-$k\": $(lg_get "/slo?mark=$name-gw-$k&within=30s" '{k: d[k] for k in ("population", "lost", "back", "reassigned", "lost_from_detection")}')")
  done
  P_SLOS="{$(t2_join "${slos[@]}")}"
  t2_field "${name}_conntrack" "{\"before\": $ct0, \"after\": $(conntrack "$name-after")}"
}

# record NAME DRAIN GATED: the phase's checks; DRAIN the drain_s bound
# (">= 55" or "<= 40"); GATED=0 records the SLO, backoff and balance only.
record() {
  local name=$1 drain=$2 gated=$3 slo backoff balance
  t2_check "${name}_rollout" "$($P_OK && lg_true - "[s['pod'] for s in d['steps']] == ['gw-5', 'gw-4', 'gw-3', 'gw-2', 'gw-1', 'gw-0'] and all(s['ready_s'] is not None and s['drain_s'] $drain for s in d['steps'])" <<<"$P_STEPS" || echo false)" \
    "\"steps\": $(lg_py - '[{k: s[k] for k in ("pod", "t_s", "drain_s", "ready_s", "lb_out_s")} for s in d["steps"]]' <<<"$P_STEPS")"
  t2_check "${name}_cap" "$(lg_true - "max(d['max_open'].values()) <= $T3_CAP" <<<"$P_STEPS")" \
    "\"max_open\": $(lg_py - 'd["max_open"]' <<<"$P_STEPS"), \"at_capacity\": $(lg_py - 'sum(r.get("at_capacity", 0) for s in d["steps"] for r in s["refused"].values())' <<<"$P_STEPS")"
  t2_check "${name}_lb" "$(lg_true - "len(d['steps']) == 6 and all(s['drain_samples'] >= 3 and s['late_rejects'] == 0 and s['late_ipvs'] == 0 and s['lb_out_s'] is not None for s in d['steps'])" <<<"$P_STEPS")" \
    "\"late\": $(lg_py - '[[s["pod"], s["drain_samples"], s["late_rejects"], s["late_ipvs"]] for s in d["steps"]]' <<<"$P_STEPS")"
  t2_check "${name}_reconnect" "$(lg_true - "d['after']['lost'].get('reconnect', 0) > d['before']['lost'].get('reconnect', 0) and all(v == d['before']['lost'].get(k, 0) for k, v in d['after']['lost'].items() if k != 'reconnect')" <<<"$P_DIFF")" \
    "\"loadgen\": $P_DIFF, \"drain_closes\": $(lg_py - '[s["drain_closes"] for s in d["steps"]]' <<<"$P_STEPS")"
  slo=$(lg_true - 'len(d) == 6 and all(s["lost"] > 0 and 0 <= s["lost_from_detection"]["p99_ms"] <= 30000 for s in d.values())' <<<"$P_SLOS")
  backoff=$(lg_true - "d['after']['backoff_clients'] - d['before']['backoff_clients'] < 0.01 * $CLIENTS" <<<"$P_DIFF")
  balance=$(t3_balance $(lg_py - '" ".join("%s=%s" % (s["pod"], d["end_counts"][s["pod"]]) for s in d["steps"][:5])' <<<"$P_STEPS" | tr -d '"'))
  if [ "$gated" = 1 ]; then
    t2_check "${name}_slo" "$slo" "\"steps\": $P_SLOS"
    t2_check "${name}_backoff" "$backoff" "\"loadgen\": $P_DIFF"
    t2_check "${name}_balance" "$(lg_true - 'd is not None and d["ok"]' <<<"$balance")" "\"restarted_first_five\": $balance, \"end_counts\": $(lg_py - 'd["end_counts"]' <<<"$P_STEPS")"
  else
    t2_field "${name}_record" "{\"slo_ok\": $slo, \"slo\": $P_SLOS, \"backoff_ok\": $backoff, \"balance\": $balance, \"end_counts\": $(lg_py - 'd["end_counts"]' <<<"$P_STEPS")}"
  fi
  t2_field "${name}_steps" "$P_STEPS"
  t2_field "${name}_all_back" "$P_BACK"
}

stop_phase() { t2_check "${1}_rollout" false "\"error\": $(t2_json_str "$(tail -qn 5 "$T2_OUT/$1.log" "$T2_OUT/$1-start.log" 2>/dev/null)")"; exit 1; }

phase lc 1 kubectl -n im patch statefulset gw --type=json -p "$(t3_drain_patch add "$FAST")" 2>"$T2_OUT/lc.log" || stop_phase lc
record lc ">= 55" 1
logic_ok=$(lg_true - "len(d) == 6 and all(k['after']['first'] - k['before']['first'] > 0 and k['after']['first'] - k['before']['first'] == k['after']['ok'] - k['before']['ok'] and k['after']['dropped'] == k['before']['dropped'] and (k['kicker'] or {}).get('online') == $GROUP for k in d)" <<<"$P_KICKS")
closed_ok=$(lg_true - 'all((s["kicks_closed"] or 0) > 0 for s in d["steps"])' <<<"$P_STEPS")
t2_check lc_kicks "$([ "$logic_ok" = true ] && [ "$closed_ok" = true ] && echo true || echo false)" \
  "\"kicks_closed\": $(lg_py - '[s["kicks_closed"] for s in d["steps"]]' <<<"$P_STEPS"), \"logic\": $P_KICKS, \"victims_lost\": $(lg_in kv lg_get /stats 'd["lost"]')"
lg_in kv lg_stop

phase lc_fast 0 kubectl -n im patch statefulset gw --type=json -p "$(t3_drain_patch remove "$FAST")" 2>"$T2_OUT/lc_fast.log" || stop_phase lc_fast
record lc_fast "<= 40" 0

v=$(t3_scheduler wlc "$logic_node" 2>"$T2_OUT/wlc-switch.log")
sched=$(awk '/^  scheduler:/ { print $2 }' <<<"$(kubectl -n kube-system get configmap kube-proxy -o jsonpath='{.data.config\.conf}')")
sw=$([ "$sched" = wlc ] && [ "$(lg_true - 'd is not None and d["scheduler"] == "wlc" and d["live"] == 6' <<<"$v")" = true ] && echo true || echo false)
t2_check wlc_switch "$sw" "\"configmap\": $(t2_json_str "$sched"), \"service\": ${v:-null}"
[ "$sw" = true ] || exit 1
phase wlc 0 kubectl -n im rollout restart statefulset/gw 2>"$T2_OUT/wlc.log" || stop_phase wlc
record wlc ">= 55" 1

lg_stop_all
after=$(kubectl -n im get pods -o jsonpath='{range .items[*]}{.metadata.name} {.status.containerStatuses[0].ready} {.status.containerStatuses[0].restartCount}{"\n"}{end}')
t2_check pods "$(t2_bool [ "$(awk '$2 == "true" && $3 == 0' <<<"$after" | wc -l)" = 10 ])" "\"pods\": $(t2_json_str "$after")"
stack_down
problems=$(stack_health)
t2_check processes "$([ -z "$problems" ] && [ "${LG_STATUSES[main]:-1}" = 0 ] && echo true || echo false)" \
  "\"problems\": $(t2_json_str "$problems"), \"loadgen_exit\": $(t2_json_str "${LG_STATUSES[*]}")"
t2_finish
