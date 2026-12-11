#!/usr/bin/env bash
# Tier 2: the messaging stack on the Tier 2 host (messaging core plan 6a),
# before any load: Redis Cluster, the sharded MongoDB (2 shards and a config
# server set of 3 members each, one mongos), msg, Logic and 2 gateways come
# up pinned, msgprobe sends one inline and one pulled message, the run is
# recorded over a 30s idle window, and the memory of every process is kept
# as the baseline for the later budgets.
#
# Usage (on the Tier 2 host, from the repo root), after the one-time
#   sudo scripts/tier2/host-setup.sh and `make redis-server mongod`:
#   GOIM_TEST_TIER=2 make test-tier2 SCENARIO=msgstack
#   Results: tier2-results/msgstack-<timestamp>/ (result.json, stack/ with
#   logs and artifacts), plus ONE file to send back:
#   tier2-results/msgstack-<timestamp>.report.txt
#   Exit code: 0 if every check passes, 1 if any check fails, 2 if the host is refused.
#   Settings: MSGSTACK_CPUS_GATEWAY, MSGSTACK_CPUS_LOGIC, MSGSTACK_CPUS_MSG
#   (CPU sets), MSGSTACK_CACHE_GB (each mongod's WiredTiger cache, default 0.5).
#
# Checks:
#   1. stack:        stack_up returns 0
#   2. pinning:      gw-* on T2_CPUS_GATEWAY; msg, mongos and mongo-* on
#                    T2_CPUS_MSG; the rest on T2_CPUS_LOGIC
#   3. mongo_layout: 2 shards of 3 members, msgs and uconv keyed as the spec
#                    says, each with a chunk on each shard
#   4. probe:        msgprobe (unpinned) exits 0 with "ok": true
#   5. artifacts:    after a 30s idle window, metrics of logic, gw-0, gw-1 and
#                    msg, mongo.json with 2 shards, redis_version in each redis-N.info
#   6. no_swap_in:   no page swapped in during the idle window
#   7. processes:    no process died, panicked or stopped uncleanly
#                    (stack_health after stack_down); the stop time is in the check
# Field usage: CPU and memory of every process over the idle window.
set -uo pipefail

: "${T2_CPUS_GATEWAY:=${MSGSTACK_CPUS_GATEWAY:-6-9,18-21}}"
: "${T2_CPUS_LOGIC:=${MSGSTACK_CPUS_LOGIC:-11,23}}"
: "${T2_CPUS_MSG:=${MSGSTACK_CPUS_MSG:-10,22}}"
export T2_CPUS_GATEWAY T2_CPUS_LOGIC T2_CPUS_MSG

. "$(dirname "$0")/lib.sh"
. "$(dirname "$0")/../stack.sh"
t2_init msgstack
t2_need curl taskset python3
t2_require_host_setup
t2_mem_budget 6
t2_nofile 65536

export STACK_DIR=$T2_OUT/stack STACK_GATEWAYS=2 STACK_REDIS=cluster STACK_MSG=1 STACK_PIN=1
export STACK_MONGO_MEMBERS=3 STACK_MONGO_CACHE_GB=${MSGSTACK_CACHE_GB:-0.5}
STACK_PORT_BASE=${STACK_PORT_BASE:-17000}
STACK_REDIS_SERVER=$PWD/.cache/redis/bin/redis-server
STACK_MONGOD=$PWD/.cache/mongodb/bin/mongod # the fetched 8.3.17, never a mongod on PATH
t2_on_exit 'stack_down'

t2_report_extra() {
  t2_section "host setup"
  echo "nofile: $(ulimit -Sn) / $(ulimit -Hn)"
  echo "mongod: $("$STACK_MONGOD" --version 2>&1 | head -1)"
  t2_section "background-before.txt"
  cat "$T2_OUT/background-before.txt" 2>/dev/null
  local f
  for f in "$STACK_DIR"/logs/*.log; do
    [ -f "$f" ] || continue
    t2_section "$(basename "$f") (last 30 lines)"
    tail -n 30 "$f"
  done
}

t=$SECONDS
if ! make redis-server >"$T2_OUT/redis-build.log" 2>&1; then
  echo "make redis-server failed, see $T2_OUT/redis-build.log" >&2
  exit 1
fi
if ! make mongod >"$T2_OUT/mongod-build.log" 2>&1; then
  echo "make mongod failed, see $T2_OUT/mongod-build.log" >&2
  exit 1
fi
stack_build >"$T2_OUT/build.log" 2>&1 || { echo "build failed, see $T2_OUT/build.log" >&2; exit 1; }
t2_duration setup $((SECONDS - t))

# 1: the stack. Busy ports (a leftover stack) refuse the run.
busy=$(stack_busy_ports)
[ -z "$busy" ] || t2_refuse "$(printf 'refused: the stack ports are in use (a leftover stack?):\n%s\nstop whatever holds them first' "$busy")"
t=$SECONDS
stack_up 2>"$T2_OUT/stack-up.err"
up=$?
t2_check stack "$(t2_bool [ $up -eq 0 ])" "\"gateways\": $STACK_GATEWAYS, \"up_s\": $((SECONDS - t)), \"error\": $(t2_json_str "$(cat "$T2_OUT/stack-up.err")")"
[ $up -eq 0 ] || t2_finish

# 2: pinning.
wrong=""
for name in "${STACK_ORDER[@]}"; do
  case $name in
    gw-*) want=$T2_CPUS_GATEWAY ;;
    msg | mongos | mongo-*) want=$T2_CPUS_MSG ;;
    *) want=$T2_CPUS_LOGIC ;;
  esac
  stack_pinned "$name" "$want" || wrong+="${wrong:+ }$name"
done
t2_check pinning "$(t2_bool [ -z "$wrong" ])" "\"gateway_cpus\": $(t2_json_str "$T2_CPUS_GATEWAY"), \"logic_cpus\": $(t2_json_str "$T2_CPUS_LOGIC"), \"msg_cpus\": $(t2_json_str "$T2_CPUS_MSG"), \"wrong\": $(t2_json_str "$wrong")"

# 3: the MongoDB layout.
layout=$(stack_mongo_layout_ok 3)
t2_field mongod_version "$(t2_json_str "$("$STACK_MONGOD" --version 2>&1 | head -1)")"
t2_check mongo_layout "$(echo "$layout" | python3 -c 'import json, sys; print("true" if json.load(sys.stdin)["ok"] else "false")' 2>/dev/null || echo false)" "\"layout\": ${layout:-null}"

# 4: the probe, unpinned.
probe=$("$STACK_DIR/bin/msgprobe" -env "$STACK_DIR/stack.env" 2>"$T2_OUT/probe.err")
rc=$?
ok=false
[ $rc -eq 0 ] && echo "$probe" | python3 -c 'import json, sys; sys.exit(0 if json.load(sys.stdin).get("ok") is True else 1)' 2>/dev/null && ok=true
t2_check probe "$ok" "\"exit\": $rc, \"probe\": ${probe:-null}, \"stderr\": $(t2_json_str "$(cat "$T2_OUT/probe.err")")"

# 5, 6 (window): 30s idle, recorded.
t2_record_start
stack_usage_start
sleep 30 & wait $! # a SIGTERM runs the trap now, not after the sleep
t2_record_end
t2_field usage "$(stack_usage_json)"

# 5: artifacts.
stack_snapshot idle
missing=""
for f in logic gw-0 gw-1 msg; do
  grep -q '^# TYPE' "$STACK_DIR/artifacts/idle/$f.metrics" 2>/dev/null || missing+="${missing:+ }$f"
done
shards=$(python3 -c 'import json, sys; print(len(json.load(open(sys.argv[1]))["shards"]))' "$STACK_DIR/artifacts/idle/mongo.json" 2>/dev/null || echo 0)
[ "$shards" = 2 ] || missing+="${missing:+ }mongo.json"
for f in "$STACK_DIR"/artifacts/idle/redis-*.info; do
  [ -f "$f" ] && grep -q '^redis_version:' "$f" || missing+="${missing:+ }$(basename "$f")"
done
t2_check artifacts "$(t2_bool [ -z "$missing" ])" "\"missing\": $(t2_json_str "$missing"), \"mongo_shards\": $shards"

# 7: process health, after a clean stop (the exit hook's stack_down is then a no-op).
t=$SECONDS
stack_down
down_s=$((SECONDS - t))
problems=$(stack_health)
t2_check processes "$(t2_bool [ -z "$problems" ])" "\"stack_down_s\": $down_s, \"problems\": $(t2_json_str "$problems")"

t2_not_covered "load: the messaging mode of loadgen is plan 6c" "failover of a MongoDB primary (plan 6e)" "msg and MongoDB in Kubernetes (plan 6b)"
t2_finish
