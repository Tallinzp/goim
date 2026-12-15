#!/usr/bin/env bash
# Tests for scripts/stack-sample.sh (messaging core plan 6d1) on any machine
# (make test-scripts). The fixture part always runs: stack_sample_summary
# over hand-written sample files (a counter reset, zero deltas, gauges, a
# primary change, a PID change, CPU of processes, the sampler and a CPU set,
# Redis, loadgen, misses, sub-windows, a missing tick). The live part runs a
# msg stack on a Redis Cluster with loadgen and the sampler, kills and
# restarts a Redis replica, and checks the files and the summary; it skips
# without redis-server, mongod or mongos (make redis-server, make mongod).
# Needs curl and python3.
set -uo pipefail
cd "$(git rev-parse --show-toplevel)"
. scripts/tier2/lib.sh
. scripts/stack.sh
fails=0
ok() { echo "ok   $1"; }
bad() { echo "FAIL $1"; fails=$((fails + 1)); }
expect() { if [ "$2" = "$3" ]; then ok "$1"; else bad "$1: got [$2], want [$3]"; fi; }
get() { python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(eval(sys.argv[2]))' "$1" "$2" 2>/dev/null; }
getf() { python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(eval(sys.argv[2]))' "$1" "$2" 2>/dev/null; }

# --- Fixtures: ticks at T = 100, 110, 120, 130.
fx=$(mktemp -d)
STACK_SAMPLE_DIR=$fx
hz=$(getconf CLK_TCK)
ts=(100 110 120 130)
for i in 0 1 2 3; do
  t=${ts[$i]}
  echo "$t 50 $((i * hz / 2))" >>"$fx/ticks.txt"
  sends=(10 30 5 25) gor=(7 9 8 8)
  {
    echo "$t goim_msg_sends_total{code=\"OK\"} ${sends[$i]}"
    echo "$t goim_msg_txn_retries_total{op=\"send\",cause=\"dup_key\"} 0"
    echo "$t go_goroutines ${gor[$i]}"
    echo "$t go_threads 5"
    echo "$t goim_msg_send_seconds_bucket{phase=\"total\",le=\"0.001\"} $((i * 3))"
    [ "$i" -ge 2 ] && echo "$t goim_msg_uconv_writes_total{op=\"fanout\"} $((i * 2))"
  } >>"$fx/metrics-msg.txt"
  rss=(1024 2048 1024 1024)
  echo "$t msg 5 $((i * hz)) ${rss[$i]}" >>"$fx/cpu-proc.txt"
  echo "$t cpu0 $((i * 5 * hz)) 0 $((i * 5 * hz)) 0 0" >>"$fx/cpu-set.txt"
  echo "$t redis hgetall $((i * 10)) $((i * 100))" >>"$fx/redis.txt"
  echo "{\"t\": $t, \"stats\": {\"messaging\": {\"sends_ok\": {\"group\": $((i * 10))}}}}" >>"$fx/loadgen-lg.jsonl"
done
cat >>"$fx/mongo-ops.txt" <<'EOF'
100 s0 h1 100 0 0 0 0 0
100 s1 h3 0 0 0 0 0 0
110 s0 h1 110 0 0 0 0 0
110 s1 h3 10 0 0 0 0 0
120 s0 h2 3 0 0 0 0 0
120 s1 none
130 s0 h2 13 0 0 0 0 0
130 s1 h3 30 0 0 0 0 0
EOF
cat >>"$fx/cpu-proc.txt" <<EOF
100 redis-0 7 0 1024
110 redis-0 7 $hz 1024
120 redis-0 8 0 1024
130 redis-0 8 $hz 1024
EOF
echo "120 metrics-logic" >"$fx/missed.txt"

s=$(stack_sample_summary w 100 130 all=0)
f=$fx/summary-w.json
expect "summary: window" "$(get "$s" 'd["window_s"] == 30 and d["ticks"] == 4 and d["max_gap_s"] == 10 and d["full"] == "summary-w.json"')" True
expect "summary: a counter reset" "$(get "$s" 'd["counters"]["msg"]["goim_msg_sends_total{code=\"OK\"}"] == {"delta": 45, "per_s": 1.5}')" True
expect "summary: zero deltas kept" "$(get "$s" 'd["counters"]["msg"]["goim_msg_txn_retries_total{op=\"send\",cause=\"dup_key\"}"] == {"delta": 0, "per_s": 0}')" True
expect "summary: small and full gauges, no buckets" "$(get "$s" 'd["gauges"]["msg"] == {"go_goroutines": {"last": 8, "max": 9}} and "_bucket" not in json.dumps(d)'),$(getf "$f" 'd["gauges"]["msg"]["go_threads"] == {"last": 5, "max": 5} and "_bucket" not in json.dumps(d)')" True,True
expect "summary: a primary change" "$(get "$s" '[d["mongo"]["s0"]["primaries"], d["mongo"]["s0"]["covered_s"], d["mongo"]["s0"]["per_s"]["insert"], d["mongo"]["s1"]["no_primary"], d["mongo"]["s1"]["covered_s"], d["mongo"]["s1"]["per_s"]["insert"]] == [["h1", "h2"], 20, 1.0, 1, 10, 1.0]')" True
expect "summary: a PID change" "$(get "$s" 'd["cpu"]["redis-0"]["pids"] == [7, 8] and d["cpu"]["redis-0"]["cpu_s"] == 2.0')" True
expect "summary: process, sampler and set CPU" "$(get "$s" 'd["cpu"]["msg"] == {"pids": [5], "cpu_s": 3.0, "cores": 0.1, "rss_mb_max": 2} and d["sampler"] == {"cpu_s": 1.5, "cores": 0.05} and d["cpusets"]["all"] == {"cpus": 1, "user_pct": 50.0, "sys_pct": 0.0, "softirq_pct": 0.0, "idle_pct": 50.0, "busy_cores": 0.5}')" True
expect "summary: redis and loadgen" "$(get "$s" 'd["redis"]["redis"]["hgetall"] == {"calls_per_s": 1.0, "usec_per_call": 10.0} and d["loadgen"]["lg"]["sends_ok.group"]["per_s"] == 1.0')" True
# A labelled counter has no sample before its first increment: absent at a
# tick its process answered, it counts 0 there (4 at 120, 6 at 130).
expect "summary: a series born in the window" "$(get "$s" 'd["counters"]["msg"]["goim_msg_uconv_writes_total{op=\"fanout\"}"] == {"delta": 6, "per_s": 0.2}')" True
expect "summary: misses counted" "$(get "$s" 'd["missed"] == {"metrics-logic": 1}')" True
expect "summary: a sub-window" "$(get "$(stack_sample_summary w2 110 120)" 'd["window_s"] == 10 and d["counters"]["msg"]["goim_msg_sends_total{code=\"OK\"}"]["delta"] == 5')" True
sed -i '/^120 /d' "$fx/ticks.txt"
expect "summary: a missing tick" "$(get "$(stack_sample_summary w3 100 130)" 'd["ticks"] == 3 and d["max_gap_s"] == 20')" True
expect "summary: one tick" "$(stack_sample_summary w4 100 100)" '{"window_s": 0, "ticks": 1}'
# A new loop shell (stop, then start) restarts SELF near 0: a reset.
printf '%s\n' "100 50 0" "110 50 $hz" "120 50 $((hz / 2))" "130 50 $hz" >"$fx/ticks.txt"
expect "summary: sampler CPU across a restart" "$(get "$(stack_sample_summary w5 100 130)" 'd["sampler"] == {"cpu_s": 2.0, "cores": 0.067}')" True
rm -rf "$fx"

# Second fixture, ticks 100..130 lasting 50, 70, 30, 90 ms. Process a has
# goim_e_total 5, 9, then restarts without it (answering go_goroutines
# only); process b has goim_f_total 10, 20, no scrape at 120 (a miss), 40;
# Redis node n has get 5, 9 calls, then only ping.
fx=$(mktemp -d)
STACK_SAMPLE_DIR=$fx
dur=(50 70 30 90) e=(5 9) f=(10 20 "" 40)
for i in 0 1 2 3; do
  t=${ts[$i]}
  echo "$t ${dur[$i]} 0" >>"$fx/ticks.txt"
  echo "$t go_goroutines 1" >>"$fx/metrics-a.txt"
  [ "$i" -lt 2 ] && echo "$t goim_e_total ${e[$i]}" >>"$fx/metrics-a.txt"
  [ -n "${f[$i]}" ] && echo "$t goim_f_total ${f[$i]}" >>"$fx/metrics-b.txt"
  echo "$t n ping 1 1" >>"$fx/redis.txt"
  [ "$i" -lt 2 ] && echo "$t n get ${e[$i]} ${e[$i]}" >>"$fx/redis.txt"
done
s=$(stack_sample_summary v 100 130)
expect "summary: a counter gone at the last tick" "$(get "$s" 'd["counters"]["a"]["goim_e_total"]["delta"] == 4 and d["redis"]["n"]["get"]["calls_per_s"] == 0.133')" True
expect "summary: a missed tick is not a reset" "$(get "$s" 'd["counters"]["b"]["goim_f_total"]["delta"] == 30')" True
expect "summary: tick durations" "$(get "$s" '(d["tick_ms_max"], d["tick_ms_mean"])'),$(getf "$fx/summary-v.json" '(d["tick_ms_max"], d["tick_ms_mean"])')" "(90, 60),(90, 60)"
# A file read while the sampler writes it may end in a partial line.
printf '13' >>"$fx/metrics-a.txt"
printf '130 n ge' >>"$fx/redis.txt"
printf '130 x 5' >"$fx/cpu-proc.txt"
printf '130 s0 h1 1' >"$fx/mongo-ops.txt"
printf '130' >"$fx/missed.txt"
printf '130 cpu0 1' >"$fx/cpu-set.txt"
printf '13' >>"$fx/ticks.txt"
expect "summary: partial last lines" "$(get "$(stack_sample_summary v2 100 130)" 'd["ticks"] == 4 and d["counters"]["a"]["goim_e_total"]["delta"] == 4')" True
rm -rf "$fx"
unset STACK_SAMPLE_DIR

# --- Live: a msg stack on a Redis Cluster, loadgen, the sampler every 5s.
redis=${STACK_REDIS_SERVER:-$(command -v redis-server || echo "$PWD/.cache/redis/bin/redis-server")}
mongod=${STACK_MONGOD:-$(command -v mongod || echo "$PWD/.cache/mongodb/bin/mongod")}
missing=""
for x in "$redis" "$mongod" "$(dirname "$mongod")/mongos"; do [ -x "$x" ] || missing=$x; done
if [ -n "$missing" ]; then
  echo "skip stack_sample_test live part: $missing not found (make redis-server, make mongod)"
else
  t_all=$SECONDS
  STACK_DIR=$(mktemp -d)
  STACK_PORT_BASE=${STACK_PORT_BASE:-17300} STACK_GATEWAYS=1 STACK_PIN=0 STACK_REDIS=cluster STACK_MSG=1
  STACK_MONGO_MEMBERS=1 STACK_MONGO_CACHE_GB=0.25 STACK_SAMPLE_EVERY=5 STACK_SAMPLE_CPUS=0
  STACK_REDIS_SERVER=$redis STACK_MONGOD=$mongod
  STACK_MSG_ARGS=(-mutex-profile-fraction 5)
  . scripts/loadgen.sh
  trap 'lg_stop; stack_down; rm -rf "$STACK_DIR"' EXIT
  d=$STACK_DIR/artifacts/samples
  stack_build || { echo "build failed"; exit 1; }
  if stack_up; then ok "up: msg stack Ready"; else bad "up: msg stack Ready"; exit 1; fi
  r=$(awk '$3 == "replica" { r = $1 } END { print r }' "$STACK_DIR/redis/layout")
  lg_start smp -mode sdk -clients 100 -rate 100 -uid-prefix smp -send-every 2s || { bad "loadgen: did not start"; exit 1; }
  stack_sample_start "loadgen=$LG_PID@$(lg_control)"
  t0=$(date +%s)
  if lg_wait_online 100 60; then ok "loadgen: 100 online"; else bad "loadgen: 100 online"; fi
  sleep 15
  stack_redis_kill "$r"
  if stack_redis_restart "$r"; then ok "restart: $r back"; else bad "restart: $r back"; fi
  sleep 25
  t1=$(date +%s)
  pin=$(taskset -pc "$STACK_SAMPLER" 2>&1)
  [[ $pin == *": 0" ]] && ok "sampler: pinned" || bad "sampler: pinned: [$pin]"
  if stack_sample_stop; then ok "stop: rc 0"; else bad "stop: rc 0"; fi
  . "$STACK_DIR/stack.env"
  mutex=$(curl -sf "http://$MSG_ADMIN/debug/pprof/mutex?debug=1")
  grep -q 'sampling period=5' <<<"$mutex" && ok "mutex: msg profile on" || bad "mutex: msg profile on: [$(head -n 3 <<<"$mutex")]"
  lg_stop

  n=$(wc -l <"$d/ticks.txt")
  empty=""
  for x in metrics-logic.txt metrics-msg.txt metrics-gw-0.txt loadgen-loadgen.jsonl mongo-ops.txt redis.txt cpu-proc.txt cpu-set.txt; do
    [ -s "$d/$x" ] || empty+=" $x"
  done
  other=$(awk -v a="cpu-$r" -v b="redis-$r" '$2 != a && $2 != b' "$d/missed.txt" 2>/dev/null)
  echo "     missed.txt: [$(paste -sd ' ' "$d/missed.txt" 2>/dev/null)]"
  [ "$n" -ge 5 ] && [ -z "$empty" ] && [ -z "$other" ] && ok "sample: every file has samples" ||
    bad "sample: every file has samples: ticks $n, empty [$empty], other misses [$other]"
  grep -q ' goim_msg_groups_total{' "$d/metrics-msg.txt" && grep -q ' goim_gateway_msg_requests_total{cmd="group"' "$d/metrics-gw-0.txt" &&
    ok "sample: dashboard series" || bad "sample: dashboard series"
  grep -q ' goim_msg_txn_retries_total{' "$d/metrics-msg.txt" && grep -q ' goim_msg_uconv_writes_total{op="fanout"}' "$d/metrics-msg.txt" &&
    ok "sample: retry and uconv series" || bad "sample: retry and uconv series"
  expect "sample: both shards with a primary" "$(awk '$3 != "none" { print $2 }' "$d/mongo-ops.txt" | sort -u | paste -sd ' ')" "s0 s1"
  s=$(stack_sample_summary live "$t0" "$t1" all=0-$(($(nproc) - 1)))
  miss=$(python3 - "$s" <<'PY'
import json, sys
d = json.loads(sys.argv[1])
c = d["counters"]["msg"]
checks = {
    "sends per_s": lambda: c['goim_msg_sends_total{code="OK"}']["per_s"] > 0,
    "uconv fanout per_s": lambda: c['goim_msg_uconv_writes_total{op="fanout"}']["per_s"] > 0,
    "8 retry series": lambda: len([k for k in c if k.startswith("goim_msg_txn_retries_total{")]) == 8,
    "mongo inserts": lambda: d["mongo"]["s0"]["per_s"]["insert"] > 0 and d["mongo"]["s1"]["per_s"]["insert"] > 0,
    "redis hgetall": lambda: sum(n.get("hgetall", {}).get("calls_per_s", 0) for n in d["redis"].values()) > 0,
    "cores": lambda: d["cpu"]["msg"]["cores"] > 0 and d["cpu"]["loadgen"]["cores"] > 0 and d["sampler"]["cores"] > 0,
    "loadgen group sends": lambda: d["loadgen"]["loadgen"]["sends_ok.group"]["per_s"] > 0,
    "cpuset all": lambda: "all" in d["cpusets"],
}
bad = []
for k, f in checks.items():
    try:
        if not f():
            bad.append(k)
    except (KeyError, TypeError) as e:
        bad.append("%s (%r)" % (k, e))
print("; ".join(bad))
PY
)
  [ -z "$miss" ] && ok "summary: rates" || bad "summary: rates: $miss"
  np=$(awk -v r="$r" '$2 == r { print $3 }' "$d/cpu-proc.txt" | sort -u | wc -l)
  last=$(awk -v r="$r" '$2 == r { p = $3 } END { print p }' "$d/cpu-proc.txt")
  expect "restart: CPU follows the new PID" "$np,$last,$(getf "$d/summary-live.json" "len(d['cpu']['$r']['pids'])")" "2,${STACK_PIDS[$r]},2"

  # Sizes for plan 6d2 (prints, not checks).
  echo "     small summary $(printf %s "$s" | wc -c) bytes, full $(wc -c <"$d/summary-live.json") bytes"
  for x in "$d"/*; do
    case $x in *summary-*) continue ;; esac
    echo "     ${x##*/}: $(( $(wc -c <"$x") / n )) bytes per tick"
  done
  echo "     ticks $n, mean tick $(awk '{ s += $2 } END { printf "%d", s / NR }' "$d/ticks.txt") ms, sampler.cores $(get "$s" 'd["sampler"]["cores"]')"

  stack_sample_start
  # (bash reports the killed job on stderr: not this test's output)
  { kill -KILL "$STACK_SAMPLER"; sleep 1; } 2>/dev/null
  stack_sample_stop 2>"$STACK_DIR/stop.err"
  rc=$?
  [ $rc -eq 1 ] && grep -q 'had already ended' "$STACK_DIR/stop.err" && ok "stop: a dead sampler is reported" ||
    bad "stop: a dead sampler is reported: rc $rc [$(cat "$STACK_DIR/stop.err")]"

  stack_sample_start
  sp=$STACK_SAMPLER
  stack_down
  expect "down: clean" "$(stack_health 2>&1)" ""
  ! kill -0 "$sp" 2>/dev/null && [ ! -e "$STACK_DIR/pids" ] && ok "down: sampler stopped" ||
    bad "down: sampler stopped: pid $sp alive or pids left [$(ls "$STACK_DIR/pids" 2>&1)]"
  echo "     wall time $((SECONDS - t_all))s"
fi

[ "$fails" -eq 0 ] && echo "stack_sample_test: all passed" || { echo "stack_sample_test: $fails failed"; exit 1; }
