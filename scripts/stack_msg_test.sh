#!/usr/bin/env bash
# Tests for scripts/stack.sh's msg and sharded MongoDB (messaging core plan
# 6a, STACK_MSG=1) on any machine (make test-scripts): the open-file limit
# of mongo-cluster-local.sh's and mongo-local.sh's MongoDB, the ports, a busy
# MongoDB port refused, the stack Ready with 2 shards of 1 member, both
# collections spread over both shards, msgprobe's inline and pulled
# delivery, the metrics and the snapshot, a clean stop, and a second
# stack_up in the same STACK_DIR. Needs redis-server (make redis-server),
# mongod and mongos (make mongod), curl and python3.
set -uo pipefail
cd "$(git rev-parse --show-toplevel)"
. scripts/tier2/lib.sh
. scripts/stack.sh
redis=${STACK_REDIS_SERVER:-$(command -v redis-server || echo "$PWD/.cache/redis/bin/redis-server")}
mongod=${STACK_MONGOD:-$(command -v mongod || echo "$PWD/.cache/mongodb/bin/mongod")}
for f in "$redis" "$mongod" "$(dirname "$mongod")/mongos"; do
  [ -x "$f" ] || { echo "skip stack_msg_test: $f not found (make redis-server, make mongod)"; exit 0; }
done
STACK_DIR=$(mktemp -d)
hold=
trap '[ -n "$hold" ] && kill "$hold" 2>/dev/null; stack_down; rm -rf "$STACK_DIR"' EXIT
fails=0
ok() { echo "ok   $1"; }
bad() { echo "FAIL $1"; fails=$((fails + 1)); }
expect() { if [ "$2" = "$3" ]; then ok "$1"; else bad "$1: got [$2], want [$3]"; fi; }
get() { python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(eval(sys.argv[2]))' "$1" "$2" 2>/dev/null; }

# The open-file limit: mongod and mongos start with a soft limit of at least
# 64000 even when the caller's is 256 (every test database adds WiredTiger
# files; at 1024 a shard member aborted on the Tier 2 host), and a hard limit
# below the floor is refused before anything starts. The command lists the
# soft limit of each MongoDB process that the wrapper started.
mongo_soft='for p in $(pgrep -P $PPID -x "mongod|mongos"); do awk "/Max open files/ { print \$4 }" /proc/$p/limits; done | sort -u | paste -sd" " -'
expect "nofile: mongo-cluster-local.sh raises a low soft limit" \
  "$( (ulimit -S -n 256; GOIM_MONGO_CLUSTER_PORT=17750 scripts/mongo-cluster-local.sh "$mongod" bash -c "$mongo_soft") 2>/dev/null | grep -v '^mongo-cluster-local:')" 64000
expect "nofile: mongo-local.sh raises a low soft limit" \
  "$( (ulimit -S -n 256; GOIM_MONGO_PORT=17780 scripts/mongo-local.sh "$mongod" bash -c "$mongo_soft") 2>/dev/null | grep -v '^mongo-local:')" 64000
for s in mongo-cluster-local mongo-local; do
  out=$( (ulimit -S -n 256; ulimit -H -n 1000; GOIM_MONGO_CLUSTER_PORT=17750 GOIM_MONGO_PORT=17780 scripts/$s.sh "$mongod" echo started) 2>&1)
  rc=$?
  case "$rc $out" in
    *started*) bad "nofile: $s.sh with hard limit 1000 must refuse: rc $rc [$out]" ;;
    "2 "*"hard limit is 1000"*"prlimit"*) ok "nofile: $s.sh refuses a hard limit below the floor" ;;
    *) bad "nofile: $s.sh refusal message: rc $rc [$out]" ;;
  esac
done

STACK_GATEWAYS=1
STACK_PORT_BASE=${STACK_PORT_BASE:-17800}
STACK_PIN=0
STACK_MONGO_MEMBERS=1
STACK_MONGO_CACHE_GB=0.25
b=$STACK_PORT_BASE
t_all=$SECONDS

ports=$(STACK_MSG=1 stack_ports | tr " " "\n")
expect "ports: msg and MongoDB" "$(grep -cxE "$((b + 10))|$((b + 11))|$((b + 40))|$((b + 41))|$((b + 50))|$((b + 60))" <<<"$ports"),$(grep -cx $((b + 42)) <<<"$ports")" 6,0
expect "ports: SP1 stacks unchanged" "$(stack_ports | tr " " "\n" | grep -cxE "$((b + 10))|$((b + 40))")" 0
STACK_MSG=1

stack_build || { echo "build failed"; exit 1; }

# A leftover mongod on a stack port: stack_up refuses before it starts anything.
python3 -c 'import socket,sys,time
s=socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(("127.0.0.1", int(sys.argv[1]))); s.listen(); time.sleep(60)' $((b + 50)) &
hold=$!
for i in $(seq 50); do stack_port_free $((b + 50)) || break; sleep 0.1; done
if stack_up 2>"$STACK_DIR/busy.err"; then
  bad "ports: a busy MongoDB port refuses: stack_up succeeded"
  stack_down
else
  grep -q "port $((b + 50)) is in use" "$STACK_DIR/busy.err" && [ ${#STACK_ORDER[@]} -eq 0 ] &&
    ok "ports: a busy MongoDB port refuses" || bad "ports: a busy MongoDB port refuses: [$(cat "$STACK_DIR/busy.err")], started [${STACK_ORDER[*]}]"
fi
kill "$hold"; wait "$hold" 2>/dev/null; hold=

# up_and_probe LABEL [ARGS...]: stack_up, then msgprobe with ARGS; sets
# probe to its line.
up_and_probe() {
  local label=$1
  shift
  if stack_up; then ok "up: $label"; else bad "up: $label"; return 1; fi
  probe=$("$STACK_DIR/bin/msgprobe" -env "$STACK_DIR/stack.env" "$@" 2>"$STACK_DIR/probe.err")
  local rc=$?
  [ $rc -eq 0 ] && [ "$(get "$probe" 'd["ok"]')" = True ] && ok "probe: inline and pulled ($label)" ||
    bad "probe ($label): exit $rc, [$probe] [$(cat "$STACK_DIR/probe.err")]"
}

up_and_probe "msg stack Ready" || exit 1
echo "     probe: $probe"
. "$STACK_DIR/stack.env"
expect "env: MSG_ADMIN and MONGO_URI" "${MSG_ADMIN:-},${MONGO_URI:-}" "127.0.0.1:$((b + 11)),mongodb://127.0.0.1:$((b + 40))/"
layout=$(stack_mongo_layout_ok 1)
expect "layout: 2 shards, keys, chunks" "$(get "$layout" 'd["ok"]')" True
echo "     layout: $layout"
expect "metrics: msg sends" "$(stack_metric msg goim_msg_sends_total 'code="OK"')" 2
expect "metrics: gw-0 inline and plain notifies" \
  "$(stack_counters gw-0 i=goim_gateway_notifies_total:'result="inline"' p=goim_gateway_notifies_total:'result="plain"' |
    python3 -c 'import json,sys; d=json.load(sys.stdin); print((d["i"] or 0) >= 1, (d["p"] or 0) >= 1)')" "True True"
stack_snapshot t
grep -q '^# TYPE' "$STACK_DIR/artifacts/t/msg.metrics" 2>/dev/null && ok "snapshot: msg metrics" || bad "snapshot: no msg.metrics"
expect "snapshot: mongo.json with 2 shards" "$(python3 -c 'import json,sys; print(len(json.load(open(sys.argv[1]))["shards"]))' "$STACK_DIR/artifacts/t/mongo.json" 2>/dev/null)" 2

t=$SECONDS
stack_down
echo "     stack_down took $((SECONDS - t))s"
expect "down: clean" "$(stack_health 2>&1)" ""
expect "down: no busy port" "$(stack_busy_ports)" ""

# The same STACK_DIR again: a fresh MongoDB (old data directories removed),
# so the same users' conversation starts again at seq 1, not 3.
up_and_probe "a reused STACK_DIR starts fresh" -uid-prefix "$(get "$probe" 'd["uid_prefix"]')" || exit 1
expect "up: a reused STACK_DIR starts fresh, first seq" "$(get "$probe" 'd["first_seq"]')" 1
stack_down
expect "up: a reused STACK_DIR stops clean" "$(stack_health 2>&1)" ""

echo "     wall time $((SECONDS - t_all))s"
[ "$fails" -eq 0 ] && echo "stack_msg_test: all passed" || { echo "stack_msg_test: $fails failed"; exit 1; }
