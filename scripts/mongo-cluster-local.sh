#!/usr/bin/env bash
# Runs a command against a local sharded MongoDB (messaging core plan 6a):
# scripts/mongo-cluster.sh's two shards, config server set and mongos, no
# Docker. Ports GOIM_MONGO_CLUSTER_PORT (default 27720; mongos) plus the
# layout's offsets, GOIM_MONGO_MEMBERS (default 1) mongod processes per
# replica set, a 0.25GB WiredTiger cache each, data in a temporary directory
# removed at the end. The command runs with GOIM_MONGO_URI naming the mongos
# and GOIM_MONGO_SHARDED=1; at the end mongos stops, then every mongod, each
# stop timed. The command's exit code is the script's.
#
# Usage: scripts/mongo-cluster-local.sh MONGOD COMMAND...   (make test-mongo-cluster-local)
set -uo pipefail
. "$(dirname "$0")/mongo-cluster.sh"
mongod=$1
shift
base=${GOIM_MONGO_CLUSTER_PORT:-27720}
members=${GOIM_MONGO_MEMBERS:-1}
for f in "$mongod" "$(dirname "$mongod")/mongos"; do
  [ -x "$f" ] || { echo "mongo-cluster-local: $f not found (make mongod)" >&2; exit 2; }
done
while read -r _ _ _ off; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$((base + off))") 2>/dev/null; then
    echo "mongo-cluster-local: port $((base + off)) is in use; pick another base with GOIM_MONGO_CLUSTER_PORT" >&2
    exit 2
  fi
done < <(mongo_cluster_layout "$members")

dir=$(mktemp -d)
mongos_pid=
mongod_pids=()
start() {
  local name=$1
  shift
  "$@" >"$dir/$name.log" 2>&1 &
  if [ "$name" = mongos ]; then mongos_pid=$!; else mongod_pids+=($!); fi
}
# alive PID: the child runs (a zombie, not yet waited for, does not count).
alive() {
  local s
  s=$(ps -o stat= -p "$1" 2>/dev/null) && [[ $s != Z* ]]
}
# halt SECONDS PID...: SIGTERM, wait up to SECONDS, then SIGKILL; sets
# halted to the time it took, or to killed.
halt() {
  local limit=$1 t0 p left
  shift
  [ $# -gt 0 ] || { halted=0.0s; return; }
  t0=${EPOCHREALTIME/./} # microseconds
  kill "$@" 2>/dev/null
  while :; do
    left=0
    for p in "$@"; do alive "$p" && left=1; done
    [ $left = 0 ] && break
    if ((${EPOCHREALTIME/./} - t0 >= limit * 1000000)); then
      kill -KILL "$@" 2>/dev/null
      wait "$@" 2>/dev/null
      halted=killed
      return
    fi
    sleep 0.1
  done
  wait "$@" 2>/dev/null
  halted=$(awk -v a="$t0" -v b="${EPOCHREALTIME/./}" 'BEGIN { printf "%.1fs", (b - a) / 1e6 }')
}
stop() {
  local s
  halt 10 ${mongos_pid:+"$mongos_pid"}
  s=$halted
  halt 30 "${mongod_pids[@]}"
  echo "mongo-cluster-local: stopped mongos in $s, mongod in $halted"
  rm -rf "$dir"
}
trap stop EXIT

mkdir "$dir/bin"
if ! go build -o "$dir/bin/" ./internal/testmongo/rsinit ./internal/testmongo/shards; then
  echo "mongo-cluster-local: cannot build rsinit and shards" >&2
  exit 2
fi
if ! mongo_cluster_up "$mongod" "$dir/bin" "$base" "$members" 0.25 "$dir" start; then
  for f in "$dir"/*.log; do
    [ -f "$f" ] || continue
    echo "--- $f" >&2
    tail -n 20 "$f" >&2
  done
  exit 2
fi
version=$("$mongod" --version | sed -n 's/^db version v//p')
echo "mongo-cluster-local: mongod $version, 2 shards x $members, mongos at 127.0.0.1:$base"

GOIM_MONGO_URI=$(mongo_cluster_uri "$base") GOIM_MONGO_SHARDED=1 "$@"
rc=$?
exit $rc
