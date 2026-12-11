#!/usr/bin/env bash
# Runs a command against a local one-node MongoDB replica set: one mongod
# process, no Docker (messaging core plan 1, M2). A replica set, not a plain
# mongod, because the store uses transactions. Port GOIM_MONGO_PORT (default
# 27717), set rs0, a 0.25GB WiredTiger cache, data in a temporary directory
# removed at the end. The command runs with GOIM_MONGO_URI set; mongod is
# stopped when it ends, and its exit code is the script's. The soft
# open-file limit is raised first (mongo-cluster.sh's mongo_raise_nofile).
#
# Usage: scripts/mongo-local.sh MONGOD COMMAND...   (make test-mongo-local)
set -uo pipefail
. "$(dirname "$0")/mongo-cluster.sh"
mongod=$1
shift
port=${GOIM_MONGO_PORT:-27717}
[ -x "$mongod" ] || { echo "mongo-local: $mongod not found (make mongod)" >&2; exit 2; }
if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
  echo "mongo-local: port $port is in use; pick another with GOIM_MONGO_PORT" >&2
  exit 2
fi
mongo_raise_nofile || exit 2

dir=$(mktemp -d)
pid=
stop() {
  if [ -n "$pid" ]; then
    kill "$pid" 2>/dev/null
    wait "$pid" 2>/dev/null
  fi
  rm -rf "$dir"
}
trap stop EXIT
mkdir "$dir/db"
"$mongod" --replSet rs0 --bind_ip 127.0.0.1 --port "$port" --dbpath "$dir/db" \
  --wiredTigerCacheSizeGB 0.25 --logpath "$dir/mongod.log" >/dev/null 2>&1 &
pid=$!

if ! go run ./internal/testmongo/rsinit -addr "127.0.0.1:$port" -set rs0; then
  echo "mongo-local: the replica set did not start" >&2
  tail -n 20 "$dir/mongod.log" >&2
  exit 2
fi
version=$("$mongod" --version | sed -n 's/^db version v//p')
echo "mongo-local: mongod $version replica set rs0 at 127.0.0.1:$port"

GOIM_MONGO_URI="mongodb://127.0.0.1:$port/?replicaSet=rs0" "$@"
