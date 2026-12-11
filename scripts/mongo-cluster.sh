# shellcheck shell=bash
# mongo-cluster.sh: a sharded MongoDB of local processes (messaging core plan
# 6a), no Docker: a config server replica set cfg, two shard replica sets s0
# and s1, MEMBERS mongod processes each, and one mongos. Source it; the
# caller starts the processes through its START function
# (mongo-cluster-local.sh in the background, the Tier 2 stack in its own
# process groups):
#
#   mongo_cluster_layout MEMBERS   # "NAME ROLE SET OFFSET" per process, in start order
#   mongo_cluster_up MONGOD BIN BASE MEMBERS CACHE_GB DIR START
#   mongo_cluster_uri BASE         # the mongos URI
#
# Every mongod and mongos gets a 1s signaled-shutdown quiesce (MongoDB's
# default is 15s), so a stop takes seconds.

# mongo_cluster_layout MEMBERS: mongo-cfg-J (config, cfg, 1+J), mongo-s0-J
# (shard, s0, 10+J), mongo-s1-J (shard, s1, 20+J) for J = 0..MEMBERS-1;
# last mongos (offset 0). Ports are BASE + OFFSET.
mongo_cluster_layout() {
  local members=$1 j
  for j in $(seq 0 $((members - 1))); do echo "mongo-cfg-$j config cfg $((1 + j))"; done
  for j in $(seq 0 $((members - 1))); do echo "mongo-s0-$j shard s0 $((10 + j))"; done
  for j in $(seq 0 $((members - 1))); do echo "mongo-s1-$j shard s1 $((20 + j))"; done
  echo "mongos mongos - 0"
}

# mongo_raise_nofile: raises this shell's soft open-file limit, which every
# mongod and mongos it starts inherits, to MONGO_NOFILE (64000, MongoDB's
# recommended minimum), or to the hard limit when that is lower but at least
# MONGO_NOFILE_FLOOR. Returns 1, with a message on stderr, when it cannot.
# Every test database adds WiredTiger files (collections, indexes,
# config.cache.chunks.*) and dropped ones close lazily: at the usual soft
# limit 1024 a shard member aborted (EMFILE) during the cluster tests.
MONGO_NOFILE=64000
MONGO_NOFILE_FLOOR=16384
mongo_raise_nofile() {
  local cur hard target=$MONGO_NOFILE
  cur=$(ulimit -Sn)
  hard=$(ulimit -Hn)
  [ "$cur" = unlimited ] && return 0
  [ "$cur" -ge "$target" ] && return 0
  if [ "$hard" != unlimited ] && [ "$hard" -lt "$target" ]; then target=$hard; fi
  if [ "$target" -lt "$MONGO_NOFILE_FLOOR" ] || ! ulimit -Sn "$target" 2>/dev/null; then
    echo "mongo: the open-file limit is $cur, hard limit is $hard; mongod needs at least $MONGO_NOFILE_FLOOR (MongoDB recommends $MONGO_NOFILE). Raise the hard limit (/etc/security/limits.conf, then log in again, or raise one shell's: sudo prlimit --pid \$\$ --nofile=$MONGO_NOFILE:$MONGO_NOFILE)" >&2
    return 1
  fi
}

# mongo_cluster_up MONGOD BIN BASE MEMBERS CACHE_GB DIR START: MONGOD is the
# mongod binary (mongos is beside it); BIN holds the built rsinit and shards;
# data in DIR/NAME, removed and made fresh; START NAME CMD... launches one
# process in the background. Raises the open-file limit (mongo_raise_nofile),
# starts every mongod, initiates cfg, s0 and s1, starts mongos and adds both
# shards. Returns 1, with a message on stderr, on any failure.
mongo_cluster_up() {
  local mongod=$1 bin=$2 base=$3 members=$4 cache=$5 dir=$6 start=$7
  local mongos name role set off role_arg f
  mongos="$(dirname "$mongod")/mongos"
  local -A hosts=()
  for f in "$mongod" "$mongos" "$bin/rsinit" "$bin/shards"; do
    [ -x "$f" ] || { echo "mongo-cluster: $f not found" >&2; return 1; }
  done
  mongo_raise_nofile || return 1
  while read -r name role set off; do
    [ "$role" = mongos ] && continue
    hosts[$set]+="${hosts[$set]:+,}127.0.0.1:$((base + off))"
    role_arg=--shardsvr
    [ "$role" = config ] && role_arg=--configsvr
    rm -rf "${dir:?}/$name" && mkdir -p "$dir/$name" || { echo "mongo-cluster: cannot make $dir/$name" >&2; return 1; }
    "$start" "$name" "$mongod" "$role_arg" --replSet "$set" --bind_ip 127.0.0.1 \
      --port $((base + off)) --dbpath "$dir/$name" --wiredTigerCacheSizeGB "$cache" \
      --setParameter shutdownTimeoutMillisForSignaledShutdown=1000 ||
      { echo "mongo-cluster: cannot start $name" >&2; return 1; }
  done < <(mongo_cluster_layout "$members")
  for set in cfg s0 s1; do
    local args=(-addr "${hosts[$set]%%,*}" -set "$set" -members "${hosts[$set]}")
    [ "$set" = cfg ] && args+=(-configsvr)
    "$bin/rsinit" "${args[@]}" || { echo "mongo-cluster: replica set $set did not start" >&2; return 1; }
  done
  "$start" mongos "$mongos" --configdb "cfg/${hosts[cfg]}" --bind_ip 127.0.0.1 --port "$base" \
    --setParameter mongosShutdownTimeoutMillisForSignaledShutdown=1000 ||
    { echo "mongo-cluster: cannot start mongos" >&2; return 1; }
  "$bin/shards" add -mongos "127.0.0.1:$base" "s0/${hosts[s0]}" "s1/${hosts[s1]}" ||
    { echo "mongo-cluster: the shards were not added" >&2; return 1; }
}

# mongo_cluster_uri BASE: the URI of the cluster's mongos.
mongo_cluster_uri() {
  echo "mongodb://127.0.0.1:$1/"
}
