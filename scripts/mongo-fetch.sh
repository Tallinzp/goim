#!/usr/bin/env bash
# Fetches the MongoDB the store tests run (messaging core plan 1, M2): mongod
# 8.3.17, the Linux x86-64 Ubuntu 24.04 build, checked against its published
# SHA-256. Only bin/mongod and bin/mongos are kept (mongos: the sharded test
# cluster, plan 6a). No Docker, no root. It does nothing if PREFIX already
# holds this version of both. On macOS, install MongoDB instead:
# brew tap mongodb/brew && brew install mongodb-community
#
# Usage: scripts/mongo-fetch.sh [PREFIX]   (default .cache/mongodb; make mongod)
set -euo pipefail
version=8.3.17
name=mongodb-linux-x86_64-ubuntu2404-$version
url=https://fastdl.mongodb.org/linux/$name.tgz
sha256=20d3027283f08569ac95042b43d3cb52ac1c3b092e5af07273ab7c89378af8fa

prefix=${1:-.cache/mongodb}
if "$prefix/bin/mongod" --version 2>/dev/null | grep -q "db version v$version\$" &&
  "$prefix/bin/mongos" --version 2>/dev/null | grep -q "mongos version v$version\$"; then
  echo "mongod $version: $(cd "$prefix/bin" && pwd)/mongod (and mongos)"
  exit 0
fi
if [ "$(uname -s)" != Linux ] || [ "$(uname -m)" != x86_64 ]; then
  echo "mongo-fetch: on macOS install MongoDB (brew tap mongodb/brew && brew install mongodb-community) and put mongod and mongos on PATH" >&2
  exit 2
fi
mkdir -p "$prefix/bin"
prefix=$(cd "$prefix" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl -fsSL --retry 3 -o "$tmp/mongodb.tgz" "$url"
echo "$sha256  $tmp/mongodb.tgz" | sha256sum -c --quiet
tar -xzf "$tmp/mongodb.tgz" -C "$tmp" --wildcards '*/bin/mongod' '*/bin/mongos'
mv "$tmp/$name/bin/mongod" "$tmp/$name/bin/mongos" "$prefix/bin/"
echo "mongod $version: $prefix/bin/mongod (and mongos)"
