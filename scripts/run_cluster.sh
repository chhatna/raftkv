#!/usr/bin/env bash
# Starts a local 3-node raftkv cluster. Clients connect to ports 6381-6383.
# Usage: scripts/run_cluster.sh [--no-fsync]      Stop with: pkill kvserver
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
cluster="1@127.0.0.1:7001:6381,2@127.0.0.1:7002:6382,3@127.0.0.1:7003:6383"
mkdir -p "$root/data"
for id in 1 2 3; do
  "$root/build/kvserver" --id "$id" --cluster "$cluster" --data-dir "$root/data/node$id" "$@" \
    2> "$root/data/node$id.log" &
  echo "started node $id (client port 638$id), log: data/node$id.log"
done
