#!/usr/bin/env bash
# Waits until a Loams TiKV playground is ready (R1 plan Task 1): PD lists every
# keyspace pre-allocated in deploy/tikv/pd.toml.
#
#   scripts/tikv/wait-ready.sh [--pd HOST:PORT] [--timeout S]
#
# Defaults: PD 127.0.0.1:19379 (port offset 17000), 60 s.
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
pd=127.0.0.1:19379
timeout=60
while [ $# -gt 0 ]; do
  case $1 in
    --pd) pd=${2:?--pd needs a value}; shift 2 ;;
    --timeout) timeout=${2:?--timeout needs a value}; shift 2 ;;
    *) sed -n '5p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//' >&2; exit 2 ;;
  esac
done

# The pre-allocated keyspaces, from the one place that lists them.
keyspaces=$(sed -n 's/^pre-alloc *= *\[\(.*\)\]/\1/p' "$ROOT/deploy/tikv/pd.toml" | tr -d '" ' | tr ',' ' ')
[ -n "$keyspaces" ] || { echo "wait-ready: no pre-alloc list in deploy/tikv/pd.toml" >&2; exit 1; }

deadline=$((SECONDS + timeout))
missing=$keyspaces
while [ $SECONDS -lt $deadline ]; do
  listed=$(curl -s -m 3 "http://$pd/pd/api/v2/keyspaces" 2>/dev/null || true)
  missing=
  for ks in $keyspaces; do
    case $listed in
      *"\"name\":\"$ks\""* | *"\"name\": \"$ks\""*) ;;
      *) missing="$missing $ks" ;;
    esac
  done
  [ -z "$missing" ] && break
  sleep 1
done
if [ -n "$missing" ]; then
  echo "wait-ready: PD at $pd does not list the keyspaces:$missing (after ${timeout} s)" >&2
  exit 1
fi
echo "wait-ready: PD at $pd lists $keyspaces"
