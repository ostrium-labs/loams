#!/usr/bin/env bash
set -euo pipefail

script_dir=$(cd "$(dirname "$0")" && pwd)
worktree=$(git -C "$script_dir" rev-parse --show-toplevel)
run_dir=${LOAMS_BENCH_RUN_DIR:?Set LOAMS_BENCH_RUN_DIR to the fixture directory}
release=${LOAMS_BENCH_BINARY:?Set LOAMS_BENCH_BINARY to the patched release binary}
bench_py=${LOAMS_BENCH_PYTHON:-python3}
driver="$script_dir/run.py"
namespace=parity1m
url=http://127.0.0.1:28291
collection_body='{"namespace":"parity1m","collection":"docs"}'
seconds=180

test -s "$run_dir/filter-1pct-truth.jsonl"
sha256sum "$release" > "$run_dir/loams.sha256"
git -C "$worktree" rev-parse HEAD > "$run_dir/base-commit.txt"
git -C "$worktree" diff -- crates/loams-query crates/loams-hot > "$run_dir/engine.patch"

RUST_LOG=info,lance=warn,tantivy=warn "$release" dev --data-dir "$run_dir/data" --listen 127.0.0.1:28291 \
  --no-flight-sql --no-es --no-qdrant --no-graph --no-console --hot on \
  --collection-index-min-rows 1000000 --collection-index-poll-interval-ms 10000 \
  --maintenance off --link-batch-records 10000 --link-batch-interval-ms 5000 \
  --hot-build-poll-interval-ms 5000 --hot-reconcile-interval-ms 5000 \
  >> "$run_dir/server.log" 2>&1 &
server_pid=$!
trap 'kill "$server_pid" 2>/dev/null || true; wait "$server_pid" 2>/dev/null || true' EXIT
printf '%s\n' "$server_pid" > "$run_dir/server.pid"

rpc() {
  curl --silent --show-error --fail-with-body --max-time 120 \
    -H 'Content-Type: application/json' -H 'Connect-Protocol-Version: 1' \
    -d "$2" "$url/loams.collection.v1.CollectionService/$1"
}

for ((attempt=0; attempt<120; attempt++)); do
  if curl --silent --fail -o /dev/null --max-time 1 "$url/health"; then break; fi
  if ! kill -0 "$server_pid" 2>/dev/null; then tail -30 "$run_dir/server.log"; exit 1; fi
  if ((attempt == 119)); then tail -30 "$run_dir/server.log"; exit 1; fi
  sleep 1
done
start=0
if [[ -s "$run_dir/upload-checkpoint.txt" ]]; then
  read -r start < "$run_dir/upload-checkpoint.txt"
fi
if ((start < 1000000)); then
  test -s "$run_dir/vectors.npy"
  OPENBLAS_NUM_THREADS=1 "$bench_py" "$script_dir/workload.py" upload --start "$start" --workers 4 --batch 250 \
    | tee -a "$run_dir/upload.log"
fi

wait_for_collection() {
  local stage=$1 attempt info status
  for ((attempt=0; attempt<240; attempt++)); do
    kill -0 "$server_pid"
    info=$(rpc GetCollection "$collection_body")
    status=$(python3 -c '
import json, sys
obj = json.load(sys.stdin)
vectors = obj.get("hot", {}).get("vectors", {})
info = {"rows": int(obj.get("liveDocCount", 0)), "lag": int(obj.get("linkLagRecords", 0)),
        "manifest": obj.get("manifestVersion"), "vectors": vectors}
print(json.dumps(info))
' <<< "$info")
    if python3 -c '
import json, sys
result = json.load(sys.stdin)
columns = result["vectors"].get("columns", {})
warm = columns.get("embedding", {}).get("state") == "HOT_STATE_KIND_READY"
sys.exit(not (result["rows"] == 1000000 and result["lag"] == 0
              and (sys.argv[1] == "committed" or warm)))
' "$stage" <<< "$status"; then
      printf '%s\n' "$info" > "$run_dir/$stage-collection.json"
      printf '%s %s\n' "$stage" "$status"
      return
    fi
    if ((attempt % 6 == 0)); then printf 'waiting for %s %s\n' "$stage" "$status"; fi
    sleep 10
  done
  tail -30 "$run_dir/server.log"
  return 1
}

wait_for_collection committed
for ((attempt=0; attempt<240; attempt++)); do
  if rg -q 'committed an index.*index=vec_0' "$run_dir/server.log"; then break; fi
  kill -0 "$server_pid"
  if ((attempt == 239)); then tail -30 "$run_dir/server.log"; exit 1; fi
  if ((attempt % 6 == 0)); then printf 'Waiting for the one-million-row Lance index\n'; fi
  sleep 10
done

query() {
  local label=$1 mode=$2 duration=$3 output=$4
  "$bench_py" "$driver" loams query "$run_dir/$label-queries.jsonl" --loams-url "$url" \
    --rows 1000000 --namespace "$namespace" --mode "$mode" --qps 8 --seconds "$duration" \
    --truth "$run_dir/$label-truth.jsonl" > "$output"
}

timed() {
  local label=$1 mode=$2 output="$run_dir/$1-$2.json"
  printf 'Running %s, %s for %s seconds\n' "$label" "$mode" "$seconds"
  sensors > "$run_dir/$label-$mode-temperature-before.txt" 2>/dev/null || true
  query "$label" "$mode" "$seconds" "$output"
  sensors > "$run_dir/$label-$mode-temperature-after.txt" 2>/dev/null || true
  python3 -c '
import json, sys
obj = json.load(open(sys.argv[1]))
print(json.dumps({k: obj[k] for k in ("scheduled_requests", "client_ms",
                                     "recall_at_10", "loams_hot_used", "errors")}))
' "$output"
}

timed unfiltered no-hot

rpc SetHot '{"namespace":"parity1m","collection":"docs","hot":{"vectors":true,"text":true,"fragments":true}}' > "$run_dir/set-hot.json"
rpc WarmCollection "$collection_body" > "$run_dir/warm-collection.json"
wait_for_collection warm
query unfiltered warm 10 "$run_dir/warmup.json"
python3 -c '
import json, sys
data = json.load(open(sys.argv[1]))
if not any("hnsw" in kinds for kinds in data["loams_hot_used"]):
    sys.exit("Loams did not report HNSW during the warmup")
' "$run_dir/warmup.json"

timed unfiltered warm
timed filter-1pct warm
