#!/usr/bin/env bash
# Captures the engine's sketch and state fixtures from the pinned oracle,
# clickhouse-server 26.9.2.8 (plan HE1 Task 29):
#
#   tests/fixtures/t29_oracle.jsonl  {"query", "output"} per query of t29_queries.sql,
#                                    output in JSONCompactEachRowWithNamesAndTypes, or
#                                    {"query", "error"} with the error's code
#   tests/fixtures/t29_amt.jsonl     an AggregatingMergeTree table written in three
#                                    inserts and read without merging: its columns,
#                                    its rows with each state as hex, and the
#                                    -Merge reads' answers (chdb_written_states_merge)
#
#   LOAMS_ORACLE_URL=http://127.0.0.1:28123/ scripts/house/capture-t29-fixtures.sh
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
dir="$root/fabric/crates/loams-house-engine/tests/fixtures"
url="${LOAMS_ORACLE_URL:-http://127.0.0.1:28123/}"
export LOAMS_ORACLE_AUTH="oracle:${LOAMS_ORACLE_PASSWORD:-oracle}"
version="$(curl -sS -u "$LOAMS_ORACLE_AUTH" "$url" --data-binary 'SELECT version()')"
[[ "$version" == 26.9.2.8 ]] || { echo "oracle is $version, not 26.9.2.8" >&2; exit 1; }
python3 -I - "$url" "$dir" <<'PY'
import base64, json, os, re, sys, urllib.error, urllib.request
url, dir = sys.argv[1:3]
auth = base64.b64encode(os.environ["LOAMS_ORACLE_AUTH"].encode()).decode()

def q(sql, fmt="JSONCompactEachRowWithNamesAndTypes"):
    req = urllib.request.Request(url + "?default_format=" + fmt, data=sql.encode(),
                                 headers={"Authorization": "Basic " + auth})
    try:
        return True, urllib.request.urlopen(req).read().decode()
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        m = re.match(r"Code: (\d+)\.", body)
        return False, int(m.group(1)) if m else body

with open(os.path.join(dir, "t29_oracle.jsonl"), "w") as f:
    for line in open(os.path.join(dir, "t29_queries.sql"), encoding="utf-8"):
        sql = line.rstrip("\n")
        if not sql or sql.startswith("--"):
            continue
        ok, out = q(sql)
        rec = {"query": sql, "output": out} if ok else {"query": sql, "error": out}
        f.write(json.dumps(rec, ensure_ascii=False) + "\n")

# An AggregatingMergeTree table as the House stores it (R9.14): three inserts,
# never merged, read as they are. Its columns are the gate applications' states.
setup = [
    "DROP TABLE IF EXISTS t29_amt",
    "CREATE TABLE t29_amt (k String, c AggregateFunction(count), u AggregateFunction(uniq, String), "
    "s AggregateFunction(sum, UInt64), mn AggregateFunction(min, DateTime), mx AggregateFunction(max, DateTime), "
    "a AggregateFunction(argMax, String, DateTime64(3)), q AggregateFunction(quantiles(0.5, 0.9, 0.99), Float64), "
    "g AggregateFunction(groupArray, UInt32), am AggregateFunction(argMin, String, DateTime)) "
    "ENGINE = AggregatingMergeTree ORDER BY k SETTINGS min_bytes_for_wide_part = 0",
    "SYSTEM STOP MERGES t29_amt",
]
for i in range(3):
    setup.append(
        "INSERT INTO t29_amt SELECT ['web', 'app', 'api'][1 + number % 3] AS k, countState(), "
        f"uniqState(toString(cityHash64(number, {i}) % 50)), sumState(number * {i + 1}), "
        f"minState(toDateTime('2026-03-01 00:00:00', 'UTC') + number * {7 + i}), "
        f"maxState(toDateTime('2026-03-01 00:00:00', 'UTC') + number * {7 + i}), "
        f"argMaxState(concat('v', toString(number)), toDateTime64('2026-03-01 00:00:00', 3, 'UTC') + toIntervalMillisecond(number * {13 + i})), "
        f"quantilesState(0.5, 0.9, 0.99)(toFloat64(number) / {i + 2}), "
        f"groupArrayState(toUInt32(number * {i + 1})), "
        f"argMinState(concat('m', toString(number)), toDateTime('2026-03-01 00:00:00', 'UTC') + number * {3 + i}) "
        f"FROM numbers({200 + 100 * i}) GROUP BY k")
for s in setup:
    ok, out = q(s, "TSV")
    if not ok:
        sys.exit(f"{s}: {out}")
_, cols = q("SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 't29_amt' ORDER BY position", "JSONCompact")
cols = json.loads(cols)["data"]
names = [c[0] for c in cols]
select = ", ".join(n if t == "String" else f"hex({n})" for n, t in cols)
_, rows = q(f"SELECT {select} FROM t29_amt ORDER BY k, hex(u)", "JSONCompactEachRow")
reads = [
    "SELECT k, countMerge(c), uniqMerge(u), sumMerge(s), minMerge(mn), maxMerge(mx), argMaxMerge(a), quantilesMerge(0.5, 0.9, 0.99)(q), argMinMerge(am) FROM t29_amt GROUP BY k ORDER BY k",
    "SELECT countMerge(c), uniqMerge(u), sumMerge(s), minMerge(mn), maxMerge(mx), argMaxMerge(a), argMinMerge(am) FROM t29_amt",
    "SELECT k, finalizeAggregation(u), finalizeAggregation(s), finalizeAggregation(q) FROM t29_amt ORDER BY k, finalizeAggregation(s)",
    "SELECT k, length(groupArrayMerge(g)), arraySort(groupArrayMerge(g))[1] FROM t29_amt GROUP BY k ORDER BY k",
    "SELECT count(), count(u) FROM t29_amt",
    "SELECT k, finalizeAggregation(uniqMergeState(u)), finalizeAggregation(argMaxMergeState(a)) FROM t29_amt GROUP BY k ORDER BY k",
]
answers = []
for r in reads:
    ok, out = q(r)
    answers.append({"query": r, "output": out} if ok else {"query": r, "error": out})
with open(os.path.join(dir, "t29_amt.jsonl"), "w") as f:
    f.write(json.dumps({"columns": cols}) + "\n")
    f.write(json.dumps({"rows": [json.loads(l) for l in rows.splitlines() if l]}) + "\n")
    for a in answers:
        f.write(json.dumps(a, ensure_ascii=False) + "\n")
q("DROP TABLE IF EXISTS t29_amt", "TSV")
PY
echo "captured from clickhouse-server $version"
