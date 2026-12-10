#!/usr/bin/env bash
# The nightly, on this machine (owner, 2026-10-28: "do not run nightly in ci
# only local"). It runs the nightly-only Rust suites, one leg at a time,
# each heavy step through the shared build-slot limiter, and writes JUnit and
# a results JSON per leg.
#
#   scripts/nightly/run-local.sh                    # every leg
#   scripts/nightly/run-local.sh --legs sim,git-seeds
#   scripts/nightly/run-local.sh --list             # the legs and what they run
#   scripts/nightly/run-local.sh --results DIR      # default: target/nightly/<date>-<commit>
#
# Environment:
#   LOAMS_BUILDSLOT   the limiter (default: ~/Documents/Ostriumlabs/loams-wt/.he0-shared/buildslot.sh
#                     when it exists, else none); every heavy step runs under it
#   CARGO_BUILD_JOBS  cargo's parallelism (default 4)
#   NIGHTLY_LABEL     the summary's run label (default "local run <date> <commit>")
#   NIGHTLY_BENCHSLOT opt-in: a bench lock (e.g. .he0-shared/benchslot.sh); each
#                     leg's execution phase (not its build) runs under
#                     `<lock> dx0-nightly <cmd>`, one leg per hold, so legs
#                     interleave with benchmark runs instead of skewing them
#
# Results: <results>/<leg>/ holds the leg's JUnit, logs and
# leg.exit; <results>/summary.json lists every leg with its exit status,
# duration and JUnit files. The exit status is non-zero when any leg failed.
# Guide: docs/guides/nightly-local.md. Timer: deploy/nightly/.
set -uo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"
DATE=$(date -u +%F)
SHA=$(git rev-parse --short=9 HEAD 2>/dev/null || echo unknown)
RESULTS="$ROOT/target/nightly/$DATE-$SHA"
LEGS=all
export CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-4}
SLOT=${LOAMS_BUILDSLOT:-$HOME/Documents/Ostriumlabs/loams-wt/.he0-shared/buildslot.sh}
[ -x "$SLOT" ] || SLOT=
BENCH=${NIGHTLY_BENCHSLOT:-}
if [ -n "$BENCH" ] && [ ! -x "$BENCH" ]; then echo "run-local.sh: NIGHTLY_BENCHSLOT=$BENCH is not executable" >&2; exit 2; fi

# --- The legs ------------------------------------------------------------------
# name | kind | command [| build]. The optional build phase (compiling, no
# measurement) runs first under the build-slot limiter only. `cargo` legs are
# the nightly-only Rust suites of ci.yml and gt1-nightly.yml (the rest of the
# GitHub nightly re-ran the per-PR workflows, which the local runners already
# run on every PR).
LEG_TABLE=$(cat <<'EOF'
sim|cargo|SIM_SEEDS=1000 cargo test -p loams-sim --release --locked --test it sim::|cargo test -p loams-sim --release --locked --test it --no-run
tail-merge|cargo|TAIL_PROP_CASES=256 cargo test -p loams-query --release --locked --test it tail_vs_rebuild::|cargo test -p loams-query --release --locked --test it --no-run
git-seeds|cargo|LOAMS_GIT_LIN_SEEDS=1024 cargo test -p loams-git --locked --test linearizable|cargo test -p loams-git --locked --test linearizable --no-run
EOF
)

usage() { sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'; }

# Internal: the bench lock re-enters this script to take a build slot.
if [ "${1:-}" = --_slot ]; then
  shift
  if [ -x "$SLOT" ]; then exec "$SLOT" "$@"; else exec "$@"; fi
fi

while [ $# -gt 0 ]; do
  case $1 in
    --legs) LEGS=$2; shift 2 ;;
    --results) RESULTS=$2; shift 2 ;;
    --list) echo "$LEG_TABLE" | awk -F'|' '{ printf "%-14s %-8s %s\n", $1, $2, $3 }'; exit 0 ;;
    -h | --help) usage; exit 0 ;;
    *) echo "run-local.sh: unknown argument $1" >&2; usage >&2; exit 2 ;;
  esac
done
case $RESULTS in /tmp/*) echo "run-local.sh: not under /tmp (a small RAM tmpfs here)" >&2; exit 2 ;; esac
LABEL=${NIGHTLY_LABEL:-local run $DATE $SHA}
mkdir -p "$RESULTS"

selected() { [ "$LEGS" = all ] || [[ ",$LEGS," == *",$1,"* ]]; }
slot() { if [ -n "$SLOT" ]; then "$SLOT" "$@"; else "$@"; fi; }
# exec_slot: the execution phase; with NIGHTLY_BENCHSLOT, waits for the bench
# lock first (one leg per hold), then for a build slot.
exec_slot() { if [ -n "$BENCH" ]; then "$BENCH" dx0-nightly "$0" --_slot "$@"; else slot "$@"; fi; }
log() { printf '%s %s\n' "$(date -u +%H:%M:%S)" "$*"; }

# --- Running a leg -------------------------------------------------------------
SUMMARY="$RESULTS/summary.jsonl"
: >"$SUMMARY"
failed=0

run_leg() {
  local name=$1 kind=$2 cmd=$3 build=${4:-} dir rc t0 t1
  dir="$RESULTS/$name"
  rm -rf "$dir"
  mkdir -p "$dir"
  log "---- $name ($kind): $cmd"
  t0=$(date +%s)
  rc=0
  if [ -n "$build" ]; then
    ( slot bash -c "set -e; cd '$ROOT'; $build" ) >"$dir/build.log" 2>&1 || rc=$?
  fi
  if [ "$rc" = 0 ]; then
    ( exec_slot bash -c "set -e; cd '$ROOT'; $cmd" ) >"$dir/leg.log" 2>&1
    rc=$?
  else
    cp "$dir/build.log" "$dir/leg.log"
  fi
  # One JUnit case per leg.
  python3 - "$dir/$name.junit.xml" "nightly-$name" "$name" "$rc" "$dir/leg.log" <<'PY'
import sys
from xml.sax.saxutils import escape, quoteattr
out, suite, case, rc, log = sys.argv[1:6]
failed = rc != "0"
body = ""
if failed:
    tail = "".join(open(log, encoding="utf-8", errors="replace").readlines()[-20:])
    body = f'<failure message="exit {rc}">{escape(tail)}</failure>'
with open(out, "w", encoding="utf-8") as f:
    f.write('<?xml version="1.0" encoding="UTF-8"?>\n')
    f.write(f'<testsuite name={quoteattr(suite)} tests="1" failures="{int(failed)}">'
            f'<testcase name={quoteattr(case)}>{body}</testcase></testsuite>\n')
PY
  t1=$(date +%s)
  echo "$rc" >"$dir/leg.exit"
  python3 - "$SUMMARY" "$name" "$kind" "$cmd" "$rc" "$((t1 - t0))" "$dir" <<'PY'
import json, pathlib, sys
summary, name, kind, cmd, rc, secs, d = sys.argv[1:8]
junit = sorted(str(p.relative_to(pathlib.Path(d).parent)) for p in pathlib.Path(d).glob("*.junit.xml"))
with open(summary, "a", encoding="utf-8") as f:
    f.write(json.dumps({"leg": name, "kind": kind, "command": cmd, "exit": int(rc),
                        "seconds": int(secs), "junit": junit}) + "\n")
PY
  if [ "$rc" = 0 ]; then log "ok   $name ($((t1 - t0)) s)"; else log "FAIL $name (exit $rc, $((t1 - t0)) s; $dir/leg.log)"; failed=1; fi
}

log "local nightly: $LABEL; results in $RESULTS; limiter ${SLOT:-none}; bench lock ${BENCH:-none}; CARGO_BUILD_JOBS=$CARGO_BUILD_JOBS"
while IFS='|' read -r -u 3 name kind cmd build; do
  [ -n "$name" ] || continue
  selected "$name" || continue
  # stdin from /dev/null: compose and the suites read stdin, and would
  # otherwise swallow the rest of the leg table (the first local run stopped
  # after one leg).
  run_leg "$name" "$kind" "$cmd" "$build" </dev/null
done 3<<<"$LEG_TABLE"

# --- The results ---------------------------------------------------------------
python3 - "$SUMMARY" "$RESULTS/summary.json" "$LABEL" "$SHA" "$DATE" <<'PY'
import json, sys
legs = [json.loads(l) for l in open(sys.argv[1], encoding="utf-8") if l.strip()]
out = {"label": sys.argv[3], "commit": sys.argv[4], "date": sys.argv[5], "legs": legs,
       "failed": [l["leg"] for l in legs if l["exit"] != 0]}
json.dump(out, open(sys.argv[2], "w", encoding="utf-8"), indent=1)
print(f"summary: {len(legs)} legs, {len(out['failed'])} failed: {', '.join(out['failed']) or 'none'}")
PY
rm -f "$SUMMARY"

exit "$failed"
