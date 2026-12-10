# Loams one-million-vector benchmark

The workload contains one million synthetic, clustered 1,024-dimensional float32 vectors with cosine distance and 100 equally sized buckets. Each query workload uses 256 held-out vectors and independent, batched exact cosine top-10 results. The filtered workload searches one bucket per query. The generator uses seed 20261210 and the vector file's SHA-256 is `f5031d9ebdd0f5d3fca6e73e32f0afbd98c62e066fa9c3a301f846c3564e0226`.

The run uses local folder storage on one node and sends Connect requests over loopback. The timed query runs use eight scheduled requests per second for 180 seconds per scenario. Loams' HNSW and durable Lance IVF paths are exercised separately. With HNSW disabled, the OS and range caches can still be warm. The local run has no live Turbopuffer measurement.

The upload resumed at a 176,000-row checkpoint with split merging and Lance compaction disabled and the link batch limit raised from 4,096 to 10,000 rows. This limited additional retained copies on the test volume. The durable and hot vector index settings stayed at their defaults. The input staging file was removed after the collection committed all one million rows. The seed and generator reproduce it.

`workload.py` generates the vectors and truth. `run-local.sh` starts the patched release, uploads the corpus, waits for index readiness, and writes the result JSON to this directory. `base-commit.txt`, `tested-engine.diff`, and `loams.sha256` identify the tested build.

## Results

The Intel Core Ultra 5 225H host had 15 GiB of RAM. All three trials completed 1,440 requests with zero errors. Each trial used 8 queries per second and returned ten distinct hits per query. The HNSW artifact held and covered all 1,000,000 points. Building and publishing it took about 15 minutes.

| Scenario | p50 | p95 | p99 | Recall@10 |
|---|---:|---:|---:|---:|
| [Warm HNSW, unfiltered](results/unfiltered-warm.json) | 16.7 ms | 52.1 ms | 75.1 ms | 99.0% |
| [Warm HNSW, 1% filter](results/filter-1pct-warm.json) | 57.4 ms | 516.2 ms | 606.2 ms | 99.5% |
| [Lance IVF with HNSW disabled](results/unfiltered-no-hot.json) | 100.4 ms | 165.2 ms | 5,246.9 ms | 57.2% |

The Lance IVF trial started after the durable index committed, before the HNSW build and the separate warmup used for the HNSW trials. Turbopuffer's published warm figures are 14 ms p50 and 27 ms p99 at eight queries per second on a separate 10-million-vector workload. A head-to-head comparison remains open. [Turbopuffer benchmark](https://turbopuffer.com/)

## Reproduce the run

From the repository root, create a separate worktree for the recorded engine
revision, apply the measured optimization, and build only the release binary.
Use a working volume with room for the test database and the HNSW build's
temporary files. The HNSW build directory reached about 13 GiB during this run.

```sh
bench="$PWD/docs/benchmarks/2026-12-10-vector-1m"
git worktree add --detach ../loams-vector-1m-engine "$(cat "$bench/base-commit.txt")"
git -C ../loams-vector-1m-engine apply --unidiff-zero "$bench/tested-engine.diff"
cargo build --manifest-path ../loams-vector-1m-engine/Cargo.toml --release --locked -p loams
```

Use NumPy 2.5.5 and orjson 3.13.0 in the benchmark Python environment. Set
`LOAMS_BENCH_RUN_DIR` to a fresh output directory on the benchmark volume
and `LOAMS_BENCH_BINARY` to the release executable in your Cargo target
directory. The reproduction script applies the final compaction and link
batch settings from the start.

```sh
export LOAMS_BENCH_RUN_DIR="$PWD/loams-vector-1m-output"
export LOAMS_BENCH_BINARY="/path/to/cargo-target/release/loams"
export LOAMS_BENCH_PYTHON=python3

OPENBLAS_NUM_THREADS=2 "$LOAMS_BENCH_PYTHON" "$bench/workload.py" synthetic
OPENBLAS_NUM_THREADS=2 "$LOAMS_BENCH_PYTHON" "$bench/workload.py" truth
bash "$bench/run-local.sh"
```

The script runs the patched binary on loopback port 28291 against its own
local data directory. The earlier [10,000-document run](https://github.com/ostrium-labs/loams/pull/1713)
used a different corpus and query suite.
