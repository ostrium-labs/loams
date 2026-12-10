# Loams Search Engine Benchmark & Turbopuffer Comparison (2026-12-10)

Single-node release benchmark of the Loams search engine across Native REST/Connect (`QueryService`), Elasticsearch-compatible REST (`loams-es`), and Qdrant-compatible REST (`loams-qdrant`), plus an architectural comparison against [turbopuffer](https://turbopuffer.com/) and concrete code-level recommendations to match or exceed turbopuffer's performance.

**Scope limits:** Single-node `loams dev` on loopback (`127.0.0.1`), local folder storage, 10,000 clustered documents per collection (128 dimensions), warm hot tier (`H2` HNSW + pinned Tantivy splits + prefetched Lance fragments). Multi-node object-store cold reads, S3 latency, and 10M+ document scaling are not measured here.

---

## 1. Environment & Provenance

| Item | Value |
|---|---|
| Host CPU | Intel Core Ultra 5 225H (14 cores, no SMT) |
| Host RAM | 15 GiB |
| Thermal state (`TCPU`) | 55–84 °C during runs (below 95 °C thermal-throttle gate) |
| Server RSS (after 3×10k collections + suite) | 857,460 KiB (~837 MiB) |
| `loams` binary (`cargo build --release -p loams`) | `0752fa3ae` · sha256 `975b7abfe0f51adca819a1fb05d40eebe35507f83cc0bad763ac01bd4bba37ef` |
| `loams-bench` client (`cargo build --release --locked`) | `5d23636` · sha256 `6a26dc82305b94fafbd6d71a61e47962baab17bfa5ea137f90e51ac48110f933` |

### Corpus & Index State
Three 10,000-document collections (`docs` native, `es_docs`, `qdrant_docs`) seeded with 20 Gaussian-like clusters in 128 dimensions (`cosine`), 16-nnz IDF sparse vectors (`sparse_terms`, native), full-text `title` + `body`, keyword `category` (10 values, 10% selectivity) and `tenant` (100 values, 1% selectivity), and integer `score_bucket`. Using 10,000 documents exceeds `CollectionConfig::default().index_min_rows = 5,000`, so Lance vector indexes, Tantivy splits, and `qdrant-edge` HNSW hot artifacts all built.

Post-warm state on `searchbench/docs` (manifest v22, `live_doc_count = 10,000`, `link_lag_records = 0`):
- `hot.vectors`: `state = "ready"`, `embedding` artifact at v21/v22, `delta_rows = 0`
- `hot.text`: `state = "ready"`, `pinned_splits = 3 / 3`
- `hot.fragments`: `state = "ready"`, `prefetched_bytes = 9,850,576`

---

## 2. Measured Results

### A. Batch Ingestion Throughput (10,000 docs, batch size 250)

| Path | Total Time (s) | Throughput (docs/s) |
|---|---:|---:|
| Native `DocumentService/WriteDocuments` | 11.746 | 851.4 |
| Qdrant `PUT /collections/qdrant_docs/points?wait=true` | 12.338 | 810.5 |
| Elasticsearch `POST /_bulk` | 12.543 | 797.2 |

### B. Multi-Query Latency & Recall@10 (100 distinct queries, `c=1`, keep-alive HTTP)

| Workload | Recall@10 (mean / min) | p50 ms | p95 ms | p99 ms | `hot_used` |
|---|---:|---:|---:|---:|---|
| Dense exact (`exact: true`) | 1.0000 / 1.0000 (GT) | 7.42 | 11.67 | 13.32 | — |
| Dense Hot HNSW | **1.0000 / 1.0000** | 11.09 | 15.21 | 18.15 | `["hnsw"]` |
| Dense No-Hot (`Loams-Hot: off`, Lance IVF) | 0.9210 / 0.6000 | 8.61 | 14.87 | 25.23 | `[]` |
| Dense Filtered 10% (`category`) | — | 8.51 | 12.46 | 15.82 | — |
| Text BM25 Hot | — | 5.20 | 9.67 | 10.08 | — |
| Text BM25 No-Hot | — | 5.44 | 11.74 | 18.06 | — |
| Sparse Vector (IDF) | — | 8.46 | 17.11 | 24.17 | — |
| Hybrid RRF (`k=60`, `k=20`, `limit=10`) | — | 11.91 | 16.35 | 18.24 | — |

### C. Release `loams-bench` Closed-Loop Suite (3 × 3 s reps per concurrency, 0 failures across 117 runs)

Every completed response was correctness-validated by the Rust client before counting toward QPS.

| Scenario | c=1 Med QPS (p50 ms) | c=8 Med QPS (p50 ms) | c=32 Med QPS (p50 / p99 ms) |
|---|---:|---:|---:|
| `text-bm25-rest` | 268.9 (3.37 ms) | 2,155.2 (3.43 ms) | **2,433.5** (12.53 / 28.13 ms) |
| `sparse-vector-rest` | 258.7 (3.52 ms) | 1,669.5 (4.44 ms) | **1,828.8** (16.83 / 34.43 ms) |
| `es-compat-bm25` | 189.5 (4.73 ms) | 1,226.2 (5.61 ms) | **1,415.5** (21.58 / 44.03 ms) |
| `text-filtered-rest` | 93.3 (9.38 ms) | 842.8 (8.62 ms) | **1,100.3** (27.77 / 52.83 ms) |
| `vector-filtered-1pct` | 125.4 (7.53 ms) | **692.2** (9.46 ms) | 645.8 (46.27 / 101.06 ms) |
| `vector-filtered-10pct` | 107.6 (8.94 ms) | **660.2** (10.93 ms) | 627.8 (47.77 / 98.88 ms) |
| `vector-dense-rest-strong` | 88.5 (10.86 ms) | 548.9 (13.95 ms) | **594.9** (51.49 / 103.04 ms) |
| `vector-dense-rest-eventual` | 84.1 (11.91 ms) | 521.8 (14.81 ms) | 486.3 (62.02 / 131.58 ms) |
| `vector-dense-connect` | 78.9 (12.45 ms) | 436.0 (16.57 ms) | 398.1 (76.99 / 156.54 ms) |
| `hybrid-rrf-strong` | 76.9 (12.84 ms) | **283.5** (25.84 ms) | 258.4 (119.30 / 246.78 ms) |
| `hybrid-rrf-eventual` | 77.0 (12.84 ms) | 252.6 (29.09 ms) | 231.1 (134.66 / 288.77 ms) |
| `es-compat-knn` | 73.4 (13.54 ms) | **236.4** (29.20 ms) | 197.6 (153.98 / 324.61 ms) |
| `qdrant-compat-search` | 80.1 (11.99 ms) | **218.0** (31.05 ms) | 197.7 (153.85 / 307.45 ms) |

Raw aggregated JSON is in [`summary.json`](summary.json).

---

## 3. Architectural Assessment vs. Turbopuffer

### Where Loams is structurally strong
1. **Durable vs. Hot Tier separation** ([`03-storage-formats.md`](../../design/03-storage-formats.md), [`04-hot-tier.md`](../../design/04-hot-tier.md)): Immutable Lance + Tantivy splits + roaring delete bitmaps (`OPDB`) on object storage as the sole source of truth, with disposable H0/H1/H2/H3 acceleration.
2. **Immediate write visibility without Lance commit contention** ([`05-query-engine.md`](../../design/05-query-engine.md)): Appends land in `loams-log` and are immediately visible via the H3 in-memory tail (`TailMergeExec` over a unified `RoaringTreemap` row-id space).
3. **Global live-only BM25 & exact scoring invariants** ([`06-search-and-vector.md`](../../design/06-search-and-vector.md)): Cross-split live-only `total_num_docs` / `doc_freq` statistics prevent deleted-doc score skew, and differential tests enforce hot-vs-cold parity.
4. **Broader retrieval surface & open formats**: One engine covers vector, BM25, sparse, filters, RRF/DBSF fusion, Grafeo graph expansion ([`87-loams-search-engine.md`](../../design/87-loams-search-engine.md)), and ES/Qdrant compatibility over open Lance + Tantivy files.

### Where Turbopuffer currently wins
1. **Zero-coordination multi-tenancy**: Turbopuffer coordinates via S3 conditional PUTs directly; Loams relies on `MetaStore` (`openraft` / TiKV / Postgres / DynamoDB) for offset sequencing, manifest CAS, and node leases, which creates a metadata scaling bottleneck at millions of namespaces.
2. **Cold-tier ANN & sparse indexing**: Turbopuffer uses SPFresh/SPANN (~3–4 object-store round trips, incremental split/merge) and FTS v2 block-max posting blocks; Loams uses Lance IVF with periodic full rebuilds and exhaustive candidate scoring for sparse vectors (`SparseExec`).
3. **Query-path & write-path efficiency**: Even on a warm local 10k-doc corpus, single-client dense vector search took `10.86 ms` (`88.5 QPS`) vs. `3.37 ms` (`268.9 QPS`) for BM25 text—because of concrete, fixable hot-path overhead identified below.

---

## 4. Engineering Recommendations to Match or Beat Turbopuffer

Ordered by expected performance impact:

### 1. Stop scanning Lance IVF inside `Durable::hot()` when HNSW already covers durable rows (Critical)
- **Observation**: Unfiltered Hot HNSW (`11.09 ms` p50, `88.5 QPS` at `c=1`) was **slower** than 1%-filtered brute force (`7.53 ms`, `125.4 QPS`), 10%-filtered vector (`8.94 ms`, `107.6 QPS`), and even No-Hot Lance IVF (`8.61 ms`).
- **Root cause**: In [`crates/loams-query/src/exec/ann.rs`](../../../crates/loams-query/src/exec/ann.rs#L661-L665), `Durable::hot()` searches `qdrant-edge` HNSW, fetches all `k2` candidate vectors via `dataset.take_rows`, **and then unconditionally calls `self.index_search(index_name, k, allow_d, Some(hot.covered()), n_d)`** even when `delta_rows == 0` (`hot.covered()` covers 100% of durable rows). `index_search` calls `dataset.open_logical_vector_index` and runs a Lance IVF scan with `Mask::Block(covered)` only to discover zero uncovered rows.
- **Fix**:
  - Short-circuit `index_search` when `hot.covered()` covers all durable rows (or all `allow_d` rows), or track the exact uncovered row-id bitmap and scan only that delta.
  - Keep quantized/f16/raw vectors resident in the hot tier (or `foyer` cache) so final rescoring avoids calling Lance `dataset.take_rows` on `k2` candidates per query.

### 2. Cache opened Tantivy `Index`/`Searcher` instances and `TokenizerManager` across queries
- **Root cause**: In [`crates/loams-query/src/text/splits.rs`](../../../crates/loams-query/src/text/splits.rs#L192-L273), `open_hot` and `snapshot.open_split` reopen every split file from disk/store, re-read and parse `<path>.crc` checksums, rebuild a Tantivy `IndexReader`/`Searcher`, and re-run `loams_quickwit::search::warmup` on **every** BM25, sparse, or filtered query. [`query_tokenizers()`](../../../crates/loams-query/src/text/mod.rs#L49-L66) also allocates and registers a new `TokenizerManager` on every query.
- **Fix**: Cache `Arc<Searcher>` (keyed by immutable `split.ulid` in `moka`, verifying `.crc` once on hot pin/load) and initialize `query_tokenizers()` once in a `OnceLock`. This should push warm BM25/sparse queries from `~3.4 ms` / `2,433 QPS` toward sub-millisecond / 10k+ QPS on a single node.

### 3. Reuse DataFusion `TaskContext` instead of calling `SessionContext::new()` per query
- **Root cause**: [`SearchPlanner::search`](../../../crates/loams-query/src/exec/planner.rs#L524) executes `datafusion::prelude::SessionContext::new().task_ctx()` on **every** search request, re-creating DataFusion's runtime env, catalogs, and built-in function registries.
- **Fix**: Construct one reusable `Arc<TaskContext>` on `SearchPlanner` at startup (or bypass DataFusion `ExecutionPlan` dispatch for single-collection search requests).

### 4. Upgrade sparse scoring and cold-tier vector indexing for object storage
- **Sparse vectors**: [`SparseExec`](../../../crates/loams-query/src/exec/sparse.rs#L130-L180) unions all postings for query indices into a `RoaringBitmap` and decodes `_sparse_w` fast fields for every candidate. Implement the Phase B split-adjacent block-max / MAXSCORE sparse index described in [`06-search-and-vector.md`](../../design/06-search-and-vector.md#L92).
- **Cold & larger-than-RAM vectors**: Replace periodic full Lance IVF rebuilds with SPFresh-style incremental partition split/merge on object storage, and add NVMe-resident ANN (e.g., DiskANN) for collections exceeding node RAM.

### 5. Group-commit WAL writes & reduce per-query metastore coordination
- **Write throughput**: [`CollectionWriter::write`](../../../crates/loams-collection/src/writer.rs#L150-L171) fans every request across 4 partitions and sequences via the metastore (`~300 ms` per 250-doc batch -> ~850 docs/s). Group-commit concurrent appends in `loams-log` and coalesce small batches across partitions before metastore sequencing.
- **Strong-read overhead**: [`Reads::head`](../../../crates/loams-query/src/read.rs#L372-L380) performs a `Consistency::Linearizable` metastore read on every `Strong` query. For read-heavy workloads, surface `AtLeast(token)` / bounded staleness (`eventual`) as the ergonomic default and ensure single-node / leased owners satisfy linearizable watermark checks locally without unnecessary Raft round-trips.

---

## 5. Reproduce

```sh
# 1. Build release binaries
cargo build --release -p loams
cargo build --release --locked --manifest-path ../loams-bench/rust/Cargo.toml

# 2. Start loams dev
loams dev --data-dir /tmp/loams-bench-data \
  --listen 127.0.0.1:28280 \
  --es-listen 127.0.0.1:29200 --es-namespace searchbench \
  --qdrant-listen 127.0.0.1:26333 --qdrant-grpc-listen 127.0.0.1:26334 --qdrant-namespace searchbench \
  --no-flight-sql --no-live --no-durable --no-graph --no-console --hot on \
  --collection-index-poll-interval-ms 1000 --hot-build-poll-interval-ms 1000 \
  --hot-reconcile-interval-ms 1000 --link-batch-interval-ms 500

# 3. Seed 10k docs per collection & warm hot tier
python3 docs/benchmarks/2026-12-10-search-engine/scripts/seed_and_verify.py

# 4. Run 100-query Recall@10 & Hot-vs-No-Hot probe
python3 docs/benchmarks/2026-12-10-search-engine/scripts/multi_query_recall.py

# 5. Generate scenarios.json and run Rust loams-bench
python3 docs/benchmarks/2026-12-10-search-engine/scripts/gen_scenarios.py
loams-bench scenarios.json /tmp/loams-bench-results
```
