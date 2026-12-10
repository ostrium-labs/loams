"""Stage the pinned Cohere corpus, exact truth, and Loams upload for this run."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
from itertools import islice
import json
import os
from pathlib import Path
import runpy
import time
from types import SimpleNamespace

import numpy as np
import orjson

ROWS = 1_000_000
DIM = 1024
N_QUERIES = 256
QUERY_STRIDE = 101
TOTAL_VECTORS = ROWS + N_QUERIES * QUERY_STRIDE
ROOT = Path(os.environ["LOAMS_BENCH_RUN_DIR"]).resolve()
DRIVER = Path(__file__).with_name("run.py")


def synthetic():
    rng = np.random.default_rng(20261210)
    centroids = rng.standard_normal((1024, DIM), dtype=np.float32)
    vectors = np.lib.format.open_memmap(ROOT / "vectors.staging.npy", mode="w+",
                                       dtype=np.float32, shape=(TOTAL_VECTORS, DIM))
    for start in range(0, len(vectors), 8192):
        end = min(start + 8192, len(vectors))
        cluster_ids = rng.integers(len(centroids), size=end - start)
        noise = rng.standard_normal((end - start, DIM), dtype=np.float32)
        rows = centroids[cluster_ids] + noise * 0.60
        vectors[start:end] = rows / np.linalg.norm(rows, axis=1, keepdims=True)
    vectors.flush()
    del vectors
    (ROOT / "vectors.staging.npy").rename(ROOT / "vectors.npy")
    (ROOT / "source-files.json").write_text(json.dumps({
        "generator": "clustered Gaussian", "seed": 20261210,
        "clusters": len(centroids), "noise_sigma": 0.60, "query_stride": QUERY_STRIDE,
    }) + "\n")
    print(f"Staged {ROWS:,} indexed vectors and {N_QUERIES} held-out queries.", flush=True)


def truth():
    vectors = np.load(ROOT / "vectors.npy", mmap_mode="r")
    queries = vectors[ROWS::QUERY_STRIDE]
    unit_queries = (queries / np.linalg.norm(queries, axis=1, keepdims=True)).T.copy()
    buckets = (np.arange(N_QUERIES) * 37) % 100
    indices = np.empty((2, N_QUERIES, 10), dtype=np.int64)
    distances = np.empty((2, N_QUERIES, 10), dtype=np.float32)
    for start in range(0, ROWS, 8192):
        chunk = vectors[start:min(ROWS, start + 8192)]
        scores = (chunk @ unit_queries) / np.linalg.norm(chunk, axis=1)[:, None]
        ids = np.arange(start + 1, start + len(chunk) + 1)
        filtered_scores = np.where(ids[:, None] % 100 == buckets, scores, -np.inf)
        for mode, group in enumerate((scores, filtered_scores)):
            previous = distances[mode]
            positions = np.argpartition(group, -10, axis=0)[-10:].T
            scores_local = np.take_along_axis(group.T, positions, axis=1)
            if start == 0:
                distances[mode] = scores_local
                indices[mode] = ids[positions]
                continue
            candidate_ids = np.concatenate((indices[mode], ids[positions]), axis=1)
            candidate_scores = np.concatenate((previous, scores_local), axis=1)
            best = np.argpartition(candidate_scores, -10, axis=1)[:, -10:]
            distances[mode] = np.take_along_axis(candidate_scores, best, axis=1)
            indices[mode] = np.take_along_axis(candidate_ids, best, axis=1)
    driver = runpy.run_path(str(DRIVER))
    for mode, label in enumerate(("unfiltered", "filter-1pct")):
        with (ROOT / f"{label}-queries.jsonl").open("w") as q, (ROOT / f"{label}-truth.jsonl").open("w") as t:
            for offset, vector in enumerate(queries):
                query = {"vector": vector.tolist()}
                if mode:
                    query["bucket"] = str(buckets[offset])
                encoded = driver["encoded"](query)
                q.write(encoded.decode() + "\n")
                gold = {"query_sha256": hashlib.sha256(encoded).hexdigest(),
                        "ids": sorted(indices[mode, offset].tolist())}
                t.write(json.dumps(gold) + "\n")
    print(f"Exact cosine ground truth computed for {N_QUERIES} queries in each workload.", flush=True)


def upload(namespace, start, workers, batch):
    driver = runpy.run_path(str(DRIVER))
    api = driver["Api"](SimpleNamespace(engine="loams", namespace=namespace, timeout=300,
                                       loams_url="http://127.0.0.1:28291"))
    api.rpc.__func__.__globals__["encoded"] = lambda value: orjson.dumps(
        value, option=orjson.OPT_SERIALIZE_NUMPY)
    vectors = np.load(ROOT / "vectors.npy", mmap_mode="r")
    if start == 0:
        try:
            api.rpc("CollectionService/GetCollection", {"namespace": namespace, "collection": "docs"})
        except RuntimeError as error:
            if "HTTP 404" not in str(error):
                raise
            api.create(DIM)

    def write(offset):
        last = min(ROWS, offset + batch)
        rows = [{"id": i + 1, "bucket": str((i + 1) % 100), "vector": np.asarray(vectors[i])}
                for i in range(offset, last)]
        for attempt in range(6):
            try:
                api.write(rows)
                return len(rows)
            except RuntimeError as error:
                if "HTTP 429" not in str(error) and "HTTP 503" not in str(error):
                    raise
                if attempt == 5:
                    raise
                time.sleep(2 ** attempt)

    offsets = iter(range(start, ROWS, batch))
    count = start
    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        while wave := list(islice(offsets, workers * 4)):
            count += sum(pool.map(write, wave))
            checkpoint = ROOT / "upload-checkpoint.tmp"
            checkpoint.write_text(str(count) + "\n")
            checkpoint.replace(ROOT / "upload-checkpoint.txt")
            if count == ROWS or count // 10_000 > (count - len(wave) * batch) // 10_000:
                print(f"{count:,}/{ROWS:,} acknowledged, {(count - start) / (time.monotonic() - started):.1f} rows/s", flush=True)
    (ROOT / "ingestion.json").write_text(json.dumps({"acknowledged": count, "start": start,
                                                    "seconds": time.monotonic() - started,
                                                    "workers": workers, "batch": batch}) + "\n")


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("action", choices=("synthetic", "truth", "upload"))
parser.add_argument("--namespace", default="parity1m")
parser.add_argument("--start", type=int, default=0)
parser.add_argument("--workers", type=int, default=4)
parser.add_argument("--batch", type=int, default=250)
args = parser.parse_args()
if args.action == "synthetic":
    ROOT.mkdir(parents=True, exist_ok=True)
    synthetic()
elif args.action == "truth":
    truth()
else:
    upload(args.namespace, args.start, args.workers, args.batch)
