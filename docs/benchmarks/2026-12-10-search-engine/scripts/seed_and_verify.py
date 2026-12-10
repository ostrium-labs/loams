#!/usr/bin/env python3
"""Seed 10,000 clustered multi-modal docs into Loams (Native, ES-compat, Qdrant-compat),
wait for Lance + Tantivy + HNSW hot artifacts, and verify queries."""

import json
import math
import random
import time
import urllib.error
import urllib.request
from pathlib import Path

BASE = "http://127.0.0.1:28280"
ES_BASE = "http://127.0.0.1:29200"
QDRANT_BASE = "http://127.0.0.1:26333"
NS = "searchbench"
N_DOCS = 10_000
DIM = 128
N_CLUSTERS = 20
BATCH = 250
OUT_DIR = Path(__file__).parent / "data"
OUT_DIR.mkdir(parents=True, exist_ok=True)


def http_req(method, url, body=None, headers=None, timeout=60):
    data = None
    hdrs = dict(headers or {})
    if body is not None:
        if isinstance(body, (dict, list)):
            data = json.dumps(body).encode("utf-8")
            hdrs.setdefault("Content-Type", "application/json")
        elif isinstance(body, str):
            data = body.encode("utf-8")
        else:
            data = body
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw.strip() else {}
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"{method} {url} -> HTTP {e.code}: {raw[:600]}") from e


def rpc(service, method, payload):
    _, res = http_req(
        "POST",
        f"{BASE}/loams.collection.v1.{service}/{method}",
        payload,
    )
    return res


def normalize(vec):
    norm = math.sqrt(sum(x * x for x in vec))
    if norm == 0.0:
        return vec
    return [round(x / norm, 6) for x in vec]


def generate_corpus():
    rng = random.Random(20261210)
    centroids = []
    for _ in range(N_CLUSTERS):
        v = [rng.gauss(0.0, 1.0) for _ in range(DIM)]
        centroids.append(normalize(v))

    vocab = [f"term_{i:04d}" for i in range(2000)]
    topic_words = [
        ["distributed", "consensus", "raft", "replication", "quorum", "log", "partition"],
        ["vector", "hnsw", "cosine", "embedding", "ann", "quantization", "centroid"],
        ["search", "bm25", "tantivy", "inverted", "posting", "wand", "tokenizer"],
        ["storage", "lance", "parquet", "iceberg", "object", "s3", "compaction"],
        ["graph", "traversal", "vertex", "edge", "cypher", "pagerank", "subgraph"],
    ]

    docs = []
    for i in range(N_DOCS):
        doc_id = i + 1
        cluster = i % N_CLUSTERS
        cat = f"cat_{i % 10}"
        tenant = f"t_{i % 100}"
        bucket = i % 100

        if i == 0:
            vec = [1.0] + [0.0] * (DIM - 1)
            sparse_idx = [0, 1, 2, 3, 10, 20, 30, 40]
            sparse_val = [10.0, 9.5, 8.0, 7.5, 2.0, 1.5, 1.2, 1.0]
            title = "benchmarktarget alpha search engine latency"
            body = (
                "benchmarktarget alpha distributed vector search bm25 hybrid retrieval "
                "object storage hot tier hnsw tantivy lance"
            )
            cat = "cat_0"
            tenant = "t_0"
            bucket = 99
        else:
            base = centroids[cluster]
            vec = normalize([base[d] + rng.gauss(0.0, 0.28) for d in range(DIM)])
            if vec[0] > 0.7:
                vec[0] = -vec[0]
            t_words = topic_words[cluster % len(topic_words)]
            chosen_vocab = rng.sample(vocab[10:], 14)
            title = f"{t_words[0]} {t_words[1]} doc {doc_id} {chosen_vocab[0]}"
            body = " ".join(t_words + chosen_vocab + [f"cluster_{cluster}", cat, tenant])
            s_idx = sorted(rng.sample(range(5, 2000), 16))
            s_val = [round(rng.uniform(0.2, 4.0), 4) for _ in s_idx]
            sparse_idx = s_idx
            sparse_val = s_val

        docs.append({
            "id": doc_id,
            "cluster": cluster,
            "title": title,
            "body": body,
            "category": cat,
            "tenant": tenant,
            "score_bucket": bucket,
            "vec": vec,
            "sparse": {"indices": sparse_idx, "values": sparse_val},
        })
    return docs, centroids


def hot_ready(info):
    hot = info.get("hot", {})
    cols = hot.get("vectors", {}).get("columns", {})
    v_ready = bool(cols) and all(v.get("state") == "ready" for v in cols.values())
    t_ready = hot.get("text", {}).get("state") == "ready"
    return v_ready and t_ready


def main():
    docs, centroids = generate_corpus()
    print(f"Generated {len(docs)} documents (dim={DIM})", flush=True)

    try:
        rpc("NamespaceService", "CreateNamespace", {"namespace": NS})
    except Exception as e:
        print(f"CreateNamespace note: {e}", flush=True)

    schema = {
        "fields": [
            {"name": "title", "source_path": "title", "kind": {"text": {"analyzer": "standard", "positions": True}}, "indexed": True, "fast": False},
            {"name": "body", "source_path": "body", "kind": {"text": {"analyzer": "standard", "positions": True}}, "indexed": True, "fast": False},
            {"name": "category", "source_path": "category", "kind": "keyword", "indexed": True, "fast": True},
            {"name": "tenant", "source_path": "tenant", "kind": "keyword", "indexed": True, "fast": True},
            {"name": "score_bucket", "source_path": "score_bucket", "kind": "i64", "indexed": True, "fast": True},
        ],
        "vectors": [{"name": "embedding", "dim": DIM, "distance": "cosine"}],
        "sparse_vectors": [{"name": "sparse_terms", "modifier": "idf"}],
        "dynamic": "ignore",
        "max_fields": 1000,
    }
    rpc("CollectionService", "CreateCollection", {"namespace": NS, "name": "docs", "schema": schema})

    t0 = time.perf_counter()
    for start in range(0, N_DOCS, BATCH):
        ops = [
            {
                "upsert": {
                    "id": {"uint": str(d["id"])},
                    "source": {
                        "title": d["title"],
                        "body": d["body"],
                        "category": d["category"],
                        "tenant": d["tenant"],
                        "score_bucket": d["score_bucket"],
                    },
                    "vectors": {"embedding": d["vec"]},
                    "sparse_vectors": {"sparse_terms": d["sparse"]},
                }
            }
            for d in docs[start:start + BATCH]
        ]
        rpc("DocumentService", "WriteDocuments", {"namespace": NS, "collection": "docs", "ops": ops})
    ingest_s = time.perf_counter() - t0
    print(f"Native WriteDocuments: {N_DOCS} docs in {ingest_s:.3f}s ({N_DOCS / ingest_s:.1f} docs/s)", flush=True)

    http_req("PUT", f"{BASE}/v1/namespaces/{NS}/collections/docs/hot", {"vectors": True, "text": True, "fragments": True})
    http_req("POST", f"{BASE}/v1/namespaces/{NS}/collections/docs/warm", {})
    t_hot0 = time.perf_counter()
    while time.perf_counter() - t_hot0 < 90:
        _, info = http_req("GET", f"{BASE}/v1/namespaces/{NS}/collections/docs")
        if info.get("live_doc_count", 0) >= N_DOCS and hot_ready(info):
            print(f"docs hot ready in {time.perf_counter() - t_hot0:.2f}s", flush=True)
            break
        time.sleep(0.5)

    es_mapping = {
        "mappings": {
            "properties": {
                "title": {"type": "text"},
                "body": {"type": "text"},
                "category": {"type": "keyword"},
                "tenant": {"type": "keyword"},
                "score_bucket": {"type": "long"},
                "embedding": {"type": "dense_vector", "dims": DIM, "index": True, "similarity": "cosine"},
            }
        }
    }
    http_req("PUT", f"{ES_BASE}/es_docs", es_mapping)
    t_es0 = time.perf_counter()
    for start in range(0, N_DOCS, BATCH):
        lines = []
        for d in docs[start:start + BATCH]:
            lines.append(json.dumps({"index": {"_index": "es_docs", "_id": str(d["id"])}}))
            lines.append(json.dumps({
                "title": d["title"],
                "body": d["body"],
                "category": d["category"],
                "tenant": d["tenant"],
                "score_bucket": d["score_bucket"],
                "embedding": d["vec"],
            }))
        http_req("POST", f"{ES_BASE}/_bulk", "\n".join(lines) + "\n", {"Content-Type": "application/x-ndjson"})
    es_ingest_s = time.perf_counter() - t_es0
    print(f"ES _bulk ingest: {N_DOCS} docs in {es_ingest_s:.3f}s ({N_DOCS / es_ingest_s:.1f} docs/s)", flush=True)
    http_req("PUT", f"{BASE}/v1/namespaces/{NS}/collections/es_docs/hot", {"vectors": True, "text": True, "fragments": True})
    http_req("POST", f"{BASE}/v1/namespaces/{NS}/collections/es_docs/warm", {})

    http_req("PUT", f"{QDRANT_BASE}/collections/qdrant_docs", {"vectors": {"size": DIM, "distance": "Cosine"}})
    http_req("PUT", f"{QDRANT_BASE}/collections/qdrant_docs/index", {"field_name": "category", "field_schema": "keyword"})
    t_q0 = time.perf_counter()
    for start in range(0, N_DOCS, BATCH):
        points = [
            {
                "id": d["id"],
                "vector": d["vec"],
                "payload": {"category": d["category"], "tenant": d["tenant"], "score_bucket": d["score_bucket"]},
            }
            for d in docs[start:start + BATCH]
        ]
        http_req("PUT", f"{QDRANT_BASE}/collections/qdrant_docs/points?wait=true", {"points": points})
    q_ingest_s = time.perf_counter() - t_q0
    print(f"Qdrant upsert: {N_DOCS} points in {q_ingest_s:.3f}s ({N_DOCS / q_ingest_s:.1f} docs/s)", flush=True)
    http_req("PUT", f"{BASE}/v1/namespaces/{NS}/collections/qdrant_docs/hot", {"vectors": True, "text": True, "fragments": True})
    http_req("POST", f"{BASE}/v1/namespaces/{NS}/collections/qdrant_docs/warm", {})

    for col in ["es_docs", "qdrant_docs"]:
        t_w = time.perf_counter()
        while time.perf_counter() - t_w < 90:
            _, info = http_req("GET", f"{BASE}/v1/namespaces/{NS}/collections/{col}")
            if info.get("live_doc_count", 0) >= N_DOCS and hot_ready(info):
                print(f"{col} hot ready in {time.perf_counter() - t_w:.2f}s", flush=True)
                break
            time.sleep(0.5)

    tests = [
        ("native-vector", "POST", f"{BASE}/v1/namespaces/{NS}/query", {
            "from": "collections.docs",
            "retrieve": [{"vector": {"field": "embedding", "query": [1.0] + [0.0] * (DIM - 1), "k": 10}}],
            "limit": 10,
        }),
        ("native-text", "POST", f"{BASE}/v1/namespaces/{NS}/query", {
            "from": "collections.docs",
            "retrieve": [{"text": {"field": "body", "query": "benchmarktarget alpha", "k": 10}}],
            "limit": 10,
        }),
        ("native-sparse", "POST", f"{BASE}/v1/namespaces/{NS}/query", {
            "collection": "docs",
            "retrievers": [{"sparse": {"field": "sparse_terms", "query": {"indices": [0, 1, 2, 3], "values": [10.0, 9.5, 8.0, 7.5]}, "k": 10}}],
            "limit": 10,
        }),
        ("native-hybrid", "POST", f"{BASE}/v1/namespaces/{NS}/query", {
            "from": "collections.docs",
            "retrieve": [
                {"vector": {"field": "embedding", "query": [1.0] + [0.0] * (DIM - 1), "k": 20}},
                {"text": {"field": "body", "query": "benchmarktarget alpha", "k": 20}},
            ],
            "fuse": {"method": "rrf", "k": 60},
            "limit": 10,
        }),
        ("es-bm25", "POST", f"{ES_BASE}/es_docs/_search", {"query": {"match": {"body": "benchmarktarget alpha"}}, "size": 10}),
        ("es-knn", "POST", f"{ES_BASE}/es_docs/_search", {"knn": {"field": "embedding", "query_vector": [1.0] + [0.0] * (DIM - 1), "k": 10, "num_candidates": 50}, "size": 10}),
        ("qdrant-search", "POST", f"{QDRANT_BASE}/collections/qdrant_docs/points/search", {"vector": [1.0] + [0.0] * (DIM - 1), "limit": 10}),
    ]
    for name, method, url, body in tests:
        _, res = http_req(method, url, body)
        print(f"[SMOKE {name}] keys={list(res.keys())}", flush=True)


if __name__ == "__main__":
    main()
