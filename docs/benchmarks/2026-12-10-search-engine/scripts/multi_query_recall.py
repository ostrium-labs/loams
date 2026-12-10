#!/usr/bin/env python3
"""Multi-query (100 distinct randomized queries) latency, Recall@10, and Hot vs No-Hot benchmark."""
import http.client
import json
import math
import random
import time
from pathlib import Path

DIM = 128
N_CLUSTERS = 20
N_QUERIES = 100
OUT_DIR = Path(__file__).parent / "data"
OUT_DIR.mkdir(parents=True, exist_ok=True)


def normalize(vec):
    norm = math.sqrt(sum(x * x for x in vec))
    return [round(x / norm, 6) for x in vec] if norm else vec


def gen_queries():
    rng = random.Random(20261210)
    centroids = [normalize([rng.gauss(0.0, 1.0) for _ in range(DIM)]) for _ in range(N_CLUSTERS)]

    rng_q = random.Random(999)
    queries = []
    for i in range(N_QUERIES):
        c = i % N_CLUSTERS
        base = centroids[c]
        qvec = normalize([base[d] + rng_q.gauss(0.0, 0.25) for d in range(DIM)])
        queries.append({
            "cluster": c,
            "vector": qvec,
            "text": f"cluster_{c} term_{rng_q.randint(10, 1999):04d}",
            "category": f"cat_{i % 10}",
            "sparse": {
                "indices": sorted(rng_q.sample(range(5, 2000), 8)),
                "values": [round(rng_q.uniform(0.5, 3.0), 4) for _ in range(8)],
            },
        })
    return queries


def pct(vals, q):
    s = sorted(vals)
    if not s:
        return None
    idx = min(len(s) - 1, math.ceil(q * len(s)) - 1)
    return round(s[idx], 3)


def post_json(conn, path, body, headers=None):
    hdrs = {"Content-Type": "application/json", "Connection": "keep-alive"}
    if headers:
        hdrs.update(headers)
    t0 = time.perf_counter()
    conn.request("POST", path, body=json.dumps(body).encode("utf-8"), headers=hdrs)
    resp = conn.getresponse()
    raw = resp.read()
    ms = (time.perf_counter() - t0) * 1000.0
    if resp.status != 200:
        raise RuntimeError(f"HTTP {resp.status}: {raw[:300]}")
    return ms, json.loads(raw)


def main():
    queries = gen_queries()
    conn = http.client.HTTPConnection("127.0.0.1", 28280, timeout=30)
    path = "/v1/namespaces/searchbench/query"

    post_json(conn, path, {
        "from": "collections.docs",
        "retrieve": [{"vector": {"field": "embedding", "query": queries[0]["vector"], "k": 10}}],
        "limit": 10,
    })

    gt_pks, exact_ms = [], []
    for q in queries:
        ms, res = post_json(conn, path, {
            "from": "collections.docs",
            "retrieve": [{"vector": {"field": "embedding", "query": q["vector"], "k": 10, "exact": True}}],
            "select": ["id"],
            "limit": 10,
        })
        exact_ms.append(ms)
        gt_pks.append([h["pk"] for h in res["hits"]])

    hot_ms, hot_recalls, hot_used_set = [], [], set()
    for q, gt in zip(queries, gt_pks):
        ms, res = post_json(conn, path, {
            "from": "collections.docs",
            "retrieve": [{"vector": {"field": "embedding", "query": q["vector"], "k": 10}}],
            "select": ["id"],
            "limit": 10,
        })
        hot_ms.append(ms)
        hot_used_set.update(res.get("hot_used", []))
        got = [h["pk"] for h in res["hits"]]
        hot_recalls.append(len(set(got) & set(gt)) / max(1, len(gt)))

    cold_ms, cold_recalls, cold_used_set = [], [], set()
    for q, gt in zip(queries, gt_pks):
        ms, res = post_json(conn, path, {
            "from": "collections.docs",
            "retrieve": [{"vector": {"field": "embedding", "query": q["vector"], "k": 10}}],
            "select": ["id"],
            "limit": 10,
        }, headers={"Loams-Hot": "off"})
        cold_ms.append(ms)
        cold_used_set.update(res.get("hot_used", []))
        got = [h["pk"] for h in res["hits"]]
        cold_recalls.append(len(set(got) & set(gt)) / max(1, len(gt)))

    text_hot_ms, text_cold_ms = [], []
    for q in queries:
        ms, _ = post_json(conn, path, {
            "from": "collections.docs",
            "retrieve": [{"text": {"field": "body", "query": q["text"], "k": 10}}],
            "select": ["id"],
            "limit": 10,
        })
        text_hot_ms.append(ms)
        ms_c, _ = post_json(conn, path, {
            "from": "collections.docs",
            "retrieve": [{"text": {"field": "body", "query": q["text"], "k": 10}}],
            "select": ["id"],
            "limit": 10,
        }, headers={"Loams-Hot": "off"})
        text_cold_ms.append(ms_c)

    sparse_ms = []
    for q in queries:
        ms, _ = post_json(conn, path, {
            "collection": "docs",
            "retrievers": [{"sparse": {"field": "sparse_terms", "query": q["sparse"], "k": 10}}],
            "select": {"source": "none"},
            "limit": 10,
        })
        sparse_ms.append(ms)

    hybrid_ms = []
    for q in queries:
        ms, _ = post_json(conn, path, {
            "from": "collections.docs",
            "retrieve": [
                {"vector": {"field": "embedding", "query": q["vector"], "k": 20}},
                {"text": {"field": "body", "query": q["text"], "k": 20}},
            ],
            "fuse": {"method": "rrf", "k": 60},
            "select": ["id"],
            "limit": 10,
        })
        hybrid_ms.append(ms)

    filt_ms = []
    for q in queries:
        ms, _ = post_json(conn, path, {
            "from": "collections.docs",
            "retrieve": [{"vector": {"field": "embedding", "query": q["vector"], "k": 10}}],
            "filter": {"term": {"category": q["category"]}},
            "select": ["id"],
            "limit": 10,
        })
        filt_ms.append(ms)

    summary = {
        "n_queries": N_QUERIES,
        "vector_exact_ms": {"p50": pct(exact_ms, 0.5), "p95": pct(exact_ms, 0.95), "p99": pct(exact_ms, 0.99)},
        "vector_hot_hnsw": {
            "hot_used": sorted(hot_used_set),
            "recall_at_10_mean": round(sum(hot_recalls) / len(hot_recalls), 4),
            "recall_at_10_min": round(min(hot_recalls), 4),
            "p50_ms": pct(hot_ms, 0.5),
            "p95_ms": pct(hot_ms, 0.95),
            "p99_ms": pct(hot_ms, 0.99),
        },
        "vector_durable_no_hot": {
            "hot_used": sorted(cold_used_set),
            "recall_at_10_mean": round(sum(cold_recalls) / len(cold_recalls), 4),
            "recall_at_10_min": round(min(cold_recalls), 4),
            "p50_ms": pct(cold_ms, 0.5),
            "p95_ms": pct(cold_ms, 0.95),
            "p99_ms": pct(cold_ms, 0.99),
        },
        "text_bm25_hot_ms": {"p50": pct(text_hot_ms, 0.5), "p95": pct(text_hot_ms, 0.95), "p99": pct(text_hot_ms, 0.99)},
        "text_bm25_no_hot_ms": {"p50": pct(text_cold_ms, 0.5), "p95": pct(text_cold_ms, 0.95), "p99": pct(text_cold_ms, 0.99)},
        "sparse_idf_ms": {"p50": pct(sparse_ms, 0.5), "p95": pct(sparse_ms, 0.95), "p99": pct(sparse_ms, 0.99)},
        "hybrid_rrf_hot_ms": {"p50": pct(hybrid_ms, 0.5), "p95": pct(hybrid_ms, 0.95), "p99": pct(hybrid_ms, 0.99)},
        "vector_filtered_10pct_ms": {"p50": pct(filt_ms, 0.5), "p95": pct(filt_ms, 0.95), "p99": pct(filt_ms, 0.99)},
    }
    (OUT_DIR / "multi_query_summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
