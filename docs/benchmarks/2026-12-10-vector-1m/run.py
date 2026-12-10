#!/usr/bin/env python3
"""Run the same vector corpus and query workload against Loams and Turbopuffer."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import gzip
import hashlib
import http.client
from itertools import islice
import json
import math
import os
from pathlib import Path
import re
import sys
import threading
import time
from urllib.parse import urlsplit


TOP_K = 10


def encoded(value):
    return json.dumps(value, separators=(",", ":"), allow_nan=False).encode()


def read_rows(path, dim):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as source:
        for line, raw in enumerate(source, start=1):
            row = json.loads(raw)
            if len(row["vector"]) != dim:
                raise ValueError(f"{path}:{line}: expected a {dim}-dimensional vector")
            yield row


class Api:
    def __init__(self, args):
        self.loams = args.engine == "loams"
        self.namespace = args.namespace
        self.collection = "docs"
        self.headers = {"Content-Type": "application/json"}
        self.local = threading.local()
        self.timeout = args.timeout
        if self.loams:
            self.url = urlsplit(args.loams_url)
            self.headers["Connect-Protocol-Version"] = "1"
            token = os.getenv("LOAMS_BENCH_TOKEN")
        else:
            region = os.environ["TURBOPUFFER_REGION"]
            if not re.fullmatch(r"[a-z0-9-]+", region):
                raise ValueError("invalid TURBOPUFFER_REGION")
            self.url = urlsplit(f"https://{region}.turbopuffer.com")
            token = os.environ["TURBOPUFFER_API_KEY"]
        if token:
            self.headers["Authorization"] = f"Bearer {token}"
        self.vendor_path = f"/v2/namespaces/{self.namespace}"

    def request(self, method, path, body=None, headers=None):
        conn = getattr(self.local, "conn", None)
        if conn is None:
            factory = (http.client.HTTPSConnection if self.url.scheme == "https"
                       else http.client.HTTPConnection)
            conn = factory(self.url.hostname, self.url.port, timeout=self.timeout)
            self.local.conn = conn
        try:
            conn.request(method, path, body, self.headers | (headers or {}))
            response = conn.getresponse()
            raw = response.read()
        except (OSError, http.client.HTTPException):
            conn.close()
            raise
        data = json.loads(raw)
        if response.status < 200 or response.status >= 300:
            raise RuntimeError(f"{method} {path}: HTTP {response.status}: {str(data)[:350]}")
        return data

    def rpc(self, method, body, headers=None):
        return self.request("POST", f"/loams.collection.v1.{method}", encoded(body), headers)

    def create(self, dim):
        if self.loams:
            self.rpc("NamespaceService/CreateNamespace", {"namespace": self.namespace})
            self.rpc("CollectionService/CreateCollection", {
                "namespace": self.namespace, "name": self.collection,
                "schema": {
                    "fields": [{"name": "bucket", "source_path": "bucket",
                                "kind": "keyword", "indexed": True, "fast": True}],
                    "vectors": [{"name": "embedding", "dim": dim, "distance": "cosine"}],
                    "dynamic": "ignore",
                },
            })

    def write(self, rows):
        if self.loams:
            ops = [{"upsert": {
                "id": {"uint": str(row["id"])},
                "source": {"bucket": row["bucket"]},
                "vectors": {"embedding": row["vector"]},
            }} for row in rows]
            answer = self.rpc("DocumentService/WriteDocuments", {
                "namespace": self.namespace, "collection": self.collection, "ops": ops,
            })
            if len(answer["results"]) != len(rows):
                raise RuntimeError("Loams did not acknowledge every write")
            return
        answer = self.request("POST", self.vendor_path, encoded({
            "upsert_columns": {key: [row[key] for row in rows]
                               for key in ("id", "vector", "bucket")},
            "distance_metric": "cosine_distance",
            "schema": {"id": "uint", "bucket": {"type": "string", "filterable": True}},
        }))
        if answer["rows_upserted"] != len(rows):
            raise RuntimeError("Turbopuffer did not acknowledge every write")

    def metadata(self, expected_rows):
        if self.loams:
            result = self.rpc("CollectionService/GetCollection", {
                "namespace": self.namespace, "collection": self.collection,
            })
            if (int(result.get("liveDocCount", 0)) != expected_rows
                    or int(result.get("linkLagRecords", 0)) != 0):
                raise RuntimeError("Loams has not committed the requested row count or has write lag")
            return {key: result[key] for key in ("liveDocCount", "sizeBytes", "hot")
                    if key in result}
        result = self.request("GET", f"/v1/namespaces/{self.namespace}/metadata")
        if (result["approx_row_count"] != expected_rows
                or result["index"]["status"] != "up-to-date"):
            raise RuntimeError("Turbopuffer row count or index status is not ready")
        return {key: result[key] for key in ("approx_row_count", "approx_logical_bytes", "index")
                if key in result}

    def prepare_query(self, query, mode):
        if self.loams:
            vector = {"field": "embedding", "query": query["vector"], "k": TOP_K}
            if mode == "exact":
                vector["params"] = {"exact": True}
            body = {"namespace": self.namespace, "collection": self.collection,
                    "retrievers": [{"vector": vector}], "limit": TOP_K,
                    "select": {"source": "none"}}
            if "bucket" in query:
                body["filter"] = {"term": {"field": "bucket", "value": query["bucket"]}}
            headers = {"Loams-Hot": "off"} if mode in {"exact", "no-hot"} else {}
            return "/loams.collection.v1.QueryService/Search", encoded(body), headers
        body = {"rank_by": ["vector", "ANN", query["vector"]], "top_k": TOP_K,
                "include_attributes": []}
        if "bucket" in query:
            body["filters"] = ["bucket", "Eq", query["bucket"]]
        return f"{self.vendor_path}/query", encoded(body), {}


def load(api, args):
    rows = islice(read_rows(args.input, args.dim), args.rows)
    digest = hashlib.sha256()
    if args.action == "load":
        api.create(args.dim)
    count = 0
    started = time.monotonic()
    while batch := list(islice(rows, args.batch)):
        for offset, row in enumerate(batch):
            if args.action == "load" and row["id"] != count + offset + 1:
                raise ValueError("load IDs must be contiguous and start at 1")
            digest.update(encoded([row["id"], row["vector"], row["bucket"]]) + b"\n")
        if args.write_rate:
            time.sleep(max(0, started + count / args.write_rate - time.monotonic()))
        api.write(batch)
        count += len(batch)
        if count % max(args.batch, 100_000 // args.batch * args.batch) == 0:
            print(f"{count:,} rows acknowledged", file=sys.stderr, flush=True)
    if count != args.rows:
        raise ValueError(f"expected {args.rows} input rows, read {count}")
    elapsed = time.monotonic() - started
    return {"rows_written": count, "sha256": digest.hexdigest(),
            "seconds": elapsed, "rows_per_second": count / elapsed}


def percentiles(values):
    values = sorted(values)
    return {f"p{p}": round(values[math.ceil(len(values) * p / 100) - 1], 3)
            for p in (50, 90, 95, 99)}


def benchmark(api, args):
    metadata = api.metadata(args.rows)
    queries = list(read_rows(args.input, args.dim))
    if not queries:
        raise ValueError("query file is empty")
    if args.mode == "exact":
        with args.truth.open("x", encoding="utf-8") as output:
            for query in queries:
                path, body, headers = api.prepare_query(query, "exact")
                answer = api.request("POST", path, body, headers)
                ids = [int(hit["pk"]["uint"]) for hit in answer["hits"]]
                if len(set(ids)) != TOP_K:
                    raise RuntimeError("exact query returned fewer than 10 distinct IDs")
                doc = {"query_sha256": hashlib.sha256(encoded(query)).hexdigest(), "ids": ids}
                output.write(json.dumps(doc) + "\n")
        return {"ground_truth": str(args.truth), "queries": len(queries)}

    with args.truth.open(encoding="utf-8") as source:
        truths = [json.loads(line) for line in source]
    prepared = []
    for query, truth in zip(queries, truths, strict=True):
        if truth["query_sha256"] != hashlib.sha256(encoded(query)).hexdigest():
            raise ValueError("ground truth does not match query input")
        ids = set(truth["ids"])
        if len(ids) != TOP_K:
            raise ValueError("each truth row must contain 10 distinct IDs")
        prepared.append((api.prepare_query(query, args.mode), ids))

    def measured(entry, due):
        (path, body, headers), truth = entry
        started = time.monotonic()
        try:
            answer = api.request("POST", path, body, headers)
            elapsed = time.monotonic()
            if api.loams:
                ids = {int(hit["pk"]["uint"]) for hit in answer["hits"]}
            else:
                ids = {int(hit["id"]) for hit in answer["rows"]}
            if len(ids) != TOP_K:
                raise RuntimeError(f"expected 10 distinct results, got {len(ids)}")
            return {"client_ms": (elapsed - started) * 1000,
                    "scheduled_ms": (elapsed - due) * 1000,
                    "recall": len(ids & truth) / TOP_K,
                    "hot_used": answer.get("hotUsed", []),
                    "performance": answer.get("performance", {}),
                    "billing": answer.get("billing", {})}
        except (OSError, RuntimeError, ValueError, KeyError, http.client.HTTPException) as error:
            return {"error": str(error)}

    with ThreadPoolExecutor(max_workers=args.workers) as workers:
        started = time.monotonic()
        futures = []
        for index in range(round(args.qps * args.seconds)):
            due = started + index / args.qps
            time.sleep(max(0, due - time.monotonic()))
            futures.append(workers.submit(measured, prepared[index % len(prepared)], due))
        results = [future.result() for future in futures]
    elapsed = max(args.seconds, time.monotonic() - started)
    successful = [sample for sample in results if "client_ms" in sample]
    errors = Counter(sample["error"] for sample in results if "error" in sample)
    summary = {"rows_expected": args.rows, "dimensions": args.dim, "mode": args.mode,
               "metadata_before": metadata, "target_qps": args.qps, "duration_seconds": elapsed,
               "scheduled_requests": len(results), "distinct_input_queries": len(prepared),
               "successful_qps": len(successful) / elapsed, "errors": errors}
    if successful:
        performance = [sample["performance"] for sample in successful]
        summary.update(
            client_ms=percentiles([sample["client_ms"] for sample in successful]),
            scheduled_ms=percentiles([sample["scheduled_ms"] for sample in successful]),
            recall_at_10=sum(sample["recall"] for sample in successful) / len(successful),
            loams_hot_used=Counter(",".join(sorted(sample["hot_used"])) or "none"
                                   for sample in successful) if api.loams else {},
            vendor_billing_bytes={key: sum(s["billing"].get(key, 0) for s in successful)
                                  for key in {k for s in successful for k in s["billing"]}},
        )
        if not api.loams:
            by_temperature = {}
            for sample in successful:
                temperature = sample["performance"].get("cache_temperature", "unknown")
                by_temperature.setdefault(temperature, []).append(sample)
            summary["by_cache_temperature"] = {
                temperature: {
                    "requests": len(samples),
                    "client_ms": percentiles([sample["client_ms"] for sample in samples]),
                    "recall_at_10": sum(sample["recall"] for sample in samples) / len(samples),
                }
                for temperature, samples in by_temperature.items()
            }
        server_ms = [p["server_total_ms"] for p in performance if "server_total_ms" in p]
        if server_ms:
            summary["server_ms"] = percentiles(server_ms)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("engine", choices=("loams", "turbopuffer"))
    parser.add_argument("action", choices=("load", "write", "query"))
    parser.add_argument("input", type=Path)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--loams-url", default="http://127.0.0.1:28290")
    parser.add_argument("--rows", type=int, default=10_000_000)
    parser.add_argument("--dim", type=int, default=1024)
    parser.add_argument("--batch", type=int, default=250)
    parser.add_argument("--timeout", type=float, default=300)
    parser.add_argument("--mode", choices=("warm", "no-hot", "observe-cache", "exact"),
                        default="warm")
    parser.add_argument("--truth", type=Path)
    parser.add_argument("--qps", type=float, default=8)
    parser.add_argument("--seconds", type=float, default=600)
    parser.add_argument("--workers", type=int, default=32)
    parser.add_argument("--write-rate", type=float, default=0)
    args = parser.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", args.namespace):
        parser.error("namespace must consist of letters, digits, underscores, and hyphens")
    if min(args.rows, args.dim, args.batch, args.workers, args.timeout,
           args.qps, args.seconds) <= 0 or args.write_rate < 0:
        parser.error("sizes, timeout, QPS and duration must be positive")
    if args.action == "query" and (args.truth is None or round(args.qps * args.seconds) < 1):
        parser.error("query requires --truth and a duration and rate that schedule a request")
    if args.engine == "turbopuffer" and args.mode in {"exact", "no-hot"}:
        parser.error("exact and no-hot are Loams modes")
    api = Api(args)
    result = benchmark(api, args) if args.action == "query" else load(api, args)
    print(json.dumps({"engine": args.engine, **result}, indent=2), flush=True)
    return bool(result.get("errors"))


if __name__ == "__main__":
    sys.exit(main())
