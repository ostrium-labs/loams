# 87 — Loams Search Engine: keyword, vector and graph search in one Docker image

Status: **Approved** · 2026-12-09 (owner: "go ahead"; then "documented warning is fine, go with your default sizes, add bifrost or litellm as ai gateway"). The owner set the direction on 2026-12-09 in conversation:
- "the scope become too large for this project … I am leaning into a Enterprise AI Search engine using our elastic and qdrant compat"
- "build the engine as search engine that is combine of elasticsearch + qdrant + neo4j so engine is the main product it should available as docker image"
- "no need for full compat our REST and gRPC is already there, focus on that"
- Shared server for the company; the desktop app is a client.

Decisions **D2700–D2719** and questions **Q1700–Q1709** use a reserved block. They go into the [decision log](13-decision-log.md) when this design is approved. Plan stub: SE1, written after approval. **This document writes no code.**

This design narrows Loams to search. It supersedes the product scope of the [pitch](00-pitch.md) for everything outside retrieval, graph and permissions. The cut itself is the `cut/enterprise-search` pull request; the pre-cut tree is kept at the tags `archive/main-2026-12-09` and `archive/dev-2026-12-09`.

Companion: [§88](88-enterprise-search.md), the enterprise search product built on this engine.

Markers: **(verify)** means not yet checked against a primary source; **(estimate)** means judged, not measured.

---

## 1. Summary

The Loams engine becomes **the main product**: one self-hosted search engine that does what teams use Elasticsearch, Qdrant and Neo4j for, over **one copy of the data**, shipped as **one Docker image**.

- **Keyword search** (BM25, Tantivy), **vector search** (HNSW, Lance) and **filters**, fused in one query plan. This exists today.
- **Graph**: documents and the entities extracted from them are nodes in a property graph (Grafeo, GQL and Cypher). Graphs linked to collections ([§48](48-loams-graph-production.md), plan GR1) and graph expansion and reranking inside `QueryService/Search` (`expand_spec`, `rerank_spec`) exist today.
- **One native query** that runs keyword, vector, filter and graph steps, plus a per-user permission filter. It extends the existing `QueryService/Search`; the new work is per-document permissions, passages for citations, and server-side embedding.
- **Native REST and gRPC first** (D2700). The existing Elasticsearch- and Qdrant-compatible endpoints stay as they are, as an on-ramp; no new compatibility work. No Neo4j Bolt or Neo4j HTTP API.

## 2. Goals, non-goals, anti-goals

**Goals**
1. `docker run ghcr.io/ostrium-labs/loams` gives a working engine on one machine in under a minute, data in a local folder, with no other service (D2701).
2. The same image scales out against S3, GCS or Azure Blob for a company deployment.
3. One request can: search by keyword and vector, filter, expand 1–2 hops through the graph, and drop anything the caller may not see.
4. Permission filtering inside the engine, so an application cannot forget it (D2705).
5. **v1 size target (D2710):** one server handles up to about 10 million documents and 500 users, with search answers under 300 ms at the 95th percentile (estimate). Scale-out stays phase SE1-F.
6. A documented, versioned native API (`loams.collection.v1` including `QueryService`, `loams.graph.v1`) over gRPC, Connect and REST/JSON, with TypeScript and Python SDKs.

**Non-goals**
- Full Elasticsearch, Qdrant or Neo4j compatibility. The ES and Qdrant endpoints keep working at their current level; gaps are not filled.
- Neo4j wire protocol (Bolt) or Neo4j HTTP API.
- SQL engines, analytics, streams-as-a-product, durable workflows, metering. Cut.

**Anti-goals** (failure even if it works)
- A search that returns a document the caller may not see, under any API, including the ES and Qdrant endpoints.
- An install that needs TiKV, Kafka, Postgres or a second container to answer a first query.
- Three engines in one image that do not share data (writing through one API and not finding it through another).

## 3. What exists today

| Piece | Crate / API | State |
|---|---|---|
| Collections: documents, Lance + Tantivy under one manifest | `loams-collection`, `loams.collection.v1` (`Search`, `WriteDocuments`, `GetDocuments`, `Scan`, …) | Ships in 0.1.4 |
| Hybrid search: BM25 + vectors + filters, RRF fusion, typed query IR, graph expansion (`expand_spec`) and rerank (`rerank_spec`) with a graph-read check | `loams-query` (`expand.rs`), `loams-graph/src/retrieval`, `query.proto` | Ships |
| Passages/chunking, server-side embedding | none; `loams-llm` is not used by the engine yet | **New work** |
| Elasticsearch and Qdrant endpoints | `loams-es`, `loams-qdrant`, `loams-compat` | Ships; kept as is |
| Log: every write lands in the log; consistency tokens | `loams-log` | Ships |
| Exactly-once stream → target apply | `loams-link` | Ships |
| Graph: Grafeo, GQL and Cypher, writes on the log, crash recovery; graphs linked to collections (async, exactly once) | `loams-graph` (`src/link`), `loams.graph.v1` | Ships |
| Metadata without TiKV: built-in Raft over redb | `loams-meta`; `MetaBackend::Raft` is the default for `dev` and `standalone` | Ships |
| Identity sync Zitadel → OpenFGA tuples | `loams-identity-sync`, `loams-authz` | Ships behind the `authz` profile |
| Engine image | `deploy/release/Containerfile.loams` → `ghcr.io/ostrium-labs/loams`: runs `loams standalone`, data in `/var/lib/loams`, health at `/health`, listens on `127.0.0.1:8080`, ES/Qdrant endpoints off unless flagged, storage via `--bucket`, `debian:trixie-slim` base | Ships; not reachable with `-p` as is |

## 4. Design

### 4.1 The image (D2701, D2702)

One image, one process (`loams standalone`, as today), one data directory. The image changes so this works with no flags:

```
docker run -p 8080:8080 -p 9200:9200 -p 6333:6333 -p 6334:6334 \
  -v ./loams-data:/var/lib/loams ghcr.io/ostrium-labs/loams
```

Changes to the image: listen on `0.0.0.0` inside the container; ES and Qdrant endpoints on by default in the image (still off by default for the bare binary); every flag also readable from a `LOAMS_*` environment variable; health stays at `/health`.

| Port | Serves |
|---|---|
| 8080 | Native REST/JSON + Connect + gRPC (one listener, h2c), console at `/ui/`, health at `/health` |
| 9200 | Elasticsearch-compatible endpoints (unchanged) |
| 6333 / 6334 | Qdrant-compatible REST / gRPC (unchanged) |

- **Storage**: `--bucket` (`LOAMS_BUCKET`) defaults to a local folder under `/var/lib/loams`; `s3://…`, `gs://…`, `az://…` for production.
- **Metadata**: built-in `loams-meta` (single-node Raft on redb) by default. TiKV stays an option for large clusters, not a requirement (D2702).
- **Auth**: off by default for a first try, with a loud banner; OIDC with an issuer URL for company deployments; API keys for services. **With auth off, every caller is anonymous and sees only documents whose `_acl` contains `public`**; a connector that writes non-public permissions refuses to start until auth is on (D2708).
- **Scale-out**: same image with `--role=` (query, ingest, compactor) and shared object storage. Single-node first; scale-out in a later phase.
- Multi-arch (amd64, arm64), slim base (distroless if the binary's dependencies allow), non-root, signed with cosign, SBOM attached.
- A Helm chart and a one-file `compose.yaml` (engine + optional Zitadel + OpenFGA) for company installs.

### 4.2 One data model across search and graph (D2703)

A **collection** holds documents. A collection can be **graph-linked**, using the existing graph link (§48, GR1): each document is also a node (label = collection name, key = document id), and the graph holds further nodes and edges (entities, relations) written by applications or by the ingest pipeline (§88).

- The link applies each collection's stream to the graph asynchronously and exactly once. A search that expands into the graph waits until the graph has applied the consistency token of the hits, so expansion never sees a graph older than the documents it starts from. No single-write rework of graph durability.
- Edges between documents and entities carry the source document id, so deleting a document removes its edges.
- One graph per namespace by default; documents in several collections can be linked into it.

### 4.3 The unified query: extending `QueryService/Search` (D2704)

The existing `QueryService/Search` already runs hybrid retrieval, `expand_spec` and `rerank_spec`. It gains: the permission filter (§4.4), server-side embedding of query text, passages with offsets, the subgraph in the response, and a REST shortcut for the common case. A request, as REST:

```jsonc
POST /v1/namespaces/acme/search
{
  "collections": ["github", "slack", "jira"],
  "query": {
    "text": "why did checkout latency spike last week",
    "vector": { "model": "default" },          // embed text server-side, or pass a vector
    "filter": { "updated_at": { "gte": "now-14d" } }
  },
  "fusion": "rrf",
  "expand": { "hops": 1, "edges": ["MENTIONS", "FIXES", "AUTHORED_BY"], "limit": 20 },
  "as": "user:alice@acme.com",                   // only for trusted services; otherwise from the token
  "highlight": true,
  "limit": 10
}
```

Response: ranked **hits** (document, score, per-retriever scores, highlights / passages), the **subgraph** reached by expansion (nodes, edges, which hit led to each), and the **consistency token** read at.

- Plan: keyword + vector + filter (existing hybrid plan) → permission filter → top-k → graph expansion from hits → permission filter on reached nodes → optional rerank.
- `Explain` returns the plan with the cost of each step.
- Graph-only queries remain on `loams.graph.v1.Execute`.
- **New:** server-side embedding through `loams-llm` (configurable provider; local model option), for writes and queries. Callers may still pass vectors.
- **New:** passage chunking as a collection setting (chunk size, overlap); hits return the best passages with offsets, for citations.

### 4.4 Permissions in the engine (D2705, D2706)

Every document and node carries an **access list**: a set of principals (`user:…`, `group:…`, `domain:…`, `public`) stored as an indexed field `_acl`.

- **Search**: the caller's principals (user + groups, resolved from OpenFGA and cached with a short TTL) become a filter `_acl ∈ principals`, pushed into the plan before top-k, so pages are never short and nothing is post-filtered away.
- **Graph** (D2706): every edge and every entity property carries the id of the document it came from, and is visible only if that document is. An entity is visible if at least one of its source documents is, and then shows only the properties and edges from documents the caller can see. Entity-resolution merges are recorded per source document, so a merge learned from a private document is invisible to people who cannot see it. Expansion filters edges by source document with the same principal filter, so there is no per-entity union to keep up to date.
- **Every API path** goes through it, including the ES and Qdrant endpoints: an authenticated caller on those endpoints gets the same filter. Admin and service keys can bypass only with an explicit, logged scope.
- OpenFGA remains the source of truth for group membership; the denormalised `_acl` is what makes filtering fast. Connectors write `_acl` at ingest (§88).
- An audit log records who searched what and which documents were returned (opt-in, retention configurable).

### 4.5 API surface and SDKs (D2707)

- Protobuf is the contract (`proto/loams/{collection,graph,stream}/v1`). gRPC, Connect and REST/JSON (via the existing transcoding) all generated from it.
- Published OpenAPI document and the API reference at loams.dev.
- SDKs: TypeScript and Python only, both generated plus thin hand-written helpers (`client.search(…)`).
- Versioning: `v1` is frozen at 1.0; additive changes only within `v1`.

### 4.6 AI gateway: Bifrost (D2709)

Every model call the server makes (query and document embeddings, reranking, entity extraction in §88) goes through an **AI gateway**, so a company sets provider keys, budgets, fallbacks, caching and logging in one place.

- **Bifrost** (`maximhq/bifrost`), run as a companion container in the company `compose.yaml` and Helm chart. `loams-llm` already speaks OpenAI-compatible HTTP and Anthropic Messages, so the engine points its base URL at Bifrost with no new client code.
- Optional: without a gateway, `loams-llm` calls a provider or a local Ollama directly, as today.
- Employees' agent CLIs may also be pointed at the same gateway (Claude Code via `ANTHROPIC_BASE_URL`, Codex and opencode via a custom OpenAI-compatible provider); documented, not enforced.
- Why Bifrost over LiteLLM: one Go binary with low overhead and no database needed to start; LiteLLM is Python and needs Postgres for keys and budgets. Both expose an OpenAI-compatible API, so switching later is a URL change. Licence and image provenance checked before bundling (verify).

### 4.7 Console

The engine serves the web console at `/ui/`: collections, documents, a query playground for the unified query (with the plan from `Explain`), a graph view of expansion results, and connector status (from §88). This is the same UI the desktop app shows on its browse pages (§88 §4.5).

## 5. Approaches considered

**Where the graph lives.**
1. **Graph in the same engine, linked to collections** (chosen, D2703). One log, one consistency token, one permission model. Builds on `loams-graph`, which already writes on the log.
2. Separate graph service next to search. Simpler to build; two copies of truth, two permission paths, joins in application code — the problem this product exists to remove.
3. Graph as edges stored in collections only (no graph engine). Cheap, but no Cypher/GQL and multi-hop gets slow.

**Compatibility.**
1. **Native API first, ES/Qdrant endpoints kept as is** (chosen, owner, D2700).
2. Full ES + Qdrant + Neo4j compatibility. Large, never finished, and it makes the native query second-class.

**Graph permissions.**
1. **Filter each edge and property by its source document** (chosen, D2706). No leak through entity properties or merges; no union to maintain for heavily mentioned entities.
2. An entity visible to anyone who can see any document mentioning it, with all its properties. Simple; leaks facts learned from private documents.

**Permission filtering.**
1. **Denormalised `_acl` field + OpenFGA for groups** (chosen, D2705). Fast, filter before top-k.
2. Check each hit against OpenFGA after search. Simple; short pages, slow, and leaks counts.

## 6. Phases (plan SE1)

1. **SE1-A — The one-container engine.** Image listens on all interfaces, ES/Qdrant on, `LOAMS_*` env vars, `docker run` quick start, image signing, compose + Helm.
2. **SE1-B — Permissions.** `_acl` field, principal resolution, filter push-down on every API path, audit log.
3. **SE1-C — Graph-linked collections for search.** Documents as nodes through the existing link, expansion waits on the hits' token, edge cleanup on delete, per-source-document edges and properties.
4. **SE1-D — Unified query.** Extend `QueryService/Search`: server-side embedding, passages and highlights, subgraph in the response, REST shortcut, `Explain`.
5. **SE1-E — SDKs, docs, console playground.** TypeScript and Python, API reference, quick start.
6. **SE1-F — Scale-out.** Roles, shared object storage, benchmarks against ES + Qdrant + Neo4j on the same data set.

## 7. Decisions (reserved D2700–D2719)

- **D2700** Native REST and gRPC are the product API; ES and Qdrant endpoints stay at their current level; no Neo4j protocol (owner).
- **D2701** One image, one process, local storage by default (owner: "available as docker image").
- **D2702** Built-in `loams-meta` is the default metadata store; TiKV optional.
- **D2703** The graph lives in the engine, linked to collections through the existing async exactly-once graph link; expansion waits on the hits' consistency token.
- **D2704** The unified query extends `QueryService/Search`; no new service.
- **D2705** Permissions as a denormalised `_acl` field, filtered before top-k on every API path; OpenFGA for groups.
- **D2706** Graph edges and entity properties are filtered by the document they came from.
- **D2707** SDKs: TypeScript and Python only.
- **D2709** Bifrost is the bundled AI gateway for server-side model calls; optional, OpenAI-compatible, swappable.
- **D2710** v1 size target: ~10M documents, ~500 users, p95 search under 300 ms on one server (owner accepted the default).
- **D2708** With auth off, callers see only `public` documents; connectors with non-public permissions need auth on.

## 8. Open questions (reserved Q1700–Q1709)

- **Q1700** Default embedding model in the image: ship a small local model (bigger image, works offline) or require a provider key?
- **Q1701** Licence of the image's bundled pieces (Grafeo fork, any model weights) — check before publishing (verify).
