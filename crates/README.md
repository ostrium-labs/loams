![Loams — Your data. Your bucket.](../docs/assets/loams-banner.svg)

# Loams Core Crates

This directory contains the root Cargo workspace members for the Loams core engine, retrieval subsystems, metastore, protocols, graph, Git, permissions and the agent daemon.

## Overview of Crates

| Subsystem | Crates | Description |
| --- | --- | --- |
| **Daemon & CLI** | [`loams`](loams/) | Main server daemon executable and command-line entry point |
| **Retrieval & Storage** | [`loams-store`](loams-store/), [`loams-cache`](loams-cache/), [`loams-hnsw`](loams-hnsw/), [`loams-text`](loams-text/), [`loams-query`](loams-query/), [`loams-hot`](loams-hot/), [`loams-collection`](loams-collection/) | Object storage abstraction, Lance/Tantivy integration, HNSW vector graphs, BM25 indexing, and DataFusion queries |
| **Metastore & Cluster** | [`loams-meta`](loams-meta/), [`loams-meta-tikv`](loams-meta-tikv/), [`loams-meta-conformance`](loams-meta-conformance/), [`loams-tikv`](loams-tikv/), [`loams-tuple`](loams-tuple/) | Raft embedded metastore and distributed TiKV metastore backends, and the order-preserving tuple codec |
| **Protocols & Gateways** | [`loams-es`](loams-es/), [`loams-qdrant`](loams-qdrant/), [`loams-compat`](loams-compat/), [`loams-stream-grpc`](loams-stream-grpc/), [`loams-proto`](loams-proto/) | Drop-in Elasticsearch and Qdrant APIs, gRPC streaming APIs and the public Connect protos |
| **Links & Workers** | [`loams-worker`](loams-worker/), [`loams-link`](loams-link/), [`loams-iggy-sink`](loams-iggy-sink/), [`loams-cloudevents`](loams-cloudevents/) | Lease-fenced background tasks, exactly-once stream-to-target links, the Iggy sink and CloudEvents |
| **Graph & Git** | [`loams-graph`](loams-graph/), [`loams-git`](loams-git/), [`loams-git-remote`](loams-git-remote/), [`loams-fs`](loams-fs/) | Loams Graph (GraphRAG) and Loams Git |
| **Permissions** | [`loams-authz`](loams-authz/), [`loams-identity-sync`](loams-identity-sync/), [`loams-zitadel`](loams-zitadel/), [`loams-ca`](loams-ca/), [`loams-transport`](loams-transport/) | Authorization checks (built-in or OpenFGA), identity sync, Zitadel, the cluster CA and mTLS transport |
| **Agent daemon** | [`loams-agentd`](loams-agentd/) and `loams-agentd-*` | The desktop agent daemon behind Loams Studio |
| **Upgrades & Transfers** | [`loams-migrate`](loams-migrate/), [`loams-upgrade`](loams-upgrade/), [`loams-transfer`](loams-transfer/), [`loams-llm`](loams-llm/) | Format registry and migrations, the compose-stack upgrader, resumable transfers, and model providers |
| **Common & Helpers** | [`loams-common`](loams-common/), [`loams-pk`](loams-pk/), [`loams-log`](loams-log/), [`loams-sim`](loams-sim/), [`loams-web-bridge`](loams-web-bridge/), [`loams-facade-gen`](loams-facade-gen/) | Error types, identifiers, simulation harness, web toolbox bridge, and SDK generator |
| **Mock Servers** | [`loams-apps-mock`](loams-apps-mock/), [`loams-console-mock`](loams-console-mock/) | `loams-apps-mock` serves the app protos (Connect, gRPC, gRPC-Web) and the console's REST contract on one listener; `loams-console-mock` is the console contract and seed it reuses |

## Building and Testing

```sh
# Build the root Cargo workspace
cargo build --workspace

# Run core engine tests
cargo test --workspace

# Run via Nx
pnpm nx run loams-engine:build
pnpm nx run loams-engine:test
```
