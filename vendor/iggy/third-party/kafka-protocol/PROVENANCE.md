# Provenance of `third-party/kafka-protocol`

The gateway's wire codec. A local copy of the `kafka-protocol` crate, MIT /
Apache-2.0, regenerated from Kafka 4.4.0's message schemas because the
published crate stops at 4.1.0 (`docs/loams/kafka-4.4-gap.md`).

## Upstream

| | |
|---|---|
| Generator | [`tychedelia/kafka-protocol-rs`](https://github.com/tychedelia/kafka-protocol-rs) |
| Tag | `0.18.0` (`d4032ec9fd5a9f432543683948b38d7a07436590`) |
| Crate version | `0.18.0`, unchanged so `[patch.crates-io]` satisfies the workspace's `0.18.0` requirement |
| Licence | MIT / Apache-2.0; `LICENSE-APACHE`, `LICENSE-MIT`, `AUTHORS` retained |

## Schemas

| | |
|---|---|
| Input | [`apache/kafka`](https://github.com/apache/kafka) tag `4.4.0` |
| Commit | `1156b2752aaa28eafc0b4c4d387e63356793268d` |
| Source | `clients/src/main/resources/common/message/*.json` (204 files) |
| Regenerated | 2026-11-30 |

## How it was generated

The generator was run against a local Kafka 4.4.0 checkout so no network clone
or pinned upstream commit is involved. `protocol_codegen/src/main.rs` in the
generator was changed to accept `KAFKA_MESSAGE_DIR` and skip its own clone when
set:

```sh
KAFKA_MESSAGE_DIR=/path/to/kafka-4.4.0 \
  cargo run -p protocol_codegen     # in the kafka-protocol-rs 0.18.0 tree
```

Then `src/messages/` (with `src/messages.rs`), `Cargo.toml`, and the licence
files were copied here. The only edits to the generated tree are:

- `Cargo.toml`: dropped the `[workspace] members = ["protocol_codegen"]`
  section and the `testcontainers` dev-dependency (the generator and tests are
  not vendored).
- `src/messages/`: regenerated, not hand-edited.

## Wiring

`vendor/iggy/Cargo.toml` overrides the crates.io release for the whole vendored
workspace:

```toml
[patch.crates-io]
kafka-protocol = { path = "third-party/kafka-protocol" }
```

The path is inside the `vendor/iggy` context the release Containerfile builds
from, so `cargo chef` and `cargo build --locked` resolve the local crate.

## What changed relative to the published 0.18.0

The 4.4.0 schemas raise the versions of the seven data/group APIs and the four
transaction APIs listed in `docs/loams/kafka-4.4-gap.md`, and add messages the
gateway does not serve yet (share groups, Streams groups, raft voters,
`AbortedTxn`, `UnregisterController`). Generating them is inert until a handler
advertises the key.

One generated rename reaches the gateway: `TxnOffsetCommitRequest`'s
`generation_id` is `generation_id_or_member_epoch` from Kafka 4.4.0. The
gateway caps `TxnOffsetCommit` at v5, where the field keeps its old meaning, so
only the accessor name changed.
