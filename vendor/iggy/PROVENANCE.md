# Provenance of `vendor/iggy`

`vendor/iggy` is Apache Iggy with the Kafka wire gateway, imported by
`git subtree` from Ostrium's fork (design §32 §5.10, D1796-D1798). It is an
independent Cargo workspace: the root `Cargo.toml` excludes it, and it keeps
its own `Cargo.lock`, `rust-toolchain.toml`, and `deny.toml`.

## Import

| | |
|---|---|
| Source | `ostrium-labs/iggy`, branch `loams` |
| Commit | `2a34e6d05e32abed8ff02d881389b870bcead987` (2026-11-17) |
| Imported | 2026-11-18, squashed into one commit |
| Upstream | `apache/iggy` `master` at `81809a8645485583879c858a608cdb11c75d7f74` |
| Divergence | 97 commits ahead of, 189 behind, the merge base `02dac78967f885d14b10868694d7842ff692293f` |
| Licence | Apache-2.0; ASF headers, `LICENSE`, and `NOTICE` are retained in this tree |

The squashed commit with the full per-file history is
`577b679fa36e09cda01860ae8b4b7dae46e07db5` (`git subtree add` records it in
the merge commit). The branch history remains in `apache/iggy` and in the
archived fork.

The import includes the fork's KW-14 (`DescribeLogDirs` v1-4) and KW-16
(transaction version 2 / KIP-890 part 2) work and the KW-1/KW-2 client matrix.

## Local divergence

The gateway's wire codec is generated from Kafka's schemas, and the published
`kafka-protocol` stops at Kafka 4.1.0. Loams ships a local regeneration instead:
`third-party/kafka-protocol` is the upstream 0.18.0 generator run over
`apache/kafka` 4.4.0's message JSON, wired in with `[patch.crates-io]` in
`vendor/iggy/Cargo.toml`. Its provenance, inputs, and the exact generation
command are in `third-party/kafka-protocol/PROVENANCE.md`. Keep this patch when
syncing upstream until a published `kafka-protocol` covers 4.4.0.

## Syncing upstream

`vendor/iggy` is the source of truth for Loams' Kafka gateway now: changes are
made here, not in a second repository.

```sh
git remote add iggy https://github.com/apache/iggy.git   # once
git fetch iggy master
git subtree pull --prefix=vendor/iggy iggy master
```

Resolve conflicts in this tree. The fork's commit `2a34e6d05` is the last
import; the next sync should also pull the fork's archived `loams` tip once,
so the KW-14/KW-16 commits have a named origin.

## Building

```sh
cd vendor/iggy
cargo build --release --bin iggy-server -p server
cargo build --release --bin iggy-gateway-kafka
```

The release image is built by `deploy/release/Containerfile.loams-iggy` and
published as `ghcr.io/ostrium-labs/loams-iggy` by `release-images.yml`.

## Nested automation

`vendor/iggy/.github/` and `vendor/iggy/.asf.yaml` are inert: GitHub only reads
workflows from the repository root. Loams' own `.github/workflows/iggy.yml`
runs the gateway checks. Do not add them to the root workflow set.
