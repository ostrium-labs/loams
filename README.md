![Loams: Don't rent a cloud. Loam it.](docs/assets/loams-banner.svg)

# Loams

[![Discord](https://img.shields.io/badge/Discord-join-5865F2?logo=discord&logoColor=white)](https://discord.gg/eK6NanHQq)

Loams is a self-hosted search engine written in Rust. It combines keyword search, vector search, filters, and graph expansion over collections backed by a local directory or your own object storage.

- **Hybrid retrieval.** Collections use Lance and Tantivy for vectors and full-text search. A query can fuse keyword and vector results with reciprocal rank fusion and filter on document fields.
- **Consistent reads.** Writes go through a shared log and return a token that later reads can wait on.
- **Graph expansion.** Link collections to a graph and explore relationships from matching documents. The graph API runs on Grafeo.
- **Client APIs.** Use the native API and the TypeScript or Python SDK. The Elasticsearch and Qdrant adapters cover documented subsets of those APIs. Arrow Flight SQL can query collections.

Loams Desktop includes the console and experimental Studio sessions for the agent CLIs you already use. The connector runtime supports declarative HTTP sources. Source permission sync, cited answers in Desktop, and the single-container search distribution are part of the [search design](https://github.com/ostrium-labs/loams/pull/1709).

## Quick start

Build the engine from this checkout and start it locally:

```sh
cargo run --release -p loams --features graph -- dev
```

The native API listens on `127.0.0.1:8080`, Qdrant on `127.0.0.1:6333`, and Elasticsearch on `127.0.0.1:9200`. The [engine quick start](docs/engine-quickstart.md) has examples for creating a collection, indexing documents, and running hybrid queries.

For a private deployment with the console, see [the release Compose configuration](deploy/release/README.md). The [0.1.4 release](https://github.com/ostrium-labs/loams/releases/tag/v0.1.4) predates the search cut. Its [deployment guide](https://github.com/ostrium-labs/loams/blob/v0.1.4/docs/release/preview.md) describes those release artifacts.

## Repository

The [project layout](docs/project-layout.md) covers the engine, console, Desktop, SDKs, connectors, and deployment files. See the [documentation index](docs/README.md) for API and contributor guides. The platform tree before the search cut is preserved in [the December 9 archive](https://github.com/ostrium-labs/loams/tree/archive/main-2026-12-09).

## Contributing and community

Bug reports, client compatibility reports, docs fixes, tests and code are all welcome. Start with [CONTRIBUTING.md](CONTRIBUTING.md) and issues labelled [`good first issue`](https://github.com/ostrium-labs/loams/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22); open an issue before changing a format, protocol or design decision.

Questions and chat are welcome on [Discord](https://discord.gg/eK6NanHQq); bugs and feature requests belong in GitHub issues.

[Discord](https://discord.gg/eK6NanHQq) · [Discussions](https://github.com/ostrium-labs/loams/discussions) · [Issues](https://github.com/ostrium-labs/loams/issues) · [Security](SECURITY.md) · [Code of Conduct](CODE_OF_CONDUCT.md) · [Governance](GOVERNANCE.md) · [Ecosystem](ECOSYSTEM.md) · [Privacy](PRIVACY.md)

## Code signing policy

- **Linux and checksums:** the release workflows sign `.deb`, `.pacman`, AppImage and `SHA256SUMS` with the [project GPG key](docs/release/loams-release-key.asc), set up on 2026-10-16 and rotated on 2026-10-26 ([transition statement](docs/release/key-transition-2026-10.md)); `.rpm` packages are planned for SignPath. The previews so far shipped without it: a file built without its signing credentials is named `-unsigned`, as every v0.1.0-preview.2 desktop file is, and the release notes say so.
- **Windows and macOS:** unsigned today. The Windows (Authenticode) and `.rpm` signing steps through [SignPath Foundation](https://signpath.org) are built into the release workflows, but the application is not made yet, so nothing is signed that way; it will be made once the project has traction. macOS stays unsigned and not notarized.
- **Verify a download:** `sha256sum -c SHA256SUMS --ignore-missing`, then `gpg --import docs/release/loams-release-key.asc` (it holds both keys: the current one, fingerprint `29C5 CC3F 0FD6 6A2A D32E CB30 9E8E C3E0 AAB5 BA68`, signs releases after 0.1.2; the previous one, `333A C945 99D5 A1EB 2A41 6D1E 83DC 134D 8CAF 895D`, signed 0.1.0 to 0.1.2 and is not revoked) and `gpg --verify SHA256SUMS.asc SHA256SUMS`.
- **Roles:** the three SignPath roles (authors, reviewers, approvers) are the repository's maintainers and owners; the named people will be listed here once the application is approved. Details: [signing policy](docs/release/signing.md), [desktop releases](docs/release/desktop.md).

## License

[Apache License 2.0](LICENSE). Loams builds on DataFusion, Lance, Tantivy, Quickwit, qdrant-edge, SlateDB, openraft, TiKV and Grafeo; attributions are in [NOTICE](NOTICE). Loams is free and open source: there is no open core and no paid edition. Loams is built by [Ostrium Labs](https://ostriumlabs.org), a research lab building open-source Loams.
