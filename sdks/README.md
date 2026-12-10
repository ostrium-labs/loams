![Loams — Your data. Your bucket.](../docs/assets/loams-banner.svg)

# Loams SDKs

This directory contains Loams language implementations, code generation templates, and conformance fixtures. Packages are pre-release and not a stable published SDK family. Check each language’s README and the conformance runner before relying on a runtime or transport.

Runnable app examples for both SDKs and their distribution locations are listed
in [`EXAMPLES.md`](EXAMPLES.md). The index follows the released **0.1.4** source tag.

## Language implementations

| Language | Path | Key Packages / Modules |
| --- | --- | --- |
| **TypeScript** | [`typescript/`](typescript/) | `@loams/client` |
| **Python** | [`python/`](python/) | `loams` |

## App modules (SDKP)

What each SDK's public client offers for building an app (`docs/plans/2026-10-19-sdk-parity.md`).
A row is added by that language's SDKP task; the app suite is
`node sdks/conformance/check-languages.mjs --check <lang> --suite app`.

| Language | namespaces · collections · documents · search · vector · graph | sql · streams | Builders, handle, R11–R14 | App suite |
| --- | --- | --- | --- | --- |
| TypeScript | yes | yes | yes | `app_collections`, `app_search`, `app_graph`, `app_sql`, `app_streams` |
| Python | yes, sync and async | yes | yes | `app_collections`, `app_search`, `app_graph`, `app_sql`, `app_streams` |

## Installing

Examples target the released `0.1.4` SDK. Releases are published by
[`.github/workflows/sdk-release.yml`](../.github/workflows/sdk-release.yml), to
npm and PyPI. In 0.x an API may change between minor versions.

| Language | Install |
| --- | --- |
| TypeScript | `npm install @loams/client` |
| Python | `pip install loams` |

Each registry goes live once the owner has set it up; which ones are live is in
[`docs/release/publishing.md`](../docs/release/publishing.md).

## Conformance & Testing

- **[`conformance/`](conformance/)**: Cross-language conformance test runner verifying that both SDKs adhere to the Loams runtime contract (idempotency, consistency tokens, error representations, and pagination).
- **[`fixtures/`](fixtures/)**: Golden test vectors and fixtures consumed by both SDK conformance test suites.
- **[`templates/`](templates/)**: Generator templates used by `scripts/sdk/gen.sh` to produce unified facades and typed clients.
