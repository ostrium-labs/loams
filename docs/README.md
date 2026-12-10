![Loams: Loams is a self-hosted engine for keyword, vector, and graph search on local or object storage.

## Start with your task

| You want to… | Read |
|---|---|
| Run your first query | [Engine quick start](engine-quickstart.md) |
| Find your way around the repository | [Project layout](project-layout.md) |
| Build on Windows or macOS | [Build from source](build-from-source/README.md) |
| Understand the architecture | [Design overview](design/README.md), [architecture](design/01-architecture.md), and [decision log](design/13-decision-log.md) |
| Work across engine, apps, and plugins | [Monorepo guide](monorepo.md) |
| Integrate an API or SDK | [Route map](api/route-map.md), [error reasons](api/reasons.md), and [SDK runtime contract](sdk/runtime-contract.md) |
| Contribute a change | [Contributing](../CONTRIBUTING.md), [implementation plans](plans/README.md), and [wiki](wiki/Home.md) |
| Run Loams | [Release Compose](../deploy/release/README.md) for private deployments |
| Use Loams Studio (The Field), the agentic development environment | [Studio guides](guides/studio/index.md), including [a remote agentd](guides/studio/remote-agentd.md) for the browser |
| Package or release Loams | [Packaging](release/packaging.md), [publishing](release/publishing.md), and [signing](release/signing.md) |
| Build a plugin | [Plugin documentation](../plugins/docs/README.md) |

## Repository guides

| Directory | Scope |
|---|---|
| [design/](design/README.md) | Architecture, formats, invariants, decisions, and proposed platform tracks |
| [plans/](plans/README.md) | Implementation tasks, milestone evidence, and dependency studies |
| [api/](api/) | Native routes and stable error reasons |
| [sdk/](sdk/) | Runtime contract and cross-language fixtures |
| [build-from-source/](build-from-source/README.md) | Toolchains and platform prerequisites |
| [release/](release/) | Distribution, signing, and publishing policy |
| [platform/](platform/README.md) | Identity and tailnet deploy runbooks |
| [wiki/](wiki/README.md) | Contributor and maintainer guides |

Additional references: [the headless browser](headless-browser.md) (the [remote browser provider](remote-browser-provider.md) it replaced), [architecture review](architecture-review-and-recommendations.md), and [backlog analysis](open-issues-analysis.md).

## Read status in context

This checkout follows the [search design](https://github.com/ostrium-labs/loams/pull/1709). The [0.1.4 guide](https://github.com/ostrium-labs/loams/blob/v0.1.4/docs/release/preview.md) describes the historical release. Verify flags with the binary from the source ref you deploy.

The public site at [loams.dev/docs](https://loams.dev/docs) combines reader guides with generated copies of `docs/design`. Update design originals here; the website syncs them with `LOAMS_REPO`, `LOAMS_REF`, or `LOAMS_DESIGN_DIR`.

Use **Loams** in prose, `loams` for the binary, `loams-*` / `loams_*` for Rust crates and paths, `@loams/*` for npm packages, and `loams.*.v1` for protobuf packages. Keep examples aligned with actual source paths and distinguish unpublished packages from installable releases.
