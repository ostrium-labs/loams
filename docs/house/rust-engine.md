# The Rust engine behind the House front

> **In development** (D1568). The Loams House Rust engine answers reads only, and it is never the
> default before HE2's gate (D1801). `prefer-rust` is for tests, gates and dogfooding, not for
> users (Q1189). Design [§75](../design/75-loams-house-engine.md) §8; plan
> [HE1](../plans/2026-10-21-he1-loams-house-engine.md) Task 39; decisions D1577 and D1578.

## Choosing the engine

| Where | Key | Values |
|---|---|---|
| `loams-fabric house` flag | `--query-engine` | `chdb` (default), `rust`, `prefer-rust`, `shadow` |
| Configuration file | `[house] query_engine` | the same |
| One namespace | the catalog property `loams.house.query_engine` on the namespace's root (`ns_<id>`) | the same; it overrides the House's |
| The Rust workers' binary | `--rworker-binary`, `[house.pool] rworker_binary` | default: `loams-house-rworker` beside `loams-fabric` |

The key is `query_engine` because `[house.engine]` already names the Loams engine that pipes read
(HS1 Task 16, R39.3).

```toml
[house]
query_engine = "rust"

[house.pool]
rworker_binary = "/opt/loams/loams-house-rworker"
```

A House whose engine is `rust` or `prefer-rust`, or that names `--rworker-binary`, starts a second
worker pool of `loams-house-rworker` processes beside its chDB workers, with the same pool limits.
It refuses to start when that binary is missing. The Rust workers need process workers
(`--workers=process`). A namespace whose own property chooses `rust` on a House without Rust
workers is served by chDB, and its query log says `chdb`.

## What runs where (HE1)

| Statement | `chdb` | `rust` | `prefer-rust` |
|---|---|---|---|
| `SELECT`, and the `SELECT`s the front makes of `SHOW`, `DESCRIBE` and `EXISTS` | chDB | Rust | Rust, then chDB on a `48` before any output |
| … reading a catalog view, a dictionary, a namespace SQL function, `information_schema` or a `system` table the front fills (`tables`, `columns`, `parts`, `query_log`, …) | chDB | chDB | chDB |
| … in a session that holds temporary tables | chDB | chDB | chDB |
| `INSERT`, DDL, mutations, compaction, materialized-view inserts | chDB | chDB | chDB |

A refusal on `rust` is the client's answer: `48 NOT_IMPLEMENTED` names the construct and the HE1
task that brings it. `prefer-rust` runs a statement again on chDB only for that code, and only
when the Rust worker sent no output before it (Review Focus 3); never after the first byte, and
never because an answer looked wrong.

`shadow` (tests only) answers from chDB. The Rust answer is compared with the oracle's by the
`house-rust-front` oracle target instead of per statement (R39.9).

## Which engine answered

- The response header `X-Loams-Engine`: `rust`, `chdb` or `chdb-fallback`.
- The query log's `loams_engine` column (`system.query_log.loams_engine`,
  `_house.query_log.loams_engine`), with the same values. A namespace's log table made before
  this column existed gains it at its next flush (R39.7).
- A `prefer-rust` fallback also writes one line to the front's stderr with the refusal.

## The worker

`loams-house-rworker` links no chDB (`rworker_links_no_libchdb`). It speaks `hsw1` version 2:

- `Ready` says `engine = Rust`. A pool refuses a worker of the other engine.
- `Resolve` returns the tables, functions, table functions and settings that a statement uses.
  The engine's own front end reads them, in place of chDB's `EXPLAIN AST`. The front holds them
  to the same deny list (`344`) and pins the tables.
- `Execute` carries those tables as read pins (`TablePin`: location, metadata file, snapshot,
  ClickHouse columns, engine, keys, read mode), not view DDL.

The worker reads the bucket through `house-cache`'s loopback endpoint with dummy keys, as chDB's
views do. It holds no credentials and starts with an empty environment. **Until HE1 Task 40 it
runs without the OS sandbox (L3)**, which the front logs at start (R39.5). The worker refuses any
`--sandbox` other than `none` rather than run unsealed when asked to be sealed.

## Checking it

- `cargo test -p loams-house-engine --test rworker`: the binary over its socket, and its
  dependency graph and symbols.
- `cargo test -p loams-house --test engine_switch`: the fallback rule against scripted workers.
- `cargo test -p loams-house-worker --test engine_front`: the HS1 `select/` corpus through a
  `chdb` front and a `rust` front over the same lake (needs libchdb).
- `scripts/house/oracle.sh house-rust <data-dir>`, then
  `scripts/house/oracle.sh run --only house-rust-front --case select/ --case he1-`: the oracle
  through the front, as the nightly job runs it.
