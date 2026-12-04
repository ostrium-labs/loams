//! `rust_and_chdb_answer_alike_through_the_front` (plan HE1 Task 39, D1577):
//! the HS1 `select/` corpus, over a lake table the chDB House wrote, through
//! two fronts on the same catalog, bucket and `house-cache`: one on `chdb`,
//! one on `rust` (its reads on `loams-house-rworker`). Every answer the Rust
//! engine gives is byte for byte chDB's; a statement it refuses is a known
//! gap a later HE1 task closes ([`GAPS`]).
//!
//! It needs libchdb (the writes and the chDB front), so it lives here, in the
//! House job. The Rust worker is `loams-house-engine`'s binary, built beside
//! this package's (`cargo test --workspace` builds both).

#![cfg(target_os = "linux")]
#![allow(clippy::unwrap_used)]

mod common;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use common::http::{Response, request, target};
use common::{small, tmp_root};
use loams_cache::RangeCacheConfig;
use loams_house::catalog::{HouseCatalog, Lake, LakeRoot, MemCatalog, PrefixGrants};
use loams_house::config::{HouseConfig, UserMap};
use loams_house::engines::{EngineKind, QueryEngine};
use loams_house::http::HouseHandle;
use loams_house::{PoolConfig, ProcessLauncher, WorkerPool, serve_with_engines};
use loams_house_cache::{HouseCache, OneStore, StoreOptions, Upstream};
use loams_store::Store;

const ALICE: (&str, &str) = ("alice", "a");

/// Corpus files the Rust engine refuses until the task named brings the
/// construct, with the code it answers meanwhile. A file here may pass (the
/// list only shrinks); a file not here must answer as chDB does.
const GAPS: &[(&str, &str, &str)] = &[
    ("having.sql", "48", "Task 29: uniqExact"),
    ("limit_by.sql", "48", "Task 34: LIMIT BY"),
    // Not a 48, so `prefer-rust` does not fall back on it: the engine's bug,
    // Task 29's (quantile* with a level).
    ("quantile.sql", "133", "Task 29: quantileExact(level)"),
    (
        "window.sql",
        "48",
        "Task 35: sliding ROWS frames (retract_batch)",
    ),
];

/// The Rust worker binary: `loams-house-engine`'s, beside this package's.
fn rworker() -> PathBuf {
    let path = std::path::Path::new(common::WORKER).with_file_name("loams-house-rworker");
    assert!(
        path.is_file(),
        "{} is not built: cargo build -p loams-house-engine --bin loams-house-rworker",
        path.display()
    );
    path
}

struct Fronts {
    chdb: HouseHandle,
    rust: HouseHandle,
    prefer: HouseHandle,
    _pools: (WorkerPool, WorkerPool),
    _proxy: HouseCache,
}

/// Two fronts over one `file://` bucket, catalog and `house-cache`; `alice`
/// reads and writes namespace 2 on both.
async fn fronts(test: &str) -> Fronts {
    let bucket = tmp_root(&format!("{test}-bucket"));
    let url = format!("file://{}", bucket.display());
    let store = Store::from_url(&url, Vec::<(String, String)>::new()).unwrap();
    let catalog = Arc::new(MemCatalog::new(store.clone(), LakeRoot::local()));
    let upstream = Upstream::open(&url, StoreOptions::default(), RangeCacheConfig::default())
        .await
        .unwrap();
    let proxy = HouseCache::new(Arc::new(OneStore(Arc::new(upstream))));
    let chdb_pool = WorkerPool::start(
        small(2),
        Arc::new(
            ProcessLauncher::new(common::WORKER, tmp_root(test))
                .with_forward_target(Arc::new(proxy.clone())),
        ),
    )
    .await
    .expect("the chDB pool starts");
    let rust_pool = WorkerPool::start(
        PoolConfig {
            engine: EngineKind::Rust,
            ..small(2)
        },
        Arc::new(
            ProcessLauncher::rust(rworker(), tmp_root(&format!("{test}-rust")))
                .with_forward_target(Arc::new(proxy.clone())),
        ),
    )
    .await
    .expect("the Rust pool starts");
    let lake = Arc::new(
        Lake::new(catalog as Arc<dyn HouseCatalog>, LakeRoot::local())
            .with_store(store)
            .with_grants(Arc::new(proxy.clone()) as Arc<dyn PrefixGrants>),
    );
    let config = |engine: QueryEngine, spool: &str| HouseConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        users: vec![UserMap::dev(ALICE.0, ALICE.1, 2, false)],
        tmp_dir: tmp_root(&format!("{test}-{spool}")),
        compaction_interval: Duration::ZERO,
        query_log_interval: Duration::ZERO,
        query_engine: engine,
        ..HouseConfig::default()
    };
    let chdb = serve_with_engines(
        config(QueryEngine::Chdb, "chdb"),
        chdb_pool.clone(),
        Some(rust_pool.clone()),
        Some(Arc::clone(&lake)),
    )
    .await
    .unwrap();
    let rust = serve_with_engines(
        config(QueryEngine::Rust, "rust"),
        chdb_pool.clone(),
        Some(rust_pool.clone()),
        Some(Arc::clone(&lake)),
    )
    .await
    .unwrap();
    let prefer = serve_with_engines(
        config(QueryEngine::PreferRust, "prefer"),
        chdb_pool.clone(),
        Some(rust_pool.clone()),
        Some(lake),
    )
    .await
    .unwrap();
    Fronts {
        chdb,
        rust,
        prefer,
        _pools: (chdb_pool, rust_pool),
        _proxy: proxy,
    }
}

async fn post(addr: SocketAddr, sql: &str) -> Response {
    let target = target(&[
        ("user", ALICE.0),
        ("password", ALICE.1),
        ("default_format", "TabSeparatedWithNamesAndTypes"),
    ]);
    let body = sql.as_bytes().to_vec();
    tokio::task::spawn_blocking(move || request(addr, "POST", &target, &[], &body))
        .await
        .unwrap()
}

async fn ok(addr: SocketAddr, sql: &str) -> Response {
    let response = post(addr, sql).await;
    assert_eq!(response.status, 200, "{sql}: {}", response.text());
    response
}

/// The `select/` corpus's table, as `read.rs`'s `differential_select_corpus_on_lake`
/// makes it: 1 000 rows in two inserts (two files, two snapshots).
fn corpus_inserts() -> [String; 2] {
    const GROUPS: [&str; 4] = ["alpha", "beta", "gamma", "delta"];
    let row = |k: i64| {
        let v = ((k * 37) % 101) as f64 + k as f64 / 8.0;
        let offset = k % 60;
        let date = if offset < 31 {
            format!("2024-01-{:02}", offset + 1)
        } else {
            format!("2024-02-{:02}", offset - 30)
        };
        format!(
            "({k}, '{}', {v}, '{date}', {})",
            GROUPS[(k % 4) as usize],
            i64::from(k % 3 == 0)
        )
    };
    let insert = |range: std::ops::Range<i64>| {
        let rows: Vec<String> = range.map(row).collect();
        format!("INSERT INTO t VALUES {}", rows.join(", "))
    };
    [insert(0..400), insert(400..1000)]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_and_chdb_answer_alike_through_the_front() {
    let fronts = fronts("engine-front").await;
    let (chdb, rust) = (fronts.chdb.local_addr(), fronts.rust.local_addr());
    // Writes go to chDB whatever the engine (D1577): through the Rust front.
    ok(
        rust,
        "CREATE TABLE t (k Int64, g LowCardinality(String), v Float64, d Date, flag UInt8) \
         ENGINE = MergeTree ORDER BY k",
    )
    .await;
    for insert in corpus_inserts() {
        let written = ok(rust, &insert).await;
        assert_ne!(written.header("X-Loams-Engine"), Some("rust"), "a write");
    }

    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../conformance/clickhouse/corpus/select");
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "sql"))
        .collect();
    files.sort();
    assert!(files.len() >= 20, "{}", files.len());
    let mut on_rust = 0;
    let mut wrong = Vec::new();
    for file in files {
        let name = file.file_name().unwrap().to_string_lossy().to_string();
        let text = std::fs::read_to_string(&file).unwrap();
        let sql: String = text
            .lines()
            .filter(|l| !l.trim_start().starts_with("--"))
            .collect::<Vec<_>>()
            .join("\n");
        let expected = ok(chdb, &sql).await;
        assert_eq!(expected.header("X-Loams-Engine"), Some("chdb"), "{name}");
        let answer = post(rust, &sql).await;
        if answer.status == 200 {
            assert_eq!(answer.header("X-Loams-Engine"), Some("rust"), "{name}");
            if answer.text() == expected.text() {
                on_rust += 1;
            } else {
                wrong.push(format!(
                    "{name}: the Rust engine answered\n{}\nwhere chDB answered\n{}",
                    answer.text(),
                    expected.text()
                ));
            }
            continue;
        }
        let code = answer.header("X-ClickHouse-Exception-Code");
        if !GAPS
            .iter()
            .any(|(file, gap, _)| *file == name && code == Some(*gap))
        {
            wrong.push(format!(
                "{name}: the Rust engine answered {} ({code:?}), and no later task is named \
                 for it: {}",
                answer.status,
                answer.text().trim_end()
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(
        on_rust >= 10,
        "only {on_rust} corpus files ran on the Rust engine"
    );

    // `prefer-rust` (Review Focus 3): a planner refusal before any output runs
    // on chDB and says so; another code is the client's answer.
    let prefer = fronts.prefer.local_addr();
    let corpus = |file: &str| {
        std::fs::read_to_string(dir.join(file))
            .unwrap()
            .lines()
            .filter(|l| !l.trim_start().starts_with("--"))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let having = corpus("having.sql");
    let fell_back = ok(prefer, &having).await;
    assert_eq!(fell_back.header("X-Loams-Engine"), Some("chdb-fallback"));
    assert_eq!(fell_back.text(), ok(chdb, &having).await.text());
    let answered = ok(prefer, &corpus("aggregates.sql")).await;
    assert_eq!(answered.header("X-Loams-Engine"), Some("rust"));
    let refused = post(prefer, &corpus("quantile.sql")).await;
    assert_eq!(
        refused.header("X-Loams-Engine"),
        Some("rust"),
        "133 is not a fallback"
    );
    assert_ne!(refused.status, 200);

    // The query log says which engine answered (D1577).
    for front in [&fronts.chdb, &fronts.rust, &fronts.prefer] {
        front.flush_query_log().await;
    }
    let engines = ok(
        chdb,
        "SELECT DISTINCT loams_engine FROM system.query_log WHERE loams_engine != '' \
         ORDER BY loams_engine FORMAT TSVRaw",
    )
    .await;
    assert_eq!(engines.text(), "chdb\nchdb-fallback\nrust\n");
}
