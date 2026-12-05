//! `loams-house-rworker` (plan HE1 Task 39, D1578): the Rust engine as a House
//! worker.
//!
//! * `rworker_links_no_libchdb` (Review Focus 4): the engine's normal
//!   dependency graph has no chDB crate, and the built binary names neither
//!   chDB's library nor its entry points.
//! * `rworker_speaks_hsw1_v2`: the binary, started as the front starts it
//!   (an empty environment, its socket on fd 0), says `Ready` as a Rust
//!   worker, takes one `Bind`, answers `Resolve`, runs an `Execute` over a
//!   House lake table's pin and refuses what stays on chDB.

#![allow(clippy::unwrap_used)]

#[path = "../../loams-house-iceberg/tests/common/mod.rs"]
mod common;

use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;

use common::{Lake, column};
use datafusion::arrow::array::{ArrayRef, StringArray, UInt32Array};
use loams_house_ipc::{
    Bind, EngineKind, Execute, Frame, FrameCodec, Limits, Output, PROTOCOL_VERSION, Resolve,
};

const BINARY: &str = env!("CARGO_BIN_EXE_loams-house-rworker");

/// The crates no engine binary may reach (D1578, D761).
const CHDB_CRATES: &[&str] = &["loams-chdb", "loams-chdb-sys", "loams-house-worker"];

#[test]
fn rworker_links_no_libchdb() {
    // The graph: `cargo tree` of the package the binary is built from, normal
    // dependencies only (dev-dependencies never reach a binary).
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".to_string());
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
    let out = Command::new(cargo)
        .args([
            "tree",
            "--locked",
            "--offline",
            "-e",
            "normal,build",
            "--prefix",
            "none",
            "--manifest-path",
        ])
        .arg(&manifest)
        .output()
        .expect("cargo tree runs");
    assert!(
        out.status.success(),
        "cargo tree failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let tree = String::from_utf8_lossy(&out.stdout);
    assert!(tree.contains("loams-house-engine"), "{tree}");
    for line in tree.lines() {
        let name = line.split_whitespace().next().unwrap_or_default();
        assert!(
            !CHDB_CRATES.contains(&name) && name != "loams-house",
            "the Rust worker's graph reaches {name}"
        );
    }
    // The binary: no dynamic dependency on chDB's library and none of its
    // symbols (`chdb_connect`, `chdb_query_n`, …).
    let bytes = std::fs::read(BINARY).expect("the binary is built");
    for needle in [
        &b"libchdb"[..],
        b"chdb_connect",
        b"chdb_query",
        b"chdb_destroy",
    ] {
        assert!(
            !bytes.windows(needle.len()).any(|w| w == needle),
            "{BINARY} contains {:?}",
            String::from_utf8_lossy(needle)
        );
    }
}

/// The worker, started as the front's launcher starts it, and the front's end
/// of its socket.
fn start(extra: &[&str]) -> (std::process::Child, UnixStream) {
    let (front, worker) = UnixStream::pair().unwrap();
    let child = Command::new(BINARY)
        .args(["--worker-id", "rw-test", "--tmp-dir", "/nonexistent"])
        .args(extra)
        .env_clear()
        .stdin(Stdio::from(std::os::fd::OwnedFd::from(worker)))
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("the worker starts");
    (child, front)
}

fn read(socket: &mut UnixStream) -> Frame {
    FrameCodec::read(socket).unwrap().expect("a frame")
}

fn execute(sql: &str, format: &str, tables: Vec<loams_house_ipc::TablePin>) -> Execute {
    Execute {
        query_id: "q".to_string(),
        session: None,
        settings: Vec::new(),
        views: Vec::new(),
        sql: sql.to_string(),
        format: format.to_string(),
        params: Vec::new(),
        limits: Limits::default(),
        input: None,
        output: Output::Document {
            max_buffered_bytes: 1 << 20,
        },
        database: Some("default".to_string()),
        tables,
        inline: Vec::new(),
    }
}

/// Runs `execute`: the output bytes, or the error.
fn run(socket: &mut UnixStream, execute: Execute) -> Result<String, loams_house_ipc::EngineError> {
    FrameCodec::write(socket, &Frame::Execute(execute)).unwrap();
    let mut out = Vec::new();
    loop {
        match read(socket) {
            Frame::Chunk(chunk) => out.extend_from_slice(&chunk.bytes),
            Frame::Stats(stats) => {
                assert_eq!(stats.result_bytes, out.len() as u64);
                assert!(matches!(read(socket), Frame::Done));
                return Ok(String::from_utf8(out).unwrap());
            }
            Frame::Error { error, poisoned } => {
                assert!(!poisoned);
                return Err(error);
            }
            other => panic!("unexpected {}", other.kind()),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn rworker_speaks_hsw1_v2() {
    let root = common::dir("rworker");
    let mut lake = Lake::create(
        &root,
        "default",
        "t",
        vec![column("id", "UInt32"), column("s", "String")],
        "MergeTree",
        "id",
        None,
        "",
    );
    lake.insert(vec![
        ("id", Arc::new(UInt32Array::from(vec![2, 1, 3])) as ArrayRef),
        ("s", Arc::new(StringArray::from(vec!["b", "a", "c"]))),
    ])
    .await;
    let pin = lake.pin();

    let (mut child, mut socket) = start(&[]);
    let Frame::Ready(ready) = read(&mut socket) else {
        panic!("Ready first")
    };
    assert_eq!(ready.protocol, PROTOCOL_VERSION);
    assert_eq!(ready.engine, EngineKind::Rust);
    assert!(ready.chdb_version.is_empty());
    assert!(ready.settings.iter().any(|s| s == "max_threads"));

    // Classify and Analyze are chDB's.
    FrameCodec::write(&mut socket, &Frame::Classify("SELECT 1".into())).unwrap();
    assert!(matches!(read(&mut socket), Frame::Error { error, .. } if error.code == 48));

    let bind = |namespace: &str| {
        Frame::Bind(Bind {
            namespace: namespace.to_string(),
            isolation_class: "shared".to_string(),
            settings: Vec::new(),
            proxy_endpoint: None,
            temp_dir_quota_bytes: 0,
        })
    };
    FrameCodec::write(&mut socket, &bind("2")).unwrap();
    assert!(matches!(read(&mut socket), Frame::Done));

    FrameCodec::write(
        &mut socket,
        &Frame::Resolve(Resolve {
            sql: "SELECT count() FROM t WHERE s IN (SELECT s FROM db.u)".into(),
            params: Vec::new(),
            database: "default".into(),
        }),
    )
    .unwrap();
    let Frame::Resolved(resolution) = read(&mut socket) else {
        panic!("Resolved")
    };
    let tables: Vec<_> = resolution
        .tables
        .iter()
        .map(|t| (t.name.join("."), t.final_))
        .collect();
    assert_eq!(
        tables,
        vec![("t".to_string(), false), ("db.u".to_string(), false)]
    );
    assert!(resolution.functions.iter().any(|f| f == "count"));

    // A statement over the pinned table, in two formats.
    let tsv = run(
        &mut socket,
        execute(
            "SELECT id, s FROM t ORDER BY id",
            "TabSeparated",
            vec![pin.clone()],
        ),
    )
    .unwrap();
    assert_eq!(tsv, "1\ta\n2\tb\n3\tc\n");
    let json = run(
        &mut socket,
        execute(
            "SELECT count() AS n FROM default.t",
            "JSONEachRow",
            vec![pin.clone()],
        ),
    )
    .unwrap();
    assert_eq!(json, "{\"n\":3}\n");

    // A table without a pin is unknown, as ClickHouse answers it.
    let unknown = run(&mut socket, execute("SELECT * FROM t", "TSV", Vec::new())).unwrap_err();
    assert_eq!(unknown.code, 60, "{unknown:?}");
    // Outside the profile: 48, before any output (what `prefer-rust` falls
    // back on).
    let refused = run(
        &mut socket,
        execute("SELECT * FROM t FINAL", "TSV", vec![pin.clone()]),
    )
    .unwrap_err();
    assert_eq!(refused.code, 48, "{refused:?}");
    // Writes stay on chDB (D1577).
    let mut insert = execute("", "TSV", Vec::new());
    insert.input = Some(loams_house_ipc::InputSpec {
        insert: "INSERT INTO t".into(),
        format: "TSV".into(),
    });
    assert_eq!(run(&mut socket, insert).unwrap_err().code, 48);
    // View DDL is chDB's.
    let mut views = execute("SELECT 1", "TSV", Vec::new());
    views.views = vec!["CREATE VIEW v AS SELECT 1".into()];
    assert_eq!(run(&mut socket, views).unwrap_err().code, 36);

    // One namespace per worker, for its life.
    FrameCodec::write(&mut socket, &bind("3")).unwrap();
    assert!(matches!(
        read(&mut socket),
        Frame::Error { poisoned: true, .. }
    ));

    // The socket closes: the worker exits on its own.
    drop(socket);
    let status = child.wait().unwrap();
    assert!(status.success(), "{status}");
}

#[test]
fn rworker_refuses_a_sandbox_it_cannot_seal() {
    // R39.5: never unsealed when asked to be sealed; the OS sandbox is Task 40's.
    let (mut child, socket) = start(&["--sandbox", "netns"]);
    let status = child.wait().unwrap();
    assert_eq!(status.code(), Some(64), "{status}");
    drop(socket);
}
