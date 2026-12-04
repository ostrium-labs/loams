//! The front's engine switch (D1577, D1578; plan HE1 Task 39), against
//! scripted Rust workers: the pool and the lease exactly as the front uses
//! them, with no engine behind the socket.
//!
//! * `fallback_only_before_the_first_byte` (Review Focus 3): `prefer-rust`
//!   runs a statement again on chDB only when the Rust worker refused it with
//!   `48` before any output; counters are not output; a `48` after the first
//!   chunk, or any other code, is the client's answer.
//! * `a_pool_refuses_a_worker_of_the_other_engine`: a chDB pool never lends a
//!   Rust worker, nor a Rust pool a chDB one.

use std::io::Write as _;
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use loams_house::engines::{QueryEngine, may_fall_back};
use loams_house::watchdog::{Launched, WorkerControl};
use loams_house::{Event, HouseError, Launcher, Outcome, PoolConfig, WorkerPool};
use loams_house_ipc::{
    Chunk, EngineError, EngineKind, Execute, Frame, FrameCodec, Limits, Output, PROTOCOL_VERSION,
    Progress, Ready, Resolution, ResolvedTable,
};

/// What a scripted worker answers to every `Execute`.
#[derive(Clone, Debug)]
enum Step {
    Chunk(&'static str),
    Progress,
    Error(i32),
    Done,
}

#[derive(Debug)]
struct Gone {
    exit: tokio::sync::watch::Sender<Option<String>>,
}

impl WorkerControl for Gone {
    fn pid(&self) -> u32 {
        0
    }
    fn terminate(&self) {
        self.exit.send_replace(Some("terminated".to_string()));
    }
    fn exit(&self) -> tokio::sync::watch::Receiver<Option<String>> {
        self.exit.subscribe()
    }
}

/// Workers that say `Ready` as `engine`, take `Bind`, answer `Resolve` with
/// one table, and answer each `Execute` with the script.
#[derive(Debug)]
struct Scripted {
    engine: EngineKind,
    script: Arc<Mutex<Vec<Step>>>,
}

fn frame(socket: &mut UnixStream, frame: &Frame) -> bool {
    FrameCodec::write(socket, frame).is_ok() && socket.flush().is_ok()
}

fn serve(mut socket: UnixStream, engine: EngineKind, script: Arc<Mutex<Vec<Step>>>) {
    let ready = Ready {
        protocol: PROTOCOL_VERSION,
        pid: 0,
        chdb_version: String::new(),
        clickhouse_version: "26.9.2.1".to_string(),
        boot_ms: 0,
        settings: vec!["max_threads".to_string()],
        s3_endpoint: None,
        engine,
    };
    if !frame(&mut socket, &Frame::Ready(ready)) {
        return;
    }
    while let Ok(Some(request)) = FrameCodec::read(&mut socket) {
        let answers: Vec<Frame> = match request {
            Frame::Bind(_) => vec![Frame::Done],
            Frame::Resolve(_) => vec![Frame::Resolved(Resolution {
                tables: vec![ResolvedTable {
                    name: vec!["t".to_string()],
                    final_: false,
                }],
                ..Resolution::default()
            })],
            Frame::Execute(_) => {
                let steps = script.lock().expect("script").clone();
                steps
                    .into_iter()
                    .flat_map(|step| match step {
                        Step::Chunk(text) => vec![Frame::Chunk(Chunk {
                            bytes: Bytes::from_static(text.as_bytes()),
                            continued: false,
                        })],
                        Step::Progress => vec![Frame::Progress(Progress::default())],
                        Step::Error(code) => vec![Frame::Error {
                            error: EngineError {
                                code,
                                name: "NOT_IMPLEMENTED".to_string(),
                                message: "refused".to_string(),
                            },
                            poisoned: false,
                        }],
                        Step::Done => vec![Frame::Stats(Progress::default()), Frame::Done],
                    })
                    .collect()
            }
            _ => return,
        };
        for answer in answers {
            if !frame(&mut socket, &answer) {
                return;
            }
        }
    }
}

impl Launcher for Scripted {
    fn launch(&self, _id: &str) -> Result<Launched, HouseError> {
        let (front, worker) = UnixStream::pair().expect("pair");
        let engine = self.engine;
        let script = Arc::clone(&self.script);
        std::thread::spawn(move || serve(worker, engine, script));
        let (exit, _) = tokio::sync::watch::channel(None);
        Ok(Launched {
            socket: front,
            control: Arc::new(Gone { exit }),
        })
    }
}

fn config(engine: EngineKind) -> PoolConfig {
    PoolConfig {
        min_idle_workers: 0,
        max_workers: 2,
        max_workers_per_namespace: 2,
        acquire_timeout: Duration::from_secs(10),
        boot_timeout: Duration::from_secs(10),
        engine,
        ..PoolConfig::default()
    }
}

fn execute() -> Execute {
    Execute {
        query_id: "q".to_string(),
        session: None,
        settings: Vec::new(),
        views: Vec::new(),
        sql: "SELECT * FROM t".to_string(),
        format: "TSV".to_string(),
        params: Vec::new(),
        limits: Limits::default(),
        input: None,
        output: Output::Document {
            max_buffered_bytes: 1 << 20,
        },
        database: Some("default".to_string()),
        tables: Vec::new(),
        inline: Vec::new(),
    }
}

/// What the front decides for a statement whose Rust worker answers with
/// `steps`: whether it runs again on chDB, and the bytes it gave the client
/// otherwise.
async fn decide(
    pool: &WorkerPool,
    script: &Arc<Mutex<Vec<Step>>>,
    choice: QueryEngine,
    steps: Vec<Step>,
) -> (bool, Vec<u8>, Option<i32>) {
    *script.lock().expect("script") = steps;
    let mut lease = pool.acquire("ns").await.expect("a Rust worker");
    let resolution = lease.resolve("SELECT * FROM t", &[], "default").await;
    assert_eq!(resolution.expect("resolved").tables.len(), 1);
    lease.start(execute()).await.expect("started");
    // The front's rule (`http::rust_read`): the first output, or a refusal
    // before it.
    if let Err(err) = lease.until_output().await {
        let fall_back = may_fall_back(choice, err.code(), false);
        pool.release(lease, Outcome::Completed);
        return (fall_back, Vec::new(), Some(err.code()));
    }
    // Output has started: whatever comes next is the client's, and nothing
    // falls back from here (`respond`).
    let mut bytes = Vec::new();
    loop {
        match lease.next_event().await {
            Ok(Event::Chunk(chunk)) => bytes.extend_from_slice(&chunk.bytes),
            Ok(Event::Progress(_)) => {}
            Ok(Event::Done(_)) => {
                pool.release(lease, Outcome::Completed);
                return (false, bytes, None);
            }
            Err(err) => {
                assert!(
                    !may_fall_back(choice, err.code(), !bytes.is_empty()),
                    "a refusal after output never falls back"
                );
                pool.release(lease, Outcome::Completed);
                return (false, bytes, Some(err.code()));
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fallback_only_before_the_first_byte() {
    let script = Arc::new(Mutex::new(Vec::new()));
    let launcher = Scripted {
        engine: EngineKind::Rust,
        script: Arc::clone(&script),
    };
    let pool = WorkerPool::start(config(EngineKind::Rust), Arc::new(launcher))
        .await
        .expect("the pool starts");
    let prefer = QueryEngine::PreferRust;

    // A planner refusal before any output: chDB runs it.
    assert_eq!(
        decide(&pool, &script, prefer, vec![Step::Error(48)]).await,
        (true, Vec::new(), Some(48))
    );
    // Counters are not output.
    assert_eq!(
        decide(
            &pool,
            &script,
            prefer,
            vec![Step::Progress, Step::Error(48)]
        )
        .await,
        (true, Vec::new(), Some(48))
    );
    // A refusal after the first byte is the client's answer, never a rerun.
    assert_eq!(
        decide(
            &pool,
            &script,
            prefer,
            vec![Step::Chunk("1\n"), Step::Error(48)]
        )
        .await,
        (false, b"1\n".to_vec(), Some(48))
    );
    // Another code is never a fallback, nor is a wrong answer: an answer is an
    // answer.
    assert_eq!(
        decide(&pool, &script, prefer, vec![Step::Error(60)]).await,
        (false, Vec::new(), Some(60))
    );
    assert_eq!(
        decide(&pool, &script, prefer, vec![Step::Chunk("2\n"), Step::Done]).await,
        (false, b"2\n".to_vec(), None)
    );
    // `rust` never falls back.
    assert_eq!(
        decide(&pool, &script, QueryEngine::Rust, vec![Step::Error(48)]).await,
        (false, Vec::new(), Some(48))
    );
    // An empty result that ends at once has no output to start.
    assert_eq!(
        decide(&pool, &script, prefer, vec![Step::Done]).await,
        (false, Vec::new(), None)
    );
    pool.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pool_refuses_a_worker_of_the_other_engine() {
    for (pool_engine, worker_engine) in [
        (EngineKind::Chdb, EngineKind::Rust),
        (EngineKind::Rust, EngineKind::Chdb),
    ] {
        let launcher = Scripted {
            engine: worker_engine,
            script: Arc::new(Mutex::new(Vec::new())),
        };
        let pool = match WorkerPool::start(config(pool_engine), Arc::new(launcher)).await {
            Ok(pool) => pool,
            // A pool that boots its first worker at start refuses it there.
            Err(err) => {
                assert!(err.to_string().contains("engine"), "{err}");
                continue;
            }
        };
        let refused = pool.acquire("ns").await.expect_err("never lent");
        assert!(refused.to_string().contains("engine"), "{refused}");
        pool.shutdown();
    }
}
