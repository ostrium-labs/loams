//! The Rust worker (plan HE1 Task 39, D1578): `loams-house-rworker`, the Rust
//! engine in a worker process the House front supervises as it does its chDB
//! workers, speaking `hsw1` version 2.
//!
//! * **The conversation** is `loams-house-worker`'s: `Ready`, one `Bind`, then
//!   `Execute`s, each answered by `Chunk`s, `Stats` and `Done`, or by `Error`.
//!   A cancel is `SIGKILL`; a worker whose socket closes exits.
//! * **`Resolve`** answers what a statement reads and calls (Task 22's
//!   [`loams_house_sql::Resolution`]) in place of chDB's `EXPLAIN AST`, so the
//!   front pins the tables and holds the functions to its security list.
//!   `Classify` and `Analyze` are chDB's and are refused (`48`).
//! * **`Execute`** carries the statement's lake tables as read pins
//!   ([`loams_house_ipc::TablePin`]) and the `system` tables the front fills
//!   ([`loams_house_ipc::InlineTable`]); the worker opens each pin with
//!   `loams-house-iceberg` in a fresh [`Engine`], runs the statement and
//!   writes the answer with `loams-house-formats`. A statement with an
//!   `INSERT` body is refused (`48`): writes stay on chDB in HE1 (D1577).
//! * **The bucket** is read through the loopback endpoint the front gives
//!   (`--s3-endpoint`, `house-cache`'s forwarder, D766), with dummy keys, as
//!   chDB's `icebergS3` views read it; a `file://` location (fixtures) is read
//!   from the local file system.
//! * **Credentials:** none. The worker starts with an empty environment, and
//!   no frame carries a key (§49 §13.1).
//!
//! The serve loop is generic over its reader and writer, so tests drive it
//! over a socket pair without a process.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use datafusion::object_store::ObjectStore;
use datafusion::object_store::local::LocalFileSystem;
use loams_house_formats::{Format, FormatSettings, Stats};
use loams_house_ipc::{
    Bind, CHUNK_BYTES, Chunk, EngineError, EngineKind, Execute, Frame, FrameCodec, Output,
    PROTOCOL_VERSION, Progress, Ready, Resolution, Resolve, ResolvedTable,
};
use loams_house_types::ChError;
use object_store::aws::AmazonS3Builder;

use crate::Engine;
use crate::system::InlineTable;

/// The worker's command line: the chDB worker's grammar
/// (`loams_house_worker::WorkerArgs`), so the front's launcher starts either.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkerArgs {
    /// `--worker-id`: the front's label for it.
    pub worker_id: String,
    /// `--tmp-dir`: its private directory (unused by the engine in HE1).
    pub tmp_dir: Option<String>,
    /// `--s3-endpoint`: where it reads the bucket (`house-cache`).
    pub s3_endpoint: Option<String>,
    /// `--memory-limit`, in bytes.
    pub memory_limit: Option<u64>,
    /// `--max-execution-time`, in seconds: the front's cap.
    pub max_execution_time_s: Option<u64>,
    /// `--sandbox`: `none` only until HE1 Task 40 (R39.5).
    pub sandbox: String,
}

impl WorkerArgs {
    /// Reads the arguments (without the program name).
    ///
    /// # Errors
    ///
    /// An unknown flag, a flag without its value, a value that does not read,
    /// or a sandbox this worker cannot put in force (R39.5).
    pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Self, String> {
        let mut out = Self {
            sandbox: "none".to_string(),
            ..Self::default()
        };
        let mut args = args.into_iter();
        while let Some(flag) = args.next() {
            let mut value = || args.next().ok_or_else(|| format!("{flag} needs a value"));
            match flag.as_str() {
                "--worker-id" => out.worker_id = value()?,
                "--tmp-dir" => out.tmp_dir = Some(value()?),
                "--s3-endpoint" => out.s3_endpoint = Some(value()?),
                "--memory-limit" => {
                    let v = value()?;
                    out.memory_limit =
                        Some(v.parse().map_err(|_| format!("--memory-limit {v:?}"))?);
                }
                "--max-execution-time" => {
                    let v = value()?;
                    out.max_execution_time_s = Some(
                        v.parse()
                            .map_err(|_| format!("--max-execution-time {v:?}"))?,
                    );
                }
                "--sandbox" => out.sandbox = value()?,
                other => return Err(format!("unknown argument {other:?}")),
            }
        }
        if out.sandbox != "none" {
            // R39.5: the OS sandbox for this binary is HE1 Task 40's. It never
            // runs unsealed when it was asked to be sealed.
            return Err(format!(
                "--sandbox {}: the Rust worker runs only with --sandbox none until HE1 Task 40",
                out.sandbox
            ));
        }
        Ok(out)
    }
}

/// Why the serve loop ended.
#[derive(Debug, PartialEq, Eq)]
pub enum End {
    /// The front closed the socket between frames: the normal end.
    Closed,
    /// The socket failed.
    Io(String),
    /// A frame this worker cannot read or does not expect.
    Protocol(String),
}

/// The worker's state: its engine settings, its binding and its stores.
pub struct Worker {
    ready: Ready,
    args: WorkerArgs,
    bound: Option<Bind>,
    runtime: tokio::runtime::Runtime,
    /// One store per bucket, kept across statements of the namespace.
    stores: HashMap<String, Arc<dyn ObjectStore>>,
}

impl std::fmt::Debug for Worker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Worker")
            .field("worker_id", &self.args.worker_id)
            .field("bound", &self.bound.as_ref().map(|b| &b.namespace))
            .finish()
    }
}

/// ClickHouse's error as the front renders it.
pub fn engine_error(e: &ChError) -> EngineError {
    EngineError {
        code: e.code,
        name: e.name.to_string(),
        message: e.message.clone(),
    }
}

fn error_frame(e: &ChError) -> Frame {
    Frame::Error {
        error: engine_error(e),
        poisoned: false,
    }
}

/// The worker's resident set now and at its peak (`VmRSS`, `VmHWM`), in
/// bytes; zeros where `/proc` is not there.
fn memory() -> (u64, u64) {
    let Ok(status) = std::fs::read_to_string("/proc/self/status") else {
        return (0, 0);
    };
    let field = |name: &str| {
        status
            .lines()
            .find_map(|l| l.strip_prefix(name))
            .and_then(|rest| rest.split_whitespace().next())
            .and_then(|kb| kb.parse::<u64>().ok())
            .map_or(0, |kb| kb * 1024)
    };
    (field("VmRSS:"), field("VmHWM:"))
}

/// Writes output as `Chunk` frames of at most [`CHUNK_BYTES`] as it comes, so
/// a result's first bytes leave before its last are written (plan HE1 Task
/// 36's streaming writers).
struct ChunkSink<'a, W: Write> {
    writer: &'a mut W,
    buffer: Vec<u8>,
    written: u64,
    failed: Option<String>,
}

impl<W: Write> ChunkSink<'_, W> {
    fn flush_full(&mut self, all: bool) -> std::io::Result<()> {
        while self.buffer.len() >= CHUNK_BYTES || (all && !self.buffer.is_empty()) {
            let take = self.buffer.len().min(CHUNK_BYTES);
            let piece: Vec<u8> = self.buffer.drain(..take).collect();
            let frame = Frame::Chunk(Chunk {
                bytes: Bytes::from(piece),
                // One document per statement: a block is never split for a
                // reader that needs it whole.
                continued: false,
            });
            if let Err(e) = FrameCodec::write(self.writer, &frame) {
                self.failed = Some(e.to_string());
                return Err(std::io::Error::other(e.to_string()));
            }
        }
        Ok(())
    }
}

impl<W: Write> Write for ChunkSink<'_, W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.buffer.extend_from_slice(buf);
        self.written += buf.len() as u64;
        self.flush_full(false)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Worker {
    /// A worker for `args`, `started` being when its process started.
    ///
    /// # Errors
    ///
    /// The runtime could not start.
    pub fn boot(args: WorkerArgs, started: Instant) -> Result<Self, EngineError> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_name("rworker")
            .build()
            .map_err(|e| EngineError {
                code: 0,
                name: "LOAMS_RWORKER_BOOT".to_string(),
                message: e.to_string(),
            })?;
        let mut settings: Vec<String> = loams_house_ipc::policy::chdb_defaults()
            .keys()
            .cloned()
            .collect();
        settings.sort();
        let ready = Ready {
            protocol: PROTOCOL_VERSION,
            pid: std::process::id(),
            chdb_version: String::new(),
            clickhouse_version: crate::registry::VERSION.to_string(),
            boot_ms: u32::try_from(started.elapsed().as_millis()).unwrap_or(u32::MAX),
            settings,
            s3_endpoint: args.s3_endpoint.clone(),
            engine: EngineKind::Rust,
        };
        Ok(Self {
            ready,
            args,
            bound: None,
            runtime,
            stores: HashMap::new(),
        })
    }

    /// The `Ready` frame this worker sends.
    pub fn ready(&self) -> &Ready {
        &self.ready
    }

    /// Sends `Ready`, then serves frames until the socket ends.
    pub fn serve<R: Read, W: Write + Send>(mut self, mut reader: R, mut writer: W) -> End {
        if let Err(e) = FrameCodec::write(&mut writer, &Frame::Ready(self.ready.clone())) {
            return End::Io(e.to_string());
        }
        loop {
            let frame = match FrameCodec::read(&mut reader) {
                Ok(Some(frame)) => frame,
                Ok(None) => return End::Closed,
                Err(loams_house_ipc::CodecError::Io(e)) => return End::Io(e.to_string()),
                Err(e) => return End::Protocol(e.to_string()),
            };
            let answer = match frame {
                Frame::Bind(bind) => self.bind(bind),
                Frame::Resolve(resolve) => vec![match resolve_frame(&resolve) {
                    Ok(resolution) => Frame::Resolved(resolution),
                    Err(e) => error_frame(&e),
                }],
                Frame::Classify(_) | Frame::Analyze(_) => {
                    vec![error_frame(&ChError::not_implemented(
                        "The Loams House Rust worker resolves statements with Resolve; \
                         Classify and Analyze are the chDB worker's",
                    ))]
                }
                Frame::Execute(execute) => {
                    if execute.input.is_some() {
                        // The front sends no `Input` without a spec, so none follow.
                        vec![error_frame(&ChError::not_implemented(
                            "INSERT bodies are written by chDB in HE1 (D1577), not by the \
                             Loams House Rust engine",
                        ))]
                    } else {
                        match self.execute(&execute, &mut writer) {
                            Ok(frames) => frames,
                            Err(end) => return end,
                        }
                    }
                }
                other => {
                    return End::Protocol(format!(
                        "a Rust worker does not expect {} here",
                        other.kind()
                    ));
                }
            };
            for frame in answer {
                if let Err(e) = FrameCodec::write(&mut writer, &frame) {
                    return End::Io(e.to_string());
                }
            }
        }
    }

    fn bind(&mut self, bind: Bind) -> Vec<Frame> {
        if let Some(bound) = &self.bound {
            return vec![Frame::Error {
                error: EngineError {
                    code: 0,
                    name: "LOAMS_ALREADY_BOUND".to_string(),
                    message: format!(
                        "this worker is bound to namespace {:?} and cannot serve {:?}",
                        bound.namespace, bind.namespace
                    ),
                },
                poisoned: true,
            }];
        }
        // The namespace's settings are checked as a statement's are, so a bad
        // one is refused once, here.
        if let Err(e) = crate::Settings::resolve(&bind.settings) {
            return vec![Frame::Error {
                error: engine_error(&e),
                poisoned: true,
            }];
        }
        self.bound = Some(bind);
        vec![Frame::Done]
    }

    /// The store a location is read from: the local file system for
    /// `file://`, else the bucket through the worker's endpoint.
    fn store(&mut self, location: &str) -> Result<Arc<dyn ObjectStore>, ChError> {
        let (scheme, rest) = location.split_once("://").ok_or_else(|| {
            ChError::bad_arguments(format!("A table location without a scheme: {location}"))
        })?;
        if scheme == "file" {
            return Ok(self
                .stores
                .entry(String::new())
                .or_insert_with(|| Arc::new(LocalFileSystem::new()))
                .clone());
        }
        let bucket = rest.split('/').next().unwrap_or_default().to_string();
        if let Some(store) = self.stores.get(&bucket) {
            return Ok(store.clone());
        }
        let endpoint = self
            .bound
            .as_ref()
            .and_then(|b| b.proxy_endpoint.clone())
            .or_else(|| self.args.s3_endpoint.clone())
            .ok_or_else(|| {
                ChError::not_implemented(format!(
                    "Table location {location}: this worker reads no bucket (it was started \
                     without --s3-endpoint)"
                ))
            })?;
        // `house-cache` signs upstream (D766): the worker's keys are dummies,
        // as chDB's views' are.
        let store = AmazonS3Builder::new()
            .with_endpoint(endpoint.trim_end_matches('/'))
            .with_bucket_name(&bucket)
            .with_region("us-east-1")
            .with_access_key_id("dummy")
            .with_secret_access_key("dummy")
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .build()
            .map_err(|e| ChError::bad_arguments(format!("The bucket {bucket}: {e}")))?;
        let store: Arc<dyn ObjectStore> = Arc::new(store);
        self.stores.insert(bucket, store.clone());
        Ok(store)
    }

    /// `Execute`: the answer's frames (`Stats` and `Done`, or `Error`), the
    /// `Chunk`s having gone out already. `Err` ends the serve loop.
    fn execute<W: Write + Send>(
        &mut self,
        execute: &Execute,
        writer: &mut W,
    ) -> Result<Vec<Frame>, End> {
        let started = Instant::now();
        let mut sink = ChunkSink {
            writer,
            buffer: Vec::new(),
            written: 0,
            failed: None,
        };
        let outcome = self.run(execute, &mut sink, started);
        if let Some(failure) = sink.failed.take() {
            return Err(End::Io(failure));
        }
        match outcome {
            Ok(rows) => {
                if let Err(e) = sink.flush_full(true) {
                    return Err(End::Io(e.to_string()));
                }
                let (rss, peak) = memory();
                let stats = Progress {
                    result_rows: rows,
                    result_bytes: sink.written,
                    elapsed_ns: u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX),
                    rss_bytes: rss,
                    peak_rss_bytes: peak,
                    ..Progress::default()
                };
                Ok(vec![Frame::Stats(stats), Frame::Done])
            }
            // An error after output started still ends the statement with
            // `Error`; the front tells the client the result broke off.
            Err(e) => {
                if let Err(io) = sink.flush_full(true) {
                    return Err(End::Io(io.to_string()));
                }
                Ok(vec![error_frame(&e)])
            }
        }
    }

    /// Opens the pins, runs the statement and writes its answer into `out`;
    /// the answer's row count.
    fn run<W: Write + Send>(
        &mut self,
        execute: &Execute,
        out: &mut ChunkSink<'_, W>,
        started: Instant,
    ) -> Result<u64, ChError> {
        if !execute.views.is_empty() {
            return Err(ChError::bad_arguments(
                "A Rust worker reads pins, not view DDL (hsw1 v2)",
            ));
        }
        let engine = Engine::new();
        let mut stores = Vec::with_capacity(execute.tables.len());
        for pin in &execute.tables {
            stores.push(self.store(&pin.location)?);
        }
        let database = execute
            .database
            .clone()
            .unwrap_or_else(|| "default".to_string());
        self.runtime.block_on(async {
            for (pin, store) in execute.tables.iter().zip(stores) {
                let provider = loams_house_iceberg::provider(pin, store, engine.registry()).await?;
                engine.catalog.insert_lake(&pin.db, &pin.name, provider);
                engine.catalog.add_database(&pin.db);
            }
            Ok::<_, ChError>(())
        })?;
        engine.catalog.add_database(&database);
        for table in &execute.inline {
            engine.set_inline(InlineTable::from_ipc(&table.name, &table.arrow_ipc)?)?;
        }
        // The namespace's settings, the statement's, then the front's caps,
        // which win (as `Limits` are applied after `settings` on chDB).
        let mut settings: Vec<(String, String)> = self
            .bound
            .as_ref()
            .map(|b| b.settings.clone())
            .unwrap_or_default();
        settings.extend(execute.settings.iter().cloned());
        settings.extend(execute.limits.as_settings());
        let (mut format_settings, settings) = FormatSettings::split(&settings)?;
        let answer = self.runtime.block_on(engine.query(
            &execute.sql,
            &execute.params,
            &settings,
            &database,
        ))?;
        format_settings.text = answer.settings.text();
        let name = if execute.format.trim().is_empty() {
            answer
                .format
                .clone()
                .unwrap_or_else(|| "TabSeparated".to_string())
        } else {
            execute.format.clone()
        };
        let format = Format::parse(&name)?;
        let columns = loams_house_formats::columns(&answer.schema)?;
        let rows: u64 = answer.batches.iter().map(|b| b.num_rows() as u64).sum();
        let stats = Stats {
            elapsed: started.elapsed(),
            ..Stats::default()
        };
        match execute.output {
            Output::Document { .. } => {
                let mut w =
                    loams_house_formats::writer_for(format, &columns, &format_settings, out)?;
                for batch in &answer.batches {
                    w.write_batch(batch)?;
                }
                w.finish(&stats)?;
            }
            // Each block a document of its own, as chDB's streaming ABI writes
            // them (HS1 R8.4), for `loams.house.v1`'s framers.
            Output::Blocks => {
                for batch in answer.batches.iter().filter(|b| b.num_rows() > 0) {
                    let mut w = loams_house_formats::writer_for(
                        format,
                        &columns,
                        &format_settings,
                        &mut *out,
                    )?;
                    w.write_batch(batch)?;
                    w.finish(&stats)?;
                    out.flush_full(true)
                        .map_err(|e| ChError::logical_error(e.to_string()))?;
                }
            }
        }
        Ok(rows)
    }
}

/// What a statement reads and calls, as the engine's front end reads it
/// (plan HE1 Task 22): the guard's resolution of a query (`SHOW TABLES` and
/// `SHOW DATABASES` as the `SELECT`s they become), or the object a metadata
/// statement names.
///
/// # Errors
///
/// What the guard refuses: `62` for text that does not parse, `48` for a
/// construct outside the profile, `344` for a denied table function.
pub fn resolve_frame(request: &Resolve) -> Result<Resolution, ChError> {
    let bound = loams_house_sql::params::bind(&request.sql, &request.params)?;
    let pre = loams_house_sql::lex::pre_pass(&bound)?;
    if let Some(meta) = loams_house_sql::meta::parse(&pre.sql)?
        && meta.show_select(&request.database).is_none()
    {
        return Ok(Resolution {
            tables: meta
                .tables()
                .into_iter()
                .map(|name| ResolvedTable {
                    name,
                    final_: false,
                })
                .collect(),
            meta: true,
            settings: pre.marks.settings,
            ..Resolution::default()
        });
    }
    let guarded = loams_house_sql::guard_in(&request.sql, &request.params, &request.database)?;
    let r = guarded.resolution;
    Ok(Resolution {
        tables: r
            .tables
            .into_iter()
            .map(|t| ResolvedTable {
                name: t.name,
                final_: t.final_,
            })
            .collect(),
        functions: r.functions.into_iter().collect(),
        table_functions: r.table_functions.into_iter().collect(),
        meta: false,
        settings: guarded.settings,
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn the_launchers_arguments_read() {
        let args = WorkerArgs::parse(
            [
                "--tmp-dir",
                "/w/1",
                "--worker-id",
                "w1",
                "--max-execution-time",
                "300",
                "--s3-endpoint",
                "http://127.0.0.1:9/",
                "--sandbox",
                "none",
            ]
            .map(String::from),
        )
        .unwrap();
        assert_eq!(args.worker_id, "w1");
        assert_eq!(args.s3_endpoint.as_deref(), Some("http://127.0.0.1:9/"));
        assert_eq!(args.max_execution_time_s, Some(300));
        // R39.5: never unsealed when asked to be sealed.
        assert!(WorkerArgs::parse(["--sandbox", "netns"].map(String::from)).is_err());
        assert!(WorkerArgs::parse(["--forwarder-port", "9180"].map(String::from)).is_err());
    }

    #[test]
    fn resolve_names_tables_functions_and_meta_objects() {
        let r = resolve_frame(&Resolve {
            sql: "SELECT count(), max(x) FROM db.t JOIN u USING (k)".into(),
            params: Vec::new(),
            database: "default".into(),
        })
        .unwrap();
        let names: Vec<_> = r
            .tables
            .iter()
            .map(|t| (t.name.clone(), t.final_))
            .collect();
        assert_eq!(
            names,
            vec![
                (vec!["db".to_string(), "t".to_string()], false),
                (vec!["u".to_string()], false)
            ]
        );
        assert!(r.functions.contains(&"count".to_string()), "{r:?}");
        assert!(!r.meta);
        let d = resolve_frame(&Resolve {
            sql: "DESCRIBE TABLE db.t".into(),
            params: Vec::new(),
            database: "default".into(),
        })
        .unwrap();
        assert!(d.meta);
        assert_eq!(d.tables[0].name, vec!["db".to_string(), "t".to_string()]);
        let e = resolve_frame(&Resolve {
            sql: "SELECT * FROM url('http://x', CSV)".into(),
            params: Vec::new(),
            database: "default".into(),
        })
        .unwrap_err();
        assert_eq!(e.code, 344, "{e}");
        // Outside the profile (until Task 27): 48, which `prefer-rust` falls
        // back on.
        let f = resolve_frame(&Resolve {
            sql: "SELECT * FROM t FINAL".into(),
            params: Vec::new(),
            database: "default".into(),
        })
        .unwrap_err();
        assert_eq!(f.code, 48, "{f}");
    }
}
