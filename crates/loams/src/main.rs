//! The `loams` binary.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use std::collections::BTreeMap;

use clap::{Parser, Subcommand};

#[cfg(feature = "transport")]
mod ca_cli;
mod migrate_cli;
use loams::{ClusterConfig, MetaBackend, Server, ServerConfig};
use loams_hot::Roles;

#[derive(Debug, Parser)]
#[command(
    name = "loams",
    version,
    about = "Loams: an object-storage-native database"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

/// Background-work tuning, for tests (the crash gate runs everything within
/// seconds). Hidden from `--help`.
#[derive(Debug, Default, clap::Args)]
struct Tuning {
    /// Segment WAL runs once they hold this many bytes.
    #[arg(long, hide = true)]
    segment_min_bytes: Option<u64>,
    /// Segment WAL runs whose newest record is this old.
    #[arg(long, hide = true)]
    segment_max_wal_age_ms: Option<u64>,
    /// How often the worker polls for tasks.
    #[arg(long, hide = true)]
    poll_interval_ms: Option<u64>,
    /// The worker's task lease TTL.
    #[arg(long, hide = true)]
    lease_ttl_ms: Option<u64>,
    /// How often retention runs.
    #[arg(long, hide = true)]
    retention_interval_ms: Option<u64>,
    /// Garbage collection's grace period. Also sets every freshness deadline
    /// to half of it: the segmenter's swap deadline, the link (and
    /// collection) commit delay, the collection index commit delay, the
    /// maintenance commit delay and the hot artifact commit delay.
    #[arg(long, hide = true)]
    gc_grace_ms: Option<u64>,
    /// How often garbage collection runs.
    #[arg(long, hide = true)]
    gc_interval_ms: Option<u64>,
    /// How long a small link batch waits for more records.
    #[arg(long, hide = true)]
    link_batch_interval_ms: Option<u64>,
    /// Most records per link commit.
    #[arg(long, hide = true)]
    link_batch_records: Option<usize>,
    /// Build a metastore snapshot after this many log entries.
    #[arg(long, hide = true)]
    snapshot_every: Option<u64>,
    /// Whether collections' implicit streams are trimmed.
    #[arg(long, hide = true, action = clap::ArgAction::Set)]
    collection_trim: Option<bool>,
    /// Rows before a collection's first vector index is built.
    #[arg(long, hide = true)]
    collection_index_min_rows: Option<u64>,
    /// Unindexed rows before a delta vector index segment is built.
    #[arg(long, hide = true)]
    collection_index_delta_min_rows: Option<u64>,
    /// How long a superseded collection manifest stays readable.
    #[arg(long, hide = true)]
    collection_retention_ms: Option<u64>,
    /// How often an idle collection is checked for index work.
    #[arg(long, hide = true)]
    collection_index_poll_interval_ms: Option<u64>,
    /// Most bytes one collection's tail index holds.
    #[arg(long, hide = true)]
    tail_max_bytes: Option<usize>,
    /// How long strong and at-least-token reads wait for the tail.
    #[arg(long, hide = true)]
    consistency_wait_ms: Option<u64>,
    /// How often the hot tier reconciles (M1.3).
    #[arg(long, hide = true)]
    hot_reconcile_interval_ms: Option<u64>,
    /// How long a stale hot artifact may wait for its rebuild.
    #[arg(long, hide = true)]
    hot_rebuild_max_staleness_ms: Option<u64>,
    /// Inserted rows that make a stale hot artifact due for a rebuild.
    #[arg(long, hide = true)]
    hot_rebuild_min_inserted: Option<u64>,
    /// How often an unchanged hot column is checked for a build.
    #[arg(long, hide = true)]
    hot_build_poll_interval_ms: Option<u64>,
    /// Whether split merges and Lance compaction run.
    #[arg(long, hide = true, value_enum)]
    maintenance: Option<HotSwitch>,
    /// How often an unchanged collection is checked for maintenance.
    #[arg(long, hide = true)]
    merge_poll_interval_ms: Option<u64>,
    /// The merge policy's smallest level, in docs.
    #[arg(long, hide = true)]
    merge_min_level_docs: Option<usize>,
    /// Small Lance fragments before a compaction runs.
    #[arg(long, hide = true)]
    compaction_min_small_fragments: Option<usize>,
    /// Rows per compacted Lance fragment.
    #[arg(long, hide = true)]
    compaction_target_rows: Option<usize>,
}

impl Tuning {
    fn apply(&self, config: &mut ServerConfig) {
        let ms = Duration::from_millis;
        if let Some(v) = self.segment_min_bytes {
            config.segmenter.min_bytes = v;
        }
        if let Some(v) = self.segment_max_wal_age_ms {
            config.segmenter.max_wal_age = ms(v);
        }
        if let Some(v) = self.poll_interval_ms {
            config.worker_poll_interval = ms(v);
        }
        if let Some(v) = self.lease_ttl_ms {
            config.worker_lease_ttl = ms(v);
        }
        if let Some(v) = self.retention_interval_ms {
            config.retention.interval = ms(v);
        }
        if let Some(v) = self.gc_grace_ms {
            config.gc.grace = ms(v);
            // Freshness deadlines must stay strictly below the grace period
            // (ServerConfig::validate).
            config.segmenter.swap_deadline = ms(v / 2);
            config.link.max_commit_delay = ms(v / 2);
            config.collection.max_commit_delay = ms(v / 2);
            config.collection.index_commit_delay = ms(v / 2);
            config.maintenance.commit_delay = ms(v / 2);
            config.hot_build.artifact_commit_delay = ms(v / 2);
        }
        if let Some(v) = self.gc_interval_ms {
            config.gc.interval = ms(v);
        }
        if let Some(v) = self.link_batch_interval_ms {
            config.link.batch_interval = ms(v);
        }
        if let Some(v) = self.link_batch_records {
            config.link.batch_records = v;
        }
        if let Some(v) = self.snapshot_every {
            config.snapshot_every = v;
        }
        if let Some(v) = self.collection_trim {
            config.collection.trim = v;
        }
        if let Some(v) = self.collection_index_min_rows {
            config.collection.index_min_rows = v;
        }
        if let Some(v) = self.collection_index_delta_min_rows {
            config.collection.index_delta_min_rows = v;
        }
        if let Some(v) = self.collection_retention_ms {
            config.collection.time_travel_retention = ms(v);
        }
        if let Some(v) = self.collection_index_poll_interval_ms {
            config.collection.index_poll_interval = ms(v);
        }
        if let Some(v) = self.tail_max_bytes {
            config.query.tail.max_bytes = v;
            // The byte budget stays at most half the tail (Task 15 rule 8;
            // row 15.5).
            let budget = &mut config.query.backpressure.max_unapplied_bytes;
            *budget = (*budget).min((v / 2) as u64);
        }
        if let Some(v) = self.consistency_wait_ms {
            config.query.read.consistency_wait = ms(v);
        }
        if let Some(v) = self.hot_reconcile_interval_ms {
            config.hot.reconcile_interval = ms(v);
        }
        if let Some(v) = self.hot_rebuild_max_staleness_ms {
            config.hot_build.rebuild_max_staleness = ms(v);
        }
        if let Some(v) = self.hot_rebuild_min_inserted {
            config.hot_build.rebuild_min_inserted = v;
        }
        if let Some(v) = self.hot_build_poll_interval_ms {
            config.hot_build.poll_interval = ms(v);
        }
        if let Some(switch) = self.maintenance {
            let on = switch == HotSwitch::On;
            config.maintenance.merge = on;
            config.maintenance.compaction = on;
        }
        if let Some(v) = self.merge_poll_interval_ms {
            config.maintenance.poll_interval = ms(v);
        }
        if let Some(v) = self.merge_min_level_docs {
            config.maintenance.merge_policy.min_level_num_docs = v;
        }
        if let Some(v) = self.compaction_min_small_fragments {
            config.maintenance.compaction_min_small_fragments = v;
        }
        if let Some(v) = self.compaction_target_rows {
            config.maintenance.compaction_target_rows = v;
        }
    }
}

/// `--hot on|off` (and `--maintenance on|off`, `--backpressure on|off`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
enum HotSwitch {
    On,
    Off,
}

/// The surfaces beside the HTTP API, shared by `dev`, `standalone` and
/// `cluster`.
#[derive(Debug, clap::Args)]
struct Native {
    /// Loams Git's listener for stock git with git tokens (feature `git`, GT1 Task 16):
    /// loopback only (127.0.0.0/8, ::1) until the unified auth plan (D111). Needs --git-tokens.
    #[arg(long)]
    git_listen: Option<SocketAddr>,
    /// The git token file (feature `git`): TOML `[[tokens]]` entries of a token's SHA-256 and
    /// its grant (namespace, repositories, access, branch prefixes).
    #[arg(long)]
    git_tokens: Option<PathBuf>,
    /// Lets only a workspace's owner and org admins read it (feature `git`); by default
    /// whoever may read a repository reads its workspaces.
    #[arg(long)]
    git_workspace_reads_owner: bool,
    /// Loams Graph's data directory (feature `graph`): graphs live under
    /// <DIR>/graphs/<graph_id>/ [default: <data-dir>/graph for dev; required
    /// for standalone unless --graph-ephemeral or --no-graph].
    #[arg(long, conflicts_with_all = ["graph_ephemeral", "no_graph"])]
    graph_data_dir: Option<PathBuf>,
    /// Keep graphs in memory (development only): a graph is lost on restart,
    /// and fails rather than reopening after an engine panic.
    #[arg(long, conflicts_with = "no_graph")]
    graph_ephemeral: bool,
    /// Serve no Loams Graph API (its RPCs answer feature_not_in_variant).
    #[arg(long)]
    no_graph: bool,
    /// Loams Graph: graph statements that may run at once in this process;
    /// past it a statement is refused with RESOURCE_EXHAUSTED [default: twice
    /// the cores, at most 32; at most 256].
    #[arg(long)]
    graph_statement_slots: Option<usize>,
    /// Loams Graph: the engine's own statement time limit, a backstop (it
    /// does not stop a statement inside one long operator), and the largest
    /// timeout a request may ask for [default: 30000; at most 300000].
    #[arg(long)]
    graph_query_timeout_ms: Option<u64>,
    /// Address of the Arrow Flight SQL listener [default: 127.0.0.1:8082
    /// for dev, 0.0.0.0:8082 for standalone].
    #[arg(long, conflicts_with = "no_flight_sql")]
    flight_sql_listen: Option<SocketAddr>,
    /// Serve no Flight SQL.
    #[arg(long)]
    no_flight_sql: bool,
    /// The connect socket (CC1 ruling R1.1): the main API on a Unix socket,
    /// mode 0660, for `loams-fabric connect`, taking API keys only. Also
    /// LOAMS_CONNECT_SOCKET. Put it in a volume only the engine and the
    /// connect role mount.
    #[arg(long)]
    connect_socket: Option<PathBuf>,
    /// MySQL wire listener for collection queries (loopback only).
    #[cfg(feature = "mysql-wire")]
    #[arg(long)]
    mysql_listen: Option<SocketAddr>,
    /// Namespace exposed on the MySQL wire listener.
    #[cfg(feature = "mysql-wire")]
    #[arg(long, requires = "mysql_listen")]
    mysql_namespace: Option<String>,
    /// PostgreSQL wire listener for collection queries (loopback only).
    #[cfg(feature = "pgwire")]
    #[arg(long)]
    pg_listen: Option<SocketAddr>,
    /// Namespace exposed on the PostgreSQL wire listener.
    #[cfg(feature = "pgwire")]
    #[arg(long, requires = "pg_listen")]
    pg_namespace: Option<String>,
    /// Native stream gRPC listener for Dapr protocol adapters (loopback only).
    #[cfg(feature = "stream-grpc")]
    #[arg(long)]
    stream_grpc_listen: Option<SocketAddr>,
    /// Address of the Qdrant REST API [default: 127.0.0.1:6333].
    #[arg(long, conflicts_with = "no_qdrant")]
    qdrant_listen: Option<SocketAddr>,
    /// Address of the Qdrant gRPC API [default: 127.0.0.1:6334].
    #[arg(long, conflicts_with = "no_qdrant")]
    qdrant_grpc_listen: Option<SocketAddr>,
    /// The namespace of Qdrant requests without a `Loams-Namespace`
    /// header [default: default].
    #[arg(long, conflicts_with = "no_qdrant")]
    qdrant_namespace: Option<String>,
    /// Serve no Qdrant API.
    #[arg(long)]
    no_qdrant: bool,
    /// Address of the Elasticsearch REST API [default: 127.0.0.1:9200].
    #[arg(long, conflicts_with = "no_es")]
    es_listen: Option<SocketAddr>,
    /// The namespace of Elasticsearch requests without an
    /// `Loams-Namespace` header [default: default].
    #[arg(long, conflicts_with = "no_es")]
    es_namespace: Option<String>,
    /// Serve no Elasticsearch API.
    #[arg(long)]
    no_es: bool,
    /// The built console to serve at /ui/ on the HTTP listeners, same-origin
    /// with the API [default: /usr/share/loams/console, where the images and
    /// the packages install it, when it holds a build].
    #[arg(long, conflicts_with = "no_console")]
    console_dir: Option<PathBuf>,
    /// Serve no console at /ui/.
    #[arg(long)]
    no_console: bool,
    /// How long a CloudEvent's `source` + `id` is remembered, so a retry does
    /// not append it again, in seconds [default: 3600, at most 86400].
    #[arg(long)]
    cloudevents_dedup_window: Option<u64>,
    /// Whether this node runs a hot tier, and whether reads use it when a
    /// request does not say (`Loams-Hot`).
    #[arg(long, value_enum, default_value = "on")]
    hot: HotSwitch,
    /// Make every collection's vectors and text hot on this process, without
    /// a catalog change.
    #[arg(long)]
    hot_pin_all: bool,
    /// Local directory of the hot tier [default: <data-dir>/hot].
    #[arg(long)]
    hot_dir: Option<PathBuf>,
    /// Local disk the hot tier may use, in bytes [default: 100 GiB].
    #[arg(long)]
    hot_nvme_bytes: Option<u64>,
    /// Memory the hot tier may use, in bytes [default: 8 GiB].
    #[arg(long)]
    hot_ram_bytes: Option<u64>,
    /// Whether collection writes are refused (429) while a collection's
    /// unapplied data is over its budget.
    #[arg(long, value_enum, default_value = "on")]
    backpressure: HotSwitch,
    /// Unapplied records per collection before writes are refused
    /// [default: 1000000].
    #[arg(long)]
    max_unapplied_records: Option<u64>,
    /// Unapplied bytes per collection before writes are refused, at most
    /// half the tail's bound [default: 128 MiB].
    #[arg(long)]
    max_unapplied_bytes: Option<u64>,
}

/// A non-empty environment variable.
fn env_value(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}


impl Native {
    /// Loams Graph's settings (GR1 Task 5). `dev` keeps graphs under `<data-dir>/graph` by
    /// default; `standalone` and `cluster` need `--graph-data-dir` (or `--graph-ephemeral`, or
    /// `--no-graph`), and the server refuses to start without one.
    /// Loams Git's listener and token file (GT1 Task 16).
    fn apply_git(&self, config: &mut ServerConfig) {
        #[cfg(feature = "git")]
        {
            config.git.listen = self.git_listen;
            config.git.tokens = self.git_tokens.clone();
            config.git.workspace_reads_owner_only = self.git_workspace_reads_owner;
        }
        #[cfg(not(feature = "git"))]
        {
            let _ = config;
            if self.git_listen.is_some()
                || self.git_tokens.is_some()
                || self.git_workspace_reads_owner
            {
                tracing::warn!("this build has no Loams Git (the git feature is off)");
            }
        }
    }

    fn apply_graph(&self, config: &mut ServerConfig, dev: bool) {
        #[cfg(feature = "graph")]
        {
            config.graph.enabled = !self.no_graph;
            config.graph.ephemeral = self.graph_ephemeral;
            if let Some(slots) = self.graph_statement_slots {
                config.graph.statement_slots = slots;
            }
            if let Some(ms) = self.graph_query_timeout_ms {
                config.graph.query_timeout = Duration::from_millis(ms);
            }
            if let Some(dir) = &self.graph_data_dir {
                config.graph.data_dir = Some(dir.clone());
            } else if !dev || self.graph_ephemeral {
                config.graph.data_dir = None;
            }
        }
        #[cfg(not(feature = "graph"))]
        {
            let _ = (config, dev);
            if self.graph_data_dir.is_some()
                || self.graph_ephemeral
                || self.graph_statement_slots.is_some()
                || self.graph_query_timeout_ms.is_some()
            {
                tracing::warn!("this build has no Loams Graph (the graph feature is off)");
            }
        }
    }

    fn apply(&self, config: &mut ServerConfig, default_flight: SocketAddr) {
        config.connect_socket = self
            .connect_socket
            .clone()
            .or_else(|| env_value("LOAMS_CONNECT_SOCKET").map(PathBuf::from));
        config.console_dir = match (self.no_console, &self.console_dir) {
            (true, _) => None,
            // An explicit directory is kept even without a build, so the
            // server says why /ui/ is not served.
            (false, Some(dir)) => Some(dir.clone()),
            (false, None) => loams::console::resolve(None),
        };
        config.flight_sql = if self.no_flight_sql {
            None
        } else {
            Some(self.flight_sql_listen.unwrap_or(default_flight))
        };
        #[cfg(feature = "mysql-wire")]
        {
            config.mysql_wire = self.mysql_listen.map(|addr| {
                loams::mysql_wire::MysqlConfig::new(
                    addr,
                    self.mysql_namespace
                        .clone()
                        .unwrap_or_else(|| "default".into()),
                )
            });
        }
        #[cfg(feature = "pgwire")]
        {
            config.pg = self.pg_listen.map(|addr| {
                loams::pg::PgConfig::new(
                    addr,
                    self.pg_namespace
                        .clone()
                        .unwrap_or_else(|| "default".into()),
                )
            });
        }
        #[cfg(feature = "stream-grpc")]
        {
            config.stream_grpc = self.stream_grpc_listen;
        }
        self.apply_qdrant(config);
        self.apply_es(config);
        let hot = self.hot == HotSwitch::On;
        config.query.hot_default = hot;
        config.hot.enabled = hot;
        config.hot.pin_all = self.hot_pin_all;
        if let Some(seconds) = self.cloudevents_dedup_window {
            config.cloudevents.dedup_window = std::time::Duration::from_secs(seconds);
        }
        if let Some(dir) = &self.hot_dir {
            config.hot.dir = dir.clone();
        }
        if let Some(v) = self.hot_nvme_bytes {
            config.hot.nvme_bytes = v;
        }
        if let Some(v) = self.hot_ram_bytes {
            config.hot.ram_bytes = v;
        }
        let backpressure = &mut config.query.backpressure;
        backpressure.enabled = self.backpressure == HotSwitch::On;
        if let Some(v) = self.max_unapplied_records {
            backpressure.max_unapplied_records = v;
        }
        if let Some(v) = self.max_unapplied_bytes {
            backpressure.max_unapplied_bytes = v;
        }
    }

    /// The Qdrant gateway, unless `--no-qdrant` (plan M1.4 Task 2, E12).
    #[cfg(feature = "qdrant")]
    fn apply_qdrant(&self, config: &mut ServerConfig) {
        config.qdrant = (!self.no_qdrant).then(|| {
            let mut qdrant = loams_qdrant::QdrantConfig::default();
            if let Some(addr) = self.qdrant_listen {
                qdrant.rest_listen = addr;
            }
            if let Some(addr) = self.qdrant_grpc_listen {
                qdrant.grpc_listen = addr;
            }
            if let Some(ns) = &self.qdrant_namespace {
                qdrant.namespace = ns.clone();
            }
            qdrant
        });
    }

    #[cfg(not(feature = "qdrant"))]
    fn apply_qdrant(&self, _config: &mut ServerConfig) {
        if self.qdrant_listen.is_some() || self.qdrant_grpc_listen.is_some() {
            tracing::warn!("this build has no Qdrant API (the qdrant feature is off)");
        }
    }


    /// The Elasticsearch gateway, unless `--no-es` (plan M1.5 Task 1, row
    /// E13).
    #[cfg(feature = "es")]
    fn apply_es(&self, config: &mut ServerConfig) {
        config.es = (!self.no_es).then(|| {
            let mut es = loams_es::EsConfig::default();
            if let Some(addr) = self.es_listen {
                es.listen = addr;
            }
            if let Some(ns) = &self.es_namespace {
                es.namespace = ns.clone();
            }
            es
        });
    }

    #[cfg(not(feature = "es"))]
    fn apply_es(&self, _config: &mut ServerConfig) {
        if self.es_listen.is_some() {
            tracing::warn!("this build has no Elasticsearch API (the es feature is off)");
        }
    }
}














#[derive(Debug, Subcommand)]
enum Command {
    /// Run everything in one process, with data in a local directory.
    Dev {
        /// Holds the metastore and the local bucket.
        #[arg(long, default_value = ".loams")]
        data_dir: PathBuf,
        /// Address of the HTTP API.
        #[arg(long, default_value = "127.0.0.1:8080")]
        listen: SocketAddr,
        /// How long appends are buffered before a WAL flush.
        #[arg(long)]
        flush_interval_ms: Option<u64>,
        /// The metastore: tikv://<pd-host:port>[,<pd…>]/<keyspace> runs it on
        /// TiKV [default: the embedded store in --data-dir].
        #[arg(long, value_parser = MetaBackend::parse)]
        meta: Option<MetaBackend>,
        #[command(flatten)]
        native: Native,
        #[command(flatten)]
        tuning: Box<Tuning>,
    },
    /// Run everything in one process, with data in an object-store bucket.
    Standalone {
        /// Object store URL, such as s3://bucket/prefix, gs://bucket or file:///dir.
        #[arg(long)]
        bucket: String,
        /// Holds the metastore's local database.
        #[arg(long, default_value = ".loams")]
        data_dir: PathBuf,
        /// Address of the HTTP API.
        #[arg(long, default_value = "127.0.0.1:8080")]
        listen: SocketAddr,
        /// The metastore: tikv://<pd-host:port>[,<pd…>]/<keyspace> runs it on
        /// TiKV [default: the embedded store in --data-dir].
        #[arg(long, value_parser = MetaBackend::parse)]
        meta: Option<MetaBackend>,
        #[command(flatten)]
        native: Native,
    },
    /// Run one node of a cluster: the roles given, a metastore replica over
    /// HTTP, and data in an object-store bucket. `--listen` must be on a
    /// private network: the internal routes are unauthenticated.
    Cluster {
        /// This node's id (unique in the cluster).
        #[arg(long)]
        node_id: u64,
        /// A comma-separated subset of meta,log,query,worker,gateway.
        #[arg(long, value_parser = parse_roles)]
        roles: Roles,
        /// Address of this node's HTTP listener (API, internal and metastore routes).
        #[arg(long)]
        listen: SocketAddr,
        /// Use the listener inherited on stdin (cluster test harness only).
        #[arg(long, hide = true)]
        listen_stdin: bool,
        /// The ip:port other nodes reach this node at [default: --listen].
        #[arg(long)]
        advertise: Option<String>,
        /// The meta nodes: id=host:port,…
        #[arg(long, value_parser = loams::cluster::parse_peers)]
        peers: BTreeMap<u64, String>,
        /// Object store URL, such as s3://bucket/prefix, gs://bucket or file:///dir.
        #[arg(long)]
        bucket: String,
        /// Holds the metastore replica's local database and the hot tier.
        #[arg(long, default_value = ".loams")]
        data_dir: PathBuf,
        /// This node's zone; owners of a collection spread across zones.
        #[arg(long, default_value = "")]
        zone: String,
        /// Owners per collection.
        #[arg(long, default_value_t = 1)]
        replication: usize,
        /// How long appends are buffered before a WAL flush.
        #[arg(long, hide = true)]
        flush_interval_ms: Option<u64>,
        /// The node registry's lease TTL.
        #[arg(long, hide = true)]
        registry_ttl_ms: Option<u64>,
        /// How long a learner's node lease may be expired before the
        /// learner is removed from the metastore.
        #[arg(long, hide = true)]
        learner_expiry_ms: Option<u64>,
        /// How often the learner eviction task runs.
        #[arg(long, hide = true)]
        membership_interval_ms: Option<u64>,
        #[command(flatten)]
        native: Native,
        #[command(flatten)]
        tuning: Box<Tuning>,
    },
    /// Warm a collection on the node that owns it (`POST …/warm`).
    Warm {
        /// `<namespace>/<collection>`.
        target: String,
        /// The server to ask.
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        server: String,
    },
    /// Upgrades (design §54): migrate the stack's stores to this release,
    /// before the engine starts (the compose `migrate` service).
    Migrate {
        #[command(subcommand)]
        command: migrate_cli::MigrateCommand,
    },
    /// The deployment's internal CA (design §83 §6, CT1 Task 3): `init`
    /// makes the root and intermediate, `token` issues join tokens,
    /// `revoke` adds to the deny list, `rotate intermediate` replaces the
    /// intermediate, `status` shows it all. Works on the stores the way
    /// `loams migrate` does.
    #[cfg(feature = "transport")]
    Ca {
        #[command(subcommand)]
        command: ca_cli::CaCommand,
    },
    /// Upgrade a self-hosted compose stack one release at a time, with a
    /// snapshot first (design §54 §10): `check`, `status`, `snapshots`.
    Upgrade(loams_upgrade::UpgradeArgs),
    /// Engine authentication (LOAMS_AUTH_MODE): API keys.
    Auth {
        #[command(subcommand)]
        command: AuthCommand,
    },
}

/// `loams auth …`: commands that start no server.
#[derive(Debug, Subcommand)]
enum AuthCommand {
    /// Create an API key: prints the key once (keep it; it is not stored)
    /// on stdout, and on stderr the line to append to LOAMS_API_KEYS_FILE
    /// (with --append, appends it there itself).
    NewKey {
        /// A label for the key, shown as the principal's name.
        #[arg(long, default_value = "")]
        label: String,
        /// Append the hashed line to this key file (created mode 0600).
        #[arg(long)]
        append: Option<PathBuf>,
    },
}

/// `loams auth new-key`.
fn auth_command(command: &AuthCommand) -> ExitCode {
    match command {
        AuthCommand::NewKey { label, append } => {
            let (key, line) = loams::auth::api_key::new_key(label);
            if let Some(path) = append {
                use std::io::Write as _;
                let mut options = std::fs::OpenOptions::new();
                options.create(true).append(true);
                #[cfg(unix)]
                std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
                let written = options
                    .open(path)
                    .and_then(|mut file| writeln!(file, "{line}"));
                if let Err(err) = written {
                    eprintln!("loams: {}: {err}", path.display());
                    return ExitCode::FAILURE;
                }
                eprintln!("appended the key's hash to {}", path.display());
            } else {
                eprintln!("append this line to LOAMS_API_KEYS_FILE:\n{line}");
            }
            println!("{key}");
            ExitCode::SUCCESS
        }
    }
}


/// Flight SQL's default address for `loams dev`.
const DEV_FLIGHT_SQL: SocketAddr = SocketAddr::V4(std::net::SocketAddrV4::new(
    std::net::Ipv4Addr::LOCALHOST,
    8082,
));
/// Flight SQL's default address for `loams standalone`.
const STANDALONE_FLIGHT_SQL: SocketAddr = SocketAddr::V4(std::net::SocketAddrV4::new(
    std::net::Ipv4Addr::UNSPECIFIED,
    8082,
));

fn parse_roles(s: &str) -> Result<Roles, String> {
    Roles::parse(s).map_err(|err| err.to_string())
}

fn config(command: Command) -> ServerConfig {
    match command {
        Command::Cluster {
            node_id,
            roles,
            listen,
            listen_stdin,
            advertise,
            peers,
            bucket,
            data_dir,
            zone,
            replication,
            flush_interval_ms,
            registry_ttl_ms,
            learner_expiry_ms,
            membership_interval_ms,
            native,
            tuning,
        } => {
            let ms = Duration::from_millis;
            let mut config = ServerConfig::new(data_dir);
            config.listen = listen;
            config.bucket = Some(bucket);
            if let Some(v) = flush_interval_ms {
                config.log.flush_interval = ms(v);
            }
            let advertise = advertise.unwrap_or_else(|| listen.to_string());
            let mut cluster = ClusterConfig::new(node_id, roles, advertise, peers);
            cluster.listen_stdin = listen_stdin;
            cluster.zone = zone;
            cluster.replication = replication;
            if let Some(v) = registry_ttl_ms {
                // Renew three times per TTL; refresh at least that often.
                cluster.registry.lease_ttl = ms(v);
                cluster.registry.renew_every = ms((v / 3).max(1));
                cluster.registry.refresh_every = ms((v / 4).clamp(1, 1000));
            }
            if let Some(v) = learner_expiry_ms {
                cluster.learner_expiry = ms(v);
            }
            if let Some(v) = membership_interval_ms {
                cluster.membership_interval = ms(v);
            }
            config.cluster = Some(cluster);
            native.apply(&mut config, STANDALONE_FLIGHT_SQL);
            native.apply_graph(&mut config, false);
            native.apply_git(&mut config);
            tuning.apply(&mut config);
            config
        }
        Command::Warm { .. } => unreachable!("loams warm starts no server"),
        Command::Auth { .. } => unreachable!("loams auth starts no server"),
        Command::Migrate { .. } => unreachable!("loams migrate starts no server"),
        #[cfg(feature = "transport")]
        Command::Ca { .. } => unreachable!("loams ca starts no server"),
        Command::Upgrade(_) => unreachable!("loams upgrade starts no server"),
        Command::Dev {
            data_dir,
            listen,
            flush_interval_ms,
            meta,
            native,
            tuning,
        } => {
            let mut config = ServerConfig::new(data_dir);
            config.listen = listen;
            config.meta = meta.unwrap_or_default();
            if let Some(ms) = flush_interval_ms {
                config.log.flush_interval = Duration::from_millis(ms);
            }
            native.apply(&mut config, DEV_FLIGHT_SQL);
            native.apply_graph(&mut config, true);
            native.apply_git(&mut config);
            tuning.apply(&mut config);
            // Q603's proposed default: `loams dev` publishes the schema of
            // the Connect API on the main port (design §44 §4), a production
            // deployment does not unless it asks.
            config.reflection = true;
            config
        }
        Command::Standalone {
            bucket,
            data_dir,
            listen,
            meta,
            native,
        } => {
            let mut config = ServerConfig::new(data_dir);
            config.listen = listen;
            config.meta = meta.unwrap_or_default();
            config.bucket = Some(bucket);
            native.apply(&mut config, STANDALONE_FLIGHT_SQL);
            native.apply_graph(&mut config, false);
            native.apply_git(&mut config);
            config
        }
    }
}

/// Resolves on SIGINT or SIGTERM.
async fn shutdown_signal() {
    let interrupt = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    _ = interrupt => {}
                    _ = terminate.recv() => {}
                }
            }
            Err(_) => {
                let _ = interrupt.await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = interrupt.await;
    }
}

/// The crash gate's kill -9 proxy (M0.4 plan ruling 2): with the
/// `failpoints` feature, `LOAMS_FAILPOINTS="name[,name…]"` arms each named
/// failpoint to call `std::process::abort()` (no destructors, no flush) on
/// its `LOAMS_FAILPOINT_HIT`-th hit (default 1).
#[cfg(feature = "failpoints")]
fn arm_failpoints() -> Result<(), String> {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    let Ok(names) = std::env::var("LOAMS_FAILPOINTS") else {
        return Ok(());
    };
    let hit: u64 = match std::env::var("LOAMS_FAILPOINT_HIT") {
        Ok(n) => n
            .parse()
            .map_err(|_| format!("LOAMS_FAILPOINT_HIT must be a number, got {n:?}"))?,
        Err(_) => 1,
    };
    for name in names.split(',').map(str::trim).filter(|n| !n.is_empty()) {
        let hits = Arc::new(AtomicU64::new(0));
        let point = name.to_string();
        fail::cfg_callback(name, move || {
            if hits.fetch_add(1, Ordering::SeqCst) + 1 == hit {
                eprintln!("loams: failpoint {point} hit {hit} times; aborting");
                std::process::abort();
            }
        })?;
    }
    Ok(())
}

#[cfg(not(feature = "failpoints"))]
fn arm_failpoints() -> Result<(), String> {
    if std::env::var_os("LOAMS_FAILPOINTS").is_some() {
        return Err("LOAMS_FAILPOINTS is set, but this build has no failpoints \
                    (build with --features failpoints)"
            .to_string());
    }
    Ok(())
}

/// `loams warm <namespace>/<collection>`: POSTs the warm request, prints
/// the response body, and exits 0 on a 2xx status, else 1 with the error
/// message on stderr.
async fn warm(target: &str, server: &str) -> ExitCode {
    let Some((ns, collection)) = target.split_once('/') else {
        eprintln!("loams: expected <namespace>/<collection>, got {target:?}");
        return ExitCode::FAILURE;
    };
    let url = format!(
        "{}/v1/namespaces/{ns}/collections/{collection}/warm",
        server.trim_end_matches('/')
    );
    let response = match reqwest::Client::new()
        .post(&url)
        .json(&serde_json::json!({}))
        .send()
        .await
    {
        Ok(response) => response,
        Err(err) => {
            eprintln!("loams: {url}: {err}");
            return ExitCode::FAILURE;
        }
    };
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    if status.is_success() {
        println!("{body}");
        return ExitCode::SUCCESS;
    }
    let message = serde_json::from_str::<serde_json::Value>(&body)
        .ok()
        .and_then(|value| value["message"].as_str().map(str::to_string))
        .unwrap_or(body);
    eprintln!("loams: {status}: {message}");
    ExitCode::FAILURE
}



fn main() -> ExitCode {
    let cli = Cli::parse();
    // A client (UP1 Task 12): it drives the container runtime, never the
    // stores, and needs no async runtime.
    if let Command::Upgrade(args) = &cli.command {
        return loams_upgrade::run(args);
    }
    serve(cli)
}

#[tokio::main]
async fn serve(cli: Cli) -> ExitCode {
    // The one-shot commands print their result (JSON with `--output json`)
    // on stdout, so their logs go to stderr: a warning (the embedded
    // metastore's election under load) must not come before the JSON.
    let logs_to_stderr = matches!(
        cli.command,
        Command::Migrate { .. } | Command::Warm { .. } | Command::Auth { .. }
    );
    #[cfg(feature = "transport")]
    let logs_to_stderr = logs_to_stderr || matches!(cli.command, Command::Ca { .. });
    let logs = tracing_subscriber::fmt().with_env_filter(
        tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,openraft=warn")),
    );
    if logs_to_stderr {
        logs.with_writer(std::io::stderr).init();
    } else {
        logs.init();
    }
    if let Command::Warm { target, server } = &cli.command {
        return warm(target, server).await;
    }
    if let Command::Auth { command } = &cli.command {
        return auth_command(command);
    }
    if let Command::Migrate { .. } = &cli.command {
        let Command::Migrate { command } = cli.command else {
            unreachable!("matched above")
        };
        return migrate_cli::run(command).await;
    }
    #[cfg(feature = "transport")]
    if let Command::Ca { command } = &cli.command {
        return ca_cli::run(command).await;
    }
    if let Err(err) = arm_failpoints() {
        eprintln!("loams: {err}");
        return ExitCode::FAILURE;
    }
    let mut config = config(cli.command);
    config.auth = match loams::auth::AuthConfig::from_env() {
        Ok(auth) => auth,
        Err(err) => {
            eprintln!("loams: {err}");
            return ExitCode::FAILURE;
        }
    };
    config.console = match loams::console::ConsoleOptions::from_env() {
        Ok(console) => console,
        Err(err) => {
            eprintln!("loams: {err}");
            return ExitCode::FAILURE;
        }
    };
    config.tls = match loams::tls::TlsConfig::from_env() {
        Ok(tls) => tls,
        Err(err) => {
            eprintln!("loams: {err}");
            return ExitCode::FAILURE;
        }
    };
    let server = match Server::start(config).await {
        Ok(server) => server,
        Err(loams::ServerError::Startup { code, detail }) => {
            // Design §54 §4.3: one line with the code, exit 78 (EX_CONFIG).
            tracing::error!(code, %detail, "refusing to start");
            eprintln!("loams: refusing to start: {code}: {detail}");
            return ExitCode::from(loams_migrate::startup::EXIT_REFUSED);
        }
        Err(err) => {
            eprintln!("loams: {err}");
            return ExitCode::FAILURE;
        }
    };
    // Plan M1.4 Task 2 rule 2: before the HTTP line, which harnesses wait for.
    #[cfg(feature = "qdrant")]
    if let (Some(rest), Some(grpc)) = (server.qdrant_rest_addr(), server.qdrant_grpc_addr()) {
        println!("loams qdrant REST listening on http://{rest}");
        println!("loams qdrant gRPC listening on grpc://{grpc}");
    }
    // Plan M1.5 Task 1 (row E13): also before the HTTP line.
    #[cfg(feature = "es")]
    if let Some(addr) = server.es_addr() {
        println!("loams es listening on http://{addr}");
    }
    println!("loams listening on http://{}", server.local_addr());
    // M1.6 W14, M1.7 A4: printed once the listener is bound.
    if let Some(addr) = server.flight_sql_addr() {
        println!("loams flight sql listening on grpc://{addr}");
    }
    #[cfg(feature = "mysql-wire")]
    if let Some(addr) = server.mysql_wire_addr() {
        println!("loams MySQL wire listening on mysql://{addr}");
    }
    #[cfg(feature = "pgwire")]
    if let Some(addr) = server.pg_addr() {
        println!("loams PostgreSQL wire listening on postgres://{addr}");
    }
    #[cfg(feature = "stream-grpc")]
    if let Some(addr) = server.stream_grpc_addr() {
        println!("loams stream gRPC listening on grpc://{addr}");
    }
    shutdown_signal().await;
    tracing::info!("shutting down");
    match server.shutdown().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("loams: shutdown failed: {err}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dev_config(args: &[&str]) -> ServerConfig {
        let cli = Cli::try_parse_from(["loams", "dev"].iter().chain(args)).expect("parse");
        config(cli.command)
    }


    /// GR1 Task 5: `loams dev` keeps graphs under `<data-dir>/graph`; `standalone` has no graph
    /// data dir unless one is given (and the server then refuses to start), and
    /// `--graph-ephemeral` / `--no-graph` say so explicitly.
    #[cfg(feature = "graph")]
    #[test]
    fn graph_data_dir_defaults_per_command() {
        let dev = dev_config(&["--data-dir", "/d"]);
        assert_eq!(
            dev.graph.data_dir,
            Some(std::path::PathBuf::from("/d/graph"))
        );
        assert!(dev.graph.enabled && !dev.graph.ephemeral);
        let parse = |args: &[&str]| {
            let cli = Cli::try_parse_from(
                ["loams", "standalone", "--bucket", "file:///b"]
                    .iter()
                    .chain(args),
            )
            .expect("parse");
            config(cli.command)
        };
        let standalone = parse(&[]);
        assert_eq!(standalone.graph.data_dir, None);
        assert!(
            standalone.validate().is_err(),
            "refuses without a graph data dir"
        );
        let given = parse(&["--graph-data-dir", "/g"]);
        assert_eq!(given.graph.data_dir, Some(std::path::PathBuf::from("/g")));
        let ephemeral = parse(&["--graph-ephemeral"]);
        assert!(ephemeral.graph.ephemeral && ephemeral.graph.data_dir.is_none());
        let off = parse(&["--no-graph"]);
        assert!(!off.graph.enabled);
        let capped = parse(&[
            "--graph-ephemeral",
            "--graph-statement-slots",
            "3",
            "--graph-query-timeout-ms",
            "1500",
        ]);
        assert_eq!(capped.graph.statement_slots, 3);
        assert_eq!(
            capped.graph.query_timeout,
            std::time::Duration::from_millis(1500)
        );
        assert!(capped.validate().is_ok());
        assert!(
            parse(&["--graph-ephemeral", "--graph-statement-slots", "0"])
                .validate()
                .is_err()
        );
        // At most 256 (GR1 Task 6 fix round 1, M4).
        assert!(
            parse(&["--graph-ephemeral", "--graph-statement-slots", "256"])
                .validate()
                .is_ok()
        );
        assert!(
            parse(&["--graph-ephemeral", "--graph-statement-slots", "257"])
                .validate()
                .is_err()
        );
        assert!(
            parse(&["--graph-ephemeral", "--graph-query-timeout-ms", "0"])
                .validate()
                .is_err()
        );
    }

    /// Q603's proposed default: `loams dev` publishes the Connect schema on
    /// the main port, and nothing else does unless it asks.
    #[test]
    fn dev_serves_reflection_and_the_other_commands_do_not() {
        assert!(dev_config(&[]).reflection);
        assert!(!ServerConfig::new("/tmp/x").reflection);
    }

    /// Ruling 22, controller ruling P2: `--gc-grace-ms` lowers every
    /// freshness deadline to half of it, so the config still validates.
    #[test]
    fn gc_grace_lowers_every_deadline_to_half() {
        let config = dev_config(&["--gc-grace-ms", "1500"]);
        let half = Duration::from_millis(750);
        assert_eq!(config.gc.grace, Duration::from_millis(1500));
        assert_eq!(config.segmenter.swap_deadline, half);
        assert_eq!(config.link.max_commit_delay, half);
        assert_eq!(config.collection.max_commit_delay, half);
        assert_eq!(config.collection.index_commit_delay, half);
        assert_eq!(config.maintenance.commit_delay, half);
        assert_eq!(config.hot_build.artifact_commit_delay, half);
        config.validate().expect("valid");
    }

    #[test]
    fn flight_sql_and_hot_flags_set_the_config() {
        let config = dev_config(&[]);
        assert_eq!(config.flight_sql, Some("127.0.0.1:8082".parse().unwrap()));
        assert!(config.query.hot_default);
        let config = dev_config(&["--flight-sql-listen", "127.0.0.1:9000", "--hot=off"]);
        assert_eq!(config.flight_sql, Some("127.0.0.1:9000".parse().unwrap()));
        assert!(!config.query.hot_default);
        let config = dev_config(&["--no-flight-sql", "--hot", "on"]);
        assert_eq!(config.flight_sql, None);
        assert!(config.query.hot_default);
        assert!(
            Cli::try_parse_from([
                "loams",
                "dev",
                "--no-flight-sql",
                "--flight-sql-listen",
                "127.0.0.1:1"
            ])
            .is_err()
        );
        assert!(Cli::try_parse_from(["loams", "dev", "--hot", "maybe"]).is_err());
        let cli = Cli::try_parse_from(["loams", "standalone", "--bucket", "file:///tmp/b"])
            .expect("parse");
        assert_eq!(
            config_of(cli).flight_sql,
            Some("0.0.0.0:8082".parse().unwrap())
        );
        let config = dev_config(&["--tail-max-bytes", "4096", "--consistency-wait-ms", "250"]);
        assert_eq!(config.query.tail.max_bytes, 4096);
        assert_eq!(config.query.backpressure.max_unapplied_bytes, 2048);
        config.validate().expect("a lowered budget");
        assert_eq!(
            config.query.read.consistency_wait,
            Duration::from_millis(250)
        );
    }

    #[cfg(feature = "qdrant")]

    #[cfg(feature = "stream-grpc")]
    #[test]
    fn stream_grpc_flag_sets_the_config() {
        assert_eq!(dev_config(&[]).stream_grpc, None);
        let config = dev_config(&["--stream-grpc-listen", "127.0.0.1:8091"]);
        assert_eq!(config.stream_grpc, Some("127.0.0.1:8091".parse().unwrap()));
    }

    #[test]
    fn qdrant_flags_set_the_config() {
        let qdrant = dev_config(&[]).qdrant.expect("on by default");
        assert_eq!(qdrant.rest_listen, "127.0.0.1:6333".parse().unwrap());
        assert_eq!(qdrant.grpc_listen, "127.0.0.1:6334".parse().unwrap());
        assert_eq!(qdrant.namespace, "default");
        let qdrant = dev_config(&[
            "--qdrant-listen",
            "127.0.0.1:0",
            "--qdrant-grpc-listen",
            "127.0.0.1:1",
            "--qdrant-namespace",
            "acme",
        ])
        .qdrant
        .expect("on");
        assert_eq!(qdrant.rest_listen, "127.0.0.1:0".parse().unwrap());
        assert_eq!(qdrant.grpc_listen, "127.0.0.1:1".parse().unwrap());
        assert_eq!(qdrant.namespace, "acme");
        assert!(dev_config(&["--no-qdrant"]).qdrant.is_none());
        assert!(
            Cli::try_parse_from([
                "loams",
                "dev",
                "--no-qdrant",
                "--qdrant-listen",
                "127.0.0.1:1"
            ])
            .is_err()
        );
        let cli = Cli::try_parse_from(["loams", "standalone", "--bucket", "file:///tmp/b"])
            .expect("parse");
        assert!(config_of(cli).qdrant.is_some());
        let cluster = cluster_config(&[
            "--node-id",
            "1",
            "--roles",
            "meta,gateway",
            "--listen",
            "127.0.0.1:7001",
            "--peers",
            "1=127.0.0.1:7001",
            "--bucket",
            "file:///tmp/b",
            "--no-qdrant",
        ])
        .expect("parse");
        assert!(cluster.qdrant.is_none());
        // ServerConfig::new serves no Qdrant API (E12).
        assert!(ServerConfig::new("/tmp/x").qdrant.is_none());
    }

    #[cfg(feature = "es")]
    #[test]
    fn es_flags_set_the_config() {
        let es = dev_config(&[]).es.expect("on by default");
        assert_eq!(es.listen, "127.0.0.1:9200".parse().unwrap());
        assert_eq!(es.namespace, "default");
        let es = dev_config(&["--es-listen", "127.0.0.1:0", "--es-namespace", "acme"])
            .es
            .expect("on");
        assert_eq!(es.listen, "127.0.0.1:0".parse().unwrap());
        assert_eq!(es.namespace, "acme");
        assert!(dev_config(&["--no-es"]).es.is_none());
        assert!(
            Cli::try_parse_from(["loams", "dev", "--no-es", "--es-listen", "127.0.0.1:1"]).is_err()
        );
        // D111: loopback in every mode.
        let cli = Cli::try_parse_from(["loams", "standalone", "--bucket", "file:///tmp/b"])
            .expect("parse");
        let es = config_of(cli).es.expect("standalone serves it");
        assert_eq!(es.listen, "127.0.0.1:9200".parse().unwrap());
        let cluster = cluster_config(&[
            "--node-id",
            "1",
            "--roles",
            "meta,gateway",
            "--listen",
            "127.0.0.1:7001",
            "--peers",
            "1=127.0.0.1:7001",
            "--bucket",
            "file:///tmp/b",
        ])
        .expect("parse");
        assert_eq!(
            cluster.es.expect("cluster serves it").listen,
            "127.0.0.1:9200".parse().unwrap()
        );
        let cluster = cluster_config(&[
            "--node-id",
            "1",
            "--roles",
            "meta,gateway",
            "--listen",
            "127.0.0.1:7001",
            "--peers",
            "1=127.0.0.1:7001",
            "--bucket",
            "file:///tmp/b",
            "--no-es",
        ])
        .expect("parse");
        assert!(cluster.es.is_none());
        // ServerConfig::new serves no Elasticsearch API (row E13).
        assert!(ServerConfig::new("/tmp/x").es.is_none());
    }

    #[test]
    fn backpressure_flags_set_the_config() {
        let config = dev_config(&[]);
        assert!(config.query.backpressure.enabled);
        assert_eq!(config.query.backpressure.max_unapplied_records, 1_000_000);
        assert_eq!(config.query.backpressure.max_unapplied_bytes, 128 << 20);
        let config = dev_config(&[
            "--backpressure",
            "off",
            "--max-unapplied-records",
            "7",
            "--max-unapplied-bytes",
            "1000",
        ]);
        assert!(!config.query.backpressure.enabled);
        assert_eq!(config.query.backpressure.max_unapplied_records, 7);
        assert_eq!(config.query.backpressure.max_unapplied_bytes, 1000);
        assert!(Cli::try_parse_from(["loams", "dev", "--backpressure", "maybe"]).is_err());
        let cli = Cli::try_parse_from([
            "loams",
            "standalone",
            "--bucket",
            "file:///tmp/b",
            "--max-unapplied-records",
            "9",
        ])
        .expect("parse");
        assert_eq!(config_of(cli).query.backpressure.max_unapplied_records, 9);
    }

    fn config_of(cli: Cli) -> ServerConfig {
        config(cli.command)
    }

    #[test]
    fn hot_and_maintenance_flags_set_the_config() {
        let config = dev_config(&[]);
        assert!(config.hot.enabled && !config.hot.pin_all);
        assert!(config.maintenance.merge && config.maintenance.compaction);
        let config = dev_config(&[
            "--hot=off",
            "--hot-pin-all",
            "--hot-dir",
            "/tmp/h",
            "--hot-nvme-bytes",
            "1000",
            "--hot-ram-bytes",
            "2000",
            "--hot-reconcile-interval-ms",
            "50",
            "--hot-rebuild-max-staleness-ms",
            "500",
            "--hot-rebuild-min-inserted",
            "7",
            "--hot-build-poll-interval-ms",
            "100",
            "--maintenance",
            "off",
            "--merge-poll-interval-ms",
            "30",
            "--merge-min-level-docs",
            "5",
            "--compaction-min-small-fragments",
            "4",
            "--compaction-target-rows",
            "99",
        ]);
        assert!(!config.hot.enabled && !config.query.hot_default);
        assert!(config.hot.pin_all);
        assert_eq!(config.hot.dir, PathBuf::from("/tmp/h"));
        assert_eq!((config.hot.nvme_bytes, config.hot.ram_bytes), (1000, 2000));
        assert_eq!(config.hot.reconcile_interval, Duration::from_millis(50));
        assert_eq!(
            config.hot_build.rebuild_max_staleness,
            Duration::from_millis(500)
        );
        assert_eq!(config.hot_build.rebuild_min_inserted, 7);
        assert_eq!(config.hot_build.poll_interval, Duration::from_millis(100));
        assert!(!config.maintenance.merge && !config.maintenance.compaction);
        assert_eq!(config.maintenance.poll_interval, Duration::from_millis(30));
        assert_eq!(config.maintenance.merge_policy.min_level_num_docs, 5);
        assert_eq!(config.maintenance.compaction_min_small_fragments, 4);
        assert_eq!(config.maintenance.compaction_target_rows, 99);
        let cli = Cli::try_parse_from([
            "loams",
            "standalone",
            "--bucket",
            "file:///tmp/b",
            "--hot-pin-all",
        ])
        .expect("parse");
        assert!(config_of(cli).hot.pin_all);
        let cli = Cli::try_parse_from(["loams", "warm", "acme/docs"]).expect("parse");
        assert!(matches!(
            cli.command,
            Command::Warm { ref target, ref server }
                if target == "acme/docs" && server == "http://127.0.0.1:8080"
        ));
    }

    #[test]
    fn collection_tuning_flags_set_the_collection_config() {
        let config = dev_config(&[
            "--collection-trim",
            "false",
            "--collection-index-min-rows",
            "40",
            "--collection-index-delta-min-rows",
            "41",
            "--collection-retention-ms",
            "0",
            "--collection-index-poll-interval-ms",
            "200",
        ]);
        assert!(!config.collection.trim);
        assert_eq!(config.collection.index_min_rows, 40);
        assert_eq!(config.collection.index_delta_min_rows, 41);
        assert_eq!(config.collection.time_travel_retention, Duration::ZERO);
        assert_eq!(
            config.collection.index_poll_interval,
            Duration::from_millis(200)
        );
        assert!(dev_config(&["--collection-trim", "true"]).collection.trim);
    }

    /// R1 plan Task 6: `--meta` on `dev` and `standalone` selects the TiKV
    /// metastore; `cluster` has no such flag, and a cluster config with a
    /// TiKV metastore is refused.
    #[cfg(feature = "tikv")]
    #[test]
    fn meta_flag_selects_the_tikv_metastore_on_dev_and_standalone_only() {
        assert_eq!(dev_config(&[]).meta, MetaBackend::Raft);
        let url = "tikv://127.0.0.1:2379/loams_meta";
        let MetaBackend::Tikv(tikv) = dev_config(&["--meta", url]).meta else {
            panic!("expected the TiKV metastore");
        };
        assert_eq!(tikv.tikv.keyspace, "loams_meta");
        assert_eq!(tikv.tikv.pd, ["127.0.0.1:2379"]);
        let standalone = Cli::try_parse_from([
            "loams",
            "standalone",
            "--bucket",
            "file:///tmp/b",
            "--meta",
            url,
        ])
        .map(config_of)
        .expect("parse");
        assert!(matches!(standalone.meta, MetaBackend::Tikv(_)));
        assert!(Cli::try_parse_from(["loams", "dev", "--meta", "raft://x"]).is_err());
        let cluster = Cli::try_parse_from([
            "loams",
            "cluster",
            "--node-id",
            "1",
            "--roles",
            "meta",
            "--listen",
            "127.0.0.1:7001",
            "--peers",
            "1=127.0.0.1:7001",
            "--bucket",
            "file:///tmp/b",
            "--meta",
            url,
        ]);
        assert!(cluster.is_err(), "loams cluster has no --meta");
        let mut config = cluster_config(&[
            "--node-id",
            "1",
            "--roles",
            "meta",
            "--listen",
            "127.0.0.1:7001",
            "--peers",
            "1=127.0.0.1:7001",
            "--bucket",
            "file:///tmp/b",
        ])
        .expect("parse");
        config.meta = MetaBackend::parse(url).expect("url");
        let err = config.validate().expect_err("refused").to_string();
        assert!(err.contains("dev and standalone only"), "{err}");
    }













    /// Owner ruling T7-3: a build without the `tikv` feature refuses
    /// `--meta tikv://…` at parse time with an error naming the feature.
    #[cfg(not(feature = "tikv"))]
    #[test]
    fn meta_flag_without_the_tikv_feature_is_refused_naming_it() {
        let url = "tikv://127.0.0.1:2379/loams_meta";
        for args in [
            &["loams", "dev", "--meta", url][..],
            &[
                "loams",
                "standalone",
                "--bucket",
                "file:///tmp/b",
                "--meta",
                url,
            ],
        ] {
            let command = args[1];
            let err = Cli::try_parse_from(args)
                .map(|_| ())
                .expect_err("refused")
                .to_string();
            assert!(
                err.contains("built without the tikv feature"),
                "{command}: {err}"
            );
            assert!(err.contains("--features tikv"), "{command}: {err}");
        }
    }

    fn cluster_config(args: &[&str]) -> Result<ServerConfig, clap::Error> {
        Cli::try_parse_from(["loams", "cluster"].iter().chain(args)).map(config_of)
    }

    #[test]
    fn cluster_flags_set_the_cluster_config() {
        let base = [
            "--node-id",
            "2",
            "--roles",
            "query,meta",
            "--listen",
            "127.0.0.1:7002",
            "--peers",
            "1=127.0.0.1:7001,2=127.0.0.1:7002,3=10.0.0.3:7003",
            "--bucket",
            "file:///tmp/b",
        ];
        let config = cluster_config(&base).expect("parse");
        let cluster = config.cluster.clone().expect("cluster");
        assert_eq!(cluster.node_id, 2);
        assert_eq!(cluster.roles.to_string(), "meta,query");
        assert_eq!(cluster.advertise, "127.0.0.1:7002", "defaults to --listen");
        assert_eq!(cluster.peers.len(), 3);
        assert_eq!((cluster.replication, cluster.zone.as_str()), (1, ""));
        assert_eq!(config.flight_sql, Some("0.0.0.0:8082".parse().unwrap()));
        config.validate().expect("valid");

        let mut args = base.to_vec();
        args.extend([
            "--no-flight-sql",
            "--zone",
            "a",
            "--replication",
            "2",
            "--flush-interval-ms",
            "20",
            "--registry-ttl-ms",
            "1500",
            "--learner-expiry-ms",
            "3000",
            "--membership-interval-ms",
            "500",
            "--lease-ttl-ms",
            "1500",
            "--poll-interval-ms",
            "50",
        ]);
        let config = cluster_config(&args).expect("parse");
        let cluster = config.cluster.clone().expect("cluster");
        assert_eq!(config.flight_sql, None);
        assert_eq!((cluster.zone.as_str(), cluster.replication), ("a", 2));
        assert_eq!(config.log.flush_interval, Duration::from_millis(20));
        assert_eq!(cluster.registry.lease_ttl, Duration::from_millis(1500));
        assert_eq!(cluster.registry.renew_every, Duration::from_millis(500));
        assert_eq!(cluster.learner_expiry, Duration::from_millis(3000));
        assert_eq!(cluster.membership_interval, Duration::from_millis(500));
        assert_eq!(config.worker_lease_ttl, Duration::from_millis(1500));

        assert!(cluster_config(&["--roles", "cook"]).is_err());
        // Rule 1: a meta node must be in --peers, with its advertise address.
        let invalid = |edit: &dyn Fn(&mut Vec<&str>)| {
            let mut args = base.to_vec();
            edit(&mut args);
            let config = cluster_config(&args).expect("parse");
            config.validate().expect_err("invalid").to_string()
        };
        let err = invalid(&|a| a[1] = "4");
        assert!(err.contains("not in --peers"), "{err}");
        let err = invalid(&|a| a.extend(["--advertise", "127.0.0.1:9999"]));
        assert!(err.contains("differs from --advertise"), "{err}");
        let err = invalid(&|a| a[3] = "query");
        assert!(err.contains("no meta role"), "{err}");
        let err = invalid(&|a| a[5] = "0.0.0.0:7002");
        assert!(err.contains("unspecified"), "{err}");
        let err = invalid(&|a| a[7] = "1=nowhere,2=127.0.0.1:7002");
        assert!(err.contains("not host:port"), "{err}");
        let err = invalid(&|a| a.extend(["--replication", "0"]));
        assert!(err.contains("replication"), "{err}");
    }






    /// `loams migrate` (UP1 Task 7): every subcommand and its flags.
    #[test]
    fn migrate_subcommands_parse() {
        for args in [
            &["loams", "migrate", "run", "--data-dir", "/d"][..],
            &[
                "loams",
                "migrate",
                "run",
                "--bucket",
                "file:///var/lib/loams/bucket",
                "--data-dir",
                "/var/lib/loams",
                "--declared-release",
                "0.1.0-preview.2",
                "--target-release",
                "0.1.0",
                "--no-snapshot-i-accept-data-loss",
                "--output",
                "json",
            ],
            &[
                "loams",
                "migrate",
                "run",
                "--data-dir",
                "/d",
                "--abandon",
                "0001-x",
            ],
            &["loams", "migrate", "plan", "--data-dir", "/d"],
            &[
                "loams",
                "migrate",
                "status",
                "--data-dir",
                "/d",
                "--output",
                "text",
            ],
            &[
                "loams",
                "migrate",
                "verify",
                "--data-dir",
                "/d",
                "--engine",
                "http://127.0.0.1:8080",
            ],
        ] {
            let cli = Cli::try_parse_from(args).unwrap_or_else(|e| panic!("{args:?}: {e}"));
            assert!(matches!(cli.command, Command::Migrate { .. }), "{args:?}");
        }
        // --data-dir is required; an unknown subcommand is refused.
        assert!(Cli::try_parse_from(["loams", "migrate", "run"]).is_err());
        assert!(Cli::try_parse_from(["loams", "migrate", "rollback", "--data-dir", "/d"]).is_err());
    }

    /// UP1 Task 12: `loams upgrade` is flattened into the binary.
    #[test]
    fn upgrade_subcommands_parse() {
        for args in [
            &["loams", "upgrade", "check", "--dir", "/s", "--to", "0.1.0"][..],
            &["loams", "upgrade", "status", "--output", "text"],
            &["loams", "upgrade", "snapshots", "list"],
            &[
                "loams",
                "upgrade",
                "snapshots",
                "prune",
                "--id",
                "01J",
                "--yes",
            ],
            &["loams", "upgrade", "--to", "latest", "--bundle", "/b"],
            &["loams", "upgrade", "rollback", "--keep-writes", "--yes"],
            &["loams", "upgrade", "rollback", "--snapshot", "01J"],
            &[
                "loams",
                "upgrade",
                "--to",
                "0.1.0",
                "--no-auto-rollback",
                "--keep-snapshot",
            ],
        ] {
            let cli = Cli::try_parse_from(args).unwrap_or_else(|e| panic!("{args:?}: {e}"));
            assert!(matches!(cli.command, Command::Upgrade(_)), "{args:?}");
        }
    }




}
