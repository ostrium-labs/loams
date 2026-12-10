//! The command line: `loams-fabric <role> [flags]`.

use std::net::SocketAddr;
use std::path::PathBuf;

use clap::{Parser, Subcommand};

/// `loams-fabric`.
#[derive(Debug, Parser)]
#[command(
    name = "loams-fabric",
    version,
    about = "The Loams Fabric: connect (native connector instances over Loams streams)"
)]
pub struct Cli {
    /// The role this process runs.
    #[command(subcommand)]
    pub role: Role,
}

/// The roles. FL1 adds `ingest` and `flow`.
// Parsed once per process: the variants' sizes do not matter.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Subcommand)]
pub enum Role {
    /// Native connector instances (Kafka, Postgres, MySQL) reading into and
    /// writing from Loams streams, on a BYOC VM (design §80 §4.4, D1821).
    Connect(ConnectArgs),
}

/// `loams-fabric connect`.
#[derive(Debug, Clone, clap::Args)]
pub struct ConnectArgs {
    /// The directory of instance files (`*.yaml`), one instance each.
    #[arg(long, default_value = "/etc/loams/connect")]
    pub instances: PathBuf,
    /// The engine: its connect socket (`unix:///run/loams-connect/engine.sock`,
    /// the engine's --connect-socket) or, for development, its main port
    /// (`http://127.0.0.1:8080`).
    #[arg(long, default_value = "unix:///run/loams-connect/engine.sock")]
    pub engine: String,
    /// The Loams API key for the engine [default: <secrets-root>/engine-key].
    #[arg(long)]
    pub engine_key_file: Option<PathBuf>,
    /// The file secret store: `<root>/<namespace_id>/<secret>/<key>`,
    /// owner-only files.
    #[arg(long, default_value = "/var/lib/loams-connect/secrets")]
    pub secrets_root: PathBuf,
    /// The bucket the role keeps its lock, checkpoints and controls in, as a
    /// URL (`s3://bucket/prefix`, `file:///dir`).
    #[arg(long, default_value = "file:///var/lib/loams-connect/state")]
    pub store: String,
    /// The role's prefix in the bucket.
    #[arg(long, default_value = "_meta/connect/")]
    pub state_bucket_prefix: String,
    /// The admin API (status, pause, resume, rate). Loopback unless an
    /// address such as the tailnet's is named, which needs a token.
    #[arg(long, default_value = "127.0.0.1:7790")]
    pub admin_listen: SocketAddr,
    /// The admin API's bearer token [default: <secrets-root>/connect-admin-token].
    #[arg(long)]
    pub admin_token_file: Option<PathBuf>,
    /// The `connectors/` directory: the registry, the profiles and their
    /// schemas (the image ships the repository's).
    #[arg(long, default_value = "/usr/share/loams/connectors")]
    pub connectors_dir: PathBuf,
}
