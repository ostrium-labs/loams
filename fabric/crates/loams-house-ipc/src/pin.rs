//! `hsw1` v2's read pins (D1578; plan HE1 Tasks 26 and 39): what the front
//! tells a Rust worker about each table a statement reads, in place of the
//! view DDL it gives a chDB worker.
//!
//! The types live here, in the contract crate, so the front builds them
//! without depending on the engine (`engine_crates_stay_apart`); the engine's
//! lake reader (`loams-house-iceberg`) re-exports them and adds what needs
//! Iceberg's metadata or ClickHouse's type parser.
//!
//! Every field is written, never skipped: postcard reads a struct field by
//! field, so a skipped one would shift the rest.

use bytes::Bytes;
use serde::{Deserialize, Serialize};

/// How a statement reads a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum ReadMode {
    /// The rows as stored, with `ALIAS` columns computed and expired `TTL` rows
    /// hidden.
    #[default]
    Plain,
    /// `FINAL` (Task 27): the stored rows with the virtual columns, for the
    /// merge operator, which computes `ALIAS` and `TTL` after merging.
    Final,
    /// The stored rows as written, with each row's place in the table's write
    /// order (`__loams_seq`, `__loams_row`); no `ALIAS` column and no `TTL`
    /// filter, as `views.rs`'s `Mode::Sequenced`.
    Sequenced,
}

impl ReadMode {
    /// Whether the read carries `__loams_seq` and `__loams_row`.
    pub fn sequenced(self) -> bool {
        !matches!(self, Self::Plain)
    }
}

/// One column as ClickHouse describes it: the House's `loams.ch.types` entry.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ChColumn {
    /// Its name.
    pub name: String,
    /// Its ClickHouse type, canonical.
    #[serde(rename = "type")]
    pub ch_type: String,
    /// `DEFAULT`, `MATERIALIZED`, `ALIAS` or empty.
    #[serde(default)]
    pub default_kind: String,
    /// The default's expression, as the catalog keeps it.
    #[serde(default)]
    pub default_expression: String,
}

impl ChColumn {
    /// Whether the column has bytes in the table (`ALIAS` columns are computed).
    pub fn stored(&self) -> bool {
        self.default_kind != "ALIAS"
    }
}

/// What `views.rs` reads from the catalog besides the files.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ChTableInfo {
    /// The columns, in order, with ClickHouse types, defaults and `ALIAS`es.
    pub columns: Vec<ChColumn>,
    /// The engine and its parameters (`ReplacingMergeTree(ver)`), `Iceberg`
    /// for an external table.
    pub engine: String,
    /// `ORDER BY`.
    #[serde(default)]
    pub order_by: String,
    /// `PRIMARY KEY`.
    #[serde(default)]
    pub primary_key: String,
    /// `PARTITION BY`.
    #[serde(default)]
    pub partition_by: String,
    /// The table `TTL` clause, as written.
    #[serde(default)]
    pub ttl: String,
}

/// One table of a statement, pinned (§49 §7).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TablePin {
    /// Its database.
    pub db: String,
    /// Its name.
    pub name: String,
    /// Its location (`s3://bucket/…/house/db/t-1`, `file:///…`). Every path
    /// the metadata names under the metadata's own `location` is read under
    /// this one (R26.3), so a table can be moved, as fixtures are.
    pub location: String,
    /// The metadata file read (the table's current one: it holds every
    /// snapshot).
    pub metadata_file: String,
    /// The snapshot; `None` when there is none to read (a new table, or a time
    /// before its first): no rows, with the table's columns.
    pub snapshot_id: Option<i64>,
    /// The table as ClickHouse shows it.
    pub ch: ChTableInfo,
    /// How the statement reads it.
    #[serde(default)]
    pub mode: ReadMode,
    /// Written by another engine: read as Iceberg's own types, no casts.
    #[serde(default)]
    pub external: bool,
    /// Whether Iceberg v3's row lineage columns (`_row_id`,
    /// `_last_updated_sequence_number`) are read as columns (R26.6).
    #[serde(default)]
    pub lineage: bool,
}

impl TablePin {
    /// Whether the table's engine reads no rows ever (`Null`, HE1 R9.14).
    pub fn null_engine(&self) -> bool {
        !self.external && self.ch.engine.trim() == "Null"
    }
}

/// A `system` table the front fills itself (plan HE1 Task 38's
/// `TablePin::Inline`, R39.2): its name in `system` and its rows as one Arrow
/// IPC stream, each field carrying its ClickHouse type in `loams.ch.type`.
/// The engine checks the columns against its own shape of the table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InlineTable {
    /// `tables`, `parts`, …
    pub name: String,
    /// The schema and the batches, as an Arrow IPC stream.
    pub arrow_ipc: Bytes,
}
