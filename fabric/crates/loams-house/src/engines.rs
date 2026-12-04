//! The query engine switch (D1577, D1578; plan HE1 Task 39): which engine
//! answers a client's read, and what the front tells the Rust engine.
//!
//! * **The choice.** `[house] query_engine = "chdb" | "rust" | "prefer-rust" |
//!   "shadow"` (`--query-engine`, R39.3) sets the House's default; a
//!   namespace's own [`NAMESPACE_PROPERTY`] on its root in the catalog
//!   overrides it. `chdb` is the default until HE2's gate (D1801), and
//!   `prefer-rust` is for tests, gates and dogfooding only (Q1189).
//! * **What runs where in HE1.** A client's `SELECT` (and what the front turns
//!   `SHOW`, `DESCRIBE` and `EXISTS` into) runs on a Rust worker; every write,
//!   DDL statement, mutation, compaction and view insert stays on chDB, and so
//!   does what the Rust engine cannot be given yet: a statement that reads a
//!   catalog view, a dictionary, a namespace SQL function, a pipe, or a
//!   `system` table the front fills ([`crate::system::REPLACED`]); a
//!   statement in a session with temporary tables (R39.6).
//! * **Fallback.** `prefer-rust` runs a statement again on chDB only when the
//!   Rust engine refused it with `48` before its first byte of output
//!   ([`may_fall_back`], Review Focus 3); never after output has started,
//!   never on another code. The query log and `X-Loams-Engine` say which
//!   engine answered ([`EngineUsed`]).
//! * **The deny list in Rust mode** holds the resolution's functions, table
//!   functions and `system` tables to the same security list as chDB's trees
//!   ([`crate::deny::check_resolution`], `344`); the engine itself refuses
//!   everything outside its profile (`48`, D1558).
//! * **Pins** ([`plan`]): each table the resolution names is pinned as
//!   [`crate::read::pin`] pins it for chDB's views (the same snapshot rules,
//!   time travel included), then handed over as a
//!   [`loams_house_ipc::TablePin`].

/// The engine a worker runs, as its `Ready` says (hsw1 v2).
pub use loams_house_ipc::EngineKind;
use loams_house_ipc::{ChColumn as PinColumn, ChTableInfo, ReadMode, Resolution, TablePin};

use crate::catalog::Lake;
use crate::ddl::TableClass;
use crate::errors::{ChError, HouseError};
use crate::read::ReadContext;

/// A namespace's own engine: a property of its root in the catalog
/// (`ns_<id>`), one of [`QueryEngine`]'s names.
pub const NAMESPACE_PROPERTY: &str = "loams.house.query_engine";

/// `NOT_IMPLEMENTED`: the one code `prefer-rust` falls back on.
pub const PLANNER_REFUSAL: i32 = 48;

/// Which engine answers a namespace's reads (D1577).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum QueryEngine {
    /// chDB answers everything: the default until HE2's gate (D1801).
    #[default]
    Chdb,
    /// The Rust engine answers reads; a refusal is the client's answer.
    Rust,
    /// The Rust engine answers reads; chDB runs a statement the Rust planner
    /// refused (`48`) before its first byte. Tests, gates and dogfooding only
    /// (Q1189).
    PreferRust,
    /// Tests only: chDB answers. The comparison with the Rust engine is the
    /// oracle's `house-rust-front` target's, not the front's (R39.9).
    Shadow,
}

impl QueryEngine {
    /// `chdb`, `rust`, `prefer-rust` or `shadow`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Chdb => "chdb",
            Self::Rust => "rust",
            Self::PreferRust => "prefer-rust",
            Self::Shadow => "shadow",
        }
    }

    /// Whether reads go to a Rust worker first.
    pub fn rust_first(self) -> bool {
        matches!(self, Self::Rust | Self::PreferRust)
    }

    /// Whether the House needs a pool of Rust workers (`shadow` answers from
    /// chDB, R39.9).
    pub fn needs_rust(self) -> bool {
        self.rust_first()
    }
}

impl std::str::FromStr for QueryEngine {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text.trim() {
            "chdb" => Ok(Self::Chdb),
            "rust" => Ok(Self::Rust),
            "prefer-rust" => Ok(Self::PreferRust),
            "shadow" => Ok(Self::Shadow),
            other => Err(format!(
                "query engine {other:?}: expected chdb, rust, prefer-rust or shadow"
            )),
        }
    }
}

impl std::fmt::Display for QueryEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Which engine answered a statement: the query log's `loams_engine` and the
/// `X-Loams-Engine` header (D1577).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EngineUsed {
    /// chDB, as chosen (or because the statement is not a Rust read).
    #[default]
    Chdb,
    /// The Rust engine.
    Rust,
    /// chDB, after the Rust planner refused the statement (`prefer-rust`).
    ChdbFallback,
}

impl EngineUsed {
    /// `chdb`, `rust` or `chdb-fallback`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Chdb => "chdb",
            Self::Rust => "rust",
            Self::ChdbFallback => "chdb-fallback",
        }
    }
}

/// Whether a statement the Rust engine failed with `code` may run again on
/// chDB: only under `prefer-rust`, only for the planner's refusal (`48`), and
/// only before any output (Review Focus 3, `fallback_only_before_the_first_byte`).
pub fn may_fall_back(choice: QueryEngine, code: i32, output_started: bool) -> bool {
    choice == QueryEngine::PreferRust && code == PLANNER_REFUSAL && !output_started
}

/// The engine `namespace` runs on: its own [`NAMESPACE_PROPERTY`], else the
/// House's `default`.
///
/// # Errors
///
/// `36` for a property that names no engine; the catalog's own failures.
pub async fn choice(
    default: QueryEngine,
    lake: Option<&Lake>,
    namespace: u64,
) -> Result<QueryEngine, HouseError> {
    let Some(lake) = lake else {
        return Ok(default);
    };
    match lake
        .catalog()
        .database_properties(&Lake::namespace(namespace, "default"))
        .await
    {
        Ok(properties) => match properties.get(NAMESPACE_PROPERTY) {
            Some(value) => value.parse().map_err(|why: String| {
                HouseError::from(ChError::bad_arguments(format!(
                    "Namespace {namespace}'s {NAMESPACE_PROPERTY}: {why}"
                )))
            }),
            None => Ok(default),
        },
        // A namespace that has no root yet has no tables either.
        Err(crate::catalog::CatalogError::NoSuchNamespace(_)) => Ok(default),
        Err(err) => Err(err.into()),
    }
}

/// Where a read goes, once the front has looked at what it reads.
#[derive(Debug, Clone, PartialEq)]
pub enum Route {
    /// To the Rust worker, with these tables pinned.
    Rust(Vec<TablePin>),
    /// To chDB, for this reason (R39.6): the Rust engine cannot be given what
    /// the statement reads yet.
    Chdb(String),
}

/// `[db, t]` or `[t]` (in `current`).
fn split(name: &[String], current: &str) -> Option<(String, String)> {
    match name {
        [t] => Some((current.to_string(), t.clone())),
        [db, t] => Some((db.clone(), t.clone())),
        _ => None,
    }
}

/// The wire's pin of a pinned table.
pub fn table_pin(pin: &crate::read::ReadPin, mode: ReadMode) -> TablePin {
    let table = &pin.table;
    TablePin {
        db: table.database.clone(),
        name: table.name.clone(),
        location: pin.location.clone(),
        metadata_file: pin.metadata_file.clone(),
        snapshot_id: pin.snapshot_id,
        ch: ChTableInfo {
            columns: table
                .columns
                .iter()
                .map(|c| PinColumn {
                    name: c.name.clone(),
                    ch_type: c.ch_type.clone(),
                    default_kind: c.default_kind.clone(),
                    default_expression: c.default_expression.clone(),
                })
                .collect(),
            engine: table.engine.clone(),
            order_by: table.order_by.clone(),
            primary_key: table.primary_key.clone(),
            partition_by: table.partition_by.clone(),
            ttl: table.ttl.clone(),
        },
        mode,
        external: table.class == TableClass::External,
        lineage: false,
    }
}

/// The pins of what `resolution` reads, or why it goes to chDB (R39.6).
/// `settings` are the session's and the request's, Loams's own included
/// (`loams_snapshot_id`, `loams_as_of`).
///
/// # Errors
///
/// `344` from the deny list; `497` for a table outside the user's grants or
/// the House's own `_house`; `36` for unreadable time-travel settings; the
/// catalog's own failures.
pub async fn plan(
    ctx: ReadContext<'_>,
    resolution: &Resolution,
    settings: &[(String, String)],
) -> Result<Route, HouseError> {
    crate::deny::check_resolution(resolution).map_err(HouseError::from)?;
    if resolution
        .functions
        .iter()
        .any(|f| f.starts_with("dictGet") || f.starts_with("dictHas") || f == "dictIsIn")
    {
        return Ok(Route::Chdb("it reads a dictionary".to_string()));
    }
    let Some(lake) = ctx.lake else {
        // No catalog: only the engine's own tables exist.
        return Ok(Route::Rust(Vec::new()));
    };
    if !resolution.functions.is_empty() {
        let defined = lake.function_names(ctx.namespace).await?;
        if let Some(f) = resolution.functions.iter().find(|f| defined.contains(f)) {
            return Ok(Route::Chdb(format!("it calls the SQL function {f}")));
        }
    }
    let as_of = crate::read::as_of(settings)?;
    let mut pins: Vec<TablePin> = Vec::new();
    for read in &resolution.tables {
        let Some((database, name)) = split(&read.name, ctx.database) else {
            continue;
        };
        if database.eq_ignore_ascii_case("system") {
            // The engine serves `one`, `numbers`, `zeros`, `settings` and
            // `functions` itself; the front fills the rest (R39.6).
            if crate::system::REPLACED.contains(&name.as_str()) {
                return Ok(Route::Chdb(format!("it reads system.{name}")));
            }
            continue;
        }
        if matches!(
            database.as_str(),
            "information_schema" | "INFORMATION_SCHEMA"
        ) {
            return Ok(Route::Chdb("it reads information_schema".to_string()));
        }
        if database == crate::querylog::HOUSE_DATABASE
            || ctx.grants.is_some_and(|g| !g.allows(&database, &name))
        {
            return Err(HouseError::from(ChError::access_denied(format!(
                "{}: Not enough privileges on {database}.{name}: it is not among this \
                 identity's tables.",
                ctx.user
            ))));
        }
        if !lake.database_exists(ctx.namespace, &database).await? {
            // The engine answers 81 itself.
            continue;
        }
        let Some(table) = lake.load(ctx.namespace, &database, &name).await? else {
            // And 60.
            continue;
        };
        match crate::ddl::class_of(&table.metadata) {
            TableClass::View => {
                return Ok(Route::Chdb(format!("it reads the view {database}.{name}")));
            }
            TableClass::Pipe => return Err(crate::pipes::direct_read(&database, &name)),
            TableClass::Lake | TableClass::Realtime | TableClass::External => {}
        }
        if crate::ddl::is_dictionary(&table) {
            return Ok(Route::Chdb(format!(
                "it reads the dictionary {database}.{name}"
            )));
        }
        let mode = if read.final_ {
            ReadMode::Final
        } else {
            ReadMode::Plain
        };
        let pinned = crate::read::pin(&database, &name, ctx.database, &table, &as_of)?;
        match pins.iter_mut().find(|p| p.db == database && p.name == name) {
            Some(found) if mode == ReadMode::Final => found.mode = ReadMode::Final,
            Some(_) => {}
            None => pins.push(table_pin(&pinned, mode)),
        }
    }
    Ok(Route::Rust(pins))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn engine_names_read() {
        for engine in [
            QueryEngine::Chdb,
            QueryEngine::Rust,
            QueryEngine::PreferRust,
            QueryEngine::Shadow,
        ] {
            assert_eq!(engine.as_str().parse::<QueryEngine>(), Ok(engine));
        }
        assert!("datafusion".parse::<QueryEngine>().is_err());
        assert_eq!(QueryEngine::default(), QueryEngine::Chdb, "D1801");
        assert_eq!(EngineUsed::ChdbFallback.as_str(), "chdb-fallback");
    }

    #[test]
    fn only_a_planner_refusal_before_output_falls_back() {
        assert!(may_fall_back(QueryEngine::PreferRust, 48, false));
        assert!(!may_fall_back(QueryEngine::PreferRust, 48, true));
        assert!(!may_fall_back(QueryEngine::PreferRust, 60, false));
        assert!(!may_fall_back(QueryEngine::PreferRust, 344, false));
        assert!(!may_fall_back(QueryEngine::Rust, 48, false));
        assert!(!may_fall_back(QueryEngine::Chdb, 48, false));
    }

    fn resolution(functions: &[&str], table_functions: &[&str], tables: &[&str]) -> Resolution {
        Resolution {
            tables: tables
                .iter()
                .map(|t| loams_house_ipc::ResolvedTable {
                    name: t.split('.').map(str::to_string).collect(),
                    final_: false,
                })
                .collect(),
            functions: functions.iter().map(|f| f.to_string()).collect(),
            table_functions: table_functions.iter().map(|f| f.to_string()).collect(),
            meta: false,
            settings: Vec::new(),
        }
    }

    #[test]
    fn the_deny_list_reads_the_resolution() {
        use crate::deny::check_resolution;
        assert!(check_resolution(&resolution(&["count", "toDate"], &["numbers"], &["t"])).is_ok());
        for denied in [
            resolution(&["file"], &[], &[]),
            resolution(&["getClientHTTPHeader"], &[], &[]),
            resolution(&[], &["url"], &[]),
            resolution(&[], &["input"], &[]),
            resolution(&[], &[], &["system.stack_trace"]),
        ] {
            assert_eq!(
                check_resolution(&denied).map_err(|e| e.code),
                Err(344),
                "{denied:?}"
            );
        }
        let mut setting = resolution(&[], &[], &[]);
        setting.settings = vec![("user_files_path".to_string(), "/".to_string())];
        let refused = check_resolution(&setting);
        assert!(refused.is_err(), "{refused:?}");
    }
}
