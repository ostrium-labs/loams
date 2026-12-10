//! What a migration may touch (design §54 §6.3, D929; UP1 Task 6): one typed
//! context per store, each with an expand-then-switch helper, so a
//! migration writes beside the old data and switches with one atomic step:
//!
//! | Store | Context | Writes beside | Switches with |
//! |---|---|---|---|
//! | bucket | [`BucketCx`] | `write_object_new` (put-if-absent) | `cas_pointer` |
//! | metastore | [`MetaCx`] | new pointer keys | `switch` (one pointer CAS) |
//! | host | [`HostCx`] | — | records changes the CLI applies |
//!
//! The metastore has no multi-key transaction (UP1 ruling T0-2): its
//! all-or-nothing unit is one pointer CAS, so a migration writes its new keys
//! first and switches one pointer last.

mod bucket;
mod host;
mod meta;

use std::sync::Arc;

pub use bucket::BucketCx;
pub use host::{HostChange, HostCx};
use loams_common::meta::MetaStore;
pub use meta::MetaCx;

use crate::migration::MigrationError;

/// The stores of one `migrate` run. A migration asks for its own store's
/// context; a store the run was not given is `store_missing`.
#[derive(Clone, Debug)]
pub struct Cx {
    pub meta: Arc<dyn MetaStore>,
    /// The bucket (`--bucket`).
    pub bucket: Option<loams_store::Store>,
    /// The engine's data directory (`--data-dir`).
    pub data_dir: Option<std::path::PathBuf>,
    /// The release the operator says the stack is at (`--declared-release`).
    pub declared_release: Option<String>,
    /// What host migrations asked the CLI to change.
    pub host: HostCx,
}

fn missing(store: &str, flag: &str) -> MigrationError {
    MigrationError::new(
        "store_missing",
        format!("this migration needs the {store} ({flag})"),
    )
}

impl Cx {
    pub fn new(meta: Arc<dyn MetaStore>) -> Self {
        Cx {
            meta,
            bucket: None,
            data_dir: None,
            declared_release: None,
            host: HostCx::default(),
        }
    }

    /// Called by a migration right before its atomic switch: the crash
    /// matrix's `migrate::before_switch` failpoint.
    pub fn before_switch(&self) -> Result<(), MigrationError> {
        crate::failpoint!("migrate::before_switch");
        Ok(())
    }

    pub fn bucket_cx(&self) -> Result<BucketCx<'_>, MigrationError> {
        let store = self
            .bucket
            .as_ref()
            .ok_or_else(|| missing("bucket", "--bucket"))?;
        Ok(BucketCx::new(&*self.meta, store))
    }

    pub fn meta_cx(&self) -> MetaCx<'_> {
        MetaCx::new(&*self.meta)
    }

    pub fn host_cx(&mut self) -> &mut HostCx {
        &mut self.host
    }
}
