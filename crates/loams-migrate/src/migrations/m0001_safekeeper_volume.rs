//! `0001-safekeeper-volume` (design §54 §9.3, D945; UP1 Task 10): 0.1.0 gave
//! Loams Postgres's `safekeeper1` a volume, draining its WAL first.
//!
//! Loams Postgres is no longer part of Loams (2026-12-09), so this release
//! has nothing to drain: the migration completes at once. It stays compiled
//! in because every 0.1.x stack's ledger names it and `release/upgrade-path.toml`
//! lists it for 0.1.0; a ledger entry this binary does not know refuses the
//! run (`migration_unknown`).

use async_trait::async_trait;

use crate::formats::{FormatId, Store};
use crate::migration::{Class, Cursor, Cx, Estimate, Migration, MigrationError, Step};

/// See the module documentation.
#[derive(Debug)]
pub struct SafekeeperVolume;

/// The compiled instance.
pub static SAFEKEEPER_VOLUME: SafekeeperVolume = SafekeeperVolume;

#[async_trait]
impl Migration for SafekeeperVolume {
    fn id(&self) -> &'static str {
        "0001-safekeeper-volume"
    }

    fn store(&self) -> Store {
        Store::Host
    }

    fn formats(&self) -> &'static [(FormatId, u16, u16)] {
        &[]
    }

    fn class(&self) -> Class {
        Class::Reversible
    }

    fn estimate(&self, _cx: &Cx) -> Result<Estimate, MigrationError> {
        Ok(Estimate {
            rows: 0,
            bytes: 0,
            seconds: 0,
        })
    }

    async fn apply(&self, _cx: &mut Cx, _cursor: Option<Cursor>) -> Result<Step, MigrationError> {
        Ok(Step::Done)
    }

    async fn verify(&self, _cx: &Cx) -> Result<(), MigrationError> {
        Ok(())
    }

    async fn abandon(&self, _cx: &mut Cx) -> Result<(), MigrationError> {
        Ok(())
    }
}
