//! Shared controller runtime of the Loams operator (design 86, plan OP2-A). Preview.
//!
//! Today this crate holds leader election with a self-fence ([`lease`]), the
//! fence token and the disruption Lease ([`fence`]) and the operation journal
//! ([`journal`]).

pub mod fence;
pub mod journal;
pub mod lease;

pub use fence::{
    DISRUPTION_EXPIRY, DisruptionError, DisruptionGuard, Fence, ITEM_ANNOTATION,
    OPERATION_ANNOTATION, PreviousHolder, disruption_lease_name, take_disruption,
};
pub use journal::{Journal, JournalError, PhaseObserver, WriteError, write_status};
pub use lease::{
    Clock, KubeLeaseStore, LeaderExit, LeaderToken, LeaseConfig, LeaseError, LeaseStore,
    MemLeaseStore, TokioClock, run_leader,
};
