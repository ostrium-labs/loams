//! The fence token and the disruption Lease (design 65 §7.2, D1181).
//!
//! * [`Fence`] is the leader Lease's `leaseTransitions` when this process became
//!   leader. The journal stores the fence of the leader that last advanced it
//!   (`status.operation.fence`); a leader refuses an operation whose stored
//!   fence is higher than its own ([`Fence::admits`]).
//! * The disruption Lease (`loams-<owner>-disruption`) is taken before any
//!   member of a group is taken down. It names the operation and the item in
//!   annotations and is written by compare-and-swap only, so two leaders can
//!   never both hold it, whatever their clocks say.
//!
//! The disruption Lease outlives a reconcile: it is held from the step that
//! takes a member down until the member is healthy again. A later reconcile of
//! the same operation calls [`take_disruption`] again (it succeeds for the same
//! operation) and calls [`DisruptionGuard::release`] when done. Dropping a
//! guard keeps the Lease.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use k8s_openapi::api::coordination::v1::{Lease, LeaseSpec};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{MicroTime, ObjectMeta};
use k8s_openapi::jiff::{SignedDuration, Timestamp};
use loams_operator_api::common::OperationStatus;

use crate::lease::{LeaderToken, LeaseError, LeaseStore};

/// Fencing token of a leader: the leader Lease's `leaseTransitions` when it
/// took the Lease. Higher is newer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Fence(pub i32);

impl Fence {
    /// The fence of the leader holding `t`.
    pub fn from_token(t: &LeaderToken) -> Self {
        Self(t.transitions)
    }

    /// Whether this leader may act on `op`: the fence stored in the operation
    /// is not higher than this one. A leader whose token went back (for
    /// example after its Lease was deleted and recreated at 0) is refused on
    /// every operation a newer leader wrote.
    pub fn admits(&self, op: &OperationStatus) -> bool {
        op.fence <= self.0
    }
}

/// How long a disruption Lease is honoured without being taken again. After
/// this another operation may take it, and the controller emits a `Warning`.
pub const DISRUPTION_EXPIRY: Duration = Duration::from_secs(30 * 60);

/// Annotation of the disruption Lease naming the operation id.
pub const OPERATION_ANNOTATION: &str = "loams.dev/operation";

/// Annotation of the disruption Lease naming the plan item being disrupted.
pub const ITEM_ANNOTATION: &str = "loams.dev/item";

/// The disruption Lease name of a group: `loams-<owner>-disruption`.
pub fn disruption_lease_name(owner: &str) -> String {
    format!("loams-{owner}-disruption")
}

/// Errors of [`take_disruption`] and [`DisruptionGuard::release`].
#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum DisruptionError {
    /// Another operation holds the Lease (or another leader won the race for it).
    #[error("disruption lease held by operation {op_id} for {item}")]
    HeldBy { op_id: String, item: String },
    /// Any other API failure.
    #[error("disruption lease api error: {0}")]
    Api(String),
}

/// The record a guard took the Lease over from: a dead leader of the same
/// operation, or (with `expired`) another operation's Lease left for more than
/// [`DISRUPTION_EXPIRY`]. The controller emits a `Warning` event when
/// `expired` is set (the event recorder lives in `events`, not here).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreviousHolder {
    pub op_id: String,
    pub item: String,
    pub holder: Option<String>,
    pub expired: bool,
}

/// Proof that this operation holds the disruption Lease.
pub struct DisruptionGuard<'a> {
    store: &'a dyn LeaseStore,
    name: String,
    op_id: String,
    item: String,
    holder: String,
    taken_from: Option<PreviousHolder>,
}

impl fmt::Debug for DisruptionGuard<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DisruptionGuard")
            .field("name", &self.name)
            .field("op_id", &self.op_id)
            .field("item", &self.item)
            .field("holder", &self.holder)
            .field("taken_from", &self.taken_from)
            .finish_non_exhaustive()
    }
}

impl DisruptionGuard<'_> {
    /// The Lease name.
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn op_id(&self) -> &str {
        &self.op_id
    }

    pub fn item(&self) -> &str {
        &self.item
    }

    /// Set when the Lease was taken from another holder (see [`PreviousHolder`]).
    pub fn taken_from(&self) -> Option<&PreviousHolder> {
        self.taken_from.as_ref()
    }

    /// Give the Lease up. Only the holder and operation that took it release
    /// it: if a newer leader has taken it over meanwhile, this does nothing.
    pub async fn release(self) -> Result<(), DisruptionError> {
        // A conflict means the Lease changed under us: read again and decide again.
        for _ in 0..3 {
            let Some(mut l) = self.store.get(&self.name).await.map_err(api)? else {
                return Ok(());
            };
            let rec = Record::of(&l);
            if rec.holder.as_deref() != Some(self.holder.as_str())
                || rec.op_id.as_deref() != Some(self.op_id.as_str())
            {
                tracing::debug!(lease = %self.name, op = %self.op_id, "disruption lease no longer ours, not released");
                return Ok(());
            }
            let mut spec = l.spec.take().unwrap_or_default();
            spec.holder_identity = None;
            spec.renew_time = now_micro();
            l.spec = Some(spec);
            if let Some(a) = l.metadata.annotations.as_mut() {
                a.remove(OPERATION_ANNOTATION);
                a.remove(ITEM_ANNOTATION);
            }
            match self.store.replace(&l).await {
                Ok(_) => {
                    tracing::info!(lease = %self.name, op = %self.op_id, item = %self.item, "released disruption lease");
                    return Ok(());
                }
                Err(LeaseError::Conflict) => {}
                Err(e) => return Err(api(e)),
            }
        }
        Err(DisruptionError::Api(format!(
            "disruption lease {} kept changing during release",
            self.name
        )))
    }
}

fn api(e: LeaseError) -> DisruptionError {
    DisruptionError::Api(e.to_string())
}

fn now_micro() -> Option<MicroTime> {
    Some(MicroTime(Timestamp::now()))
}

/// What a disruption Lease says.
struct Record {
    holder: Option<String>,
    op_id: Option<String>,
    item: Option<String>,
    expired: bool,
    transitions: i32,
}

impl Record {
    fn of(l: &Lease) -> Self {
        let spec = l.spec.clone().unwrap_or_default();
        let ann = l.metadata.annotations.clone().unwrap_or_default();
        let holder = spec.holder_identity.filter(|h| !h.is_empty());
        let op_id = ann
            .get(OPERATION_ANNOTATION)
            .cloned()
            .filter(|s| !s.is_empty());
        let item = ann.get(ITEM_ANNOTATION).cloned();
        let expired = match (
            spec.renew_time.or(spec.acquire_time),
            spec.lease_duration_seconds,
        ) {
            (Some(MicroTime(at)), secs) => {
                let secs = secs.map_or(DISRUPTION_EXPIRY.as_secs() as i64, i64::from);
                at.checked_add(SignedDuration::from_secs(secs))
                    .is_ok_and(|until| until <= Timestamp::now())
            }
            // No time recorded: nobody can tell when it was taken; treat as expired.
            (None, _) => true,
        };
        Self {
            // A record with no operation is not held, whatever its holder says.
            holder: holder.filter(|_| op_id.is_some()),
            op_id,
            item,
            expired,
            transitions: spec.lease_transitions.unwrap_or(0),
        }
    }

    fn held(&self) -> bool {
        self.holder.is_some()
    }
}

fn record_lease(
    name: &str,
    base: Option<Lease>,
    op_id: &str,
    item: &str,
    holder: &str,
    transitions: i32,
    acquire: bool,
) -> Lease {
    let mut l = base.unwrap_or_else(|| Lease {
        metadata: ObjectMeta {
            name: Some(name.to_owned()),
            ..ObjectMeta::default()
        },
        spec: None,
    });
    let ann = l.metadata.annotations.get_or_insert_with(BTreeMap::new);
    ann.insert(OPERATION_ANNOTATION.to_owned(), op_id.to_owned());
    ann.insert(ITEM_ANNOTATION.to_owned(), item.to_owned());
    let old = l.spec.take().unwrap_or_default();
    let now = now_micro();
    l.spec = Some(LeaseSpec {
        holder_identity: Some(holder.to_owned()),
        lease_duration_seconds: Some(DISRUPTION_EXPIRY.as_secs() as i32),
        acquire_time: if acquire {
            now.clone()
        } else {
            old.acquire_time.clone()
        },
        renew_time: now,
        lease_transitions: Some(transitions),
        ..old
    });
    l
}

/// Take the disruption Lease `group` (`loams-<owner>-disruption`, see
/// [`disruption_lease_name`]) for item `item` of operation `op_id`, as leader
/// `holder`.
///
/// * A free Lease (absent, or released) is taken.
/// * A Lease held by the same operation is taken, whoever holds it: a later
///   reconcile of this leader, or a new leader finishing a dead leader's
///   operation (design 65 §7.3). [`DisruptionGuard::taken_from`] names the
///   old holder when it was another one.
/// * A Lease held by another operation is refused with
///   [`DisruptionError::HeldBy`], unless it was not taken again for
///   [`DISRUPTION_EXPIRY`]: then it is taken, a warning is logged, and
///   `taken_from().expired` is set so that the controller emits a `Warning`
///   event.
///
/// Every write is a create or a replace carrying the `resourceVersion` read,
/// and a lost compare-and-swap is never retried: the loser gets `HeldBy` with
/// the winner's operation. So of two leaders racing (a stale one and a new
/// one, even for the same operation) exactly one wins. A stale leader that
/// wakes later and calls again for the same operation would win the next
/// compare-and-swap; it is stopped before that by its self-fence (Task 3) and
/// by the journal, whose writes carry a `resourceVersion` and a fence.
pub async fn take_disruption<'a>(
    store: &'a impl LeaseStore,
    group: &str,
    op_id: &str,
    item: &str,
    holder: &str,
) -> Result<DisruptionGuard<'a>, DisruptionError> {
    let existing = store.get(group).await.map_err(api)?;
    let mut taken_from = None;
    let written = match existing {
        None => {
            let l = record_lease(group, None, op_id, item, holder, 0, true);
            store.create(&l).await
        }
        Some(l) => {
            let rec = Record::of(&l);
            let same_op = rec.op_id.as_deref() == Some(op_id);
            if rec.held() && !same_op && !rec.expired {
                return Err(DisruptionError::HeldBy {
                    op_id: rec.op_id.unwrap_or_default(),
                    item: rec.item.unwrap_or_default(),
                });
            }
            let mine = rec.held() && same_op && rec.holder.as_deref() == Some(holder);
            if rec.held() && !mine {
                let prev = PreviousHolder {
                    op_id: rec.op_id.clone().unwrap_or_default(),
                    item: rec.item.clone().unwrap_or_default(),
                    holder: rec.holder.clone(),
                    expired: !same_op,
                };
                if prev.expired {
                    tracing::warn!(
                        lease = %group,
                        old_op = %prev.op_id,
                        old_item = %prev.item,
                        op = %op_id,
                        item = %item,
                        expiry_secs = DISRUPTION_EXPIRY.as_secs(),
                        "disruption lease expired, taking it over from another operation"
                    );
                } else {
                    tracing::info!(lease = %group, op = %op_id, old_holder = ?prev.holder, "taking over the disruption lease of a dead holder for the same operation");
                }
                taken_from = Some(prev);
            }
            let holder_changed = rec.holder.as_deref() != Some(holder);
            let transitions = if holder_changed {
                rec.transitions.saturating_add(1)
            } else {
                rec.transitions
            };
            let next = record_lease(
                group,
                Some(l),
                op_id,
                item,
                holder,
                transitions,
                holder_changed,
            );
            store.replace(&next).await
        }
    };
    match written {
        Ok(_) => {
            tracing::info!(lease = %group, op = %op_id, item = %item, holder = %holder, "took disruption lease");
            Ok(DisruptionGuard {
                store,
                name: group.to_owned(),
                op_id: op_id.to_owned(),
                item: item.to_owned(),
                holder: holder.to_owned(),
                taken_from,
            })
        }
        Err(LeaseError::Conflict) => {
            // Another writer won. Report who; never retry, or two racers could both win.
            let now = store.get(group).await.map_err(api)?;
            let rec = now.as_ref().map(Record::of);
            match rec {
                Some(r) if r.held() => Err(DisruptionError::HeldBy {
                    op_id: r.op_id.unwrap_or_default(),
                    item: r.item.unwrap_or_default(),
                }),
                _ => Err(DisruptionError::Api(format!(
                    "disruption lease {group} changed while taking it"
                ))),
            }
        }
        Err(e) => Err(api(e)),
    }
}
