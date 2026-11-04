//! The operation journal in status (design 65 §6.3, D1181).
//!
//! Every multi-step change is an operation kept in the object's
//! `status.operation` ([`OperationStatus`]). The controller writes the journal
//! before each step and reads it back after a restart, so a new leader finishes
//! the same plan rather than starting over:
//!
//! * The plan is fixed when the operation starts and only shrinks
//!   ([`Journal::drop_item`]). Items run in plan order, one at a time.
//! * A done item is never run again.
//! * Each advance checks the leader's [`Fence`] against the stored one and
//!   raises the stored fence to the leader's, so an older leader is refused.
//! * Phases are derived, not trusted: [`Journal::reconcile_with`] replaces the
//!   journal's phase with the observed one.
//! * The journal is written with [`write_status`], a status replace that carries
//!   the `resourceVersion` the leader read, so a stale leader's write fails
//!   with `409 Conflict`.

use std::fmt::Debug;

use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
use kube::api::PostParams;
use kube::{Api, Resource};
use loams_operator_api::common::{OperationStatus, StepStatus};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::fence::Fence;

/// Errors of [`Journal::advance`] and [`Journal::drop_item`].
#[derive(Debug, thiserror::Error, Clone, Copy, PartialEq, Eq)]
pub enum JournalError {
    /// The operation was written by a newer leader (its fence is higher).
    #[error("operation was written by a newer leader")]
    StaleFence,
    /// The item is not in the operation's plan.
    #[error("item is not in the operation's plan")]
    NotInPlan,
    /// The item is in the plan but is not the one to run now: it is done, or
    /// another item comes first. The caller's plan differs from the journal's.
    #[error("item is not the operation's next item")]
    PlanChanged,
}

/// Reports the phase an item is observed in, from the world (Pods, PD, the
/// component's own status), not from the journal.
pub trait PhaseObserver {
    fn observed_phase(&self, item: &str) -> Option<String>;
}

/// One running operation. Built with [`Journal::start`] or, after a restart,
/// [`Journal::from_status`]; stored with [`Journal::op`] and [`write_status`].
#[derive(Clone, Debug, PartialEq)]
pub struct Journal {
    op: OperationStatus,
}

impl Journal {
    /// Start an operation of `kind` over `plan`, written by the leader with `fence`.
    /// The id is new and random (`op-` and 12 hex digits); it is also the
    /// idempotency key the controller sends to admin APIs.
    pub fn start(kind: impl Into<String>, plan: Vec<String>, fence: Fence) -> Self {
        let id = uuid::Uuid::new_v4().simple().to_string();
        Self {
            op: OperationStatus {
                id: format!("op-{}", &id[..12]),
                kind: kind.into(),
                plan,
                step: None,
                done: Vec::new(),
                fence: fence.0,
            },
        }
    }

    /// Resume the operation stored in status.
    pub fn from_status(op: OperationStatus) -> Self {
        Self { op }
    }

    /// The journal as it is stored in `status.operation`.
    pub fn op(&self) -> &OperationStatus {
        &self.op
    }

    /// The phase of the step in progress, if any.
    pub fn phase(&self) -> Option<&str> {
        self.op.step.as_ref().map(|s| s.phase.as_str())
    }

    fn is_done(&self, item: &str) -> bool {
        self.op.done.iter().any(|d| d == item)
    }

    fn in_plan(&self, item: &str) -> bool {
        self.op.plan.iter().any(|p| p == item)
    }

    /// The item to run now: the step in progress if it is not done, else the
    /// first plan item not done. `None` when the operation is complete.
    pub fn next(&self) -> Option<&str> {
        if let Some(s) = &self.op.step
            && self.in_plan(&s.item)
            && !self.is_done(&s.item)
        {
            return Some(s.item.as_str());
        }
        self.op
            .plan
            .iter()
            .find(|p| !self.is_done(p))
            .map(String::as_str)
    }

    /// Record that `item` is in `phase`, written by the leader with `fence`, at
    /// `now`. `item` must be [`Journal::next`]. Writing the same item and phase
    /// again keeps the step's `since`. On success the stored fence becomes `fence`.
    pub fn advance(
        &mut self,
        item: &str,
        phase: &str,
        fence: Fence,
        now: Time,
    ) -> Result<(), JournalError> {
        if !fence.admits(&self.op) {
            return Err(JournalError::StaleFence);
        }
        if !self.in_plan(item) {
            return Err(JournalError::NotInPlan);
        }
        if self.next() != Some(item) {
            return Err(JournalError::PlanChanged);
        }
        let same = self
            .op
            .step
            .as_ref()
            .is_some_and(|s| s.item == item && s.phase == phase);
        if !same {
            self.op.step = Some(StepStatus {
                item: item.to_owned(),
                phase: phase.to_owned(),
                since: now,
            });
        }
        self.op.fence = fence.0;
        Ok(())
    }

    /// Record `item` done and end its step. Ignored (with a warning) for an item
    /// not in the plan; idempotent for an item already done.
    pub fn complete_item(&mut self, item: &str) {
        if !self.in_plan(item) {
            tracing::warn!(op = %self.op.id, item, "complete_item for an item not in the plan");
            return;
        }
        if !self.is_done(item) {
            self.op.done.push(item.to_owned());
        }
        if self.op.step.as_ref().is_some_and(|s| s.item == item) {
            self.op.step = None;
        }
    }

    /// Drop an item that is no longer needed (for example a member already
    /// gone). The plan only shrinks; done items and the item in progress stay.
    pub fn drop_item(&mut self, item: &str) -> Result<(), JournalError> {
        if !self.in_plan(item) {
            return Err(JournalError::NotInPlan);
        }
        let in_progress = self.op.step.as_ref().is_some_and(|s| s.item == item);
        if self.is_done(item) || in_progress {
            return Err(JournalError::PlanChanged);
        }
        self.op.plan.retain(|p| p != item);
        Ok(())
    }

    /// Replace the step's phase with the observed one (observation wins). Only
    /// the step in progress is touched: observation neither starts nor
    /// finishes items, and `since` is kept.
    pub fn reconcile_with(&mut self, obs: &impl PhaseObserver) {
        let Some(step) = self.op.step.as_mut() else {
            return;
        };
        if let Some(seen) = obs.observed_phase(&step.item)
            && seen != step.phase
        {
            tracing::info!(
                op = %self.op.id,
                item = %step.item,
                journal = %step.phase,
                observed = %seen,
                "phase taken from observation"
            );
            step.phase = seen;
        }
    }

    /// End the operation because the spec changed (design 65 §6.3). Call it at
    /// a step boundary, once the current item has finished its step. Returns
    /// the operation's last record for the `Superseded` event; the controller
    /// then starts a new operation from the observed state.
    pub fn supersede(self) -> OperationStatus {
        tracing::info!(op = %self.op.id, kind = %self.op.kind, done = self.op.done.len(), "operation superseded");
        self.op
    }
}

/// Errors of [`write_status`].
#[derive(Debug, thiserror::Error)]
pub enum WriteError {
    /// The object changed since it was read (`409`): re-observe and decide again.
    #[error("status write conflict: the object changed since it was read")]
    Conflict,
    /// Any other failure, including an object without a name or `resourceVersion`.
    #[error("status write failed: {0}")]
    Api(String),
}

/// Replace `obj`'s status with `status` through the status subresource. The
/// request carries `obj`'s `resourceVersion`, so it fails with
/// [`WriteError::Conflict`] if anyone wrote the object since it was read. An
/// object without a `resourceVersion` is refused without a request: a status
/// is never written blind.
pub async fn write_status<K>(
    api: &Api<K>,
    obj: &K,
    status: serde_json::Value,
) -> Result<K, WriteError>
where
    K: Resource + Clone + Debug + Serialize + DeserializeOwned,
{
    let meta = obj.meta();
    let name = meta
        .name
        .as_deref()
        .ok_or_else(|| WriteError::Api("object has no name".to_owned()))?;
    if meta.resource_version.as_deref().is_none_or(str::is_empty) {
        return Err(WriteError::Api(format!(
            "{name} has no resourceVersion; refusing to write status without one"
        )));
    }
    let mut v = serde_json::to_value(obj).map_err(|e| WriteError::Api(e.to_string()))?;
    let Some(fields) = v.as_object_mut() else {
        return Err(WriteError::Api(format!("{name} is not a JSON object")));
    };
    fields.insert("status".to_owned(), status);
    let body: K = serde_json::from_value(v).map_err(|e| WriteError::Api(e.to_string()))?;
    api.replace_status(name, &PostParams::default(), &body)
        .await
        .map_err(|e| match &e {
            kube::Error::Api(s) if s.code == 409 => WriteError::Conflict,
            _ => WriteError::Api(e.to_string()),
        })
}
