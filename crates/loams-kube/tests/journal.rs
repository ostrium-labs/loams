//! The operation journal and its status write (OP2-A Task 4, D1181).

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};

use http::{Request, Response};
use k8s_openapi::api::core::v1::Pod;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{ObjectMeta, Time};
use k8s_openapi::jiff::{SignedDuration, Timestamp};
use kube::client::Body;
use kube::{Api, Client};
use loams_kube::{Fence, Journal, JournalError, PhaseObserver, WriteError, write_status};
use loams_operator_api::common::OperationStatus;
use serde_json::json;

const PHASES: [&str; 3] = ["Prepare", "Applying", "Healthy"];

fn t(secs: i64) -> Time {
    Time(
        Timestamp::UNIX_EPOCH
            .checked_add(SignedDuration::from_secs(secs))
            .expect("time"),
    )
}

fn plan(items: &[&str]) -> Vec<String> {
    items.iter().map(|s| (*s).to_owned()).collect()
}

/// The world as observed: the last phase each item reached.
#[derive(Default, Clone)]
struct World(HashMap<String, String>);

impl PhaseObserver for World {
    fn observed_phase(&self, item: &str) -> Option<String> {
        self.0.get(item).cloned()
    }
}

#[test]
fn start_fixes_plan_and_fence() {
    let j = Journal::start("Upgrade", plan(&["a", "b"]), Fence(3));
    let op = j.op();
    assert!(op.id.starts_with("op-"), "{}", op.id);
    assert_eq!(op.kind, "Upgrade");
    assert_eq!(op.plan, plan(&["a", "b"]));
    assert!(op.done.is_empty());
    assert_eq!(op.step, None);
    assert_eq!(op.fence, 3);
    assert_eq!(j.next(), Some("a"));
    let other = Journal::start("Upgrade", plan(&["a"]), Fence(3));
    assert_ne!(other.op().id, op.id, "ids are unique");
}

#[test]
fn plan_fixed_at_start_and_only_shrinks() {
    let mut j = Journal::start("Rollout", plan(&["a", "b", "c"]), Fence(1));
    assert_eq!(
        j.advance("x", "Prepare", Fence(1), t(0)),
        Err(JournalError::NotInPlan)
    );
    // Not the next item: the caller's plan differs from the journal's.
    assert_eq!(
        j.advance("b", "Prepare", Fence(1), t(0)),
        Err(JournalError::PlanChanged)
    );
    assert_eq!(j.op().plan, plan(&["a", "b", "c"]));
    assert_eq!(j.op().step, None);

    // The plan only shrinks: an item that is no longer needed is dropped.
    assert_eq!(j.drop_item("x"), Err(JournalError::NotInPlan));
    j.drop_item("b").expect("drop b");
    assert_eq!(j.op().plan, plan(&["a", "c"]));

    j.advance("a", "Prepare", Fence(1), t(0)).expect("a");
    j.complete_item("a");
    assert_eq!(j.next(), Some("c"));
    // A done item is history: it stays in the plan and cannot be dropped or re-run.
    assert_eq!(j.drop_item("a"), Err(JournalError::PlanChanged));
    assert_eq!(
        j.advance("a", "Prepare", Fence(1), t(1)),
        Err(JournalError::PlanChanged)
    );
    // The item in progress cannot be dropped either.
    j.advance("c", "Prepare", Fence(1), t(2)).expect("c");
    assert_eq!(j.drop_item("c"), Err(JournalError::PlanChanged));
}

#[test]
fn stale_fence_refused() {
    let mut j = Journal::start("Upgrade", plan(&["a"]), Fence(7));
    assert_eq!(
        j.advance("a", "Prepare", Fence(6), t(0)),
        Err(JournalError::StaleFence)
    );
    assert_eq!(j.op().step, None);
    assert_eq!(j.op().fence, 7);

    // A newer leader advances and raises the stored fence; the old one is then refused.
    j.advance("a", "Prepare", Fence(8), t(0))
        .expect("newer leader");
    assert_eq!(j.op().fence, 8);
    assert_eq!(
        j.advance("a", "Applying", Fence(7), t(1)),
        Err(JournalError::StaleFence)
    );
}

#[test]
fn advance_same_phase_keeps_since() {
    let mut j = Journal::start("Upgrade", plan(&["a"]), Fence(1));
    j.advance("a", "Prepare", Fence(1), t(10)).expect("a");
    j.advance("a", "Prepare", Fence(1), t(20)).expect("again");
    assert_eq!(j.op().step.as_ref().map(|s| s.since.clone()), Some(t(10)));
    j.advance("a", "Applying", Fence(1), t(30))
        .expect("next phase");
    assert_eq!(j.op().step.as_ref().map(|s| s.since.clone()), Some(t(30)));
}

/// Runs the plan: for each item, every phase is written to the journal, then
/// acted on; then the item is recorded done. Each journal write and each act is
/// an event; the run crashes after `budget` events. Returns the acts it ran.
fn drive(
    j: &mut Journal,
    world: &mut World,
    stored: &mut Option<String>,
    fence: Fence,
    mut budget: usize,
) -> Vec<(String, String)> {
    let mut log = Vec::new();
    let tick = |budget: &mut usize| {
        if *budget == 0 {
            return true;
        }
        *budget -= 1;
        *budget == 0
    };
    let persist = |j: &Journal, stored: &mut Option<String>| {
        *stored = Some(serde_json::to_string(j.op()).expect("serialise"));
    };
    while let Some(item) = j.next().map(str::to_owned) {
        // Resume inside the item from the journal's (observation-checked) phase.
        let from = match &j.op().step {
            Some(s) if s.item == item => {
                let i = PHASES
                    .iter()
                    .position(|p| *p == s.phase)
                    .expect("known phase");
                if world.observed_phase(&item).as_deref() == Some(s.phase.as_str()) {
                    i + 1
                } else {
                    i
                }
            }
            _ => 0,
        };
        for p in &PHASES[from..] {
            j.advance(&item, p, fence, t(0)).expect("advance");
            persist(j, stored);
            if tick(&mut budget) {
                return log;
            }
            world.0.insert(item.clone(), (*p).to_owned());
            log.push((item.clone(), (*p).to_owned()));
            if tick(&mut budget) {
                return log;
            }
        }
        j.complete_item(&item);
        persist(j, stored);
        if tick(&mut budget) {
            return log;
        }
    }
    log
}

#[test]
fn journal_resume_each_phase() {
    let items = ["tikv-2", "tikv-0", "tikv-1"];
    // A full run: one start write, then per item 3 x (write + act) + 1 done write.
    let total = 1 + items.len() * (PHASES.len() * 2 + 1);
    for crash_after in 1..=total {
        let mut world = World::default();
        let mut j = Journal::start("RollingUpgrade", plan(&items), Fence(7));
        let mut stored = Some(serde_json::to_string(j.op()).expect("serialise"));
        let before = if crash_after > 1 {
            drive(&mut j, &mut world, &mut stored, Fence(7), crash_after - 1)
        } else {
            Vec::new()
        };
        let next_before = j.next().map(str::to_owned);

        // A new leader with a higher fence reads the stored status back.
        let status: OperationStatus =
            serde_json::from_str(stored.as_deref().expect("stored")).expect("parse");
        let done = status.done.clone();
        let mut resumed = Journal::from_status(status);
        resumed.reconcile_with(&world);
        assert_eq!(
            resumed.next().map(str::to_owned),
            next_before,
            "crash after event {crash_after}"
        );
        for d in &done {
            assert_eq!(
                resumed
                    .clone()
                    .advance(d, PHASES[0], Fence(8), t(1))
                    .expect_err("done item re-run"),
                JournalError::PlanChanged,
                "crash after event {crash_after}: {d}"
            );
        }

        let after = drive(&mut resumed, &mut world, &mut stored, Fence(8), usize::MAX);
        assert!(
            after.iter().all(|(item, _)| !done.contains(item)),
            "crash after event {crash_after}: re-ran a done item: {after:?}"
        );
        // Only the step in progress at the crash may run twice.
        let mut runs: HashMap<(String, String), usize> = HashMap::new();
        for a in before.iter().chain(after.iter()) {
            *runs.entry(a.clone()).or_default() += 1;
        }
        assert!(
            runs.values().filter(|n| **n > 1).count() <= 1,
            "crash after event {crash_after}: {runs:?}"
        );
        assert_eq!(resumed.op().done, plan(&items));
        assert_eq!(resumed.next(), None);
        // The new leader's fence is stored once it advances anything.
        let fence = if after.is_empty() { 7 } else { 8 };
        assert_eq!(resumed.op().fence, fence, "crash after event {crash_after}");
    }
}

#[test]
fn phase_derived_from_observation() {
    let mut j = Journal::start("Rollout", plan(&["gateway", "agentd"]), Fence(2));
    j.advance("gateway", "Applying", Fence(2), t(5))
        .expect("advance");

    j.reconcile_with(&World::default());
    assert_eq!(
        j.phase(),
        Some("Applying"),
        "no observation keeps the phase"
    );

    let mut world = World::default();
    world.0.insert("gateway".into(), "Healthy".into());
    world.0.insert("agentd".into(), "Healthy".into());
    j.reconcile_with(&world);
    let step = j.op().step.clone().expect("step");
    assert_eq!(step.item, "gateway");
    assert_eq!(step.phase, "Healthy");
    assert_eq!(step.since, t(5));
    // Observation does not start or finish items by itself.
    assert_eq!(j.next(), Some("gateway"));
    assert!(j.op().done.is_empty());
}

#[test]
fn supersede_returns_the_record() {
    let mut j = Journal::start("Rollout", plan(&["a", "b"]), Fence(1));
    j.advance("a", "Healthy", Fence(1), t(0)).expect("a");
    j.complete_item("a");
    let op = j.supersede();
    assert_eq!(op.done, plan(&["a"]));
    assert_eq!(op.step, None);
}

fn pod(rv: Option<&str>) -> Pod {
    Pod {
        metadata: ObjectMeta {
            name: Some("p".into()),
            namespace: Some("ns".into()),
            resource_version: rv.map(str::to_owned),
            ..ObjectMeta::default()
        },
        ..Pod::default()
    }
}

/// Requests the mock saw: method, path, JSON body.
type Seen = Arc<Mutex<Vec<(String, String, serde_json::Value)>>>;

/// A stand-in API server: records each request and answers with `code`.
fn mock(code: u16, answer: serde_json::Value) -> (Client, Seen) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let log = seen.clone();
    let svc = tower::service_fn(move |req: Request<Body>| {
        let log = log.clone();
        let answer = answer.clone();
        async move {
            let method = req.method().to_string();
            let uri = req.uri().path().to_owned();
            let bytes = req.into_body().collect_bytes().await.expect("body");
            let body: serde_json::Value = serde_json::from_slice(&bytes).expect("json body");
            log.lock().expect("log").push((method, uri, body));
            let resp = Response::builder()
                .status(code)
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&answer).expect("json")))
                .expect("response");
            Ok::<_, Infallible>(resp)
        }
    });
    (Client::new(svc, "ns"), seen)
}

#[tokio::test]
async fn journal_write_with_old_resource_version_conflicts() {
    let (client, seen) = mock(
        409,
        json!({
            "kind": "Status", "apiVersion": "v1", "metadata": {}, "status": "Failure",
            "message": "the object has been modified", "reason": "Conflict", "code": 409
        }),
    );
    let api: Api<Pod> = Api::namespaced(client, "ns");
    let err = write_status(&api, &pod(Some("41")), json!({ "phase": "Running" }))
        .await
        .expect_err("409");
    assert!(matches!(err, WriteError::Conflict), "{err:?}");

    let seen = seen.lock().expect("seen");
    assert_eq!(seen.len(), 1);
    let (method, uri, body) = &seen[0];
    assert_eq!(method, "PUT");
    assert!(uri.ends_with("/namespaces/ns/pods/p/status"), "{uri}");
    assert_eq!(body["metadata"]["resourceVersion"], "41");
    assert_eq!(body["status"], json!({ "phase": "Running" }));
}

#[tokio::test]
async fn write_status_returns_the_new_object() {
    let mut answer = serde_json::to_value(pod(Some("42"))).expect("json");
    answer["status"] = json!({ "phase": "Running" });
    let (client, _) = mock(200, answer);
    let api: Api<Pod> = Api::namespaced(client, "ns");
    let p = write_status(&api, &pod(Some("41")), json!({ "phase": "Running" }))
        .await
        .expect("ok");
    assert_eq!(p.metadata.resource_version.as_deref(), Some("42"));
}

#[tokio::test]
async fn write_status_without_resource_version_is_refused() {
    let (client, seen) = mock(200, json!({}));
    let api: Api<Pod> = Api::namespaced(client, "ns");
    let err = write_status(&api, &pod(None), json!({}))
        .await
        .expect_err("no resourceVersion");
    assert!(matches!(err, WriteError::Api(_)), "{err:?}");
    assert!(seen.lock().expect("seen").is_empty(), "no request sent");
}
