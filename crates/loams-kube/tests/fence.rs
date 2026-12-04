//! Fence token and the disruption Lease (OP2-A Task 4, D1181). The Lease tests
//! run on paused tokio time against `MemLeaseStore`, which applies the API
//! server's compare-and-swap rules.

use std::time::Duration;

use k8s_openapi::api::coordination::v1::{Lease, LeaseSpec};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{MicroTime, ObjectMeta};
use k8s_openapi::jiff::{SignedDuration, Timestamp};
use loams_kube::{
    DisruptionError, Fence, ITEM_ANNOTATION, LeaderToken, LeaseStore, MemLeaseStore,
    OPERATION_ANNOTATION, PreviousHolder, disruption_lease_name, take_disruption,
};
use loams_operator_api::common::OperationStatus;
use tokio_util::sync::CancellationToken;

const GROUP: &str = "loams-hello-disruption";

fn op(fence: i32) -> OperationStatus {
    OperationStatus {
        id: "op-a".into(),
        kind: "Upgrade".into(),
        plan: vec!["tikv-0".into()],
        step: None,
        done: vec![],
        fence,
    }
}

fn holder_of(store: &MemLeaseStore) -> (Option<String>, Option<String>, Option<String>) {
    let l = store.snapshot().expect("lease exists");
    let ann = l.metadata.annotations.unwrap_or_default();
    (
        l.spec.and_then(|s| s.holder_identity),
        ann.get(OPERATION_ANNOTATION).cloned(),
        ann.get(ITEM_ANNOTATION).cloned(),
    )
}

#[test]
fn fence_from_token_admits_equal_or_lower() {
    let t = LeaderToken {
        transitions: 7,
        lost: CancellationToken::new(),
    };
    let f = Fence::from_token(&t);
    assert_eq!(f, Fence(7));
    assert!(f.admits(&op(6)));
    assert!(f.admits(&op(7)));
    assert!(!f.admits(&op(8)));
}

/// A leader Lease deleted and recreated starts again at `leaseTransitions = 0`
/// (Task 3). Its leader is refused on every operation written by an earlier
/// leader: safe, but it cannot advance them.
#[test]
fn regressed_token_is_refused() {
    let t = LeaderToken {
        transitions: 0,
        lost: CancellationToken::new(),
    };
    assert!(!Fence::from_token(&t).admits(&op(3)));
    assert!(Fence::from_token(&t).admits(&op(0)));
}

#[test]
fn lease_name_pattern() {
    assert_eq!(disruption_lease_name("hello"), GROUP);
}

#[tokio::test(start_paused = true)]
async fn disruption_lease_is_exclusive() {
    let store = MemLeaseStore::new();
    let a = take_disruption(&store, GROUP, "op-a", "tikv-0", "leader-1")
        .await
        .expect("op-a takes the free lease");
    assert!(a.taken_from().is_none());
    assert_eq!(
        holder_of(&store),
        (
            Some("leader-1".into()),
            Some("op-a".into()),
            Some("tikv-0".into())
        )
    );

    let err = take_disruption(&store, GROUP, "op-b", "tikv-1", "leader-1")
        .await
        .expect_err("op-b must not take a held lease");
    assert!(
        matches!(&err, DisruptionError::HeldBy { op_id, item } if op_id == "op-a" && item == "tikv-0"),
        "{err:?}"
    );

    // The same operation may take it again (a later reconcile), for its next item.
    let again = take_disruption(&store, GROUP, "op-a", "tikv-0", "leader-1")
        .await
        .expect("re-entry by the same operation");
    again.release().await.expect("release");
    a.release().await.expect("a second release is a no-op");
    let (h, o, _) = holder_of(&store);
    assert_eq!((h, o), (None, None));

    let b = take_disruption(&store, GROUP, "op-b", "tikv-1", "leader-1")
        .await
        .expect("op-b takes the released lease");
    assert!(b.taken_from().is_none());
}

/// Two leaders (a stale one and a new one) race on one Lease. Every call is
/// stalled so that both read before either writes: the compare-and-swap lets
/// exactly one win, for different operations and for the same one.
#[tokio::test(start_paused = true)]
async fn stale_leader_cannot_take_disruption_lease() {
    // (lease state before the race, op of leader-1, op of leader-2)
    let cases = [
        (false, "op-a", "op-b"),
        (false, "op-a", "op-a"),
        (true, "op-a", "op-b"),
        (true, "op-a", "op-a"),
    ];
    for (released_before, op1, op2) in cases {
        let store = MemLeaseStore::new();
        if released_before {
            let g = take_disruption(&store, GROUP, "op-old", "tikv-9", "leader-0")
                .await
                .expect("seed");
            g.release().await.expect("seed release");
        }
        store.set_stall(Some(Duration::from_secs(1)));
        let (r1, r2) = tokio::join!(
            take_disruption(&store, GROUP, op1, "tikv-0", "leader-1"),
            take_disruption(&store, GROUP, op2, "tikv-1", "leader-2"),
        );
        let wins = usize::from(r1.is_ok()) + usize::from(r2.is_ok());
        assert_eq!(wins, 1, "case {released_before} {op1} {op2}: {r1:?} {r2:?}");
        let loser = if r1.is_ok() { r2 } else { r1 };
        assert!(
            matches!(loser, Err(DisruptionError::HeldBy { .. })),
            "{loser:?}"
        );
        store.set_stall(None);
    }
}

#[tokio::test(start_paused = true)]
async fn same_operation_takes_over_dead_holder() {
    let store = MemLeaseStore::new();
    // leader-1 takes the Lease for op-a and dies without releasing it.
    let dead = take_disruption(&store, GROUP, "op-a", "tikv-0", "leader-1")
        .await
        .expect("leader-1 takes");

    // The new leader may not start another operation on the group ...
    let err = take_disruption(&store, GROUP, "op-b", "tikv-1", "leader-2")
        .await
        .expect_err("op-b refused");
    assert!(
        matches!(&err, DisruptionError::HeldBy { op_id, item } if op_id == "op-a" && item == "tikv-0"),
        "{err:?}"
    );

    // ... but finishes op-a, taking the Lease over.
    let g = take_disruption(&store, GROUP, "op-a", "tikv-0", "leader-2")
        .await
        .expect("same operation takes over");
    assert_eq!(
        g.taken_from(),
        Some(&PreviousHolder {
            op_id: "op-a".into(),
            item: "tikv-0".into(),
            holder: Some("leader-1".into()),
            expired: false,
        })
    );
    assert_eq!(holder_of(&store).0.as_deref(), Some("leader-2"));
    let transitions = store
        .snapshot()
        .and_then(|l| l.spec)
        .and_then(|s| s.lease_transitions);
    assert_eq!(transitions, Some(1));

    // The old leader's release, should it ever run, leaves the new holder alone.
    dead.release().await.expect("stale release is a no-op");
    assert_eq!(
        holder_of(&store),
        (
            Some("leader-2".into()),
            Some("op-a".into()),
            Some("tikv-0".into())
        )
    );
    g.release().await.expect("release");
    assert_eq!(holder_of(&store).0, None);
}

/// A Lease not renewed for 30 minutes is taken by another operation, and the
/// guard says so, so that the controller emits a `Warning` event.
#[tokio::test(start_paused = true)]
async fn expired_lease_taken_with_warning() {
    let store = MemLeaseStore::new();
    let old = Timestamp::now()
        .checked_sub(SignedDuration::from_mins(31))
        .expect("time");
    let mut ann = std::collections::BTreeMap::new();
    ann.insert(OPERATION_ANNOTATION.to_owned(), "op-a".to_owned());
    ann.insert(ITEM_ANNOTATION.to_owned(), "tikv-0".to_owned());
    store
        .create(&Lease {
            metadata: ObjectMeta {
                name: Some(GROUP.into()),
                annotations: Some(ann),
                ..ObjectMeta::default()
            },
            spec: Some(LeaseSpec {
                holder_identity: Some("leader-1".into()),
                lease_duration_seconds: Some(1800),
                acquire_time: Some(MicroTime(old)),
                renew_time: Some(MicroTime(old)),
                lease_transitions: Some(4),
                ..LeaseSpec::default()
            }),
        })
        .await
        .expect("seed");

    let g = take_disruption(&store, GROUP, "op-b", "tikv-1", "leader-2")
        .await
        .expect("expired lease is taken");
    let prev = g.taken_from().expect("took over");
    assert!(prev.expired);
    assert_eq!(prev.op_id, "op-a");
    assert_eq!(
        holder_of(&store),
        (
            Some("leader-2".into()),
            Some("op-b".into()),
            Some("tikv-1".into())
        )
    );
}
