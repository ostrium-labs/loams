//! `0001-safekeeper-volume` (UP1 Task 10), retired with Loams Postgres: it
//! stays compiled in for 0.1.x ledgers and completes without changing
//! anything.

mod support;

use loams_migrate::migrations::{MIGRATIONS, SAFEKEEPER_VOLUME};
use loams_migrate::{Class, Migration, Step};
use support::Stack;

#[tokio::test]
async fn m0001_is_registered_and_changes_nothing() {
    assert_eq!(SAFEKEEPER_VOLUME.class(), Class::Reversible);
    assert_eq!(SAFEKEEPER_VOLUME.id(), "0001-safekeeper-volume");
    assert!(
        MIGRATIONS
            .iter()
            .any(|m| m.id() == "0001-safekeeper-volume")
    );
    let path = loams_migrate::UpgradePath::compiled();
    let listed = path
        .release("0.1.0")
        .expect("0.1.0")
        .migrations
        .iter()
        .find(|m| m.id == "0001-safekeeper-volume")
        .expect("listed under 0.1.0");
    assert_eq!(listed.class, Class::Reversible);
    let stack = Stack::new().await;
    let mut cx = stack.cx();
    // Twice: the same outcome, and no host change.
    assert_eq!(
        SAFEKEEPER_VOLUME.apply(&mut cx, None).await.expect("first"),
        Step::Done
    );
    assert_eq!(
        SAFEKEEPER_VOLUME.apply(&mut cx, None).await.expect("again"),
        Step::Done
    );
    assert!(cx.host.changes().is_empty());
}
