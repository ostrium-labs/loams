//! The store contexts (UP1 Task 6): each writes beside the old data and
//! switches with one atomic step; until the switch, the old data reads
//! unchanged.

mod support;

use bytes::Bytes;
use loams_common::meta::Consistency;
use loams_migrate::cx::HostChange;
use loams_store::Store as ObjectStore;
use support::Stack;
use tempfile::TempDir;

fn file_url(dir: &std::path::Path) -> String {
    format!(
        "file://{}/",
        dir.canonicalize().expect("canonical").display()
    )
}

#[tokio::test]
async fn every_store_context_writes_beside_then_switches() {
    let stack = Stack::new().await;
    let mut cx = stack.cx();
    let ns = stack.meta.create_namespace("app").await.expect("namespace");

    // Bucket: a new object, then the pointer CAS.
    let bucket_dir = TempDir::new().expect("bucket");
    cx.bucket = Some(
        ObjectStore::from_url(&file_url(bucket_dir.path()), Vec::<(String, String)>::new())
            .expect("store"),
    );
    {
        let bucket = cx.bucket_cx().expect("bucket cx");
        bucket
            .write_object_new("objs/v1", Bytes::from_static(b"one"))
            .await
            .expect("v1");
        let v1 = bucket
            .cas_pointer(ns, "head", None, "objs/v1", None)
            .await
            .expect("point at v1");
        bucket
            .write_object_new("objs/v2", Bytes::from_static(b"two"))
            .await
            .expect("v2 beside");
        // Before the switch, readers still see v1.
        let head = bucket
            .read_pointer(ns, "head")
            .await
            .expect("read")
            .expect("head");
        assert_eq!(head.value, "objs/v1");
        assert_eq!(bucket.read_object("objs/v1").await.expect("v1"), "one");
        // An object is never rewritten; the same bytes again is a resume.
        bucket
            .write_object_new("objs/v2", Bytes::from_static(b"two"))
            .await
            .expect("same bytes");
        assert_eq!(
            bucket
                .write_object_new("objs/v1", Bytes::from_static(b"other"))
                .await
                .unwrap_err()
                .code,
            "object_exists"
        );
        bucket
            .cas_pointer(ns, "head", Some(v1), "objs/v2", None)
            .await
            .expect("switch");
        let head = bucket
            .read_pointer(ns, "head")
            .await
            .expect("read")
            .expect("head");
        assert_eq!(head.value, "objs/v2");
    }

    // Metastore: new keys, then one CAS; a moved pointer writes nothing.
    {
        let meta = cx.meta_cx();
        meta.write_new(ns, "m/new", "x", None)
            .await
            .expect("beside");
        let head = stack
            .meta
            .pointer(Consistency::Linearizable, ns, "head")
            .await
            .expect("read")
            .expect("head");
        assert_eq!(
            meta.switch(ns, "head", Some(head.version + 7), "objs/v3", None)
                .await
                .unwrap_err()
                .code,
            "pointer_moved"
        );
        assert_eq!(
            meta.scan_prefix(ns, "head").await.expect("scan")[0].1.value,
            "objs/v2",
            "nothing written by the refused switch"
        );
    }
}

#[tokio::test]
async fn meta_switch_is_one_cas() {
    let stack = Stack::new().await;
    let cx = stack.cx();
    let ns = stack.meta.create_namespace("app").await.expect("namespace");
    let meta = cx.meta_cx();
    let v1 = meta
        .switch(ns, "head", None, "a", None)
        .await
        .expect("create");
    // A retry that finds its own value succeeds.
    assert_eq!(
        meta.switch(ns, "head", None, "a", None)
            .await
            .expect("retry"),
        v1
    );
    let v2 = meta
        .switch(ns, "head", Some(v1), "b", None)
        .await
        .expect("switch");
    assert_eq!(v2, v1 + 1);
    // A stale expectation changes nothing.
    assert!(meta.switch(ns, "head", Some(v1), "c", None).await.is_err());
    let all = meta.scan_prefix(ns, "").await.expect("scan");
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].1.value, "b");
}

#[test]
fn host_cx_writes_nothing_on_the_host() {
    let stack_dir = TempDir::new().expect("stack dir");
    std::fs::write(
        stack_dir.path().join(".env"),
        "LOAMS_VERSION=0.1.0-preview.2\n",
    )
    .expect("env");
    let before = support::read_dir(stack_dir.path());
    let mut host = loams_migrate::cx::HostCx::default();
    let change = HostChange::Recreate {
        service: "safekeeper1".to_string(),
        reason: "give it a volume".to_string(),
    };
    host.request(change.clone());
    host.request(change.clone());
    host.request(HostChange::Env {
        name: "LOAMS_UPGRADE_SNAPSHOT_DIR".to_string(),
        default: String::new(),
    });
    assert_eq!(
        host.changes().len(),
        2,
        "a change asked twice is listed once"
    );
    assert_eq!(host.changes()[0], change);
    assert_eq!(support::read_dir(stack_dir.path()), before);
    let json = serde_json::to_value(host.changes()).expect("json");
    assert_eq!(json[0]["kind"], "recreate");
}
