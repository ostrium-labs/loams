//! HS1 R-ACL.1: the control connection's grants on a sealed engine; see
//! `acl_engine/cases.rs`. HE1 R14.15: grants are not what keeps a dictionary
//! from a source, so this test also asserts the two layers that are: the front
//! refuses every source but the namespace's own tables (`344`), and a sealed
//! worker has no network to reach one with.

#[path = "acl_engine/cases.rs"]
mod cases;
#[cfg(target_os = "linux")]
mod common;

#[test]
fn grants_confine_the_control_connection() {
    front_refuses_outside_dictionary_sources();
    cases::run(false);
    #[cfg(target_os = "linux")]
    sealed_worker_reaches_no_source();
}

/// HE1 R14.12, R14.15: a dictionary reads the namespace's own tables; any
/// other source, another server's included, is `344` at the front, before a
/// worker sees it.
fn front_refuses_outside_dictionary_sources() {
    for source in [
        "HTTP(url 'http://127.0.0.1:1/' format 'TSV')",
        "MYSQL(host 'example.com' table 'kv')",
        "POSTGRESQL(host 'example.com' table 'kv')",
        "FILE(path '/etc/passwd' format 'TSV')",
        "EXECUTABLE(command 'cat' format 'TSV')",
        "CLICKHOUSE(HOST 'example.com' TABLE 'kv')",
        "CLICKHOUSE(HOST 'localhost' TABLE 'kv')",
        "CLICKHOUSE(HOST '127.0.0.1' TABLE 'kv')",
        "CLICKHOUSE(PORT 9000 TABLE 'kv')",
        "CLICKHOUSE(SECURE 1 TABLE 'kv')",
    ] {
        let sql = format!(
            "CREATE DICTIONARY d (k UInt64, v String) PRIMARY KEY k SOURCE({source}) \
             LAYOUT(HASHED()) LIFETIME(0)"
        );
        match loams_house::ddl::parse_create_dictionary(&sql) {
            Err(err) => assert_eq!(err.code(), 344, "{sql}: {err}"),
            Ok(_) => panic!("{sql}: the front accepted it"),
        }
    }
    let local = "CREATE DICTIONARY d (k UInt64, v String) PRIMARY KEY k \
                 SOURCE(CLICKHOUSE(TABLE 'kv')) LAYOUT(HASHED()) LIFETIME(0)";
    assert!(
        loams_house::ddl::parse_create_dictionary(local).is_ok(),
        "{local}"
    );
}

/// HE1 R14.15, the second layer: a sealed worker (`SandboxMode::Netns`, HS1
/// Task 6) has a network namespace of its own holding only `lo`, so a server
/// listening on the host's loopback is out of its reach (natively, the probe).
/// A dictionary over that server, sent as one of a statement's views, is
/// refused before the engine sees it (the control DDL shape, R14.12), and the
/// server sees no connection either way. `sandbox.rs` covers the namespace in
/// full; this is the part a dictionary source would need.
#[cfg(target_os = "linux")]
fn sealed_worker_reaches_no_source() {
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use loams_house::{Outcome, SandboxMode};
    use loams_house_ipc::SandboxProbe;

    // A live server on the host: a dictionary's fetch would land here.
    let listener = TcpListener::bind("127.0.0.1:0").expect("host listener");
    let port = listener.local_addr().expect("addr").port();
    let reached = Arc::new(AtomicUsize::new(0));
    let seen = Arc::clone(&reached);
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            if conn.is_ok() {
                seen.fetch_add(1, Ordering::SeqCst);
            }
        }
    });

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let launcher = loams_house::ProcessLauncher::new(
            common::WORKER,
            common::tmp_root("acl-engine-sealed"),
        );
        assert_eq!(launcher.sandbox(), SandboxMode::Netns, "sealed by default");
        let pool = loams_house::WorkerPool::start(common::small(1), Arc::new(launcher))
            .await
            .expect("the pool starts");
        let mut lease = pool.acquire("acl").await.expect("worker");
        let pid = lease.pid();
        let ours = std::fs::read_link("/proc/self/ns/net").expect("our netns");
        let theirs = std::fs::read_link(format!("/proc/{pid}/ns/net")).expect("its netns");
        assert_ne!(ours, theirs, "the worker shares the host's network");

        let target = format!("127.0.0.1:{port}");
        let err = lease
            .probe_for_test(SandboxProbe::Connect(target.clone()))
            .await
            .expect_err(&target);
        assert!(err.to_string().contains("PROBE_REFUSED"), "{target}: {err}");

        let mut execute = common::statement(
            "SELECT dictGet('default.loams_acl_d', 'v', toUInt64(1))",
            "TSV",
        );
        execute.views = vec![format!(
            "CREATE DICTIONARY default.loams_acl_d (k UInt64, v String) PRIMARY KEY k \
             SOURCE(HTTP(url 'http://{target}/' format 'TSV')) LAYOUT(DIRECT())"
        )];
        execute.limits.max_execution_time_ms = Some(20_000);
        let read = tokio::time::timeout(Duration::from_secs(60), lease.run(execute))
            .await
            .expect("bounded");
        // Refused by the worker's control DDL shape, before the engine.
        match read {
            Err(err) => assert_eq!(err.code(), 497, "{err}"),
            Ok(answer) => panic!(
                "a dictionary over HTTP answered: {}",
                String::from_utf8_lossy(&answer.bytes)
            ),
        }
        pool.release(lease, Outcome::Completed);
    });
    assert_eq!(
        reached.load(Ordering::SeqCst),
        0,
        "the sealed worker reached the host"
    );
}
