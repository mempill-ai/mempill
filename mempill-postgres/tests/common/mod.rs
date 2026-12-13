//! Shared test helpers for mempill-postgres integration tests.
//!
//! Provides `with_pg(tag, body)` — starts a pinned `postgres:<tag>` container,
//! builds a `PostgresPersistenceStore`, and runs the caller's closure against it.
//! The container is dropped at the end of the closure (RAII via testcontainers).

use std::collections::HashSet;
use std::hash::{BuildHasher, Hasher};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use mempill_postgres::PostgresPersistenceStore;
use postgres::{Client, NoTls};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::core::ContainerPort;
use testcontainers_modules::testcontainers::runners::SyncRunner;
use testcontainers_modules::testcontainers::{Container, ImageExt};

const READY_DEADLINE: Duration = Duration::from_secs(30);
const READY_BACKOFF: Duration = Duration::from_millis(250);

/// Host ports are drawn from below the macOS ephemeral range (49152-65535).
const PORT_RANGE_START: u16 = 20000;
const PORT_RANGE_END: u16 = 48999;
const PORT_PICK_TRIES: u32 = 500;

/// Ports already handed out by this process; containers started by parallel tests
/// must never share one.
static HANDED_OUT: Mutex<Option<HashSet<u16>>> = Mutex::new(None);

/// True if nothing on this machine is listening on `port`.
///
/// Docker Desktop publishes a port without noticing a local program that listens on
/// 127.0.0.1:port only, after which tests would talk to that program instead of the
/// container. Both bind addresses are tried, one after the other: a 127.0.0.1-only
/// listener is invisible to a 0.0.0.0 bind (std sets SO_REUSEADDR on macOS).
#[allow(dead_code)] // used by every binary through pick_host_port; also tested directly
pub fn host_port_is_free(port: u16) -> bool {
    match TcpListener::bind(("127.0.0.1", port)) {
        Ok(l) => drop(l),
        Err(_) => return false,
    }
    TcpListener::bind(("0.0.0.0", port)).is_ok()
}

/// Pick a host port in 20000-48999 that is free on this machine and was not handed out
/// before by this process.
///
/// Panics if no free port is found within the bounded number of tries.
#[allow(dead_code)]
pub fn pick_host_port() -> u16 {
    let span = u64::from(PORT_RANGE_END - PORT_RANGE_START) + 1;
    let state = std::collections::hash_map::RandomState::new();
    let mut handed_out = HANDED_OUT.lock().unwrap_or_else(|e| e.into_inner());
    let handed_out = handed_out.get_or_insert_with(HashSet::new);
    for attempt in 0..PORT_PICK_TRIES {
        let mut h = state.build_hasher();
        h.write_u32(attempt);
        let port = PORT_RANGE_START + (h.finish() % span) as u16;
        if !handed_out.contains(&port) && host_port_is_free(port) {
            handed_out.insert(port);
            return port;
        }
    }
    panic!(
        "no free host port in {PORT_RANGE_START}-{PORT_RANGE_END} after {PORT_PICK_TRIES} tries"
    );
}

/// Wait until the container's DB accepts a connection, then build the store.
///
/// The postgres image's entrypoint runs a temporary server during initdb and
/// restarts the real one, so a container can be "started" before it accepts
/// connections. Probing with a plain client first keeps the retry out of
/// `PostgresPersistenceStore` itself (pool-timeout tests depend on its behaviour).
///
/// Panics with a clear message if the DB is not ready by the deadline.
fn connect_with_retry(conn_str: &str, tag: &str) -> Arc<PostgresPersistenceStore> {
    let deadline = Instant::now() + READY_DEADLINE;
    loop {
        match Client::connect(conn_str, NoTls) {
            Ok(_) => break,
            Err(e) => {
                if Instant::now() >= deadline {
                    panic!("postgres:{tag} did not accept connections within {READY_DEADLINE:?}: {e}");
                }
                thread::sleep(READY_BACKOFF);
            }
        }
    }

    Arc::new(PostgresPersistenceStore::new(conn_str).unwrap_or_else(|e| {
        panic!("PostgresPersistenceStore::new failed for postgres:{tag} — {e}")
    }))
}

/// Start a `postgres:<tag>` container on a host port no other local program uses and
/// return it with its connection string.
#[allow(dead_code)] // shared helper — dead-code analysis is per test binary
pub fn start_pg(tag: &str) -> (Container<Postgres>, String) {
    let port = pick_host_port();
    let node = Postgres::default()
        .with_tag(tag)
        .with_mapped_port(port, ContainerPort::Tcp(5432))
        .start()
        .unwrap_or_else(|e| panic!("testcontainers: failed to start postgres:{tag} — {e}"));

    let host = node
        .get_host()
        .unwrap_or_else(|e| panic!("testcontainers: get_host for postgres:{tag} — {e}"));

    let conn_str = format!("postgresql://postgres:postgres@{host}:{port}/postgres");
    (node, conn_str)
}

/// Start a `postgres:<tag>` container and build its store.
fn boot_store(tag: &str) -> (Container<Postgres>, String, Arc<PostgresPersistenceStore>) {
    let (node, conn_str) = start_pg(tag);
    let store = connect_with_retry(&conn_str, tag);
    (node, conn_str, store)
}

/// Start a `postgres:<tag>` container, construct an `Arc<PostgresPersistenceStore>`,
/// and invoke `body`. The container lives for the duration of `body`.
///
/// Panics with a clear message if Docker is unavailable or the image is missing.
#[allow(dead_code)] // shared helper — not every test binary calls this one (Rust dead-code analysis is per-binary)
pub fn with_pg<F>(tag: &str, body: F)
where
    F: FnOnce(Arc<PostgresPersistenceStore>),
{
    let (_node, _conn_str, store) = boot_store(tag);

    body(store);
    // `node` drops here, stopping the container.
}

/// Same as `with_pg` but also provides the connection string to the closure
/// (needed for tests that must open an independent `postgres::Client` for verification).
// Used by the postgres_concurrent test binary but not postgres_conformance; Rust's
// per-binary dead-code analysis flags it in the latter, so allow it here.
#[allow(dead_code)]
pub fn with_pg_and_conn<F>(tag: &str, body: F)
where
    F: FnOnce(Arc<PostgresPersistenceStore>, String),
{
    let (_node, conn_str, store) = boot_store(tag);

    body(store, conn_str);
    // `node` drops here, stopping the container.
}
