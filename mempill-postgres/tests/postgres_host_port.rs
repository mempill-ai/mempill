//! Host-port picker used by the PG test harness. Needs no Docker.
//!
//! Guards against the harness handing a container a port that another local program
//! already listens on (Docker Desktop does not notice a 127.0.0.1-only listener).

use std::net::TcpListener;

mod common;

#[test]
fn port_held_by_a_loopback_only_listener_is_refused() {
    let held = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let port = held.local_addr().unwrap().port();
    assert!(!common::host_port_is_free(port));
}

#[test]
fn port_held_by_a_wildcard_listener_is_refused() {
    let held = TcpListener::bind(("0.0.0.0", 0)).unwrap();
    let port = held.local_addr().unwrap().port();
    assert!(!common::host_port_is_free(port));
}

#[test]
fn free_port_is_accepted() {
    let port = {
        let l = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        l.local_addr().unwrap().port()
    };
    assert!(common::host_port_is_free(port));
}

#[test]
fn picked_ports_are_in_range_and_never_repeat() {
    let mut seen = std::collections::HashSet::new();
    for _ in 0..200 {
        let p = common::pick_host_port();
        assert!((20000..=48999).contains(&p));
        assert!(seen.insert(p), "port {p} handed out twice");
    }
}
