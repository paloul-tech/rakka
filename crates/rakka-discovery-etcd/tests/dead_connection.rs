//! A connection that goes dead without closing is replaced within one call,
//! so a healthy node keeps its lease (issue #311).
//!
//! A test relay sits between the session and etcd. It can stop passing bytes
//! on the connections it holds without closing them, stop answering for good,
//! or slow every chunk down. The relay's own test needs no etcd. The others
//! start their own etcd container with docker, and are skipped unless
//! `RAKKA_ETCD_TEST_DOCKER=1`; `RAKKA_ETCD_TEST_IMAGE` picks the image:
//!
//! ```sh
//! RAKKA_ETCD_TEST_DOCKER=1 cargo test -p rakka-discovery-etcd --test dead_connection -- --nocapture
//! RAKKA_ETCD_TEST_DOCKER=1 RAKKA_ETCD_TEST_IMAGE=registry.k8s.io/etcd:3.6.8-0 \
//!   cargo test -p rakka-discovery-etcd --test dead_connection -- --nocapture
//! ```

mod common;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use etcd_client::Client;
use rakka_cluster::ClusterNode;
use rakka_discovery_etcd::{connect, EtcdDiscoveryConfig, EtcdDiscoverySession};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

use common::relay::Relay;
use common::{
    add_prefix_login, docker_gate, enable_auth, node, root_client, unique_prefix, EtcdContainer,
};

/// The lease the proofs run under: short, so a lapse would show within the test.
const LEASE_TTL_SECONDS: i64 = 5;
/// The call timeout the proofs run with.
const CALL_TIMEOUT: Duration = Duration::from_secs(1);

/// Writes `bytes` and waits up to 300 ms for the echo. `None` means nothing
/// came back in time; a connection closed instead fails the test.
async fn echo_once(stream: &mut TcpStream, bytes: &[u8]) -> Option<Vec<u8>> {
    stream.write_all(bytes).await.expect("write to the relay");
    let mut buffer = vec![0_u8; 64];
    match tokio::time::timeout(Duration::from_millis(300), stream.read(&mut buffer)).await {
        Ok(Ok(0)) => panic!("the relay closed the connection"),
        Ok(Ok(read)) => Some(buffer[..read].to_vec()),
        Ok(Err(error)) => panic!("reading from the relay failed: {error}"),
        Err(_) => None,
    }
}

#[tokio::test]
async fn the_relay_freezes_old_connections_and_passes_new_ones() {
    let echo = TcpListener::bind("127.0.0.1:0").await.expect("bind echo");
    let echo_address = echo.local_addr().expect("echo address");
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = echo.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let (mut read, mut write) = stream.split();
                let _ = tokio::io::copy(&mut read, &mut write).await;
            });
        }
    });
    let relay = Relay::start(echo_address).await;

    let mut a = TcpStream::connect(relay.address())
        .await
        .expect("connect a");
    assert_eq!(
        echo_once(&mut a, b"one").await.as_deref(),
        Some(&b"one"[..])
    );

    relay.freeze_existing();
    assert_eq!(
        echo_once(&mut a, b"again").await,
        None,
        "a frozen connection passed bytes"
    );
    let mut b = TcpStream::connect(relay.address())
        .await
        .expect("connect b");
    assert_eq!(
        echo_once(&mut b, b"two").await.as_deref(),
        Some(&b"two"[..]),
        "a connection made after the freeze must pass"
    );

    relay.freeze_all();
    let mut c = TcpStream::connect(relay.address())
        .await
        .expect("connect c");
    assert_eq!(
        echo_once(&mut c, b"three").await,
        None,
        "a connection made after freeze_all passed bytes"
    );
    assert_eq!(relay.accepted(), 3);
}

/// What an observer saw of the member key, read straight from etcd every
/// 200 ms, never through the relay.
#[derive(Debug, Default)]
struct Observed {
    reads: usize,
    absent: usize,
    leases: BTreeSet<i64>,
}

struct Observer {
    stop: Arc<AtomicBool>,
    task: JoinHandle<Observed>,
}

impl Observer {
    fn start(mut client: Client, key: String) -> Observer {
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = stop.clone();
        let task = tokio::spawn(async move {
            let mut seen = Observed::default();
            while !stopping.load(Ordering::SeqCst) {
                let response = client
                    .get(key.clone(), None)
                    .await
                    .expect("the observer reads the member key");
                seen.reads += 1;
                match response.kvs().first() {
                    Some(kv) => {
                        seen.leases.insert(kv.lease());
                    }
                    None => seen.absent += 1,
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            seen
        });
        Observer { stop, task }
    }

    async fn finish(self) -> Observed {
        self.stop.store(true, Ordering::SeqCst);
        self.task.await.expect("the observer task")
    }
}

fn config(endpoints: Vec<String>, prefix: &str) -> EtcdDiscoveryConfig {
    EtcdDiscoveryConfig::new(endpoints)
        .with_prefix(prefix.to_string())
        .with_lease_ttl_seconds(LEASE_TTL_SECONDS)
        .with_call_timeout(CALL_TIMEOUT)
}

async fn plain_client(etcd: &EtcdContainer) -> Client {
    Client::connect([etcd.endpoint()], None)
        .await
        .expect("the observer connects")
}

fn member_key(prefix: &str, node: &ClusterNode) -> String {
    format!("{prefix}{}", node.id())
}

/// Refreshes `times` times, `every` apart, and fails the test on the first
/// refresh that is not Ok.
async fn refresh_each(
    session: &mut EtcdDiscoverySession,
    times: usize,
    every: Duration,
    stage: &str,
) {
    for round in 1..=times {
        if let Err(error) = session.refresh().await {
            panic!("{stage}: refresh {round} of {times} failed: {error}");
        }
        tokio::time::sleep(every).await;
    }
}

/// Proof 1 of the brief: the connection stops passing bytes without closing,
/// new connections still go through, and the session keeps renewing.
async fn frozen_connection_is_replaced(login: bool) {
    let etcd = EtcdContainer::start(&[]).await;
    let relay = Relay::start(etcd.address()).await;
    let prefix = unique_prefix(if login { "frozen-login" } else { "frozen" });
    let local = node("rakka-0");
    let mut settings = config(vec![relay.endpoint()], &prefix);
    let observer_client = if login {
        let root_password = enable_auth(&etcd).await;
        add_prefix_login(&etcd, &root_password, "env-a", "pass-a-111", &prefix).await;
        settings = settings.with_login("env-a", "pass-a-111");
        root_client(&etcd, &root_password).await
    } else {
        plain_client(&etcd).await
    };
    let (_view, mut session) = connect(settings, &local).await.expect("the node connects");
    let observer = Observer::start(observer_client, member_key(&prefix, &local));

    refresh_each(&mut session, 3, Duration::from_secs(1), "before the freeze").await;
    assert_eq!(relay.accepted(), 1, "one connection before the freeze");
    relay.freeze_existing();
    refresh_each(&mut session, 10, Duration::from_secs(1), "after the freeze").await;

    let seen = observer.finish().await;
    assert_eq!(seen.absent, 0, "the member key lapsed: {seen:?}");
    assert_eq!(
        seen.leases.len(),
        1,
        "the member key changed lease: {seen:?}"
    );
    assert!(
        session.reconnects() >= 1,
        "the session never left the frozen connection"
    );
    assert!(
        relay.accepted() >= 2,
        "no new connection went through the relay"
    );
    assert_eq!(session.re_registrations(), 0);
}

#[tokio::test]
async fn a_frozen_connection_is_replaced_and_the_key_never_lapses() {
    if !docker_gate() {
        return;
    }
    frozen_connection_is_replaced(false).await;
}

#[tokio::test]
async fn a_frozen_connection_is_replaced_with_a_login_too() {
    if !docker_gate() {
        return;
    }
    frozen_connection_is_replaced(true).await;
}

/// Proof 2 of the brief: two endpoints, and the first stops answering for good.
#[tokio::test]
async fn a_first_endpoint_dead_for_good_is_left() {
    if !docker_gate() {
        return;
    }
    let etcd = EtcdContainer::start(&[]).await;
    let relay = Relay::start(etcd.address()).await;
    let prefix = unique_prefix("dead-first");
    let local = node("rakka-0");
    let (_view, mut session) = connect(
        config(vec![relay.endpoint(), etcd.endpoint()], &prefix),
        &local,
    )
    .await
    .expect("the node connects");
    let observer = Observer::start(plain_client(&etcd).await, member_key(&prefix, &local));

    refresh_each(&mut session, 2, Duration::from_secs(1), "before the freeze").await;
    assert_eq!(session.endpoint(), relay.endpoint());
    relay.freeze_all();
    refresh_each(&mut session, 10, Duration::from_secs(1), "after the freeze").await;

    let seen = observer.finish().await;
    assert_eq!(session.endpoint(), etcd.endpoint());
    assert_eq!(seen.absent, 0, "the member key lapsed: {seen:?}");
}

#[tokio::test]
async fn a_node_connects_while_its_first_endpoint_is_dead() {
    if !docker_gate() {
        return;
    }
    let etcd = EtcdContainer::start(&[]).await;
    let relay = Relay::start(etcd.address()).await;
    relay.freeze_all();
    let prefix = unique_prefix("dead-first-connect");
    let local = node("rakka-0");
    let (_view, mut session) = connect(
        config(vec![relay.endpoint(), etcd.endpoint()], &prefix),
        &local,
    )
    .await
    .expect("the node connects past the dead endpoint");
    assert_eq!(session.endpoint(), etcd.endpoint());
    refresh_each(&mut session, 5, Duration::from_secs(1), "after connect").await;
}

/// Proof 3 of the brief: an etcd that is slow, but within the call timeout,
/// keeps its connection.
#[tokio::test]
async fn a_slow_etcd_within_the_call_timeout_keeps_its_connection() {
    if !docker_gate() {
        return;
    }
    let etcd = EtcdContainer::start(&[]).await;
    let relay = Relay::start(etcd.address()).await;
    relay.delay(Duration::from_millis(150));
    let prefix = unique_prefix("slow");
    let local = node("rakka-0");
    let (_view, mut session) = connect(
        config(vec![relay.endpoint()], &prefix).with_call_timeout(Duration::from_secs(2)),
        &local,
    )
    .await
    .expect("the node connects");

    refresh_each(&mut session, 10, Duration::from_millis(300), "slow etcd").await;
    assert_eq!(
        session.reconnects(),
        0,
        "a slow but in-time etcd lost its connection"
    );
    assert_eq!(relay.accepted(), 1);
}

/// A single endpoint that answers nothing at all: the refresh fails within the
/// documented worst case, (1 + 2n)T + 0.5 s = 3.5 s for n = 1 and T = 1 s, and
/// a refresh succeeds once the relay passes again.
#[tokio::test]
async fn a_relay_that_answers_nothing_fails_the_refresh_in_bounded_time() {
    if !docker_gate() {
        return;
    }
    let etcd = EtcdContainer::start(&[]).await;
    let relay = Relay::start(etcd.address()).await;
    let prefix = unique_prefix("silent");
    let local = node("rakka-0");
    let (_view, mut session) = connect(
        config(vec![relay.endpoint()], &prefix).with_lease_ttl_seconds(30),
        &local,
    )
    .await
    .expect("the node connects");
    session
        .refresh()
        .await
        .expect("a refresh before the freeze");

    relay.freeze_all();
    let started = Instant::now();
    let outcome = tokio::time::timeout(Duration::from_secs(10), session.refresh())
        .await
        .expect("the refresh came back");
    let took = started.elapsed();
    assert!(
        outcome.is_err(),
        "a refresh with nothing answering returned Ok"
    );
    assert!(
        took <= Duration::from_secs(5),
        "the failed refresh took {took:?}"
    );

    relay.pass();
    let recovered = tokio::time::timeout(Duration::from_secs(5), session.refresh())
        .await
        .expect("the refresh after pass came back within 5 s");
    recovered.expect("a refresh once the relay passes again");
}
