//! Live tests: etcd over TLS, and a client certificate as the login
//! (issue #306). They need the crate's `tls` feature.
//!
//! Each test starts its own etcd container with docker. They are skipped
//! unless `RAKKA_ETCD_TEST_DOCKER=1`; `RAKKA_ETCD_TEST_IMAGE` picks the image:
//!
//! ```sh
//! RAKKA_ETCD_TEST_DOCKER=1 cargo test -p rakka-discovery-etcd --features tls --test etcd_tls -- --nocapture
//! RAKKA_ETCD_TEST_DOCKER=1 RAKKA_ETCD_TEST_IMAGE=registry.k8s.io/etcd:3.6.8-0 \
//!   cargo test -p rakka-discovery-etcd --features tls --test etcd_tls -- --nocapture
//! ```
#![cfg(feature = "tls")]

mod common;

use std::time::{Duration, Instant};

use etcd_client::{Permission, UserAddOptions};
use rakka_discovery_etcd::{connect, EtcdDiscoveryConfig, EtcdTls};

use common::{
    add_prefix_login, docker_gate, enable_auth, member_present_now, node, root_client,
    unique_prefix, EtcdContainer, TestCertificates,
};

/// A password login works over TLS, with the CA certificate alone.
#[tokio::test]
async fn a_login_works_over_tls() {
    if !docker_gate() {
        return;
    }
    let certs = TestCertificates::new();
    let etcd = EtcdContainer::start_tls(&certs, false).await;
    let root_password = enable_auth(&etcd).await;
    let prefix = unique_prefix("tls");
    add_prefix_login(&etcd, &root_password, "env-a", "pass-a-111", &prefix).await;

    let local = node("rakka-0");
    let (view, mut session) = connect(
        EtcdDiscoveryConfig::new([etcd.endpoint()])
            .with_prefix(prefix.clone())
            .with_lease_ttl_seconds(5)
            .with_login("env-a", "pass-a-111")
            .with_tls(EtcdTls::new(certs.ca_pem.clone())),
        &local,
    )
    .await
    .expect("the node connects over TLS");
    session.refresh().await.expect("refresh over TLS");
    assert!(view.cached_members().iter().any(|n| n.id() == local.id()));
    session.leave().await.expect("leave over TLS");
    assert!(!member_present_now(&etcd, &root_password, &prefix, &local).await);
}

/// With `--client-cert-auth`, a client certificate's common name is the
/// user: no password and no token, so there is nothing to sign in again for.
/// The node keeps working across an etcd restart with no login configured.
#[tokio::test]
async fn a_client_certificate_name_is_the_login() {
    if !docker_gate() {
        return;
    }
    let certs = TestCertificates::new();
    let etcd = EtcdContainer::start_tls(&certs, true).await;
    let root_password = enable_auth(&etcd).await;
    let granted = unique_prefix("cert");
    let other = unique_prefix("cert-other");
    let mut root = root_client(&etcd, &root_password).await;
    root.role_add("env-c-role").await.expect("add role");
    root.role_grant_permission(
        "env-c-role",
        Permission::read_write(granted.as_str()).with_prefix(),
    )
    .await
    .expect("grant the prefix");
    root.user_add("env-c", "", Some(UserAddOptions::new().with_no_pwd()))
        .await
        .expect("add a user with no password");
    root.user_grant_role("env-c", "env-c-role")
        .await
        .expect("grant role");

    let (cert, key) = certs.client_identity("env-c");
    let tls = EtcdTls::new(certs.ca_pem.clone()).with_client_identity(cert, key);
    let local = node("rakka-0");
    let (view, mut session) = connect(
        EtcdDiscoveryConfig::new([etcd.endpoint()])
            .with_prefix(granted.clone())
            .with_lease_ttl_seconds(10)
            .with_tls(tls.clone()),
        &local,
    )
    .await
    .expect("the certificate's name signs the node in");
    session
        .refresh()
        .await
        .expect("refresh as the certificate's user");
    assert!(view.cached_members().iter().any(|n| n.id() == local.id()));

    let refused = connect(
        EtcdDiscoveryConfig::new([etcd.endpoint()])
            .with_prefix(other)
            .with_tls(tls),
        &node("rakka-1"),
    )
    .await;
    let Err(error) = refused else {
        panic!("the certificate's user reached another prefix");
    };
    assert!(error.to_string().contains("permission denied"), "{error}");

    etcd.restart().await;
    let deadline = Instant::now() + Duration::from_secs(30);
    while let Err(error) = session.refresh().await {
        assert!(
            Instant::now() < deadline,
            "refresh never succeeded after the restart: {error}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert_eq!(session.sign_ins(), 0, "no token, so no sign-in");
    assert!(member_present_now(&etcd, &root_password, &granted, &local).await);
}

/// Review Focus 4: TLS settings with an `http://` endpoint, and an
/// `https://` endpoint with no TLS settings, both fail `connect` in bounded
/// time rather than hanging.
#[tokio::test]
async fn tls_settings_and_endpoint_schemes_that_disagree_fail_connect_in_time() {
    if !docker_gate() {
        return;
    }
    let certs = TestCertificates::new();
    let etcd = EtcdContainer::start_tls(&certs, false).await;
    let plain = etcd.endpoint().replacen("https://", "http://", 1);
    let cases = [
        (
            "TLS settings with an http endpoint",
            EtcdDiscoveryConfig::new([plain]).with_tls(EtcdTls::new(certs.ca_pem.clone())),
        ),
        (
            "an https endpoint with no TLS settings",
            EtcdDiscoveryConfig::new([etcd.endpoint()]),
        ),
    ];
    for (case, config) in cases {
        let outcome = tokio::time::timeout(
            Duration::from_secs(15),
            connect(
                config.with_prefix(unique_prefix("scheme")),
                &node("rakka-0"),
            ),
        )
        .await
        .unwrap_or_else(|_| panic!("{case}: connect hung past 15 seconds"));
        assert!(outcome.is_err(), "{case}: connect succeeded");
    }
}
