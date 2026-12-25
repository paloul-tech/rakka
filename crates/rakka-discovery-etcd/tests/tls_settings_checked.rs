//! TLS settings `connect` refuses before it talks to etcd, with a reason
//! (issue #319). No etcd is needed.
#![cfg(feature = "tls")]

use rakka_cluster::{ClusterNode, NodeAddress, NodeId};
use rakka_discovery_etcd::{connect, EtcdDiscoveryConfig, EtcdTls};

fn node() -> ClusterNode {
    ClusterNode::new(
        NodeId::new("rakka-0", "uid-rakka-0"),
        NodeAddress::new("rakka-0.rakka.svc", 2552),
    )
}

fn certificate() -> (Vec<u8>, Vec<u8>) {
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).expect("key");
    let params = rcgen::CertificateParams::new(vec!["127.0.0.1".to_string()]).expect("params");
    let cert = params.self_signed(&key).expect("certificate");
    (cert.pem().into_bytes(), key.serialize_pem().into_bytes())
}

async fn connect_error(tls: EtcdTls) -> String {
    connect(
        EtcdDiscoveryConfig::new(["https://127.0.0.1:1"]).with_tls(tls),
        &node(),
    )
    .await
    .expect_err("connect refuses the settings")
    .to_string()
}

/// A CA certificate that is not PEM (a path, say) is refused at once, not at
/// the handshake.
#[tokio::test]
async fn a_ca_certificate_that_is_not_pem_is_refused_with_a_reason() {
    let error = connect_error(EtcdTls::new(b"/etc/etcd/ca.pem".to_vec())).await;
    assert!(
        error.contains("CA certificate") && error.contains("PEM"),
        "{error}"
    );
}

/// A client certificate or key that is not PEM, or the two swapped, is
/// refused with a reason, and the key never appears in it.
#[tokio::test]
async fn a_client_identity_that_is_not_pem_is_refused_with_a_reason() {
    let (ca, _) = certificate();
    let (cert, key) = certificate();
    let not_pem =
        EtcdTls::new(ca.clone()).with_client_identity(cert.clone(), b"secret-key".to_vec());
    let error = connect_error(not_pem).await;
    assert!(
        error.contains("client key") && error.contains("PEM"),
        "{error}"
    );
    assert!(!error.contains("secret-key"), "{error}");

    let swapped = EtcdTls::new(ca).with_client_identity(key.clone(), cert);
    let error = connect_error(swapped).await;
    assert!(
        error.contains("client certificate") && error.contains("PEM"),
        "{error}"
    );
    assert!(
        !error.contains(String::from_utf8_lossy(&key).as_ref()),
        "{error}"
    );
}

/// A setting etcd-client refuses shows its cause, not only "transport error".
#[tokio::test]
async fn a_domain_name_that_is_not_a_name_shows_the_cause() {
    let (ca, _) = certificate();
    let error = connect_error(EtcdTls::new(ca).with_domain_name("not a name!")).await;
    assert!(
        !error.ends_with("transport error: transport error"),
        "no cause shown: {error}"
    );
}
