//! The etcd discovery configuration reached through the facade never prints
//! its password, or a TLS client key, in either `Debug` form.
#![cfg(feature = "discovery-etcd")]

use rakka::discovery_etcd::EtcdDiscoveryConfig;

#[test]
fn the_facade_config_never_prints_the_password() {
    let config =
        EtcdDiscoveryConfig::new(["http://127.0.0.1:2379"]).with_login("env-a", "s3cret-pass");
    for printed in [format!("{config:?}"), format!("{config:#?}")] {
        assert!(printed.contains("env-a"), "{printed}");
        assert!(printed.contains("<redacted>"), "{printed}");
        assert!(!printed.contains("s3cret-pass"), "{printed}");
    }
}

#[cfg(feature = "discovery-etcd-tls")]
#[test]
fn the_facade_config_never_prints_the_client_key() {
    use rakka::discovery_etcd::EtcdTls;

    let tls = EtcdTls::new(b"CA-PEM".to_vec())
        .with_client_identity(b"CERT-PEM".to_vec(), b"KEY-MATERIAL-XYZ".to_vec());
    let config = EtcdDiscoveryConfig::new(["https://127.0.0.1:2379"]).with_tls(tls);
    for printed in [format!("{config:?}"), format!("{config:#?}")] {
        assert!(printed.contains("<redacted>"), "{printed}");
        assert!(!printed.contains("KEY-MATERIAL-XYZ"), "{printed}");
    }
}
