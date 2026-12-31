//! Dedicated fragment listener test material shared by the integration tests
//! that run `--distributed-query`, which requires `--fragment-listener`
//! (ADR-1689 decision 4). Included with `#[path]` by each test that needs it.

#![allow(dead_code, unused_imports, clippy::expect_used)]

#[path = "fragment_pem.rs"]
mod fragment_pem;

pub use fragment_pem::{
    TEST_FRAGMENT_CA_PEM, TEST_FRAGMENT_CERT_PEM, TEST_FRAGMENT_KEY_PEM, listener_settings,
};

/// The coordinator-side dial configuration a process with
/// [`listener_settings`] builds.
pub fn client_tls() -> tonic::transport::ClientTlsConfig {
    let _ = rustls::crypto::ring::default_provider().install_default();
    ravel_server::distrib::fragment_client_tls(&listener_settings())
}

/// A server builder terminating mutual TLS with the test material, as the
/// dedicated fragment listener does.
pub fn tls_server() -> tonic::transport::Server {
    let _ = rustls::crypto::ring::default_provider().install_default();
    tonic::transport::Server::builder()
        .tls_config(
            tonic::transport::ServerTlsConfig::new()
                .identity(tonic::transport::Identity::from_pem(
                    TEST_FRAGMENT_CERT_PEM,
                    TEST_FRAGMENT_KEY_PEM,
                ))
                .client_ca_root(tonic::transport::Certificate::from_pem(
                    TEST_FRAGMENT_CA_PEM,
                )),
        )
        .expect("server TLS config")
}

/// A `SeriesFetch` client over mutual TLS to a dedicated listener at `addr`.
pub async fn dial(addr: std::net::SocketAddr) -> tonic::transport::Channel {
    tonic::transport::Channel::from_shared(format!("https://{addr}"))
        .expect("valid endpoint uri")
        .tls_config(client_tls())
        .expect("client TLS config")
        .connect()
        .await
        .expect("TLS dial to the dedicated fragment listener")
}
