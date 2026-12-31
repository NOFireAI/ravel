//! Startup accepts a listener address that overlaps `--listen-grpc` in exactly
//! the modes whose started server leaves `--listen-grpc` unbound (#5673). Run
//! in every feature lane, because query mode binds it for Flight SQL.
//!
//! A test binary of its own: a started server stamps process-wide state, such
//! as the store probe's last run, that unit tests of the library read.

#![allow(clippy::expect_used)]

#[path = "support/fragment_tls.rs"]
mod fragment_tls;
#[path = "support/maintain_mode_all.rs"]
mod support;

use std::sync::Arc;

use clap::Parser;
use ravel_maintain::worker_set::MaintainRecordKeys;
use ravel_object_store::memory::MemoryStore;
use ravel_server::Mode;
use ravel_server::config::{Cli, DistribSettings};
use ravel_types::TenantId;

/// Whether a server started in `mode` binds a gRPC listener.
async fn started_server_binds_grpc(mode: Mode, distributed: bool) -> bool {
    let keys = MaintainRecordKeys::from_file_keys(&[[0x5a; 32]]).expect("one key");
    let mut config = support::config(mode, &TenantId::new("unused"), true, Some(keys));
    if distributed {
        config.distrib = Some(DistribSettings {
            fragment_keys: vec![[0x5a; 32]],
            sql_ticket_keys: Some(vec![[0x5c; 32]]),
            max_inflight_fragments: 32,
            max_inflight_federated_resolves: 8,
            thresholds: Default::default(),
            fragment_listener: fragment_tls::listener_settings(),
            advertise_endpoint: None,
        });
    }
    let running = support::start(config, &Arc::new(MemoryStore::new()))
        .await
        .expect("server starts");
    let bound = running.grpc_addr.is_some();
    running.shutdown().await.expect("server shuts down");
    bound
}

#[tokio::test]
async fn an_overlap_with_listen_grpc_is_refused_where_the_server_binds_it() {
    let dir = tempfile::tempdir().expect("temp dir");
    let write = |name: &str, text: &str| {
        let path = dir.path().join(name);
        std::fs::write(&path, text).expect("write a file");
        path.display().to_string()
    };
    let key = write("record.key", &"5a".repeat(32));
    let cert = write("tls.crt", fragment_tls::TEST_FRAGMENT_CERT_PEM);
    let tls_key = write("tls.key", fragment_tls::TEST_FRAGMENT_KEY_PEM);
    let ca = write("ca.crt", fragment_tls::TEST_FRAGMENT_CA_PEM);
    let distributed_args = [
        "--distributed-query",
        "--fragment-key-file",
        &key,
        "--sql-ticket-key-file",
        &key,
        "--fragment-listener",
        "127.0.0.1:9100",
        "--fragment-tls-cert",
        &cert,
        "--fragment-tls-key",
        &tls_key,
        "--fragment-tls-ca",
        &ca,
    ];

    let mut unbound = 0;
    for (name, mode, distributed) in [
        ("all", Mode::All, false),
        ("all", Mode::All, true),
        ("gateway", Mode::Gateway, false),
        ("query", Mode::Query, false),
        ("query", Mode::Query, true),
        ("maintain", Mode::Maintain, false),
    ] {
        let mut args = vec![
            "ravel-server",
            "--mode",
            name,
            "--listen-grpc",
            "127.0.0.1:9000",
            "--listen-health",
            "0.0.0.0:9000",
        ];
        if mode == Mode::Maintain {
            args.extend(["--maintain-key-file", &key]);
        }
        if distributed {
            args.extend(distributed_args);
        }
        let refusal = Cli::try_parse_from(args)
            .expect("flags parse")
            .validate()
            .err()
            .map(|err| err.to_string());
        let case = format!("--mode {name}, distributed {distributed}");
        if started_server_binds_grpc(mode, distributed).await {
            let refusal = refusal.unwrap_or_else(|| panic!("{case}: the overlap must be refused"));
            assert!(
                refusal.starts_with(
                    "--listen-health '0.0.0.0:9000' must not overlap --listen-grpc \
                     '127.0.0.1:9000': "
                ),
                "{case}: {refusal}"
            );
        } else {
            unbound += 1;
            assert_eq!(refusal, None, "{case}: nothing binds --listen-grpc");
        }
    }
    assert!(unbound >= 1, "maintain mode binds no gRPC listener");
}
