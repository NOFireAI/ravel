//! Issue #5985: the read CPU gate's default on a server with 2 usable cores,
//! resolved the way `main` resolves it, from a parsed command line and a host
//! profile.

#![allow(clippy::expect_used)]

use clap::Parser;
use ravel_server::config::{Cli, HostProfile};

/// The (read, write) permits `args` resolve to on a server with 2 usable cores.
fn permits_on_two_cores(args: &[&str]) -> (usize, usize) {
    let host = HostProfile::new(2, None, None, None, None, None, None, None, None);
    let cli = Cli::try_parse_from(std::iter::once("ravel-server").chain(args.iter().copied()))
        .expect("parses");
    let permits = cli.resolve_cpu_gate_permits(&host);
    (permits.read, permits.write)
}

#[test]
fn a_two_core_server_resolves_two_read_permits_and_an_explicit_one_wins() {
    assert_eq!(permits_on_two_cores(&[]), (2, 1));
    assert_eq!(
        permits_on_two_cores(&["--cpu-gate-read-permits", "1"]),
        (1, 1)
    );
}
