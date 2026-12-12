//! The token_census binary's stdout and JSON report on its built-in fixture:
//! every figure line appears exactly once, the `--decide` line and the query
//! lines appear, and the report carries the same figures.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::Command;

use ravel_bench::token_census::FIGURES;

#[test]
fn fixture_run_prints_every_figure_once_and_decides() {
    let out_path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("token_census_cli_{}.json", std::process::id()));
    let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
        .args(["--fixture", "--decide", "--repeat", "1"])
        .args(["--term", "ERROR", "--term", "  ", "--term", "ok ok"])
        .arg("--out")
        .arg(&out_path)
        .output()
        .expect("run token_census");
    let stdout = String::from_utf8(out.stdout).expect("utf-8 stdout");
    assert_eq!(out.status.code(), Some(0), "{stdout}");

    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(
        lines.iter().filter(|l| l.starts_with("stamp ")).count(),
        1,
        "{stdout}"
    );
    let stamp = lines[0];
    for key in [
        "git=",
        "arch=",
        "nproc=",
        "mem_total_kib=",
        "tenant=",
        "objects=2",
        "live_bytes=",
    ] {
        assert!(stamp.contains(key), "{key} missing from {stamp}");
    }
    for name in FIGURES {
        let prefix = format!("figure {name} ");
        let hits: Vec<&&str> = lines.iter().filter(|l| l.starts_with(&prefix)).collect();
        assert_eq!(hits.len(), 1, "{name}: {stdout}");
        assert!(!hits[0].ends_with(" missing"), "{name}: {stdout}");
    }
    assert_eq!(
        lines.iter().filter(|l| l.starts_with("figure ")).count(),
        FIGURES.len()
    );
    for want in [
        "figure distinct_terms 6",
        "figure distinct_term_blocks 13",
        "figure layer_bytes.block_postings 6",
        "figure layer_bytes.counts 7",
        "figure layer_bytes.metadata 95",
        "query \"ERROR\" token=\"error\" blocks=2 rows=3",
        "query \"  \" tokenizes to nothing; not counted",
    ] {
        assert!(lines.contains(&want), "{want}: {stdout}");
    }
    let decide: Vec<&&str> = lines.iter().filter(|l| l.starts_with("decide ")).collect();
    assert_eq!(decide.len(), 1, "{stdout}");
    let verdict = decide[0].split_whitespace().nth(1).unwrap();
    assert!(
        ["GO", "EXPERIMENTAL", "STOP"].contains(&verdict),
        "{stdout}"
    );

    let report: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&out_path).expect("report written"))
            .expect("report is JSON");
    assert_eq!(report["complete"], serde_json::Value::Bool(true));
    let names: Vec<&str> = report["figures"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, FIGURES);
    assert_eq!(report["decision"].as_str(), Some(verdict));
    let _ = std::fs::remove_file(&out_path);
}
