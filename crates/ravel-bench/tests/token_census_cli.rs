//! The token_census binary's stdout and JSON report on its built-in fixture:
//! the stamp names the fixture's shards, fold watermark, pending erasure and
//! served objects by level; every figure line appears exactly once; live
//! bytes, rows, blocks and the decision are the served set's; and the report
//! carries the same stamp and figures. The CPU figures are timings, so the
//! test asserts only that each is printed once, finite or marked noisy, and
//! that the decision does not hang on them: the fixture's share is past the
//! stop bound.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::Command;

use ravel_bench::token_census::{self, FIGURES};

const CPU_PER_ROW: [&str; 3] = [
    "build_cpu_us_per_row_incl_tokenize",
    "build_cpu_us_per_row",
    "row_set_cpu_us_per_row",
];

#[test]
fn fixture_run_prints_every_figure_once_and_decides() {
    let out_path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("token_census_cli_{}.json", std::process::id()));
    let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
        .args(["--fixture", "--decide", "--repeat", "3"])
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
    for key in ["git=", "arch=", "nproc=", "mem_total_kib=", "tenant="] {
        assert!(stamp.contains(key), "{key} missing from {stamp}");
    }
    // The fixture: a reshard to 2 shards from hour 1, hour 0 folded, one
    // pending erasure request, served objects A and B (L0, hour 0), the L1
    // part of hour 1 on shard 0 and one L0 of hour 1 on shard 1. The two L0
    // the part supersedes (563 and 544 bytes) are not counted.
    assert!(
        stamp.contains(
            " shard_count=2 shard_generations=2 shard_source=record watermark_hour=0 \
             pending_erasure=1 objects=4 objects_l0=3 objects_l1=1 live_bytes=2435 "
        ),
        "{stamp}"
    );
    for name in FIGURES {
        let prefix = format!("figure {name} ");
        let hits: Vec<&&str> = lines.iter().filter(|l| l.starts_with(&prefix)).collect();
        assert_eq!(hits.len(), 1, "{name}: {stdout}");
        assert!(!hits[0].ends_with(" missing"), "{name}: {stdout}");
    }
    for name in CPU_PER_ROW {
        let prefix = format!("figure {name} ");
        let line = lines
            .iter()
            .find(|l| l.starts_with(&prefix))
            .unwrap_or_else(|| panic!("{name}: {stdout}"));
        let rest: Vec<&str> = line[prefix.len()..].split(' ').collect();
        match rest.as_slice() {
            [v] => {
                let v: f64 = v.parse().unwrap_or_else(|_| panic!("{line}"));
                assert!(v.is_finite() && v >= 0.0, "unmarked noise: {line}");
            }
            [_, "noisy"] => {}
            _ => panic!("{line}"),
        }
    }
    assert_eq!(
        lines.iter().filter(|l| l.starts_with("figure ")).count(),
        FIGURES.len()
    );
    for want in [
        "figure live_bytes 2435",
        "figure rows 13",
        "figure blocks 5",
        "figure base_index_bytes 359",
        "figure base_index_share 0.147433",
        "figure distinct_terms 14",
        "figure distinct_term_blocks 22",
        "figure layer_bytes.block_postings 14",
        "figure layer_bytes.counts 17",
        "figure layer_bytes.metadata 161",
        // The base index pass's own accounting: it builds no row set (2,875
        // when it does, from the row-set buffer).
        "figure peak_tracked_bytes 2867",
        "figure row_set_bytes.df_1 23",
        "figure row_set_bytes.df_2_16 28",
        // "error" in both blocks of A and in the shard-1 object.
        "query \"ERROR\" token=\"error\" blocks=3 rows=4",
        "query \"  \" tokenizes to nothing; not counted",
    ] {
        assert!(lines.contains(&want), "{want}: {stdout}");
    }
    assert!(!stdout.contains("refused:"), "{stdout}");
    let decide: Vec<&&str> = lines.iter().filter(|l| l.starts_with("decide ")).collect();
    assert_eq!(decide.len(), 1, "{stdout}");
    // A share of 0.147433 is past the 0.12 stop bound whatever the CPU.
    let verdict = decide[0].split_whitespace().nth(1).unwrap();
    assert_eq!(verdict, "STOP", "{stdout}");
    assert!(
        decide[0].starts_with("decide STOP base_index_share=0.147433 build_cpu_us_per_row="),
        "{stdout}"
    );

    let report: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&out_path).expect("report written"))
            .expect("report is JSON");
    assert_eq!(report["complete"], serde_json::Value::Bool(true));
    assert_eq!(report["row_sets"], serde_json::Value::Bool(true));
    assert_eq!(report["refused"], serde_json::Value::Null);
    let s = &report["stamp"];
    assert_eq!(
        (
            s["shard_count"].as_u64(),
            s["shard_generations"].as_u64(),
            s["shard_source"].as_str(),
            s["watermark_hour"].as_u64(),
            s["pending_erasure"].as_u64(),
            s["objects"].as_u64(),
            s["objects_l0"].as_u64(),
            s["objects_l1"].as_u64(),
            s["live_bytes"].as_u64(),
        ),
        (
            Some(2),
            Some(2),
            Some("record"),
            Some(0),
            Some(1),
            Some(4),
            Some(3),
            Some(1),
            Some(2435)
        ),
        "{s}"
    );
    let names: Vec<&str> = report["figures"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, FIGURES);
    for f in report["figures"].as_array().unwrap() {
        let name = f["name"].as_str().unwrap();
        let noisy = f["noisy"].as_bool().unwrap_or_else(|| panic!("{f}"));
        if CPU_PER_ROW.contains(&name) {
            let clean = f["value"]
                .as_f64()
                .is_some_and(|v| v.is_finite() && v >= 0.0);
            assert_eq!(noisy, !clean, "{f}");
        } else {
            assert!(!noisy, "{f}");
        }
    }
    assert_eq!(report["decision"].as_str(), Some(verdict));
    let _ = std::fs::remove_file(&out_path);
}

#[test]
fn row_sets_off_leaves_out_their_figures_and_still_decides() {
    let out_path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("token_census_cli_off_{}.json", std::process::id()));
    let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
        .args([
            "--fixture",
            "--decide",
            "--repeat",
            "3",
            "--row-sets",
            "false",
        ])
        .arg("--out")
        .arg(&out_path)
        .output()
        .expect("run token_census");
    let stdout = String::from_utf8(out.stdout).expect("utf-8 stdout");
    assert_eq!(out.status.code(), Some(0), "{stdout}");
    let names: Vec<&str> = stdout
        .lines()
        .filter_map(|l| l.strip_prefix("figure "))
        .map(|l| l.split(' ').next().unwrap())
        .collect();
    assert_eq!(names, token_census::figure_names(false), "{stdout}");
    assert!(!stdout.contains("row_set_"), "{stdout}");
    assert!(
        stdout.contains("\nfigure base_index_bytes 359\n"),
        "{stdout}"
    );
    assert!(
        stdout.contains("\ndecide STOP base_index_share=0.147433 "),
        "{stdout}"
    );
    let report: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&out_path).expect("report written"))
            .expect("report is JSON");
    assert_eq!(report["row_sets"], serde_json::Value::Bool(false));
    assert_eq!(report["complete"], serde_json::Value::Bool(true));
    let _ = std::fs::remove_file(&out_path);
}
