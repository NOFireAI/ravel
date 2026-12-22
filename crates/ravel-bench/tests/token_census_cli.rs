//! The token_census binary's stdout and JSON report on its built-in fixture:
//! the stamp names the fixture's shards, fold watermark, pending erasure,
//! served objects by level and the census unit (one index per compaction
//! output, three on the fixture); every figure line appears exactly once; live
//! bytes, rows, blocks and the decision are the served set's; and the report
//! carries the same stamp and figures. The CPU figures are timings, so the
//! test asserts only that each is printed once, finite or marked noisy, and
//! that the decision does not hang on them: the fixture's share is past the
//! stop bound. The count index figures, bands and decision lines (issue
//! #5165) are on the same stdout and in the same report.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::Command;

use ravel_bench::token_census::count_index::{CI_TERM_FIGURES, term_figure_names};
use ravel_bench::token_census::{self, FIGURES};

const CPU_PER_ROW: [&str; 4] = [
    "build_cpu_us_per_row_incl_tokenize",
    "build_cpu_us_per_row",
    "row_set_cpu_us_per_row",
    "ci_bounded_cpu_us_per_row",
];

#[test]
fn fixture_run_prints_every_figure_once_and_decides() {
    let out_path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("token_census_cli_{}.json", std::process::id()));
    let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
        .args(["--fixture", "--decide", "--repeat", "3"])
        .args(["--term", "ERROR", "--term", "  ", "--term", "ok ok"])
        .args(["--expect-rows", "ERROR=4"])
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
             pending_erasure=1 objects=4 objects_l0=3 objects_l1=1 live_bytes=2435 \
             unit=compaction_output groups=3 largest_group_rows=8 largest_group_objects=2 \
             peak_tracked_bytes_sum=4443 "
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
    // The one single-token --term adds its count index figures, once each.
    let term_names = term_figure_names(&["error".to_string()]);
    for name in &term_names {
        let prefix = format!("figure {name} ");
        let hits = lines.iter().filter(|l| l.starts_with(&prefix)).count();
        assert_eq!(hits, 1, "{name}: {stdout}");
    }
    assert_eq!(
        lines.iter().filter(|l| l.starts_with("figure ")).count(),
        FIGURES.len() + CI_TERM_FIGURES.len()
    );
    assert!(
        stamp.contains(" ci_sketch_width=1048576 ci_hwm_reset="),
        "{stamp}"
    );
    assert!(
        stamp.ends_with(
            " store=memory outputs_selected=all counts_cover=all_served_outputs rows=13"
        ),
        "{stamp}"
    );
    let hwm: f64 = lines
        .iter()
        .find_map(|l| l.strip_prefix("figure ci_bounded_process_hwm_bytes "))
        .unwrap_or_else(|| panic!("{stdout}"))
        .parse()
        .unwrap();
    assert!(hwm > 0.0, "{stdout}");
    for want in [
        // The count index of each output, summed: `CI(16, 4096)` holds every
        // term of the three outputs (each in more than 1/16 of 1 or 3
        // blocks), 6 + 5 + 4. Each output's index is its dictionary, payload,
        // metadata and 8-byte trailer (3 outputs, 24 bytes, so 446 is the
        // probe's `probe_ci_bytes` on the same fixture); the divisor 256
        // takes one more metadata byte per output than 16 and 64.
        "figure ci_bytes.d16 446",
        // 446 of the 2,435 live bytes.
        "figure ci_share.d16 0.183162",
        "figure ci_bytes.d64 446",
        "figure ci_bytes.d256 449",
        "figure ci_terms_passing_total.d16 15",
        "figure ci_terms_passing_largest.d16 6",
        "figure ci_terms_indexed_total.d16 15",
        "figure ci_cap_left_out_block_share_max.d16 0",
        // One dictionary per object: four objects, A and B apart, each with
        // its 8-byte trailer (32 bytes).
        "figure ci_per_object_bytes.cap1024 583",
        "figure ci_per_object_bytes.cap4096 583",
        // A 2^20-cell sketch rules out no term here: every candidate passes,
        // and the largest output tracks its 6 terms.
        "figure ci_bounded_candidates_total 15",
        "figure ci_bounded_candidates_largest 6",
        // The largest output's bounded peak, in its sketch pass: four rows
        // of 2^20 4-byte counts (16,777,216), the 2^22-bit mark of cells
        // touched in a block (524,288) and the list of those cells (32
        // 4-byte slots).
        "figure ci_bounded_peak_tracked_bytes 17301632",
        "figure ci_count_mismatches 0",
        // Figure 6: `error` is indexed in both outputs holding it.
        "figure ci_term_rows_indexed.error 4",
        "figure ci_term_rows_unindexed.error 0",
        "figure ci_term_rows_sum.error 4",
        "figure ci_term_rows_total.error 4",
        "figure ci_term_outputs_indexed.error 2",
        "figure ci_term_outputs_unequal.error 0",
        "figure ci_term_fallback_body_bytes.error 0",
        "figure ci_term_fallback_blocks.error 0",
        "ci_band ci_share GO <= 0.02 STOP > 0.04",
        "ci_band ci_bounded_cpu_us_per_row GO <= 2.5 STOP > 4",
        "ci_band ci_bounded_peak_bytes GO <= 268435456 STOP > 1073741824",
        "ci_band exactness GO equal STOP any difference",
        "ci_band cold_read_s GO <= 0.4 STOP > 0.6 (count_index_probe)",
        "ci_band q01_read gets <= 24 bytes <= 20000000 (count_index_probe)",
        "ci_decide size.d16 STOP ci_share.d16=0.183162 (GO <= 0.02, STOP > 0.04)",
        "ci_decide size.d64 STOP ci_share.d64=0.183162 (GO <= 0.02, STOP > 0.04)",
        "ci_decide size.d256 STOP ci_share.d256=0.184394 (GO <= 0.02, STOP > 0.04)",
        "ci_decide peak.tracked GO ci_bounded_peak_tracked_bytes=17301632 \
         (GO <= 268435456, STOP > 1073741824)",
        // Figure 6 against the registered total: `error` holds 4 rows.
        "ci_expect_rows token=\"error\" expected=4 rows_sum=4 equal",
        "ci_decide exactness GO ci_count_mismatches=0 figure6=equal expected_totals=1/1 \
         (GO: equal; STOP: any difference)",
    ] {
        assert!(lines.contains(&want), "{want}: {stdout}");
    }
    for cell in ["cpu", "peak.process_hwm"] {
        let prefix = format!("ci_decide {cell} ");
        assert_eq!(
            lines.iter().filter(|l| l.starts_with(&prefix)).count(),
            1,
            "{cell}: {stdout}"
        );
    }
    for want in [
        "figure live_bytes 2435",
        "figure rows 13",
        "figure blocks 5",
        // Three compaction outputs, each its own index: A and B (shard 0,
        // hour 0), the L1 part (shard 0, hour 1) and the shard-1 L0 (hour
        // 1). Every figure is the sum over the three. `error` is in the first
        // and third outputs, so it is in two dictionaries: 6 + 5 + 4 = 15
        // terms where one tenant-wide index holds 14.
        "figure base_index_bytes 534",
        "figure base_index_share 0.219302",
        "figure distinct_terms 15",
        "figure distinct_term_blocks 22",
        "figure layer_bytes.dictionary 230",
        // A 1-byte bitset per term per output: 6 + 5 + 4.
        "figure layer_bytes.block_postings 15",
        // 7 + 7 (cache in 3 rows and warn in 2 pack at widths 2 and 1) + 4.
        "figure layer_bytes.counts 18",
        "figure layer_bytes.locators 52",
        // Per output 29 bytes plus 33 per object: 95 + 62 + 62.
        "figure layer_bytes.metadata 219",
        // The largest output's base index pass (A and B), not the sum over
        // the three (peak_tracked_bytes_sum in the stamp); it builds no row
        // set.
        "figure peak_tracked_bytes 1686",
        // Each single-block output's terms are df 1 there: 2 + 15 + 8.
        "figure row_set_bytes.df_1 25",
        "figure row_set_bytes.df_2_16 26",
        // The splits, summed over the three outputs. Each output has 1 or 3
        // blocks, so every term takes a bitset; a term in 1 of a single-block
        // output's blocks is df_1, and A and B's terms in 2 or 3 of 3 blocks
        // are df_2_16. Every term is ASCII letters.
        "figure split_terms.frequency.df_1 10",
        "figure split_pairs.frequency.df_1 10",
        "figure split_postings_bytes.frequency.df_1 10",
        "figure split_counts_bytes.frequency.df_1 12",
        "figure split_dictionary_bytes.frequency.df_1 181",
        "figure split_terms.frequency.df_2_16 5",
        "figure split_pairs.frequency.df_2_16 12",
        "figure split_postings_bytes.frequency.df_2_16 5",
        "figure split_counts_bytes.frequency.df_2_16 6",
        "figure split_dictionary_bytes.frequency.df_2_16 77",
        // A split holding every term of each output encodes each output's
        // base dictionary: 230, as layer_bytes.dictionary.
        "figure split_terms.postings_form.bitset 15",
        "figure split_dictionary_bytes.postings_form.bitset 230",
        "figure split_terms.postings_form.packed 0",
        "figure split_dictionary_bytes.postings_form.packed 0",
        "figure split_dictionary_bytes.token_class.letters 230",
        "figure split_terms.token_class.digit 0",
        "figure split_terms.token_length.len_1_4 7",
        "figure split_pairs.token_length.len_1_4 11",
        "figure split_postings_bytes.token_length.len_1_4 7",
        "figure split_counts_bytes.token_length.len_1_4 8",
        "figure split_dictionary_bytes.token_length.len_1_4 141",
        "figure split_terms.token_length.len_5_8 8",
        "figure split_dictionary_bytes.token_length.len_5_8 172",
        // "error" in both blocks of A and in the shard-1 object: df_2_16 in
        // the first output, df_1 in the third.
        "query \"ERROR\" token=\"error\" blocks=3 rows=4 scan_floor_bytes=86 units.df_1=1 \
         units.df_2_16=1 units.df_17_to_1_16=0 units.df_above_1_16=0",
        "query \"  \" tokenizes to nothing; not counted",
    ] {
        assert!(lines.contains(&want), "{want}: {stdout}");
    }
    // Every family's terms, pairs, postings and counts sum to the base's.
    let value = |name: &str| -> u64 {
        let prefix = format!("figure {name} ");
        lines
            .iter()
            .find_map(|l| l.strip_prefix(&prefix))
            .unwrap_or_else(|| panic!("{name}: {stdout}"))
            .parse()
            .unwrap()
    };
    for (family, splits) in [
        (
            "frequency",
            &["df_1", "df_2_16", "df_17_to_1_16", "df_above_1_16"][..],
        ),
        ("postings_form", &["bitset", "packed"]),
        ("token_class", &["digit", "letters", "non_ascii"]),
        (
            "token_length",
            &["len_1_4", "len_5_8", "len_9_16", "len_17_plus"],
        ),
    ] {
        for (metric, base) in [
            ("terms", "distinct_terms"),
            ("pairs", "distinct_term_blocks"),
            ("postings_bytes", "layer_bytes.block_postings"),
            ("counts_bytes", "layer_bytes.counts"),
        ] {
            let sum: u64 = splits
                .iter()
                .map(|s| value(&format!("split_{metric}.{family}.{s}")))
                .sum();
            assert_eq!(sum, value(base), "{metric} over {family}");
        }
    }
    assert!(!stdout.contains("refused:"), "{stdout}");
    let decide: Vec<&&str> = lines.iter().filter(|l| l.starts_with("decide ")).collect();
    assert_eq!(decide.len(), 1, "{stdout}");
    // A share of 0.219302 is past the 0.12 stop bound whatever the CPU.
    let verdict = decide[0].split_whitespace().nth(1).unwrap();
    assert_eq!(verdict, "STOP", "{stdout}");
    assert!(
        decide[0].starts_with("decide STOP base_index_share=0.219302 build_cpu_us_per_row="),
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
            Some(2435),
        ),
        "{s}"
    );
    assert_eq!(
        (
            s["unit"].as_str(),
            s["groups"].as_u64(),
            s["largest_group_rows"].as_u64(),
            s["largest_group_objects"].as_u64(),
            s["peak_tracked_bytes_sum"].as_u64(),
        ),
        (
            Some("compaction_output"),
            Some(3),
            Some(8),
            Some(2),
            Some(4443),
        ),
        "{s}"
    );
    // One entry per output, by shard then hour; their peaks sum to the
    // stamp's and the largest is the figure.
    let groups: Vec<(u64, u64, u64, u64, u64)> = report["groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|g| {
            (
                g["output"]["shard"].as_u64().unwrap(),
                g["output"]["ingest_hour_bucket"].as_u64().unwrap(),
                g["objects"].as_u64().unwrap(),
                g["rows"].as_u64().unwrap(),
                g["blocks"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        groups,
        vec![(0, 0, 2, 8, 3), (0, 1, 1, 3, 1), (1, 1, 1, 2, 1)]
    );
    let peaks: Vec<u64> = report["groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|g| g["peak_tracked_bytes"].as_u64().unwrap())
        .collect();
    assert_eq!(peaks.iter().sum::<u64>(), 4443);
    assert_eq!(peaks.iter().max(), Some(&1686));
    // Each group's own peak (#5116): the two single-object groups after the
    // largest report their smaller peaks, not the one before them.
    assert_eq!(peaks, [1686, 1554, 1203]);
    // The query's scan floor and class per output that holds the term.
    let units: Vec<(u64, u64, u64, u64, &str)> = report["queries"][0]["units"]
        .as_array()
        .unwrap()
        .iter()
        .map(|u| {
            (
                u["output"]["shard"].as_u64().unwrap(),
                u["output"]["ingest_hour_bucket"].as_u64().unwrap(),
                u["blocks"].as_u64().unwrap(),
                u["scan_floor_bytes"].as_u64().unwrap(),
                u["class"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(units, [(0, 0, 2, 62, "df_2_16"), (1, 1, 1, 24, "df_1")]);
    assert_eq!(report["queries"][0]["scan_floor_bytes"].as_u64(), Some(86));
    let names: Vec<&str> = report["figures"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["name"].as_str().unwrap())
        .collect();
    assert_eq!(names[..FIGURES.len()], *FIGURES);
    assert_eq!(names[FIGURES.len()..], term_names);
    // Each output's bounded build: terms passing, candidates and no
    // mismatch, by shard then hour.
    let ci_groups: Vec<(u64, u64, u64, u64, u64)> = report["ci_groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|g| {
            assert!(g["process_hwm_bytes"].as_u64().is_some(), "{g}");
            (
                g["output"]["shard"].as_u64().unwrap(),
                g["output"]["ingest_hour_bucket"].as_u64().unwrap(),
                g["terms_passing"].as_u64().unwrap(),
                g["candidates"].as_u64().unwrap(),
                g["mismatches"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        ci_groups,
        [(0, 0, 6, 6, 0), (0, 1, 5, 5, 0), (1, 1, 4, 4, 0)]
    );
    assert_eq!(report["ci_exact"], serde_json::Value::Bool(true));
    assert_eq!(report["ci_terms"][0]["token"].as_str(), Some("error"));
    assert_eq!(report["ci_terms"][0]["rows_indexed"].as_u64(), Some(4));
    assert_eq!(report["ci_decisions"].as_array().unwrap().len(), 7);
    assert_eq!(
        report["ci_expect_rows"],
        serde_json::json!([{"token": "error", "expected": 4, "rows_sum": 4}])
    );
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
        stdout.contains("\nfigure base_index_bytes 534\n"),
        "{stdout}"
    );
    assert!(
        stdout.contains("\ndecide STOP base_index_share=0.219302 "),
        "{stdout}"
    );
    let report: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&out_path).expect("report written"))
            .expect("report is JSON");
    assert_eq!(report["row_sets"], serde_json::Value::Bool(false));
    assert_eq!(report["complete"], serde_json::Value::Bool(true));
    let _ = std::fs::remove_file(&out_path);
}

/// Figure 6 against a registered total: the fixture's `error` holds 4 rows,
/// so `--expect-rows error=5` fails the run, and so does a total for a token
/// no `--term` names.
#[test]
fn a_registered_total_that_differs_or_names_no_term_fails_the_run() {
    for (expect, check) in [
        (
            "error=5",
            "ci_expect_rows token=\"error\" expected=5 rows_sum=4 unequal",
        ),
        (
            "cache=3",
            "ci_expect_rows token=\"cache\" expected=3 rows_sum=none unequal: no --term names \
             the token",
        ),
    ] {
        let out_path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
            "token_census_cli_expect_{}_{}.json",
            expect.replace('=', "_"),
            std::process::id()
        ));
        let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
            .args(["--fixture", "--repeat", "1", "--row-sets", "false"])
            .args(["--term", "error", "--expect-rows", expect])
            .arg("--out")
            .arg(&out_path)
            .output()
            .expect("run token_census");
        let stdout = String::from_utf8(out.stdout).expect("utf-8 stdout");
        assert_eq!(out.status.code(), Some(1), "{expect}: {stdout}");
        let lines: Vec<&str> = stdout.lines().collect();
        assert!(lines.contains(&check), "{expect}: {stdout}");
        let exactness = lines
            .iter()
            .find(|l| l.starts_with("ci_decide exactness "))
            .unwrap_or_else(|| panic!("{stdout}"));
        assert!(
            exactness.starts_with(
                "ci_decide exactness STOP ci_count_mismatches=0 figure6=unequal \
                 expected_totals=0/1 "
            ),
            "{exactness}"
        );
        assert!(stdout.contains("\ninexact: "), "{stdout}");
        let report: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&out_path).expect("report written"))
                .expect("report is JSON");
        assert_eq!(report["ci_exact"], serde_json::Value::Bool(false));
        let _ = std::fs::remove_file(&out_path);
    }
}

/// A sketch row past 2^30 cells would overflow the u32 cell index: refused
/// before any pass, and so is one token registered twice.
#[test]
fn a_sketch_past_two_to_the_thirty_and_a_twice_registered_total_are_refused() {
    for (args, want) in [
        (
            &["--fixture", "--ci-sketch-width", "1073741825"][..],
            "--ci-sketch-width 1073741825 is above 2^30",
        ),
        (
            &[
                "--fixture",
                "--term",
                "error",
                "--expect-rows",
                "error=4",
                "--expect-rows",
                "ERROR=4",
            ][..],
            "--expect-rows names the token \"error\" twice",
        ),
        (
            &["--fixture", "--expect-rows", "error"][..],
            "is not TOKEN=N",
        ),
    ] {
        let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
            .args(args)
            .output()
            .expect("run token_census");
        let stderr = String::from_utf8(out.stderr).expect("utf-8 stderr");
        assert_ne!(out.status.code(), Some(0), "{stderr}");
        assert!(stderr.contains(want), "{want}: {stderr}");
        assert!(out.stdout.is_empty());
    }
}

/// Each single token names its count index figures, so two `--term` values
/// with one token are refused before any pass.
#[test]
fn two_terms_with_one_token_are_refused() {
    let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
        .args(["--fixture", "--term", "error", "--term", "ERROR"])
        .output()
        .expect("run token_census");
    let stderr = String::from_utf8(out.stderr).expect("utf-8 stderr");
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("--term \"ERROR\" is the same token as an earlier --term"),
        "{stderr}"
    );
    assert!(out.stdout.is_empty());
}

/// Runs the binary; its exit code, stdout and stderr.
fn census(args: &[&str]) -> (Option<i32>, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
        .args(args)
        .output()
        .expect("run token_census");
    (
        out.status.code(),
        String::from_utf8(out.stdout).expect("utf-8 stdout"),
        String::from_utf8(out.stderr).expect("utf-8 stderr"),
    )
}

/// `(shard, hour, objects, rows)` of each of a report's groups.
fn groups(report: &serde_json::Value) -> Vec<(u64, u64, u64, u64)> {
    report["groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|g| {
            (
                g["output"]["shard"].as_u64().unwrap(),
                g["output"]["ingest_hour_bucket"].as_u64().unwrap(),
                g["objects"].as_u64().unwrap(),
                g["rows"].as_u64().unwrap(),
            )
        })
        .collect()
}

/// `--output` runs exactly the named outputs, by shard then hour whatever the
/// order given: the groups, the stamp's counts, the figures and the JSON
/// report are those outputs', the stamp says so, and `--expect-rows` holds
/// their rows to the total. `error` is in 4 of the tenant's rows, 1 of them
/// in output 1/1.
#[test]
fn output_runs_the_named_outputs_only() {
    let out_path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "token_census_cli_output_{}.json",
        std::process::id()
    ));
    let path = out_path.to_str().unwrap();
    let base = [
        "--fixture",
        "--repeat",
        "1",
        "--term",
        "error",
        "--out",
        path,
    ];
    let report = || -> serde_json::Value {
        serde_json::from_str(&std::fs::read_to_string(&out_path).expect("report written"))
            .expect("report is JSON")
    };

    let run = |extra: &[&str]| census(&[&base[..], extra].concat());
    let (code, stdout, stderr) = run(&["--output", "1/1", "--expect-rows", "error=1"]);
    assert_eq!(code, Some(0), "{stdout}{stderr}");
    let one = report();
    assert_eq!(groups(&one), [(1, 1, 1, 2)]);
    let stamp = stdout.lines().next().unwrap();
    assert!(
        stamp.contains(
            " shard_count=2 shard_generations=2 shard_source=record watermark_hour=0 \
             pending_erasure=1 objects=1 objects_l0=1 objects_l1=0 live_bytes=568 \
             unit=compaction_output groups=1 largest_group_rows=2 largest_group_objects=1 "
        ),
        "{stamp}"
    );
    assert!(
        stamp.ends_with(
            " store=memory outputs_selected=1/1 counts_cover=selected_outputs_only rows=2"
        ),
        "{stamp}"
    );
    for figure in ["figure live_bytes 568", "figure rows 2"] {
        assert_eq!(
            stdout.lines().filter(|l| *l == figure).count(),
            1,
            "{stdout}"
        );
    }
    assert!(stderr.contains(" groups=1 "), "{stderr}");
    let s = &one["stamp"];
    assert_eq!(s["store"], "memory");
    assert_eq!(s["outputs_selected"], "1/1");
    assert_eq!(s["counts_cover"], "selected_outputs_only");
    assert_eq!(
        (s["objects"].as_u64(), s["rows"].as_u64()),
        (Some(1), Some(2))
    );
    assert_eq!(s["groups"].as_u64(), Some(1));

    // The tenant's total is not the selected output's.
    let (code, stdout, _) = run(&["--output", "1/1", "--expect-rows", "error=4"]);
    assert_eq!(code, Some(1), "{stdout}");
    assert!(
        stdout.contains("ci_expect_rows token=\"error\" expected=4 rows_sum=1 unequal"),
        "{stdout}"
    );

    let (code, stdout, stderr) = run(&["--output", "1/1", "--output", "0/0"]);
    assert_eq!(code, Some(0), "{stdout}{stderr}");
    assert_eq!(groups(&report()), [(0, 0, 2, 8), (1, 1, 1, 2)]);
    assert!(
        stdout.contains(" outputs_selected=0/0,1/1 counts_cover=selected_outputs_only rows=10\n"),
        "{stdout}"
    );
    let _ = std::fs::remove_file(&out_path);
}

/// An output the tenant does not serve is refused by name, beside a served
/// one too, by the census and by `--s1c`: nothing on stdout and no report.
/// One named twice, and one that is not two numbers, are refused as well.
#[test]
fn an_unserved_a_repeated_and_a_malformed_output_are_refused() {
    let out_path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "token_census_cli_output_refused_{}.json",
        std::process::id()
    ));
    let path = out_path.to_str().unwrap();
    for (extra, want_code, want) in [
        (
            &["--output", "1/1", "--output", "1/0"][..],
            1,
            "error: --output 1/0 not served by the tenant, which serves 3 outputs",
        ),
        (
            &["--s1c", "--output", "1/1", "--output", "1/0"][..],
            1,
            "error: --output 1/0 not served by the tenant, which serves 3 outputs",
        ),
        (
            &["--output", "0/9", "--output", "7/0"][..],
            1,
            "error: --output 0/9,7/0 not served by the tenant",
        ),
        (
            &["--output", "1/1", "--output", "1/1"][..],
            1,
            "error: --output names 1/1 twice; name each output once",
        ),
        (&["--output", "report.json"][..], 2, "is not SHARD/HOUR"),
    ] {
        let args = [&["--fixture", "--repeat", "1", "--out", path][..], extra].concat();
        let (code, stdout, stderr) = census(&args);
        assert_eq!(code, Some(want_code), "{extra:?}: {stderr}");
        assert!(stderr.contains(want), "{extra:?}: {stderr}");
        assert!(stdout.is_empty(), "{extra:?}: {stdout}");
        assert!(!out_path.exists(), "{extra:?}");
    }
}

/// `--store gcs` needs `--gcs-bucket`, and `--gcs-bucket` needs `--store
/// gcs`. With both, `main` builds the GCS store from the environment's
/// Application Default Credentials: a key file that is not there fails it.
#[test]
fn the_gcs_bucket_goes_with_the_gcs_store_only() {
    for (args, want) in [
        (
            &["--fixture", "--store", "gcs"][..],
            "required arguments were not provided",
        ),
        (
            &["--fixture", "--store", "s3", "--gcs-bucket", "b"][..],
            "'--gcs-bucket <GCS_BUCKET>' cannot be used with '--store s3'",
        ),
        (
            &["--fixture", "--gcs-bucket", "b"][..],
            "'--gcs-bucket <GCS_BUCKET>' cannot be used with '--store s3'",
        ),
    ] {
        let (code, stdout, stderr) = census(args);
        assert_eq!(code, Some(2), "{args:?}: {stderr}");
        assert!(stderr.contains(want), "{args:?}: {stderr}");
        assert!(stderr.contains("--gcs-bucket"), "{args:?}: {stderr}");
        assert!(stdout.is_empty(), "{args:?}: {stdout}");
    }
    let out = Command::new(env!("CARGO_BIN_EXE_token_census"))
        .args(["--store", "gcs", "--gcs-bucket", "b", "--tenant", "t"])
        .env(
            "GOOGLE_APPLICATION_CREDENTIALS",
            std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("no-such-key.json"),
        )
        .output()
        .expect("run token_census");
    let stderr = String::from_utf8(out.stderr).expect("utf-8 stderr");
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.contains("error: GCS store: ") && stderr.contains("\"b\""),
        "{stderr}"
    );
}
