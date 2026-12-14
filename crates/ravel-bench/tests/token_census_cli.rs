//! The token_census binary's stdout and JSON report on its built-in fixture:
//! the stamp names the fixture's shards, fold watermark, pending erasure,
//! served objects by level and the census unit (one index per compaction
//! output, three on the fixture); every figure line appears exactly once; live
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
    assert_eq!(
        lines.iter().filter(|l| l.starts_with("figure ")).count(),
        FIGURES.len()
    );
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
