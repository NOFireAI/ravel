//! The count_index_probe binary's stdout and JSON report on the token census
//! fixture, and its refusals: a scratch bucket that is the data bucket, or
//! none at all, ends the run before any store is opened.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::Command;

use ravel_bench::token_census::count_index;

#[test]
fn fixture_run_prints_each_read_and_every_figure_once() {
    let out_path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("count_index_probe_cli_{}.json", std::process::id()));
    let out = Command::new(env!("CARGO_BIN_EXE_count_index_probe"))
        .args(["--fixture", "--repeat", "2", "--ci-sketch-width", "4096"])
        .args(["--term", "ERROR", "--term", "cache", "--term", "absent"])
        .arg("--out")
        .arg(&out_path)
        .output()
        .expect("run count_index_probe");
    let stdout = String::from_utf8(out.stdout).expect("utf-8 stdout");
    let stderr = String::from_utf8(out.stderr).expect("utf-8 stderr");
    assert_eq!(out.status.code(), Some(0), "{stdout}{stderr}");
    let lines: Vec<&str> = stdout.lines().collect();
    assert!(lines[0].starts_with("stamp git="), "{stdout}");
    assert!(lines[0].contains(" rule=CI(16,4096)"), "{stdout}");
    // Three outputs, each index under the 4 KiB tail read: one GET each.
    // `error` is indexed in two of them, `cache` in one.
    for want in [
        "figure probe_outputs 3",
        "figure probe_ci_bytes 446",
        "figure probe_gets.error 3",
        "figure probe_bytes.error 446",
        "figure probe_outputs_hit.error 2",
        "figure probe_rows.error 4",
        "figure probe_gets.cache 3",
        "figure probe_outputs_hit.cache 1",
        "figure probe_rows.cache 3",
        "figure probe_outputs_hit.absent 0",
        "figure probe_rows.absent 0",
        // The invocation's first read is the cold one; every later read is
        // warm: one more of `error`, both of `cache` and of `absent`.
        "figure probe_warm_reads.error 1",
        "figure probe_warm_reads.cache 2",
        "figure probe_warm_reads.absent 2",
        "ci_band cold_read_s GO <= 0.4 STOP > 0.6",
        "ci_band q01_read gets <= 24 bytes <= 20000000",
        "probe_decide q01_read.error GO gets=3 bytes=446 (figure 9: gets <= 24, bytes <= 20000000)",
        "probe_decide q01_read.cache GO gets=3 bytes=446 (figure 9: gets <= 24, bytes <= 20000000)",
    ] {
        let hits = lines.iter().filter(|l| **l == want).count();
        assert_eq!(hits, 1, "{want}: {stdout}");
    }
    for token in ["error", "cache", "absent"] {
        for name in count_index::PROBE_TERM_FIGURES {
            let prefix = format!("figure {name}.{token} ");
            let hits = lines.iter().filter(|l| l.starts_with(&prefix)).count();
            assert_eq!(hits, 1, "{name}.{token}: {stdout}");
        }
        let reads = format!("probe_read token=\"{token}\" read=");
        assert_eq!(
            lines.iter().filter(|l| l.starts_with(&reads)).count(),
            2,
            "{stdout}"
        );
        let decide = format!("probe_decide q01_read.{token} GO ");
        assert_eq!(
            lines.iter().filter(|l| l.starts_with(&decide)).count(),
            1,
            "{stdout}"
        );
    }
    // One cold read, `error`'s first, decided on its own wall time.
    let cold: f64 = lines
        .iter()
        .find_map(|l| l.strip_prefix("figure probe_cold_read_s "))
        .unwrap_or_else(|| panic!("{stdout}"))
        .parse()
        .unwrap();
    let decide = lines
        .iter()
        .filter(|l| l.starts_with("probe_decide cold_read "))
        .collect::<Vec<_>>();
    assert_eq!(decide.len(), 1, "{stdout}");
    assert!(
        decide[0].starts_with(&format!(
            "probe_decide cold_read GO probe_cold_read_s={cold:.6} token=\"error\" "
        )),
        "{stdout}"
    );
    assert_eq!(
        lines.iter().filter(|l| l.starts_with("figure ")).count(),
        3 + 3 * count_index::PROBE_TERM_FIGURES.len(),
        "{stdout}"
    );
    // The run deletes what it wrote: three indexes and the manifest.
    let deleted = lines
        .iter()
        .find(|l| l.starts_with("deleted prefix=count-index-probe/"))
        .unwrap_or_else(|| panic!("{stdout}"));
    assert!(deleted.ends_with(" objects=4"), "{deleted}");

    let report: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&out_path).expect("report written"))
            .expect("report is JSON");
    assert_eq!(report["outputs"].as_u64(), Some(3));
    assert_eq!(report["kept"], serde_json::Value::Bool(false));
    let reads = report["terms"][0]["reads"].as_array().unwrap();
    assert_eq!(reads.len(), 2);
    assert_eq!(reads[0]["cost"]["gets"].as_u64(), Some(3));
    assert_eq!(reads[0]["cost"]["bytes"].as_u64(), Some(446));
    // The report's cold figure is the first read's wall time.
    let first_wall = reads[0]["wall_s"].as_f64().unwrap();
    let figure = |name: &str| {
        report["figures"]
            .as_array()
            .unwrap()
            .iter()
            .find(|f| f[0].as_str() == Some(name))
            .unwrap_or_else(|| panic!("{name}: {report}"))[1]
            .as_f64()
    };
    assert_eq!(figure("probe_cold_read_s"), Some(first_wall));
    assert_eq!(
        figure("probe_warm_wall_s_median.error"),
        reads[1]["wall_s"].as_f64()
    );
    assert_eq!(report["within_limits"], serde_json::Value::Bool(true));
    let _ = std::fs::remove_file(&out_path);
}

fn refused(env: &[(&str, Option<&str>)], args: &[&str]) -> (Option<i32>, String) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_count_index_probe"));
    for (k, v) in env {
        match v {
            Some(v) => cmd.env(k, v),
            None => cmd.env_remove(k),
        };
    }
    let out = cmd.args(args).output().expect("run count_index_probe");
    (
        out.status.code(),
        String::from_utf8(out.stderr).expect("utf-8 stderr"),
    )
}

#[test]
fn a_scratch_bucket_that_is_the_data_bucket_is_refused() {
    let args = ["--tenant", "t", "--term", "error"];
    let (code, stderr) = refused(
        &[
            ("RAVEL_S3_BUCKET", Some("tenant-data")),
            ("RAVEL_PROBE_BUCKET", Some("tenant-data")),
        ],
        &args,
    );
    assert_eq!(code, Some(1), "{stderr}");
    assert!(
        stderr.contains("refused: RAVEL_PROBE_BUCKET \"tenant-data\" is the data bucket"),
        "{stderr}"
    );
    let (code, stderr) = refused(
        &[
            ("RAVEL_S3_BUCKET", Some("tenant-data")),
            ("RAVEL_PROBE_BUCKET", None),
        ],
        &args,
    );
    assert_eq!(code, Some(1), "{stderr}");
    assert!(
        stderr.contains("refused: RAVEL_PROBE_BUCKET is unset or empty"),
        "{stderr}"
    );
}

#[test]
fn a_term_that_is_not_one_token_and_a_fixture_read_only_run_are_refused() {
    let (code, stderr) = refused(&[], &["--fixture", "--term", "ok ok"]);
    assert_eq!(code, Some(1), "{stderr}");
    assert!(stderr.contains("is not exactly one token"), "{stderr}");
    let (code, stderr) = refused(&[], &["--fixture", "--read-only", "--term", "ok"]);
    assert_eq!(code, Some(1), "{stderr}");
    assert!(
        stderr.contains("--fixture --read-only reads nothing"),
        "{stderr}"
    );
    let (code, stderr) = refused(
        &[],
        &[
            "--fixture",
            "--term",
            "ok",
            "--ci-sketch-width",
            "1073741825",
        ],
    );
    assert_eq!(code, Some(1), "{stderr}");
    assert!(
        stderr.contains("--ci-sketch-width 1073741825 is above 2^30"),
        "{stderr}"
    );
}
