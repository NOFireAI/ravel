//! Every bench binary that reads S3 settings from `RAVEL_S3_*` goes through
//! `ravel_bench::harness::s3_config_from_env`, the one reader that honours
//! `RAVEL_S3_AUTH=instance-role` and `RAVEL_S3_INSTANCE_METADATA_ENDPOINT`.
//! A private copy in a bin silently falls back to static auth with empty keys
//! on an instance-role host (issue #5071).

use std::path::Path;

const FORBIDDEN: [&str; 2] = ["fn s3_config_from_env", "auth: Default::default()"];

fn offenders(bin_dir: &Path) -> Vec<String> {
    let mut found = Vec::new();
    let mut entries: Vec<_> = std::fs::read_dir(bin_dir)
        .unwrap_or_else(|e| panic!("read {}: {e}", bin_dir.display()))
        .map(|entry| entry.unwrap_or_else(|e| panic!("dir entry: {e}")).path())
        .collect();
    entries.sort();
    let mut scanned = 0usize;
    for path in entries {
        if path.extension().and_then(|e| e.to_str()) != Some("rs") {
            continue;
        }
        scanned += 1;
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
        for pattern in FORBIDDEN {
            if text.contains(pattern) {
                let name = path.file_name().map(|n| n.to_string_lossy().into_owned());
                found.push(format!("{}: {pattern}", name.unwrap_or_default()));
            }
        }
    }
    assert!(scanned > 0, "no .rs files under {}", bin_dir.display());
    found
}

#[test]
fn bench_bins_share_the_s3_env_reader() {
    let bin_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/bin");
    let found = offenders(&bin_dir);
    assert!(
        found.is_empty(),
        "bench bins must build S3Config through ravel_bench::harness::s3_config_from_env, \
         not a private env reader or an inline default-auth S3Config:\n{}",
        found.join("\n")
    );
}
