//! Token bloom staging over the cluster request shape (issue #4980).
#![allow(clippy::expect_used, clippy::unwrap_used)]

use ravel_logseg::ColumnarLogBatch;
use ravel_logseg::bloom::StagingCounts;
use ravel_logseg::writer::bloom_probe::take_staging_counts;

#[path = "support/cluster_fixture.rs"]
mod support;
use support::{RECORDS, cluster_records, write_columnar, write_rows};

fn print(name: &str, c: StagingCounts) {
    let n = RECORDS as f64;
    eprintln!(
        "{name}: {c:?} | per record: texts {:.4} skipped {:.4} tokenized {:.4} keys {:.4} \
         keys_cached {:.4} probes {:.4} staged {:.4}",
        c.texts as f64 / n,
        c.texts_skipped as f64 / n,
        (c.texts - c.texts_skipped) as f64 / n,
        c.keys as f64 / n,
        c.keys_cached as f64 / n,
        c.probes as f64 / n,
        c.staged as f64 / n,
    );
}

#[test]
fn cluster_staging_counts() {
    let records = cluster_records(RECORDS);
    let batch = ColumnarLogBatch::from_records(&records);
    assert!(batch.dyn_col_dicts.is_empty());
    take_staging_counts();
    let row = write_rows(records);
    let row_counts = take_staging_counts();
    let col = write_columnar(batch);
    let col_counts = take_staging_counts();
    print("row", row_counts);
    print("columnar", col_counts);
    assert_eq!(col, row);
}
