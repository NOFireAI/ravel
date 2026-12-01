//! The part PUT retry's stop hook (issue #3829), driven on one part against a
//! `FaultStore` over a `MemoryStore`.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::atomic::{AtomicU32, Ordering};

use bytes::Bytes;
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend};
use ravel_proto::commit::v1::CompactionPart;

use super::{BuiltPart, PartPut, PartPutRetry, put_part_with_ledger};
use crate::error::MaintainError;
use crate::request_ledger::RequestLedger;

const KEY: &str = "t/x/m/l1/0000/495000/0123456789abcdef.0000.fedcba9876543210.rseg";

fn part() -> BuiltPart {
    BuiltPart {
        key: KEY.to_string(),
        bytes: Some(Bytes::from_static(b"part bytes")),
        part: CompactionPart::default(),
        put_already_existed: false,
    }
}

/// A store whose first PUT of the part answers `Transient`.
fn transient_once() -> FaultStore<MemoryStore> {
    FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::Transient("connection reset".into()))
                .with_occurrence(Occurrence::Nth(1)),
        ),
    )
}

/// A stop hook that is set once the first attempt has failed ends the PUT
/// before attempt 2 with the hook's error: exactly one PUT is issued, no
/// retry is counted, and nothing is stored. The hook is consulted after the
/// wait, never before the first attempt.
///
/// Shown failing: with the `retry.stop` check removed from
/// `put_part_with_ledger`'s loop, the second attempt runs and the call
/// returns `Ok(Created)`, so the `expect_err` panics.
#[tokio::test(start_paused = true)]
async fn a_stop_hook_set_before_attempt_two_ends_the_put_after_one_attempt() {
    let store = transient_once();
    let ledger = RequestLedger::new();
    let consulted = AtomicU32::new(0);
    let stop = || {
        consulted.fetch_add(1, Ordering::SeqCst);
        Some(MaintainError::Invariant("stopped by a sibling".into()))
    };
    let retry = PartPutRetry::default().with_stop(&stop);

    let err = put_part_with_ledger(&store, &part(), Some(&ledger), None, retry)
        .await
        .expect_err("the stop hook ends the PUT");

    assert!(
        matches!(&err, MaintainError::Invariant(m) if m == "stopped by a sibling"),
        "{err:?}"
    );
    assert_eq!(store.fault_count(Op::Put, FaultKind::Transient), 1);
    assert_eq!(consulted.load(Ordering::SeqCst), 1, "consulted once");
    let report = ledger.report();
    assert_eq!(report.part_put.requests, 1, "exactly one PUT");
    assert_eq!(report.part_put_retries, 0, "no retry attempt started");
    assert!(
        store.get(KEY, GetRange::Full).await.is_err(),
        "nothing was stored"
    );
}

/// The same fault with a hook that never fires: the retry runs, lands the
/// part, and counts one retry, so the test above is not passing because the
/// fault makes a second attempt impossible.
#[tokio::test(start_paused = true)]
async fn an_unset_stop_hook_lets_the_retry_land() {
    let store = transient_once();
    let ledger = RequestLedger::new();
    let stop = || None;
    let retry = PartPutRetry::default().with_stop(&stop);

    let put = put_part_with_ledger(&store, &part(), Some(&ledger), None, retry)
        .await
        .expect("the retry lands");

    assert_eq!(put, PartPut::Created);
    assert_eq!(store.fault_count(Op::Put, FaultKind::Transient), 1);
    let report = ledger.report();
    assert_eq!(report.part_put.requests, 2);
    assert_eq!(report.part_put_retries, 1);
}
