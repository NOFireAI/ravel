//! `body_path_value` allocates only to return a string that holds an escape
//! (ADR-5699 decision 3). One test per binary: a second one allocating in this
//! process would count too.

#![allow(clippy::expect_used)]

use std::alloc::System;
use std::hint::black_box;

use ravel_logseg::BodyPathType::{self, Bool, I64, Str};
use ravel_logseg::{BodyPathValue, body_path_value};
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const BODY: &str =
    r#"{"\u0061":{"n":-7,"t":true,"s":"plain","e":"x\ny"},"l":[{"n":"\u0061"}],"z":null}"#;

/// The fewest allocations over a few calls: the test harness's own thread may
/// allocate during one of them.
fn allocations(text: &str, path: &[&str], ty: BodyPathType) -> usize {
    (0..16)
        .map(|_| {
            let region = Region::new(GLOBAL);
            let value: Option<BodyPathValue<'_>> = black_box(body_path_value(text, path, ty));
            let count = region.change().allocations;
            drop(value);
            count
        })
        .min()
        .expect("sixteen calls")
}

#[test]
fn only_an_escaped_string_allocates() {
    let null: &[(&str, &[&str], BodyPathType)] = &[
        (BODY, &["missing"], I64),
        (BODY, &["a", "missing"], Str),
        (BODY, &["a", "e"], I64),
        (BODY, &["l", "n"], Str),
        ("not json", &["a"], Str),
        (r#"{"a":"x\ny"} x"#, &["a"], Str),
    ];
    for &(text, path, ty) in null {
        assert_eq!(body_path_value(text, path, ty), None, "{path:?}");
        assert_eq!(allocations(text, path, ty), 0, "{path:?}");
    }
    for (path, ty) in [(["a", "n"], I64), (["a", "t"], Bool), (["a", "s"], Str)] {
        assert!(body_path_value(BODY, &path, ty).is_some(), "{path:?}");
        assert_eq!(allocations(BODY, &path, ty), 0, "{path:?}");
    }
    assert_eq!(allocations(BODY, &["a", "e"], Str), 1);
}
