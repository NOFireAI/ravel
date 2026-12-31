//! `BodyPathSet::extract` allocates nothing per text once its scratch has
//! served the set, and reading a value allocates only for a string that holds an
//! escape (issue #5760). One test per binary: a second one allocating in this
//! process would count too.

#![allow(clippy::expect_used)]

use std::alloc::System;
use std::hint::black_box;

use ravel_logseg::BodyPathType::{self, Bool, I64, Str};
use ravel_logseg::{BodyJson, BodyPathScratch, BodyPathSet};
use stats_alloc::{INSTRUMENTED_SYSTEM, Region, StatsAlloc};

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const BODY: &str =
    r#"{"\u0061":{"n":-7,"t":true,"s":"plain","e":"x\ny"},"l":[{"n":"\u0061"}],"z":null}"#;

const PATHS: &[(&[&str], BodyPathType)] = &[
    (&["a", "n"], I64),
    (&["a", "t"], Bool),
    (&["a", "s"], Str),
    (&["a", "s"], I64),
    (&["a"], Str),
    (&["l", "n"], Str),
    (&["missing"], Str),
];

const ESCAPED: &[(&[&str], BodyPathType)] = &[(&["a", "e"], Str), (&["a", "n"], I64)];

/// The fewest allocations over a few passes, since the test harness's own
/// thread may allocate during one of them, and the non-null values read.
fn allocations(
    set: &BodyPathSet,
    paths: usize,
    text: &str,
    want: BodyJson,
    scratch: &mut BodyPathScratch,
) -> (usize, usize) {
    (0..16)
        .map(|_| {
            let region = Region::new(GLOBAL);
            let got = black_box(set.extract(text, scratch));
            let values = (0..paths)
                .filter(|&i| black_box(got.value(i)).is_some())
                .count();
            let count = region.change().allocations;
            assert_eq!(got.json(), want, "{text}");
            (count, values)
        })
        .min()
        .expect("sixteen calls")
}

#[test]
fn one_pass_allocates_only_for_an_escaped_string() {
    let set = BodyPathSet::new(PATHS.iter().copied());
    let mut scratch = BodyPathScratch::default();
    set.extract("", &mut scratch);
    for (text, want, values) in [
        (BODY, BodyJson::Object, 3),
        ("not json", BodyJson::NotObject, 0),
        (&BODY[..BODY.len() - 1], BodyJson::Malformed, 0),
    ] {
        assert_eq!(
            allocations(&set, PATHS.len(), text, want, &mut scratch),
            (0, values),
            "{text}"
        );
    }

    let set = BodyPathSet::new(ESCAPED.iter().copied());
    set.extract("", &mut scratch);
    assert_eq!(
        allocations(&set, ESCAPED.len(), BODY, BodyJson::Object, &mut scratch),
        (1, 2)
    );
}
