//! Invariant test helpers available even when the assertion macros are disabled.

/// Whether assertions record results locally. Antithesis alone only evaluates them.
pub(crate) fn capturing() -> bool {
    let on = std::cell::Cell::new(false);
    ravel_invariant::inv_sometimes!(
        {
            on.set(ravel_invariant::test_support::capturing());
            true
        },
        "ravel-server test: evaluations are captured",
        ""
    );
    on.get()
}

/// Selects a mutant on this thread until the guard drops. Returns `None` when
/// assertions are disabled or mutant support is absent.
pub(crate) fn scoped_mutant(name: &str) -> Option<Box<dyn std::any::Any>> {
    let guard = std::cell::RefCell::new(None);
    let _ = name;
    ravel_invariant::inv_sometimes!(
        {
            #[allow(clippy::expect_used)]
            let scoped =
                ravel_invariant::test_support::scoped_mutant(name).expect("a registered mutant");
            *guard.borrow_mut() = scoped;
            true
        },
        "ravel-server test: a mutant is scoped",
        ""
    );
    guard.into_inner()
}

/// Returns `(condition, details)` for evaluations of `message` containing `needle`.
/// Check [`capturing`] before asserting on the results. An empty list can mean
/// either recording was disabled or no evaluation matched.
pub(crate) fn evaluations(message: &str, needle: &str) -> Vec<(bool, String)> {
    let found = std::cell::RefCell::new(Vec::new());
    let _ = (message, needle);
    ravel_invariant::inv_sometimes!(
        {
            *found.borrow_mut() =
                ravel_invariant::test_support::evaluations(message, needle).unwrap_or_default();
            true
        },
        "ravel-server test: evaluations are read",
        ""
    );
    found.into_inner()
}
