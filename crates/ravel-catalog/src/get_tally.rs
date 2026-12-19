//! The per-query charge for the HTTP requests a store GET issued beyond its
//! first (ADR-5171 decision 2).

use std::future::Future;

use ravel_object_store::RequestTally;
use ravel_types::accounting::QueryAccounting;

/// Await one store GET under a [`RequestTally`] of its own and, when the call
/// returns, on success or on error, add what the tally read less one
/// (saturating at zero) to `accounting`'s extra GET requests.
///
/// `get` is the future of exactly one store call, awaited here on the
/// caller's task. The site that calls this still records the logical request
/// and its bytes itself; pass the handle that takes them.
///
/// A request counts toward every tally in scope, so a call made through this
/// function must not run inside another call made through it on the same
/// task: both would charge the inner requests. A `get` dropped before it
/// returns charges nothing.
pub async fn tallied_get<F: Future>(accounting: &QueryAccounting, get: F) -> F::Output {
    let tally = RequestTally::new();
    let outcome = tally.scope(get).await;
    accounting.add_s3_get_extra_requests(tally.requests().saturating_sub(1));
    outcome
}

#[cfg(test)]
mod tests {
    use ravel_object_store::tally_request;

    use super::*;

    /// A stand-in for a store call that issues `requests` HTTP requests.
    async fn call(requests: u64) -> u64 {
        for _ in 0..requests {
            tally_request();
            tokio::task::yield_now().await;
        }
        requests
    }

    #[tokio::test]
    async fn a_call_charges_its_requests_less_one_and_never_below_zero() {
        for (requests, extra) in [(0, 0), (1, 0), (2, 1), (5, 4)] {
            let accounting = QueryAccounting::new();
            assert_eq!(tallied_get(&accounting, call(requests)).await, requests);
            assert_eq!(
                accounting.snapshot().s3_get_extra_requests(),
                extra,
                "a call that issued {requests} requests"
            );
        }
    }

    #[tokio::test]
    async fn each_call_is_tallied_on_its_own() {
        let accounting = QueryAccounting::new();
        tallied_get(&accounting, call(3)).await;
        tallied_get(&accounting, call(1)).await;
        tallied_get(&accounting, call(4)).await;
        // (3 - 1) + (1 - 1) + (4 - 1). One tally over the three calls would
        // read 3, then 4, then 8, and charge 2 + 3 + 7.
        assert_eq!(accounting.snapshot().s3_get_extra_requests(), 5);
    }

    #[tokio::test]
    async fn a_call_dropped_before_it_returns_charges_nothing() {
        let accounting = QueryAccounting::new();
        let mut pending = Box::pin(tallied_get(&accounting, async {
            tally_request();
            tally_request();
            tally_request();
            std::future::pending::<()>().await;
        }));
        assert!(futures::poll!(pending.as_mut()).is_pending());
        drop(pending);
        assert_eq!(accounting.snapshot().s3_get_extra_requests(), 0);
    }
}
