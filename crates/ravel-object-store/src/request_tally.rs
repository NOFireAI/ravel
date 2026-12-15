//! A per-call tally of the HTTP requests a store call issued (ADR-5171
//! decision 1, issue #5171).
//!
//! One call at the [`ObjectStoreBackend`](crate::ObjectStoreBackend) boundary
//! is not one request on the wire: a whole-object read the S3 adapter splits
//! is one request per chunk, `object_store` retries inside the call, and an
//! adapter may issue a request of its own for it (the HEAD of an Azure suffix
//! read). [`StoreMetrics`](crate::StoreMetrics) counts every one of those as
//! an attempt, on a handle every caller shares, so it cannot say what one
//! caller's call cost while another caller's call is in flight. A
//! [`RequestTally`] can: the caller installs it around the future of the call
//! and reads it when the call returns.
//!
//! ```
//! use ravel_object_store::memory::MemoryStore;
//! use ravel_object_store::{GetRange, ObjectStoreBackend, RequestTally};
//!
//! # async fn read(store: &MemoryStore) {
//! let tally = RequestTally::new();
//! let outcome = tally.scope(store.get("k", GetRange::Full)).await;
//! // Read it on success and on error alike. `MemoryStore` issues no HTTP
//! // request, so it leaves the tally at 0.
//! assert_eq!(tally.requests(), 0);
//! # let _ = outcome;
//! # }
//! ```
//!
//! # What fills it
//!
//! The HTTP connector the S3, GCS and Azure adapters install
//! (`s3::connector`) calls [`tally_request`] once for each request it records
//! as an attempt, at the same place and under the same condition. A backend
//! with no connector never calls it and leaves the tally at 0, whether it
//! issues no HTTP request ([`MemoryStore`](crate::memory::MemoryStore)) or
//! issues them through a client of its own (the GCS and Azure profiles of
//! [`ExternalStore`](crate::external::ExternalStore)).
//!
//! # The task rule
//!
//! The tally is a `tokio` task-local, like
//! [`InGetPhase`](crate::get_latency::InGetPhase): it reaches every request
//! issued while the wrapped future is polled, on the task that polls it,
//! through any number of decorators that await the inner call in place.
//! Install it on the task that awaits the store call. A future handed to
//! `tokio::spawn` inside the scope runs on another task and adds nothing.
//!
//! # Nesting
//!
//! A request counts toward **every** tally in scope where it is issued, the
//! innermost and each one enclosing it, once each. So a tally reads the
//! requests issued inside its own future whether or not a caller further out,
//! or a layer further in, installed one too. Two nested callers that each
//! charge what their own tally reads therefore charge the inner requests
//! twice: charge at one level. Installing a tally inside its own scope adds
//! no second count.
//!
//! The enclosing tallies are the ones in scope when the wrapped future is
//! first polled, not when [`RequestTally::scope`] is called.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

tokio::task_local! {
    /// The innermost tally installed on this task, linked to the ones
    /// enclosing it.
    static IN_SCOPE: Arc<Frame>;
}

/// One installed tally and the frame it was installed inside.
struct Frame {
    tally: RequestTally,
    enclosing: Option<Arc<Frame>>,
}

impl Frame {
    /// Whether `tally` is this frame's or an enclosing frame's.
    fn holds(&self, tally: &RequestTally) -> bool {
        let mut frame = Some(self);
        while let Some(current) = frame {
            if Arc::ptr_eq(&current.tally.count, &tally.count) {
                return true;
            }
            frame = current.enclosing.as_deref();
        }
        false
    }
}

/// A count of the HTTP requests issued while the futures it wraps ran. See
/// the [module docs](self).
///
/// The handle stays readable after a wrapped future returns, fails or is
/// dropped part-way. A clone shares the count.
#[derive(Debug, Clone, Default)]
pub struct RequestTally {
    count: Arc<AtomicU64>,
}

impl RequestTally {
    /// A tally reading 0.
    pub fn new() -> Self {
        Self::default()
    }

    /// Run `fut` with this tally installed: every [`tally_request`] made
    /// while `fut` is polled, on the task polling it, adds one. The returned
    /// future does not borrow the tally.
    ///
    /// Wrapping several futures in one tally sums them.
    pub fn scope<F: Future>(&self, fut: F) -> impl Future<Output = F::Output> + use<F> {
        let tally = self.clone();
        async move {
            let frame = match IN_SCOPE.try_with(Arc::clone).ok() {
                // Already installed on this task: a second frame would count
                // each request twice.
                Some(enclosing) if enclosing.holds(&tally) => enclosing,
                enclosing => Arc::new(Frame { tally, enclosing }),
            };
            IN_SCOPE.scope(frame, fut).await
        }
    }

    /// Requests tallied so far.
    pub fn requests(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }
}

/// Add one request to every [`RequestTally`] in scope on this task. Does
/// nothing when none is.
///
/// The adapters' HTTP connector calls this once per HTTP request it issues
/// for a store operation. It is public for a store that issues requests some
/// other way, and for a test store in another crate that simulates them:
/// call it once per request, from the future the caller awaits.
pub fn tally_request() {
    let _ = IN_SCOPE.try_with(|innermost| {
        let mut frame = Some(innermost.as_ref());
        while let Some(current) = frame {
            current.tally.count.fetch_add(1, Ordering::Relaxed);
            frame = current.enclosing.as_deref();
        }
    });
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::memory::MemoryStore;
    use crate::{GetRange, ObjectStoreBackend, PutOptions};

    #[tokio::test]
    async fn a_request_with_no_tally_in_scope_is_counted_nowhere() {
        let bystander = RequestTally::new();
        tally_request();
        assert_eq!(bystander.requests(), 0);
    }

    #[tokio::test]
    async fn a_tally_reads_the_requests_issued_inside_its_future() {
        let tally = RequestTally::new();
        assert_eq!(tally.requests(), 0);
        let output = tally
            .scope(async {
                tally_request();
                tally_request();
                tally_request();
                "done"
            })
            .await;
        assert_eq!(output, "done");
        assert_eq!(tally.requests(), 3);
        // Out of scope again: nothing more reaches it.
        tally_request();
        assert_eq!(tally.requests(), 3);
    }

    #[tokio::test]
    async fn a_request_counts_toward_the_inner_tally_and_every_enclosing_one() {
        let outer = RequestTally::new();
        let middle = RequestTally::new();
        let inner = RequestTally::new();
        outer
            .scope(async {
                tally_request();
                middle
                    .scope(async {
                        tally_request();
                        inner
                            .scope(async {
                                tally_request();
                                tally_request();
                            })
                            .await;
                    })
                    .await;
                tally_request();
            })
            .await;
        assert_eq!(inner.requests(), 2);
        assert_eq!(middle.requests(), 3);
        assert_eq!(outer.requests(), 5);
    }

    /// Two futures polled in turn on one task, each under its own tally: the
    /// scope follows the future, not the task.
    #[tokio::test]
    async fn sibling_tallies_on_one_task_each_read_their_own_requests() {
        let outer = RequestTally::new();
        let left = RequestTally::new();
        let right = RequestTally::new();
        outer
            .scope(async {
                tokio::join!(
                    left.scope(async {
                        tally_request();
                        tokio::task::yield_now().await;
                        tally_request();
                    }),
                    right.scope(async {
                        tokio::task::yield_now().await;
                        tally_request();
                        tokio::task::yield_now().await;
                        tally_request();
                        tally_request();
                    }),
                    async {
                        tokio::task::yield_now().await;
                        tally_request();
                    },
                );
            })
            .await;
        assert_eq!(left.requests(), 2);
        assert_eq!(right.requests(), 3);
        assert_eq!(outer.requests(), 6);
    }

    #[tokio::test]
    async fn a_tally_installed_inside_its_own_scope_counts_a_request_once() {
        let tally = RequestTally::new();
        let between = RequestTally::new();
        tally
            .scope(tally.scope(async {
                tally_request();
                between.scope(tally.scope(async { tally_request() })).await;
            }))
            .await;
        assert_eq!(tally.requests(), 2);
        assert_eq!(between.requests(), 1);
    }

    #[tokio::test]
    async fn one_tally_around_several_futures_sums_them() {
        let tally = RequestTally::new();
        tally.scope(async { tally_request() }).await;
        tally
            .scope(async {
                tally_request();
                tally_request();
            })
            .await;
        assert_eq!(tally.requests(), 3);
        assert_eq!(tally.clone().requests(), 3, "a clone shares the count");
    }

    /// The enclosing tallies are read where the future is polled: this one is
    /// built outside `outer` and awaited inside it.
    #[tokio::test]
    async fn the_enclosing_tallies_are_the_ones_in_scope_at_the_first_poll() {
        let outer = RequestTally::new();
        let inner = RequestTally::new();
        let built_outside = inner.scope(async { tally_request() });
        outer.scope(built_outside).await;
        assert_eq!(inner.requests(), 1);
        assert_eq!(outer.requests(), 1);
    }

    /// The other direction: a future first polled under `first` and finished
    /// under `second` keeps crediting `first`, including for the request it
    /// issues while `second` is installed around the code polling it.
    #[tokio::test]
    async fn a_future_finished_under_another_tally_credits_the_one_at_its_first_poll() {
        let first = RequestTally::new();
        let second = RequestTally::new();
        let inner = RequestTally::new();
        let mut call = Box::pin(inner.scope(async {
            tally_request();
            tokio::task::yield_now().await;
            tally_request();
        }));
        first
            .scope(async {
                assert!(futures::poll!(call.as_mut()).is_pending());
            })
            .await;
        assert_eq!(first.requests(), 1);
        second.scope(call).await;
        assert_eq!(inner.requests(), 2);
        assert_eq!(first.requests(), 2);
        assert_eq!(second.requests(), 0);
    }

    #[tokio::test]
    async fn a_dropped_future_leaves_its_requests_readable() {
        let tally = RequestTally::new();
        let mut call = Box::pin(tally.scope(async {
            tally_request();
            tally_request();
            std::future::pending::<()>().await;
        }));
        assert!(futures::poll!(call.as_mut()).is_pending());
        drop(call);
        assert_eq!(tally.requests(), 2);
    }

    /// The task rule: a future spawned inside the scope runs on another task,
    /// where the tally is not installed.
    #[tokio::test]
    async fn a_request_issued_on_a_spawned_task_is_not_tallied() {
        let tally = RequestTally::new();
        tally
            .scope(async {
                tokio::spawn(async { tally_request() })
                    .await
                    .expect("the spawned task finishes");
            })
            .await;
        assert_eq!(tally.requests(), 0);
    }

    #[tokio::test]
    async fn memory_store_leaves_the_tally_at_zero() {
        let store = MemoryStore::new();
        let tally = RequestTally::new();
        tally
            .scope(async {
                store
                    .put(
                        "k",
                        Bytes::from_static(b"0123456789"),
                        PutOptions::default(),
                    )
                    .await
                    .expect("put");
                let (_, pin) = store.pin_of("k").await.expect("pin_of");
                store.get("k", GetRange::Full).await.expect("get");
                store
                    .get_pinned("k", GetRange::Range(2, 5), &pin)
                    .await
                    .expect("get_pinned");
                store
                    .get_with_pin("k", GetRange::Suffix(3))
                    .await
                    .expect("get_with_pin");
                store.head("k").await.expect("head");
                store.list("", None).await.expect("list");
            })
            .await;
        assert_eq!(tally.requests(), 0);
    }
}
