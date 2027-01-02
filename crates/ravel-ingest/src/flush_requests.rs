//! HTTP requests of a flush's two store calls, by the call that sent them
//! (ADR-5567 decision 4, task 1b).
//!
//! A count of requests, not of calls: `object_store` retries inside one call,
//! and the commit call reads the stored record back when its PUT finds the key
//! taken. Each shard file installs one [`RequestTally`] for each attempt of its
//! retry loop, around the store call alone, and adds what the tally read here
//! once the race of that call against the flush deadline has ended, whichever
//! side won.
//!
//! [`RequestTally`]: ravel_object_store::RequestTally

use std::sync::atomic::{AtomicU64, Ordering};

/// Which of a flush's two store calls sent a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushPut {
    /// The PUT of the data object.
    Data,
    /// The publish of the commit record: its PUT, and the read of the stored
    /// record when that PUT finds the key taken.
    Commit,
}

impl FlushPut {
    /// Both, in render order.
    pub const ALL: [FlushPut; 2] = [FlushPut::Data, FlushPut::Commit];

    /// The `put` label value.
    pub fn as_str(self) -> &'static str {
        match self {
            FlushPut::Data => "data",
            FlushPut::Commit => "commit",
        }
    }
}

/// One pipeline's flush request counts.
#[derive(Debug, Default)]
pub(crate) struct FlushStoreRequestCounters {
    data: AtomicU64,
    commit: AtomicU64,
}

impl FlushStoreRequestCounters {
    /// One attempt of `put` ended after sending `requests` HTTP requests.
    pub(crate) fn record(&self, put: FlushPut, requests: u64) {
        let count = match put {
            FlushPut::Data => &self.data,
            FlushPut::Commit => &self.commit,
        };
        count.fetch_add(requests, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self) -> FlushStoreRequestsSnapshot {
        FlushStoreRequestsSnapshot {
            data: self.data.load(Ordering::Relaxed),
            commit: self.commit.load(Ordering::Relaxed),
        }
    }
}

/// Point-in-time copy of one pipeline's flush request counts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FlushStoreRequestsSnapshot {
    /// Requests sent by the data object PUT calls.
    pub data: u64,
    /// Requests sent by the commit record calls, read-backs included.
    pub commit: u64,
}

impl FlushStoreRequestsSnapshot {
    /// The count for `put`.
    pub fn of(&self, put: FlushPut) -> u64 {
        match put {
            FlushPut::Data => self.data,
            FlushPut::Commit => self.commit,
        }
    }
}
