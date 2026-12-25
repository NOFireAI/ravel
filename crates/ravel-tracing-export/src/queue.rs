//! The bounded line queue between the `fmt` layer and its sink (ADR-3853 F2).

use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tracing_subscriber::fmt::MakeWriter;

/// The most lines the queue holds, the one being written included. Caps the
/// queue's own bookkeeping, one 16-byte slot a line on a 64-bit target:
/// 256 KiB, allocated when the queue is started.
pub const QUEUE_MAX_LINES: usize = 16_384;

/// The most bytes of line text the queue holds, the line being written
/// included: 8 MiB. Together with [`QUEUE_MAX_LINES`] this caps what a stalled
/// sink can make the process hold at about 8.25 MiB, before the allocator's
/// rounding of each line. A single line longer than this never fits and is
/// dropped.
pub const QUEUE_MAX_BYTES: usize = 8 * 1024 * 1024;

/// The writer thread's name. Linux keeps 15 bytes of a thread name.
const WRITER_THREAD_NAME: &str = "ravel-log-sink";

/// How a [`LogQueue::drain`] ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use]
pub enum DrainOutcome {
    /// Every line queued before the call was handed to the sink.
    Drained,
    /// The timeout passed first. `lines` were still unwritten and are now
    /// counted as dropped.
    GaveUp {
        /// Lines this call counted as dropped.
        lines: u64,
    },
}

/// A handle to a bounded queue of log lines and the one thread that writes
/// them to the sink. Cloning it shares the queue.
///
/// As a [`MakeWriter`] it collects one event's bytes and queues them as one
/// line, so two events never share a line however the formatter splits its
/// writes. Queueing never waits for the sink or for room: the only thing a
/// caller can wait on is the queue's lock, which is not held across a write
/// to the sink.
#[derive(Clone)]
pub struct LogQueue {
    shared: Arc<Shared>,
}

struct Shared {
    state: Mutex<State>,
    /// Signalled when a line is queued.
    queued: Condvar,
    /// Signalled when the writer finishes a line.
    finished: Condvar,
    /// Outside `state` so a scrape reads it without the lock.
    dropped: AtomicU64,
    max_lines: usize,
    max_bytes: usize,
}

struct State {
    lines: VecDeque<Box<[u8]>>,
    /// The line the writer thread has taken and not finished.
    in_flight: Option<InFlight>,
    /// Bytes of `lines` plus the in-flight line.
    bytes: usize,
    /// Lines ever queued, and lines since written, failed or given up.
    queued_total: u64,
    finished_total: u64,
}

struct InFlight {
    /// A drain gave this line up and has already counted it.
    counted: bool,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn count_dropped(&self, lines: u64) {
        self.dropped.fetch_add(lines, Ordering::Relaxed);
    }

    fn push(&self, line: Box<[u8]>) {
        let mut state = self.lock();
        let held = state.lines.len() + usize::from(state.in_flight.is_some());
        if held >= self.max_lines || line.len() > self.max_bytes - state.bytes {
            drop(state);
            self.count_dropped(1);
            return;
        }
        state.bytes += line.len();
        state.queued_total += 1;
        state.lines.push_back(line);
        drop(state);
        self.queued.notify_one();
    }

    fn write_lines(&self, mut sink: impl Write) {
        let mut state = self.lock();
        loop {
            let Some(line) = state.lines.pop_front() else {
                state = self
                    .queued
                    .wait(state)
                    .unwrap_or_else(PoisonError::into_inner);
                continue;
            };
            state.in_flight = Some(InFlight { counted: false });
            drop(state);

            let written = sink.write_all(&line).and_then(|()| sink.flush());

            state = self.lock();
            let counted = state.in_flight.take().is_some_and(|line| line.counted);
            if written.is_err() && !counted {
                self.count_dropped(1);
            }
            state.bytes -= line.len();
            state.finished_total += 1;
            self.finished.notify_all();
        }
    }
}

impl LogQueue {
    /// Start a queue bounded by [`QUEUE_MAX_LINES`] and [`QUEUE_MAX_BYTES`]
    /// and the thread that writes it to `sink`. The thread lives as long as
    /// the process.
    pub(crate) fn start(sink: impl Write + Send + 'static) -> io::Result<Self> {
        Self::start_bounded(sink, QUEUE_MAX_LINES, QUEUE_MAX_BYTES)
    }

    pub(crate) fn start_bounded(
        sink: impl Write + Send + 'static,
        max_lines: usize,
        max_bytes: usize,
    ) -> io::Result<Self> {
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                lines: VecDeque::with_capacity(max_lines),
                in_flight: None,
                bytes: 0,
                queued_total: 0,
                finished_total: 0,
            }),
            queued: Condvar::new(),
            finished: Condvar::new(),
            dropped: AtomicU64::new(0),
            max_lines,
            max_bytes,
        });
        let writer = shared.clone();
        std::thread::Builder::new()
            .name(WRITER_THREAD_NAME.to_string())
            .spawn(move || writer.write_lines(sink))?;
        Ok(Self { shared })
    }

    /// Lines that were not written: the queue was full, the sink returned an
    /// error, or a drain gave up on them. Each is counted once.
    pub fn dropped_lines(&self) -> u64 {
        self.shared.dropped.load(Ordering::Relaxed)
    }

    /// Wait until every line queued before this call was handed to the sink,
    /// for at most `timeout`. Blocks the calling thread.
    ///
    /// On a timeout every unwritten line is discarded and counted as dropped.
    /// That includes the line the writer is on, which a sink that recovers
    /// can still write after it was counted. The queue stays usable, so a
    /// later line and a later drain behave as before.
    pub fn drain(&self, timeout: Duration) -> DrainOutcome {
        let state = self.shared.lock();
        let target = state.queued_total;
        let (mut state, _) = self
            .shared
            .finished
            .wait_timeout_while(state, timeout, |state| state.finished_total < target)
            .unwrap_or_else(PoisonError::into_inner);
        if state.finished_total >= target {
            return DrainOutcome::Drained;
        }
        let discarded = std::mem::take(&mut state.lines);
        let mut lines = discarded.len() as u64;
        state.finished_total += lines;
        state.bytes -= discarded.iter().map(|line| line.len()).sum::<usize>();
        if let Some(line) = &mut state.in_flight
            && !line.counted
        {
            line.counted = true;
            lines += 1;
        }
        drop(state);
        self.shared.count_dropped(lines);
        DrainOutcome::GaveUp { lines }
    }
}

impl<'a> MakeWriter<'a> for LogQueue {
    type Writer = QueuedLine<'a>;

    fn make_writer(&'a self) -> Self::Writer {
        QueuedLine {
            shared: &self.shared,
            line: Vec::new(),
        }
    }
}

/// One event's bytes, queued as one line when the `fmt` layer drops it.
pub struct QueuedLine<'a> {
    shared: &'a Shared,
    line: Vec<u8>,
}

impl Write for QueuedLine<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.line.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for QueuedLine<'_> {
    fn drop(&mut self) {
        if !self.line.is_empty() {
            let line = std::mem::take(&mut self.line);
            self.shared.push(line.into_boxed_slice());
        }
    }
}

#[cfg(test)]
mod tests;
