#![allow(clippy::expect_used)]

use std::io::{self, Write};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::MakeWriter as _;

use super::{DrainOutcome, LogQueue, QUEUE_MAX_LINES};

/// Far above what any step here takes on a loaded host. It only turns a hang
/// into a failure; no assertion depends on how fast a step was.
const HANG: Duration = Duration::from_secs(60);

/// A sink that holds every write while closed and records what it was given.
/// It accepts at most 7 bytes a call, so one line takes several writes.
#[derive(Clone)]
struct GatedSink {
    gate: Arc<(Mutex<bool>, Condvar)>,
    written: Arc<Mutex<Vec<u8>>>,
}

impl GatedSink {
    fn closed() -> Self {
        Self {
            gate: Arc::new((Mutex::new(false), Condvar::new())),
            written: Arc::default(),
        }
    }

    fn open(&self) {
        *self.gate.0.lock().expect("gate") = true;
        self.gate.1.notify_all();
    }

    fn text(&self) -> String {
        String::from_utf8(self.written.lock().expect("written").clone()).expect("utf-8")
    }
}

impl Write for GatedSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let open = self.gate.0.lock().expect("gate");
        drop(self.gate.1.wait_while(open, |open| !*open).expect("gate"));
        let taken = bytes.len().min(7);
        self.written
            .lock()
            .expect("written")
            .extend_from_slice(&bytes[..taken]);
        Ok(taken)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn push(queue: &LogQueue, line: &str) {
    queue
        .make_writer()
        .write_all(line.as_bytes())
        .expect("queueing reports no error");
}

fn lines(range: std::ops::Range<usize>) -> String {
    range.map(|n| format!("line {n}\n")).collect()
}

/// Through the real `fmt` layer and the shipped bounds. The line on the
/// writer thread occupies a slot, so the split does not depend on whether
/// that thread has started.
#[test]
fn a_blocked_sink_does_not_stall_the_caller() {
    const PAST_THE_BOUND: usize = 37;
    let sink = GatedSink::closed();
    let queue = LogQueue::start(sink.clone()).expect("writer thread");

    let (done_tx, done_rx) = mpsc::channel();
    let emitter = queue.clone();
    std::thread::spawn(move || {
        let (dispatch, _guard, _) = crate::build(EnvFilter::new("info"), None, emitter);
        tracing::dispatcher::with_default(&dispatch, || {
            for n in 0..QUEUE_MAX_LINES + PAST_THE_BOUND {
                tracing::info!("event {n} end");
            }
        });
        let _ = done_tx.send(());
    });
    done_rx
        .recv_timeout(HANG)
        .expect("every emit must return while the sink is blocked");

    assert_eq!(sink.text(), "", "the sink took nothing while blocked");
    assert_eq!(queue.dropped_lines(), PAST_THE_BOUND as u64);

    sink.open();
    assert_eq!(queue.drain(HANG), DrainOutcome::Drained);
    let text = sink.text();
    let written: Vec<&str> = text.lines().collect();
    assert_eq!(written.len(), QUEUE_MAX_LINES);
    for (n, line) in written.iter().enumerate() {
        assert_eq!(line.matches("event ").count(), 1, "line {n}: {line:?}");
        assert!(
            line.ends_with(&format!("event {n} end")),
            "line {n} is out of order or split: {line:?}"
        );
    }
    assert_eq!(queue.dropped_lines(), PAST_THE_BOUND as u64);
}

/// The byte bound drops on its own, counts the line being written, and is
/// credited back as lines are written.
#[test]
fn the_byte_bound_drops_exactly_the_lines_that_do_not_fit() {
    let sink = GatedSink::closed();
    let queue = LogQueue::start_bounded(sink.clone(), 100, 20).expect("writer thread");
    push(&queue, "12345678\n");
    push(&queue, "abcdefgh\n");
    push(&queue, "xyz\n");
    assert_eq!(queue.dropped_lines(), 1, "18 of 20 bytes held, 4 more");
    push(&queue, "x\n");
    assert_eq!(queue.dropped_lines(), 1, "exactly 20 bytes fit");

    sink.open();
    assert_eq!(queue.drain(HANG), DrainOutcome::Drained);
    push(&queue, "a line of more than twenty bytes\n");
    assert_eq!(queue.dropped_lines(), 2, "longer than the whole bound");
    push(&queue, "nineteen bytes long\n");
    assert_eq!(queue.drain(HANG), DrainOutcome::Drained);
    assert_eq!(queue.dropped_lines(), 2);
    assert_eq!(sink.text(), "12345678\nabcdefgh\nx\nnineteen bytes long\n");
}

/// Two events whose formatters write in pieces, interleaved.
#[test]
fn an_event_written_in_pieces_is_one_line() {
    let sink = GatedSink::closed();
    sink.open();
    let queue = LogQueue::start(sink.clone()).expect("writer thread");
    let mut first = queue.make_writer();
    let mut second = queue.make_writer();
    first.write_all(b"first ").expect("write");
    second.write_all(b"second ").expect("write");
    first.write_all(b"event\n").expect("write");
    second.write_all(b"event\n").expect("write");
    drop(first);
    drop(second);
    assert_eq!(queue.drain(HANG), DrainOutcome::Drained);
    assert_eq!(sink.text(), "first event\nsecond event\n");
}

/// A sink that takes 2 ms a line, so a drain that does not wait returns while
/// lines are still queued.
#[test]
fn a_drain_on_a_healthy_sink_writes_every_queued_line() {
    struct SlowSink(GatedSink);
    impl Write for SlowSink {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.write(bytes)
        }
        fn flush(&mut self) -> io::Result<()> {
            std::thread::sleep(Duration::from_millis(2));
            Ok(())
        }
    }
    let sink = GatedSink::closed();
    let queue = LogQueue::start(SlowSink(sink.clone())).expect("writer thread");
    for n in 0..50 {
        push(&queue, &format!("line {n}\n"));
    }
    sink.open();
    assert_eq!(queue.drain(HANG), DrainOutcome::Drained);
    assert_eq!(sink.text(), lines(0..50));
    assert_eq!(queue.dropped_lines(), 0);
}

#[test]
fn a_drain_on_a_blocked_sink_gives_up_at_its_deadline_and_counts_the_rest() {
    const DEADLINE: Duration = Duration::from_millis(100);
    let sink = GatedSink::closed();
    let queue = LogQueue::start(sink.clone()).expect("writer thread");
    for n in 0..10 {
        push(&queue, &format!("line {n}\n"));
    }
    // The drain below counts the line on the writer thread as well as the
    // queued ones; wait for that split so both arms are exercised.
    let limit = Instant::now() + HANG;
    while queue.shared.lock().in_flight.is_none() {
        assert!(Instant::now() < limit, "the writer never took a line");
        std::thread::yield_now();
    }

    let (tx, rx) = mpsc::channel();
    let drainer = queue.clone();
    std::thread::spawn(move || {
        let start = Instant::now();
        let outcome = drainer.drain(DEADLINE);
        let _ = tx.send((outcome, start.elapsed()));
    });
    let (outcome, waited) = rx.recv_timeout(HANG).expect("the drain must return");
    assert_eq!(outcome, DrainOutcome::GaveUp { lines: 10 });
    assert!(waited >= DEADLINE, "gave up early, after {waited:?}");
    assert_eq!(queue.dropped_lines(), 10);

    assert_eq!(
        queue.drain(Duration::ZERO),
        DrainOutcome::GaveUp { lines: 0 },
        "the line on the writer thread is not counted twice"
    );
    assert_eq!(queue.dropped_lines(), 10);

    push(&queue, "after\n");
    sink.open();
    assert_eq!(queue.drain(HANG), DrainOutcome::Drained);
    assert_eq!(sink.text(), "line 0\nafter\n");
    assert_eq!(queue.dropped_lines(), 10);
}

#[test]
fn a_line_the_sink_refuses_is_counted_once() {
    struct BrokenSink;
    impl Write for BrokenSink {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::ErrorKind::BrokenPipe.into())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let queue = LogQueue::start(BrokenSink).expect("writer thread");
    for n in 0..3 {
        push(&queue, &format!("line {n}\n"));
    }
    assert_eq!(queue.drain(HANG), DrainOutcome::Drained);
    assert_eq!(queue.dropped_lines(), 3);
}
