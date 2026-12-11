# Run-form writer input from the L0 flush, 2026-12-11

Issue #3853. Bench-only prototype: `logs_flush_runs`
(crates/ravel-bench/benches/logs_flush_runs.rs, harness and arms in
crates/ravel-bench/benches/common/flush_runs.rs, byte checks pinned by
crates/ravel-bench/tests/logs_flush_runs.rs). No production code changed.

## Pre-registration

Registered with the task, before any code was written:

- An outside review predicted a net saving of 1.0 to 2.4 µs per line.
- The task's expectation: 0.8 to 2.0 µs per line.
- KILL: net saving of RUN-B against R below 0.8 µs per line on the cluster
  shape; a regression above 0.2 µs per line on either bypass shape; any byte
  difference between the arms' objects.

Written after a two-round smoke run (2 cluster flushes, 1 flush per bypass
shape; figures below under Smoke run) and before the full pass:

- RUN-B against R on the cluster shape, net: 2.5 to 4.0 µs per line.
- R-SORTED against R: a saving of 0.5 to 1.5 µs per line on every shape.
  The smoke run showed the run arms faster than R on both bypass shapes,
  where no run forms; R-SORTED was added to measure ordering alone.
- RUN-B against R-SORTED on the cluster shape, the saving due to run form
  alone: 1.5 to 3.0 µs per line.
- Run-form share of attribute cells about 80%, about 1,200 runs and as many
  sets per flush.
- RUN-B against R-SORTED on the bypass shapes: a cost of 0 to 0.5 µs per
  line (the classification pass).
