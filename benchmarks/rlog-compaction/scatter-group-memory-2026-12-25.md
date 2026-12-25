# Spill group memory on the synthetic bucket (issue #5419)

No measured run has been made yet. This version holds the pre-registration.

## Pre-registration

Written on 2026-12-25 before the first measured run. The bands are the task
text's. The basis below, the added flag and the loose bands were fixed after
two untimed smoke runs, whose stderr is in `run-group-memory-5419/`.

Known before this was written: the 1 GiB smoke run cut 21 groups and wrote
26,250 fragments, with a tracked peak of 1,338,357,376 bytes
(`smoke-part-480mib.err`). It ran beside a build on three cores, so its times
are not used. No 256 MiB or 512 MiB run had been made with this binary.

Bands:

- a. Groups and fragments: the fragment count at 512 MiB is 45% to 55% of the
  count at 256 MiB, and at 1 GiB 20% to 30%. If two sizes cut the same number
  of groups, the fixture cannot answer the question at that size and no
  saving is reported for it.
- b. The four per-fragment stages together (partition, push into scratch,
  scratch read back, append), in us/record, mean of two runs: at 512 MiB
  between 80% and 95% of the 256 MiB figure. Above 95% is a MISS and means
  the saving is specific to the first corpus.
- c. The same at 1 GiB: within 8% of the 512 MiB figure.
- d. Spill tracked memory peak: under the group memory times three spill
  workers in every run.
- e. Output identity: equal across all runs.
- f. The two runs of one size differ by at most 5% of the smaller one on the
  four-stage figure. If not, that size is run a third time and all three are
  reported.

Loose bands, which only catch a broken run: scratch over stored 3.0 to 6.0,
process CPU 25 to 50 us/record, wall 40 to 160 s.

### Basis of the four-stage figure

The release build does not report partition and push. The spill times both
(`partition_ns_sum` and `push_ns_sum` on its event), but
`rlog_compaction_profile` does not copy them into its document. The
2026-12-07 file read its stages from the profile build's samples. This task
may not change the binary, so each size is run twice with the release build
and twice with the profile build, and:

- Read back and append are the release run's own timers,
  `build_read_wall_us_per_record` and `build_append_wall_us_per_record`: wall
  time summed over the range workers.
- Partition and push are each stage's share of the spill stage's samples in
  the profile run of the same letter, times the release run's timed spill
  CPU, `spill_cpu_us_per_record`.
- The four-stage figure of a release run is the sum of these four. Bands b, c
  and f are judged on it.

Two other figures are reported beside it and have no band: all four stages as
sample shares times timed stage CPU, and spill CPU plus the read back and
append timers, which uses no samples but includes decode and gather.

### A flag the task text does not have

The task's flags do not run. Three range workers under a 4 GiB ceiling do not
fit the host-derived part target of 1,160,184,320 bytes: the route and the
two-level merge both refuse the bucket, and the binary exits 101
(`smoke-spec-flags-refused.err`). Every run here adds
`--l1-part-memory-target-bytes 503316480` (480 MiB). A range worker's share
must hold two part targets in three quarters of 4 GiB / 3, and 512 MiB misses
that by one byte of rounding. With 480 MiB the binary pairs three range
workers with two encode tasks each.

### Runs

Release build first, in the order 256, 512, 1024, 1024, 512, 256 MiB, then
the profile build in the same order. One run at a time, each pinned to vCPU
2, 4, 5 and 7 (four physical cores), each with a fresh scratch directory. A
run waits while the 1-minute load average is above 6.
