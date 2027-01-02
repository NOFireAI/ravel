//! The verdict, on each side of each number of the ADR's table.

use super::*;

const S: u64 = 1_000_000_000;

fn attempt(sent_ns: u64, ended_ns: u64, status: u16) -> Attempt {
    Attempt {
        sent_ns,
        ended_ns,
        status: Some(status),
        failure: None,
        read: matches!(status, 409 | 412).then_some("same"),
    }
}

/// How many pairs of each kind a run has.
#[derive(Debug, Clone, Copy)]
struct Mix {
    pairs: usize,
    /// Second requests over 1 s, from the first pair on.
    slow: usize,
    /// Of the same pairs, those whose control is over 1 s too.
    both: usize,
    /// Pairs whose second request ends before the first, from the first on.
    before: usize,
    /// Pairs whose second request ends with the first, from the last back.
    together: usize,
}

const MIX: Mix = Mix {
    pairs: 100,
    slow: 0,
    both: 0,
    before: 100,
    together: 0,
};

fn pairs(mix: Mix) -> Vec<Pair> {
    (0..mix.pairs)
        .map(|n| {
            let sent = 100 * S * n as u64;
            // One nanosecond over the limit, and the limit itself.
            let second_ended = sent + S + u64::from(n < mix.slow);
            let control_ended = sent + S + u64::from(n < mix.both);
            let first_ended = match (n < mix.before, n >= mix.pairs - mix.together) {
                (true, true) => second_ended + 300_000_000,
                (true, false) => second_ended + 300_000_001,
                (false, true) => second_ended - 300_000_000,
                (false, false) => second_ended - 300_000_001,
            };
            Pair {
                name: format!("p{n}"),
                control_name: format!("p{n}.control"),
                first: attempt(sent - sent.min(S), first_ended, 200),
                second: attempt(sent, second_ended, 412),
                control: attempt(sent, control_ended, 200),
            }
        })
        .collect()
}

fn settings() -> Settings {
    Settings {
        arm: Arm::Natural,
        prefix: "probe/r/".into(),
        run: "r".into(),
        rate: 50,
        object_bytes: 780_000,
        overlap_after_ns: S,
        pairs: 100,
        max_pairs: 300,
        max_puts: 1_000_000,
        late_after_ns: 5 * S,
        late_count: 5,
        keep_objects: false,
        request_timeout_ns: 20 * S,
        on_gcs: true,
    }
}

fn record(pairs: Vec<Pair>) -> Record {
    Record {
        pairs,
        pairs_unfinished: 0,
        refused: Vec::new(),
        breaks: Vec::new(),
        late: Vec::new(),
        upload_times: Vec::new(),
        uploads_sent: 0,
        upload_failures: BTreeMap::new(),
        failure_details: BTreeMap::new(),
        deletes_failed: 0,
        requests: Requests::default(),
        stopped: Stopped::Completed,
    }
}

fn rows(report: &Report) -> Vec<&'static str> {
    report.rows.iter().map(|r| r.row).collect()
}

#[test]
fn the_table_is_read_on_each_side_of_each_number() {
    const LIKE: &str = "like-another-key";
    const HELD: &str = "held-by-the-first";
    const OPEN: &str = "not-decided";
    const BOTH: &str = "both-slow";
    let (yes, no) = (EXIT_DECIDED, EXIT_UNDECIDED);
    let m300 = Mix {
        pairs: 300,
        before: 300,
        slow: 8,
        ..MIX
    };
    let cases: &[(Mix, &[&str], i32)] = &[
        (MIX, &[LIKE], yes),
        (Mix { slow: 5, ..MIX }, &[LIKE], yes),
        (Mix { slow: 6, ..MIX }, &[OPEN], no),
        (Mix { slow: 9, ..MIX }, &[OPEN], no),
        (Mix { slow: 10, ..MIX }, &[HELD], yes),
        (Mix { before: 90, ..MIX }, &[LIKE], yes),
        // No row: the second request is fast and does not end first.
        (Mix { before: 89, ..MIX }, &[], no),
        (Mix { together: 9, ..MIX }, &[LIKE], yes),
        // The two readings contradict each other.
        (
            Mix {
                together: 10,
                ..MIX
            },
            &[LIKE, HELD],
            no,
        ),
        (
            Mix {
                together: 10,
                before: 89,
                ..MIX
            },
            &[HELD],
            yes,
        ),
        (
            Mix {
                slow: 6,
                together: 10,
                ..MIX
            },
            &[HELD, OPEN],
            no,
        ),
        (
            Mix {
                slow: 10,
                both: 9,
                ..MIX
            },
            &[HELD],
            yes,
        ),
        (
            Mix {
                slow: 10,
                both: 10,
                ..MIX
            },
            &[HELD, BOTH],
            yes,
        ),
        // Too few pairs select none of these rows.
        (
            Mix {
                pairs: 99,
                before: 99,
                ..MIX
            },
            &[],
            no,
        ),
        (
            Mix {
                pairs: 99,
                before: 99,
                slow: 50,
                both: 50,
                ..MIX
            },
            &[],
            no,
        ),
        // 300 pairs are read only when the first 100 leave it open, as 8 do.
        (
            Mix {
                pairs: 299,
                before: 299,
                slow: 8,
                ..MIX
            },
            &[OPEN],
            no,
        ),
        (m300, &[LIKE], yes),
        (
            Mix {
                before: 270,
                ..m300
            },
            &[LIKE],
            yes,
        ),
        (
            Mix {
                before: 269,
                ..m300
            },
            &[],
            no,
        ),
        (
            Mix {
                together: 29,
                ..m300
            },
            &[LIKE],
            yes,
        ),
        (
            Mix {
                together: 30,
                ..m300
            },
            &[LIKE, HELD],
            no,
        ),
        (
            Mix {
                pairs: 300,
                before: 300,
                slow: 5,
                together: 200,
                ..MIX
            },
            &[LIKE],
            yes,
        ),
    ];
    for (mix, want, code) in cases {
        let report = Report::new("gs://b", &settings(), record(pairs(*mix)));
        assert_eq!(rows(&report), *want, "{mix:?}");
        assert_eq!(report.exit_code, *code, "{mix:?}");
        let text = report.text();
        assert_eq!(text.contains("no row applies"), want.is_empty(), "{mix:?}");
    }
}

/// The shares over 300 pairs: 15 and 30 slow second requests are the limits,
/// and between them no row applies. The slow ones are spread, so that the
/// first 100 have 8.
#[test]
fn the_same_shares_decide_over_300_pairs() {
    for (slow, want, code) in [
        (15, vec!["like-another-key"], EXIT_DECIDED),
        (16, vec![], EXIT_UNDECIDED),
        (29, vec![], EXIT_UNDECIDED),
        (30, vec!["held-by-the-first"], EXIT_DECIDED),
    ] {
        let mut first = pairs(Mix { slow: 8, ..MIX });
        let rest = pairs(Mix {
            pairs: 200,
            before: 200,
            slow: slow - 8,
            ..MIX
        });
        for mut pair in rest {
            for a in [&mut pair.first, &mut pair.second, &mut pair.control] {
                a.sent_ns += 100_000 * S;
                a.ended_ns += 100_000 * S;
            }
            first.push(pair);
        }
        // The order they ended in is not the order that counts.
        first.reverse();
        let report = Report::new("gs://b", &settings(), record(first));
        assert_eq!(report.first_100.second_over_1s, 8);
        let over_300 = report.first_300.as_ref().expect("300 pairs are read");
        assert_eq!(over_300.second_over_1s, slow);
        assert_eq!(rows(&report), want, "{slow}");
        assert_eq!(report.exit_code, code, "{slow}");
        assert_eq!(report.pairs[0].name, "p0", "listed in order of the send");
    }
}

#[test]
fn every_count_is_of_what_it_names() {
    let mut pairs = pairs(Mix {
        pairs: 6,
        slow: 3,
        both: 2,
        before: 4,
        together: 1,
    });
    pairs[0].second.status = Some(409);
    pairs[1].second.read = Some("absent");
    pairs[2].second.read = Some("other");
    pairs[3].second.read = Some("failed");
    pairs[4].second = attempt(pairs[4].second.sent_ns, pairs[4].second.ended_ns, 200);
    pairs[5].second.status = None;
    pairs[5].second.failure = Some("timeout");
    assert_eq!(
        Counts::of(&pairs),
        Counts {
            pairs: 6,
            second_over_1s: 3,
            control_over_1s: 2,
            both_over_1s: 2,
            second_ended_before_first: 4,
            second_ended_within_300ms_of_first: 1,
            control_ended_within_300ms_of_first: 1,
            answers_409: 1,
            answers_412_name_absent: 1,
            answers_412_other_bytes: 1,
            answers_412_read_failed: 1,
            pairs_with_two_2xx: 1,
            second_failed: 1,
        }
    );
}

#[test]
fn a_409_is_a_row_on_gcs_and_a_count_on_s3() {
    let mut with_409 = pairs(MIX);
    with_409[7].second.status = Some(409);
    let report = Report::new("gs://b", &settings(), record(with_409.clone()));
    assert_eq!(rows(&report), ["like-another-key", "conflict-on-gcs"]);
    assert_eq!(report.exit_code, EXIT_DECIDED);
    let s3 = Settings {
        on_gcs: false,
        ..settings()
    };
    let report = Report::new("s3://b", &s3, record(with_409));
    assert_eq!(rows(&report), ["like-another-key"]);
    assert_eq!(report.answers_409, 1);
}

/// Each of these keeps a result that would decide from deciding.
#[test]
fn a_run_with_an_open_question_does_not_decide() {
    let decided = Report::new("gs://b", &settings(), record(pairs(MIX)));
    assert_eq!(decided.exit_code, EXIT_DECIDED);

    let mut unread = pairs(MIX);
    unread[99].second.read = Some("failed");
    let report = Report::new("gs://b", &settings(), record(unread));
    assert_eq!(report.exit_code, EXIT_UNDECIDED, "a 412 was not read");

    for stopped in [Stopped::Interrupted, Stopped::Short] {
        let record = Record {
            stopped,
            ..record(pairs(MIX))
        };
        let report = Report::new("gs://b", &settings(), record);
        assert_eq!(report.exit_code, EXIT_UNDECIDED, "{stopped:?}");
    }

    let asked_more = Settings {
        pairs: 101,
        ..settings()
    };
    let report = Report::new("gs://b", &asked_more, record(pairs(MIX)));
    assert_eq!(report.exit_code, EXIT_UNDECIDED, "fewer than asked for");

    let forced = Settings {
        arm: Arm::Forced,
        ..settings()
    };
    let report = Report::new("gs://b", &forced, record(pairs(MIX)));
    assert_eq!(rows(&report), [""; 0]);
    assert_eq!(report.exit_code, EXIT_UNDECIDED, "the forced arm");
}

fn late(reads: &[(u64, &'static str)], complete: bool) -> LateReport {
    let reads = reads
        .iter()
        .map(|(s, read)| LateRead {
            asked_ns: s * S,
            read,
        })
        .collect();
    Late {
        name: "n".into(),
        dropped_ns: 0,
        reads,
        complete,
    }
    .report()
}

#[test]
fn a_landing_is_placed_between_the_reads_around_it() {
    let (a, p, f) = ("absent", "same", "failed");
    for (reads, after_60s, after_65min) in [
        (&[(0, p)][..], Some(false), Some(false)),
        (&[(50, a), (60, p)], Some(false), Some(false)),
        (&[(70, p), (60, a)], Some(true), Some(false)),
        (&[(50, a), (60, f), (70, p)], None, Some(false)),
        (&[(3900, a), (3910, p)], Some(true), Some(true)),
        (&[(3890, a), (3900, f), (3910, p)], Some(true), None),
        (&[(0, a), (4200, a)], Some(false), Some(false)),
        (&[(0, a), (4200, f)], None, None),
    ] {
        let report = late(reads, true);
        assert_eq!(report.landed_after_60s, after_60s, "{reads:?}");
        assert_eq!(report.landed_after_65min, after_65min, "{reads:?}");
    }
    assert_eq!(late(&[(0, a)], false).landed_after_60s, None);
}

#[test]
fn percentiles_are_by_nearest_rank() {
    let times: Vec<u64> = (1..=1000).collect();
    assert_eq!(percentile(&times, 500), Some(500));
    assert_eq!(percentile(&times, 990), Some(990));
    assert_eq!(percentile(&times, 999), Some(999));
    assert_eq!(percentile(&[7], 500), Some(7));
    assert_eq!(percentile(&[], 500), None);
}
