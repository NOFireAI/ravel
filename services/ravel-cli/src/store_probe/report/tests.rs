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
    /// The same of the control. The excess is the line above less this one.
    control_together: usize,
}

const MIX: Mix = Mix {
    pairs: 100,
    slow: 0,
    both: 0,
    before: 100,
    together: 0,
    control_together: 0,
};

fn pairs(mix: Mix) -> Vec<Pair> {
    (0..mix.pairs)
        .map(|n| {
            let sent = 10 * S + 100 * S * n as u64;
            // One nanosecond over the limit, and the limit itself.
            let second_ended = sent + S + u64::from(n < mix.slow);
            let control_took = S + u64::from(n < mix.both);
            let first_ended = match (n < mix.before, n >= mix.pairs - mix.together) {
                (true, true) => second_ended + 300_000_000,
                (true, false) => second_ended + 300_000_001,
                (false, true) => second_ended - 300_000_000,
                (false, false) => second_ended - 300_000_001,
            };
            let control_ended = match n >= mix.pairs - mix.control_together {
                true => first_ended - 300_000_000,
                false => first_ended - 300_000_001,
            };
            Pair {
                name: format!("p{n}"),
                control_name: format!("p{n}.control"),
                first: attempt(sent - S, first_ended, 200),
                second: attempt(sent, second_ended, 412),
                control: attempt(control_ended - control_took, control_ended, 200),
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
        not_overlapping: Vec::new(),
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
        // The excess alone leaves 100 pairs open, however high it is.
        (
            Mix {
                together: 10,
                before: 89,
                ..MIX
            },
            &[OPEN],
            no,
        ),
        (
            Mix {
                slow: 6,
                together: 10,
                ..MIX
            },
            &[OPEN],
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
            &[],
            no,
        ),
        (
            Mix {
                together: 30,
                ..m300
            },
            &[HELD],
            yes,
        ),
        // The first 100 decide, so the excess of the other 200 is not read.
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

/// `first`, and 200 pairs of `rest` sent after them.
fn and_then_200(mut first: Vec<Pair>, rest: Mix) -> Vec<Pair> {
    let rest = pairs(Mix {
        pairs: 200,
        before: 200,
        ..rest
    });
    for mut pair in rest {
        for a in [&mut pair.first, &mut pair.second, &mut pair.control] {
            a.sent_ns += 100_000 * S;
            a.ended_ns += 100_000 * S;
        }
        first.push(pair);
    }
    first
}

/// The excess over 100 pairs whose second requests are fast and answered: up
/// to 5 decides, and more sends the run on, whatever it is.
#[test]
fn an_excess_over_5_of_100_pairs_is_not_decided() {
    for (together, control_together, want, code) in [
        (5, 0, "like-another-key", EXIT_DECIDED),
        (6, 0, "not-decided", EXIT_UNDECIDED),
        (9, 0, "not-decided", EXIT_UNDECIDED),
        (10, 0, "not-decided", EXIT_UNDECIDED),
        (40, 0, "not-decided", EXIT_UNDECIDED),
        // Above the chance level, and not above nothing.
        (45, 40, "like-another-key", EXIT_DECIDED),
        (46, 40, "not-decided", EXIT_UNDECIDED),
        (0, 20, "like-another-key", EXIT_DECIDED),
    ] {
        let case = format!("{together} less {control_together}");
        let pairs = pairs(Mix {
            together,
            control_together,
            ..MIX
        });
        assert_eq!(needs_more(&pairs), want == "not-decided", "{case}");
        let report = Report::new("gs://b", &settings(), record(pairs));
        let excess = together as i64 - control_together as i64;
        let counts = &report.first_100;
        assert_eq!(counts.excess_ended_within_300ms_of_first, excess);
        assert_eq!(counts.second_answered_before_first, 100);
        assert_eq!(rows(&report), [want], "{case}");
        assert_eq!(report.exit_code, code, "{case}");
    }
}

/// The excess over 300 pairs that the excess of the first 100 sent on: 15 and
/// 30 are the limits, and between them no row applies.
#[test]
fn an_excess_of_10_percent_over_300_pairs_is_held_by_the_first() {
    for (in_100, in_300, want, code) in [
        (6, 15, &["like-another-key"][..], EXIT_DECIDED),
        (15, 15, &["like-another-key"], EXIT_DECIDED),
        (6, 16, &[], EXIT_UNDECIDED),
        (20, 29, &[], EXIT_UNDECIDED),
        (6, 30, &["held-by-the-first"], EXIT_DECIDED),
        (30, 30, &["held-by-the-first"], EXIT_DECIDED),
    ] {
        let case = format!("{in_100} and then {in_300}");
        // 40 of each 100 controls end with the first by chance.
        let first = pairs(Mix {
            together: 40 + in_100,
            control_together: 40,
            ..MIX
        });
        let rest = Mix {
            together: 80 + in_300 - in_100,
            control_together: 80,
            ..MIX
        };
        let record = record(and_then_200(first, rest));
        let report = Report::new("gs://b", &settings(), record);
        let counts = report.first_300.as_ref().expect("300 pairs are read");
        let excess = counts.excess_ended_within_300ms_of_first;
        assert_eq!(excess, in_300 as i64, "{case}");
        assert_eq!(counts.control_ended_within_300ms_of_first, 120);
        assert_eq!(rows(&report), want, "{case}");
        assert_eq!(report.exit_code, code, "{case}");
    }
}

/// A second request that ends with the first no more often than the control
/// does is not held by it.
#[test]
fn ends_that_the_control_shares_are_chance() {
    let pairs = pairs(Mix {
        together: 30,
        control_together: 30,
        ..MIX
    });
    let report = Report::new("gs://b", &settings(), record(pairs));
    let counts = &report.first_100;
    assert_eq!(counts.second_ended_within_300ms_of_first, 30);
    assert_eq!(counts.control_ended_within_300ms_of_first, 30);
    assert_eq!(counts.excess_ended_within_300ms_of_first, 0);
    assert_eq!(rows(&report), ["like-another-key"]);
    assert_eq!(report.exit_code, EXIT_DECIDED);
}

/// 10 slow second requests of 100 decide with any excess.
#[test]
fn slow_second_requests_decide_100_pairs_whatever_the_excess_is() {
    for (together, control_together) in [(0, 20), (0, 0), (6, 0), (40, 0)] {
        let case = format!("{together} less {control_together}");
        let pairs = pairs(Mix {
            slow: 10,
            together,
            control_together,
            ..MIX
        });
        assert!(!needs_more(&pairs), "{case}");
        let report = Report::new("gs://b", &settings(), record(pairs));
        assert_eq!(rows(&report), ["held-by-the-first"], "{case}");
        assert_eq!(report.exit_code, EXIT_DECIDED, "{case}");
    }
}

/// The excess is printed beside its two counts, with its sign.
#[test]
fn a_negative_excess_is_reported_with_its_sign() {
    let pairs = pairs(Mix {
        together: 3,
        control_together: 23,
        ..MIX
    });
    let report = Report::new("gs://b", &settings(), record(pairs));
    let text = report.text();
    let lines = "  second ended within 0.3 s of the first       3\n\
                 \x20 control ended within 0.3 s of the first     23\n\
                 \x20 excess of the second over the control      -20\n";
    assert!(text.contains(lines), "{text}");
    let json = serde_json::to_value(&report).expect("the report is JSON");
    let counts = &json["first_100"];
    assert_eq!(counts["second_ended_within_300ms_of_first"], 3);
    assert_eq!(counts["control_ended_within_300ms_of_first"], 23);
    assert_eq!(counts["excess_ended_within_300ms_of_first"], -20);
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
        let mut first = and_then_200(
            pairs(Mix { slow: 8, ..MIX }),
            Mix {
                slow: slow - 8,
                ..MIX
            },
        );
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
        control_together: 2,
    });
    pairs[0].second.status = Some(409);
    pairs[1].second.read = Some("absent");
    pairs[2].control = attempt(pairs[2].control.sent_ns, pairs[2].control.ended_ns, 412);
    pairs[2].control.read = Some("other");
    pairs[2].second = attempt(pairs[2].second.sent_ns, pairs[2].second.ended_ns, 503);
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
            second_answered_before_first: 3,
            second_ended_within_300ms_of_first: 1,
            control_ended_within_300ms_of_first: 2,
            excess_ended_within_300ms_of_first: -1,
            answers_409: 1,
            answers_412_name_absent: 1,
            answers_412_other_bytes: 1,
            answers_412_read_failed: 1,
            pairs_with_two_2xx: 1,
            second_failed: 2,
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

/// A second request that got no usable answer is no evidence that it behaves
/// like one on another key: 90 of 100 have to be answered.
#[test]
fn only_answered_second_requests_count_as_ended_first() {
    let failed_from = |answered: usize, fail: fn(&mut Attempt)| {
        let mut pairs = pairs(MIX);
        for pair in &mut pairs[answered..] {
            pair.second.read = None;
            fail(&mut pair.second);
        }
        Report::new("gs://b", &settings(), record(pairs))
    };
    let fails: [fn(&mut Attempt); 2] = [
        |a| a.status = Some(503),
        |a| (a.status, a.failure) = (None, Some("connect")),
    ];
    for fail in fails {
        for (answered, want, code) in [
            (90, &["like-another-key"][..], EXIT_DECIDED),
            (89, &[], EXIT_UNDECIDED),
            (0, &[], EXIT_UNDECIDED),
        ] {
            let report = failed_from(answered, fail);
            assert_eq!(report.first_100.second_ended_before_first, 100);
            assert_eq!(report.first_100.second_answered_before_first, answered);
            assert_eq!(rows(&report), want, "{answered}");
            assert_eq!(report.exit_code, code, "{answered}");
            let text = report.text();
            let line = format!("second answered before the first ended    {answered:>4}\n");
            assert!(text.contains(&line), "{text}");
        }
    }
    // Each of the three statuses is an answer.
    for status in [200, 409, 412] {
        let mut pairs = pairs(MIX);
        for pair in &mut pairs {
            pair.first.status = Some(503);
            pair.second = attempt(pair.second.sent_ns, pair.second.ended_ns, status);
        }
        let counts = Counts::of(&pairs);
        assert_eq!(counts.second_answered_before_first, 100, "{status}");
    }
}

/// The store never saw the name open when the first create got no connection.
/// One that hung at the store until the timeout was open there.
#[test]
fn a_first_create_with_no_connection_makes_no_pair() {
    let pair = pairs(MIX).remove(0);
    assert!(overlapped(&pair.first, &pair.second, &pair.control));
    for (failure, want) in [("connect", false), ("timeout", true), ("dropped", true)] {
        let first = Attempt {
            status: None,
            failure: Some(failure),
            ..pair.first.clone()
        };
        let is_pair = overlapped(&first, &pair.second, &pair.control);
        assert_eq!(is_pair, want, "{failure}");
    }
}

/// A second request that hangs until the timeout is over 1 s, answered or not.
#[test]
fn second_requests_that_time_out_are_slow() {
    let mut pairs = pairs(Mix { slow: 10, ..MIX });
    for pair in &mut pairs[..10] {
        (pair.second.status, pair.second.failure) = (None, Some("timeout"));
        pair.second.read = None;
    }
    let report = Report::new("gs://b", &settings(), record(pairs));
    assert_eq!(rows(&report), ["held-by-the-first"]);
    assert_eq!(report.exit_code, EXIT_DECIDED);
}

/// A 409 on GCS is listed, and decides nothing that the shares leave open.
#[test]
fn a_409_does_not_decide_what_the_shares_leave_open() {
    let open = pairs(Mix { before: 89, ..MIX });
    let mut in_a_pair = record(open.clone());
    in_a_pair.pairs[7].second.status = Some(409);
    let mut in_no_pair = record(open.clone());
    in_no_pair.refused.push(Refused {
        name: "single".into(),
        attempt: attempt(0, S, 409),
    });
    let mut not_overlapping = record(open);
    not_overlapping.not_overlapping = pairs(Mix { pairs: 1, ..MIX });
    not_overlapping.not_overlapping[0].control.status = Some(409);
    let mut over_300 = record(pairs(Mix {
        pairs: 300,
        before: 300,
        ..MIX
    }));
    // 9 of the first 100 and 7 of the rest: 16 slow second requests.
    for pair in over_300.pairs.iter_mut().step_by(12).take(16) {
        pair.second.ended_ns += 1;
        pair.first.ended_ns += 1;
    }
    over_300.pairs[1].second.status = Some(409);
    for (case, record) in [
        ("in a pair", in_a_pair),
        ("in no pair", in_no_pair),
        ("in a pair that does not overlap", not_overlapping),
        ("over 300 pairs", over_300),
    ] {
        let report = Report::new("gs://b", &settings(), record);
        assert_eq!(rows(&report), ["conflict-on-gcs"], "{case}");
        assert_eq!(report.answers_409, 1, "{case}");
        assert_eq!(report.exit_code, EXIT_UNDECIDED, "{case}");
        let over_300 = report.first_300.map(|counts| counts.second_over_1s);
        assert_eq!(over_300, (case == "over 300 pairs").then_some(16));
    }
}

/// Both requests have to be handed over while the first is open, and a create
/// that ended with no request was not handed over at all.
#[test]
fn a_pair_overlaps_when_both_requests_were_sent_before_the_first_ended() {
    let first = attempt(0, 2 * S, 200);
    let before = attempt(2 * S - 1, 3 * S, 200);
    let at_the_end = attempt(2 * S, 3 * S, 200);
    let mut not_sent = before.clone();
    (not_sent.status, not_sent.failure) = (None, Some("not_sent"));
    for (second, control, want) in [
        (&before, &before, true),
        (&at_the_end, &before, false),
        (&before, &at_the_end, false),
        (&not_sent, &before, false),
        (&before, &not_sent, false),
    ] {
        assert_eq!(overlapped(&first, second, control), want);
    }
    assert!(attempt_text(&before).starts_with("sent "));
    assert!(attempt_text(&not_sent).starts_with("called "));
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
    let mut unread = record(pairs(MIX));
    unread.not_overlapping = pairs(Mix { pairs: 1, ..MIX });
    unread.not_overlapping[0].second.read = Some("failed");
    let report = Report::new("gs://b", &settings(), unread);
    assert_eq!(report.exit_code, EXIT_UNDECIDED, "nor was this one");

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
