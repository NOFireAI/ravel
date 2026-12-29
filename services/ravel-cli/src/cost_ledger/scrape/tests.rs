use proptest::prelude::*;

use super::*;

fn labels(pairs: &[(&str, &str)]) -> Labels {
    pairs
        .iter()
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

fn parse(text: &str) -> Result<Scrape, ScrapeError> {
    Scrape::parse(text.as_bytes())
}

#[test]
fn a_scrape_reads_as_its_samples_and_types() {
    let scrape = parse(concat!(
        "# HELP a_total Says \\\\ and \\n, and { too.\n",
        "# TYPE a_total counter\n",
        "\n",
        "# a comment\n",
        "a_total{mode=\"all\",op=\"get\"} 12\n",
        "a_total { mode = \"all\" , op = \"put\" , } 1.5e+3 1700000000123\n",
        "bare 7\n",
        "# TYPE lat histogram\n",
        "lat_bucket{le=\"+Inf\"} 3\n",
        "lat_sum NaN\n",
        "lat_count 3\n",
        "# TYPE empty_total counter\n",
    ))
    .expect("a valid scrape");
    assert_eq!(
        scrape.samples("a_total"),
        [
            Sample {
                labels: labels(&[("mode", "all"), ("op", "get")]),
                value: "12".to_string(),
                timestamp_ms: None,
                line: 5,
            },
            Sample {
                labels: labels(&[("mode", "all"), ("op", "put")]),
                value: "1.5e+3".to_string(),
                timestamp_ms: Some(1_700_000_000_123),
                line: 6,
            },
        ]
    );
    let names: Vec<&str> = scrape.families().map(|(name, _)| name).collect();
    assert_eq!(
        names,
        ["a_total", "bare", "lat_bucket", "lat_count", "lat_sum"]
    );
    assert!(scrape.has("empty_total"), "a TYPE line alone");
    assert!(scrape.has("bare"), "a sample alone");
    assert!(!scrape.has("absent_total"));
    assert_eq!(parse("").expect("an empty scrape"), Scrape::default());
}

#[test]
fn a_label_value_may_hold_a_quote_a_comma_a_brace_and_escapes() {
    let scrape = parse("m{a=\"x\\\"y,z}{\",b=\"c:\\\\d\\ne\"} 1\n").expect("valid");
    let read = &scrape.samples("m")[0].labels;
    assert_eq!(read, &labels(&[("a", "x\"y,z}{"), ("b", "c:\\d\ne")]));
    let series = Series {
        family: "m".to_string(),
        labels: read.clone(),
    };
    assert_eq!(series.to_string(), "m{a=\"x\\\"y,z}{\",b=\"c:\\\\d\\ne\"}");
}

#[test]
fn a_line_that_is_not_the_format_is_a_typed_error() {
    let cases = [
        ("{a=\"b\"} 1", "a sample does not start with a metric name"),
        ("9a 1", "a sample does not start with a metric name"),
        (
            "m",
            "a metric name is followed by neither a blank nor labels",
        ),
        (
            "m-n 1",
            "a metric name is followed by neither a blank nor labels",
        ),
        ("m ", "a sample has no valid value"),
        ("m{} x", "a sample has no valid value"),
        (
            "m 1 2.5",
            "a timestamp is not a whole number of milliseconds",
        ),
        ("m 1 2 3", "text follows the timestamp"),
        ("m{a} 1", "a label name is not followed by an equals sign"),
        ("m{,} 1", "a label has no valid name"),
        ("m{a=b} 1", "a label value does not start with a quote"),
        ("m{a=\"b} 1", "a label value has no closing quote"),
        ("m{a=\"\\t\"} 1", "a label value has an unknown escape"),
        (
            "m{a=\"b\" c=\"d\"} 1",
            "a label value is followed by neither a comma nor a closing brace",
        ),
        (
            "m{a=\"b\"",
            "a label value is followed by neither a comma nor a closing brace",
        ),
        ("m{a=\"b\",a=\"c\"} 1", "a sample has the same label twice"),
        ("# TYPE", "a TYPE line has no metric name"),
        ("# TYPE 9 counter", "a TYPE line names no valid metric"),
        ("# TYPE m", "a TYPE line does not end in one known type"),
        (
            "# TYPE m counter x",
            "a TYPE line does not end in one known type",
        ),
    ];
    for (text, problem) in cases {
        assert_eq!(
            parse(&format!("ok 1\n{text}\n")),
            Err(ScrapeError::Syntax { line: 2, problem }),
            "{text}"
        );
    }
    assert_eq!(parse("ok 1\nok 12"), Err(ScrapeError::CutOff));
    assert_eq!(Scrape::parse(b"m \xff\n"), Err(ScrapeError::NotUtf8));
}

/// One carriage return before a line feed ends the line. Any other is text.
#[test]
fn a_line_may_end_in_a_carriage_return_and_a_line_feed() {
    let text = "# TYPE a_total counter\n\na_total{mode=\"all\"} 12\nbare 7 1700000000123\n";
    let crlf = text.replace('\n', "\r\n");
    let scrape = parse(&crlf).expect("CRLF line ends");
    assert_eq!(scrape, parse(text).expect("LF line ends"));
    assert_eq!(scrape.samples("bare")[0].count(), Ok(7));
    assert_eq!(parse("bare 7\r"), Err(ScrapeError::CutOff));
    assert_eq!(
        parse("bare 7\r\r\n"),
        Err(ScrapeError::Syntax {
            line: 1,
            problem: "a sample has no valid value"
        })
    );
}

#[test]
fn a_series_twice_is_refused_whatever_the_order_of_its_labels() {
    let error = parse("m{a=\"1\",b=\"2\"} 1\nm{a=\"1\"} 1\nm{b=\"2\",a=\"1\"} 1\n")
        .expect_err("line 3 repeats line 1");
    assert_eq!(
        error.to_string(),
        "line 3: m{a=\"1\",b=\"2\"} is already on line 1"
    );
}

#[test]
fn a_count_is_read_exactly() {
    let count = |value: &str| {
        Sample {
            labels: Labels::new(),
            value: value.to_string(),
            timestamp_ms: None,
            line: 1,
        }
        .count()
    };
    for (text, expected) in [
        ("0", 0),
        ("0.000", 0),
        ("+7", 7),
        ("007", 7),
        ("100", 100),
        ("12.0", 12),
        ("1.5e3", 1_500),
        ("1.5E+03", 1_500),
        ("250e-1", 25),
        ("1e19", 10_000_000_000_000_000_000),
        ("18446744073709551615", u64::MAX),
        // 2^53 + 1, which an f64 cannot hold.
        ("9007199254740993", 9_007_199_254_740_993),
    ] {
        assert_eq!(count(text), Ok(expected), "{text}");
    }
    for text in ["-1", "0.5", "1.5e0", "1e-1", "NaN", "+Inf", "inf", "."] {
        assert_eq!(count(text), Err(CountError::NotWhole), "{text}");
    }
    for text in ["18446744073709551616", "1.8446744073709552e+19", "1e400"] {
        assert_eq!(count(text), Err(CountError::TooLarge), "{text}");
    }
}

/// A scrape in which every series is distinct, by the `n` label.
fn series() -> impl Strategy<Value = Vec<(String, Labels, u64, Option<i64>)>> {
    let name = "[a-zA-Z_:][a-zA-Z0-9_:]{0,8}";
    let label = proptest::collection::btree_map(
        "[a-m_][a-z0-9_]{0,5}",
        ".{0,8}|[\\\\\"\n,{}= ]{0,6}",
        0..4,
    );
    let one = (name, label, any::<u64>(), any::<Option<i64>>());
    proptest::collection::vec(one, 0..12).prop_map(|mut all| {
        for (i, (_, labels, _, _)) in all.iter_mut().enumerate() {
            labels.insert("n".to_string(), i.to_string());
        }
        all
    })
}

fn write(all: &[(String, Labels, u64, Option<i64>)]) -> String {
    all.iter()
        .map(|(family, labels, value, timestamp)| {
            let series = Series {
                family: family.clone(),
                labels: labels.clone(),
            };
            let timestamp = timestamp.map_or(String::new(), |ms| format!(" {ms}"));
            format!("{series} {value}{timestamp}\n")
        })
        .collect()
}

proptest! {
    #[test]
    fn what_is_written_is_read_back(all in series()) {
        let scrape = parse(&write(&all)).expect("a written scrape is valid");
        let read: usize = scrape.families().map(|(_, samples)| samples.len()).sum();
        prop_assert_eq!(read, all.len());
        for (i, (family, labels, value, timestamp)) in all.iter().enumerate() {
            let sample = scrape.samples(family).iter().find(|s| s.line == i + 1);
            let sample = sample.expect("a sample on every line");
            prop_assert_eq!(&sample.labels, labels);
            prop_assert_eq!(sample.count(), Ok(*value));
            prop_assert_eq!(sample.timestamp_ms, *timestamp);
        }
    }

    /// `write` escapes a line feed in a label value, so each one it leaves ends
    /// a line.
    #[test]
    fn crlf_line_ends_read_as_line_feeds(all in series()) {
        let text = write(&all);
        let crlf = parse(&text.replace('\n', "\r\n")).expect("CRLF line ends");
        prop_assert_eq!(crlf, parse(&text).expect("LF line ends"));
    }

    /// A scrape cut at any byte is refused, or holds whole lines only.
    #[test]
    fn a_cut_scrape_gives_no_wrong_figure(all in series(), at in any::<prop::sample::Index>()) {
        let text = write(&all);
        let cut = &text.as_bytes()[..at.index(text.len() + 1)];
        if let Ok(scrape) = Scrape::parse(cut) {
            let lines = cut.iter().filter(|b| **b == b'\n').count();
            prop_assert!(cut.is_empty() || cut.ends_with(b"\n"));
            prop_assert_eq!(scrape, parse(&write(&all[..lines])).expect("the whole lines"));
        }
    }

    #[test]
    fn any_bytes_are_a_scrape_or_a_typed_error(bytes in proptest::collection::vec(any::<u8>(), 0..200)) {
        let _ = Scrape::parse(&bytes);
    }

    /// Text made of the characters the format gives a meaning.
    #[test]
    fn near_misses_do_not_panic(text in "([a-z#{}=\",\\\\ 0-9.e+\\-\tµ]{0,30}\n){0,5}") {
        if let Ok(scrape) = parse(&text) {
            for (_, samples) in scrape.families() {
                for sample in samples {
                    let _ = sample.count();
                }
            }
        }
    }

    /// Moving the decimal point does not change a count.
    #[test]
    fn a_count_does_not_depend_on_its_spelling(value in any::<u64>(), shift in 0usize..25) {
        let digits = format!("{value:0>width$}", width = shift + 1);
        let (whole, fraction) = digits.split_at(digits.len() - shift);
        let scrape = parse(&format!("m {whole}.{fraction}e{shift}\n")).expect("valid");
        prop_assert_eq!(scrape.samples("m")[0].count(), Ok(value));
    }
}
