//! Parser of the Prometheus text exposition format, as `GET /metrics` of
//! `ravel-server` writes it and as Prometheus federates it.
//!
//! It accepts or refuses a whole scrape: a line it cannot read, a series that
//! repeats and a last line that was cut off are each a [`ScrapeError`]. A line
//! may end in a carriage return and a line feed. A value
//! keeps its text, because a counter near `u64::MAX` has no exact `f64`;
//! [`Sample::count`] reads it as an integer.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

pub type Labels = BTreeMap<String, String>;

/// One sample line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sample {
    pub labels: Labels,
    /// The value as the scrape spells it.
    pub value: String,
    /// Milliseconds since the epoch, where the line ends in one.
    pub timestamp_ms: Option<i64>,
    pub line: usize,
}

/// A series by name and labels, spelled as a scrape spells it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Series {
    pub family: String,
    pub labels: Labels,
}

impl fmt::Display for Series {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.family)?;
        if self.labels.is_empty() {
            return Ok(());
        }
        let pairs: Vec<String> = self
            .labels
            .iter()
            .map(|(name, value)| format!("{name}=\"{}\"", escape(value)))
            .collect();
        write!(f, "{{{}}}", pairs.join(","))
    }
}

fn escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Why a scrape was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ScrapeError {
    #[error("the scrape is not UTF-8 text")]
    NotUtf8,
    #[error("the last line has no line feed, so the scrape may be cut off")]
    CutOff,
    #[error("line {line}: {problem}")]
    Syntax { line: usize, problem: &'static str },
    #[error("line {line}: {series} is already on line {first_line}")]
    Repeated {
        line: usize,
        first_line: usize,
        series: Series,
    },
}

/// Why a sample value is not a count.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CountError {
    #[error("not a whole number of zero or more")]
    NotWhole,
    #[error("larger than 2^64 - 1")]
    TooLarge,
}

impl Sample {
    /// The value as a count, exactly. An exponent is applied to the digits, so
    /// `1.5e3` is 1500 and `1.5e0` is refused.
    pub fn count(&self) -> Result<u64, CountError> {
        let text = self.value.strip_prefix('+').unwrap_or(&self.value);
        let (mantissa, exponent) = match text.split_once(['e', 'E']) {
            Some((mantissa, exponent)) => (
                mantissa,
                exponent.parse::<i32>().map_err(|_| CountError::NotWhole)?,
            ),
            None => (text, 0),
        };
        let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let digits = format!("{whole}{fraction}");
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err(CountError::NotWhole);
        }
        let significant = digits.trim_start_matches('0').trim_end_matches('0');
        if significant.is_empty() {
            return Ok(0);
        }
        let trailing = digits.len() - digits.trim_end_matches('0').len();
        // The power of ten of the last significant digit.
        let power = i64::from(exponent) - fraction.len() as i64 + trailing as i64;
        let power = u32::try_from(power).map_err(|_| CountError::NotWhole)?;
        let significant: u64 = significant.parse().map_err(|_| CountError::TooLarge)?;
        10u64
            .checked_pow(power)
            .and_then(|scale| significant.checked_mul(scale))
            .ok_or(CountError::TooLarge)
    }
}

/// A parsed scrape: its samples by metric name, and the names that have a
/// `TYPE` line.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Scrape {
    samples: BTreeMap<String, Vec<Sample>>,
    typed: BTreeSet<String>,
}

impl Scrape {
    pub fn parse(bytes: &[u8]) -> Result<Scrape, ScrapeError> {
        let text = std::str::from_utf8(bytes).map_err(|_| ScrapeError::NotUtf8)?;
        if !text.is_empty() && !text.ends_with('\n') {
            return Err(ScrapeError::CutOff);
        }
        let mut scrape = Scrape::default();
        let mut seen: BTreeMap<(String, Labels), usize> = BTreeMap::new();
        for (index, text) in text.split_terminator('\n').enumerate() {
            let line = index + 1;
            // A file saved or copied through Windows tools ends its lines so.
            let text = text.strip_suffix('\r').unwrap_or(text);
            let mut cursor = Cursor { rest: text };
            cursor.skip_blanks();
            if cursor.rest.is_empty() {
                continue;
            }
            let syntax = |problem| ScrapeError::Syntax { line, problem };
            if let Some(comment) = cursor.rest.strip_prefix('#') {
                if let Some(name) = typed_name(comment).map_err(syntax)? {
                    scrape.typed.insert(name.to_string());
                }
                continue;
            }
            let (family, sample) = cursor.sample(line).map_err(syntax)?;
            let key = (family, sample.labels.clone());
            if let Some(&first_line) = seen.get(&key) {
                let (family, labels) = key;
                return Err(ScrapeError::Repeated {
                    line,
                    first_line,
                    series: Series { family, labels },
                });
            }
            scrape
                .samples
                .entry(key.0.clone())
                .or_default()
                .push(sample);
            seen.insert(key, line);
        }
        Ok(scrape)
    }

    /// The samples of one metric name, in the order of the scrape.
    pub fn samples(&self, family: &str) -> &[Sample] {
        self.samples.get(family).map_or(&[], Vec::as_slice)
    }

    /// Every metric name with its samples. A histogram is here under its
    /// `_bucket`, `_sum` and `_count` names.
    pub fn families(&self) -> impl Iterator<Item = (&str, &[Sample])> {
        self.samples
            .iter()
            .map(|(name, samples)| (name.as_str(), samples.as_slice()))
    }

    /// Whether the scrape has a sample or a `TYPE` line of `family`. The server
    /// renders the header of a family that has no series yet.
    pub fn has(&self, family: &str) -> bool {
        self.typed.contains(family) || self.samples.contains_key(family)
    }
}

/// The name a `TYPE` comment declares; `None` for any other comment.
fn typed_name(comment: &str) -> Result<Option<&str>, &'static str> {
    let mut words = comment.split([' ', '\t']).filter(|word| !word.is_empty());
    if words.next() != Some("TYPE") {
        return Ok(None);
    }
    let name = words.next().ok_or("a TYPE line has no metric name")?;
    if !is_metric_name(name) {
        return Err("a TYPE line names no valid metric");
    }
    match (words.next(), words.next()) {
        (Some("counter" | "gauge" | "histogram" | "summary" | "untyped"), None) => Ok(Some(name)),
        _ => Err("a TYPE line does not end in one known type"),
    }
}

fn is_name_byte(byte: u8, first: bool) -> bool {
    byte.is_ascii_alphabetic() || byte == b'_' || (!first && byte.is_ascii_digit())
}

fn is_metric_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .enumerate()
            .all(|(i, b)| b == b':' || is_name_byte(b, i == 0))
}

/// What is left of one line.
struct Cursor<'a> {
    rest: &'a str,
}

impl<'a> Cursor<'a> {
    fn skip_blanks(&mut self) {
        self.rest = self.rest.trim_start_matches([' ', '\t']);
    }

    fn eat(&mut self, expected: char) -> bool {
        match self.rest.strip_prefix(expected) {
            Some(rest) => {
                self.rest = rest;
                true
            }
            None => false,
        }
    }

    /// Everything up to the first byte `keep` refuses.
    fn take_while(&mut self, keep: impl Fn(usize, u8) -> bool) -> &'a str {
        // `keep` accepts ASCII only, so the end is a character boundary.
        let end = self
            .rest
            .bytes()
            .enumerate()
            .position(|(i, b)| !(b.is_ascii() && keep(i, b)))
            .unwrap_or(self.rest.len());
        let (taken, rest) = self.rest.split_at(end);
        self.rest = rest;
        taken
    }

    fn word(&mut self) -> &'a str {
        self.skip_blanks();
        let end = self.rest.find([' ', '\t']).unwrap_or(self.rest.len());
        let (word, rest) = self.rest.split_at(end);
        self.rest = rest;
        word
    }

    fn sample(&mut self, line: usize) -> Result<(String, Sample), &'static str> {
        let name = self.take_while(|i, b| b == b':' || is_name_byte(b, i == 0));
        if name.is_empty() {
            return Err("a sample does not start with a metric name");
        }
        let after_name = self.rest;
        self.skip_blanks();
        let labels = if self.eat('{') {
            self.labels()?
        } else if self.rest.len() == after_name.len() {
            return Err("a metric name is followed by neither a blank nor labels");
        } else {
            Labels::new()
        };
        let value = self.word();
        if value.parse::<f64>().is_err() {
            return Err("a sample has no valid value");
        }
        let timestamp_ms = match self.word() {
            "" => None,
            text => Some(
                text.parse()
                    .map_err(|_| "a timestamp is not a whole number of milliseconds")?,
            ),
        };
        self.skip_blanks();
        if !self.rest.is_empty() {
            return Err("text follows the timestamp");
        }
        Ok((
            name.to_string(),
            Sample {
                labels,
                value: value.to_string(),
                timestamp_ms,
                line,
            },
        ))
    }

    /// The pairs after an opening brace, and the closing one.
    fn labels(&mut self) -> Result<Labels, &'static str> {
        let mut labels = Labels::new();
        loop {
            self.skip_blanks();
            if self.eat('}') {
                return Ok(labels);
            }
            let name = self.take_while(|i, b| is_name_byte(b, i == 0));
            if name.is_empty() {
                return Err("a label has no valid name");
            }
            self.skip_blanks();
            if !self.eat('=') {
                return Err("a label name is not followed by an equals sign");
            }
            self.skip_blanks();
            let value = self.quoted()?;
            if labels.insert(name.to_string(), value).is_some() {
                return Err("a sample has the same label twice");
            }
            self.skip_blanks();
            if !self.eat(',') && !self.rest.starts_with('}') {
                return Err("a label value is followed by neither a comma nor a closing brace");
            }
        }
    }

    fn quoted(&mut self) -> Result<String, &'static str> {
        if !self.eat('"') {
            return Err("a label value does not start with a quote");
        }
        let mut value = String::new();
        let mut chars = self.rest.char_indices();
        while let Some((at, c)) = chars.next() {
            match c {
                '"' => {
                    self.rest = &self.rest[at + 1..];
                    return Ok(value);
                }
                '\\' => value.push(match chars.next() {
                    Some((_, '\\')) => '\\',
                    Some((_, '"')) => '"',
                    Some((_, 'n')) => '\n',
                    _ => return Err("a label value has an unknown escape"),
                }),
                _ => value.push(c),
            }
        }
        Err("a label value has no closing quote")
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests;
