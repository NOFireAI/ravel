//! Which of a tenant's served compaction outputs a census run reads
//! (`token_census --output`, issue #5340): every one, or the ones named. A
//! named output the tenant does not serve, and one named twice, are refused.

use std::fmt;

use serde::{Serialize, Serializer};
use thiserror::Error;

use super::OutputKey;

impl fmt::Display for OutputKey {
    /// `SHARD/HOUR`, as [`parse_output`] reads it.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.shard, self.ingest_hour_bucket)
    }
}

/// Parses `SHARD/HOUR`, the hour as its `ingest_hour_bucket` number.
pub fn parse_output(s: &str) -> Result<OutputKey, String> {
    let parsed = s.split_once('/').and_then(|(shard, hour)| {
        Some(OutputKey {
            shard: shard.parse().ok()?,
            ingest_hour_bucket: hour.parse().ok()?,
        })
    });
    parsed.ok_or_else(|| {
        format!("--output {s:?} is not SHARD/HOUR, two numbers as an s1c_output line prints them")
    })
}

/// Why a selection was refused.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum OutputRefusal {
    #[error("--output names {0} twice; name each output once")]
    Duplicate(OutputKey),
    #[error(
        "--output {} not served by the tenant, which serves {served} outputs",
        join(.missing)
    )]
    NotServed {
        /// Every named output the tenant does not serve, by shard then hour.
        missing: Vec<OutputKey>,
        /// How many outputs the tenant serves.
        served: usize,
    },
}

/// The outputs a run reads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutputSelection {
    All,
    /// By shard, then hour, each once.
    Only(Vec<OutputKey>),
}

impl OutputSelection {
    /// The selection `named` makes: every output when it is empty.
    pub fn new(named: &[OutputKey]) -> Result<Self, OutputRefusal> {
        if named.is_empty() {
            return Ok(OutputSelection::All);
        }
        let mut keys = named.to_vec();
        keys.sort_unstable();
        if let Some(pair) = keys.windows(2).find(|w| w[0] == w[1]) {
            return Err(OutputRefusal::Duplicate(pair[0]));
        }
        Ok(OutputSelection::Only(keys))
    }

    /// Which outputs a stamp's object, byte, row and group figures count.
    pub fn counts_cover(&self) -> &'static str {
        match self {
            OutputSelection::All => "all_served_outputs",
            OutputSelection::Only(_) => "selected_outputs_only",
        }
    }
}

/// `all`, or the selected outputs joined by commas.
impl fmt::Display for OutputSelection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OutputSelection::All => f.write_str("all"),
            OutputSelection::Only(keys) => f.write_str(&join(keys)),
        }
    }
}

impl Serialize for OutputSelection {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

fn join(keys: &[OutputKey]) -> String {
    let keys: Vec<String> = keys.iter().map(OutputKey::to_string).collect();
    keys.join(",")
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;

    fn key(shard: u32, ingest_hour_bucket: u32) -> OutputKey {
        OutputKey {
            shard,
            ingest_hour_bucket,
        }
    }

    #[test]
    fn an_output_is_two_numbers_and_prints_as_it_parses() {
        assert_eq!(parse_output("3/494801"), Ok(key(3, 494_801)));
        assert_eq!(key(3, 494_801).to_string(), "3/494801");
        for bad in ["", "3", "3/", "/4", "3/4/5", "a/4", "-1/4", "3/4294967296"] {
            let err = parse_output(bad).expect_err(bad);
            assert!(
                err.starts_with(&format!("--output {bad:?} is not SHARD/HOUR")),
                "{err}"
            );
        }
    }

    #[test]
    fn a_selection_is_ordered_and_refuses_a_duplicate() {
        assert_eq!(OutputSelection::new(&[]), Ok(OutputSelection::All));
        assert_eq!(OutputSelection::All.to_string(), "all");
        let only = OutputSelection::new(&[key(1, 1), key(0, 9), key(0, 2)]).unwrap();
        assert_eq!(only.to_string(), "0/2,0/9,1/1");
        assert_eq!(
            serde_json::to_value(&only).unwrap(),
            serde_json::json!("0/2,0/9,1/1")
        );
        assert_eq!(
            OutputSelection::new(&[key(1, 1), key(0, 2), key(1, 1)]),
            Err(OutputRefusal::Duplicate(key(1, 1)))
        );
    }
}
