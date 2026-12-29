//! The join of a billing export to the counted attempts, per request tier and
//! per operation inside it.

use ravel_object_store::AttemptKind;
use ravel_object_store::instrument::StoreOp;
use ravel_types::cost_profile::StoreCostProfile;
use serde::Serialize;

use super::bill::{self, Band, BillInput, Decimal, Export, Tier, Window};
use super::report::{Overflow, add, billed_as};

/// A tier and the operation in it as an export names it. `None`: AWS bills no row.
type Billed = Option<(Tier, &'static str)>;

/// The operation that an export names for each pair of operation and attempt
/// kind that the store counts, and the tier it bills in.
const BILLED_OPERATIONS: [(StoreOp, AttemptKind, Billed); 11] = {
    use AttemptKind::*;
    use StoreOp::*;
    use Tier::*;
    [
        (Put, Whole, Some((One, "PutObject"))),
        (Put, MultipartCreate, Some((One, "InitiateMultipartUpload"))),
        (Put, MultipartPart, Some((One, "UploadPart"))),
        (
            Put,
            MultipartComplete,
            Some((One, "CompleteMultipartUpload")),
        ),
        (Put, MultipartAbort, None),
        (List, Whole, Some((One, "ListBucket"))),
        (ListDelimited, Whole, Some((One, "ListBucket"))),
        (Get, Whole, Some((Two, "GetObject"))),
        (Get, Range, Some((Two, "GetObject"))),
        (Head, Whole, Some((Two, "HeadObject"))),
        (Delete, Whole, None),
    ]
};

/// The row of [`BILLED_OPERATIONS`], or `None` for a pair that is not in it.
fn billed_operation(op: StoreOp, kind: AttemptKind) -> Option<Billed> {
    BILLED_OPERATIONS
        .iter()
        .find(|(of, with, _)| (*of, *with) == (op, kind))
        .map(|(_, _, billed)| *billed)
}

/// The bill's own rounding, beside [`super::report::ROUNDING`].
const ROUNDING: &str = "The costs of the bill are read as whole units of 10^-18 dollars and \
     summed exactly. Each printed cost of this section is rounded down once, from its exact value, \
     to a whole nanodollar, and a negative one to the next lower.";

const NOT_JOINED: &str = "Where a usage type has no reason of its own, the ledger has no count in \
     that unit, or of that request tier, for that window. A row that covers a day is here when the \
     day starts in the window, with the usage of the whole day.";

const OF_A_STORAGE_CLASS: &str = "The server does not know the storage class of an object, so its \
     attempts on objects of this class are counted in tier 1 or tier 2.";

const WINDOW_CHECKED: &str = "Both scrapes were taken in the window.";
const WINDOW_NOT_CHECKED: &str =
    "The window was not checked against the scrapes, because a scrape carries no time.";

const STATEMENTS: [&str; 5] = [
    "The bill is in whole hours and holds every billed request to the bucket in them, from any \
     process, so a request of another process (the CLI that qualified or listed the bucket, a \
     console, a scanner) is in billed and not in counted.",
    "Counted is attempts, so a request answered with a 5xx is in counted and not in billed, which \
     pulls the residual below zero.",
    "Requests on objects of a storage class other than STANDARD are billed under usage types of \
     their own, such as Requests-SIA-Tier1, which are listed as not joined, while the ledger \
     counts their attempts in tier 1 or tier 2, which pulls the residual below zero.",
    "Requests that the server sent before the first scrape or after the second, inside the \
     window, are in billed and not in counted.",
    "AWS can add rows for an hour after a delivery, so a residual read from a delivery inside the \
     billing month is not final.",
];

/// The `bill` object of a report with a bill.
#[derive(Debug, Serialize)]
pub struct JoinedBill {
    pub joined: bool,
    pub files: Vec<BillFile>,
    pub bucket: String,
    pub window: BillWindow,
    /// The start of the earliest Amazon S3 request row of tier 1 or 2 in the
    /// files, of any bucket or none.
    pub earliest_usage_start: String,
    /// The end of the latest such row.
    pub latest_usage_end: String,
    pub rows: BillRows,
    pub tiers: Vec<TierJoin>,
    /// Attempts of the kinds that AWS bills no row for: deletes and aborts.
    pub attempts_in_no_tier: u64,
    pub not_joined: NotJoined,
    pub rounding: &'static str,
    pub statements: [&'static str; 5],
}

#[derive(Debug, Serialize)]
pub struct BillFile {
    pub file: String,
    pub rows: u64,
}

#[derive(Debug, Serialize)]
pub struct BillWindow {
    /// Inclusive.
    pub from: String,
    /// Exclusive.
    pub to: String,
    pub checked_against_scrapes: bool,
    pub check: &'static str,
}

/// The rows of the files. The counts add up to every row.
#[derive(Debug, Serialize)]
pub struct BillRows {
    /// Amazon S3 usage of the bucket in the window.
    pub kept: u64,
    /// Rows of another product than Amazon S3, those with the bucket as their
    /// resource id included. The other counts are of Amazon S3 rows.
    pub other_products: u64,
    pub other_buckets: u64,
    pub no_bucket: u64,
    pub outside_window: u64,
    pub other_line_item_types: std::collections::BTreeMap<String, u64>,
}

/// One request tier. Requests are signed where they are a difference.
#[derive(Debug, Serialize)]
pub struct TierJoin {
    pub tier: &'static str,
    /// The operations that an attempt maps to, those with no request included.
    pub operations: Vec<OperationJoin>,
    pub billed_requests: u64,
    pub counted_attempts: u64,
    /// Billed minus counted.
    pub residual_requests: i64,
    pub named_by_bill: NamedByBill,
    pub named_by_caller: NamedByCaller,
    /// The residual minus both named figures.
    pub unexplained_requests: i64,
    pub band: BandResult,
    pub billed_nanodollars: i64,
    /// The counted attempts at the prices of the profile.
    pub priced_nanodollars: u64,
    /// Billed minus priced.
    pub difference_nanodollars: i64,
}

#[derive(Debug, Serialize)]
pub struct OperationJoin {
    pub operation: &'static str,
    pub billed_requests: u64,
    pub counted_attempts: u64,
    /// Billed minus counted.
    pub difference_requests: i64,
    pub billed_nanodollars: i64,
}

/// The billed operations that no attempt maps to.
#[derive(Debug, Serialize)]
pub struct NamedByBill {
    pub requests: u64,
    pub billed_nanodollars: i64,
    pub operations: Vec<NamedOperation>,
}

#[derive(Debug, Serialize)]
pub struct NamedOperation {
    pub operation: String,
    pub requests: u64,
    pub billed_nanodollars: i64,
}

#[derive(Debug, Serialize)]
pub struct NamedByCaller {
    pub requests: i64,
    pub contributors: Vec<NamedContributor>,
}

#[derive(Debug, Serialize)]
pub struct NamedContributor {
    pub text: String,
    pub requests: i64,
}

#[derive(Debug, Serialize)]
pub struct BandResult {
    /// Inclusive, as `to` is.
    pub from: i64,
    pub to: i64,
    pub inside: bool,
}

#[derive(Debug, Serialize)]
pub struct NotJoined {
    /// Of every row without a reason of its own.
    pub reason: &'static str,
    pub rows: Vec<NotJoinedRow>,
}

#[derive(Debug, Serialize)]
pub struct NotJoinedRow {
    pub usage_type: String,
    pub operation: String,
    /// The exact decimal, as text.
    pub amount: String,
    pub pricing_unit: String,
    pub billed_nanodollars: i64,
    /// `None`: that of [`NotJoined`].
    pub reason: Option<&'static str>,
}

/// Why the join has no figures.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum JoinError {
    #[error(
        "the scrapes count {attempts} attempts of op {op:?} and kind {kind:?}, and the ledger does \
         not know what they bill as"
    )]
    UnknownAttempts {
        op: &'static str,
        kind: &'static str,
        attempts: u64,
    },
    #[error(transparent)]
    Overflow(#[from] Overflow),
}

/// The tiers whose unexplained residual is outside its band.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{}", .0.join("; "))]
pub struct OutsideBand(Vec<String>);

impl JoinedBill {
    pub fn check_bands(&self) -> Result<(), OutsideBand> {
        let outside: Vec<String> = self
            .tiers
            .iter()
            .filter(|tier| !tier.band.inside)
            .map(|tier| {
                format!(
                    "the unexplained residual of {} is {} requests, outside its band {}..{}",
                    tier.tier, tier.unexplained_requests, tier.band.from, tier.band.to
                )
            })
            .collect();
        if outside.is_empty() {
            return Ok(());
        }
        Err(OutsideBand(outside))
    }
}

fn nanodollars(cost: Decimal) -> Result<i64, Overflow> {
    cost.nanodollars().ok_or(Overflow("a billed cost"))
}

/// A figure in requests that was made in 128 bits.
fn requests(figure: i128) -> Result<i64, Overflow> {
    i64::try_from(figure).map_err(|_| Overflow("a residual"))
}

/// Join `export` to `attempts`, the attempts of every task by operation and
/// kind. `request_hours` are those of the export.
pub fn join(
    input: &BillInput<'_>,
    export: Export,
    request_hours: Window,
    checked_against_scrapes: bool,
    attempts: &[(StoreOp, AttemptKind, u64)],
    profile: &StoreCostProfile,
) -> Result<JoinedBill, JoinError> {
    let mut attempts_in_no_tier = 0;
    for &(op, kind, n) in attempts {
        match billed_operation(op, kind) {
            Some(Some(_)) => {}
            Some(None) => add(&mut attempts_in_no_tier, n, "the attempts in no tier")?,
            None => {
                return Err(JoinError::UnknownAttempts {
                    op: op.name(),
                    kind: kind.name(),
                    attempts: n,
                });
            }
        }
    }
    let tiers = Tier::ALL
        .into_iter()
        .zip(input.bands)
        .map(|(tier, band)| join_tier(tier, band, input, &export, attempts, profile))
        .collect::<Result<_, JoinError>>()?;
    let rows = export
        .usage
        .iter()
        .map(|(key, usage)| {
            Ok(NotJoinedRow {
                usage_type: key.usage_type.clone(),
                operation: key.operation.clone(),
                amount: usage.amount.to_string(),
                pricing_unit: key.unit.clone(),
                billed_nanodollars: nanodollars(usage.cost)?,
                reason: bill::is_tier_of_a_storage_class(&key.usage_type)
                    .then_some(OF_A_STORAGE_CLASS),
            })
        })
        .collect::<Result<_, Overflow>>()?;
    Ok(JoinedBill {
        joined: true,
        files: export
            .files
            .into_iter()
            .map(|(file, rows)| BillFile { file, rows })
            .collect(),
        bucket: input.bucket.to_string(),
        window: BillWindow {
            from: bill::rfc3339(input.window.from),
            to: bill::rfc3339(input.window.to),
            checked_against_scrapes,
            check: match checked_against_scrapes {
                true => WINDOW_CHECKED,
                false => WINDOW_NOT_CHECKED,
            },
        },
        earliest_usage_start: bill::rfc3339(request_hours.from),
        latest_usage_end: bill::rfc3339(request_hours.to),
        rows: BillRows {
            kept: export.rows.kept,
            other_products: export.rows.other_products,
            other_buckets: export.rows.other_buckets,
            no_bucket: export.rows.no_bucket,
            outside_window: export.rows.outside_window,
            other_line_item_types: export.rows.other_types,
        },
        tiers,
        attempts_in_no_tier,
        not_joined: NotJoined {
            reason: NOT_JOINED,
            rows,
        },
        rounding: ROUNDING,
        statements: STATEMENTS,
    })
}

fn join_tier(
    tier: Tier,
    band: Band,
    input: &BillInput<'_>,
    export: &Export,
    attempts: &[(StoreOp, AttemptKind, u64)],
    profile: &StoreCostProfile,
) -> Result<TierJoin, JoinError> {
    let mut mapped: Vec<&'static str> = Vec::new();
    for (_, _, billed) in BILLED_OPERATIONS {
        if let Some((of, operation)) = billed
            && of == tier
            && !mapped.contains(&operation)
        {
            mapped.push(operation);
        }
    }

    let mut counted_attempts = 0;
    let mut priced_nanodollars = 0;
    let mut by_operation = vec![0; mapped.len()];
    for &(op, kind, n) in attempts {
        let Some(Some((of, operation))) = billed_operation(op, kind) else {
            continue;
        };
        if of != tier {
            continue;
        }
        for (name, counted) in mapped.iter().zip(&mut by_operation) {
            if *name == operation {
                add(counted, n, "the attempts of a billed operation")?;
            }
        }
        add(&mut counted_attempts, n, "the attempts of a tier")?;
        let cost = profile
            .op_nanodollars(billed_as(op, kind))
            .checked_mul(n)
            .ok_or(Overflow("the priced cost of a tier"))?;
        add(&mut priced_nanodollars, cost, "the priced cost of a tier")?;
    }

    let mut billed_requests = 0;
    let mut cost = Decimal::default();
    let mut operations = Vec::new();
    for (operation, counted) in mapped.iter().zip(by_operation) {
        // Attempts with no row in the bill are billed zero.
        let billed = export
            .requests
            .get(&(tier, operation.to_string()))
            .copied()
            .unwrap_or_default();
        add(&mut billed_requests, billed.requests, BILLED_REQUESTS)?;
        cost = bill::plus(cost, billed.cost, BILLED_COST)?;
        operations.push(OperationJoin {
            operation,
            billed_requests: billed.requests,
            counted_attempts: counted,
            difference_requests: requests(i128::from(billed.requests) - i128::from(counted))?,
            billed_nanodollars: nanodollars(billed.cost)?,
        });
    }

    let mut named = NamedByBill {
        requests: 0,
        billed_nanodollars: 0,
        operations: Vec::new(),
    };
    let mut named_cost = Decimal::default();
    for ((of, operation), billed) in &export.requests {
        if *of != tier || mapped.contains(&operation.as_str()) {
            continue;
        }
        add(&mut named.requests, billed.requests, BILLED_REQUESTS)?;
        named_cost = bill::plus(named_cost, billed.cost, BILLED_COST)?;
        named.operations.push(NamedOperation {
            operation: operation.clone(),
            requests: billed.requests,
            billed_nanodollars: nanodollars(billed.cost)?,
        });
    }
    named.billed_nanodollars = nanodollars(named_cost)?;
    add(&mut billed_requests, named.requests, BILLED_REQUESTS)?;
    cost = bill::plus(cost, named_cost, BILLED_COST)?;

    let contributors: Vec<NamedContributor> = input
        .contributors
        .iter()
        .filter(|contributor| contributor.tier == tier)
        .map(|contributor| NamedContributor {
            text: contributor.text.clone(),
            requests: contributor.requests,
        })
        .collect();
    let by_caller: i128 = contributors.iter().map(|c| i128::from(c.requests)).sum();

    let residual = i128::from(billed_requests) - i128::from(counted_attempts);
    let unexplained = requests(residual - i128::from(named.requests) - by_caller)?;
    let difference = cost
        .minus(Decimal::of_nanodollars(priced_nanodollars))
        .ok_or(Overflow(BILLED_COST))?;
    Ok(TierJoin {
        tier: tier.name(),
        operations,
        billed_requests,
        counted_attempts,
        residual_requests: requests(residual)?,
        named_by_bill: named,
        named_by_caller: NamedByCaller {
            requests: requests(by_caller)?,
            contributors,
        },
        unexplained_requests: unexplained,
        band: BandResult {
            from: band.from,
            to: band.to,
            inside: band.holds(unexplained),
        },
        billed_nanodollars: nanodollars(cost)?,
        priced_nanodollars,
        difference_nanodollars: nanodollars(difference)?,
    })
}

const BILLED_REQUESTS: &str = "the sum of the billed requests";
const BILLED_COST: &str = "the sum of a billed cost";

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use ravel_types::cost_profile::CostedStoreOp;

    use super::super::report::expected_kinds;
    use super::*;

    /// Every pair of the label values that the ledger accepts: the table has
    /// the pairs that the server renders, once each, and no other, so a new
    /// kind or operation needs a row. The tier is the one of the price class.
    #[test]
    fn the_table_has_every_pair_that_the_store_counts() {
        for op in StoreOp::ALL {
            for kind in AttemptKind::ALL {
                let rows = BILLED_OPERATIONS
                    .iter()
                    .filter(|(of, with, _)| (*of, *with) == (op, kind))
                    .count();
                let rendered = expected_kinds(op).contains(&kind);
                assert_eq!(rows, usize::from(rendered), "{} {}", op.name(), kind.name());
                let Some(billed) = billed_operation(op, kind) else {
                    continue;
                };
                let tier = match billed_as(op, kind) {
                    CostedStoreOp::Put | CostedStoreOp::List | CostedStoreOp::ListDelimited => {
                        Some(Tier::One)
                    }
                    CostedStoreOp::Get | CostedStoreOp::Head => Some(Tier::Two),
                    CostedStoreOp::Delete => None,
                };
                assert_eq!(
                    billed.map(|(tier, _)| tier),
                    tier,
                    "{} {}",
                    op.name(),
                    kind.name()
                );
            }
        }
    }
}
