//! Exact decimals of a billing export: integers of 10^-18.

use std::fmt;

/// How many decimal places a [`Decimal`] holds.
pub const PLACES: u32 = 18;
const ONE: i128 = 10i128.pow(PLACES);
/// A cost in dollars has this many units in a nanodollar.
const PER_NANO: i128 = 10i128.pow(PLACES - 9);

/// A decimal number with nothing cut off, in units of 10^-18.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Decimal(i128);

/// Why a text is no [`Decimal`], or no count.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DecimalError {
    #[error("not a decimal number")]
    Syntax,
    #[error("finer than 10^-18, the unit the ledger adds it up in")]
    TooFine,
    #[error("out of the range that the ledger adds up")]
    OutOfRange,
    #[error("a count of requests is a whole number")]
    Fraction,
    #[error("a count of requests is not negative")]
    Negative,
    #[error("the count does not fit 64 bits")]
    CountTooLarge,
}

impl Decimal {
    /// Read `text`: digits with an optional sign, point and exponent.
    pub fn parse(text: &str) -> Result<Decimal, DecimalError> {
        let (negative, unsigned) = match text.as_bytes().first() {
            Some(b'-') => (true, &text[1..]),
            Some(b'+') => (false, &text[1..]),
            _ => (false, text),
        };
        let (mantissa, exponent) = match unsigned.split_once(['e', 'E']) {
            Some((mantissa, exponent)) => (mantissa, parse_exponent(exponent)?),
            None => (unsigned, 0),
        };
        let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let digits = format!("{whole}{fraction}");
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return Err(DecimalError::Syntax);
        }
        let head = digits.trim_end_matches('0');
        let significant = head.trim_start_matches('0');
        if significant.is_empty() {
            return Ok(Decimal(0));
        }
        // The power of ten, in units, of the last digit that is not zero.
        let places = i64::try_from(fraction.len()).map_err(|_| DecimalError::TooFine)?;
        let zeros =
            i64::try_from(digits.len() - head.len()).map_err(|_| DecimalError::OutOfRange)?;
        let power = exponent
            .saturating_sub(places)
            .saturating_add(zeros)
            .saturating_add(i64::from(PLACES));
        if power < 0 {
            return Err(DecimalError::TooFine);
        }
        let units = u32::try_from(power)
            .ok()
            .and_then(|power| 10i128.checked_pow(power))
            .zip(significant.parse::<i128>().ok())
            .and_then(|(scale, digits)| digits.checked_mul(scale))
            .ok_or(DecimalError::OutOfRange)?;
        Ok(Decimal(if negative { -units } else { units }))
    }

    /// Read `text` as a count of requests, such as `144.0`.
    pub fn parse_count(text: &str) -> Result<u64, DecimalError> {
        let count = match Decimal::parse(text) {
            Ok(Decimal(units)) if units < 0 => return Err(DecimalError::Negative),
            Ok(Decimal(units)) if units % ONE != 0 => return Err(DecimalError::Fraction),
            Ok(Decimal(units)) => units / ONE,
            Err(DecimalError::TooFine) => return Err(DecimalError::Fraction),
            Err(DecimalError::OutOfRange) => return Err(DecimalError::CountTooLarge),
            Err(error) => return Err(error),
        };
        u64::try_from(count).map_err(|_| DecimalError::CountTooLarge)
    }

    pub fn of_nanodollars(nanodollars: u64) -> Decimal {
        // 64 bits times 10^9 fit 127.
        Decimal(i128::from(nanodollars) * PER_NANO)
    }

    pub fn plus(self, more: Decimal) -> Option<Decimal> {
        Some(Decimal(self.0.checked_add(more.0)?))
    }

    pub fn minus(self, less: Decimal) -> Option<Decimal> {
        Some(Decimal(self.0.checked_sub(less.0)?))
    }

    /// A cost in dollars as whole nanodollars, rounded down: a negative one
    /// goes to the next lower. `None` when it does not fit 64 bits.
    pub fn nanodollars(self) -> Option<i64> {
        i64::try_from(self.0.div_euclid(PER_NANO)).ok()
    }
}

/// An exponent that does not fit is as good as the largest one of its sign.
fn parse_exponent(text: &str) -> Result<i64, DecimalError> {
    let digits = text.strip_prefix(['-', '+']).unwrap_or(text);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(DecimalError::Syntax);
    }
    Ok(text.parse().unwrap_or(match text.starts_with('-') {
        true => i64::MIN,
        false => i64::MAX,
    }))
}

/// Every digit, without zeros at the end of the fraction.
impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let one = ONE.unsigned_abs();
        let units = self.0.unsigned_abs();
        let sign = if self.0 < 0 { "-" } else { "" };
        write!(f, "{sign}{}", units / one)?;
        match units % one {
            0 => Ok(()),
            fraction => {
                let places = format!("{fraction:018}");
                write!(f, ".{}", places.trim_end_matches('0'))
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn the_values_of_a_delivery_are_read_exactly() {
        for (text, units) in [
            ("0.338877", 338_877_000_000_000_000),
            ("7.776E-4", 777_600_000_000_000),
            ("3.44E-6", 3_440_000_000_000),
            ("2.09E-8", 20_900_000_000),
            ("-4.19E-8", -41_900_000_000),
            ("0.0", 0),
            ("-0.0E9", 0),
            ("1e-18", 1),
            ("+1.5e+1", 15 * ONE),
            (".5", ONE / 2),
            ("5.", 5 * ONE),
            ("0e99999999999999999999", 0),
        ] {
            assert_eq!(Decimal::parse(text), Ok(Decimal(units)), "{text}");
        }
    }

    #[test]
    fn a_text_that_is_no_exact_decimal_is_refused() {
        for text in [
            "", "-", ".", "e5", "1e", "1e+", "1.2.3", "1,000", "0x10", "NaN", "inf", " 1", "1 ",
            "--1", "1e5.0", "\u{661}",
        ] {
            assert_eq!(Decimal::parse(text), Err(DecimalError::Syntax), "{text:?}");
        }
        for text in ["1e-19", "0.1234567890123456789", "1e-99999999999999999999"] {
            assert_eq!(Decimal::parse(text), Err(DecimalError::TooFine), "{text}");
        }
        for text in [
            "1e21",
            "1e99999999999999999999",
            "170141183460469231732",
            "1111111111111111111111111111111111111111",
        ] {
            assert_eq!(
                Decimal::parse(text),
                Err(DecimalError::OutOfRange),
                "{text}"
            );
        }
    }

    #[test]
    fn a_count_is_whole_and_fits_64_bits() {
        assert_eq!(Decimal::parse_count("144.0"), Ok(144));
        assert_eq!(Decimal::parse_count("6.2755E4"), Ok(62_755));
        assert_eq!(Decimal::parse_count("18446744073709551615.0"), Ok(u64::MAX));
        for (text, error) in [
            ("12.5", DecimalError::Fraction),
            ("1e-30", DecimalError::Fraction),
            ("-1.0", DecimalError::Negative),
            ("18446744073709551616", DecimalError::CountTooLarge),
            ("1e40", DecimalError::CountTooLarge),
            ("many", DecimalError::Syntax),
        ] {
            assert_eq!(Decimal::parse_count(text), Err(error), "{text}");
        }
    }

    #[test]
    fn nanodollars_are_rounded_down_also_below_zero() {
        let nanodollars = |text| Decimal::parse(text).expect("a decimal").nanodollars();
        assert_eq!(nanodollars("2.09E-8"), Some(20));
        assert_eq!(nanodollars("-4.19E-8"), Some(-42));
        assert_eq!(nanodollars("-1E-9"), Some(-1));
        assert_eq!(nanodollars("9223372036.854775807999"), Some(i64::MAX));
        assert_eq!(nanodollars("9223372036.854775808"), None);
        assert_eq!(Decimal::of_nanodollars(u64::MAX).nanodollars(), None);
        assert_eq!(Decimal::of_nanodollars(7).nanodollars(), Some(7));
    }

    proptest! {
        /// `units` spelled with the point put anywhere and the exponent that
        /// makes up for it, with zeros added at both ends.
        #[test]
        fn any_spelling_of_a_number_of_units_reads_as_it(
            units in prop_oneof![
                any::<i128>().prop_filter("has an absolute value", |n| *n != i128::MIN),
                any::<i64>().prop_map(i128::from),
                -1000i128..1000,
            ],
            fraction in 0usize..45,
            lead in 0usize..5,
            trail in 0usize..5,
            upper in any::<bool>(),
        ) {
            let digits = format!("{:0>1$}", units.unsigned_abs(), fraction + 1);
            let (whole, rest) = digits.split_at(digits.len() - fraction);
            let text = format!(
                "{}{}{whole}.{rest}{}{}{}",
                if units < 0 { "-" } else { "" },
                "0".repeat(lead),
                "0".repeat(trail),
                if upper { 'E' } else { 'e' },
                fraction as i64 - i64::from(PLACES),
            );
            prop_assert_eq!(Decimal::parse(&text), Ok(Decimal(units)), "{}", text);
        }

        /// One more digit than the unit holds, other than zero, is refused.
        #[test]
        fn a_digit_below_the_unit_is_refused(units in 0u64.., digit in 1u8..=9) {
            let text = format!("{units}{digit}E-19");
            prop_assert_eq!(Decimal::parse(&text), Err(DecimalError::TooFine), "{}", text);
        }

        #[test]
        fn what_is_printed_reads_back(units in any::<i128>()) {
            prop_assume!(units != i128::MIN);
            let value = Decimal(units);
            prop_assert_eq!(Decimal::parse(&value.to_string()), Ok(value));
        }

        #[test]
        fn no_text_panics(text in "[-+.eE0-9 ]{0,50}") {
            let _ = Decimal::parse(&text);
            let _ = Decimal::parse_count(&text);
        }
    }
}
