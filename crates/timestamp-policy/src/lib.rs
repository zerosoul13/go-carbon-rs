//! Pure timestamp conversion policy for carbon plaintext ingestion.
//!
//! This dependency-free crate is the mechanically translated pure core for
//! `DROP-ING-02` (DEF-004 fractional-timestamp truncation). Text-to-`f64`
//! parsing and IEEE-754 field extraction stay in the `go-carbon-rs` receiver;
//! the conversion from the binary64 sign, exponent, and fraction fields to
//! the accepted timestamp (reject NaN, otherwise Go's amd64 `int64(float64)`)
//! lives here so Charon/Aeneas can translate it to Lean.

/// Result of classifying a binary64 timestamp.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimestampDecision {
    /// Timestamp seconds after truncation toward zero, including Go's
    /// `int64(±Inf) = i64::MIN` and out-of-range behaviour.
    Accepted(i64),
    /// `NaN` is not a timestamp; the record is rejected.
    Rejected,
}

/// Convert the binary64 sign, biased exponent, and fraction fields to a
/// Carbon timestamp the way the pinned oracle does: reject NaN, and otherwise
/// apply Go's `int64(float64)` conversion on amd64 (truncate toward zero;
/// out-of-range and infinite values yield `i64::MIN`).
///
/// Callers extract `negative` from bit 63, `exponent` from bits 62..52, and
/// `fraction` from bits 51..0 of an `f64` (keeping `fraction < 2^52`).
pub fn classify_timestamp_fields(
    negative: bool,
    exponent: u16,
    fraction: u64,
) -> TimestampDecision {
    if exponent == 0x7ff {
        if fraction != 0 {
            return TimestampDecision::Rejected;
        }
        return TimestampDecision::Accepted(i64::MIN);
    }
    if exponent == 0 {
        // Zero and subnormals have magnitude below 1, so truncation is 0.
        return TimestampDecision::Accepted(0);
    }
    let unbiased = (exponent as i64) - 1023;
    if unbiased < 0 {
        return TimestampDecision::Accepted(0);
    }
    let significand: u64 = (1u64 << 52) + fraction;
    let magnitude: u64 = if unbiased <= 52 {
        significand >> (52 - unbiased as u32)
    } else if unbiased >= 63 {
        return TimestampDecision::Accepted(i64::MIN);
    } else {
        significand << (unbiased as u32 - 52)
    };
    if negative {
        TimestampDecision::Accepted(-(magnitude as i64))
    } else {
        TimestampDecision::Accepted(magnitude as i64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn classify_bits(bits: u64) -> TimestampDecision {
        classify_timestamp_fields(
            (bits >> 63) != 0,
            ((bits >> 52) & 0x7ff) as u16,
            bits & 0x000f_ffff_ffff_ffff,
        )
    }

    fn accept(value: f64) -> i64 {
        match classify_bits(value.to_bits()) {
            TimestampDecision::Accepted(ts) => ts,
            TimestampDecision::Rejected => panic!("expected {value} to be accepted"),
        }
    }

    #[test]
    fn rejects_nan_and_matches_go_int64() {
        assert_eq!(classify_bits(f64::NAN.to_bits()), TimestampDecision::Rejected);
        assert_eq!(classify_bits((-f64::NAN).to_bits()), TimestampDecision::Rejected);
        assert_eq!(accept(f64::INFINITY), i64::MIN);
        assert_eq!(accept(f64::NEG_INFINITY), i64::MIN);
        assert_eq!(accept(0.0), 0);
        assert_eq!(accept(-0.0), 0);
        assert_eq!(accept(0.9), 0);
        assert_eq!(accept(-0.9), 0);
        assert_eq!(accept(1.9), 1);
        assert_eq!(accept(-1.9), -1);
        assert_eq!(accept(100.0), 100);
        assert_eq!(accept(-1_700_000_000.9), -1_700_000_000);
        assert_eq!(accept(9_223_372_036_854_775_808.0), i64::MIN);
        assert_eq!(accept(9_223_372_036_854_775_808.0 * 2.0), i64::MIN);
        assert_eq!(accept(-9_223_372_036_854_775_808.0), i64::MIN);
        assert_eq!(accept(4_503_599_627_370_496.0), 4_503_599_627_370_496);
        assert_eq!(accept(1e18), 1_000_000_000_000_000_000);
        assert_eq!(accept(-1e18), -1_000_000_000_000_000_000);
    }

    #[test]
    fn matches_rust_go_int64_over_vectors() {
        for value in [
            0.0, -0.0, 0.5, -0.5, 1.0, -1.0, 1.9, -1.9, 60.0, -60.0,
            1234567890.999, -1234567890.999, 1e15, -1e15, 9.007199254740992e15,
            f64::INFINITY, f64::NEG_INFINITY,
        ] {
            let limit = 9_223_372_036_854_775_808.0_f64;
            let expected = if !(-limit..limit).contains(&value) { i64::MIN } else { value as i64 };
            assert_eq!(accept(value), expected, "{value}");
        }
    }
}
