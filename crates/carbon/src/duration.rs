//! Go `time.ParseDuration` compatible duration parsing.

use std::time::Duration;

pub fn parse(text: &str) -> Result<Duration, String> {
    let original = text;
    let mut text = text;
    if text.is_empty() {
        return Err(format!("time: invalid duration {original:?}"));
    }
    let negative = text.starts_with('-');
    if negative || text.starts_with('+') {
        text = &text[1..];
    }
    if text == "0" {
        return Ok(Duration::ZERO);
    }
    if text.is_empty() {
        return Err(format!("time: invalid duration {original:?}"));
    }

    let max_nanos: u128 = 1 << 63;
    let mut total: u128 = 0;
    let mut rest = text;
    while !rest.is_empty() {
        if !(rest.starts_with('.') || rest.as_bytes()[0].is_ascii_digit()) {
            return Err(format!("time: invalid duration {original:?}"));
        }
        let whole_digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        let whole_text = &rest[..whole_digits];
        rest = &rest[whole_digits..];
        let pre = whole_digits > 0;

        let mut fraction_text = "";
        let mut post = false;
        if let Some(after_dot) = rest.strip_prefix('.') {
            let frac_digits = after_dot.bytes().take_while(u8::is_ascii_digit).count();
            fraction_text = &after_dot[..frac_digits];
            post = frac_digits > 0;
            rest = &after_dot[frac_digits..];
        }
        if !pre && !post {
            return Err(format!("time: invalid duration {original:?}"));
        }

        let unit_len = rest
            .find(|c: char| c == '.' || c.is_ascii_digit())
            .unwrap_or(rest.len());
        if unit_len == 0 {
            return Err(format!("time: missing unit in duration {original:?}"));
        }
        let unit = &rest[..unit_len];
        rest = &rest[unit_len..];
        let unit_nanos: u128 = match unit {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60 * 1_000_000_000,
            "h" => 3600 * 1_000_000_000,
            _ => {
                return Err(format!(
                    "time: unknown unit {unit:?} in duration {original:?}"
                ));
            }
        };
        let whole: u128 = if whole_text.is_empty() {
            0
        } else {
            whole_text
                .parse()
                .map_err(|_| format!("time: invalid duration {original:?}"))?
        };
        if whole > max_nanos / unit_nanos {
            return Err(format!("time: invalid duration {original:?}"));
        }
        let mut nanos = whole
            .checked_mul(unit_nanos)
            .ok_or_else(|| format!("time: invalid duration {original:?}"))?;
        if !fraction_text.is_empty() {
            let fraction: u64 = fraction_text
                .parse()
                .map_err(|_| format!("time: invalid duration {original:?}"))?;
            let scale = 10f64.powi(fraction_text.len() as i32);
            let frac_nanos = (fraction as f64 * (unit_nanos as f64 / scale)) as u128;
            nanos = nanos
                .checked_add(frac_nanos)
                .ok_or_else(|| format!("time: invalid duration {original:?}"))?;
            if nanos > max_nanos {
                return Err(format!("time: invalid duration {original:?}"));
            }
        }
        total = total
            .checked_add(nanos)
            .ok_or_else(|| format!("time: invalid duration {original:?}"))?;
        if total > max_nanos {
            return Err(format!("time: invalid duration {original:?}"));
        }
    }
    let total = total as u64;
    let nanos = total % 1_000_000_000;
    let secs = total / 1_000_000_000;
    let duration = Duration::new(secs, nanos as u32);
    if negative {
        Ok(Duration::ZERO.saturating_sub(duration))
    } else {
        Ok(duration)
    }
}

pub fn format(duration: Duration) -> String {
    if duration.is_zero() {
        return "0s".into();
    }
    let secs = duration.as_secs();
    let nanos = duration.subsec_nanos();
    if nanos == 0 {
        let hours = secs / 3600;
        let minutes = (secs % 3600) / 60;
        let seconds = secs % 60;
        let mut out = String::new();
        if hours > 0 {
            out.push_str(&format!("{hours}h"));
        }
        if minutes > 0 || hours > 0 {
            out.push_str(&format!("{minutes}m"));
        }
        out.push_str(&format!("{seconds}s"));
        out
    } else {
        format!("{}.{:09}s", duration.as_secs(), nanos)
            .trim_end_matches('0')
            .to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_go_durations() {
        assert_eq!(parse("1m0s").unwrap(), Duration::from_secs(60));
        assert_eq!(parse("500ms").unwrap(), Duration::from_millis(500));
        assert_eq!(parse("1h30m").unwrap(), Duration::from_secs(5400));
        assert_eq!(parse("1.5s").unwrap(), Duration::from_millis(1500));
        assert_eq!(parse(".5s").unwrap(), Duration::from_millis(500));
        assert_eq!(parse("1.s").unwrap(), Duration::from_secs(1));
        assert_eq!(parse("0").unwrap(), Duration::ZERO);
        assert!(parse("").is_err());
        assert!(parse("12").is_err());
        assert!(parse("1x").is_err());
        assert!(parse(".s").is_err());
    }

    #[test]
    fn formats_defaults() {
        assert_eq!(format(Duration::from_secs(60)), "1m0s");
        assert_eq!(format(Duration::from_secs(3600)), "1h0m0s");
        assert_eq!(format(Duration::ZERO), "0s");
    }
}
