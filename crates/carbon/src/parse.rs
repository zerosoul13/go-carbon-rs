//! Carbon plaintext parsing with go-carbon's exact byte-level semantics.

/// Go's `strconv.ParseFloat` accepted forms, including underscores and hex floats.
/// Returns `None` when Go would return an error (including finite-range overflow), while
/// the literal infinities `inf`/`infinity` are accepted without error.
pub fn parse_float(text: &[u8]) -> Option<f64> {
    let text = std::str::from_utf8(text).ok()?;
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    if ["inf", "infinity", "nan"]
        .iter()
        .any(|s| unsigned.eq_ignore_ascii_case(s))
    {
        // Go takes no sign on NaN.
        let signed_nan = unsigned.len() != text.len() && unsigned.eq_ignore_ascii_case("nan");
        return text.parse().ok().filter(|_| !signed_nan);
    }
    let hex = unsigned.strip_prefix("0x").or(unsigned.strip_prefix("0X"));
    if text.contains('_') && !underscores_separate_digits(unsigned, hex.is_some()) {
        return None;
    }
    let plain = text.replace('_', "");
    match hex {
        Some(_) => parse_hex_float(&plain),
        None => plain.parse::<f64>().ok().filter(|v| v.is_finite()),
    }
}

fn underscores_separate_digits(unsigned: &str, hex: bool) -> bool {
    let prefix = if hex { 2 } else { 0 };
    let digit = |c: u8| c.is_ascii_digit() || (hex && c.is_ascii_hexdigit());
    let bytes = unsigned.as_bytes();
    bytes.iter().enumerate().all(|(i, c)| {
        *c != b'_'
            || (i > 0
                && (digit(bytes[i - 1]) || (hex && i == prefix))
                && bytes.get(i + 1).is_some_and(|next| digit(*next)))
    })
}

fn parse_hex_float(text: &str) -> Option<f64> {
    let negative = text.starts_with('-');
    let digits = text.trim_start_matches(['+', '-']).get(2..)?;
    let (mantissa, exponent) = digits.split_once(['p', 'P'])?;
    let exponent: i32 = exponent.parse().ok()?;
    let (mut value, mut scale, mut count, mut dot) = (0f64, 0i32, 0, false);
    for c in mantissa.chars() {
        if c == '.' && !dot {
            dot = true;
        } else {
            value = value * 16.0 + f64::from(c.to_digit(16)?);
            scale -= if dot { 4 } else { 0 };
            count += 1;
        }
    }
    if count == 0 {
        return None;
    }
    let power = exponent.saturating_add(scale);
    let first = power.clamp(-1000, 1000);
    let value = value * 2f64.powi(first) * 2f64.powi(power.saturating_sub(first));
    Some(if negative { -value } else { value }).filter(|v| v.is_finite())
}

/// Go's `int64(float64)` on amd64. Out-of-range and infinite values yield `i64::MIN`.
pub fn go_int64(value: f64) -> i64 {
    const LIMIT: f64 = 9_223_372_036_854_775_808.0;
    if !(-LIMIT..LIMIT).contains(&value) {
        i64::MIN
    } else {
        value as i64
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct PlainPoint {
    pub name: Vec<u8>,
    pub value: f64,
    pub timestamp: i64,
}

fn trim_line(mut line: &[u8]) -> &[u8] {
    while let [first, rest @ ..] = line {
        if matches!(first, b' ' | b'\n' | b'\r') {
            line = rest;
        } else {
            break;
        }
    }
    while let [rest @ .., last] = line {
        if matches!(last, b' ' | b'\n' | b'\r') {
            line = rest;
        } else {
            break;
        }
    }
    line
}

/// Mirrors go-carbon's `parse.PlainLine` exactly.
pub fn parse_plain_line(input: &[u8]) -> Result<PlainPoint, String> {
    let line = trim_line(input);
    let bad = || format!("bad message: {:?}", String::from_utf8_lossy(line));
    let Some(first) = line.iter().position(|b| *b == b' ') else {
        return Err(bad());
    };
    if first < 1 {
        return Err(bad());
    }
    let after_first = &line[first + 1..];
    let Some(second_rel) = after_first.iter().position(|b| *b == b' ') else {
        return Err(bad());
    };
    if second_rel < 1 {
        return Err(bad());
    }
    let second = first + 1 + second_rel;
    let value = parse_float(&line[first + 1..second]).ok_or_else(bad)?;
    if value.is_nan() {
        return Err(bad());
    }
    let timestamp_bits = parse_float(&line[second + 1..]).ok_or_else(bad)?.to_bits();
    let decision = timestamp_policy::classify_timestamp_fields(
        (timestamp_bits >> 63) != 0,
        ((timestamp_bits >> 52) & 0x7ff) as u16,
        timestamp_bits & 0x000f_ffff_ffff_ffff,
    );
    let timestamp = match decision {
        timestamp_policy::TimestampDecision::Accepted(timestamp) => timestamp,
        timestamp_policy::TimestampDecision::Rejected => return Err(bad()),
    };
    Ok(PlainPoint {
        name: line[..first].to_vec(),
        value,
        timestamp,
    })
}

/// Splits a carbon payload the way `parse.Plain` does: every line must end in `\n`,
/// empty lines are skipped, and a trailing fragment without `\n` is an error.
pub fn parse_plain_block(body: &[u8]) -> Result<Vec<PlainPoint>, String> {
    let mut out = Vec::new();
    let mut offset = 0;
    while offset < body.len() {
        let Some(rel) = body[offset..].iter().position(|b| *b == b'\n') else {
            return Err("unfinished line".into());
        };
        if rel == 0 {
            offset += 1;
            continue;
        }
        let line = &body[offset..offset + rel + 1];
        offset += rel + 1;
        out.push(parse_plain_line(line)?);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line(text: &str) -> Result<PlainPoint, String> {
        parse_plain_line(text.as_bytes())
    }

    #[test]
    fn matches_go_plain_line_vectors() {
        let p = line("a.b 1 100\n").unwrap();
        assert_eq!(p.name, b"a.b");
        assert_eq!(p.value, 1.0);
        assert_eq!(p.timestamp, 100);

        let p = line("a.b 1 100").unwrap();
        assert_eq!(p.timestamp, 100);

        let p = line("a.b 1e3 100\r\n").unwrap();
        assert_eq!(p.value, 1000.0);

        let p = line("a.b 0x1p2 100\n").unwrap();
        assert_eq!(p.value, 4.0);

        let p = line("a.b 1_000 100\n").unwrap();
        assert_eq!(p.value, 1000.0);

        assert!(line("a.b NaN 100\n").is_err());
        assert!(line("a.b 1 NaN\n").is_err());
        assert!(line("  a.b  1  100  \n").is_err());
        assert!(line("a.b 1 100 extra\n").is_err());
        assert!(line("a.b\t1\t100\n").is_err());
        assert!(line("\n").is_err());
        assert!(line("   \n").is_err());

        let p = line("a.b inf 100\n").unwrap();
        assert!(p.value.is_infinite() && p.value.is_sign_positive());
        let p = line("a.b 1 inf\n").unwrap();
        assert_eq!(p.timestamp, i64::MIN);
        let p = line("a.b 1 -1.9\n").unwrap();
        assert_eq!(p.timestamp, -1);
        let p = line("a.b 1 1.9\n").unwrap();
        assert_eq!(p.timestamp, 1);
        let p = line(".a 1 100\n").unwrap();
        assert_eq!(p.name, b".a");
    }

    #[test]
    fn parses_blocks_like_go() {
        let points = parse_plain_block(b"a.b 1 100\n\nc.d 2 200\n").unwrap();
        assert_eq!(points.len(), 2);
        assert!(parse_plain_block(b"a.b 1 100").is_err());
    }

    #[test]
    fn matches_go_parse_float_edge_vectors() {
        for text in ["inf", "+inf", "Inf", "INFINITY", "infinity"] {
            assert_eq!(parse_float(text.as_bytes()), Some(f64::INFINITY));
        }
        assert_eq!(parse_float(b"-inf"), Some(f64::NEG_INFINITY));
        assert!(parse_float(b"nan").unwrap().is_nan());
        assert!(parse_float(b"NaN").unwrap().is_nan());
        assert_eq!(parse_float(b"+nan"), None);
        assert_eq!(parse_float(b"-nan"), None);
        assert_eq!(parse_float(b"1e999"), None);
        assert_eq!(parse_float(b"-1e999"), None);
        assert_eq!(parse_float(b"1e-999"), Some(0.0));
        assert!(parse_float(b"-1e-999").unwrap().is_sign_negative());
        assert_eq!(parse_float(b"4.9e-324"), Some(5e-324));
        assert_eq!(parse_float(b"0x1p2"), Some(4.0));
        assert_eq!(parse_float(b"0x1.8p1"), Some(3.0));
        assert_eq!(parse_float(b"0x1p-2"), Some(0.25));
        assert_eq!(parse_float(b"0x.8p1"), Some(1.0));
        assert_eq!(parse_float(b"0x1.p0"), Some(1.0));
        assert_eq!(parse_float(b"0x1p+2"), Some(4.0));
        assert_eq!(parse_float(b"0x1p1_0"), Some(1024.0));
        assert_eq!(parse_float(b"0x_1p0"), Some(1.0));
        assert_eq!(parse_float(b"0x1_0p0"), Some(16.0));
        assert_eq!(parse_float(b"1_000"), Some(1000.0));
        assert_eq!(parse_float(b"1.0_0"), Some(1.0));
        assert_eq!(parse_float(b".1_0"), Some(0.1));
        assert_eq!(parse_float(b"1_.0"), None);
        assert_eq!(parse_float(b"1__0"), None);
        assert_eq!(parse_float(b"_1"), None);
        assert_eq!(parse_float(b"1_"), None);
        assert_eq!(parse_float(b"1e_2"), None);
        assert_eq!(parse_float(b"1e2_0"), Some(1e20));
        assert_eq!(parse_float(b"1e2_"), None);
        assert_eq!(parse_float(b"0_1"), Some(1.0));
        assert_eq!(parse_float(b".5"), Some(0.5));
        assert_eq!(parse_float(b"5."), Some(5.0));
        assert_eq!(parse_float(b"1.e2"), Some(100.0));
        assert_eq!(parse_float(b"1e"), None);
        assert_eq!(parse_float(b"0x1"), None);
        assert_eq!(parse_float(b"+0x1p0"), Some(1.0));
        assert_eq!(parse_float(b"-0x1p0"), Some(-1.0));
        assert_eq!(parse_float(b"01"), Some(1.0));
        assert_eq!(parse_float(b"1d2"), None);
        assert_eq!(parse_float(b"1 0"), None);
        let max = parse_float(b"0x1.fffffffffffff7p1023").unwrap();
        assert!(max.is_finite());
        assert_eq!(max, f64::MAX);
        assert_eq!(parse_float(b"0x1p1024"), None);
        assert_eq!(parse_float(b"1_0.5_0e1_0"), Some(1.05e11));
    }
}
