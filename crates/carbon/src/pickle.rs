//! A safe decoder for Carbon's Python-pickle wire format.
//!
//! Only data structures are decoded; pickle opcodes never execute code. The accepted
//! shape matches go-carbon's `parse.Pickle` and `lomik/graphite-pickle`.

use std::collections::HashMap;
use std::fmt;
use std::io::{self, Read};

use crate::parse;

const MAX_DEPTH: usize = 64;

#[derive(Debug, Clone, PartialEq)]
pub struct PickleSeries {
    pub name: Vec<u8>,
    pub points: Vec<(i64, f64)>,
}

#[derive(Debug)]
pub enum FrameReadError {
    Io(io::Error),
    Truncated,
    TooLarge { length: u32, max: u32 },
}

impl fmt::Display for FrameReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(error) => write!(f, "read error: {error}"),
            Self::Truncated => write!(f, "truncated pickle frame"),
            Self::TooLarge { length, max } => {
                write!(f, "bad message size {length}: maximum is {max}")
            }
        }
    }
}

impl std::error::Error for FrameReadError {}

impl From<io::Error> for FrameReadError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// Reads one 4-byte big-endian length-prefixed Carbon pickle frame.
/// A clean EOF at a frame boundary returns `Ok(None)`.
pub fn read_frame<R: Read>(
    reader: &mut R,
    max_message_size: u32,
) -> Result<Option<Vec<u8>>, FrameReadError> {
    let mut first = [0u8; 1];
    loop {
        match reader.read(&mut first) {
            Ok(0) => return Ok(None),
            Ok(1) => break,
            Ok(_) => unreachable!("single-byte read returned more than one byte"),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(FrameReadError::Io(error)),
        }
    }

    let mut prefix = [0u8; 4];
    prefix[0] = first[0];
    reader.read_exact(&mut prefix[1..]).map_err(|error| {
        if error.kind() == io::ErrorKind::UnexpectedEof {
            FrameReadError::Truncated
        } else {
            FrameReadError::Io(error)
        }
    })?;
    let length = u32::from_be_bytes(prefix);
    if length > max_message_size {
        return Err(FrameReadError::TooLarge {
            length,
            max: max_message_size,
        });
    }

    // Grow as bytes arrive so a forged prefix cannot reserve an arbitrary amount up front.
    let mut payload = Vec::new();
    let read = (&mut *reader)
        .take(u64::from(length))
        .read_to_end(&mut payload)?;
    if read != length as usize {
        return Err(FrameReadError::Truncated);
    }
    Ok(Some(payload))
}

#[derive(Clone, Debug)]
enum Value {
    Text(Vec<u8>),
    Int(i128),
    Float(f64),
    Sequence(Vec<Value>, usize),
    /// None, booleans, byte strings, objects, and anything else not valid in a point.
    Other,
}

fn sequence(items: Vec<Value>) -> Result<Value, String> {
    let deepest = items
        .iter()
        .map(|value| match value {
            Value::Sequence(_, depth) => *depth,
            _ => 0,
        })
        .max()
        .unwrap_or(0);
    if deepest >= MAX_DEPTH {
        return Err("pickle nested too deeply".into());
    }
    Ok(Value::Sequence(items, deepest + 1))
}

struct Decoder<'a> {
    input: &'a [u8],
    stack: Vec<Value>,
    marks: Vec<usize>,
    memo: HashMap<u64, Value>,
}

impl<'a> Decoder<'a> {
    fn new(input: &'a [u8]) -> Self {
        Self {
            input,
            stack: Vec::new(),
            marks: Vec::new(),
            memo: HashMap::new(),
        }
    }

    fn take(&mut self, count: usize) -> Result<&'a [u8], String> {
        let (head, tail) = self
            .input
            .split_at_checked(count)
            .ok_or_else(|| "truncated pickle".to_string())?;
        self.input = tail;
        Ok(head)
    }

    fn unsigned(&mut self, width: usize) -> Result<u64, String> {
        let bytes = self.take(width)?;
        Ok(bytes
            .iter()
            .rev()
            .fold(0u64, |acc, byte| (acc << 8) | u64::from(*byte)))
    }

    fn counted(&mut self, width: usize) -> Result<&'a [u8], String> {
        let length = self.unsigned(width)?;
        let length = usize::try_from(length).map_err(|_| "pickle length overflow".to_string())?;
        self.take(length)
    }

    fn line(&mut self) -> Result<&'a [u8], String> {
        let end = self
            .input
            .iter()
            .position(|byte| *byte == b'\n')
            .ok_or_else(|| "truncated pickle".to_string())?;
        let line = self.take(end + 1)?;
        Ok(&line[..end])
    }

    fn pop(&mut self) -> Result<Value, String> {
        self.stack
            .pop()
            .ok_or_else(|| "pickle stack underflow".to_string())
    }

    fn pop_to_mark(&mut self) -> Result<Vec<Value>, String> {
        let mark = self
            .marks
            .pop()
            .ok_or_else(|| "pickle without mark".to_string())?;
        if mark > self.stack.len() {
            return Err("pickle stack underflow".into());
        }
        Ok(self.stack.split_off(mark))
    }

    fn append(&mut self, items: Vec<Value>) -> Result<(), String> {
        let Some(Value::Sequence(list, _)) = self.stack.pop() else {
            return Err("pickle appends to a non-list".into());
        };
        let mut list = list;
        list.extend(items);
        self.stack.push(sequence(list)?);
        Ok(())
    }

    fn append_one(&mut self) -> Result<(), String> {
        let item = self.pop()?;
        self.append(vec![item])
    }

    fn pop_pair_list(&mut self) -> Result<(), String> {
        let _ = self.pop()?;
        let _ = self.pop()?;
        let dict = self.pop()?;
        self.stack.push(dict);
        Ok(())
    }

    fn remember(&mut self, index: u64) -> Result<(), String> {
        let value = self
            .stack
            .last()
            .ok_or_else(|| "pickle stack underflow".to_string())?
            .clone();
        self.memo.insert(index, value);
        Ok(())
    }

    fn recall(&mut self, index: u64) -> Result<(), String> {
        let value = self
            .memo
            .get(&index)
            .ok_or_else(|| "pickle memo miss".to_string())?
            .clone();
        self.stack.push(value);
        Ok(())
    }

    fn decode(mut self) -> Result<Value, String> {
        loop {
            let opcode = self.take(1)?[0];
            let value = match opcode {
                b'.' => return self.pop(),
                0x80 => {
                    self.take(1)?;
                    continue;
                }
                0x95 => {
                    self.take(8)?;
                    continue;
                }
                b'(' => {
                    self.marks.push(self.stack.len());
                    continue;
                }
                b']' | b')' => sequence(Vec::new())?,
                b'l' | b't' => {
                    let items = self.pop_to_mark()?;
                    sequence(items)?
                }
                0x85..=0x87 => {
                    let count = usize::from(opcode - 0x84);
                    let at = self
                        .stack
                        .len()
                        .checked_sub(count)
                        .ok_or_else(|| "pickle stack underflow".to_string())?;
                    sequence(self.stack.split_off(at))?
                }
                b'a' => {
                    self.append_one()?;
                    continue;
                }
                b'e' => {
                    let items = self.pop_to_mark()?;
                    self.append(items)?;
                    continue;
                }
                0x30 => {
                    self.pop()?;
                    continue;
                }
                0x31 => {
                    let _ = self.pop_to_mark()?;
                    continue;
                }
                0x32 => {
                    let top = self
                        .stack
                        .last()
                        .ok_or_else(|| "pickle stack underflow".to_string())?
                        .clone();
                    self.stack.push(top);
                    continue;
                }
                b'K' => Value::Int(self.unsigned(1)?.into()),
                b'M' => Value::Int(self.unsigned(2)?.into()),
                b'J' => Value::Int(i128::from(self.unsigned(4)? as u32 as i32)),
                0x8a => signed(self.counted(1)?),
                0x8b => signed(self.counted(4)?),
                b'I' | b'L' => integer_line(self.line()?)?,
                b'G' => {
                    let bytes: [u8; 8] = self
                        .take(8)?
                        .try_into()
                        .map_err(|_| "short binary float".to_string())?;
                    Value::Float(f64::from_be_bytes(bytes))
                }
                b'F' => {
                    let line = self.line()?;
                    Value::Float(
                        parse::parse_float(line)
                            .ok_or_else(|| "bad float in pickle".to_string())?,
                    )
                }
                b'S' => quoted(self.line()?)?,
                b'V' => Value::Text(raw_unicode_escape(self.line()?)?),
                b'U' => Value::Text(self.counted(1)?.to_vec()),
                b'X' => Value::Text(self.counted(4)?.to_vec()),
                0x8c => Value::Text(self.counted(1)?.to_vec()),
                0x8d => Value::Text(self.counted(8)?.to_vec()),
                b'T' => Value::Text(self.counted(4)?.to_vec()),
                b'C' => {
                    let _ = self.counted(1)?;
                    Value::Other
                }
                b'B' => {
                    let _ = self.counted(4)?;
                    Value::Other
                }
                0x8e | 0x96 => {
                    let _ = self.counted(8)?;
                    Value::Other
                }
                b'N' | 0x88 | 0x89 => Value::Other,
                b'c' => {
                    let _ = self.line()?;
                    let _ = self.line()?;
                    Value::Other
                }
                b'R' => {
                    let _ = self.pop()?;
                    let _ = self.pop()?;
                    Value::Other
                }
                0x81 => {
                    let _ = self.pop()?;
                    let _ = self.pop()?;
                    Value::Other
                }
                b'i' => {
                    let _ = self.line()?;
                    let _ = self.line()?;
                    let _ = self.pop_to_mark()?;
                    let _ = self.pop()?;
                    Value::Other
                }
                b'o' => {
                    let _ = self.pop_to_mark()?;
                    let _ = self.pop()?;
                    Value::Other
                }
                0x93 => {
                    let _ = self.pop()?;
                    let _ = self.pop()?;
                    Value::Other
                }
                b'd' => {
                    let _ = self.pop_to_mark()?;
                    Value::Other
                }
                b'}' => Value::Other,
                b's' => {
                    self.pop_pair_list()?;
                    continue;
                }
                b'u' => {
                    let _ = self.pop_to_mark()?;
                    let dict = self.pop()?;
                    self.stack.push(dict);
                    continue;
                }
                b'b' => {
                    let _ = self.pop()?;
                    let object = self.pop()?;
                    self.stack.push(object);
                    continue;
                }
                0x82 => {
                    let _ = self.take(1)?;
                    Value::Other
                }
                0x83 => {
                    let _ = self.take(2)?;
                    Value::Other
                }
                0x84 => {
                    let _ = self.take(4)?;
                    Value::Other
                }
                b'P' => {
                    let _ = self.line()?;
                    Value::Other
                }
                b'Q' => {
                    let _ = self.pop()?;
                    Value::Other
                }
                0x94 => {
                    let index = self.memo.len() as u64;
                    self.remember(index)?;
                    continue;
                }
                b'q' => {
                    let index = self.unsigned(1)?;
                    self.remember(index)?;
                    continue;
                }
                b'r' => {
                    let index = self.unsigned(4)?;
                    self.remember(index)?;
                    continue;
                }
                b'p' => {
                    let index = parse_u64_decimal(self.line()?)?;
                    self.remember(index)?;
                    continue;
                }
                b'h' => {
                    let index = self.unsigned(1)?;
                    self.recall(index)?;
                    continue;
                }
                b'j' => {
                    let index = self.unsigned(4)?;
                    self.recall(index)?;
                    continue;
                }
                b'g' => {
                    let index = parse_u64_decimal(self.line()?)?;
                    self.recall(index)?;
                    continue;
                }
                0x97 => Value::Other,
                0x98 => continue,
                other => return Err(format!("unsupported pickle opcode {other:#x}")),
            };
            self.stack.push(value);
        }
    }
}

fn parse_u64_decimal(text: &[u8]) -> Result<u64, String> {
    std::str::from_utf8(text)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| "bad memo index in pickle".to_string())
}

fn integer_line(text: &[u8]) -> Result<Value, String> {
    if text == b"00" || text == b"01" {
        return Ok(Value::Other);
    }
    let text = text.strip_suffix(b"L").unwrap_or(text);
    let parsed = std::str::from_utf8(text)
        .ok()
        .and_then(|value| value.parse::<i128>().ok())
        .ok_or_else(|| "bad integer in pickle".to_string())?;
    Ok(Value::Int(parsed))
}

fn signed(bytes: &[u8]) -> Value {
    if bytes.len() > 16 {
        return Value::Other;
    }
    let negative = bytes.last().is_some_and(|byte| byte & 0x80 != 0);
    let mut full = [if negative { 0xff } else { 0x00 }; 16];
    full[..bytes.len()].copy_from_slice(bytes);
    Value::Int(i128::from_le_bytes(full))
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn quoted(line: &[u8]) -> Result<Value, String> {
    let [first @ (b'\'' | b'"'), body @ .., last] = line else {
        return Err("unquoted string in pickle".into());
    };
    if first != last {
        return Err("mismatched quotes in pickle string".into());
    }
    let mut out = Vec::with_capacity(body.len());
    let mut index = 0;
    while index < body.len() {
        let byte = body[index];
        index += 1;
        if byte != b'\\' {
            out.push(byte);
            continue;
        }
        let Some(&escape) = body.get(index) else {
            return Err("bad escape in pickle string".into());
        };
        index += 1;
        match escape {
            b'n' => out.push(b'\n'),
            b'r' => out.push(b'\r'),
            b't' => out.push(b'\t'),
            b'a' => out.push(0x07),
            b'b' => out.push(0x08),
            b'f' => out.push(0x0c),
            b'v' => out.push(0x0b),
            b'\\' => out.push(b'\\'),
            b'\'' => out.push(b'\''),
            b'"' => out.push(b'"'),
            b'x' => {
                let high = *body
                    .get(index)
                    .ok_or_else(|| "short hex escape in pickle string".to_string())?;
                let low = *body
                    .get(index + 1)
                    .ok_or_else(|| "short hex escape in pickle string".to_string())?;
                let high = hex_nibble(high)
                    .ok_or_else(|| "bad hex escape in pickle string".to_string())?;
                let low =
                    hex_nibble(low).ok_or_else(|| "bad hex escape in pickle string".to_string())?;
                index += 2;
                out.push((high << 4) | low);
            }
            b'0'..=b'7' => {
                let mut value = u16::from(escape - b'0');
                for _ in 0..2 {
                    if let Some(&next) = body.get(index)
                        && (b'0'..=b'7').contains(&next)
                    {
                        value = value * 8 + u16::from(next - b'0');
                        index += 1;
                    } else {
                        break;
                    }
                }
                out.push(value as u8);
            }
            other => out.push(other),
        }
    }
    Ok(Value::Text(out))
}

fn raw_unicode_escape(line: &[u8]) -> Result<Vec<u8>, String> {
    let mut decoded = String::new();
    let mut index = 0;
    while index < line.len() {
        if line[index] == b'\\' && index + 1 < line.len() && matches!(line[index + 1], b'u' | b'U')
        {
            let width = if line[index + 1] == b'u' { 4 } else { 8 };
            let start = index + 2;
            let end = start + width;
            if end > line.len() {
                return Err("short unicode escape in pickle string".into());
            }
            let hex = std::str::from_utf8(&line[start..end])
                .ok()
                .and_then(|text| u32::from_str_radix(text, 16).ok())
                .ok_or_else(|| "bad unicode escape in pickle string".to_string())?;
            index = end;
            if (0xD800..=0xDBFF).contains(&hex) {
                if index + 6 <= line.len() && line[index] == b'\\' && line[index + 1] == b'u' {
                    let low_hex = std::str::from_utf8(&line[index + 2..index + 6])
                        .ok()
                        .and_then(|text| u32::from_str_radix(text, 16).ok())
                        .ok_or_else(|| "bad unicode escape in pickle string".to_string())?;
                    if (0xDC00..=0xDFFF).contains(&low_hex) {
                        index += 6;
                        let combined = 0x10000 + ((hex - 0xD800) << 10) + (low_hex - 0xDC00);
                        let ch = char::from_u32(combined)
                            .ok_or_else(|| "bad unicode escape in pickle string".to_string())?;
                        decoded.push(ch);
                        continue;
                    }
                }
                return Err("unpaired surrogate in pickle string".into());
            }
            let ch = char::from_u32(hex)
                .ok_or_else(|| "bad unicode escape in pickle string".to_string())?;
            decoded.push(ch);
            continue;
        }
        if line[index] == b'\\' && index + 1 < line.len() {
            decoded.push('\\');
            index += 1;
            continue;
        }
        decoded.push(char::from(line[index]));
        index += 1;
    }
    Ok(decoded.into_bytes())
}

fn to_int64(value: &Value) -> Option<i64> {
    match value {
        Value::Int(number) => i64::try_from(*number).ok(),
        Value::Float(number) => Some(parse::go_int64(*number)),
        Value::Text(bytes) => std::str::from_utf8(bytes).ok()?.parse::<i64>().ok(),
        Value::Sequence(..) | Value::Other => None,
    }
}

fn to_float64(value: &Value) -> Option<f64> {
    match value {
        Value::Int(number) => Some(*number as f64),
        Value::Float(number) => Some(*number),
        Value::Text(bytes) => parse::parse_float(bytes),
        Value::Sequence(..) | Value::Other => None,
    }
}

/// Parses one unframed Carbon pickle payload into consecutive metric batches.
pub fn parse_message(payload: &[u8]) -> Result<Vec<PickleSeries>, String> {
    let value = Decoder::new(payload).decode()?;
    let Value::Sequence(series, _) = value else {
        return Err("bad pickle message".into());
    };
    let mut result: Vec<PickleSeries> = Vec::new();
    for entry in series {
        let Value::Sequence(metric, _) = entry else {
            return Err("bad pickle message".into());
        };
        if metric.len() < 2 {
            return Err("bad pickle message".into());
        }
        let Value::Text(name) = &metric[0] else {
            return Err("bad pickle message".into());
        };
        for point in &metric[1..] {
            let Value::Sequence(point, _) = point else {
                return Err("bad pickle message".into());
            };
            if point.len() != 2 {
                return Err("bad pickle message".into());
            }
            let timestamp = to_int64(&point[0]).ok_or_else(|| "bad pickle message".to_string())?;
            if !(0..=i64::from(u32::MAX)).contains(&timestamp) {
                return Err("bad pickle message".into());
            }
            let value = to_float64(&point[1]).ok_or_else(|| "bad pickle message".to_string())?;
            if value.is_nan() || value.is_infinite() {
                continue;
            }
            if let Some(last) = result.last_mut()
                && last.name == *name
            {
                last.points.push((timestamp, value));
            } else {
                result.push(PickleSeries {
                    name: name.clone(),
                    points: vec![(timestamp, value)],
                });
            }
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_python_protocols_zero_through_five() {
        let files: [&[u8]; 6] = [
            include_bytes!("../testdata/pickle_protocol0.bin"),
            include_bytes!("../testdata/pickle_protocol1.bin"),
            include_bytes!("../testdata/pickle_protocol2.bin"),
            include_bytes!("../testdata/pickle_protocol3.bin"),
            include_bytes!("../testdata/pickle_protocol4.bin"),
            include_bytes!("../testdata/pickle_protocol5.bin"),
        ];
        for payload in files {
            let parsed =
                parse_message(payload).unwrap_or_else(|error| panic!("{error} {payload:?}"));
            assert_eq!(
                parsed,
                vec![PickleSeries {
                    name: b"a.b".to_vec(),
                    points: vec![(100, 1.5)],
                }]
            );
        }
    }

    /// DEF-008 / BRO-60: Python protocol 0 encodes non-ASCII characters in the
    /// `UNICODE` (`V`) opcode as raw Latin-1 bytes (`Vpk4.p0.\xfc\n` for `ü`).
    /// This port decodes the byte to U+00FC (`ü`, UTF-8 `c3 bc`), preserving the
    /// name the Python client produced. Pinned go-carbon v0.19.1 (`og-rek`)
    /// instead replaces the raw byte with U+FFFD; that difference is deliberate.
    #[test]
    fn decodes_protocol_zero_latin1_unicode_name_as_utf8() {
        let payload = include_bytes!("../testdata/pickle_protocol0_unicode.bin");
        assert_eq!(
            payload
                .windows(10)
                .filter(|window| *window == b"Vpk4.p0.\xfc\n")
                .count(),
            1,
            "fixture must contain the protocol-0 raw Latin-1 byte for ü: {payload:?}"
        );
        let parsed = parse_message(payload).unwrap();
        assert_eq!(
            parsed,
            vec![PickleSeries {
                name: "pk4.p0.ü".as_bytes().to_vec(),
                points: vec![(100, 1.5)],
            }]
        );
        assert_ne!(parsed[0].name, "pk4.p0.\u{fffd}".as_bytes());
    }

    /// Protocol 2 and later encode metric names as UTF-8, so non-ASCII names
    /// match the oracle rather than hitting the protocol-0 Latin-1 difference.
    #[test]
    fn decodes_protocol_two_and_four_utf8_unicode_names() {
        let fixtures: [&[u8]; 2] = [
            include_bytes!("../testdata/pickle_protocol2_unicode.bin"),
            include_bytes!("../testdata/pickle_protocol4_unicode.bin"),
        ];
        for payload in fixtures {
            let parsed = parse_message(payload).unwrap();
            assert_eq!(
                parsed,
                vec![PickleSeries {
                    name: "pk4.ü.ñame".as_bytes().to_vec(),
                    points: vec![(100, 1.5)],
                }]
            );
        }
    }

    #[test]
    fn handles_multi_point_series_and_consecutive_merges() {
        let parsed = parse_message(include_bytes!("../testdata/pickle_multi.bin")).unwrap();
        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[0].name, b"a.b");
        assert_eq!(parsed[0].points, vec![(100, 1.0), (160, 2.0)]);
        assert_eq!(parsed[1].name, b"c.d");
        assert_eq!(parsed[1].points, vec![(100, 3.0)]);
        assert_eq!(parsed[2].name, b"a.b");
        assert_eq!(parsed[2].points, vec![(220, 4.0)]);

        // Top-level tuples are accepted just like lists.
        let parsed = parse_message(include_bytes!("../testdata/pickle_tuple_top.bin")).unwrap();
        assert_eq!(parsed[0].name, b"a.b");
        assert_eq!(parsed[0].points, vec![(100, 1.0)]);
    }

    #[test]
    fn fixes_negative_integers_and_accepts_numeric_strings() {
        // Negative timestamps are rejected rather than wrapping to uint32.
        let negative_timestamp = b"\x80\x02]\x94(X\x03\x00\x00\x00a.bJ\xff\xff\xff\xffG@\x00\x00\x00\x00\x00\x00\x00\x86\x86.";
        assert!(parse_message(negative_timestamp).is_err());

        // Negative integer values stay negative instead of becoming 2^32 - 1.
        let parsed = parse_message(include_bytes!("../testdata/pickle_negative.bin")).unwrap();
        assert_eq!(parsed[0].points, vec![(100, -1.5), (100, -1.0)]);

        let parsed =
            parse_message(include_bytes!("../testdata/pickle_string_numbers.bin")).unwrap();
        assert_eq!(parsed[0].points, vec![(100, 2.5)]);
    }

    #[test]
    fn skips_nan_and_infinity_and_rejects_bad_shapes() {
        let parsed = parse_message(include_bytes!("../testdata/pickle_skips.bin")).unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].name, b"inf");
        assert_eq!(parsed[0].points, vec![(100, 1.0)]);
        assert_eq!(parsed[1].name, b"ok");
        assert_eq!(parsed[1].points, vec![(100, 2.0)]);

        assert!(
            parse_message(include_bytes!("../testdata/pickle_empty.bin"))
                .unwrap()
                .is_empty()
        );
        assert!(parse_message(include_bytes!("../testdata/pickle_bytes_name.bin")).is_err());
        assert!(parse_message(include_bytes!("../testdata/pickle_bool.bin")).is_err());
        assert!(parse_message(include_bytes!("../testdata/pickle_future.bin")).is_err());
    }

    #[derive(Clone, Copy)]
    enum Scalar {
        Int(i128),
        Float(f64),
    }

    fn minimal_signed_bytes(value: i128) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut remaining = value;
        loop {
            bytes.push((remaining & 0xff) as u8);
            remaining >>= 8;
            let sign_set = bytes.last().is_some_and(|byte| byte & 0x80 != 0);
            if (remaining == 0 && !sign_set) || (remaining == -1 && sign_set) {
                return bytes;
            }
        }
    }

    fn push_test_scalar(out: &mut Vec<u8>, scalar: Scalar) {
        match scalar {
            Scalar::Int(value) => {
                if let Ok(value) = i32::try_from(value) {
                    out.push(b'J');
                    out.extend_from_slice(&value.to_le_bytes());
                } else {
                    let bytes = minimal_signed_bytes(value);
                    assert!(bytes.len() <= 16, "test helper only encodes i128");
                    out.push(0x8a);
                    out.push(bytes.len() as u8);
                    out.extend_from_slice(&bytes);
                }
            }
            Scalar::Float(value) => {
                out.push(b'G');
                out.extend_from_slice(&value.to_bits().to_be_bytes());
            }
        }
    }

    fn encode_protocol2_point(name: &str, timestamp: Scalar, value: Scalar) -> Vec<u8> {
        let mut out = vec![0x80, 2, b']', b'('];
        out.push(b'X');
        out.extend_from_slice(&(name.len() as u32).to_le_bytes());
        out.extend_from_slice(name.as_bytes());
        out.push(b'(');
        push_test_scalar(&mut out, timestamp);
        push_test_scalar(&mut out, value);
        out.extend_from_slice(b"tt");
        out.push(b'a');
        out.push(b'.');
        out
    }

    #[test]
    fn pins_big_integer_value_deviations() {
        // Chosen behavior (DEF-005): Python integers outside int64 keep their
        // arithmetic value up to f64 rounding instead of the oracle's int64
        // wrap/truncation. Update this test and the README deliberate-deviation
        // record together if the behavior changes.
        let cases: [(&str, i128, f64); 5] = [
            ("deliberate.pk.val.pos63", 1i128 << 63, 9.223372036854776e18),
            (
                "deliberate.pk.val.pos64m1",
                (1i128 << 64) - 1,
                1.8446744073709552e19,
            ),
            (
                "deliberate.pk.val.pos64",
                1i128 << 64,
                1.8446744073709552e19,
            ),
            (
                "deliberate.pk.val.pos100",
                1i128 << 100,
                1.2676506002282294e30,
            ),
            (
                "deliberate.pk.val.neg100",
                -(1i128 << 100),
                -1.2676506002282294e30,
            ),
        ];
        for (name, raw, expected) in cases {
            assert_eq!(raw as f64, expected, "{name}: expected f64 value drifted");
            let payload = encode_protocol2_point(name, Scalar::Int(100), Scalar::Int(raw));
            let parsed = parse_message(&payload).unwrap_or_else(|error| panic!("{name}: {error}"));
            assert_eq!(parsed.len(), 1, "{name}");
            assert_eq!(parsed[0].name, name.as_bytes(), "{name}");
            assert_eq!(parsed[0].points.len(), 1, "{name}");
            assert_eq!(parsed[0].points[0].0, 100, "{name}");
            assert_eq!(
                parsed[0].points[0].1.to_bits(),
                expected.to_bits(),
                "{name}"
            );
        }
    }

    #[test]
    fn rejects_big_integer_timestamps_outside_retention_domain() {
        // Chosen behavior (DEF-005): timestamps outside 0..=u32::MAX reject the
        // whole frame instead of wrapping into retention like the oracle.
        let base = 1_797_618_600i64;
        for (name, huge) in [
            (
                "deliberate.pk.ts.huge64",
                (1i128 << 64) + i128::from(base - 60),
            ),
            (
                "deliberate.pk.ts.big100",
                (1i128 << 100) + i128::from(base - 60),
            ),
        ] {
            let payload = encode_protocol2_point(name, Scalar::Int(huge), Scalar::Float(4.5));
            assert_eq!(
                parse_message(&payload).unwrap_err(),
                "bad pickle message",
                "{name}"
            );
        }

        let control = encode_protocol2_point(
            "deliberate.pk.ts.control",
            Scalar::Int(i128::from(base - 60)),
            Scalar::Float(4.5),
        );
        let parsed = parse_message(&control).unwrap();
        assert_eq!(parsed[0].points, vec![(base - 60, 4.5)]);
    }

    #[test]
    fn frame_reader_matches_length_prefix_semantics() {
        let mut framed = vec![0, 0, 0, 5];
        framed.extend_from_slice(b"hello");
        let mut cursor = std::io::Cursor::new(framed);
        let frame = read_frame(&mut cursor, 10).unwrap().unwrap();
        assert_eq!(frame, b"hello");
        assert!(read_frame(&mut cursor, 10).unwrap().is_none());

        let oversized = std::io::Cursor::new(vec![0, 0, 0, 11]);
        assert!(matches!(
            read_frame(&mut &oversized.get_ref()[..], 10),
            Err(FrameReadError::TooLarge { .. })
        ));
        let truncated = std::io::Cursor::new(vec![0, 0, 0, 5, b'a']);
        assert!(matches!(
            read_frame(&mut &truncated.get_ref()[..], 10),
            Err(FrameReadError::Truncated)
        ));
    }
}
