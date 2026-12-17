//! Graphite `storage-schemas.conf` and `storage-aggregation.conf` parsing.

use std::collections::BTreeMap;

use regex::Regex;

const SECONDS: i64 = 1;
const MINUTES: i64 = 60;
const HOURS: i64 = 3600;
const DAYS: i64 = 86400;
const WEEKS: i64 = 86400 * 7;
const YEARS: i64 = 86400 * 365;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Retention {
    pub seconds_per_point: i64,
    pub points: i64,
}

impl Retention {
    pub fn max_retention(&self) -> i64 {
        self.seconds_per_point.saturating_mul(self.points)
    }
}

#[derive(Clone, Debug)]
pub struct Schema {
    pub name: String,
    pub pattern_source: String,
    pub pattern: Regex,
    pub retentions: Vec<Retention>,
    pub priority: i64,
    pub compressed: Option<bool>,
    pub migration: Option<bool>,
    pub file_index: usize,
}

impl Schema {
    pub fn max_retention(&self) -> i64 {
        self.retentions
            .last()
            .map(Retention::max_retention)
            .unwrap_or(0)
    }

    /// The archive a point written at `now` lands in. This follows go-whisper's
    /// `UpdateMany`: archives are ordered by precision and the first one whose
    /// retention covers the point receives it.
    pub fn archive_for(&self, timestamp: i64, now: i64) -> Option<&Retention> {
        let age = now.saturating_sub(timestamp);
        self.retentions
            .iter()
            .find(|retention| retention.max_retention() >= age)
    }
}

#[derive(Clone, Debug, Default)]
pub struct Schemas {
    pub list: Vec<Schema>,
}

impl Schemas {
    pub fn parse(text: &str) -> Result<Self, String> {
        let sections = parse_ini(text)?;
        let mut list = Vec::new();
        for (index, section) in sections.into_iter().enumerate() {
            let name = section.get("name").cloned().unwrap_or_default();
            let pattern_source = section.get("pattern").cloned().unwrap_or_default();
            if pattern_source.is_empty() {
                return Err(format!("[persister] Empty pattern for [{name}]"));
            }
            let pattern = Regex::new(&pattern_source).map_err(|error| {
                format!(
                    "[persister] Failed to parse pattern {pattern_source:?} for [{name}]: {error}"
                )
            })?;
            let retention_str = section.get("retentions").cloned().unwrap_or_default();
            let mut retentions = parse_retention_defs(&retention_str).map_err(|error| {
                format!(
                    "[persister] Failed to parse retentions {retention_str:?} for [{name}]: {error}"
                )
            })?;
            retentions.sort_by_key(|r| r.seconds_per_point);
            validate_retentions(&retentions).map_err(|error| {
                format!("[persister] Failed to validate retentions for [{name}]: {error}")
            })?;
            let priority = match section.get("priority") {
                Some(value) if !value.is_empty() => value.parse::<i64>().map_err(|error| {
                    format!("[persister] Failed to parse priority {value:?} for [{name}]: {error}")
                })?,
                _ => 0,
            };
            let compressed = match section.get("compressed").map(String::as_str) {
                None => None,
                Some("true") => Some(true),
                Some("false") => Some(false),
                Some(other) => {
                    return Err(format!(
                        "[persister] Failed to parse compressed {other:?} for [{name}]: unknown value, please use true/false"
                    ));
                }
            };
            let migration = section.get("migration").map(|value| value == "true");
            list.push(Schema {
                name,
                pattern_source,
                pattern,
                retentions,
                priority,
                compressed,
                migration,
                file_index: index,
            });
        }
        // `priority` wins, ties keep file order (go-carbon encodes file order in low bits).
        list.sort_by(|left, right| {
            right
                .priority
                .cmp(&left.priority)
                .then(left.file_index.cmp(&right.file_index))
        });
        Ok(Self { list })
    }

    pub fn read(path: &str) -> Result<Self, String> {
        let body = std::fs::read_to_string(path)
            .map_err(|error| format!("cannot read schemas-file {path:?}: {error}"))?;
        Self::parse(&body)
    }

    pub fn match_metric(&self, metric: &str) -> Option<&Schema> {
        self.list
            .iter()
            .find(|schema| schema.pattern.is_match(metric))
    }
}

/// Go's `mod` (Python-style modulo).
pub fn go_mod(a: i64, b: i64) -> i64 {
    a - b * (a as f64 / b as f64).floor() as i64
}

/// Parses a `storage-aggregation.conf` file with the same validation as go-carbon.
/// The values are not applied because this slice does not roll up archives.
pub fn validate_aggregation(text: &str) -> Result<(), String> {
    let sections = parse_ini(text)?;
    for section in sections {
        let name = section.get("name").cloned().unwrap_or_default();
        let pattern = section.get("pattern").cloned().unwrap_or_default();
        Regex::new(&pattern).map_err(|error| {
            format!("failed to parse pattern {pattern:?} for [{name}]: {error}")
        })?;
        let xff = section.get("xfilesfactor").cloned().unwrap_or_default();
        xff.parse::<f64>()
            .map_err(|error| format!("failed to parse xFilesFactor {xff:?} in {name}: {error}"))?;
        let method = section
            .get("aggregationmethod")
            .cloned()
            .unwrap_or_default();
        match method.as_str() {
            "average" | "avg" | "sum" | "last" | "max" | "min" => {}
            other => {
                return Err(format!(
                    "unknown aggregation method '{other}' in section '{name}'"
                ));
            }
        }
    }
    Ok(())
}

pub fn parse_ini(text: &str) -> Result<Vec<BTreeMap<String, String>>, String> {
    let mut config: Vec<BTreeMap<String, String>> = Vec::new();
    let mut section: Option<BTreeMap<String, String>> = None;
    for (number, raw) in text.split('\n').enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with(';') || line.starts_with('#') {
            continue;
        }
        if line.starts_with('[') {
            if !line.ends_with(']') {
                return Err(format!("line {}: unfinished section name", number + 1));
            }
            let name = line[1..line.len() - 1].trim();
            if name.is_empty() {
                return Err(format!("line {}: empty section name", number + 1));
            }
            if let Some(previous) = section.take() {
                config.push(previous);
            }
            let mut map = BTreeMap::new();
            map.insert("name".to_string(), name.to_string());
            section = Some(map);
            continue;
        }
        let Some(current) = section.as_mut() else {
            return Err(format!("line {}: config section not found", number + 1));
        };
        let Some((key, value)) = line.split_once('=') else {
            return Err(format!("line {}: key = value not found", number + 1));
        };
        let key = key.trim().to_ascii_lowercase();
        if key.is_empty() {
            return Err(format!("line {}: key is empty", number + 1));
        }
        let value = value.trim().trim_matches(['"', '\'']);
        current.insert(key, value.to_string());
    }
    if let Some(current) = section {
        config.push(current);
    }
    Ok(config)
}

pub fn parse_retention_defs(defs: &str) -> Result<Vec<Retention>, String> {
    let mut out = Vec::new();
    for definition in defs.split(',') {
        let definition = definition.trim();
        let parts: Vec<&str> = definition.split(':').collect();
        if parts.len() != 2 {
            return Err(format!("bad retentions spec {definition:?}"));
        }
        if let (Ok(precision), Ok(points)) = (parts[0].parse::<i64>(), parts[1].parse::<i64>()) {
            out.push(Retention {
                seconds_per_point: precision,
                points,
            });
            continue;
        }
        let precision = parse_retention_part(parts[0])
            .map_err(|error| format!("failed to parse precision: {error}"))?;
        if precision == 0 {
            return Err(format!(
                "failed to parse precision: precision must be non-zero in {definition:?}"
            ));
        }
        let points_seconds = parse_retention_part(parts[1])
            .map_err(|error| format!("failed to parse points: {error}"))?;
        out.push(Retention {
            seconds_per_point: precision,
            points: points_seconds / precision,
        });
    }
    Ok(out)
}

fn parse_retention_part(part: &str) -> Result<i64, String> {
    if let Ok(value) = part.parse::<i64>() {
        return Ok(value);
    }
    let re = Regex::new(r"^(\d+)([smhdwy]+)$").unwrap();
    let Some(captures) = re.captures(part) else {
        return Err(part.to_string());
    };
    let value: i64 = captures[1]
        .parse()
        .map_err(|_| format!("cannot parse {part:?} as int"))?;
    let multiplier = unit_multiplier(&captures[2])?;
    Ok(multiplier * value)
}

fn unit_multiplier(unit: &str) -> Result<i64, String> {
    if unit.starts_with('s') {
        Ok(SECONDS)
    } else if unit.starts_with('m') {
        Ok(MINUTES)
    } else if unit.starts_with('h') {
        Ok(HOURS)
    } else if unit.starts_with('d') {
        Ok(DAYS)
    } else if unit.starts_with('w') {
        Ok(WEEKS)
    } else if unit.starts_with('y') {
        Ok(YEARS)
    } else {
        Err(format!("invalid unit multiplier [{unit}]"))
    }
}

pub fn validate_retentions(retentions: &[Retention]) -> Result<(), String> {
    if retentions.is_empty() {
        return Err("no retentions".into());
    }
    for (index, retention) in retentions.iter().enumerate() {
        if retention.seconds_per_point <= 0 || retention.points <= 0 {
            return Err(format!(
                "invalid retention at archive {index}: {} points of {}s",
                retention.points, retention.seconds_per_point
            ));
        }
        let Some(next) = retentions.get(index + 1) else {
            break;
        };
        if retention.seconds_per_point >= next.seconds_per_point {
            return Err(format!(
                "a whisper database may not be configured having two archives with the same precision (archive{index}: {}s:{}, archive{}: {}s:{})",
                retention.seconds_per_point,
                retention.points,
                index + 1,
                next.seconds_per_point,
                next.points
            ));
        }
        if go_mod(next.seconds_per_point, retention.seconds_per_point) != 0 {
            return Err(format!(
                "higher precision archives' precision must evenly divide all lower precision archives' precision (archive{index}: {}s, archive{}: {}s)",
                retention.seconds_per_point,
                index + 1,
                next.seconds_per_point
            ));
        }
        if retention.max_retention() >= next.max_retention() {
            return Err(format!(
                "lower precision archives must cover larger time intervals than higher precision archives (archive{index}: {} seconds, archive{}: {} seconds)",
                retention.max_retention(),
                index + 1,
                next.max_retention()
            ));
        }
        if retention.points < next.seconds_per_point / retention.seconds_per_point {
            return Err(format!(
                "each archive must have at least enough points to consolidate to the next archive (archive{} consolidates {} of archive{index}'s points but it has only {} total points)",
                index + 1,
                next.seconds_per_point / retention.seconds_per_point,
                retention.points
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_retention_formats() {
        let r = parse_retention_defs("60s:30d,1h:5y").unwrap();
        assert_eq!(
            r[0],
            Retention {
                seconds_per_point: 60,
                points: 43200
            }
        );
        assert_eq!(r[1].seconds_per_point, 3600);
        assert_eq!(r[1].points, 43800);
        assert_eq!(r[1].max_retention(), 157_680_000);
        let old = parse_retention_defs("60:43200,3600:43800").unwrap();
        assert_eq!(old[0].points, 43200);
        assert_eq!(old[1].points, 43800);
    }

    #[test]
    fn validates_like_whisper() {
        assert!(parse_retention_defs("60s:1d,1h:30d").is_ok());
        assert!(validate_retentions(&parse_retention_defs("60s:1d,30s:2d").unwrap()).is_err());
        assert!(validate_retentions(&parse_retention_defs("60s:1d,90s:2d").unwrap()).is_err());
        assert!(validate_retentions(&parse_retention_defs("60s:1d,1h:1d").unwrap()).is_err());
    }

    #[test]
    fn parses_and_sorts_schemas() {
        let text = r#"
[low]
pattern = ^low\.
priority = 10
retentions = 60s:1d

[default]
pattern = .*
retentions = 10s:1h
"#;
        let schemas = Schemas::parse(text).unwrap();
        assert_eq!(schemas.match_metric("low.a").unwrap().name, "low");
        assert_eq!(schemas.match_metric("other.a").unwrap().name, "default");
        let schema = schemas.match_metric("a.b").unwrap();
        assert_eq!(
            schema.archive_for(1000, 1000).unwrap().seconds_per_point,
            10
        );
        assert_eq!(go_mod(-5, 60), 55);
    }
}
