//! `storage-aggregation.conf` parsing and go-whisper aggregate semantics.

use regex::Regex;

use crate::schemas::parse_ini;

pub const DEFAULT_XFF: f32 = 0.5;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggregationMethod {
    Average,
    Sum,
    Last,
    Max,
    Min,
}

impl AggregationMethod {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "average" | "avg" => Some(Self::Average),
            "sum" => Some(Self::Sum),
            "last" => Some(Self::Last),
            "max" => Some(Self::Max),
            "min" => Some(Self::Min),
            _ => None,
        }
    }

    /// Mirrors `aggregate` in go-whisper: average sums left to right from 0.0,
    /// last takes the newest value in ascending timestamp order, and max/min
    /// start from the first value and compare sequentially.
    pub fn aggregate(self, known_values: &[f64]) -> f64 {
        match self {
            Self::Average => sum(known_values) / known_values.len() as f64,
            Self::Sum => sum(known_values),
            Self::Last => known_values[known_values.len() - 1],
            Self::Max => {
                let mut max = known_values[0];
                for value in known_values {
                    if *value > max {
                        max = *value;
                    }
                }
                max
            }
            Self::Min => {
                let mut min = known_values[0];
                for value in known_values {
                    if *value < min {
                        min = *value;
                    }
                }
                min
            }
        }
    }
}

fn sum(values: &[f64]) -> f64 {
    let mut result = 0.0;
    for value in values {
        result += *value;
    }
    result
}

#[derive(Clone, Debug)]
pub struct AggregationRule {
    pub name: String,
    pub pattern_source: String,
    pub pattern: Option<Regex>,
    pub x_files_factor: f32,
    pub method: AggregationMethod,
    pub xff_migration: Option<bool>,
    pub aggregation_migration: Option<bool>,
}

impl AggregationRule {
    pub fn matches(&self, metric: &str) -> bool {
        self.pattern
            .as_ref()
            .is_some_and(|pattern| pattern.is_match(metric))
    }
}

#[derive(Clone, Debug)]
pub struct Aggregations {
    pub rules: Vec<AggregationRule>,
    pub default: AggregationRule,
}

impl Default for Aggregations {
    fn default() -> Self {
        Self {
            rules: Vec::new(),
            default: AggregationRule {
                name: "default".into(),
                pattern_source: String::new(),
                pattern: None,
                x_files_factor: DEFAULT_XFF,
                method: AggregationMethod::Average,
                xff_migration: None,
                aggregation_migration: None,
            },
        }
    }
}

impl Aggregations {
    pub fn parse(text: &str) -> Result<Self, String> {
        let sections = parse_ini(text)?;
        let mut rules = Vec::with_capacity(sections.len());
        for section in sections {
            let name = section.get("name").cloned().unwrap_or_default();
            let pattern_source = section.get("pattern").cloned().unwrap_or_default();
            let pattern = Regex::new(&pattern_source).map_err(|error| {
                format!("failed to parse pattern {pattern_source:?} for [{name}]: {error}")
            })?;
            let xff_text = section.get("xfilesfactor").cloned().unwrap_or_default();
            let xff = xff_text.parse::<f64>().map_err(|error| {
                format!("failed to parse xFilesFactor {xff_text:?} in {name}: {error}")
            })?;
            let method_text = section
                .get("aggregationmethod")
                .cloned()
                .unwrap_or_default();
            let method = AggregationMethod::parse(&method_text).ok_or_else(|| {
                format!("unknown aggregation method '{method_text}' in section '{name}'")
            })?;
            let xff_migration = section.get("xffmigration").map(|value| value == "true");
            let aggregation_migration = section
                .get("aggregationmethodmigration")
                .map(|value| value == "true");
            rules.push(AggregationRule {
                name,
                pattern_source,
                pattern: Some(pattern),
                x_files_factor: xff as f32,
                method,
                xff_migration,
                aggregation_migration,
            });
        }
        Ok(Self {
            rules,
            default: Self::default().default,
        })
    }

    pub fn read(path: &str) -> Result<Self, String> {
        let body = std::fs::read_to_string(path)
            .map_err(|error| format!("cannot read aggregation-file {path:?}: {error}"))?;
        Self::parse(&body)
    }

    pub fn match_metric(&self, metric: &str) -> &AggregationRule {
        self.rules
            .iter()
            .find(|rule| rule.matches(metric))
            .unwrap_or(&self.default)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_rules_in_file_order_and_method_aliases() {
        let text = r#"
[avg]
pattern = ^avg\.
xFilesFactor = 0.5
aggregationMethod = avg

[sum]
pattern = ^sum\.
xFilesFactor = 0.6
aggregationMethod = sum
"#;
        let aggregations = Aggregations::parse(text).unwrap();
        assert_eq!(aggregations.rules.len(), 2);
        assert_eq!(
            aggregations.match_metric("avg.host").method,
            AggregationMethod::Average
        );
        assert_eq!(
            aggregations.match_metric("sum.host").method,
            AggregationMethod::Sum
        );
        assert!((aggregations.match_metric("sum.host").x_files_factor - 0.6f32).abs() < 1e-7);
        let fallback = aggregations.match_metric("other.host");
        assert_eq!(fallback.name, "default");
        assert_eq!(fallback.method, AggregationMethod::Average);
        assert_eq!(fallback.x_files_factor, DEFAULT_XFF);
    }

    #[test]
    fn aggregates_like_go_whisper() {
        let values = [10.0, 20.0, 30.0, 40.0, 50.0];
        assert_eq!(AggregationMethod::Average.aggregate(&values), 30.0);
        assert_eq!(AggregationMethod::Sum.aggregate(&values), 150.0);
        assert_eq!(AggregationMethod::Last.aggregate(&values), 50.0);
        assert_eq!(AggregationMethod::Max.aggregate(&values), 50.0);
        assert_eq!(AggregationMethod::Min.aggregate(&values), 10.0);
    }

    #[test]
    fn rejects_unknown_method_and_bad_xff() {
        let error = Aggregations::parse(
            "[bad]\npattern = .*\nxFilesFactor = 0.5\naggregationMethod = median\n",
        )
        .unwrap_err();
        assert!(error.contains("unknown aggregation method 'median' in section 'bad'"));
        let error = Aggregations::parse(
            "[bad]\npattern = .*\nxFilesFactor = nope\naggregationMethod = avg\n",
        )
        .unwrap_err();
        assert!(error.contains("failed to parse xFilesFactor"));
    }
}
