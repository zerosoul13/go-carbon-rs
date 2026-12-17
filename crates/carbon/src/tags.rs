//! Tagged metric normalization, matching go-carbon's `tags.Normalize` byte for byte.

fn key_end(segment: &str) -> usize {
    segment.find('=').map_or(segment.len(), |p| p + 1)
}

fn by_key(left: &str, right: &str) -> std::cmp::Ordering {
    left[..key_end(left)].cmp(&right[..key_end(right)])
}

/// Normalizes a tagged metric path. The deduplication loop deliberately mirrors upstream's
/// index arithmetic, including which duplicate wins (the last one in sorted order).
pub fn normalize(metric: &str) -> Result<String, String> {
    if !metric.contains(';') {
        return Ok(metric.to_string());
    }
    let mut parts: Vec<String> = metric.split(';').map(str::to_string).collect();
    if parts[0].is_empty() {
        return Err(format!("cannot parse path {metric:?}, no metric found"));
    }
    for segment in &parts[1..] {
        if segment.find('=').is_none_or(|p| p < 1) {
            return Err(format!(
                "cannot parse path {metric:?}, invalid segment {segment:?}"
            ));
        }
    }
    parts[1..].sort_by(|a, b| by_key(a, b));
    let mut to_delete = 0usize;
    let mut previous_key = String::new();
    for i in 1..parts.len() {
        if let Some(p) = parts[i].find('=')
            && p > 0
        {
            let key = parts[i][..p].to_string();
            if key == previous_key {
                to_delete += 1;
            } else {
                previous_key = key;
            }
            if to_delete > 0 {
                parts[i - to_delete] = parts[i].clone();
            }
        }
    }
    let keep = parts.len() - to_delete;
    Ok(parts[..keep].join(";"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_go_normalize_vectors() {
        let cases = [
            ("some.metric", "some.metric"),
            (
                "some.metric;tag1=value2;tag2=value.2;tag1=value3",
                "some.metric;tag1=value3;tag2=value.2",
            ),
            ("some.metric;k=a;k=_;k2=3;k=0;k=42", "some.metric;k2=3;k=42"),
            ("some.metric;c=1;b=2;a=3", "some.metric;a=3;b=2;c=1"),
            ("m;a=b;c=d;b=e", "m;a=b;b=e;c=d"),
            ("m;a=", "m;a="),
            ("m;a=b=c;c=d", "m;a=b=c;c=d"),
        ];
        for (input, expected) in cases {
            assert_eq!(normalize(input).unwrap(), expected, "{input}");
        }
        assert!(normalize(";a=b").is_err());
        assert!(normalize("m;noequals").is_err());
        assert!(normalize("m;=v").is_err());
    }
}
