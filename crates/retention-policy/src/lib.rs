//! Pure retention archive selection policy for the go-carbon drop-in.
//!
//! This dependency-free crate is the mechanically translated pure core for
//! `DROP-TIME-02` (retention). TOML/INI parsing, regex schema matching, and
//! ClickHouse batching stay in `go-carbon-rs`; the archive decision that
//! drops points older than every configured archive lives here so
//! Charon/Aeneas can translate it to Lean.

/// One Whisper-style retention archive (`seconds_per_point:points`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Retention {
    pub seconds_per_point: i64,
    pub points: i64,
}

impl Retention {
    /// Total retention in seconds, saturating on overflow like the original.
    pub fn max_retention(&self) -> i64 {
        self.seconds_per_point.saturating_mul(self.points)
    }
}

/// Rust `i64::saturating_sub` without relying on an external standard-library
/// model for the translated core.
fn saturating_sub(left: i64, right: i64) -> i64 {
    match left.checked_sub(right) {
        Some(value) => value,
        None => {
            if right < 0 {
                i64::MAX
            } else {
                i64::MIN
            }
        }
    }
}

/// The archive a point written at `now` lands in, following go-whisper's
/// `UpdateMany`: archives are ordered by precision and the first one whose
/// retention covers the point's age receives it. `None` means the point is
/// older than every configured archive and must be dropped.
pub fn archive_index_for(retentions: &[Retention], timestamp: i64, now: i64) -> Option<usize> {
    let age = saturating_sub(now, timestamp);
    let mut index = 0usize;
    while index < retentions.len() {
        if retentions[index].max_retention() >= age {
            return Some(index);
        }
        index += 1;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn retentions() -> [Retention; 3] {
        [
            Retention { seconds_per_point: 60, points: 10 },
            Retention { seconds_per_point: 300, points: 100 },
            Retention { seconds_per_point: 3600, points: 24 },
        ]
    }

    #[test]
    fn selects_first_archive_covering_the_age() {
        let rs = retentions();
        assert_eq!(archive_index_for(&rs, 1000 - 599, 1000), Some(0));
        assert_eq!(archive_index_for(&rs, 1000 - 600, 1000), Some(0));
        assert_eq!(archive_index_for(&rs, 1000 - 601, 1000), Some(1));
        assert_eq!(archive_index_for(&rs, 1000 - 30_000, 1000), Some(1));
        assert_eq!(archive_index_for(&rs, 1000 - 30_001, 1000), Some(2));
        assert_eq!(archive_index_for(&rs, 1000 - 86_400, 1000), Some(2));
        assert_eq!(archive_index_for(&rs, 1000 - 86_401, 1000), None);
    }

    #[test]
    fn future_points_use_the_first_archive() {
        let rs = retentions();
        assert_eq!(archive_index_for(&rs, 2_000, 1_000), Some(0));
        assert_eq!(archive_index_for(&[], 2_000, 1_000), None);
    }

    #[test]
    fn saturating_age_and_retention_edges() {
        let rs = [Retention { seconds_per_point: i64::MAX, points: 2 }];
        assert_eq!(rs[0].max_retention(), i64::MAX);
        assert_eq!(archive_index_for(&rs, i64::MIN, i64::MAX), Some(0));
        assert_eq!(archive_index_for(&rs, i64::MAX, i64::MIN), Some(0));
        assert_eq!(Retention { seconds_per_point: -2, points: i64::MIN }.max_retention(), i64::MAX);
        assert_eq!(Retention { seconds_per_point: 2, points: i64::MAX }.max_retention(), i64::MAX);
    }
}
