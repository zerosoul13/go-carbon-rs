//! Pure configuration validation decisions for the go-carbon drop-in contract.
//!
//! This dependency-free crate is the mechanically translated pure core for
//! `DROP-CFG-02` (unsupported cache write strategy rejection). TOML parsing,
//! diagnostic formatting, and validation ordering stay in the `go-carbon-rs`
//! crate; the accept/reject decision and the contract diagnostic fragments
//! live here so Charon/Aeneas can translate them to Lean.

/// Structured diagnostic for a rejected `[cache] write-strategy` value.
pub struct WriteStrategyDiagnostic {
    /// Stable error key; contains the contract fragment `write-strategy`.
    pub key: &'static str,
    /// Required diagnostic phrase; contains the contract fragment `support only`.
    pub hint: &'static str,
}

/// Validate the configured cache write strategy.
///
/// `"max"`, `"sorted"`, and `"noop"` are supported. Any other value is
/// rejected with diagnostics that carry the `DROP-CFG-02` contract fragments.
pub fn check_write_strategy(strategy: &str) -> Result<(), WriteStrategyDiagnostic> {
    match strategy {
        "max" | "sorted" | "noop" => Ok(()),
        _ => Err(WriteStrategyDiagnostic {
            key: "cache.write-strategy",
            hint: "support only",
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_the_three_supported_strategies() {
        for strategy in ["max", "sorted", "noop"] {
            assert!(check_write_strategy(strategy).is_ok(), "{strategy}");
        }
    }

    #[test]
    fn rejects_unsupported_strategies_with_contract_diagnostic_fragments() {
        for strategy in ["bogus", "", "MAX", " max", "sorted "] {
            let diagnostic = match check_write_strategy(strategy) {
                Ok(()) => panic!("{strategy:?} must be rejected"),
                Err(diagnostic) => diagnostic,
            };
            assert!(
                diagnostic.key.to_lowercase().contains("write-strategy"),
                "{}",
                diagnostic.key
            );
            assert!(
                diagnostic.hint.to_lowercase().contains("support only"),
                "{}",
                diagnostic.hint
            );
        }
    }
}
// BRO-233 red-path demo: Rust change without refreshed Lean refinement hash
