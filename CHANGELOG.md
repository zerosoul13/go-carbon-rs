# Changelog

All notable changes to `go-carbon-rs` are recorded here. This project follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and uses
`vMAJOR.MINOR.PATCH` release tags that match the workspace version. New changes
go under `## [Unreleased]` and move into a dated `## [X.Y.Z] - YYYY-MM-DD`
section before tagging.

## [Unreleased]

### Changed

- Documented carbonlink recent-point cache queries as out of scope
  (`docs/adr/0001-carbonlink-out-of-scope.md`); `[carbonlink] enabled = true`
  now fails configuration validation and startup with the named
  `carbonlink.enabled` error, while disabled sections remain accepted for
  reference-config compatibility. Recent points are read by `graphite-api-rs`
  directly from ClickHouse, bounded by `[clickhouse] flush-interval` (default 1s).

## [0.1.0] - 2026-12-17

### Added

- Rust ingestion slice for `go-carbon` with classic TOML configuration parsing,
  Carbon plaintext TCP/UDP and pickle inputs, tag normalization, effective
  retention/future clipping, and ClickHouse `ReplacingMergeTree` writes.
- Black-box oracle parity harness (`crates/parity`) pinned to `go-carbon`
  v0.19.1 (`9a857e8fb988b2ca75d15669d789f617ab014328`): 9/9 in-contract
  scenarios pass, 4 deliberate differences documented in
  `reports/parity-report.json`.
- Shared Prometheus metric contract (`brownfield_ingest_*`), `/health`,
  `/healthz`, `/readyz`, metric smoke script, and CI gates.
- Golden-signal conformance evidence: combined Rust stack passes 16/16 starter
  signals in local evidence (`graphite-rs-stack/reports/local/go-carbon-rs.json`).
- Release gate integration: tag workflow
  `.github/workflows/release.yml` calls the shared
  `graphite-rs-stack/.github/workflows/component-release.yml` gate.
