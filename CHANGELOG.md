# Changelog

All notable changes to `go-carbon-rs` are recorded here. This project follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and uses
`vMAJOR.MINOR.PATCH` release tags that match the workspace version. New changes
go under `## [Unreleased]` and move into a dated `## [X.Y.Z] - YYYY-MM-DD`
section before tagging.

## [Unreleased]

### Fixed

- Restore ingest CPU/line after the BRO-48/BRO-51 metric-name validation and
  BRO-204 cache-ordering work: canonical dotted metric names take a
  single-pass, allocation-free Whisper-path check, and the ordered cache index
  updates lazily before pops instead of on every ingested line (BRO-342).
- Select the performance regression baseline by environment class through
  `bench/baselines.json`, adding a GitHub-hosted ubuntu-24.04 x64 runner
  baseline alongside the pinned workstation baseline. Budgets are unchanged;
  the gate fails explicitly when no baseline matches the environment, and a
  negative CPU/line regression fixture keeps the 50% tolerance enforced
  (BRO-342).

## [0.1.0] - 2026-12-20

### Added

- Apply `[whisper] aggregation-file` (`storage-aggregation.conf`) for
  multi-archive schemas: match rules in file order, aggregate with
  `average`/`avg`, `sum`, `min`, `max`, or `last`, enforce `xFilesFactor` at
  go-whisper's `float32` boundary, cascade like go-whisper, and materialize
  lower-archive rows in ClickHouse `<table>_rollups` keyed by
  `(metric, step, timestamp)` with `ReplacingMergeTree(received_at)` and
  `FINAL`. An empty aggregation file uses the go-carbon default
  `average`/`0.5`; raw rows in `<table>` are unchanged.
- Oracle parity scenario `storage_aggregation_rollups` over a
  `storage-aggregation.conf` fixture, comparing raw and aggregated archive
  values with go-carbon v0.19.1; the latest run passes 11/11 in-contract
  scenarios, 3 documented deliberate differences, 0 unexpected differences.
- Lean model `ContractProofs/Aggregation.lean` for `DROP-STO-03` aggregation
  methods, `xFilesFactor` threshold, and cascade fixtures (model scope only;
  implementation refinement pending).

- Explicit exclusions and named warnings for accepted-but-inert go-carbon
  settings (BRO-32): `[carbonserver]` serving (delegated to `graphite-api-rs`),
  `[tags]` tagdb sync, Whisper persister options, `[common]` compatibility
  fields, `[dump]`, and `[[logging]]` now emit named warnings from startup and
  `-check-config` instead of being silently ignored; see
  `docs/adr/0001-inert-go-carbon-config-exclusions.md`.
- `[persister]` and `rewriter`/`rewriters` sections are rejected with named
  startup errors instead of a generic unknown-field error.
- Apply `[whisper] aggregation-file` (`storage-aggregation.conf`) for
  multi-archive schemas: match rules in file order, aggregate with
  `average`/`avg`, `sum`, `min`, `max`, or `last`, enforce `xFilesFactor` at
  go-whisper's `float32` boundary, cascade like go-whisper, and materialize
  lower-archive rows in ClickHouse `<table>_rollups` keyed by
  `(metric, step, timestamp)` with `ReplacingMergeTree(received_at)` and
  `FINAL`. An empty aggregation file uses the go-carbon default
  `average`/`0.5`; raw rows in `<table>` are unchanged.
- Oracle parity scenario `storage_aggregation_rollups` over a
  `storage-aggregation.conf` fixture, comparing raw and aggregated archive
  values with go-carbon v0.19.1: 10/10 in-contract scenarios pass, 3 documented
  deliberate differences, 0 unexpected differences.
- Protocol-0 non-ASCII pickle metric-name behavior (DEF-008, BRO-60): documented
  as a deliberate deviation and pinned by the `pickle_protocol0_unicode_metric_name`
  parity scenario, protocol-0/2/4 unicode fixtures, and unit tests
  `decodes_protocol_zero_latin1_unicode_name_as_utf8` and
  `decodes_protocol_two_and_four_utf8_unicode_names`. Raw Latin-1 `Vpk4.p0.\xfc\n`
  decodes to `pk4.p0.ü`, whereas pinned go-carbon v0.19.1 stores U+FFFD; protocol
  2+ UTF-8 names match the oracle. No proof-status upgrade.
- Lean model `ContractProofs/Aggregation.lean` for `DROP-STO-03` aggregation
  methods, `xFilesFactor` threshold, and cascade fixtures (model scope only;
  implementation refinement pending).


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

### Changed

- Metric names containing invalid UTF-8 bytes are rejected and dropped as an
  out-of-domain input (DEF-007): ClickHouse `String` columns and the Graphite
  HTTP/JSON query API are UTF-8, so raw non-UTF-8 names are never stored even
  though the pinned oracle writes raw-byte Whisper files. Drops are exposed by
  the named `brownfield_ingest_points_rejected_total{reason="invalid_name"}`
  counter instead of the generic `invalid` series, and plaintext/pickle
  regression tests pin the behavior. NUL-byte and over-long names refused by
  the oracle's Whisper writer remain dropped alike.
- `/readyz` is now write-aware instead of a `SELECT 1` ping: it returns `503`
  with a reason while ClickHouse schema preparation is pending, while the last
  flush is failing (for example wrong table, permissions, or disk errors), or
  when the configured table probe fails, and recovers automatically after the
  next successful flush (BRO-52). The Prometheus HTTP server now starts before
  schema preparation, startup retry logging is throttled (attempts 10, 20,
  ...), and regression tests cover the false-green `SELECT 1` succeeds /
  `INSERT` fails case.
- Documented carbonlink recent-point cache queries as out of scope
  (`docs/adr/0001-carbonlink-out-of-scope.md`); `[carbonlink] enabled = true`
  now fails configuration validation and startup with the named
  `carbonlink.enabled` error, while disabled sections remain accepted for
  reference-config compatibility. Recent points are read by `graphite-api-rs`
  directly from ClickHouse, bounded by `[clickhouse] flush-interval` (default 1s).
- Drop-in compatibility contract bumped to v0.2.0 with the `DROP-STO-03`
  storage-aggregation clause; the old `multi_archive_rollups` deliberate
  difference is closed.


- CI quality-gate parity (BRO-216): stack checkouts in `.github/workflows/ci.yml`
  and the reusable release workflow caller in `.github/workflows/release.yml`
  are pinned to the fixed `graphite-rs-stack` commit
  `288f5bb121dcafa59b10f9b1547309d2bcfe6be9` instead of `main`; `deny.toml`
  plus a `cargo-deny` CI step check advisories, licences, bans and sources; and
  a `container-smoke` job builds the image with the stack's
  `docker/go-carbon-rs.Dockerfile` and runs `scripts/container_smoke.sh`
  against ClickHouse. No proof or capability claim changes.

- Metric names containing invalid UTF-8 bytes are rejected and dropped as an
  out-of-domain input (DEF-007): ClickHouse `String` columns and the Graphite
  HTTP/JSON query API are UTF-8, so raw non-UTF-8 names are never stored even
  though the pinned oracle writes raw-byte Whisper files. Drops are exposed by
  the named `brownfield_ingest_points_rejected_total{reason="invalid_name"}`
  counter instead of the generic `invalid` series, and plaintext/pickle
  regression tests pin the behavior. NUL-byte and over-long names refused by
  the oracle's Whisper writer remain dropped alike.

- Document pickle big-integer coercion divergences (DEF-005) as deliberate
  deviations: Python integer values decoded within the subject's `i128` range
  preserve their arithmetic value (nearest `f64`) instead of the oracle's
  int64 wrap/truncation, and integer timestamps outside `0..=u32::MAX` reject
  the whole frame instead of wrapping into retention. Added seven oracle
  parity deliberate scenarios (`pickle_bigint_value_2p63`,
  `pickle_bigint_value_2p64m1`, `pickle_bigint_value_2p64`,
  `pickle_bigint_value_2p100`, `pickle_bigint_value_neg2p100`,
  `pickle_bigint_timestamp_2p64`, `pickle_bigint_timestamp_2p100`) with
  subject-behavior expectations, plus unit tests
  `pins_big_integer_value_deviations` and
  `rejects_big_integer_timestamps_outside_retention_domain`. Parity result:
  10/10 in-contract scenarios pass, 10 documented deliberate differences,
  0 unexpected differences.
- `/readyz` is now write-aware instead of a `SELECT 1` ping: it returns `503`
  with a reason while ClickHouse schema preparation is pending, while the last
  flush is failing (for example wrong table, permissions, or disk errors), or
  when the configured table probe fails, and recovers automatically after the
  next successful flush (BRO-52). The Prometheus HTTP server now starts before
  schema preparation, startup retry logging is throttled (attempts 10, 20,
  ...), and regression tests cover the false-green `SELECT 1` succeeds /
  `INSERT` fails case.
- Documented carbonlink recent-point cache queries as out of scope
  (`docs/adr/0001-carbonlink-out-of-scope.md`); `[carbonlink] enabled = true`
  now fails configuration validation and startup with the named
  `carbonlink.enabled` error, while disabled sections remain accepted for
  reference-config compatibility. Recent points are read by `graphite-api-rs`
  directly from ClickHouse, bounded by `[clickhouse] flush-interval` (default 1s).
- Drop-in compatibility contract bumped to v0.2.0 with the `DROP-STO-03`
  storage-aggregation clause; the old `multi_archive_rollups` deliberate
  difference is closed.


### Fixed

- `write-strategy = "max"` (and `"sorted"`) now select the next series to flush
  through an incrementally maintained ordered index instead of scanning the
  full series map on every cache pop while holding the cache lock (DEF-017,
  BRO-204). Pop ordering is unchanged: `max` remains longest series first with
  the same deterministic name tie-break, and `sorted` remains earliest first
  timestamp first with the same tie-break. A regression test asserts that
  popping never performs a full-map scan and that popped order matches the
  previous selector. Reproducing the 352,000-series / 1,408,000-point mock
  ClickHouse load that previously produced 293,759 `queue_full` rejections now
  accepts and writes all 1,408,000 points with `queue_full` = 0.

- `brownfield_ingest_points_accepted_total` now counts only points that passed
  receiver parse, pipeline validation, and cache insertion into the ClickHouse
  queue, matching the shared metrics contract (DEF-011). The increment moved
  from the TCP/UDP/pickle receivers into `Pipeline::add_batch`; pre-queue drops
  (`invalid_name`, `tags_normalize`, `cache_overflow`) no longer raise accepted
  and are counted only in `brownfield_ingest_points_rejected_total{reason=...}`.
  Post-queue alignment and shutdown drops still count as accepted and are also
  recorded by rejection reason; actual writes remain in
  `brownfield_ingest_clickhouse_rows_written_total`. Regression tests pin
  invalid-UTF-8 plaintext/pickle drops, cache overflow, and a valid queued
  control.

- Untagged metric names now normalize to the identity Graphite exposes through
  go-carbon v0.19.1's Whisper path layout: empty dot segments collapse
  (`dotcase.a..b` -> `dotcase.a.b`, `dotcase...c` -> `dotcase.c`), a leading
  dot is dropped (`.qa.p.lead` -> `qa.p.lead`), literal `/` becomes `.`
  (`qa.p.slash/x` -> `qa.p.slash.x`), and a trailing dot is preserved
  (`dotcase.d..` -> `dotcase.d.`), with ClickHouse rows keyed by that name.
  Tagged metrics keep their canonical tagged name. Regression unit tests, a
  new `metric_name_normalization` parity scenario (11/11 in-contract pass),
  and the extended adversarial cache corpus (`name-edge-dot-segments`,
  `name-edge-leading-dot-and-slash`) cover BRO-51 and QA DEF-006; this
  restores `DROP-ING-01` / `cache.ingest.plaintext` to Tested (proof pending).

