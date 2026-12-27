# go-carbon-rs

> **Status: `Partial slice`** — Oracle: `go-carbon` v`0.19.1` (`9a857e8fb988b2ca75d15669d789f617ab014328`). Proof last verified `2026-12-19`. Black-box parity and golden-signal conformance pass for the ingestion slice. `DROP-CFG-02` is **Proven drop-in** with a machine-checked Lean implementation-refinement proof tied to the Rust source hashes; all other Lean proofs cover the contract model only and their implementation refinement is unproven, so the component remains a Partial slice.

A Rust port of the [go-carbon](https://github.com/go-graphite/go-carbon) ingestion slice with ClickHouse as the storage backend. It accepts the classic go-carbon TOML configuration and the same Carbon plaintext and pickle inputs, enforces the configured Graphite retention/future policy, writes raw rows to ClickHouse (`ReplacingMergeTree(received_at)`, `FINAL` last-write-wins), and materializes `storage-aggregation.conf` rollups into `<table>_rollups` with go-whisper aggregation and `xFilesFactor` semantics. The in-contract Black-box parity and golden-signal conformance results below pass for the ingestion slice, and the Stack repository's Lean 4 proofs check the contract model. Implementation refinement (that this Rust code refines the Lean model) is Lean-proved for `DROP-CFG-02` only; all other Lean proofs cover the contract model only. Not yet run against real production traffic.

### Proof status vocabulary

Shared across the Brownfield component READMEs (README Proof Wall standard, BRO-10):

| Status | Meaning |
| --- | --- |
| **Proven drop-in** | Behaves as the pinned oracle does, backed by parity/conformance evidence **and** a Lean 4 implementation-refinement proof linking the Rust code to the contract model. |
| **Tested (proof pending)** | Parity/conformance evidence shows behaviour matches the pinned oracle; the Lean implementation-refinement proof is absent or partial. Model-only Lean is noted "model scope only". |
| **Partial** | Only part of the capability is implemented or matches, or evidence covers only a subset; open, tracked for closure. |
| **Gap** | In-contract capability that is missing or mismatched; open, tracked for closure. |
| **Out of scope** | Deliberately excluded from the drop-in claim, documented in an ADR or the drop-in contract §2. |

One row in this repository is currently **Proven drop-in**: `DROP-CFG-02` / `cache.config.write-strategy-rejection` (BRO-47), backed by a machine-checked Lean implementation-refinement proof tied to the Rust source hashes (verified 2026-12-18, matching the published VDC scorecard). All other in-scope rows remain **Tested (proof pending)** or **Partial**.

- Oracle pin: `go-graphite/go-carbon` **v0.19.1** (`9a857e8fb988b2ca75d15669d789f617ab014328`)
- Contract: [Drop-in compatibility contract v0.1.0](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md) (approved on BRO-1; `DROP-STO-03` added under BRO-30)
- Golden-signal suite and stack: [zerosoul13/graphite-rs-stack](https://github.com/zerosoul13/graphite-rs-stack)

## Verified Drop-in Coverage

The north star for the modernization is **Verified Drop-in Coverage (VDC)**: the
weighted share of catalogued, in-scope capabilities that are Proven drop-in.
This repository is the **cache** component of that score. **Current (2026-12-18):
2.2%** — 1 proven of 16 in-scope cache capabilities
(`cache.config.write-strategy-rejection`, BRO-47 `DROP-CFG-02` refinement proof)
plus 9 tested (including `cache.ingest.plaintext`, restored after BRO-51), 6 gap,
and 2 out-of-scope excluded. A capability counts only when it is implemented,
parity-tested, Lean-proven and README-visible.

See the [scorecard definition and movement rules](https://github.com/zerosoul13/carbon-relay-rs/blob/main/docs/scorecard/README.md)
and the [published baseline](https://github.com/zerosoul13/carbon-relay-rs/blob/main/docs/scorecard/scorecard.md).
Regenerate with `python3 docs/scorecard/vdc.py` (weekly, or on merge).

## Build, test, and run

Rust is pinned by `rust-toolchain.toml` (`1.95.0`). No network is needed for unit tests once dependencies are fetched.

```bash
cargo test --workspace --locked
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all -- --check
cargo build --release --locked --bin go-carbon-rs

target/release/go-carbon-rs -version
target/release/go-carbon-rs -config-print-default
target/release/go-carbon-rs -config /etc/go-carbon/go-carbon.conf -check-config
target/release/go-carbon-rs -config /etc/go-carbon/go-carbon.conf
```

Prometheus metric smoke check (contract names/labels/buckets plus a live workload; requires a running server and ClickHouse):

```bash
python3 scripts/metric_smoke.py --url http://127.0.0.1:9100/metrics --send 127.0.0.1:2003
```

Dependency advisory, licence, ban and source check (matches CI; uses `deny.toml`):

```bash
cargo deny check
```

Container smoke (builds the image from a fixed `graphite-rs-stack` checkout's
`docker/go-carbon-rs.Dockerfile` for this commit, runs it against ClickHouse,
and verifies `/readyz`, the Prometheus contract, plaintext ingest and stored
ClickHouse rows; requires Docker and a reachable ClickHouse):

```bash
docker build --build-arg GO_CARBON_RS_REF="$(git rev-parse HEAD)" \
  -f stack/docker/go-carbon-rs.Dockerfile -t go-carbon-rs:ci .
GO_CARBON_RS_IMAGE=go-carbon-rs:ci ./scripts/container_smoke.sh
```

### Oracle parity harness

Builds `go-carbon v0.19.1` plus a Whisper dump helper, runs the Go oracle and the Rust subject over identical TCP/UDP/pickle inputs, and compares Whisper contents with ClickHouse rows.

```bash
scripts/build-oracle.sh
cargo build --workspace --locked
target/debug/go-carbon-parity \
  --oracle-bin target/oracle/go-carbon \
  --subject-bin target/debug/go-carbon-rs \
  --whisperdump-bin target/oracle/whisperdump \
  --clickhouse-url http://127.0.0.1:8123 \
  --report reports/parity-report.json \
  --work-dir target/parity-work
```

Latest recorded run (commit recorded with `reports/parity-report.json`):

- **11/11 in-contract scenarios pass**, **11 documented deliberate-difference scenarios (12 metric-level differences)**, **0 unexpected differences**.
- In-contract: TCP/UDP plaintext, alignment/duplicates, future timestamp storage, pickle protocols 0–5, multi-series/merge, string/skip handling, tag normalization, metric-name normalization (`metric_name_normalization`: empty/leading-dot and slash names map to the Whisper-path identity Graphite exposes), invalid inputs and retention drops, and `storage_aggregation_rollups` (`storage-aggregation.conf` methods, `xFilesFactor`, raw rows, and materialized lower-archive rollups compared with the oracle's Whisper archives).
- Deliberate differences (all documented in the report):
  1. `pickle_negative_integer_value` — upstream `og-rek` decodes pickle `BININT -1` as `4294967295`; this port preserves `-1`.
  2. `pickle_negative_timestamp` — upstream wraps a negative timestamp to `uint32` and creates an empty Whisper file; this port rejects the frame and stores nothing.
  3. Pickle big-integer value coercion (DEF-005) — upstream `lomik/graphite-pickle` calls `big.Int.Int64()`, wrapping/truncating Python integers outside signed 64-bit before converting to `float64`; this port decodes Python integers into its `i128` value representation and converts them to the nearest `f64`, preserving their arithmetic value without 64-bit wrap/truncation. Pinned cases:
     - `pk.val.pos63` (`2**63`, parity `pickle_bigint_value_2p63`) — this port stores `9.223372036854776e18`; oracle stores `-9.223372036854776e18` (int64 wrap).
     - `pk.val.pos64m1` (`2**64 - 1`, parity `pickle_bigint_value_2p64m1`) — this port stores `1.8446744073709552e19`; oracle stores `-1.0`.
     - `pk.val.pos64` (`2**64`, parity `pickle_bigint_value_2p64`) — this port stores `1.8446744073709552e19`; oracle stores `0.0`.
     - `pk.val.pos100` (`2**100`, parity `pickle_bigint_value_2p100`) — this port stores `1.2676506002282294e30`; oracle stores `0.0`.
     - `pk.val.neg100` (`-2**100`, parity `pickle_bigint_value_neg2p100`) — this port stores `-1.2676506002282294e30`; oracle stores `0.0`.
     - Integers outside the decoder's `i128` representation are rejected as malformed rather than wrapped or truncated.
  4. Pickle huge integer timestamps (DEF-005) — upstream `Int64()` wraps an out-of-int64 timestamp into retention and stores a point; this port accepts integer timestamps only in `0..=u32::MAX` and rejects the whole frame, storing nothing. Pinned cases (`T` is the aligned in-retention test timestamp, `base - 60`):
     - `pk.ts.huge64` (`2**64 + T`, parity `pickle_bigint_timestamp_2p64`) — this port rejects the frame and stores no row; oracle stores the point at the wrapped in-retention time `T`.
     - `pk.ts.big100` (`2**100 + T`, parity `pickle_bigint_timestamp_2p100`) — this port rejects the frame and stores no row; oracle stores the point at the wrapped in-retention time `T`.
  5. `retention_boundary_upstream_quirk` — upstream `go-whisper` drops a whole batch when the oldest point is out of retention; this port keeps the in-retention points (for example, the new point survives).
  6. `pickle_protocol0_unicode_metric_name` — Python protocol 0's `UNICODE` (`V`) opcode writes non-ASCII characters as raw Latin-1 bytes (`Vpk4.p0.\xfc\n` for `ü`). This port decodes that byte to the original UTF-8 name `pk4.p0.ü` (U+00FC), while pinned go-carbon v0.19.1 (`og-rek`) replaces it with U+FFFD (`pk4.p0.�`). Protocol 2 and later carry UTF-8 names (`pk4.ü.ñame`) and match the oracle; see the compatibility matrix and the unit fixtures `crates/carbon/testdata/pickle_protocol0_unicode.bin`, `pickle_protocol2_unicode.bin`, and `pickle_protocol4_unicode.bin`. The mismatch is reported as two metric-level differences because the stored names differ.
- Out-of-domain exclusion (not an oracle parity scenario; [contract §6](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md#6-explicit-exclusions)): metric names containing invalid UTF-8 bytes are rejected and dropped with the named `invalid_name` rejection reason instead of storing raw bytes, because ClickHouse `String` columns and the Graphite HTTP/JSON query API are UTF-8. Regression tests cover plaintext (`qa.p.bad\xff`) and pickle (`pk.bad\xffx`) in [`crates/carbon/src/input.rs`](crates/carbon/src/input.rs).

### Golden-signal conformance (run from `graphite-rs-stack`)

The suite lives in the stack repository. With the stack Compose services up (or the equivalent native processes), run:

```bash
python3 -m conformance run --target targets/graphite-rs-stack.json --no-lifecycle --report reports/graphite-rs-stack.json
```

The concrete stack target uses profile `graphite-web` and claims `ingest.plaintext`, `ingest.pickle`, `render`, `tags`, `storage`, and `config.check`, so all 16 starter signals are applicable.

Local evidence captured on 2026-12-17 against this commit (`359b554`, code unchanged by later docs commits) plus `graphite-api-rs` `6d6d829b330051f73b4758966e71ad6b199f9474` and ClickHouse `27.1.1.490` (native processes on loopback; no container runtime in the sandbox):

```text
Summary: 16 passed, 0 failed, 0 errored, 0 skipped (16 total)
```

The report is committed at `reports/local/go-carbon-rs.json` in `graphite-rs-stack` (stack commit `70a3961`). The pinned reference run against go-carbon v0.19.1 + Graphite-web + Whisper is committed at `reports/local/reference-graphite-web.json` (15 passed, 0 failed, 1 skipped — `clickhouse-stored-values` is not applicable to Whisper).

## Benchmark and soak

Repeatable Go-vs-Rust ingest benchmarks, a retention/restart soak, and CI/
scheduled regression gates live in [`bench/`](bench/README.md). See
[`bench/README.md`](bench/README.md) for methodology, pinning, budgets and
caveats.

```bash
scripts/build-oracle.sh
cargo build --release --locked --bin go-carbon-rs
python3 bench/loadtest.py --runs 3 --clickhouse-url http://127.0.0.1:8123
python3 bench/soak.py --duration 180 --clickhouse-url http://127.0.0.1:8123
python3 bench/bench.py --clickhouse-url http://127.0.0.1:8123   # short CI gate
```

Published run (2026-12-17, commit `8b3ca3d`, AMD Ryzen 7 5700G, 16 CPUs,
kernel 6.18.58.1-microsoft-standard-WSL2, shared sandbox VM; ClickHouse
26.3.78.119 with its default `async_insert=1`; 3 alternating repeats pinned to
2 CPUs; deterministic `1s:4h` payload with full storage-delivery verification).
Values are medians; full methodology and min–max ranges are in
[`bench/results/latest.md`](bench/results/latest.md) and
[`bench/results/soak-latest.md`](bench/results/soak-latest.md).

| Scenario | Metric | Go oracle (Whisper) | Rust subject (ClickHouse) |
| --- | --- | --- | --- |
| steady (50k lines/s × 15s) | CPU µs/line | 3.25 | 0.88 (-72.9%) |
| | Peak RSS | 32.6 MB | 7.2 MB |
| | End-to-end stored lines/s | 45,966 | 49,556 |
| | ClickHouse write p50/p95 | n/a (Whisper) | 59 / 59 ms |
| throughput (1M lines closed-loop) | Send burst lines/s | 2,703,752 | 5,942,925 |
| | CPU µs/line | 0.81 | 0.57 (-29.6%) |
| | Peak RSS | 52.4 MB | 23.3 MB |
| | End-to-end stored lines/s | 500,971 | 127,506 |
| | ClickHouse write p50/p95 | n/a (Whisper) | 58 / 59 ms |

**Sink boundary:** the oracle persists to Whisper; the subject persists to
ClickHouse. CPU and peak RSS are ingest-process metrics and ClickHouse write
latency is subject-only; it is not a Go-vs-Rust latency comparison. On this
pinned ClickHouse image, `async_insert=1` with a 50 ms minimum busy timeout
accounts for the ~59 ms per-batch insert latency and limits the subject's
end-to-end burst throughput to ~127k lines/s (about 128 batches of 5,000 rows
× ~58 ms); the subject's accepted burst rate and CPU per line remain lower
cost than the oracle. No drop-in or performance claim beyond this measured
environment and configuration is made; the port remains **Partial — Tested
(proof pending)**.

**Cache flush ordering (DEF-017, BRO-204):** under the stack's default
`[cache] max-size = 1000000` and `write-strategy = "max"`, a 352,000-series /
1,408,000-point plaintext load against an instant mock ClickHouse previously
saturated the cache and rejected 293,759 points as `queue_full` with the pinned
build. The incrementally indexed build accepts and writes all 1,408,000 points
with `queue_full = 0`, draining in ~10 s; pop order and written rows are
unchanged, so no compatibility-matrix status or proof claim moves. This is
measured in the mock-ClickHouse harness, not a Go-oracle benchmark.

Soak (180 s at 10k lines/s = 1.8M lines, then 10 s / 100k post-restart):
**PASS** — 1,900,002 unique rows stored (all sent lines plus in-retention
probes), zero write errors, zero rejections except the two expected stale
retention probes, graceful restart exit 0 with row count unchanged, peak RSS
6.1 MB and RSS growth 0.6 MB. Assertions are in
[`bench/results/soak-latest.md`](bench/results/soak-latest.md).

Gates: `.github/workflows/ci.yml` runs the short Go-vs-Rust `bench/bench.py`
gate on PRs/pushes; `.github/workflows/bench.yml` runs weekly (and on
`workflow_dispatch`) the full benchmark against the environment-selected
baseline ([`bench/baselines.json`](bench/baselines.json): pinned workstation
`bench/results/baseline.json` for local runs, GitHub-hosted ubuntu-24.04 x64
runner `bench/results/baseline-ci.json` for CI) with `--gate` plus the soak,
publishing reports to the job summary and artifacts. Budgets and regression
tolerances are unchanged in [`bench/budgets.json`](bench/budgets.json); see
[`bench/README.md`](bench/README.md) for baseline selection and the negative
CPU/line regression fixture (`bench/fixtures/cpu_us_per_line_regression.json`).

## Configuration compatibility

Existing go-carbon TOML sections are parsed with `deny_unknown_fields` and kebab-case keys. The documented ClickHouse mapping is the `[clickhouse]` section (or `GO_CARBON_CLICKHOUSE_*` / `CLICKHOUSE_*` environment overrides); everything else keeps the classic go-carbon shape. Settings accepted for go-carbon compatibility that this ClickHouse-backed port excludes emit named warnings on stderr in both startup and `-check-config` (exit status unchanged); see [ADR 0001](docs/adr/0001-inert-go-carbon-config-exclusions.md).

| Section / option | Behavior |
| --- | --- |
| `[common]` | Accepted. `metric-endpoint = ""` or `"local"` only; built-in metrics are served by `[prometheus]`. Other fields (`user`, `logfile`, `log-level`, `graph-prefix`, `metric-interval`, `max-cpu`) are accepted for compatibility and excluded under [ADR 0001](docs/adr/0001-inert-go-carbon-config-exclusions.md); non-default values emit named warnings. |
| `[whisper]` | Accepted as configuration compatibility (`data-dir`, `schemas-file`, `aggregation-file`, `workers`, `enabled`, `hash-filenames`, …). `schemas-file` is loaded and `aggregation-file` is parsed and applied to multi-archive rollups (`average`/`avg`, `sum`, `min`, `max`, `last`, `xFilesFactor`, and per-metric regex rules in file order); an empty `aggregation-file` uses the go-carbon default `average`/`0.5`. `enabled = false`, `quotas-file`, `compressed = true`, and `online-migration = true` are rejected with named errors; `xffMigration`/`aggregationMethodMigration` keys are accepted but only affect the rejected online migration path. Whisper persister options (`data-dir`, `workers`, `max-updates-per-second`, `sparse-create`, `physical-size-factor`, `flock`, `hash-filenames`, `remove-empty-file`, `online-migration-rate`, `online-migration-global-scope`) are accepted and excluded under [ADR 0001](docs/adr/0001-inert-go-carbon-config-exclusions.md); non-default values emit named warnings. |
| `[cache]` | `write-strategy = "max"`, `"sorted"`, or `"noop"`; other values are rejected with a diagnostic containing `write-strategy` and `support only`. `max` flushes the longest series first and `sorted` the earliest first timestamp first (deterministic name tie-break), selected through an incrementally maintained ordered index rather than a full series-map scan per pop (DEF-017, BRO-204; regression tests `max_strategy_pops_by_length_without_full_map_scan` and `sorted_strategy_pops_by_first_timestamp_without_full_map_scan` in [`crates/carbon/src/pipeline.rs`](crates/carbon/src/pipeline.rs)). `bloom-size` other than 0 is rejected. |
| `[tcp]`, `[udp]`, `[pickle]`, `[[receiver.*]]` | Listeners with go-carbon framing semantics. `tcp.compression` and non-TCP/UDP/pickle receiver protocols are rejected by name. |
| `[tags]` | Accepted; tagged metric normalization is applied when `enabled = true` (canonical key ordering, last duplicate wins, invalid segments rejected). `tagdb-url`, `tagdb-timeout`, `tagdb-chunk-size`, `tagdb-update-interval`, and `local-dir` are accepted but tagdb sync is excluded ([ADR 0001](docs/adr/0001-inert-go-carbon-config-exclusions.md)); when `enabled = true`, a named `tags.tagdb` warning is emitted. Tag queries are served by `graphite-api-rs` from ClickHouse (BRO-4). |
| `[carbonserver]` | **Accepted for starter-config compatibility but not served** by this binary; Graphite query/render APIs are provided by `graphite-api` (BRO-4) against ClickHouse. When `enabled = true`, a named `carbonserver.enabled` warning is emitted ([ADR 0001](docs/adr/0001-inert-go-carbon-config-exclusions.md)). |
| `[persister]`, `rewriter` / `rewriters` | Rejected with named startup errors (`persister`, `rewriter`, `rewriters`): go-carbon v0.19.1 has no `[persister]` section and no metric-name rewriter configuration surface. Whisper persister options live under `[whisper]`; see [ADR 0001](docs/adr/0001-inert-go-carbon-config-exclusions.md). |
| `[carbonlink]` | **Out of scope** ([ADR 0001](docs/adr/0001-carbonlink-out-of-scope.md)). Disabled sections are accepted for reference-config compatibility; `enabled = true` is rejected at startup with the named `carbonlink.enabled` error. Recent-point reads go through `graphite-api` against ClickHouse, bounded by `[clickhouse] flush-interval` (default 1s). |
| `[grpc]`, `[tracing]` | Enabled sections are rejected with named errors; disabled sections are accepted. |
| `[dump]`, `[[logging]]` | `[dump]` is accepted; `enabled = true` emits a named warning naming BRO-35 for USR2 dump/restore. `[[logging]]` entries are accepted for compatibility but not applied (the binary logs to stderr) and emit a named `logging` warning. Both are documented in [ADR 0001](docs/adr/0001-inert-go-carbon-config-exclusions.md). |
| `[pprof]` | Disabled accepted; `enabled = true` rejected (`[prometheus]` may reuse its listen address, default `127.0.0.1:7007`). |
| `[prometheus]` | `enabled = true` serves `/metrics` on `listen` (defaults to `[pprof].listen`); `endpoint`, `labels` validated. Built-in `/health`, `/healthz`, and write-aware `/readyz` are always present. |
| `[clickhouse]` | Connection mapping: `url` (plain `http://`), `database`, `table`, optional `user`/`password`, `batch-size`, `flush-interval`, `timeout`, `connect-retries`, `connect-retry-interval`, `ttl`, `auto-migrate`. Env overrides: `GO_CARBON_CLICKHOUSE_*` first, then `CLICKHOUSE_URL`, `CLICKHOUSE_DATABASE`, `CLICKHOUSE_TABLE`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`. |
| Unknown TOML keys/flags | Rejected with a named error (TOML path or flag name). |

The starter `signals/config-valid/go-carbon.conf` is accepted unmodified; `signals/config-invalid/go-carbon.conf` is rejected with `support only` and `write-strategy`. Relative `schemas-file`/`aggregation-file` paths resolve from the process working directory, matching go-carbon v0.19.1; the conformance target sets `cwd` to the signal directory.

### Readiness and health

`/health` and `/healthz` are process liveness probes. `/readyz` is a strict
readiness probe: it returns `200 ready` only when the ClickHouse schema has been
prepared after startup, the latest ClickHouse batch write succeeded (or no
batch has failed since it last succeeded), and the configured ClickHouse table
is still reachable. Otherwise it returns `503` with a `not ready: <reason>`
body (`ClickHouse schema not ready`, `ClickHouse writes failing`, or
`ClickHouse unavailable`). The Prometheus HTTP server starts before schema
preparation so a container waiting on ClickHouse reports `503` instead of
dropping connections or appearing healthy. Readiness recovers automatically on
the next successful flush; no restart is required.

### Prometheus metrics accounting

The shared contract's `brownfield_ingest_points_accepted_total` means
**validated and queued for ClickHouse** (metrics contract §3.3):
`Pipeline::add_batch` increments it with the queued point count only after
receiver parsing and pipeline validation succeed and the batch is inserted into
the in-memory cache. Parse failures and pre-queue drops — invalid UTF-8 or
oracle-refused metric names (`invalid_name`), tag-normalization failures
(`tags_normalize`, rendered under the `invalid` reason), and cache overflow
(`cache_overflow`, rendered under `queue_full`) — never increment
`accepted_total`; they are exposed only as
`brownfield_ingest_points_rejected_total{reason=…}`.

Points that are validated and queued remain counted as accepted even if they
are dropped later during rollup alignment or shutdown (`retention`,
`no_schema`/`timestamp_range` under `invalid`, and `shutdown_unflushed` under
`queue_full`), because they did pass validation and entered the ClickHouse
queue. Those post-queue drops are also counted in `rejected_total` by reason,
so accepted and rejected counters can overlap for them. Rows actually persisted
to ClickHouse are measured by `brownfield_ingest_clickhouse_rows_written_total`;
use that series for stored-row dashboards rather than subtracting rejected from
accepted.

### ClickHouse schema

`auto-migrate = true` creates the database, a `go_carbon_migrations` bookkeeping table, and `metrics`:

```sql
CREATE TABLE IF NOT EXISTS graphite.metrics (
    metric String,
    value Float64,
    timestamp DateTime('UTC'),
    received_at DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(received_at)
  PARTITION BY toYYYYMM(timestamp)
  ORDER BY (metric, timestamp)
```

`FINAL` reads observe the last write for each `(metric, timestamp)`. `auto-migrate = true` also creates the materialized rollup table (`DROP-STO-03`):

```sql
CREATE TABLE IF NOT EXISTS graphite.metrics_rollups (
    metric String,
    step UInt32,
    timestamp DateTime('UTC'),
    value Float64,
    received_at DateTime64(3, 'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(received_at)
  PARTITION BY toYYYYMM(timestamp)
  ORDER BY (metric, step, timestamp)
```

**Rollup decision: materialized, not query-time only.** go-carbon-rs applies `storage-aggregation.conf` at flush time and writes lower-archive rows into `<table>_rollups` keyed by `(metric, step, timestamp)`, where `step` is the archive's `seconds_per_point`. Raw rows remain in `<table>` and the contract's `DROP-STO-01` assertion is unchanged. The implementation mirrors go-whisper propagation: for each lower interval touched by a write, it reads the higher archive's persisted points plus the current batch, checks `float32(known) / float32(lower_step / higher_step) >= xFilesFactor`, applies the configured method in ascending timestamp order, cascades when at least one interval propagates, and leaves existing lower-archive values untouched when the threshold fails. Reading the higher archive state from ClickHouse makes a bucket that spans flushes match the oracle; query-time aggregation over the raw rows of the next finer archive and these materialized rows must produce the same value for complete intervals. `[clickhouse] ttl` applies an optional physical TTL to both tables; effective retention is enforced at ingest from `storage-schemas.conf` (for the starter `60s:24h` schema, points older than 24 hours are dropped, matching the contract's `DROP-TIME-02`), so it does not depend on asynchronous ClickHouse TTL cleanup.

## Compatibility matrix (contract v0.1.0)

Statuses use the shared vocabulary above. A row is **Proven drop-in** only when it has a
machine-checked Lean implementation-refinement proof plus passing behavioural evidence;
`DROP-CFG-02` clears that bar. Other model-level Lean citations remain "model scope
only" and their rows stay **Tested (proof pending)**. The per-clause proof-status table is
[`docs/proof-status.md`](docs/proof-status.md), checked by CI; the stack-wide
implementation-refinement definition, plan, cost and decision are in
[graphite-rs-stack ADR 0002](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/adr/0002-lean-implementation-refinement-proof-bar.md)
and the
[Lean implementation-refinement plan](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/plan/lean-implementation-refinement.md).

| Capability | Oracle (pinned version) | Rust | Evidence | Status |
| --- | --- | --- | --- | --- |
| Ingest plaintext records (`DROP-ING-01`) | Yes | Implemented (TCP/UDP plaintext) | Model scope only: [`ContractProofs/Model.lean`](https://github.com/zerosoul13/graphite-rs-stack/blob/main/proofs/lean/ContractProofs/Model.lean) models `DROP-ING-01`; conformance signal [`plaintext-gauge`](https://github.com/zerosoul13/graphite-rs-stack/tree/main/signals/plaintext-gauge); parity `tcp_plaintext_values` and `metric_name_normalization` in [`reports/parity-report.json`](reports/parity-report.json); BRO-48/BRO-51 adversarial corpus: NUL/over-long name drops match and empty/leading-dot/slash metric names normalize to the oracle's Whisper-path identity (`name-edge-dot-segments`, `name-edge-leading-dot-and-slash`; BRO-51/DEF-006) | **Tested (proof pending)** |
| Malformed-line isolation (`DROP-ING-02`) | Yes | Implemented (numeric fractional timestamps accepted and truncated to int64 seconds; non-numeric/NaN rejected) | Model scope only: [`ContractProofs/Model.lean`](https://github.com/zerosoul13/graphite-rs-stack/blob/main/proofs/lean/ContractProofs/Model.lean) models `DROP-ING-02`; conformance [`malformed-lines`](https://github.com/zerosoul13/graphite-rs-stack/tree/main/signals/malformed-lines); parity `invalid_inputs_and_retention_drops`, `tcp_alignment_and_duplicates` in [`reports/parity-report.json`](reports/parity-report.json) | **Tested (proof pending)** |
| Pickle protocol 2 ingest (`DROP-ING-03`) | Yes | Implemented; protocols 0–5 supported. Protocol-0 non-ASCII names decode to the client's UTF-8 name (`ü`) instead of the oracle's U+FFFD; protocol 2+ UTF-8 names match. Documented deliberate deviations (DEF-005): big-integer values `pk.val.pos63` (`2**63`), `pk.val.pos64m1` (`2**64 - 1`), `pk.val.pos64` (`2**64`), `pk.val.pos100` (`2**100`), and `pk.val.neg100` (`-2**100`) preserve arithmetic value (nearest `f64`) instead of the oracle's int64 wrap/truncation; out-of-range integer timestamps `pk.ts.huge64` (`2**64 + T`) and `pk.ts.big100` (`2**100 + T`) reject the whole frame instead of wrapping into retention. | Conformance [`pickle-ingest`](https://github.com/zerosoul13/graphite-rs-stack/tree/main/signals/pickle-ingest); parity protocols 0–5 and deliberate scenarios `pickle_bigint_value_2p63`, `pickle_bigint_value_2p64m1`, `pickle_bigint_value_2p64`, `pickle_bigint_value_2p100`, `pickle_bigint_value_neg2p100`, `pickle_bigint_timestamp_2p64`, `pickle_bigint_timestamp_2p100` in [`reports/parity-report.json`](reports/parity-report.json); unit tests `pins_big_integer_value_deviations` and `rejects_big_integer_timestamps_outside_retention_domain` in [`crates/carbon/src/pickle.rs`](crates/carbon/src/pickle.rs); protocol-0 parity scenario `pickle_protocol0_unicode_metric_name` with fixtures `crates/carbon/testdata/pickle_protocol0_unicode.bin`, `crates/carbon/testdata/pickle_protocol2_unicode.bin`, and `crates/carbon/testdata/pickle_protocol4_unicode.bin`; no Lean model for pickle decoding yet | **Tested (proof pending)** |
| Out-of-order / duplicate handling (`DROP-TIME-01`) | Yes | Implemented | Model scope only: [`ContractProofs/Model.lean`](https://github.com/zerosoul13/graphite-rs-stack/blob/main/proofs/lean/ContractProofs/Model.lean) models `DROP-TIME-01`; conformance [`timestamp-duplicates`](https://github.com/zerosoul13/graphite-rs-stack/tree/main/signals/timestamp-duplicates); parity `tcp_alignment_and_duplicates` in [`reports/parity-report.json`](reports/parity-report.json) | **Tested (proof pending)** |
| Retention policy (`DROP-TIME-02`) | Yes | Enforced at ingest from `storage-schemas.conf` | Model scope only: [`ContractProofs/Model.lean`](https://github.com/zerosoul13/graphite-rs-stack/blob/main/proofs/lean/ContractProofs/Model.lean) models `DROP-TIME-02`; conformance [`out-of-retention`](https://github.com/zerosoul13/graphite-rs-stack/tree/main/signals/out-of-retention); parity retention drops in [`reports/parity-report.json`](reports/parity-report.json) | **Tested (proof pending)** |
| Future clipping (`DROP-TIME-03`) | Yes | Ingest stores within-retention future points like the oracle; stack render query clips `timestamp <= now()` | Model scope only: [`ContractProofs/Model.lean`](https://github.com/zerosoul13/graphite-rs-stack/blob/main/proofs/lean/ContractProofs/Model.lean) models `DROP-TIME-03`; conformance [`future-clipped`](https://github.com/zerosoul13/graphite-rs-stack/tree/main/signals/future-clipped); render clip in `graphite-api-rs` | **Tested (proof pending)** |
| Tags normalization and `seriesByTag` (`DROP-TAG-01`, `DROP-TAG-02`) | Yes | Ingest normalization implemented here; `seriesByTag` served by `graphite-api-rs` | Model scope only: [`ContractProofs/Model.lean`](https://github.com/zerosoul13/graphite-rs-stack/blob/main/proofs/lean/ContractProofs/Model.lean) models both clauses; parity `tags_normalization` in [`reports/parity-report.json`](reports/parity-report.json); combined conformance [`tags-normalization`](https://github.com/zerosoul13/graphite-rs-stack/tree/main/signals/tags-normalization) | **Tested (proof pending)** |
| Graphite query API (`DROP-API-*`, `DROP-VAL-01`, `DROP-FN-01..07`) | Yes (Graphite-web / graphite-api oracle) | Not served by this binary; provided by `graphite-api-rs` | Owned by another component — see [contract §3.1](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md#31-profiles-and-claimed-capabilities) and [§6](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md#6-explicit-exclusions) | **Out of scope** |
| Carbonlink recent-point cache queries (`cache.carbonlink`) | Yes (pickle-framed TCP cache server, reference port 7002) | Not served; `[carbonlink] enabled = true` rejected at startup with named `carbonlink.enabled` error | [ADR 0001](docs/adr/0001-carbonlink-out-of-scope.md); [contract §6](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md#6-explicit-exclusions); recent points are read by `graphite-api-rs` directly from ClickHouse, with visibility bounded by `[clickhouse] flush-interval` (default 1s) | **Out of scope** |
| Metric names with invalid UTF-8 bytes | Yes (stores raw bytes, e.g. `qa/p/bad\xff.wsp`) | Rejected/dropped before the cache with the named `invalid_name` rejection reason; raw bytes are never stored | [contract §6](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md#6-explicit-exclusions); ClickHouse `String` columns and the Graphite HTTP/JSON query API are UTF-8; regression tests `plaintext_invalid_utf8_metric_name_is_dropped_and_counted` and `pickle_invalid_utf8_metric_name_is_dropped_and_counted` in [`crates/carbon/src/input.rs`](crates/carbon/src/input.rs); NUL-byte and Whisper-path-overlong names remain dropped to match the oracle (`rejects_metric_names_the_oracle_store_cannot_create` in [`crates/carbon/src/pipeline.rs`](crates/carbon/src/pipeline.rs)) | **Out of scope** |
| Raw ClickHouse rows and duplicate collapse (`DROP-STO-01`) | Yes (contract storage assertion) | `ReplacingMergeTree(received_at)` with `FINAL` last-write-wins | Model scope only: [`ContractProofs/Functions.lean`](https://github.com/zerosoul13/graphite-rs-stack/blob/main/proofs/lean/ContractProofs/Functions.lean) models `DROP-STO-01`; conformance [`clickhouse-stored-values`](https://github.com/zerosoul13/graphite-rs-stack/tree/main/signals/clickhouse-stored-values) | **Tested (proof pending)** |
| Effective retention (`DROP-STO-02`) | Yes | Enforced at ingest (`schemas.rs` / `pipeline.rs`) | Model scope only: [`ContractProofs/Functions.lean`](https://github.com/zerosoul13/graphite-rs-stack/blob/main/proofs/lean/ContractProofs/Functions.lean) models `DROP-STO-02`; conformance [`out-of-retention`](https://github.com/zerosoul13/graphite-rs-stack/tree/main/signals/out-of-retention) | **Tested (proof pending)** |
| Storage aggregation rollups (`DROP-STO-03`) | Yes (go-whisper archive propagation) | Materialized lower-archive rows in `<table>_rollups` (`ReplacingMergeTree(received_at)`, `ORDER BY (metric, step, timestamp)`); rules parsed from `storage-aggregation.conf` | Model scope only: [`ContractProofs/Aggregation.lean`](https://github.com/zerosoul13/graphite-rs-stack/blob/main/proofs/lean/ContractProofs/Aggregation.lean) models `DROP-STO-03`; parity `storage_aggregation_rollups` in [`reports/parity-report.json`](reports/parity-report.json); unit tests cover parsing, methods, `xFilesFactor`, persisted archive state and cascade in `crates/carbon/src/aggregation.rs` and `crates/carbon/src/pipeline.rs` | **Tested (proof pending)** |
| Reference config accepted (`DROP-CFG-01`) | Yes | Accepted; inert compatibility settings emit named warnings and `[carbonserver]` is not served ([ADR 0001](docs/adr/0001-inert-go-carbon-config-exclusions.md)) | Model scope only: [`ContractProofs/Functions.lean`](https://github.com/zerosoul13/graphite-rs-stack/blob/main/proofs/lean/ContractProofs/Functions.lean) models `DROP-CFG-01`; conformance [`config-valid`](https://github.com/zerosoul13/graphite-rs-stack/tree/main/signals/config-valid); named warnings unit-tested in `crates/carbon/src/config.rs` | **Tested (proof pending)** |
| Unsupported write strategy rejected (`DROP-CFG-02`) | Yes | Rejected with `write-strategy` and `support only` diagnostics; `persister`/`rewriter`/`rewriters` rejected by name ([ADR 0001](docs/adr/0001-inert-go-carbon-config-exclusions.md)); pure core in [`crates/config-policy/src/lib.rs`](crates/config-policy/src/lib.rs) | Implementation refinement: `refines_DROP_CFG_02` ([`Refinement/ConfigPolicy.lean`](https://github.com/zerosoul13/graphite-rs-stack/blob/main/proofs/lean/Refinement/ConfigPolicy.lean)) using the Charon/Aeneas-generated [RustImpl/GoCarbonRs/ConfigPolicy](https://github.com/zerosoul13/graphite-rs-stack/tree/main/proofs/lean/RustImpl/GoCarbonRs/ConfigPolicy) with model theorems `model_accepted_iff`, `model_rejected_iff`; manifest [`refinement-manifest.json`](https://github.com/zerosoul13/graphite-rs-stack/blob/main/proofs/lean/refinement-manifest.json); conformance [`config-invalid`](https://github.com/zerosoul13/graphite-rs-stack/tree/main/signals/config-invalid); named section rejections unit-tested in `crates/carbon/src/config.rs` | **Proven drop-in** |
| Prometheus `/metrics` contract | No (additive) | Serves `brownfield_ingest_*` names, labels and shared buckets | Additive — not oracle parity; [`scripts/metric_smoke.py`](scripts/metric_smoke.py) and [`metrics.rs`](crates/carbon/src/metrics.rs) unit tests | **Tested (proof pending)** |

## Lean 4 compatibility proofs

Checked in `graphite-rs-stack/proofs/lean`:

```bash
cd proofs/lean && lake build
# Build completed successfully (11 jobs).
```

`ContractProofs/Model.lean`, `ContractProofs/Functions.lean`, and `ContractProofs/Aggregation.lean` model and prove the contract clauses `DROP-ING-01/02`, `DROP-TIME-01/02/03`, `DROP-TAG-01/02`, `DROP-API-02`, `DROP-API-03/FN-07`, `DROP-VAL-01/FN-04`, `DROP-FN-01..07`, `DROP-STO-01/02/03`, `DROP-CFG-01/02` over the starter fixtures. `Refinement/ConfigPolicy.lean` proves `refines_DROP_CFG_02` over the full byte-string domain, linking the Charon/Aeneas-generated `RustImpl/GoCarbonRs/ConfigPolicy.check_write_strategy` to the general `DROP-CFG-02` model with Rust source SHA-256s recorded in `refinement-manifest.json`. **Not proved:** that this Rust implementation refines the Lean model for any other clause, pickle semantics beyond the suite's protocol-2 fixture, and any clause excluded by the contract. Accordingly, the banner status is **Partial slice**; `DROP-CFG-02` is **Proven drop-in** and all other tested surfaces are **Tested (proof pending)**.

## Deliberate deviations and gaps

- Pickle negative integer/timestamp handling and pickle big-integer coercion differ from upstream as listed in [Deliberate differences](#oracle-parity-harness) above (deliberate; not defects copied from upstream). Specifically, Python integer values decoded within the subject's `i128` range preserve their arithmetic value (rounded to the nearest `f64`) rather than wrapping or truncating to int64; integer values outside the `i128` decode range reject the frame; and out-of-range integer timestamps (including `2**64 + T` and `2**100 + T`) reject the whole frame rather than wrapping into retention. This is a documented deviation, not oracle parity.
- Pickle protocol-0 non-ASCII metric names are decoded from the opcode's raw Latin-1 bytes to their original UTF-8 name (`pk4.p0.ü`), deliberate per the DEF-008 product ruling; pinned go-carbon v0.19.1 (`og-rek`) instead replaces the raw byte with U+FFFD (`pk4.p0.�`). Protocol-2+ UTF-8 names match the oracle. This is outside contract `DROP-ING-03`, which covers protocol 2 only, and contract §6 excludes other protocols from the strict conformance claim.
- Rollups are materialized in `<table>_rollups` rather than physical Whisper archive files; `storage-aggregation.conf` is applied for multi-archive schemas. Online migration and Whisper file layout are not implemented (online migration is rejected at config validation).
- `[carbonserver]` is accepted from the starter config but not served; Graphite HTTP APIs belong to `graphite-api` (BRO-4). `carbonserver.enabled = true` emits a named warning ([ADR 0001](docs/adr/0001-inert-go-carbon-config-exclusions.md)).
- Carbonlink recent-point cache queries are out of scope ([ADR 0001](docs/adr/0001-carbonlink-out-of-scope.md)): no carbonlink listener is opened, and `[carbonlink] enabled = true` fails startup with the named `carbonlink.enabled` error. Dashboards read ClickHouse through `graphite-api-rs`; points become visible after the next `[clickhouse] flush-interval` flush (default 1s) or the graceful shutdown flush.
- Metric names containing invalid UTF-8 bytes are a deliberate, out-of-domain rejection ([contract §6](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/contract/drop-in.md#6-explicit-exclusions)): ClickHouse `String` columns and the Graphite HTTP/JSON query API are UTF-8, so raw non-UTF-8 bytes are not stored even though the pinned oracle writes raw-byte Whisper files. go-carbon-rs drops these points on both plaintext and pickle with the named `brownfield_ingest_points_rejected_total{reason="invalid_name"}` counter so operators can see the cause. NUL-byte and over-long names refused by the oracle's Whisper writer continue to be dropped alike.
- Tagdb sync (`tagdb-*`), Whisper persister options under `[whisper]`, `[dump]` dump/restore (tracked by BRO-35), and `[[logging]]` are accepted for compatibility and excluded with named warnings; `[persister]` and `rewriter`/`rewriters` sections are rejected with named startup errors ([ADR 0001](docs/adr/0001-inert-go-carbon-config-exclusions.md)).
- Stack wiring (`compose.yaml`, `docker/go-carbon-rs.Dockerfile`, `deploy/go-carbon/`) is wired in `graphite-rs-stack` and validated by static checks plus the `rust-compose` CI job; the sandbox used for this slice had no Docker/Podman runtime, so local evidence used native processes. Container build/run remains a CI obligation.
- Prometheus metric names are the shared Brownfield contract (`brownfield_ingest_*`), not upstream go-carbon metric-name parity.
- Implementation refinement is Lean-proved for `DROP-CFG-02` only; all other clauses remain model-only or tested.
- Performance numbers are measured on a shared sandbox VM with native processes and the oracle writing Whisper vs the subject writing ClickHouse; `bench/README.md` records the sink boundary and ClickHouse `async_insert` caveat. The CI and weekly GitHub Actions workflows are configured but were not executed from this sandbox, so hosted-run calibration remains pending.
## Releasing

Component tags (`vMAJOR.MINOR.PATCH`) are gated by the shared
[release gate checklist](https://github.com/zerosoul13/graphite-rs-stack/blob/main/docs/release-gate.md)
and reusable workflow: `.github/workflows/release.yml` calls
`graphite-rs-stack/.github/workflows/component-release.yml`, which verifies
version/CHANGELOG/stack-pin consistency and runs every proof-bar gate before
publishing release notes (with provenance and known gaps), binaries, SBOM and
the container image. See [CHANGELOG.md](CHANGELOG.md) for the release history.
