# go-carbon-rs performance and soak harness

Reproducible Go-vs-Rust ingest benchmarks, a soak run, performance budgets,
and CI/regression gates for `go-carbon-rs`.

- Oracle: pinned `go-graphite/go-carbon` **v0.19.1** (`9a857e8fb988b2ca75d15669d789f617ab014328`)
- Subject: `go-carbon-rs` release binary
- Storage: oracle writes Whisper; `go-carbon-rs` writes ClickHouse (`26.3.78.119`, the stack-pinned image)
- Transport: Carbon plaintext over TCP

## Run

```bash
# 1. Build the pinned oracle and Whisper summary helper.
scripts/build-oracle.sh

# 2. Build the subject.
cargo build --release --locked --bin go-carbon-rs

# 3. Point at ClickHouse (HTTP). For authenticated servers (as in CI), also set:
export CLICKHOUSE_URL=http://127.0.0.1:8123
# export CLICKHOUSE_USER=brownfield CLICKHOUSE_PASSWORD=brownfield-demo

# Short CI gate (Go-vs-Rust fixed 200k burst; ~15-30 s).
python3 bench/bench.py

# Full side-by-side benchmark (steady + throughput, 3 alternating repeats).
python3 bench/loadtest.py --runs 3 --baseline bench/results/baseline.json --gate

# Soak: sustained load, retention probes, graceful restart (~4 min default).
python3 bench/soak.py --duration 180
```

`loadtest.py` writes `bench/results/latest.json` and `bench/results/latest.md`.
`soak.py` writes `bench/results/soak-latest.json` and `bench/results/soak-latest.md`.
`bench.py` writes `bench/results/gate.json` (artifact only; not committed).
All scripts exit non-zero on failure.

The benchmark requires ClickHouse’s HTTP endpoint. Exact per-INSERT latency is
read from `system.query_log` when the server exposes it; otherwise the script
falls back to the `brownfield_ingest_clickhouse_write_duration_seconds`
Prometheus histogram (`mean`, and interpolated p50/p95/p99). The published run
used a dedicated ClickHouse `26.3.78.119` instance with `system.query_log`
enabled; GitHub Actions service containers use the histogram fallback.

## What is measured

### Payload and verification

- 250 series × 14,000 one-second slots (`1s:4h` schema), **3,500,000 unique
  (series, timestamp) pairs**. Timestamps are aligned to the 1s archive and
  lie within the 4h retention window.
- Lines are deterministic: `bench.series.NNNNN <value> <timestamp>`.
- Delivery is verified against storage, not just send success:
  - oracle: `whisperdump -summary -prefix bench.series.` counts stored Whisper
    points (internal `carbon.agents.*` metrics are excluded);
  - subject: ClickHouse `SELECT count(), uniqExact(metric, timestamp)` must
    equal the sent line count, and Prometheus accepted/written counters must
    match with zero rejected points and zero write errors.

### Scenarios (`loadtest.py`)

| Scenario | Load | Reports |
| --- | --- | --- |
| `steady` | fixed 50,000 lines/s for 15 s, 4 TCP senders | achieved send rate, end-to-end stored lines/s, CPU/line, peak RSS, ClickHouse write latency |
| `throughput` | 1,000,000 unique lines closed-loop as fast as accepted, then drained | send burst rate, end-to-end stored lines/s (includes drain), CPU/line, peak RSS, ClickHouse write latency |

Both binaries run pinned to the same CPU set (`--server-cpus`, default `0,1`)
via `taskset`; Go gets `GOMAXPROCS` equal to that count, and the oracle config
uses `max-cpu` and Whisper `workers` equal to that count. The load generator
and its helper scans run on up to four disjoint CPUs. Run order alternates
Go/Rust on every repeat. Values are median (min–max) over repeats.

Subject config: `[clickhouse] batch-size = 5000`, `flush-interval = "100ms"`;
oracle config: `[whisper] workers = <server cpu count>`,
`[cache] write-strategy = "max"`. Both use `[cache] max-size = 6000000`,
`[tcp]` only with `[udp]`/`[pickle]` disabled, and `1s:4h` storage schemas.

### Sink boundary and CPU/RSS caveat

The pinned oracle has no ClickHouse backend; it persists to Whisper, while
`go-carbon-rs` persists to ClickHouse. CPU seconds and peak RSS are measured
for the ingest process only. ClickHouse server work happens in a separate
process, while Whisper writes happen inside `go-carbon`. Therefore:

- CPU/line and peak RSS compare the two binaries end-to-end under their own
  storage paths, not a like-for-like storage engine;
- ClickHouse write latency is reported for `go-carbon-rs` only and is **not**
  a Go-vs-Rust latency comparison.

ClickHouse `26.3.78.119` enables `async_insert=1` and
`wait_for_async_insert=1` by default with
`async_insert_busy_timeout_min_ms=50`; each batch INSERT therefore includes
that async flush wait (~59 ms on the pinned host). The environment block in
each report records the ClickHouse settings observed during the run.

### Soak (`soak.py`)

Default: 10,000 lines/s for 180 s (1.8M lines) over 4 TCP senders, then a
10 s / 100k-line post-restart phase. Samples RSS, peak RSS, queue depth, rows
written, write errors and rejection counters every 5 s.

1. **Sustained load**: every line must be accepted, written and visible in
   ClickHouse with zero rejections and zero write errors.
2. **Retention (before restart)**: sends one point 60 s old (inside `1s:4h`,
   must be stored) and one 4h10m old point (outside retention, must increment
   the `retention` rejection counter and never appear in ClickHouse).
3. **Restart**: sends SIGTERM, requires exit code 0 after final flush, checks
   ClickHouse row count is unchanged across stop/start, then restarts on the
   same database and continues with new unique pairs.
4. **Retention (after restart)**: repeats the in-retention/stale probe and
   requires the same behavior; final row count and `uniqExact` must match all
   sent unique pairs.

Assertions include peak RSS and RSS-growth budgets (`bench/budgets.json`).

Physical ClickHouse TTL reclamation is not part of the soak: as documented in
the README, effective retention is enforced at ingest; `[clickhouse] ttl` is
optional physical cleanup and is left at `0s` here.

## Budgets, baselines, and regression gates

`bench/budgets.json` holds:

- `ci_gate`: thresholds for `bench/bench.py` (all-stored correctness,
  Rust/Go CPU-per-line ratio ≤ 1.5, Rust/Go peak-RSS ratio ≤ 2.0 and absolute
  ≤ 256 MB, ClickHouse write mean ≤ 250 ms and p95 ≤ 400 ms).
- `regression`: tolerances used by `loadtest.py --gate` against
  `bench/results/baseline.json` for `go-carbon-rs`:
  - end-to-end stored lines/s drop > 35%,
  - CPU µs/line increase > 50%,
  - peak RSS increase > 80%,
  - ClickHouse write p95 increase > 150%.
- `soak`: peak RSS ≤ 256 MB and RSS growth ≤ 64 MB.

`bench/results/baseline.json` is the committed reference run. `latest.json` /
`latest.md` and `soak-latest.json` / `soak-latest.md` hold the most recent
published results; the README summarizes them with the pinned hardware and
commit.

Regression visibility before release:

- `.github/workflows/ci.yml` `bench-gate` job runs the short Go-vs-Rust gate
  on every pull request and push to `main` and uploads `gate.json`.
- `.github/workflows/bench.yml` runs weekly (and on `workflow_dispatch`): short
  gate, full benchmark against `baseline.json` with `--gate`, and the soak;
  it publishes both Markdown reports to the job summary and uploads JSON/MD
  artifacts. A regression or soak failure turns the run red.

To refresh the baseline after an intentional change, run the commands on the
pinned hardware/config, inspect the deltas, then copy `latest.json` to
`baseline.json` and commit the refreshed results with the hardware, commit and
ClickHouse version recorded in the report. Do not tighten or loosen
`budgets.json` in the same change without noting why.

## Published run

Reference measurements were captured on 2026-12-17 from commit
`8b3ca3d1a669c2052ea9077e571f123b859cd1e5` on an AMD Ryzen 7 5700G host
(16 CPUs, kernel 6.18.58.1-microsoft-standard-WSL2, shared sandbox VM) with
ClickHouse `26.3.78.119` and the pinned go-carbon v0.19.1 oracle.
`bench/results/baseline.json` is a copy of the 3-repeat 2-scenario run in
`bench/results/latest.json`; `bench/results/soak-latest.json` holds the 180 s
soak. See the benchmark section of the repository [README](../README.md) and
`latest.md` / `soak-latest.md` for numbers and methodology.

The CI and weekly workflows are configured to run the same scripts on
GitHub-hosted runners with the stack-pinned ClickHouse service image; hosted
runs are expected to differ in absolute numbers from the pinned sandbox host
(load average and hardware are recorded in every report). Published numbers
are evidence for the recorded environment, not a production SLA.
