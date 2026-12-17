# go-carbon-rs soak

Generated 2026-12-17T22:07:24+00:00 from commit `8b3ca3d1a669c2052ea9077e571f123b859cd1e5` (dirty=False).

Machine: AMD Ryzen 7 5700G with Radeon Graphics, 16 CPUs, kernel 6.18.58.1-microsoft-standard-WSL2, Python 3.13.5. Subject go-carbon-rs 0.1.0 (oracle: go-graphite/go-carbon v0.19.1) sha256=b2eadb7cc0cedc96… on server CPUs [0, 1].

ClickHouse 26.3.78.119 at `http://127.0.0.1:18324` (settings: `{"async_insert": "1", "async_insert_busy_timeout_max_ms": "200", "async_insert_busy_timeout_min_ms": "50", "wait_for_async_insert": "1"}`).

Config: `rate=10000/s`, sustained `180.0s`, post-restart `10.0s`, `senders=4`, schema `1s:4h`, batch-size 5000, flush-interval 100ms.

**Result: PASS**

## Summary

| Metric | Value |
| --- | --- |
| Sustained lines sent/stored | 1,800,000 / 1,800,000 |
| Post-restart lines sent/stored | 100,000 / 100,000 |
| Total ClickHouse rows (unique) | 1,900,002 (1,900,002 unique) |
| Sustained wall s | 180.101 |
| Sustained end-to-end lines/s | 9994.4 |
| CPU µs/line (both phases) | 2.34 |
| Peak RSS MB | 6.1 |
| RSS growth MB (max - first sample) | 0.6 |
| ClickHouse write p50 ms | 59.0 |
| ClickHouse write p95 ms | 60.0 |
| ClickHouse write p99 ms | 60.0 |
| ClickHouse write mean ms | 59.178 |
| Write errors | 0 |

## Assertions

| Assertion | Result | Detail |
| --- | --- | --- |
| `sustained_all_delivered` | PASS | accepted=1800000 written=1800000 rejected=0 errors=0 sent=1800000 |
| `retention_pre_restart_stores_within_retention` | PASS | rows=1 |
| `retention_pre_restart_rejects_stale` | PASS | retention_rejected=1.0 stale_rows=0 |
| `pre_restart_row_count` | PASS | rows=1800001 unique=1800001 expected=1800001 |
| `graceful_restart_exit_zero` | PASS | exit_code=0 |
| `rows_persist_after_stop` | PASS | rows=1800001 expected=1800001 |
| `rows_persist_after_restart` | PASS | rows=1800001 expected=1800001 |
| `post_restart_all_delivered` | PASS | accepted=100000 written=100000 rejected=0 errors=0 sent=100000 |
| `retention_post_restart_stores_within_retention` | PASS | rows=1 |
| `retention_post_restart_rejects_stale` | PASS | retention_rejected=1.0 stale_rows=0 |
| `total_rows_match` | PASS | rows=1900002 unique=1900002 expected=1900002 |
| `rss_within_budget` | PASS | peak=6.1MB budget=256.0MB |
| `rss_growth_within_budget` | PASS | growth=0.6MB budget=64.0MB |
| `no_write_errors` | PASS | pre=0 post=0 |

## Samples

| Phase | t s | RSS MB | Peak RSS MB | Queue | Rows written | Write errors |
| --- | --- | --- | --- | --- | --- | --- |
| sustained | 0.0 | 5.4 | 5.4 | 200 | 0 | 0 |
| sustained | 5.0 | 5.8 | 5.8 | 1200 | 49,400 | 0 |
| sustained | 10.0 | 5.9 | 5.9 | 800 | 99,800 | 0 |
| sustained | 15.0 | 5.9 | 5.9 | 600 | 150,000 | 0 |
| sustained | 20.1 | 5.9 | 5.9 | 1000 | 199,600 | 0 |
| sustained | 25.1 | 5.9 | 5.9 | 924 | 249,800 | 0 |
| sustained | 30.1 | 5.9 | 5.9 | 600 | 300,200 | 0 |
| sustained | 35.1 | 5.9 | 5.9 | 1000 | 349,800 | 0 |
| sustained | 40.1 | 5.9 | 5.9 | 1000 | 400,000 | 0 |
| sustained | 45.1 | 5.9 | 5.9 | 1000 | 450,200 | 0 |
| sustained | 50.1 | 5.9 | 5.9 | 800 | 500,400 | 0 |
| sustained | 55.1 | 5.9 | 5.9 | 1000 | 550,200 | 0 |
| sustained | 60.1 | 5.9 | 5.9 | 800 | 600,400 | 0 |
| sustained | 65.1 | 5.9 | 5.9 | 600 | 650,600 | 0 |
| sustained | 70.1 | 5.9 | 5.9 | 1200 | 700,200 | 0 |
| sustained | 75.1 | 5.9 | 5.9 | 1000 | 750,400 | 0 |
| sustained | 80.1 | 5.9 | 5.9 | 800 | 800,600 | 0 |
| sustained | 85.1 | 5.9 | 5.9 | 800 | 850,800 | 0 |
| sustained | 90.2 | 5.9 | 5.9 | 600 | 901,200 | 0 |
| sustained | 95.2 | 5.9 | 5.9 | 1200 | 950,800 | 0 |
| sustained | 100.2 | 6.0 | 6.0 | 1200 | 1,001,000 | 0 |
| sustained | 105.0 | 6.0 | 6.0 | 1000 | 1,049,400 | 0 |
| sustained | 110.0 | 6.0 | 6.0 | 800 | 1,099,600 | 0 |
| sustained | 115.0 | 6.0 | 6.0 | 1200 | 1,149,400 | 0 |
| sustained | 120.0 | 6.0 | 6.0 | 1000 | 1,199,600 | 0 |
| sustained | 125.1 | 6.0 | 6.0 | 800 | 1,249,800 | 0 |
| sustained | 130.1 | 6.0 | 6.0 | 600 | 1,300,000 | 0 |
| sustained | 135.1 | 6.0 | 6.0 | 1200 | 1,349,600 | 0 |
| sustained | 140.1 | 6.0 | 6.0 | 1000 | 1,399,800 | 0 |
| sustained | 145.1 | 6.0 | 6.0 | 800 | 1,450,000 | 0 |
| sustained | 150.1 | 6.0 | 6.0 | 600 | 1,500,200 | 0 |
| sustained | 155.1 | 6.0 | 6.0 | 1000 | 1,549,800 | 0 |
| sustained | 160.1 | 6.0 | 6.0 | 1000 | 1,600,000 | 0 |
| sustained | 165.1 | 6.0 | 6.0 | 800 | 1,650,200 | 0 |
| sustained | 170.1 | 6.0 | 6.0 | 1000 | 1,700,000 | 0 |
| sustained | 175.1 | 6.0 | 6.0 | 800 | 1,750,200 | 0 |
| sustained | 180.1 | 6.0 | 6.0 | 0 | 1,800,000 | 0 |
| post_restart | 0.0 | 5.7 | 5.7 | 200 | 0 | 0 |
| post_restart | 5.0 | 6.0 | 6.0 | 800 | 49,800 | 0 |
| post_restart | 10.2 | 6.1 | 6.1 | 0 | 100,000 | 0 |

## Phases

```json
{
  "post_restart": {
    "accepted": 100000,
    "batches_written": 166,
    "cpu_seconds": 0.23,
    "cpu_us_per_line": 2.3,
    "end_to_end_lines_per_s": 9834.5,
    "peak_rss_mb": 6.1,
    "rows_written": 100000,
    "rss_end_mb": 6.1,
    "sent": 100000,
    "wall_seconds": 10.168
  },
  "restart": {
    "exit_code": 0,
    "persisted_rows": 1800001,
    "rows_after_start": 1800001
  },
  "retention_post_restart": {
    "other_rejected": {},
    "retained_rows": 1,
    "retention_rejected_delta": 1.0,
    "stale_rows": 0
  },
  "retention_pre_restart": {
    "other_rejected": {},
    "retained_rows": 1,
    "retention_rejected_delta": 1.0,
    "stale_rows": 0
  },
  "sustained": {
    "accepted": 1800000,
    "batches_written": 2973,
    "clickhouse_write_latency": {
      "batches": 2973,
      "mean_ms": 59.178,
      "p50_ms": 59.0,
      "p95_ms": 60.0,
      "p99_ms": 60.0,
      "source": "system.query_log"
    },
    "cpu_seconds": 4.21,
    "cpu_us_per_line": 2.34,
    "end_to_end_lines_per_s": 9994.4,
    "peak_rss_mb": 6.0,
    "rows_written": 1800000,
    "rss_end_mb": 6.0,
    "sent": 1800000,
    "wall_seconds": 180.101
  }
}
```

## Methodology

- Sustained load offers a fixed rate of deterministic `bench.series.NNNNN` points with unique (series, timestamp) pairs inside the `1s:4h` retention window over TCP; the load generator runs on disjoint CPUs.
- Retention probes send one aligned point 60s old (in retention) and one 4h10m old (outside the `1s:4h` schema). The stale point must increment the `retention` rejection counter and never appear in ClickHouse.
- Restart sends SIGTERM, waits for the process to exit after its final flush, checks the ClickHouse row count is unchanged, then restarts on the same database and resumes with fresh unique pairs.
- ClickHouse latency is `system.query_log` INSERT `query_duration_ms` when available, otherwise a Prometheus client-histogram estimate. The pinned ClickHouse image's default `async_insert=1` adds its async flush wait (`async_insert_busy_timeout_min_ms`, 50ms) to each batch.
