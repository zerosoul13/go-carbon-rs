# Go vs Rust go-carbon ingest benchmark

Generated 2026-12-17T22:05:04+00:00 from commit `8b3ca3d1a669c2052ea9077e571f123b859cd1e5` (dirty=False).

Machine: AMD Ryzen 7 5700G with Radeon Graphics, 16 CPUs, kernel 6.18.58.1-microsoft-standard-WSL2, Python 3.13.5. ClickHouse 26.3.78.119 at `http://127.0.0.1:18324` (settings: `{"async_insert": "1", "async_insert_busy_timeout_max_ms": "200", "async_insert_busy_timeout_min_ms": "50", "wait_for_async_insert": "1"}`).

Both binaries received identical deterministic TCP plaintext payloads, the same CPU affinity budget, and alternating run order; the load generator ran on disjoint CPUs. Values are median (min–max) over repeats.

**Sink boundary:** the pinned go-carbon v0.19.1 oracle writes Whisper; go-carbon-rs writes ClickHouse. CPU and peak RSS are process metrics for the ingest binary. ClickHouse write latency is therefore reported for go-carbon-rs only; it is not a Go-vs-Rust latency comparison. ClickHouse write latency is server-side `system.query_log` INSERT `query_duration_ms` when available, otherwise a Prometheus client-histogram estimate.

## Environment

```text
server CPUs:    [0, 1]
repeats:        3
scenarios:      steady, throughput
loadavg start:  [1.02392578125, 1.3056640625, 1.7509765625]
loadavg end:    [1.70703125, 1.35595703125, 1.69970703125]
go:             0.19.1 (development version) sha256=98920bb6a2d86546…
rust:           go-carbon-rs 0.1.0 (oracle: go-graphite/go-carbon v0.19.1) sha256=b2eadb7cc0cedc96…
payload:        250 series × 14000 1s slots (3,500,000 unique pairs), schema 1s:4h
```

## steady

Fixed offered rate over TCP for a fixed window. Measures achieved throughput, CPU per line, peak RSS, and ClickHouse batch write latency.

Config: `rate=50000/s, duration=15.0s, senders=4, transport=tcp, schema=1s:4h`

Delivery complete for every run: Go=yes, Rust=yes.

| Metric | Go (oracle, Whisper) | Rust (subject, ClickHouse) | Rust vs Go |
| --- | --- | --- | --- |
| Sent lines | 750,000 (750,000–750,000) | 750,000 (750,000–750,000) | same |
| Stored lines | 750,000 (750,000–750,000) | 750,000 (750,000–750,000) | same |
| Unique stored | 750,000 (750,000–750,000) | 750,000 (750,000–750,000) | same |
| Missing | 0 (0–0) | 0 (0–0) | same |
| Achieved send lines/s | 50,064.941 (50,064.528–50,064.992) | 50,064.916 (50,064.797–50,065.131) | same |
| End-to-end stored lines/s | 45,965.578 (45,922.958–45,992.022) | 49,555.918 (49,551.597–49,571.065) | 7.8% higher (better) |
| Send window s | 14.981 (14.981–14.981) | 14.981 (14.98–14.981) | same |
| Drain s | 1.336 (1.327–1.351) | 0.154 (0.149–0.155) | differs |
| CPU seconds | 2.44 (2.43–2.44) | 0.66 (0.63–0.66) | differs |
| CPU µs/line | 3.25 (3.24–3.25) | 0.88 (0.84–0.88) | 72.9% lower (better) |
| CPU % of budget | 7.5 (7.4–7.5) | 2.2 (2.1–2.2) | differs |
| Peak RSS MB | 32.6 (32.4–33.2) | 7.2 (7.1–7.3) | 77.9% lower (better) |
| ClickHouse write p50 ms | n/a | 59 (59–59) | n/a |
| ClickHouse write p95 ms | n/a | 59 (59–59) | n/a |
| ClickHouse write p99 ms | n/a | 60 (60–60) | n/a |
| ClickHouse write mean ms | n/a | 58.754 (58.694–58.79) | n/a |
| ClickHouse batches | n/a | 248 (248–248) | n/a |

ClickHouse latency source: `system.query_log`.

## throughput

Closed-loop TCP load of 1,000,000 unique lines sent as fast as the server accepts them, then drained. Measures send rate, end-to-end stored lines/s (including drain), CPU per line, peak RSS, and ClickHouse batch write latency.

Config: `closed-loop, lines=1,000,000, senders=4, transport=tcp, schema=1s:4h`

Delivery complete for every run: Go=yes, Rust=yes.

| Metric | Go (oracle, Whisper) | Rust (subject, ClickHouse) | Rust vs Go |
| --- | --- | --- | --- |
| Sent lines | 1,000,000 (1,000,000–1,000,000) | 1,000,000 (1,000,000–1,000,000) | same |
| Stored lines | 1,000,000 (1,000,000–1,000,000) | 1,000,000 (1,000,000–1,000,000) | same |
| Unique stored | 1,000,000 (1,000,000–1,000,000) | 1,000,000 (1,000,000–1,000,000) | same |
| Missing | 0 (0–0) | 0 (0–0) | same |
| Achieved send lines/s | 2,703,752.351 (2,563,630.37–3,405,269.388) | 5,942,925.016 (5,664,352.216–6,441,665.724) | 119.8% higher (better) |
| End-to-end stored lines/s | 500,971.388 (467,175.939–511,828.662) | 127,506.216 (127,203.921–127,759.445) | 74.5% lower (worse) |
| Send window s | 0.37 (0.294–0.39) | 0.168 (0.155–0.177) | differs |
| Drain s | 1.66 (1.606–1.771) | 7.685 (7.659–7.688) | differs |
| CPU seconds | 0.81 (0.79–0.85) | 0.57 (0.55–0.58) | differs |
| CPU µs/line | 0.81 (0.79–0.85) | 0.57 (0.55–0.58) | 29.6% lower (better) |
| CPU % of budget | 20.2 (18.9–21.3) | 3.6 (3.5–3.7) | differs |
| Peak RSS MB | 52.4 (52.3–57.3) | 23.3 (23.2–23.8) | 55.5% lower (better) |
| ClickHouse write p50 ms | n/a | 58 (58–58) | n/a |
| ClickHouse write p95 ms | n/a | 59 (59–59) | n/a |
| ClickHouse write p99 ms | n/a | 61 (61–63) | n/a |
| ClickHouse write mean ms | n/a | 58.024 (57.984–58.299) | n/a |
| ClickHouse batches | n/a | 127 (127–128) | n/a |

ClickHouse latency source: `system.query_log`.

## Regression gate

No regression beyond configured tolerances.

## Methodology and limitations

- Payload is deterministic: `bench.series.NNNNN <value> <aligned-timestamp>`; every line has a unique (series, timestamp) pair inside the `1s:4h` retention window, so both Whisper point counts and ClickHouse unique rows verify full delivery.
- The oracle runs `go-carbon v0.19.1` at commit `9a857e8fb988b2ca75d15669d789f617ab014328` with Whisper workers = server CPU count and `max-cpu` = server CPU count. The subject uses ClickHouse batch-size 5000 and flush-interval 100ms. Both use `[cache] max-size = 6000000`, `[tcp]` only, `[udp]`/`[pickle]` disabled.
- ClickHouse writes are measured against the pinned ClickHouse 26.3.78.119 defaults (`async_insert=1`, `wait_for_async_insert=1`, `async_insert_busy_timeout_min_ms=50`), so each batch INSERT latency includes that async flush wait. Oracle drain completion is detected by polling `whisperdump -summary`; reported drain time includes poll granularity (up to one dump pass, under a second).
- Shared-host load average is recorded because the benchmark host is shared; absolute numbers are evidence for this pinned environment, not a production SLA. See `bench/README.md` for the full methodology and CI/budget policy.
