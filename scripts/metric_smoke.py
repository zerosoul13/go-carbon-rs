#!/usr/bin/env python3
"""Smoke-check the go-carbon-rs Prometheus endpoint against the shared contract.

Checks the `brownfield_ingest_*` metric names, labels, and shared histogram
buckets from graphite-rs-stack `docs/metrics-contract.md`, and optionally sends
a small plaintext workload to prove the counters move.
"""

from __future__ import annotations

import argparse
import re
import socket
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Dict, List, Optional, Sequence, Tuple

BUCKETS = ["0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1.0", "2.5", "5.0", "10.0"]
REQUIRED_SERIES = [
    'brownfield_ingest_build_info{component="ingest"',
    'brownfield_ingest_points_received_total{protocol="tcp"}',
    'brownfield_ingest_points_received_total{protocol="udp"}',
    'brownfield_ingest_points_accepted_total',
    'brownfield_ingest_points_rejected_total{reason="parse"}',
    'brownfield_ingest_points_rejected_total{reason="invalid"}',
    'brownfield_ingest_points_rejected_total{reason="invalid_name"}',
    'brownfield_ingest_points_rejected_total{reason="retention"}',
    'brownfield_ingest_points_rejected_total{reason="queue_full"}',
    'brownfield_ingest_queue_depth',
    'brownfield_ingest_clickhouse_rows_written_total',
    'brownfield_ingest_clickhouse_write_errors_total',
    'brownfield_ingest_clickhouse_batches_written_total',
    'brownfield_ingest_clickhouse_write_duration_seconds_sum',
    'brownfield_ingest_clickhouse_write_duration_seconds_count',
]
SAMPLE_RE = re.compile(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{[^}]*\})?\s+([^\s]+)")


class SmokeError(RuntimeError):
    pass


def fetch_metrics(url: str, timeout: float = 5.0) -> Dict[str, float]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            body = response.read().decode("utf-8", errors="replace")
            content_type = response.headers.get("Content-Type", "")
    except (urllib.error.URLError, OSError) as exc:
        raise SmokeError(f"GET {url} failed: {exc}") from exc
    if "text/plain" not in content_type:
        raise SmokeError(f"unexpected Content-Type for metrics: {content_type!r}")
    samples: Dict[str, float] = {}
    for line in body.splitlines():
        if not line or line.startswith("#"):
            continue
        match = SAMPLE_RE.match(line)
        if not match:
            continue
        name, labels, raw = match.groups()
        key = f"{name}{labels or ''}"
        try:
            samples[key] = float(raw)
        except ValueError:
            continue
    return samples


def check_readyz(metrics_url: str) -> None:
    parsed = urllib.parse.urlsplit(metrics_url)
    ready_url = urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, "/readyz", "", ""))
    try:
        with urllib.request.urlopen(ready_url, timeout=5.0) as response:
            if response.status != 200:
                raise SmokeError(f"/readyz returned HTTP {response.status}")
    except (urllib.error.URLError, OSError) as exc:
        raise SmokeError(f"/readyz failed: {exc}") from exc


def check_contract(samples: Dict[str, float]) -> List[str]:
    problems: List[str] = []
    for prefix in REQUIRED_SERIES:
        if not any(key.startswith(prefix) for key in samples):
            problems.append(f"missing required series {prefix!r}")
    build_info = next(
        (value for key, value in samples.items() if key.startswith("brownfield_ingest_build_info{")),
        None,
    )
    if build_info != 1.0:
        problems.append(f"brownfield_ingest_build_info must equal 1, got {build_info!r}")
    bucket_keys = [
        key
        for key in samples
        if key.startswith("brownfield_ingest_clickhouse_write_duration_seconds_bucket{le=")
    ]
    observed_bounds = set()
    for key in bucket_keys:
        match = re.search(r'le="([^"]+)"', key)
        if match and match.group(1) != "+Inf":
            try:
                observed_bounds.add(float(match.group(1)))
            except ValueError:
                pass
    for bucket in BUCKETS:
        if float(bucket) not in observed_bounds:
            problems.append(f"missing histogram bucket le={bucket}")
    if not any(key.endswith('le="+Inf"}') for key in bucket_keys):
        problems.append("missing +Inf histogram bucket")
    return problems


def send_workload(host: str, port: int, metric: str, base: int, timeout: float = 5.0) -> int:
    points = [(base - 180, 10.0), (base - 120, 20.0), (base - 60, 30.0)]
    payload = "".join(f"{metric} {value} {timestamp}\n" for timestamp, value in points)
    with socket.create_connection((host, port), timeout=timeout) as connection:
        connection.sendall(payload.encode("utf-8"))
    return len(points)


def value(samples: Dict[str, float], key: str) -> Optional[float]:
    return samples.get(key)


def wait_for_flush(metrics_url: str, minimum_rows: float, timeout: float) -> Dict[str, float]:
    deadline = time.monotonic() + timeout
    while True:
        samples = fetch_metrics(metrics_url)
        rows = value(samples, "brownfield_ingest_clickhouse_rows_written_total") or 0.0
        if rows >= minimum_rows:
            return samples
        if time.monotonic() >= deadline:
            raise SmokeError(
                f"rows_written_total did not reach {minimum_rows} within {timeout:.0f}s (got {rows})"
            )
        time.sleep(0.5)


def run(args: argparse.Namespace) -> int:
    checks: List[Tuple[str, bool, str]] = []
    try:
        check_readyz(args.url)
        checks.append(("readyz", True, "/readyz returned HTTP 200"))
        before = fetch_metrics(args.url)
    except SmokeError as exc:
        print(f"FAIL  endpoint: {exc}")
        return 1
    problems = check_contract(before)
    checks.append(
        (
            "metric-contract",
            not problems,
            "all required series and buckets present" if not problems else "; ".join(problems),
        )
    )
    if args.send:
        host, _, port_text = args.send.rpartition(":")
        try:
            port = int(port_text)
            base = (int(time.time()) // 60) * 60
            metric = f"smoke.go_carbon_rs.{int(time.time() * 1000)}"
            sent = send_workload(host or "127.0.0.1", port, metric, base)
            after = wait_for_flush(
                args.url,
                (value(before, "brownfield_ingest_clickhouse_rows_written_total") or 0.0) + sent,
                args.wait_seconds,
            )
            deltas = {
                'brownfield_ingest_points_received_total{protocol="tcp"}': sent,
                "brownfield_ingest_points_accepted_total": sent,
                "brownfield_ingest_clickhouse_rows_written_total": sent,
            }
            for key, minimum in deltas.items():
                delta = (value(after, key) or 0.0) - (value(before, key) or 0.0)
                checks.append(
                    (
                        f"delta:{key}",
                        delta >= minimum,
                        f"delta {delta:g}, expected >= {minimum}",
                    )
                )
            batches_delta = (value(after, "brownfield_ingest_clickhouse_batches_written_total") or 0.0) - (
                value(before, "brownfield_ingest_clickhouse_batches_written_total") or 0.0
            )
            duration_delta = (
                value(after, "brownfield_ingest_clickhouse_write_duration_seconds_count") or 0.0
            ) - (value(before, "brownfield_ingest_clickhouse_write_duration_seconds_count") or 0.0)
            checks.append(("delta:batches", batches_delta >= 1, f"delta {batches_delta:g}"))
            checks.append(("delta:write-latency", duration_delta >= 1, f"delta {duration_delta:g}"))
        except (OSError, ValueError, SmokeError) as exc:
            checks.append(("workload", False, str(exc)))

    failed = 0
    for name, passed, detail in checks:
        print(f"{'PASS' if passed else 'FAIL'}  {name}: {detail}")
        if not passed:
            failed += 1
    print(f"Summary: {len(checks) - failed} passed, {failed} failed ({len(checks)} total)")
    return 0 if failed == 0 else 1


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:9100/metrics")
    parser.add_argument(
        "--send",
        help="optional host:port to send 3 plaintext points and check counter movement",
    )
    parser.add_argument("--wait-seconds", type=float, default=15.0)
    args = parser.parse_args(argv)
    return run(args)


if __name__ == "__main__":
    raise SystemExit(main())
