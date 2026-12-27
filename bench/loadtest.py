#!/usr/bin/env python3
"""Reproducible Go (oracle) vs Rust (subject) go-carbon ingest benchmark.

The pinned go-carbon v0.19.1 oracle writes Whisper; go-carbon-rs writes
ClickHouse. Both receive the same deterministic Carbon plaintext payload over
TCP, under the same CPU affinity budget, with alternating Go/Rust run order.
The load generator runs on disjoint CPUs.

Scenarios:
  steady      fixed offered rate over TCP, measures CPU/line, peak RSS and
              ClickHouse batch write latency
  throughput  closed-loop 1,000,000-line burst, measures send and end-to-end stored lines/s

Outputs:
  bench/results/latest.json  all runs, environment, summaries, gate results
  bench/results/latest.md    human-readable side-by-side tables

See bench/README.md for methodology and caveats. Use bench/soak.py for the
retention/restart/sustained-load soak, and bench/bench.py for the short CI gate.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import math
import os
import pathlib
import platform
import re
import secrets
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
DEFAULT_ORACLE = ROOT / "target/oracle/go-carbon"
DEFAULT_WHISPERDUMP = ROOT / "target/oracle/whisperdump"
DEFAULT_SUBJECT = ROOT / "target/release/go-carbon-rs"
DEFAULT_REPORT = ROOT / "bench/results/latest.json"
DEFAULT_MARKDOWN = ROOT / "bench/results/latest.md"
DEFAULT_BASELINE = ROOT / "bench/results/baseline.json"
DEFAULT_BASELINE_MANIFEST = ROOT / "bench/baselines.json"
DEFAULT_BUDGETS = ROOT / "bench/budgets.json"
TICK = os.sysconf("SC_CLK_TCK")

# Deterministic payload geometry. 1s:4h schema means one slot per second and
# 14,400 slots in the 4h retention window; we use 14,000 slots (oldest ~3.89h)
# across 250 series (3.5M unique series+timestamp pairs). Fewer series keeps
# Whisper's per-metric open/update/close cost representative instead of making
# file-creation overhead dominate.
SCHEMA_TEXT = "[default]\npattern = .*\nretentions = 1s:4h\n"
SECONDS_PER_POINT = 1
SERIES_COUNT = 250
SLOTS_PER_SERIES = 14000
MAX_UNIQUE_PAIRS = SERIES_COUNT * SLOTS_PER_SERIES
CHUNK_LINES = 8192
PAYLOAD_PREFIX = "bench.series."

HIST_NAME = "brownfield_ingest_clickhouse_write_duration_seconds"

SCENARIOS = {
    "steady": {
        "description": (
            "Fixed offered rate over TCP for a fixed window. Measures achieved "
            "throughput, CPU per line, peak RSS, and ClickHouse batch write latency."
        ),
        "rate": 50_000,
        "duration": 15.0,
        "senders": 4,
    },
    "throughput": {
        "description": (
            "Closed-loop TCP load of 1,000,000 unique lines sent as fast as the server "
            "accepts them, then drained. Measures send rate, end-to-end stored lines/s "
            "(including drain), CPU per line, peak RSS, and ClickHouse batch write latency."
        ),
        "rate": None,
        "lines": 1_000_000,
        "senders": 4,
    },
}

SAMPLE_RE = re.compile(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+(\S+)$")


# ---------------------------------------------------------------------------
# Process, HTTP and Prometheus helpers (also reused by bench/soak.py)
# ---------------------------------------------------------------------------


def parse_labels(text: str | None) -> dict[str, str]:
    labels: dict[str, str] = {}
    if not text:
        return labels
    for part in text.split(","):
        if "=" not in part:
            continue
        key, value = part.split("=", 1)
        value = value.strip()
        if len(value) >= 2 and value[0] == '"' and value[-1] == '"':
            value = value[1:-1]
        labels[key.strip()] = value
    return labels


def parse_prometheus(text: str) -> list[tuple[str, dict[str, str], float]]:
    samples: list[tuple[str, dict[str, str], float]] = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        match = SAMPLE_RE.match(line)
        if not match:
            continue
        try:
            value = float(match.group(3))
        except ValueError:
            continue
        samples.append((match.group(1), parse_labels(match.group(2)), value))
    return samples


def sum_metric(
    samples: list[tuple[str, dict[str, str], float]], name: str, **filters: str
) -> float:
    total = 0.0
    for metric_name, labels, value in samples:
        if metric_name != name:
            continue
        if any(labels.get(key) != str(want) for key, want in filters.items()):
            continue
        total += value
    return total


def histogram_snapshot(
    samples: list[tuple[str, dict[str, str], float]], base: str
) -> dict[str, object]:
    buckets: dict[str, float] = {}
    for name, labels, value in samples:
        if name == f"{base}_bucket":
            le = labels.get("le", "")
            buckets[le] = buckets.get(le, 0.0) + value
    return {
        "buckets": buckets,
        "sum": sum_metric(samples, f"{base}_sum"),
        "count": sum_metric(samples, f"{base}_count"),
    }


def histogram_quantile(q: float, buckets: dict[str, float], count: float) -> float | None:
    if count <= 0:
        return None
    items: list[tuple[float, float]] = []
    for le_text, cumulative in buckets.items():
        le = math.inf if le_text.lower() in ("+inf", "inf") else float(le_text)
        items.append((le, cumulative))
    items.sort()
    rank = q * count
    previous_le = 0.0
    previous_cumulative = 0.0
    for le, cumulative in items:
        if cumulative >= rank:
            if math.isinf(le):
                return previous_le
            if cumulative == previous_cumulative:
                return le
            return previous_le + (le - previous_le) * (
                (rank - previous_cumulative) / (cumulative - previous_cumulative)
            )
        previous_le = le
        previous_cumulative = cumulative
    return None


def histogram_delta(
    before: dict[str, object], after: dict[str, object], base: str
) -> dict[str, float | int | None]:
    before_buckets = before["buckets"]
    after_buckets = after["buckets"]
    assert isinstance(before_buckets, dict) and isinstance(after_buckets, dict)
    deltas: dict[str, float] = {}
    for le in set(before_buckets) | set(after_buckets):
        delta = float(after_buckets.get(le, 0.0)) - float(before_buckets.get(le, 0.0))
        deltas[le] = max(0.0, delta)
    count = float(after["count"]) - float(before["count"])
    total_seconds = float(after["sum"]) - float(before["sum"])
    p50 = histogram_quantile(0.50, deltas, count)
    p95 = histogram_quantile(0.95, deltas, count)
    p99 = histogram_quantile(0.99, deltas, count)
    return {
        "count": int(round(count)),
        "sum_seconds": total_seconds,
        "mean_ms": (total_seconds / count * 1000.0) if count > 0 else None,
        "p50_ms": (p50 * 1000.0) if p50 is not None else None,
        "p95_ms": (p95 * 1000.0) if p95 is not None else None,
        "p99_ms": (p99 * 1000.0) if p99 is not None else None,
    }


def http_get(url: str, timeout: float = 3.0) -> str:
    with urllib.request.urlopen(url, timeout=timeout) as response:
        return response.read().decode("utf-8", "replace")


def ch_query(url: str, sql: str, timeout: float = 120.0) -> str:
    headers: dict[str, str] = {}
    user = os.environ.get("CLICKHOUSE_USER")
    password = os.environ.get("CLICKHOUSE_PASSWORD")
    if user:
        headers["X-ClickHouse-User"] = user
    if password:
        headers["X-ClickHouse-Key"] = password
    request = urllib.request.Request(
        url.rstrip("/") + "/",
        data=sql.encode("utf-8"),
        headers=headers,
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return response.read().decode("utf-8", "replace").strip()


def wait_for(
    predicate,
    timeout: float,
    interval: float,
    description: str,
    process: subprocess.Popen | None = None,
    log_path: pathlib.Path | None = None,
) -> None:
    deadline = time.monotonic() + timeout
    last_error = ""
    while time.monotonic() < deadline:
        if process is not None and process.poll() is not None:
            raise RuntimeError(
                f"{description}: process exited {process.returncode}\n{log_tail(log_path)}"
            )
        try:
            if predicate():
                return
        except Exception as exc:  # noqa: BLE001 - diagnostics only
            last_error = repr(exc)
        time.sleep(interval)
    raise RuntimeError(
        f"timeout waiting for {description} ({last_error})\n{log_tail(log_path)}"
    )


def proc_metrics(pid: int) -> tuple[float, float, float]:
    """Return (CPU seconds, VmHWM MB, VmRSS MB) for a live process."""
    fields = pathlib.Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
    cpu = (int(fields[11]) + int(fields[12])) / TICK
    status = pathlib.Path(f"/proc/{pid}/status").read_text()
    peak = int(status.split("VmHWM:")[1].split()[0]) / 1024.0
    rss = int(status.split("VmRSS:")[1].split()[0]) / 1024.0
    return cpu, peak, rss


def log_tail(path: pathlib.Path | None, limit: int = 3000) -> str:
    if path is None:
        return ""
    try:
        return path.read_text(errors="replace")[-limit:]
    except OSError:
        return ""


def reserve_ports(count: int) -> list[int]:
    socks: list[socket.socket] = []
    try:
        for _ in range(count):
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.bind(("127.0.0.1", 0))
            socks.append(sock)
        return [int(sock.getsockname()[1]) for sock in socks]
    finally:
        for sock in socks:
            sock.close()


def try_connect(port: int, timeout: float = 0.5) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=timeout):
            return True
    except OSError:
        return False


def stop_process(process: subprocess.Popen, timeout: float = 20.0) -> int | None:
    if process.poll() is None:
        process.send_signal(signal.SIGTERM)
        try:
            process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
    return process.returncode


def toml_escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"')


def parse_cpu_list(text: str) -> list[int]:
    cpus: list[int] = []
    for part in text.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            start, end = part.split("-", 1)
            cpus.extend(range(int(start), int(end) + 1))
        else:
            cpus.append(int(part))
    return cpus


def set_server_affinity(cpus: list[int]) -> tuple[list[int], int, str]:
    """Pin load-generator helpers to disjoint CPUs; return server cpus, nproc, label."""
    available = sorted(os.sched_getaffinity(0))
    if not cpus:
        return [], len(available), ""
    cpus = [cpu for cpu in cpus if cpu in available]
    if not cpus:
        raise SystemExit(f"none of the requested server CPUs are available: {available}")
    helper_cpus = [cpu for cpu in available if cpu not in cpus][:4]
    if not helper_cpus:
        helper_cpus = cpus
    os.sched_setaffinity(0, helper_cpus)
    return cpus, len(available), ",".join(str(cpu) for cpu in cpus)


# ---------------------------------------------------------------------------
# Config generation and process launch
# ---------------------------------------------------------------------------


def oracle_config(
    *,
    data_dir: pathlib.Path,
    schema_path: pathlib.Path,
    tags_dir: pathlib.Path,
    port: int,
    pickle_port: int,
    prom_port: int,
    cpu_count: int,
) -> str:
    return f"""[common]
user = ""
max-cpu = {max(1, cpu_count)}
metric-interval = "1m0s"
metric-endpoint = "local"

[whisper]
enabled = true
data-dir = "{toml_escape(str(data_dir))}"
schemas-file = "{toml_escape(str(schema_path))}"
aggregation-file = ""
workers = {max(1, cpu_count)}
max-updates-per-second = 0
sparse-create = false
physical-size-factor = 0.75
flock = false
compressed = false
hash-filenames = false
remove-empty-file = false
online-migration = false

[cache]
max-size = 6000000
write-strategy = "max"
bloom-size = 0

[udp]
listen = "127.0.0.1:{port}"
enabled = false
buffer-size = 0

[tcp]
listen = "127.0.0.1:{port}"
enabled = true
buffer-size = 0

[pickle]
listen = "127.0.0.1:{pickle_port}"
max-message-size = 67108864
enabled = false
buffer-size = 0

[tags]
enabled = true
tagdb-url = "http://127.0.0.1:1"
local-dir = "{toml_escape(str(tags_dir))}"
tagdb-timeout = "50ms"

[carbonlink]
enabled = false
[grpc]
enabled = false
[carbonserver]
enabled = false
[dump]
enabled = false
[pprof]
listen = "127.0.0.1:{prom_port}"
enabled = false
[prometheus]
enabled = true
endpoint = "/metrics"

[[logging]]
logger = ""
file = "stdout"
level = "error"
encoding = "console"
"""


def subject_config(
    *,
    whisper_dir: pathlib.Path,
    schema_path: pathlib.Path,
    tags_dir: pathlib.Path,
    port: int,
    pickle_port: int,
    prom_port: int,
    clickhouse_url: str,
    database: str,
    batch_size: int = 1000,
    flush_interval: str = "100ms",
    cache_max_size: int = 6_000_000,
    clickhouse_user: str | None = None,
    clickhouse_password: str | None = None,
) -> str:
    if clickhouse_user is None:
        clickhouse_user = os.environ.get("CLICKHOUSE_USER")
    if clickhouse_password is None:
        clickhouse_password = os.environ.get("CLICKHOUSE_PASSWORD")
    auth_lines = ""
    if clickhouse_user:
        auth_lines += f'user = "{toml_escape(clickhouse_user)}"\n'
    if clickhouse_password:
        auth_lines += f'password = "{toml_escape(clickhouse_password)}"\n'
    return f"""[common]
user = ""
max-cpu = 2
metric-interval = "1m0s"
metric-endpoint = "local"

[whisper]
data-dir = "{toml_escape(str(whisper_dir))}"
schemas-file = "{toml_escape(str(schema_path))}"
aggregation-file = ""
workers = 1
max-updates-per-second = 0
sparse-create = false
physical-size-factor = 0.75
flock = false
compressed = false
hash-filenames = false
remove-empty-file = false
online-migration = false

[cache]
max-size = {cache_max_size}
write-strategy = "max"
bloom-size = 0

[udp]
listen = "127.0.0.1:{port}"
enabled = false
buffer-size = 0

[tcp]
listen = "127.0.0.1:{port}"
enabled = true
buffer-size = 0

[pickle]
listen = "127.0.0.1:{pickle_port}"
max-message-size = 67108864
enabled = false
buffer-size = 0

[tags]
enabled = true
tagdb-url = "http://127.0.0.1:1"
local-dir = "{toml_escape(str(tags_dir))}"
tagdb-timeout = "50ms"

[carbonlink]
enabled = false
[grpc]
enabled = false
[carbonserver]
enabled = false
[dump]
enabled = false
[pprof]
listen = "127.0.0.1:0"
enabled = false
[prometheus]
enabled = true
endpoint = "/metrics"
listen = "127.0.0.1:{prom_port}"

[[logging]]
logger = ""
file = "stdout"
level = "error"
encoding = "console"

[clickhouse]
url = "{toml_escape(clickhouse_url)}"
{auth_lines}database = "{database}"
table = "metrics"
batch-size = {batch_size}
flush-interval = "{flush_interval}"
timeout = "10s"
connect-retries = 10
connect-retry-interval = "100ms"
ttl = "0s"
auto-migrate = true
"""


def start_process(
    binary: pathlib.Path,
    config_path: pathlib.Path,
    log_path: pathlib.Path,
    server_cpus: list[int],
    *,
    gomaxprocs: int | None = None,
) -> subprocess.Popen:
    cmd: list[str] = []
    if server_cpus:
        cmd.extend(["taskset", "-c", ",".join(str(cpu) for cpu in server_cpus)])
    cmd.extend([str(binary), "-config", str(config_path)])
    env = os.environ.copy()
    if gomaxprocs is not None:
        env["GOMAXPROCS"] = str(max(1, gomaxprocs))
    with open(log_path, "wb") as log:
        return subprocess.Popen(
            cmd, stdout=log, stderr=subprocess.STDOUT, env=env
        )


# ---------------------------------------------------------------------------
# Deterministic payload and load generation
# ---------------------------------------------------------------------------


class PayloadCapacityError(RuntimeError):
    pass


def make_anchor(now: float | None = None) -> int:
    now = time.time() if now is None else now
    return int(now // 60) * 60


class Payload:
    """Allocates unique (series, timestamp) pairs from a fixed budget.

    `allocate(n)` hands out the next n sequential indices across sender threads.
    Line i maps to series i % SERIES_COUNT and slot (i // SERIES_COUNT) % SLOTS;
    timestamps are aligned to the 1s archive and lie inside 1s:4h retention.
    """

    def __init__(self, anchor: int) -> None:
        self.anchor = anchor
        self.lock = threading.Lock()
        self.next_index = 0
        self.series = [f"bench.series.{i:05d}" for i in range(SERIES_COUNT)]
        self.values = [f"{1.0 + (i % 97) * 0.5:.1f}" for i in range(97)]
        self.timestamps = [
            str(anchor - SECONDS_PER_POINT * (SLOTS_PER_SERIES - slot))
            for slot in range(SLOTS_PER_SERIES)
        ]

    def allocate(self, count: int) -> int:
        with self.lock:
            start = self.next_index
            if start + count > MAX_UNIQUE_PAIRS:
                raise PayloadCapacityError(
                    f"payload capacity exhausted: {start}+{count} > {MAX_UNIQUE_PAIRS}; "
                    "reduce duration/rate or raise SERIES_COUNT"
                )
            self.next_index = start + count
            return start

    def checkpoint(self) -> int:
        with self.lock:
            return self.next_index

    def restore(self, index: int) -> None:
        with self.lock:
            self.next_index = index

    def lines(self, start: int, count: int) -> bytes:
        series = self.series
        timestamps = self.timestamps
        values = self.values
        chunk: list[str] = []
        for index in range(start, start + count):
            series_index = index % SERIES_COUNT
            slot = (index // SERIES_COUNT) % SLOTS_PER_SERIES
            chunk.append(
                f"{series[series_index]} {values[index % 97]} {timestamps[slot]}\n"
            )
        return "".join(chunk).encode("ascii")


def _connect(port: int) -> socket.socket:
    sock = socket.create_connection(("127.0.0.1", port), timeout=10)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    sock.settimeout(60)
    return sock


def _send_fixed_rate(
    port: int,
    payload: Payload,
    rate: int,
    duration: float,
    senders: int,
) -> dict[str, object]:
    total = int(round(rate * duration))
    if total > MAX_UNIQUE_PAIRS:
        raise PayloadCapacityError(
            f"scenario needs {total} unique pairs, capacity is {MAX_UNIQUE_PAIRS}"
        )
    base, remainder = divmod(total, senders)
    counts = [base + (1 if index < remainder else 0) for index in range(senders)]
    connected = threading.Barrier(senders + 1)
    start_event = threading.Event()
    start_time = [0.0]
    results: list[dict[str, object]] = [
        {"sent": 0, "last": 0.0, "error": None} for _ in range(senders)
    ]

    def worker(worker_id: int, count: int) -> None:
        result = results[worker_id]
        sock = None
        try:
            sock = _connect(port)
            connected.wait(timeout=15)
            start_event.wait(timeout=15)
            sent = 0
            last = start_time[0]
            ticks = max(1, int(round(duration / 0.02)))
            tick_duration = duration / ticks
            for tick in range(1, ticks + 1):
                target = int(round(count * tick / ticks))
                batch = target - sent
                if batch > 0:
                    start_index = payload.allocate(batch)
                    sock.sendall(payload.lines(start_index, batch))
                    sent += batch
                    last = time.monotonic()
                delay = start_time[0] + tick * tick_duration - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
            result["sent"] = sent
            result["last"] = last
        except Exception as exc:  # noqa: BLE001 - reported in results
            result["error"] = repr(exc)
            result["sent"] = int(result.get("sent", 0))
        finally:
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass

    threads = [
        threading.Thread(target=worker, args=(index, counts[index]), daemon=True)
        for index in range(senders)
    ]
    for thread in threads:
        thread.start()
    connected.wait(timeout=20)
    start_time[0] = time.monotonic()
    start_event.set()
    for thread in threads:
        thread.join(timeout=duration + 120)
    errors = [r["error"] for r in results if r["error"]]
    sent_total = sum(int(r["sent"]) for r in results)
    last_send = max(float(r["last"]) for r in results)
    return {
        "sent": sent_total,
        "send_window_s": max(0.0, last_send - start_time[0]),
        "start_time": start_time[0],
        "errors": errors,
        "capacity_exhausted": False,
    }


def _send_saturated(
    port: int,
    payload: Payload,
    total_lines: int,
    senders: int,
) -> dict[str, object]:
    if total_lines > MAX_UNIQUE_PAIRS:
        raise PayloadCapacityError(
            f"scenario needs {total_lines} unique pairs, capacity is {MAX_UNIQUE_PAIRS}"
        )
    connected = threading.Barrier(senders + 1)
    start_event = threading.Event()
    start_time = [0.0]
    remaining_lock = threading.Lock()
    remaining = [total_lines]
    results: list[dict[str, object]] = [
        {"sent": 0, "last": 0.0, "error": None, "exhausted": False}
        for _ in range(senders)
    ]

    def worker(worker_id: int) -> None:
        result = results[worker_id]
        sock = None
        try:
            sock = _connect(port)
            connected.wait(timeout=15)
            start_event.wait(timeout=15)
            sent = 0
            last = start_time[0]
            while True:
                with remaining_lock:
                    if remaining[0] <= 0:
                        break
                    batch = min(CHUNK_LINES, remaining[0])
                    remaining[0] -= batch
                    start_index = payload.allocate(batch)
                sock.sendall(payload.lines(start_index, batch))
                sent += batch
                last = time.monotonic()
            result["sent"] = sent
            result["last"] = last
        except Exception as exc:  # noqa: BLE001 - reported in results
            result["error"] = repr(exc)
            result["sent"] = int(result.get("sent", 0))
        finally:
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass

    threads = [
        threading.Thread(target=worker, args=(index,), daemon=True)
        for index in range(senders)
    ]
    for thread in threads:
        thread.start()
    connected.wait(timeout=20)
    start_time[0] = time.monotonic()
    start_event.set()
    for thread in threads:
        thread.join(timeout=600)
    errors = [r["error"] for r in results if r["error"]]
    sent_total = sum(int(r["sent"]) for r in results)
    last_send = max(float(r["last"]) for r in results)
    return {
        "sent": sent_total,
        "send_window_s": max(0.0, last_send - start_time[0]),
        "start_time": start_time[0],
        "errors": errors,
        "capacity_exhausted": any(bool(r["exhausted"]) for r in results),
    }


# ---------------------------------------------------------------------------
# Oracle and subject runners
# ---------------------------------------------------------------------------


def whisper_summary(
    whisperdump: pathlib.Path, root: pathlib.Path, now: int, prefix: str = PAYLOAD_PREFIX
) -> dict[str, int]:
    output = subprocess.check_output(
        [
            str(whisperdump),
            "-root",
            str(root),
            "-now",
            str(now),
            "-summary",
            "-prefix",
            prefix,
        ],
        text=True,
        timeout=120,
    )
    data = json.loads(output)
    return {key: int(value) for key, value in data.items()}


def wait_whisper_points(
    whisperdump: pathlib.Path,
    root: pathlib.Path,
    expected: int,
    timeout: float,
    process: subprocess.Popen,
    log_path: pathlib.Path,
) -> tuple[int, float]:
    deadline = time.monotonic() + timeout
    last = 0
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(
                f"oracle exited {process.returncode} while draining\n{log_tail(log_path)}"
            )
        summary = whisper_summary(whisperdump, root, int(time.time()))
        last = summary["points"]
        if last >= expected:
            return last, time.monotonic()
        time.sleep(0.25)
    raise RuntimeError(
        f"oracle stored {last}/{expected} points within {timeout}s\n{log_tail(log_path)}"
    )


def run_oracle(
    *,
    binary: pathlib.Path,
    whisperdump: pathlib.Path,
    scenario: dict[str, object],
    anchor: int,
    work_root: pathlib.Path,
    server_cpus: list[int],
    clickhouse_url: str,  # accepted for signature symmetry; unused by oracle
    drain_timeout: float,
) -> dict[str, object]:
    del clickhouse_url
    name = str(scenario["name"])
    run_id = secrets.token_hex(4)
    work = work_root / f"oracle-{name}-{run_id}"
    whisper_dir = work / "whisper"
    tags_dir = work / "tags"
    whisper_dir.mkdir(parents=True, exist_ok=True)
    tags_dir.mkdir(parents=True, exist_ok=True)
    schema_path = work / "storage-schemas.conf"
    schema_path.write_text(SCHEMA_TEXT)
    config_path = work / "go-carbon.conf"
    log_path = work / "oracle.log"
    tcp_port, pickle_port, prom_port = reserve_ports(3)
    cpu_count = len(server_cpus) if server_cpus else (os.cpu_count() or 1)
    config_path.write_text(
        oracle_config(
            data_dir=whisper_dir,
            schema_path=schema_path,
            tags_dir=tags_dir,
            port=tcp_port,
            pickle_port=pickle_port,
            prom_port=prom_port,
            cpu_count=cpu_count,
        )
    )
    process = start_process(
        binary, config_path, log_path, server_cpus, gomaxprocs=cpu_count
    )
    prom_url = f"http://127.0.0.1:{prom_port}/metrics"
    try:
        wait_for(
            lambda: "metrics_received_tcp_total"
            in http_get(prom_url, timeout=2),
            25,
            0.2,
            "oracle Prometheus endpoint",
            process,
            log_path,
        )
        wait_for(
            lambda: try_connect(tcp_port),
            25,
            0.1,
            "oracle TCP listener",
            process,
            log_path,
        )
        payload = Payload(anchor)
        cpu_before, _, _ = proc_metrics(process.pid)
        if scenario["rate"] is not None:
            send = _send_fixed_rate(
                tcp_port,
                payload,
                int(scenario["rate"]),
                float(scenario["duration"]),
                int(scenario["senders"]),
            )
        else:
            send = _send_saturated(
                tcp_port,
                payload,
                int(scenario["lines"]),
                int(scenario["senders"]),
            )
        sent = int(send["sent"])
        if send["errors"] or sent == 0:
            raise RuntimeError(f"oracle sender failed: {send['errors']} sent={sent}")
        # go-carbon's Prometheus receiver counter is only refreshed by its
        # periodic stat loop, so completion is detected from stored Whisper
        # points rather than from that counter.
        stored, stored_done = wait_whisper_points(
            whisperdump,
            whisper_dir,
            sent,
            drain_timeout,
            process,
            log_path,
        )
        cpu_after, peak_rss, rss = proc_metrics(process.pid)
        wall_seconds = stored_done - float(send["start_time"])
        send_window = float(send["send_window_s"])
        cpu_seconds = cpu_after - cpu_before
        missing = max(0, sent - stored)
        result = {
            "binary": "go",
            "sent": sent,
            "stored": stored,
            "unique_stored": stored,
            "missing": missing,
            "duplicates": max(0, stored - sent),
            "delivered_all": missing == 0 and stored == sent,
            "offered_lines_per_s": scenario["rate"],
            "achieved_lines_per_s": sent / send_window if send_window > 0 else None,
            "end_to_end_lines_per_s": stored / wall_seconds if wall_seconds > 0 else None,
            "send_window_s": round(send_window, 3),
            "drain_seconds": round(max(0.0, wall_seconds - send_window), 3),
            "wall_seconds": round(wall_seconds, 3),
            "cpu_seconds": round(cpu_seconds, 3),
            "cpu_us_per_line": round(cpu_seconds * 1e6 / sent, 2) if sent else None,
            "cpu_percent_of_budget": round(
                cpu_seconds / (wall_seconds * cpu_count) * 100.0, 1
            )
            if wall_seconds > 0
            else None,
            "peak_rss_mb": round(peak_rss, 1),
            "rss_end_mb": round(rss, 1),
            "capacity_exhausted": bool(send["capacity_exhausted"]),
            "clickhouse_write_p50_ms": None,
            "clickhouse_write_p95_ms": None,
            "clickhouse_write_p99_ms": None,
            "clickhouse_write_mean_ms": None,
            "clickhouse_write_batches": None,
            "clickhouse_write_source": None,
        }
        return result
    finally:
        stop_process(process)
        shutil.rmtree(work, ignore_errors=True)


def subject_snapshot(metrics_url: str) -> dict[str, object]:
    samples = parse_prometheus(http_get(metrics_url, timeout=2))
    rejected_by_reason: dict[str, float] = {}
    for name, labels, value in samples:
        if name == "brownfield_ingest_points_rejected_total":
            reason = labels.get("reason", "")
            rejected_by_reason[reason] = rejected_by_reason.get(reason, 0.0) + value
    return {
        "received_tcp": sum_metric(
            samples, "brownfield_ingest_points_received_total", protocol="tcp"
        ),
        "accepted": sum_metric(samples, "brownfield_ingest_points_accepted_total"),
        "rejected": sum_metric(samples, "brownfield_ingest_points_rejected_total"),
        "rejected_by_reason": rejected_by_reason,
        "rows_written": sum_metric(
            samples, "brownfield_ingest_clickhouse_rows_written_total"
        ),
        "batches_written": sum_metric(
            samples, "brownfield_ingest_clickhouse_batches_written_total"
        ),
        "write_errors": sum_metric(
            samples, "brownfield_ingest_clickhouse_write_errors_total"
        ),
        "queue_depth": sum_metric(samples, "brownfield_ingest_queue_depth"),
        "hist": histogram_snapshot(samples, HIST_NAME),
    }


def wait_subject_drained(
    metrics_url: str,
    before: dict[str, object],
    sent: int,
    timeout: float,
    process: subprocess.Popen,
    log_path: pathlib.Path,
) -> dict[str, object]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(
                f"subject exited {process.returncode} while draining\n{log_tail(log_path)}"
            )
        after = subject_snapshot(metrics_url)
        accepted = float(after["accepted"]) - float(before["accepted"])
        written = float(after["rows_written"]) - float(before["rows_written"])
        errors = float(after["write_errors"]) - float(before["write_errors"])
        queue = float(after["queue_depth"])
        if errors > 0:
            raise RuntimeError(
                f"subject recorded {errors:.0f} ClickHouse write errors\n{log_tail(log_path)}"
            )
        if accepted >= sent and written >= sent and queue <= 0:
            return after
        time.sleep(0.1)
    raise RuntimeError(
        f"subject did not drain {sent} points within {timeout}s\n{log_tail(log_path)}"
    )


def query_insert_latency(
    clickhouse_url: str, database: str, expected_batches: int, timeout: float = 8.0
) -> dict[str, object] | None:
    prefix = f"INSERT INTO {database}.metrics "
    sql = (
        "SELECT count(), "
        "quantileExact(0.5)(query_duration_ms), "
        "quantileExact(0.95)(query_duration_ms), "
        "quantileExact(0.99)(query_duration_ms), "
        "avg(query_duration_ms), "
        "sum(query_duration_ms) "
        "FROM system.query_log "
        "WHERE type = 'QueryFinish' AND query_kind = 'Insert' "
        f"AND position(query, '{prefix}') > 0"
    )
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            output = ch_query(clickhouse_url, sql, timeout=30)
            if output:
                parts = output.split("\t")
                count = int(parts[0])
                if count >= expected_batches:
                    return {
                        "source": "system.query_log",
                        "batches": count,
                        "p50_ms": round(float(parts[1]), 3),
                        "p95_ms": round(float(parts[2]), 3),
                        "p99_ms": round(float(parts[3]), 3),
                        "mean_ms": round(float(parts[4]), 3),
                    }
        except Exception:  # noqa: BLE001 - query_log may be disabled/unavailable
            pass
        time.sleep(0.25)
    return None


def run_subject(
    *,
    binary: pathlib.Path,
    scenario: dict[str, object],
    anchor: int,
    work_root: pathlib.Path,
    server_cpus: list[int],
    clickhouse_url: str,
    drain_timeout: float,
    batch_size: int = 5000,
    flush_interval: str = "100ms",
) -> dict[str, object]:
    name = str(scenario["name"])
    run_id = secrets.token_hex(4)
    work = work_root / f"rust-{name}-{run_id}"
    whisper_dir = work / "whisper"
    tags_dir = work / "tags"
    whisper_dir.mkdir(parents=True, exist_ok=True)
    tags_dir.mkdir(parents=True, exist_ok=True)
    schema_path = work / "storage-schemas.conf"
    schema_path.write_text(SCHEMA_TEXT)
    database = f"bench_{name}_{run_id}"
    config_path = work / "go-carbon.conf"
    log_path = work / "subject.log"
    tcp_port, pickle_port, prom_port = reserve_ports(3)
    config_path.write_text(
        subject_config(
            whisper_dir=whisper_dir,
            schema_path=schema_path,
            tags_dir=tags_dir,
            port=tcp_port,
            pickle_port=pickle_port,
            prom_port=prom_port,
            clickhouse_url=clickhouse_url,
            database=database,
            batch_size=batch_size,
            flush_interval=flush_interval,
        )
    )
    ch_query(clickhouse_url, f"DROP DATABASE IF EXISTS {database} SYNC")
    process = start_process(binary, config_path, log_path, server_cpus)
    metrics_url = f"http://127.0.0.1:{prom_port}/metrics"
    ready_url = f"http://127.0.0.1:{prom_port}/readyz"
    cpu_count = len(server_cpus) if server_cpus else (os.cpu_count() or 1)
    try:
        def ready() -> bool:
            try:
                return http_get(ready_url, timeout=2).strip().lower() not in (
                    "",
                    "false",
                )
            except urllib.error.HTTPError:
                return False

        wait_for(ready, 30, 0.2, "subject /readyz", process, log_path)
        wait_for(
            lambda: "brownfield_ingest_points_accepted_total"
            in http_get(metrics_url, timeout=2),
            15,
            0.2,
            "subject metrics endpoint",
            process,
            log_path,
        )
        before = subject_snapshot(metrics_url)
        payload = Payload(anchor)
        cpu_before, _, _ = proc_metrics(process.pid)
        if scenario["rate"] is not None:
            send = _send_fixed_rate(
                tcp_port,
                payload,
                int(scenario["rate"]),
                float(scenario["duration"]),
                int(scenario["senders"]),
            )
        else:
            send = _send_saturated(
                tcp_port,
                payload,
                int(scenario["lines"]),
                int(scenario["senders"]),
            )
        sent = int(send["sent"])
        if send["errors"] or sent == 0:
            raise RuntimeError(f"subject sender failed: {send['errors']} sent={sent}")
        after = wait_subject_drained(
            metrics_url, before, sent, drain_timeout, process, log_path
        )
        cpu_after, peak_rss, rss = proc_metrics(process.pid)
        stored_done = time.monotonic()
        wall_seconds = stored_done - float(send["start_time"])
        send_window = float(send["send_window_s"])
        cpu_seconds = cpu_after - cpu_before
        raw_count_text, unique_text = ch_query(
            clickhouse_url,
            f"SELECT count(), uniqExact(metric, timestamp) FROM {database}.metrics",
            timeout=180,
        ).split("\t")[:2]
        raw_count = int(raw_count_text)
        unique_count = int(unique_text)
        accepted_delta = int(round(float(after["accepted"]) - float(before["accepted"])))
        written_delta = int(
            round(float(after["rows_written"]) - float(before["rows_written"]))
        )
        batches_delta = int(
            round(float(after["batches_written"]) - float(before["batches_written"]))
        )
        rejected_delta = int(round(float(after["rejected"]) - float(before["rejected"])))
        errors_delta = int(
            round(float(after["write_errors"]) - float(before["write_errors"]))
        )
        client_hist = histogram_delta(before["hist"], after["hist"], HIST_NAME)
        time.sleep(1.2)  # let ClickHouse flush query_log rows
        server_latency = query_insert_latency(
            clickhouse_url, database, max(1, batches_delta)
        )
        if server_latency is not None:
            latency = server_latency
        else:
            latency = {
                "source": "prometheus_histogram",
                "batches": batches_delta,
                "p50_ms": round(client_hist["p50_ms"], 3)
                if client_hist["p50_ms"] is not None
                else None,
                "p95_ms": round(client_hist["p95_ms"], 3)
                if client_hist["p95_ms"] is not None
                else None,
                "p99_ms": round(client_hist["p99_ms"], 3)
                if client_hist["p99_ms"] is not None
                else None,
                "mean_ms": round(client_hist["mean_ms"], 3)
                if client_hist["mean_ms"] is not None
                else None,
            }
        missing = max(0, sent - unique_count)
        result = {
            "binary": "rust",
            "sent": sent,
            "stored": raw_count,
            "unique_stored": unique_count,
            "missing": missing,
            "duplicates": max(0, raw_count - unique_count),
            "delivered_all": (
                missing == 0
                and raw_count == sent
                and accepted_delta == sent
                and written_delta == sent
                and rejected_delta == 0
                and errors_delta == 0
            ),
            "accepted": accepted_delta,
            "rows_written": written_delta,
            "rejected": rejected_delta,
            "write_errors": errors_delta,
            "offered_lines_per_s": scenario["rate"],
            "achieved_lines_per_s": sent / send_window if send_window > 0 else None,
            "end_to_end_lines_per_s": unique_count / wall_seconds
            if wall_seconds > 0
            else None,
            "send_window_s": round(send_window, 3),
            "drain_seconds": round(max(0.0, wall_seconds - send_window), 3),
            "wall_seconds": round(wall_seconds, 3),
            "cpu_seconds": round(cpu_seconds, 3),
            "cpu_us_per_line": round(cpu_seconds * 1e6 / sent, 2) if sent else None,
            "cpu_percent_of_budget": round(
                cpu_seconds / (wall_seconds * cpu_count) * 100.0, 1
            )
            if wall_seconds > 0
            else None,
            "peak_rss_mb": round(peak_rss, 1),
            "rss_end_mb": round(rss, 1),
            "capacity_exhausted": bool(send["capacity_exhausted"]),
            "clickhouse_write_batches": batches_delta,
            "clickhouse_write_source": latency["source"],
            "clickhouse_write_p50_ms": latency["p50_ms"],
            "clickhouse_write_p95_ms": latency["p95_ms"],
            "clickhouse_write_p99_ms": latency["p99_ms"],
            "clickhouse_write_mean_ms": latency["mean_ms"],
            "clickhouse_client_hist_p50_ms": round(client_hist["p50_ms"], 3)
            if client_hist["p50_ms"] is not None
            else None,
            "clickhouse_client_hist_p95_ms": round(client_hist["p95_ms"], 3)
            if client_hist["p95_ms"] is not None
            else None,
        }
        return result
    finally:
        stop_process(process)
        try:
            ch_query(clickhouse_url, f"DROP DATABASE IF EXISTS {database} SYNC")
        except Exception:  # noqa: BLE001 - cleanup best effort
            pass
        shutil.rmtree(work, ignore_errors=True)


# ---------------------------------------------------------------------------
# Environment, summaries, baseline gate
# ---------------------------------------------------------------------------


def sha256_file(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def binary_version(binary: pathlib.Path, args: list[str]) -> str:
    try:
        output = subprocess.check_output(
            [str(binary), *args], text=True, stderr=subprocess.STDOUT, timeout=10
        )
        return " ".join(line.strip() for line in output.splitlines() if line.strip())
    except Exception as exc:  # noqa: BLE001 - diagnostics only
        return f"unknown ({exc})"


def git_info() -> dict[str, object]:
    try:
        commit = subprocess.check_output(
            ["git", "-C", str(ROOT), "rev-parse", "HEAD"], text=True
        ).strip()
        status = subprocess.check_output(
            ["git", "-C", str(ROOT), "status", "--porcelain", "--untracked-files=no"],
            text=True,
        )
        return {"commit": commit, "dirty": bool(status.strip())}
    except Exception:  # noqa: BLE001
        return {"commit": None, "dirty": None}


def cpu_model() -> str:
    try:
        for line in pathlib.Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or "unknown"


def clickhouse_version(clickhouse_url: str) -> str | None:
    try:
        return ch_query(clickhouse_url, "SELECT version()", timeout=5)
    except Exception:  # noqa: BLE001
        return None


def clickhouse_settings(clickhouse_url: str) -> dict[str, str]:
    try:
        output = ch_query(
            clickhouse_url,
            "SELECT name, value FROM system.settings "
            "WHERE name IN ('async_insert','wait_for_async_insert',"
            "'async_insert_busy_timeout_min_ms','async_insert_busy_timeout_max_ms') "
            "ORDER BY name FORMAT TSV",
            timeout=5,
        )
        settings: dict[str, str] = {}
        for line in output.splitlines():
            parts = line.split("\t")
            if len(parts) == 2:
                settings[parts[0]] = parts[1]
        return settings
    except Exception:  # noqa: BLE001
        return {}


def environment_class(environ: dict[str, str] | None = None) -> str:
    """Stable environment class used to select the matching baseline.

    Baselines are hardware/runner specific: comparing absolute CPU/line across
    a workstation and a GitHub-hosted runner measures the machine, not the
    code. GitHub-hosted runs are classified by runner image and architecture;
    every other host falls back to the local class (the pinned workstation
    baseline, overridable with --baseline).
    """
    env = os.environ if environ is None else environ
    if env.get("GITHUB_ACTIONS") == "true":
        provider = (env.get("RUNNER_ENVIRONMENT") or "github-hosted").strip().lower()
        image = (env.get("ImageOS") or env.get("RUNNER_OS") or "unknown").strip().lower()
        arch = (env.get("RUNNER_ARCH") or "unknown").strip().lower()
        return f"{provider}/{image}/{arch}"
    return "local"


def runner_metadata(environ: dict[str, str] | None = None) -> dict[str, str]:
    """Non-secret GitHub Actions runner metadata captured with each report."""
    env = os.environ if environ is None else environ
    keys = [
        "GITHUB_ACTIONS",
        "RUNNER_ENVIRONMENT",
        "RUNNER_OS",
        "RUNNER_ARCH",
        "RUNNER_NAME",
        "ImageOS",
        "ImageVersion",
        "GITHUB_WORKFLOW",
        "GITHUB_JOB",
        "GITHUB_RUN_ID",
        "GITHUB_RUN_ATTEMPT",
        "GITHUB_SHA",
        "GITHUB_REF",
    ]
    return {key: env[key] for key in keys if env.get(key)}


class BaselineSelectionError(RuntimeError):
    """Raised when the gate cannot resolve a baseline for this environment."""


def load_baseline_manifest(
    path: pathlib.Path | None = None,
) -> dict[str, object]:
    manifest = load_json_if_exists(path or DEFAULT_BASELINE_MANIFEST)
    if not isinstance(manifest, dict):
        return {}
    environments = manifest.get("environments")
    return environments if isinstance(environments, dict) else {}


def select_baseline(
    selection: str,
    env_class: str,
    *,
    manifest_path: pathlib.Path | None = None,
    root: pathlib.Path = ROOT,
) -> tuple[pathlib.Path | None, str]:
    """Resolve the baseline path and its source for the current environment.

    ``selection`` is ``auto`` (choose from bench/baselines.json by environment
    class), ``none`` (record measurements without a baseline), or an explicit
    path.
    """
    if selection == "none":
        return None, "disabled"
    if selection != "auto":
        return pathlib.Path(selection), "explicit"
    environments = load_baseline_manifest(manifest_path)
    entry = environments.get(env_class)
    if entry is None:
        raise BaselineSelectionError(
            f"no committed baseline for environment class '{env_class}'; "
            "record one and add it to bench/baselines.json, or pass --baseline <path>"
        )
    relative = entry if isinstance(entry, str) else entry.get("path")
    if not isinstance(relative, str) or not relative:
        raise BaselineSelectionError(
            f"baseline manifest entry for '{env_class}' has no path"
        )
    path = pathlib.Path(relative)
    if not path.is_absolute():
        path = root / path
    return path, f"environment:{env_class}"


def validate_baseline_environment(
    baseline: dict[str, object],
    env_class: str,
    *,
    allow_legacy_local: bool = False,
) -> None:
    environment = baseline.get("environment")
    recorded = environment.get("environment_class") if isinstance(environment, dict) else None
    if recorded is None:
        if allow_legacy_local and env_class == "local":
            return
        raise BaselineSelectionError(
            f"baseline does not record environment_class (expected '{env_class}'); "
            "re-record it with this harness"
        )
    if recorded != env_class:
        raise BaselineSelectionError(
            f"baseline was recorded for environment class '{recorded}', "
            f"but this run is '{env_class}'"
        )


def environment_metadata(
    *,
    oracle: pathlib.Path,
    whisperdump: pathlib.Path,
    subject: pathlib.Path,
    clickhouse_url: str,
    server_cpus: list[int],
) -> dict[str, object]:
    return {
        "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "environment_class": environment_class(),
        "runner": runner_metadata(),
        "kernel": platform.release(),
        "machine": platform.machine(),
        "cpu_model": cpu_model(),
        "cpu_count": os.cpu_count(),
        "server_cpus": server_cpus,
        "loadavg_start": list(os.getloadavg()),
        "python": platform.python_version(),
        **git_info(),
        "clickhouse_url": clickhouse_url,
        "clickhouse_version": clickhouse_version(clickhouse_url),
        "clickhouse_settings": clickhouse_settings(clickhouse_url),
        "binaries": {
            "go": {
                "path": str(oracle),
                "version": binary_version(oracle, ["-version"]),
                "sha256": sha256_file(oracle),
                "pinned_commit": "9a857e8fb988b2ca75d15669d789f617ab014328",
            },
            "whisperdump": {
                "path": str(whisperdump),
                "sha256": sha256_file(whisperdump),
            },
            "rust": {
                "path": str(subject),
                "version": binary_version(subject, ["-version"]),
                "sha256": sha256_file(subject),
            },
        },
        "payload": {
            "series": SERIES_COUNT,
            "slots_per_series": SLOTS_PER_SERIES,
            "max_unique_pairs": MAX_UNIQUE_PAIRS,
            "schema": "1s:4h",
            "seconds_per_point": SECONDS_PER_POINT,
        },
    }


def summarize_runs(runs: list[dict[str, object]]) -> dict[str, object]:
    summary: dict[str, object] = {}
    keys = [
        "sent",
        "stored",
        "unique_stored",
        "missing",
        "achieved_lines_per_s",
        "end_to_end_lines_per_s",
        "send_window_s",
        "drain_seconds",
        "wall_seconds",
        "cpu_seconds",
        "cpu_us_per_line",
        "cpu_percent_of_budget",
        "peak_rss_mb",
        "rss_end_mb",
        "clickhouse_write_p50_ms",
        "clickhouse_write_p95_ms",
        "clickhouse_write_p99_ms",
        "clickhouse_write_mean_ms",
        "clickhouse_write_batches",
    ]
    for key in keys:
        values = [run.get(key) for run in runs if isinstance(run.get(key), (int, float))]
        if values:
            summary[key] = {
                "median": round(statistics.median(values), 3),
                "min": round(min(values), 3),
                "max": round(max(values), 3),
            }
    summary["delivered_all"] = all(bool(run.get("delivered_all")) for run in runs)
    return summary


def compare_metrics(go: dict[str, object], rust: dict[str, object]) -> dict[str, object]:
    comparison: dict[str, object] = {}
    for key, lower_is_better in [
        ("achieved_lines_per_s", False),
        ("end_to_end_lines_per_s", False),
        ("cpu_us_per_line", True),
        ("peak_rss_mb", True),
        ("clickhouse_write_p95_ms", True),
    ]:
        go_metrics = go.get(key)
        rust_metrics = rust.get(key)
        if not isinstance(go_metrics, dict) or not isinstance(rust_metrics, dict):
            continue
        go_value = float(go_metrics["median"])
        rust_value = float(rust_metrics["median"])
        delta = rust_value - go_value
        percent = (delta / go_value * 100.0) if go_value != 0 else None
        comparison[key] = {
            "rust_minus_go": round(delta, 3),
            "rust_vs_go_percent": round(percent, 1) if percent is not None else None,
            "lower_is_better": lower_is_better,
        }
    return comparison


def load_json_if_exists(path: pathlib.Path) -> dict[str, object] | None:
    try:
        return json.loads(path.read_text())
    except FileNotFoundError:
        return None


DEFAULT_REGRESSION = {
    "throughput_drop_pct": 30.0,
    "cpu_us_per_line_increase_pct": 40.0,
    "peak_rss_increase_pct": 60.0,
    "clickhouse_write_p95_increase_pct": 100.0,
}


def regression_check(
    current_scenarios: list[dict[str, object]],
    baseline: dict[str, object] | None,
    tolerances: dict[str, float],
) -> list[dict[str, object]]:
    if not baseline:
        return []
    baseline_map = {
        scenario["name"]: scenario for scenario in baseline.get("scenarios", [])
    }
    regressions: list[dict[str, object]] = []
    for scenario in current_scenarios:
        previous = baseline_map.get(scenario["name"])
        if not previous:
            continue
        try:
            previous_rust = previous["results"]["rust"]["summary"]
            current_rust = scenario["results"]["rust"]["summary"]
        except KeyError:
            continue
        checks = [
            (
                "end_to_end_lines_per_s",
                float(tolerances.get("throughput_drop_pct", 30.0)),
                "drop",
            ),
            (
                "cpu_us_per_line",
                float(tolerances.get("cpu_us_per_line_increase_pct", 40.0)),
                "rise",
            ),
            (
                "peak_rss_mb",
                float(tolerances.get("peak_rss_increase_pct", 60.0)),
                "rise",
            ),
            (
                "clickhouse_write_p95_ms",
                float(tolerances.get("clickhouse_write_p95_increase_pct", 100.0)),
                "rise",
            ),
        ]
        for metric, tolerance_pct, direction in checks:
            if metric not in previous_rust or metric not in current_rust:
                continue
            old = float(previous_rust[metric]["median"])
            new = float(current_rust[metric]["median"])
            if old == 0:
                continue
            change_pct = (new - old) / old * 100.0
            failed = (
                change_pct < -tolerance_pct
                if direction == "drop"
                else change_pct > tolerance_pct
            )
            if failed:
                regressions.append(
                    {
                        "scenario": scenario["name"],
                        "metric": metric,
                        "baseline": old,
                        "current": new,
                        "change_percent": round(change_pct, 1),
                        "tolerance_percent": tolerance_pct,
                        "direction": direction,
                    }
                )
    return regressions


def evaluate_gate(
    current_scenarios: list[dict[str, object]],
    baseline: dict[str, object] | None,
    tolerances: dict[str, float],
    *,
    gate_enabled: bool,
) -> tuple[list[dict[str, object]], bool]:
    """Return detected regressions and whether the gate (with --gate) fails."""
    regressions = regression_check(current_scenarios, baseline, tolerances)
    return regressions, bool(gate_enabled and regressions)


def fmt(value: object) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, int):
        return f"{value:,}"
    if isinstance(value, float):
        return f"{value:,.3f}".rstrip("0").rstrip(".")
    return str(value)


def median_range(metrics: dict[str, object] | None) -> str:
    if not metrics:
        return "n/a"
    median = metrics["median"]
    low = metrics["min"]
    high = metrics["max"]
    return f"{fmt(median)} ({fmt(low)}–{fmt(high)})"


def render_markdown(report: dict[str, object]) -> str:
    env = report["environment"]
    config = report["config"]
    lines: list[str] = []
    lines.append("# Go vs Rust go-carbon ingest benchmark")
    lines.append("")
    lines.append(
        f"Generated {env['generated_at']} from commit `{env.get('commit')}` "
        f"(dirty={env.get('dirty')})."
    )
    lines.append("")
    lines.append(
        f"Machine: {env['cpu_model']}, {env['cpu_count']} CPUs, kernel {env['kernel']}, "
        f"Python {env['python']}. ClickHouse {env.get('clickhouse_version')} at "
        f"`{env['clickhouse_url']}` (settings: "
        f"`{json.dumps(env.get('clickhouse_settings', {}), sort_keys=True)}`)."
    )
    lines.append("")
    lines.append(
        "Both binaries received identical deterministic TCP plaintext payloads, the same "
        "CPU affinity budget, and alternating run order; the load generator ran on "
        "disjoint CPUs. Values are median (min–max) over repeats."
    )
    lines.append("")
    lines.append(
        "**Sink boundary:** the pinned go-carbon v0.19.1 oracle writes Whisper; "
        "go-carbon-rs writes ClickHouse. CPU and peak RSS are process metrics for the "
        "ingest binary. ClickHouse write latency is therefore reported for go-carbon-rs "
        "only; it is not a Go-vs-Rust latency comparison. ClickHouse write latency is "
        "server-side `system.query_log` INSERT `query_duration_ms` when available, "
        "otherwise a Prometheus client-histogram estimate."
    )
    lines.append("")
    lines.append("## Environment")
    lines.append("")
    lines.append("```text")
    lines.append(f"environment:    {env.get('environment_class', 'unclassified')}")
    if env.get("runner"):
        lines.append(
            "runner:         "
            + ", ".join(f"{key}={value}" for key, value in sorted(env["runner"].items()))
        )
    lines.append(f"server CPUs:    {config['server_cpus']}")
    lines.append(f"repeats:        {config['runs']}")
    lines.append(f"scenarios:      {', '.join(config['scenarios'])}")
    lines.append("loadavg start:  " + str(env.get("loadavg_start")))
    lines.append("loadavg end:    " + str(env.get("loadavg_end")))
    lines.append(
        f"go:             {env['binaries']['go']['version']} sha256={env['binaries']['go']['sha256'][:16]}…"
    )
    lines.append(
        f"rust:           {env['binaries']['rust']['version']} sha256={env['binaries']['rust']['sha256'][:16]}…"
    )
    lines.append(
        f"payload:        {env['payload']['series']} series × {env['payload']['slots_per_series']} "
        f"1s slots ({env['payload']['max_unique_pairs']:,} unique pairs), schema {env['payload']['schema']}"
    )
    lines.append("```")
    lines.append("")
    for scenario in report["scenarios"]:
        name = scenario["name"]
        params = scenario["params"]
        lines.append(f"## {name}")
        lines.append("")
        lines.append(scenario["description"])
        lines.append("")
        lines.append(f"Config: `{scenario['config_summary']}`")
        lines.append("")
        go_runs = scenario["results"]["go"]
        rust_runs = scenario["results"]["rust"]
        lines.append(
            f"Delivery complete for every run: Go={fmt(go_runs['summary']['delivered_all'])}, "
            f"Rust={fmt(rust_runs['summary']['delivered_all'])}."
        )
        lines.append("")
        lines.append("| Metric | Go (oracle, Whisper) | Rust (subject, ClickHouse) | Rust vs Go |")
        lines.append("| --- | --- | --- | --- |")
        rows = [
            ("Sent lines", "sent", False),
            ("Stored lines", "stored", False),
            ("Unique stored", "unique_stored", False),
            ("Missing", "missing", True),
            ("Achieved send lines/s", "achieved_lines_per_s", False),
            ("End-to-end stored lines/s", "end_to_end_lines_per_s", False),
            ("Send window s", "send_window_s", None),
            ("Drain s", "drain_seconds", None),
            ("CPU seconds", "cpu_seconds", None),
            ("CPU µs/line", "cpu_us_per_line", True),
            ("CPU % of budget", "cpu_percent_of_budget", None),
            ("Peak RSS MB", "peak_rss_mb", True),
            ("ClickHouse write p50 ms", "clickhouse_write_p50_ms", None),
            ("ClickHouse write p95 ms", "clickhouse_write_p95_ms", None),
            ("ClickHouse write p99 ms", "clickhouse_write_p99_ms", None),
            ("ClickHouse write mean ms", "clickhouse_write_mean_ms", None),
            ("ClickHouse batches", "clickhouse_write_batches", None),
        ]
        comparison = scenario.get("comparison", {})
        for label, key, lower_better in rows:
            go_summary = go_runs["summary"].get(key)
            rust_summary = rust_runs["summary"].get(key)
            go_text = median_range(go_summary)
            rust_text = median_range(rust_summary)
            if key in comparison:
                pct = comparison[key]["rust_vs_go_percent"]
                if pct is None:
                    versus = "n/a"
                else:
                    direction = "lower" if pct < 0 else "higher"
                    versus = f"{abs(pct):.1f}% {direction}" if pct != 0 else "same"
                    if lower_better is not None and pct != 0:
                        better = (pct < 0) == lower_better
                        versus += " (better)" if better else " (worse)"
            elif key in go_runs["summary"] and key in rust_runs["summary"]:
                versus = "same" if go_summary["median"] == rust_summary["median"] else "differs"
            else:
                versus = "n/a"
            lines.append(f"| {label} | {go_text} | {rust_text} | {versus} |")
        lines.append("")
        source = rust_runs["runs"][0].get("clickhouse_write_source")
        if source:
            lines.append(f"ClickHouse latency source: `{source}`.")
            lines.append("")
    gate = report.get("gate")
    if gate:
        lines.append("## Regression gate")
        lines.append("")
        if gate.get("baseline"):
            selection = gate.get("baseline_source")
            environment = gate.get("environment_class")
            detail = f", source {selection}" if selection else ""
            if environment:
                detail += f", environment {environment}"
            lines.append(
                f"Baseline: `{gate['baseline']}`{detail} "
                f"(tolerances: {json.dumps(gate['tolerances'])})"
            )
            lines.append("")
        if gate.get("regressions"):
            lines.append("Regressions detected:")
            lines.append("")
            for item in gate["regressions"]:
                lines.append(
                    f"- `{item['scenario']}` `{item['metric']}`: {item['baseline']} → "
                    f"{item['current']} ({item['change_percent']:+.1f}%)"
                )
        else:
            lines.append("No regression beyond configured tolerances.")
        lines.append("")
    lines.append("## Methodology and limitations")
    lines.append("")
    lines.append(
        "- Payload is deterministic: `bench.series.NNNNN <value> <aligned-timestamp>`; every "
        "line has a unique (series, timestamp) pair inside the `1s:4h` retention window, "
        "so both Whisper point counts and ClickHouse unique rows verify full delivery."
    )
    lines.append(
        "- The oracle runs `go-carbon v0.19.1` at commit "
        "`9a857e8fb988b2ca75d15669d789f617ab014328` with Whisper workers = server CPU count "
        "and `max-cpu` = server CPU count. The subject uses ClickHouse batch-size 5000 and "
        "flush-interval 100ms. Both use `[cache] max-size = 6000000`, `[tcp]` only, "
        "`[udp]`/`[pickle]` disabled."
    )
    lines.append(
        "- ClickHouse writes are measured against the pinned ClickHouse 26.3.78.119 "
        "defaults (`async_insert=1`, `wait_for_async_insert=1`, "
        "`async_insert_busy_timeout_min_ms=50`), so each batch INSERT latency includes "
        "that async flush wait. Oracle drain completion is detected by polling "
        "`whisperdump -summary`; reported drain time includes poll granularity (up to "
        "one dump pass, under a second)."
    )
    lines.append(
        "- Shared-host load average is recorded because the benchmark host is shared; "
        "absolute numbers are evidence for this pinned environment, not a production SLA. "
        "See `bench/README.md` for the full methodology and CI/budget policy."
    )
    lines.append("")
    return "\n".join(lines)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oracle-bin", type=pathlib.Path, default=DEFAULT_ORACLE)
    parser.add_argument("--whisperdump-bin", type=pathlib.Path, default=DEFAULT_WHISPERDUMP)
    parser.add_argument("--subject-bin", type=pathlib.Path, default=DEFAULT_SUBJECT)
    parser.add_argument(
        "--clickhouse-url",
        default=os.environ.get("CLICKHOUSE_URL", "http://127.0.0.1:8123"),
    )
    parser.add_argument(
        "--scenarios",
        default="steady,throughput",
        help="comma-separated scenarios (default: steady,throughput)",
    )
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument(
        "--server-cpus",
        default="0,1",
        help="CPU list pinned for both servers; loadgen uses up to 4 other CPUs (default: 0,1)",
    )
    parser.add_argument(
        "--work-dir", type=pathlib.Path, default=ROOT / "target/bench-work"
    )
    parser.add_argument("--drain-timeout", type=float, default=180.0)
    parser.add_argument("--report", type=pathlib.Path, default=DEFAULT_REPORT)
    parser.add_argument("--markdown", type=pathlib.Path, default=DEFAULT_MARKDOWN)
    parser.add_argument(
        "--baseline",
        default="auto",
        help=(
            "'auto' selects the baseline for this environment from bench/baselines.json, "
            "'none' records without a baseline, or pass an explicit path "
            f"(default: auto; local fallback: {DEFAULT_BASELINE})"
        ),
    )
    parser.add_argument("--budgets", type=pathlib.Path, default=DEFAULT_BUDGETS)
    parser.add_argument(
        "--gate",
        action="store_true",
        help="exit non-zero when a regression vs the selected baseline exceeds tolerances",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    for label, path in [
        ("oracle", args.oracle_bin),
        ("whisperdump", args.whisperdump_bin),
        ("subject", args.subject_bin),
    ]:
        if not path.exists():
            print(f"missing {label} binary: {path}", file=sys.stderr)
            return 2
    selected = [name.strip() for name in args.scenarios.split(",") if name.strip()]
    unknown = [name for name in selected if name not in SCENARIOS]
    if unknown:
        print(f"unknown scenario(s): {unknown}", file=sys.stderr)
        return 2
    if args.runs < 1:
        print("--runs must be >= 1", file=sys.stderr)
        return 2
    server_cpus = parse_cpu_list(args.server_cpus)
    server_cpus, _, _ = set_server_affinity(server_cpus)
    args.work_dir.mkdir(parents=True, exist_ok=True)
    budgets_doc = load_json_if_exists(args.budgets) or {}
    tolerances = {**DEFAULT_REGRESSION, **budgets_doc.get("regression", {})}
    env_class = environment_class()
    try:
        baseline_path, baseline_source = select_baseline(args.baseline, env_class)
    except BaselineSelectionError as exc:
        print(f"baseline selection failed: {exc}", file=sys.stderr)
        return 2
    if args.gate and baseline_path is None:
        print("--gate requires a baseline; --baseline none disables comparison only", file=sys.stderr)
        return 2
    if baseline_path is None:
        baseline = None
    else:
        baseline = load_json_if_exists(baseline_path)
        if baseline is None:
            print(f"missing baseline: {baseline_path}", file=sys.stderr)
            return 2
    if baseline is not None and baseline_source.startswith("environment:"):
        try:
            validate_baseline_environment(
                baseline, env_class, allow_legacy_local=env_class == "local"
            )
        except BaselineSelectionError as exc:
            print(f"baseline environment mismatch: {exc}", file=sys.stderr)
            return 2
    if baseline_path is not None:
        print(
            f"baseline: {baseline_path} ({baseline_source}) for environment {env_class}",
            file=sys.stderr,
        )

    def display_path(path: pathlib.Path) -> str:
        try:
            return str(path.relative_to(ROOT))
        except ValueError:
            return str(path)

    env = environment_metadata(
        oracle=args.oracle_bin,
        whisperdump=args.whisperdump_bin,
        subject=args.subject_bin,
        clickhouse_url=args.clickhouse_url,
        server_cpus=server_cpus,
    )
    print(
        f"benchmark start: scenarios={selected} runs={args.runs} server_cpus={server_cpus} "
        f"clickhouse={args.clickhouse_url}",
        file=sys.stderr,
    )
    report_scenarios: list[dict[str, object]] = []
    for scenario_name in selected:
        scenario = dict(SCENARIOS[scenario_name])
        scenario["name"] = scenario_name
        results: dict[str, list[dict[str, object]]] = {"go": [], "rust": []}
        for run_index in range(args.runs):
            anchor = make_anchor()
            order = ["go", "rust"] if run_index % 2 == 0 else ["rust", "go"]
            for binary_name in order:
                print(
                    f"  {scenario_name} run {run_index + 1}/{args.runs} {binary_name} "
                    f"anchor={anchor}",
                    file=sys.stderr,
                    flush=True,
                )
                try:
                    if binary_name == "go":
                        result = run_oracle(
                            binary=args.oracle_bin,
                            whisperdump=args.whisperdump_bin,
                            scenario=scenario,
                            anchor=anchor,
                            work_root=args.work_dir,
                            server_cpus=server_cpus,
                            clickhouse_url=args.clickhouse_url,
                            drain_timeout=args.drain_timeout,
                        )
                    else:
                        result = run_subject(
                            binary=args.subject_bin,
                            scenario=scenario,
                            anchor=anchor,
                            work_root=args.work_dir,
                            server_cpus=server_cpus,
                            clickhouse_url=args.clickhouse_url,
                            drain_timeout=args.drain_timeout,
                        )
                except Exception as exc:  # noqa: BLE001
                    print(f"scenario {scenario_name} {binary_name} failed: {exc}", file=sys.stderr)
                    return 1
                result["run"] = run_index + 1
                results[binary_name].append(result)
                print(f"    {json.dumps(result, sort_keys=True)}", file=sys.stderr, flush=True)
        summary = {
            "go": {"runs": results["go"], "summary": summarize_runs(results["go"])},
            "rust": {"runs": results["rust"], "summary": summarize_runs(results["rust"])},
        }
        params = {
            "rate": scenario["rate"],
            "duration": scenario.get("duration"),
            "lines": scenario.get("lines"),
            "senders": scenario["senders"],
        }
        if scenario["rate"] is not None:
            config_summary = (
                f"rate={scenario['rate']}/s, duration={scenario['duration']}s, "
                f"senders={scenario['senders']}, transport=tcp, schema=1s:4h"
            )
        else:
            config_summary = (
                f"closed-loop, lines={scenario['lines']:,}, senders={scenario['senders']}, "
                "transport=tcp, schema=1s:4h"
            )
        report_scenarios.append(
            {
                "name": scenario_name,
                "description": scenario["description"],
                "params": params,
                "config_summary": config_summary,
                "results": summary,
                "comparison": compare_metrics(summary["go"]["summary"], summary["rust"]["summary"]),
            }
        )

    regressions, gate_failed = evaluate_gate(
        report_scenarios, baseline, tolerances, gate_enabled=bool(args.gate)
    )
    env["loadavg_end"] = list(os.getloadavg())
    report = {
        "schema": 1,
        "environment": env,
        "config": {
            "server_cpus": server_cpus,
            "runs": args.runs,
            "scenarios": selected,
            "clickhouse_url": args.clickhouse_url,
            "server_cpu_count": len(server_cpus) if server_cpus else (os.cpu_count() or 1),
        },
        "binaries": env["binaries"],
        "scenarios": report_scenarios,
        "gate": {
            "enabled": bool(args.gate),
            "baseline": display_path(baseline_path) if baseline_path is not None else None,
            "baseline_source": baseline_source,
            "environment_class": env_class,
            "tolerances": tolerances,
            "regressions": regressions,
        },
    }
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2) + "\n")
    args.markdown.parent.mkdir(parents=True, exist_ok=True)
    args.markdown.write_text(render_markdown(report))
    print(f"wrote {args.report} and {args.markdown}", file=sys.stderr)
    if regressions:
        print(f"regressions vs baseline: {json.dumps(regressions, indent=2)}", file=sys.stderr)
    if gate_failed:
        return 1
    if any(
        not scenario["results"][binary]["summary"]["delivered_all"]
        for scenario in report_scenarios
        for binary in ("go", "rust")
    ):
        print("FAILED: not every line was delivered", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
