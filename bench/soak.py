#!/usr/bin/env python3
"""go-carbon-rs soak: sustained load, retention probes, graceful restart.

Phases:
  1. sustained   fixed-rate unique TCP load into ClickHouse with RSS/CPU/queue/
                 write-error sampling
  2. retention   one in-retention probe (must be stored) and one 4h10m-old probe
                 (must be rejected by the 1s:4h schema and absent from ClickHouse)
  3. restart     SIGTERM drain, verify stored rows persist, restart on the same
                 database/config, resume load with new unique pairs
  4. post checks retention probe still rejects stale points and preserves data

Writes bench/results/soak-latest.json and .md and exits non-zero if any
assertion fails. See bench/README.md for methodology.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import pathlib
import platform
import secrets
import shutil
import sys
import threading
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import loadtest as L  # noqa: E402

DEFAULT_SUBJECT = L.ROOT / "target/release/go-carbon-rs"
DEFAULT_REPORT = L.ROOT / "bench/results/soak-latest.json"
DEFAULT_MARKDOWN = L.ROOT / "bench/results/soak-latest.md"
DEFAULT_BUDGETS = L.ROOT / "bench/budgets.json"

DEFAULT_SOAK_BUDGETS = {
    "max_peak_rss_mb": 256.0,
    "max_rss_growth_mb": 64.0,
}


def make_environment(subject: pathlib.Path, clickhouse_url: str, server_cpus: list[int]) -> dict[str, object]:
    return {
        "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "kernel": platform.release(),
        "machine": platform.machine(),
        "cpu_model": L.cpu_model(),
        "cpu_count": os.cpu_count(),
        "server_cpus": server_cpus,
        "loadavg_start": list(os.getloadavg()),
        "python": platform.python_version(),
        **L.git_info(),
        "clickhouse_url": clickhouse_url,
        "clickhouse_version": L.clickhouse_version(clickhouse_url),
        "clickhouse_settings": L.clickhouse_settings(clickhouse_url),
        "binaries": {
            "rust": {
                "path": str(subject),
                "version": L.binary_version(subject, ["-version"]),
                "sha256": L.sha256_file(subject),
            }
        },
        "schema": L.SCHEMA_TEXT.strip(),
        "payload": {
            "series": L.SERIES_COUNT,
            "slots_per_series": L.SLOTS_PER_SERIES,
            "max_unique_pairs": L.MAX_UNIQUE_PAIRS,
        },
    }


def reason_total(snapshot: dict[str, object], reason: str) -> float:
    reasons = snapshot["rejected_by_reason"]
    assert isinstance(reasons, dict)
    return float(reasons.get(reason, 0.0))


def wait_probe_outcome(
    *,
    metrics_url: str,
    clickhouse_url: str,
    database: str,
    retained_name: str,
    stale_name: str,
    pre_probe: dict[str, object],
    timeout: float,
    process,
    log_path: pathlib.Path,
) -> dict[str, object]:
    deadline = time.monotonic() + timeout
    last: dict[str, object] = {}
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(
                f"subject exited {process.returncode} during retention probe\n{L.log_tail(log_path)}"
            )
        snap = L.subject_snapshot(metrics_url)
        retention_delta = reason_total(snap, "retention") - reason_total(
            pre_probe, "retention"
        )
        other_reasons: dict[str, float] = {}
        pre_reasons = pre_probe["rejected_by_reason"]
        now_reasons = snap["rejected_by_reason"]
        assert isinstance(pre_reasons, dict) and isinstance(now_reasons, dict)
        for reason in set(pre_reasons) | set(now_reasons):
            if reason == "retention":
                continue
            delta = float(now_reasons.get(reason, 0.0)) - float(pre_reasons.get(reason, 0.0))
            if delta > 0:
                other_reasons[reason] = delta
        retained_count = int(
            L.ch_query(
                clickhouse_url,
                f"SELECT count() FROM {database}.metrics WHERE metric = '{retained_name}'",
            )
        )
        stale_count = int(
            L.ch_query(
                clickhouse_url,
                f"SELECT count() FROM {database}.metrics WHERE metric = '{stale_name}'",
            )
        )
        last = {
            "retention_rejected_delta": retention_delta,
            "other_rejected": other_reasons,
            "retained_rows": retained_count,
            "stale_rows": stale_count,
        }
        if retention_delta >= 1 and retained_count >= 1 and stale_count == 0 and not other_reasons:
            return last
        time.sleep(0.2)
    raise RuntimeError(f"retention probe did not settle: {last}\n{L.log_tail(log_path)}")


def sample(metrics_url: str, pid: int, phase: str, elapsed: float, rows_before: float) -> dict[str, object]:
    cpu, peak_rss, rss = L.proc_metrics(pid)
    snap = L.subject_snapshot(metrics_url)
    return {
        "phase": phase,
        "elapsed_s": round(elapsed, 1),
        "cpu_seconds": round(cpu, 3),
        "peak_rss_mb": round(peak_rss, 1),
        "rss_mb": round(rss, 1),
        "queue_depth": float(snap["queue_depth"]),
        "rows_written_delta": int(round(float(snap["rows_written"]) - rows_before)),
        "write_errors": float(snap["write_errors"]),
        "rejected_retention": reason_total(snap, "retention"),
        "rejected_other": float(snap["rejected"]) - reason_total(snap, "retention"),
    }


def append_metrics_rows(markdown: list[str], report: dict[str, object]) -> None:
    env = report["environment"]
    config = report["config"]
    summary = report["summary"]
    markdown.append("# go-carbon-rs soak")
    markdown.append("")
    markdown.append(
        f"Generated {env['generated_at']} from commit `{env.get('commit')}` "
        f"(dirty={env.get('dirty')})."
    )
    markdown.append("")
    markdown.append(
        f"Machine: {env['cpu_model']}, {env['cpu_count']} CPUs, kernel {env['kernel']}, "
        f"Python {env['python']}. Subject {env['binaries']['rust']['version']} "
        f"sha256={env['binaries']['rust']['sha256'][:16]}… on server CPUs {config['server_cpus']}."
    )
    markdown.append("")
    markdown.append(
        f"ClickHouse {env.get('clickhouse_version')} at `{env['clickhouse_url']}` "
        f"(settings: `{json.dumps(env.get('clickhouse_settings', {}), sort_keys=True)}`)."
    )
    markdown.append("")
    markdown.append(
        f"Config: `rate={config['rate']}/s`, sustained `{config['duration']}s`, "
        f"post-restart `{config['restart_duration']}s`, `senders={config['senders']}`, "
        f"schema `{config['schema']}`, batch-size {config['batch_size']}, "
        f"flush-interval {config['flush_interval']}."
    )
    markdown.append("")
    markdown.append(f"**Result: {'PASS' if report['passed'] else 'FAIL'}**")
    markdown.append("")
    markdown.append("## Summary")
    markdown.append("")
    markdown.append("| Metric | Value |")
    markdown.append("| --- | --- |")
    rows = [
        ("Sustained lines sent/stored", f"{summary['sustained_sent']:,} / {summary['sustained_stored']:,}"),
        ("Post-restart lines sent/stored", f"{summary['post_restart_sent']:,} / {summary['post_restart_stored']:,}"),
        ("Total ClickHouse rows (unique)", f"{summary['total_rows']:,} ({summary['total_unique_rows']:,} unique)"),
        ("Sustained wall s", summary["sustained_wall_seconds"]),
        ("Sustained end-to-end lines/s", summary["sustained_end_to_end_lines_per_s"]),
        ("CPU µs/line (both phases)", summary["cpu_us_per_line"]),
        ("Peak RSS MB", summary["peak_rss_mb"]),
        ("RSS growth MB (max - first sample)", summary["rss_growth_mb"]),
        ("ClickHouse write p50 ms", summary["clickhouse_write_p50_ms"]),
        ("ClickHouse write p95 ms", summary["clickhouse_write_p95_ms"]),
        ("ClickHouse write p99 ms", summary["clickhouse_write_p99_ms"]),
        ("ClickHouse write mean ms", summary["clickhouse_write_mean_ms"]),
        ("Write errors", summary["write_errors"]),
    ]
    for label, value in rows:
        markdown.append(f"| {label} | {value} |")
    markdown.append("")
    markdown.append("## Assertions")
    markdown.append("")
    markdown.append("| Assertion | Result | Detail |")
    markdown.append("| --- | --- | --- |")
    for item in report["assertions"]:
        markdown.append(
            f"| `{item['name']}` | {'PASS' if item['passed'] else 'FAIL'} | {item['detail']} |"
        )
    markdown.append("")
    markdown.append("## Samples")
    markdown.append("")
    markdown.append("| Phase | t s | RSS MB | Peak RSS MB | Queue | Rows written | Write errors |")
    markdown.append("| --- | --- | --- | --- | --- | --- | --- |")
    for item in report["samples"]:
        markdown.append(
            f"| {item['phase']} | {item['elapsed_s']} | {item['rss_mb']} | "
            f"{item['peak_rss_mb']} | {item['queue_depth']:.0f} | "
            f"{item['rows_written_delta']:,} | {item['write_errors']:.0f} |"
        )
    markdown.append("")
    markdown.append("## Phases")
    markdown.append("")
    markdown.append("```json")
    markdown.append(json.dumps(report["phases"], indent=2, sort_keys=True))
    markdown.append("```")
    markdown.append("")
    markdown.append("## Methodology")
    markdown.append("")
    markdown.append(
        "- Sustained load offers a fixed rate of deterministic `bench.series.NNNNN` "
        "points with unique (series, timestamp) pairs inside the `1s:4h` retention "
        "window over TCP; the load generator runs on disjoint CPUs."
    )
    markdown.append(
        "- Retention probes send one aligned point 60s old (in retention) and one "
        "4h10m old (outside the `1s:4h` schema). The stale point must increment the "
        "`retention` rejection counter and never appear in ClickHouse."
    )
    markdown.append(
        "- Restart sends SIGTERM, waits for the process to exit after its final flush, "
        "checks the ClickHouse row count is unchanged, then restarts on the same "
        "database and resumes with fresh unique pairs."
    )
    markdown.append(
        "- ClickHouse latency is `system.query_log` INSERT `query_duration_ms` when "
        "available, otherwise a Prometheus client-histogram estimate. The pinned "
        "ClickHouse image's default `async_insert=1` adds its async flush wait "
        "(`async_insert_busy_timeout_min_ms`, 50ms) to each batch."
    )
    markdown.append("")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--subject-bin", type=pathlib.Path, default=DEFAULT_SUBJECT)
    parser.add_argument(
        "--clickhouse-url",
        default=os.environ.get("CLICKHOUSE_URL", "http://127.0.0.1:8123"),
    )
    parser.add_argument("--duration", type=float, default=180.0)
    parser.add_argument("--restart-duration", type=float, default=10.0)
    parser.add_argument("--rate", type=int, default=10_000)
    parser.add_argument("--senders", type=int, default=4)
    parser.add_argument("--sample-interval", type=float, default=5.0)
    parser.add_argument("--server-cpus", default="0,1")
    parser.add_argument("--work-dir", type=pathlib.Path, default=L.ROOT / "target/bench-work")
    parser.add_argument("--drain-timeout", type=float, default=120.0)
    parser.add_argument("--report", type=pathlib.Path, default=DEFAULT_REPORT)
    parser.add_argument("--markdown", type=pathlib.Path, default=DEFAULT_MARKDOWN)
    parser.add_argument("--budgets", type=pathlib.Path, default=DEFAULT_BUDGETS)
    parser.add_argument("--batch-size", type=int, default=5000)
    parser.add_argument("--flush-interval", default="100ms")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if not args.subject_bin.exists():
        print(f"missing subject binary: {args.subject_bin}", file=sys.stderr)
        return 2
    server_cpus = L.parse_cpu_list(args.server_cpus)
    server_cpus, _, _ = L.set_server_affinity(server_cpus)
    args.work_dir.mkdir(parents=True, exist_ok=True)
    budgets = json.loads(args.budgets.read_text()) if args.budgets.exists() else {}
    soak_budgets = {**DEFAULT_SOAK_BUDGETS, **budgets.get("soak", {})}

    sustained_lines = int(round(args.rate * args.duration))
    post_lines = int(round(args.rate * args.restart_duration))
    if sustained_lines + post_lines + 1000 > L.MAX_UNIQUE_PAIRS:
        print(
            f"soak needs {sustained_lines + post_lines + 1000} unique pairs, "
            f"payload capacity is {L.MAX_UNIQUE_PAIRS}; reduce rate/duration "
            "or raise SERIES_COUNT/SLOTS_PER_SERIES in bench/loadtest.py",
            file=sys.stderr,
        )
        return 2

    token = secrets.token_hex(4)
    database = f"bench_soak_{token}"
    work = args.work_dir / f"soak-{token}"
    whisper_dir = work / "whisper"
    tags_dir = work / "tags"
    whisper_dir.mkdir(parents=True, exist_ok=True)
    tags_dir.mkdir(parents=True, exist_ok=True)
    schema_path = work / "storage-schemas.conf"
    schema_path.write_text(L.SCHEMA_TEXT)
    anchor = L.make_anchor()
    payload = L.Payload(anchor)

    def write_config(path: pathlib.Path) -> tuple[int, str]:
        tcp_port, pickle_port, prom_port = L.reserve_ports(3)
        path.write_text(
            L.subject_config(
                whisper_dir=whisper_dir,
                schema_path=schema_path,
                tags_dir=tags_dir,
                port=tcp_port,
                pickle_port=pickle_port,
                prom_port=prom_port,
                clickhouse_url=args.clickhouse_url,
                database=database,
                batch_size=args.batch_size,
                flush_interval=args.flush_interval,
            )
        )
        return tcp_port, f"http://127.0.0.1:{prom_port}"

    L.ch_query(args.clickhouse_url, f"DROP DATABASE IF EXISTS {database} SYNC")
    config1 = work / "go-carbon.conf"
    log1 = work / "subject-pre.log"
    tcp_port, prom_base = write_config(config1)
    metrics_url = f"{prom_base}/metrics"
    ready_url = f"{prom_base}/readyz"
    process = L.start_process(args.subject_bin, config1, log1, server_cpus)

    assertions: list[dict[str, object]] = []
    samples: list[dict[str, object]] = []
    phases: dict[str, object] = {}
    environment = make_environment(args.subject_bin, args.clickhouse_url, server_cpus)
    report: dict[str, object] = {
        "schema": 1,
        "environment": environment,
        "config": {
            "duration": args.duration,
            "restart_duration": args.restart_duration,
            "rate": args.rate,
            "senders": args.senders,
            "server_cpus": server_cpus,
            "schema": "1s:4h",
            "batch_size": args.batch_size,
            "flush_interval": args.flush_interval,
            "clickhouse_url": args.clickhouse_url,
        },
        "sustained_sent": sustained_lines,
        "post_restart_lines": post_lines,
    }

    def check(name: str, passed: bool, detail: str) -> None:
        assertions.append({"name": name, "passed": bool(passed), "detail": detail})

    try:
        L.wait_for(
            lambda: L.http_get(ready_url, timeout=2).strip().lower() not in ("", "false"),
            30,
            0.2,
            "subject /readyz",
            process,
            log1,
        )
        L.wait_for(
            lambda: "brownfield_ingest_points_accepted_total"
            in L.http_get(metrics_url, timeout=2),
            15,
            0.2,
            "subject metrics",
            process,
            log1,
        )
        before_sustained = L.subject_snapshot(metrics_url)
        cpu_before, peak_before, rss_before = L.proc_metrics(process.pid)
        rows_before_sustained = float(before_sustained["rows_written"])
        send_result: dict[str, object] = {}
        send_error: list[BaseException] = []

        def run_sustained() -> None:
            try:
                send_result.update(
                    L._send_fixed_rate(
                        tcp_port,
                        payload,
                        args.rate,
                        args.duration,
                        args.senders,
                    )
                )
            except BaseException as exc:  # noqa: BLE001 - surfaced below
                send_error.append(exc)

        phase_start = time.monotonic()
        sender_thread = threading.Thread(target=run_sustained, daemon=True)
        sender_thread.start()
        next_sample = phase_start
        while sender_thread.is_alive():
            now = time.monotonic()
            if now >= next_sample:
                samples.append(
                    sample(
                        metrics_url,
                        process.pid,
                        "sustained",
                        now - phase_start,
                        rows_before_sustained,
                    )
                )
                next_sample += args.sample_interval
            time.sleep(0.2)
        sender_thread.join(timeout=args.duration + 120)
        if send_error:
            raise RuntimeError(f"sustained sender failed: {send_error[0]!r}")
        sent_sustained = int(send_result.get("sent", 0))
        if sent_sustained != sustained_lines:
            raise RuntimeError(f"sustained sent {sent_sustained}, expected {sustained_lines}")
        after_sustained = L.wait_subject_drained(
            metrics_url,
            before_sustained,
            sent_sustained,
            args.drain_timeout,
            process,
            log1,
        )
        sustained_done = time.monotonic()
        cpu_after_sustained, peak_sustained, rss_after_sustained = L.proc_metrics(process.pid)
        samples.append(
            sample(
                metrics_url,
                process.pid,
                "sustained",
                sustained_done - phase_start,
                rows_before_sustained,
            )
        )
        sustained_wall = sustained_done - phase_start
        accepted_sustained = int(
            round(float(after_sustained["accepted"]) - float(before_sustained["accepted"]))
        )
        written_sustained = int(
            round(float(after_sustained["rows_written"]) - float(before_sustained["rows_written"]))
        )
        rejected_sustained = int(
            round(float(after_sustained["rejected"]) - float(before_sustained["rejected"]))
        )
        errors_sustained = int(
            round(float(after_sustained["write_errors"]) - float(before_sustained["write_errors"]))
        )
        check(
            "sustained_all_delivered",
            accepted_sustained == sent_sustained
            and written_sustained == sent_sustained
            and rejected_sustained == 0
            and errors_sustained == 0,
            f"accepted={accepted_sustained} written={written_sustained} "
            f"rejected={rejected_sustained} errors={errors_sustained} sent={sent_sustained}",
        )
        batches_sustained = int(
            round(
                float(after_sustained["batches_written"])
                - float(before_sustained["batches_written"])
            )
        )
        time.sleep(1.2)  # allow ClickHouse to flush query_log rows
        sustained_latency = L.query_insert_latency(
            args.clickhouse_url, database, max(1, batches_sustained)
        )
        phases["sustained"] = {
            "sent": sent_sustained,
            "accepted": accepted_sustained,
            "rows_written": written_sustained,
            "wall_seconds": round(sustained_wall, 3),
            "end_to_end_lines_per_s": round(sent_sustained / sustained_wall, 1),
            "cpu_seconds": round(cpu_after_sustained - cpu_before, 3),
            "cpu_us_per_line": round(
                (cpu_after_sustained - cpu_before) * 1e6 / sent_sustained, 2
            ),
            "peak_rss_mb": round(peak_sustained, 1),
            "rss_end_mb": round(rss_after_sustained, 1),
            "batches_written": batches_sustained,
            "clickhouse_write_latency": sustained_latency,
        }

        # Retention probe before restart.
        pre_probe_snapshot = L.subject_snapshot(metrics_url)
        within_anchor = L.make_anchor()
        retained_pre = "bench.soak.retained.pre_restart"
        stale_pre = "bench.soak.stale.pre_restart"
        probe_lines = [
            f"{retained_pre} 1.5 {within_anchor - 60}\n",
            f"{stale_pre} 2.5 {within_anchor - (4 * 3600 + 600)}\n",
        ]
        sock = L._connect(tcp_port)
        sock.sendall("".join(probe_lines).encode("ascii"))
        sock.close()
        retention_pre = wait_probe_outcome(
            metrics_url=metrics_url,
            clickhouse_url=args.clickhouse_url,
            database=database,
            retained_name=retained_pre,
            stale_name=stale_pre,
            pre_probe=pre_probe_snapshot,
            timeout=30,
            process=process,
            log_path=log1,
        )
        phases["retention_pre_restart"] = retention_pre
        check(
            "retention_pre_restart_stores_within_retention",
            retention_pre["retained_rows"] == 1,
            f"rows={retention_pre['retained_rows']}",
        )
        check(
            "retention_pre_restart_rejects_stale",
            retention_pre["stale_rows"] == 0
            and int(retention_pre["retention_rejected_delta"]) >= 1,
            f"retention_rejected={retention_pre['retention_rejected_delta']} "
            f"stale_rows={retention_pre['stale_rows']}",
        )

        raw_pre, unique_pre = [
            int(value)
            for value in L.ch_query(
                args.clickhouse_url,
                f"SELECT count(), uniqExact(metric, timestamp) FROM {database}.metrics",
            ).split("\t")[:2]
        ]
        expected_pre_restart = sent_sustained + 1
        check(
            "pre_restart_row_count",
            raw_pre == expected_pre_restart and unique_pre == expected_pre_restart,
            f"rows={raw_pre} unique={unique_pre} expected={expected_pre_restart}",
        )

        # Graceful restart.
        exit_code = L.stop_process(process, timeout=30)
        check("graceful_restart_exit_zero", exit_code == 0, f"exit_code={exit_code}")
        persisted_rows = int(
            L.ch_query(
                args.clickhouse_url, f"SELECT count() FROM {database}.metrics"
            )
        )
        check(
            "rows_persist_after_stop",
            persisted_rows == expected_pre_restart,
            f"rows={persisted_rows} expected={expected_pre_restart}",
        )

        config2 = work / "go-carbon-restart.conf"
        log2 = work / "subject-post.log"
        tcp_port, prom_base = write_config(config2)
        metrics_url = f"{prom_base}/metrics"
        ready_url = f"{prom_base}/readyz"
        process = L.start_process(args.subject_bin, config2, log2, server_cpus)
        L.wait_for(
            lambda: L.http_get(ready_url, timeout=2).strip().lower() not in ("", "false"),
            30,
            0.2,
            "subject /readyz after restart",
            process,
            log2,
        )
        L.wait_for(
            lambda: "brownfield_ingest_points_accepted_total"
            in L.http_get(metrics_url, timeout=2),
            15,
            0.2,
            "subject metrics after restart",
            process,
            log2,
        )
        rows_after_restart_start = int(
            L.ch_query(
                args.clickhouse_url, f"SELECT count() FROM {database}.metrics"
            )
        )
        check(
            "rows_persist_after_restart",
            rows_after_restart_start == expected_pre_restart,
            f"rows={rows_after_restart_start} expected={expected_pre_restart}",
        )

        before_post = L.subject_snapshot(metrics_url)
        cpu_before_post, _, _ = L.proc_metrics(process.pid)
        rows_before_post = float(before_post["rows_written"])
        post_start = time.monotonic()
        post_send: dict[str, object] = {}
        post_error: list[BaseException] = []

        def run_post() -> None:
            try:
                post_send.update(
                    L._send_fixed_rate(
                        tcp_port,
                        payload,
                        args.rate,
                        args.restart_duration,
                        args.senders,
                    )
                )
            except BaseException as exc:  # noqa: BLE001
                post_error.append(exc)

        post_thread = threading.Thread(target=run_post, daemon=True)
        post_thread.start()
        next_sample = post_start
        while post_thread.is_alive():
            now = time.monotonic()
            if now >= next_sample:
                samples.append(
                    sample(
                        metrics_url,
                        process.pid,
                        "post_restart",
                        now - post_start,
                        rows_before_post,
                    )
                )
                next_sample += args.sample_interval
            time.sleep(0.2)
        post_thread.join(timeout=args.restart_duration + 120)
        if post_error:
            raise RuntimeError(f"post-restart sender failed: {post_error[0]!r}")
        sent_post = int(post_send.get("sent", 0))
        if sent_post != post_lines:
            raise RuntimeError(f"post-restart sent {sent_post}, expected {post_lines}")
        after_post = L.wait_subject_drained(
            metrics_url,
            before_post,
            sent_post,
            args.drain_timeout,
            process,
            log2,
        )
        post_done = time.monotonic()
        cpu_after_post, peak_post, rss_after_post = L.proc_metrics(process.pid)
        samples.append(
            sample(
                metrics_url,
                process.pid,
                "post_restart",
                post_done - post_start,
                rows_before_post,
            )
        )
        accepted_post = int(
            round(float(after_post["accepted"]) - float(before_post["accepted"]))
        )
        written_post = int(
            round(float(after_post["rows_written"]) - float(before_post["rows_written"]))
        )
        rejected_post = int(
            round(float(after_post["rejected"]) - float(before_post["rejected"]))
        )
        errors_post = int(
            round(float(after_post["write_errors"]) - float(before_post["write_errors"]))
        )
        check(
            "post_restart_all_delivered",
            accepted_post == sent_post
            and written_post == sent_post
            and rejected_post == 0
            and errors_post == 0,
            f"accepted={accepted_post} written={written_post} "
            f"rejected={rejected_post} errors={errors_post} sent={sent_post}",
        )
        batches_post = int(
            round(
                float(after_post["batches_written"]) - float(before_post["batches_written"])
            )
        )
        phases["post_restart"] = {
            "sent": sent_post,
            "accepted": accepted_post,
            "rows_written": written_post,
            "wall_seconds": round(post_done - post_start, 3),
            "end_to_end_lines_per_s": round(sent_post / (post_done - post_start), 1),
            "cpu_seconds": round(cpu_after_post - cpu_before_post, 3),
            "cpu_us_per_line": round(
                (cpu_after_post - cpu_before_post) * 1e6 / sent_post, 2
            ),
            "peak_rss_mb": round(peak_post, 1),
            "rss_end_mb": round(rss_after_post, 1),
            "batches_written": batches_post,
        }

        # Retention probe after restart.
        pre_probe_post = L.subject_snapshot(metrics_url)
        within_post = L.make_anchor()
        retained_post = "bench.soak.retained.post_restart"
        stale_post = "bench.soak.stale.post_restart"
        sock = L._connect(tcp_port)
        sock.sendall(
            (
                f"{retained_post} 1.5 {within_post - 60}\n"
                f"{stale_post} 2.5 {within_post - (4 * 3600 + 600)}\n"
            ).encode("ascii")
        )
        sock.close()
        retention_post = wait_probe_outcome(
            metrics_url=metrics_url,
            clickhouse_url=args.clickhouse_url,
            database=database,
            retained_name=retained_post,
            stale_name=stale_post,
            pre_probe=pre_probe_post,
            timeout=30,
            process=process,
            log_path=log2,
        )
        phases["retention_post_restart"] = retention_post
        check(
            "retention_post_restart_stores_within_retention",
            retention_post["retained_rows"] == 1,
            f"rows={retention_post['retained_rows']}",
        )
        check(
            "retention_post_restart_rejects_stale",
            retention_post["stale_rows"] == 0
            and int(retention_post["retention_rejected_delta"]) >= 1,
            f"retention_rejected={retention_post['retention_rejected_delta']} "
            f"stale_rows={retention_post['stale_rows']}",
        )

        total_raw, total_unique = [
            int(value)
            for value in L.ch_query(
                args.clickhouse_url,
                f"SELECT count(), uniqExact(metric, timestamp) FROM {database}.metrics",
            ).split("\t")[:2]
        ]
        expected_total = sent_sustained + sent_post + 2
        check(
            "total_rows_match",
            total_raw == expected_total and total_unique == expected_total,
            f"rows={total_raw} unique={total_unique} expected={expected_total}",
        )
        total_batches = batches_sustained + batches_post
        time.sleep(1.2)
        overall_latency = L.query_insert_latency(
            args.clickhouse_url, database, max(1, total_batches)
        )
        latency = sustained_latency or overall_latency or {}
        client_hist = L.histogram_delta(
            before_sustained["hist"], after_sustained["hist"], L.HIST_NAME
        )

        # Limits / leak checks.
        sustained_samples = [item for item in samples if item["phase"] == "sustained"]
        rss_values = [float(item["rss_mb"]) for item in samples]
        rss_growth = (
            max(float(item["rss_mb"]) - float(sustained_samples[0]["rss_mb"]) for item in sustained_samples)
            if sustained_samples
            else 0.0
        )
        peak_rss = max(peak_sustained, peak_post)
        total_cpu_seconds = (cpu_after_sustained - cpu_before) + (
            cpu_after_post - cpu_before_post
        )
        total_lines = sent_sustained + sent_post
        cpu_us_per_line = total_cpu_seconds * 1e6 / total_lines if total_lines else None
        check(
            "rss_within_budget",
            peak_rss <= float(soak_budgets["max_peak_rss_mb"]),
            f"peak={peak_rss:.1f}MB budget={soak_budgets['max_peak_rss_mb']}MB",
        )
        check(
            "rss_growth_within_budget",
            rss_growth <= float(soak_budgets["max_rss_growth_mb"]),
            f"growth={rss_growth:.1f}MB budget={soak_budgets['max_rss_growth_mb']}MB",
        )
        check(
            "no_write_errors",
            errors_sustained == 0 and errors_post == 0,
            f"pre={errors_sustained} post={errors_post}",
        )
        summary = {
            "sustained_sent": sent_sustained,
            "sustained_stored": written_sustained,
            "sustained_wall_seconds": round(sustained_wall, 3),
            "sustained_end_to_end_lines_per_s": round(sent_sustained / sustained_wall, 1),
            "post_restart_sent": sent_post,
            "post_restart_stored": written_post,
            "total_rows": total_raw,
            "total_unique_rows": total_unique,
            "total_cpu_seconds": round(total_cpu_seconds, 3),
            "cpu_us_per_line": round(cpu_us_per_line, 2) if cpu_us_per_line else None,
            "peak_rss_mb": round(peak_rss, 1),
            "rss_max_sample_mb": round(max(rss_values), 1) if rss_values else None,
            "rss_growth_mb": round(max(0.0, rss_growth), 1),
            "clickhouse_write_p50_ms": latency.get("p50_ms", client_hist["p50_ms"]),
            "clickhouse_write_p95_ms": latency.get("p95_ms", client_hist["p95_ms"]),
            "clickhouse_write_p99_ms": latency.get("p99_ms", client_hist["p99_ms"]),
            "clickhouse_write_mean_ms": latency.get("mean_ms", client_hist["mean_ms"]),
            "clickhouse_write_source": latency.get("source", "prometheus_histogram"),
            "write_errors": errors_sustained + errors_post,
        }
        phases["restart"] = {
            "exit_code": exit_code,
            "persisted_rows": persisted_rows,
            "rows_after_start": rows_after_restart_start,
        }
        passed = all(item["passed"] for item in assertions)
        report.update(
            {
                "phases": phases,
                "samples": samples,
                "summary": summary,
                "assertions": assertions,
                "passed": passed,
                "environment": {**environment, "loadavg_end": list(os.getloadavg())},
            }
        )
    except Exception as exc:  # noqa: BLE001 - written into the report
        check("soak_completed", False, f"{type(exc).__name__}: {exc}")
        report.update(
            {
                "phases": phases,
                "samples": samples,
                "assertions": assertions,
                "passed": False,
                "error": f"{type(exc).__name__}: {exc}",
                "environment": {**environment, "loadavg_end": list(os.getloadavg())},
            }
        )
        report.setdefault("summary", {})
    finally:
        if "process" in locals() and process is not None:
            L.stop_process(process)
        try:
            L.ch_query(args.clickhouse_url, f"DROP DATABASE IF EXISTS {database} SYNC")
        except Exception:  # noqa: BLE001 - best effort cleanup
            pass
        shutil.rmtree(work, ignore_errors=True)

    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.markdown.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    markdown_text: list[str] = []
    if "summary" in report and report["summary"]:
        append_metrics_rows(markdown_text, report)
    else:
        markdown_text = [
            "# go-carbon-rs soak",
            "",
            f"**Result: FAIL** — {report.get('error', 'unknown error')}",
            "",
        ]
    args.markdown.write_text("\n".join(markdown_text))
    print(json.dumps({"passed": report["passed"], "assertions": assertions}, indent=2), file=sys.stderr)
    print(f"wrote {args.report} and {args.markdown}", file=sys.stderr)
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
