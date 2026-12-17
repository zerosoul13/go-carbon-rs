#!/usr/bin/env python3
"""Short Go-vs-Rust performance gate for CI.

Runs a fixed 200,000-line closed-loop burst through the pinned go-carbon
oracle and go-carbon-rs, alternating order, under the same CPU affinity
budget. Fails when:
  - either binary fails to store every unique line,
  - go-carbon-rs CPU/line exceeds the Go oracle ratio budget,
  - go-carbon-rs peak RSS exceeds the ratio or absolute budget,
  - ClickHouse batch write mean/p95 latency exceeds the budget.

Writes bench/results/gate.json (override with --report). See bench/README.md.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import pathlib
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
import loadtest as L  # noqa: E402

DEFAULT_ORACLE = L.ROOT / "target/oracle/go-carbon"
DEFAULT_WHISPERDUMP = L.ROOT / "target/oracle/whisperdump"
DEFAULT_SUBJECT = L.ROOT / "target/release/go-carbon-rs"
DEFAULT_REPORT = L.ROOT / "bench/results/gate.json"
DEFAULT_BUDGETS = L.ROOT / "bench/budgets.json"

DEFAULT_GATE_BUDGETS = {
    "lines": 200000,
    "runs": 3,
    "max_rust_cpu_ratio_vs_go": 1.5,
    "max_rust_rss_ratio_vs_go": 2.0,
    "max_rust_peak_rss_mb": 256.0,
    "max_rust_clickhouse_write_mean_ms": 250.0,
    "max_rust_clickhouse_write_p95_ms": 400.0,
}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oracle-bin", type=pathlib.Path, default=DEFAULT_ORACLE)
    parser.add_argument("--whisperdump-bin", type=pathlib.Path, default=DEFAULT_WHISPERDUMP)
    parser.add_argument("--subject-bin", type=pathlib.Path, default=DEFAULT_SUBJECT)
    parser.add_argument(
        "--clickhouse-url",
        default=os.environ.get("CLICKHOUSE_URL", "http://127.0.0.1:8123"),
    )
    parser.add_argument("--lines", type=int, default=None)
    parser.add_argument("--runs", type=int, default=None)
    parser.add_argument("--server-cpus", default="0,1")
    parser.add_argument("--work-dir", type=pathlib.Path, default=L.ROOT / "target/bench-work")
    parser.add_argument("--drain-timeout", type=float, default=180.0)
    parser.add_argument("--budgets", type=pathlib.Path, default=DEFAULT_BUDGETS)
    parser.add_argument("--report", type=pathlib.Path, default=DEFAULT_REPORT)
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
    budgets_doc = L.load_json_if_exists(args.budgets) or {}
    gate_budgets = {**DEFAULT_GATE_BUDGETS, **budgets_doc.get("ci_gate", {})}
    lines = args.lines if args.lines is not None else int(gate_budgets["lines"])
    runs = args.runs if args.runs is not None else int(gate_budgets["runs"])
    if lines > L.MAX_UNIQUE_PAIRS:
        print(
            f"--lines {lines} exceeds payload capacity {L.MAX_UNIQUE_PAIRS}",
            file=sys.stderr,
        )
        return 2
    server_cpus = L.parse_cpu_list(args.server_cpus)
    server_cpus, _, _ = L.set_server_affinity(server_cpus)
    args.work_dir.mkdir(parents=True, exist_ok=True)
    scenario = {
        "name": "gate",
        "description": (
            f"Closed-loop CI gate: {lines:,} unique lines, 4 senders, drained and "
            "verified, alternating Go/Rust order."
        ),
        "rate": None,
        "lines": lines,
        "senders": 4,
    }
    results: dict[str, list[dict[str, object]]] = {"go": [], "rust": []}
    print(
        f"gate start: lines={lines} runs={runs} server_cpus={server_cpus} "
        f"clickhouse={args.clickhouse_url}",
        file=sys.stderr,
    )
    for run_index in range(runs):
        anchor = L.make_anchor()
        order = ["go", "rust"] if run_index % 2 == 0 else ["rust", "go"]
        for binary in order:
            print(
                f"  run {run_index + 1}/{runs} {binary} anchor={anchor}",
                file=sys.stderr,
                flush=True,
            )
            if binary == "go":
                result = L.run_oracle(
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
                result = L.run_subject(
                    binary=args.subject_bin,
                    scenario=scenario,
                    anchor=anchor,
                    work_root=args.work_dir,
                    server_cpus=server_cpus,
                    clickhouse_url=args.clickhouse_url,
                    drain_timeout=args.drain_timeout,
                )
            results[binary].append(result)
            print(f"    {json.dumps(result, sort_keys=True)}", file=sys.stderr, flush=True)

    summary = {name: L.summarize_runs(binary_runs) for name, binary_runs in results.items()}

    def median(binary: str, key: str) -> float | None:
        metrics = summary[binary].get(key)
        if isinstance(metrics, dict):
            return float(metrics["median"])
        return None

    checks: list[dict[str, object]] = []

    def check(name: str, passed: bool, detail: str) -> None:
        checks.append({"name": name, "passed": bool(passed), "detail": detail})

    go_delivered = all(bool(run["delivered_all"]) for run in results["go"])
    rust_delivered = all(bool(run["delivered_all"]) for run in results["rust"])
    check("go_all_stored", go_delivered, f"runs={len(results['go'])}")
    check("rust_all_stored", rust_delivered, f"runs={len(results['rust'])}")
    check(
        "rust_no_write_errors",
        all(int(run.get("write_errors", 0)) == 0 for run in results["rust"]),
        f"errors={[run.get('write_errors') for run in results['rust']]}",
    )
    go_cpu = median("go", "cpu_us_per_line")
    rust_cpu = median("rust", "cpu_us_per_line")
    if go_cpu and rust_cpu is not None:
        ratio = rust_cpu / go_cpu
        limit = float(gate_budgets["max_rust_cpu_ratio_vs_go"])
        check(
            "rust_cpu_ratio_vs_go",
            ratio <= limit,
            f"rust={rust_cpu:.3f}us/line go={go_cpu:.3f}us/line ratio={ratio:.2f} limit={limit:.2f}",
        )
    else:
        check("rust_cpu_ratio_vs_go", False, "missing CPU per line measurement")
    go_rss = median("go", "peak_rss_mb")
    rust_rss = median("rust", "peak_rss_mb")
    if rust_rss is not None:
        absolute_limit = float(gate_budgets["max_rust_peak_rss_mb"])
        check(
            "rust_peak_rss_budget",
            rust_rss <= absolute_limit,
            f"rust={rust_rss:.1f}MB limit={absolute_limit:.1f}MB",
        )
        if go_rss:
            ratio = rust_rss / go_rss
            limit = float(gate_budgets["max_rust_rss_ratio_vs_go"])
            check(
                "rust_rss_ratio_vs_go",
                ratio <= limit,
                f"rust={rust_rss:.1f}MB go={go_rss:.1f}MB ratio={ratio:.2f} limit={limit:.2f}",
            )
    else:
        check("rust_peak_rss_budget", False, "missing peak RSS measurement")
    ch_mean = median("rust", "clickhouse_write_mean_ms")
    ch_p95 = median("rust", "clickhouse_write_p95_ms")
    if ch_mean is not None:
        limit = float(gate_budgets["max_rust_clickhouse_write_mean_ms"])
        check(
            "clickhouse_write_mean_budget",
            ch_mean <= limit,
            f"mean={ch_mean:.2f}ms limit={limit:.1f}ms",
        )
    else:
        check("clickhouse_write_mean_budget", False, "missing ClickHouse write mean")
    if ch_p95 is not None:
        limit = float(gate_budgets["max_rust_clickhouse_write_p95_ms"])
        check(
            "clickhouse_write_p95_budget",
            ch_p95 <= limit,
            f"p95={ch_p95:.2f}ms limit={limit:.1f}ms",
        )
    else:
        check("clickhouse_write_p95_budget", False, "missing ClickHouse write p95")

    passed = all(bool(item["passed"]) for item in checks)
    env = L.environment_metadata(
        oracle=args.oracle_bin,
        whisperdump=args.whisperdump_bin,
        subject=args.subject_bin,
        clickhouse_url=args.clickhouse_url,
        server_cpus=server_cpus,
    )
    env["loadavg_end"] = list(os.getloadavg())
    report = {
        "schema": 1,
        "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "passed": passed,
        "environment": env,
        "config": {
            "lines": lines,
            "runs": runs,
            "server_cpus": server_cpus,
            "clickhouse_url": args.clickhouse_url,
        },
        "budgets": gate_budgets,
        "checks": checks,
        "results": {
            name: {"runs": binary_runs, "summary": summary[name]}
            for name, binary_runs in results.items()
        },
    }
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps({"passed": passed, "checks": checks}, indent=2), file=sys.stderr)
    print(f"wrote {args.report}", file=sys.stderr)
    if not passed:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
