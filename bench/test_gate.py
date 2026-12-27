#!/usr/bin/env python3
"""Offline tests for environment-selected baselines and the regression gate."""

from __future__ import annotations

import json
import pathlib
import sys
import unittest

BENCH = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(BENCH))
import loadtest as L  # noqa: E402

BASELINE_CI = BENCH / "results/baseline-ci.json"
REGRESSION_FIXTURE = BENCH / "fixtures/cpu_us_per_line_regression.json"


def load(path: pathlib.Path) -> dict:
    return json.loads(path.read_text())


class EnvironmentSelectionTests(unittest.TestCase):
    def test_environment_classes(self) -> None:
        ci = {
            "GITHUB_ACTIONS": "true",
            "RUNNER_ENVIRONMENT": "github-hosted",
            "RUNNER_OS": "Linux",
            "RUNNER_ARCH": "X64",
            "ImageOS": "ubuntu24",
        }
        self.assertEqual(L.environment_class(ci), "github-hosted/ubuntu24/x64")
        self.assertEqual(L.environment_class({}), "local")

    def test_auto_selects_ci_baseline_for_github_runner(self) -> None:
        path, source = L.select_baseline("auto", "github-hosted/ubuntu24/x64")
        self.assertEqual(path, BENCH / "results/baseline-ci.json")
        self.assertEqual(source, "environment:github-hosted/ubuntu24/x64")

    def test_auto_selects_local_baseline_off_ci(self) -> None:
        path, source = L.select_baseline("auto", "local")
        self.assertEqual(path, BENCH / "results/baseline.json")
        self.assertEqual(source, "environment:local")

    def test_unknown_environment_is_rejected(self) -> None:
        with self.assertRaises(L.BaselineSelectionError):
            L.select_baseline("auto", "github-hosted/ubuntu26/x64")

    def test_disabled_selection(self) -> None:
        self.assertEqual(L.select_baseline("none", "local"), (None, "disabled"))

    def test_baseline_environment_must_match(self) -> None:
        baseline = load(BASELINE_CI)
        L.validate_baseline_environment(baseline, "github-hosted/ubuntu24/x64")
        with self.assertRaises(L.BaselineSelectionError):
            L.validate_baseline_environment(baseline, "local")


class RegressionGateTests(unittest.TestCase):
    def setUp(self) -> None:
        budgets = load(BENCH / "budgets.json")
        self.tolerances = {**L.DEFAULT_REGRESSION, **budgets["regression"]}
        self.baseline = load(BASELINE_CI)

    def test_tolerances_unchanged(self) -> None:
        self.assertEqual(self.tolerances["throughput_drop_pct"], 35.0)
        self.assertEqual(self.tolerances["cpu_us_per_line_increase_pct"], 50.0)
        self.assertEqual(self.tolerances["peak_rss_increase_pct"], 80.0)
        self.assertEqual(self.tolerances["clickhouse_write_p95_increase_pct"], 150.0)

    def test_ci_baseline_records_environment(self) -> None:
        env = self.baseline["environment"]
        self.assertEqual(env["environment_class"], "github-hosted/ubuntu24/x64")
        self.assertTrue(env.get("cpu_model"))
        self.assertTrue(env.get("kernel"))
        self.assertTrue(env.get("clickhouse_version"))
        self.assertTrue(env.get("runner"))

    def test_baseline_against_itself_is_clean(self) -> None:
        regressions, failed = L.evaluate_gate(
            self.baseline["scenarios"],
            self.baseline,
            self.tolerances,
            gate_enabled=True,
        )
        self.assertEqual(regressions, [])
        self.assertFalse(failed)

    def test_cpu_regression_fixture_fails_gate(self) -> None:
        fixture = load(REGRESSION_FIXTURE)
        regressions, failed = L.evaluate_gate(
            fixture["scenarios"],
            self.baseline,
            self.tolerances,
            gate_enabled=True,
        )
        self.assertTrue(failed)
        cpu = [item for item in regressions if item["metric"] == "cpu_us_per_line"]
        self.assertEqual({item["scenario"] for item in cpu}, {"steady", "throughput"})
        for item in cpu:
            self.assertGreater(item["change_percent"], 50.0)
            self.assertEqual(item["tolerance_percent"], 50.0)
            self.assertEqual(item["direction"], "rise")

    def test_gate_disabled_does_not_fail(self) -> None:
        fixture = load(REGRESSION_FIXTURE)
        _, failed = L.evaluate_gate(
            fixture["scenarios"],
            self.baseline,
            self.tolerances,
            gate_enabled=False,
        )
        self.assertFalse(failed)


if __name__ == "__main__":
    unittest.main()
