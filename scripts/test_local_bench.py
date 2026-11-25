import unittest

from scripts import local_bench


class ParseCommandTests(unittest.TestCase):
    def test_benchmark_command_forms_keep_their_plan(self) -> None:
        self.assertEqual(
            local_bench.parse_command(["run", "benchmarks", "tpch_mem"], False, None),
            local_bench.Plan(benches=["tpch_mem"]),
        )
        self.assertEqual(
            local_bench.parse_command(
                ["./bench.sh", "run", "tpch_mem", "5"], False, None
            ),
            local_bench.Plan(benches=["tpch_mem"], query="5"),
        )
        self.assertEqual(
            local_bench.parse_command(
                ["cargo", "bench", "--bench", "sql_planner"], False, None
            ),
            local_bench.Plan(raw="cargo bench --bench sql_planner"),
        )


class ProgressStepTests(unittest.TestCase):
    def test_step_count_matches_each_execution_path(self) -> None:
        cases = (
            (local_bench.Plan(raw="echo run"), {}, False, 3),
            (local_bench.Plan(benches=["tpch"]), {}, False, 6),
            (local_bench.Plan(benches=["tpch"]), {}, True, 5),
            (
                local_bench.Plan(benches=["sql_planner"]),
                {"sql_planner": ["parquet"]},
                False,
                4,
            ),
            (local_bench.Plan(benches=["h2o"]), {}, False, 7),
        )
        for plan, targets, skip_data, expected in cases:
            with self.subTest(plan=plan, skip_data=skip_data):
                self.assertEqual(
                    local_bench.count_steps(plan, targets, skip_data), expected
                )


class CriterionSummaryTests(unittest.TestCase):
    def test_counts_use_compare_py_noise_threshold(self) -> None:
        base = {"a": 100.0, "b": 100.0, "c": 100.0, "gone": 5.0}
        changed = {"a": 104.0, "b": 80.0, "c": 130.0, "new": 7.0}
        out = local_bench.criterion_summary(base, changed, "baseline", "changed")
        rows = {
            cells[0]: cells[1]
            for line in out.splitlines()
            if (cells := [c.strip() for c in line.strip("│ ").split("│")])
            and len(cells) == 2
        }
        self.assertEqual(rows["Total Time (baseline)"], "300.00ns")
        self.assertEqual(rows["Total Time (changed)"], "314.00ns")
        self.assertEqual(rows["Benchmarks Faster"], "1")
        self.assertEqual(rows["Benchmarks Slower"], "1")
        self.assertEqual(rows["Benchmarks with No Change"], "1")
        self.assertEqual(rows["Benchmarks with Failure"], "2")

    def test_new_bench_without_baseline_reports_changed_totals(self) -> None:
        out = local_bench.criterion_summary(
            None, {"x": 2_000_000.0, "y": 4_000_000.0}, "baseline", "changed"
        )
        self.assertIn("Benchmark Summary", out)
        self.assertIn("6.00ms", out)
        self.assertIn("Benchmarks without Baseline", out)
        self.assertNotIn("Benchmarks Faster", out)

    def test_means_come_from_critcmp_export(self) -> None:
        export = {
            "name": "changed",
            "benchmarks": {
                "g/1": {"criterion_estimates_v1": {"mean": {"point_estimate": 12.5}}}
            },
        }
        self.assertEqual(local_bench.criterion_means(export), {"g/1": 12.5})

    def test_human_nanos_scales_units(self) -> None:
        self.assertEqual(local_bench.human_nanos(17375.26), "17.38µs")
        self.assertEqual(local_bench.human_nanos(2.6e6), "2.60ms")
        self.assertEqual(local_bench.human_nanos(3e9), "3.00s")


if __name__ == "__main__":
    unittest.main()
