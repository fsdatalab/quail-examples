"""Unit and integration tests for SQL interval union metering, read-only proxy, and grading."""

from __future__ import annotations

import unittest

from analytics_bench.engines.base import merge_intervals_seconds
from analytics_bench.engines.postgres import PostgresEngine
from analytics_bench.harness.bash_env import BashWorkspace
from analytics_bench.harness.sql_proxy import MeteredSqlProxy
from analytics_bench.tasks.spec import FieldSpec, TaskSpec, grade_answer


class TestIntervalUnion(unittest.TestCase):
    def test_empty(self) -> None:
        self.assertEqual(merge_intervals_seconds([]), 0.0)

    def test_disjoint(self) -> None:
        self.assertAlmostEqual(merge_intervals_seconds([(0.0, 1.5), (2.0, 3.0)]), 2.5)

    def test_overlapping_not_double_counted(self) -> None:
        # Three concurrent queries overlapping heavily
        iv = [(1.0, 3.0), (1.2, 2.8), (2.5, 4.0)]
        self.assertAlmostEqual(merge_intervals_seconds(iv), 3.0)

    def test_unsorted_intervals(self) -> None:
        iv = [(5.0, 6.0), (0.0, 2.0), (1.0, 3.5)]
        self.assertAlmostEqual(merge_intervals_seconds(iv), 4.5)


class TestGrading(unittest.TestCase):
    def test_mixed_fields(self) -> None:
        task = TaskSpec(
            task_id="t1",
            track="shift1a_index",
            shift=1,
            title="test",
            prompt="test",
            oracle_sql="SELECT 1",
            oracle_sql_seconds=0.01,
            fields={
                "count": FieldSpec("int", 100, rel_tol=0.0, abs_tol=0.0),
                "pct": FieldSpec("float", 12.5, rel_tol=0.01, abs_tol=0.1),
                "flag": FieldSpec("bool", True),
                "region": FieldSpec("str", "EU"),
                "start_date": FieldSpec("date", "2026-09-05", abs_tol=1),
            },
        )
        res = grade_answer(
            task,
            {
                "count": 100,
                "pct": 12.55,
                "flag": True,
                "region": "eu",
                "start_date": "2026-09-06",
            },
        )
        self.assertTrue(res.passed)
        self.assertEqual(res.score, 1.0)

        res_bad = grade_answer(
            task,
            {
                "count": 101,
                "pct": 12.5,
                "flag": False,
                "region": "NA",
                "start_date": "2026-09-10",
            },
        )
        self.assertFalse(res_bad.passed)
        self.assertAlmostEqual(res_bad.score, 0.2)


class TestParallelPostgresMetering(unittest.TestCase):
    def test_parallel_queries_union_time_and_readonly(self) -> None:
        dsn = "host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw"
        engine = PostgresEngine(dsn)
        proxy = MeteredSqlProxy(engine)
        proxy.start()
        ws = BashWorkspace(proxy)
        try:
            # Fire 3 concurrent 0.35s queries: union should be ~0.35-0.55s, NOT ~1.05s!
            out = ws.run_bash(
                'sql "SELECT pg_sleep(0.35)" & '
                'sql "SELECT pg_sleep(0.35)" & '
                'sql "SELECT pg_sleep(0.35)" & '
                "wait"
            )
            self.assertEqual(out["exit_code"], 0)
            m = proxy.metrics()
            self.assertEqual(m["num_queries"], 3)
            self.assertGreater(m["unmerged_sql_seconds"], 0.95)
            self.assertLess(m["sql_seconds"], 0.65)
            self.assertGreater(m["parallel_overlap_saved_s"], 0.45)

            # Verify read-only enforcement
            ro_out = ws.run_bash('sql "CREATE TABLE prod.evil (x int)"')
            self.assertNotEqual(ro_out["exit_code"], 0)
            self.assertIn("read-only", str(ro_out["output"]).lower())
        finally:
            ws.cleanup()
            proxy.stop()
            engine.close()


if __name__ == "__main__":
    unittest.main()
