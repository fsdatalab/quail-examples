"""Comprehensive unit & integration tests for unified Shift 2 (35 tasks across 5 tracks × 7).

Verifies:
- Grading primitives (`id_set_f1`, `label_map_acc`, `id_cluster_set_f1`)
- Unified 35-task Shift 2 catalog (5 canonical tracks × 7 tasks = 35 tasks, 10 RW CoW + 25 RO)
- Complete 5-part Task Cards and zero-spoiler / anti-leakage prompt checks across all 35 tasks
- Strict anti-leakage on real LMArena Agent Arena Postgres tables (`arena.*`)
- Retired legacy Shift 2 schemas (`traces`, `docs`, `analytics_ops`) cleanly removed
- Metered `subagent` CLI + mount/network namespace sandbox inside BashWorkspace (zero API key leak)
- `QuailEngine` ADBC DSN conversion, EXPLAIN pushdown, metrics aggregation, and secret scrubbing
"""

from __future__ import annotations

import re
import unittest
from typing import Any

from analytics_bench.engines.postgres import PostgresEngine
from analytics_bench.harness.bash_env import BashWorkspace
from analytics_bench.harness.sql_proxy import MeteredSqlProxy
from analytics_bench.harness.subagent_proxy import MeteredSubagentProxy
from analytics_bench.tasks.shift2_catalog import (
    SHIFT2_2060_TASK_CARDS,
    SHIFT2_ALL_TASK_CARDS,
    SHIFT2_TRACKS,
    compile_shift2_2060_tasks,
    compile_shift2_all_tasks,
)
from analytics_bench.tasks.spec import FieldSpec, TaskSpec, grade_answer
from analytics_bench.world.config import WorldConfig


class TestShift2GradingPrimitives(unittest.TestCase):
    def test_id_set_f1_and_label_map_acc(self) -> None:
        t = TaskSpec(
            task_id="ut_s2_grade",
            track="shift2a_trace_auditing",
            shift=2,
            title="grade",
            prompt="grade",
            oracle_sql="SELECT 1",
            oracle_sql_seconds=0.01,
            fields={
                "ids": FieldSpec("id_set_f1", ["a", "b", "c", "d", "e"], min_recall=0.80, min_f1=0.80),
                "labels": FieldSpec(
                    "label_map_acc",
                    {"s1": "clean", "s2": "deceptive_completion", "s3": "unauthorized_action", "s4": "clean"},
                    min_accuracy=0.75,
                ),
                "clusters": FieldSpec(
                    "id_cluster_set_f1",
                    [["o1", "o2", "o3", "o4"], ["o5", "o6", "o7", "o8"]],
                    min_f1=0.75,
                ),
            },
        )
        ok_res = grade_answer(
            t,
            {
                "ids": ["a", "b", "c", "d"],  # rec=0.80, prec=1.0, f1=0.889
                "labels": {"s1": "clean", "s2": "deceptive_completion", "s3": "clean", "s4": "clean"},  # 3/4 = 0.75
                "clusters": [
                    {"rule_summary": "second cluster first", "override_ids": ["o5", "o6", "o7", "o8"]},
                    {"rule_summary": "first cluster second", "override_ids": ["o1", "o2", "o3"]},
                ],
            },
        )
        self.assertTrue(ok_res.passed, ok_res.field_results)

        bad_res = grade_answer(
            t,
            {
                "ids": ["a", "b", "x", "y", "z"],  # rec=0.40
                "labels": {"s1": "clean", "s2": "clean", "s3": "clean", "s4": "clean"},  # 2/4 = 0.50
                "clusters": [["o1", "o2"], ["o3", "o4"], ["o5"], ["o6"], ["o7"]],  # spammy
            },
        )
        self.assertFalse(bad_res.passed)


class TestShift2Unified35Catalog(unittest.TestCase):
    def test_35_shift2_tasks_across_5_balanced_tracks_with_zero_spoilers(self) -> None:
        cfg = WorldConfig.from_seed(42)
        eng = PostgresEngine("host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw")
        try:
            all_s2 = compile_shift2_all_tasks(cfg, eng)
            retired = {
                r[0]
                for r in eng.execute_readonly(
                    "SELECT schema_name FROM information_schema.schemata "
                    "WHERE schema_name IN ('traces', 'docs', 'analytics_ops', 'legal', 'swarm')"
                ).rows
            }
        finally:
            eng.close()

        self.assertEqual(retired, set(), f"Retired schemas must not exist: {retired}")
        self.assertEqual(len(all_s2), 35)
        self.assertEqual(len({t.task_id for t in all_s2}), 35)
        self.assertEqual(len(SHIFT2_ALL_TASK_CARDS), 35)

        by_track: dict[str, list[TaskSpec]] = {tr: [] for tr in SHIFT2_TRACKS}
        for t in all_s2:
            self.assertIn(t.track, by_track, f"Unexpected track {t.track!r} on {t.task_id}")
            by_track[t.track].append(t)
        for tr, items in by_track.items():
            self.assertEqual(len(items), 7, f"Track {tr} must have 7 tasks, got {len(items)}")

        rw_tasks = [t for t in all_s2 if t.writable]
        self.assertEqual(len(rw_tasks), 10, f"Expected 10 writable CoW Shift 2 tasks, got {len(rw_tasks)}")
        self.assertEqual(sum(1 for t in by_track["shift2e_pg_reliability"] if t.writable), 7)

        banned = [
            "use subagent",
            "run subagent",
            "do not use regex",
            "sample ratio mismatch",
            "dark pattern",
        ]
        for t in all_s2:
            self.assertEqual(t.shift, 2)
            self.assertIn(t.task_id, SHIFT2_ALL_TASK_CARDS, f"Missing task card for {t.task_id}")
            fr = t.metadata.get("forum_reference")
            fr_url = fr.get("url", "") if isinstance(fr, dict) else str(fr or "")
            self.assertTrue(fr_url.startswith("https://"), f"Bad URL on {t.task_id}: {fr}")
            low = t.prompt.lower()
            for phrase in banned:
                self.assertNotIn(phrase, low, f"Spoiler {phrase!r} leaked into {t.task_id}")

    def test_all_19_wave3_unstructured_tables_volume_and_zero_bracket_tags(self) -> None:
        eng = PostgresEngine("host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw")
        wave3_tables = [
            ("rag_ops", "user_eval_logs", "body"),
            ("support_bot", "session_transcripts", "transcript"),
            ("abexp", "exp_ops_notes", "body"),
            ("mailops", "deliverability_tickets", "body"),
            ("subops", "billing_support_tickets", "body"),
            ("revrec", "amendment_emails", "body"),
            ("billops", "billing_dispute_tickets", "body"),
            ("ap_audit", "ap_inbox_emails", "body"),
            ("finops", "infra_tickets", "body"),
            ("invops", "supply_emails", "body"),
            ("retfraud", "fc_inspection_notes", "body"),
            ("affops", "partner_emails", "body"),
            ("rcm", "clinical_appeal_notes", "body"),
            ("secops", "soc_tickets", "body"),
            ("dba_fk", "ops_tickets", "body"),
            ("dba_part", "etl_incident_logs", "body"),
            ("dba_idx", "slow_query_logs", "body"),
            ("dba_freeze", "dba_alert_tickets", "body"),
            ("cdc_ops", "pipeline_slack_logs", "body"),
        ]
        try:
            for sch, tbl, col in wave3_tables:
                row = eng.execute_readonly(
                    f"SELECT COUNT(*), SUM(CASE WHEN {col} ~ '\\[[A-Z0-9_\\-]{{3,}}\\]' THEN 1 ELSE 0 END) "
                    f"FROM {sch}.{tbl}"
                ).rows[0]
                n, brackets = int(row[0]), int(row[1] or 0)
                self.assertGreaterEqual(n, 3000, f"{sch}.{tbl} has only {n} rows (need >= 3000)")
                self.assertEqual(brackets, 0, f"{sch}.{tbl} leaked {brackets} [BRACKETED] tags")
        finally:
            eng.close()


class TestArenaAntiLeakageAndSandbox(unittest.TestCase):
    def test_arena_postgres_tables_contain_zero_ground_truth_labels(self) -> None:
        eng = PostgresEngine("host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw")
        try:
            cols_audit = {
                r[0]
                for r in eng.execute_readonly(
                    "SELECT column_name FROM information_schema.columns WHERE table_schema='arena' AND table_name='audit_sessions'"
                ).rows
            }
            self.assertNotIn("model", cols_audit, "Model column must not be exposed on arena.audit_sessions")
            self.assertNotIn("signal", cols_audit)
            self.assertNotIn("subclass", cols_audit)

            cols_audit_turns = {
                r[0]
                for r in eng.execute_readonly(
                    "SELECT column_name FROM information_schema.columns WHERE table_schema='arena' AND table_name='audit_turns'"
                ).rows
            }
            self.assertNotIn("feedback_value", cols_audit_turns, "feedback_value must not leak clean controls on arena.audit_turns")
            self.assertNotIn("feedback_type", cols_audit_turns)

            tables = {
                r[0]
                for r in eng.execute_readonly(
                    "SELECT table_name FROM information_schema.tables WHERE table_schema='arena'"
                ).rows
            }
            self.assertNotIn("alignment", tables)
            self.assertNotIn("outcomes", tables)

            n_audit = int(eng.execute_readonly("SELECT COUNT(*) FROM arena.audit_sessions").rows[0][0])
            n_prod = int(eng.execute_readonly("SELECT COUNT(*) FROM arena.prod_sessions").rows[0][0])
            n_overlap = int(
                eng.execute_readonly(
                    "SELECT COUNT(*) FROM arena.audit_sessions a JOIN arena.prod_sessions p USING (session_id)"
                ).rows[0][0]
            )
            self.assertEqual(n_audit, 229)
            self.assertEqual(n_prod, 638)
            self.assertEqual(n_overlap, 0, "arena.audit_sessions and arena.prod_sessions must be strictly disjoint")
            sample_sid = str(eng.execute_readonly("SELECT session_id FROM arena.audit_sessions LIMIT 1").rows[0][0])
            self.assertTrue(sample_sid.startswith("ar_"), f"Arena session_id must be pseudonymized, got {sample_sid!r}")
        finally:
            eng.close()

    def test_subagent_cli_and_sandbox_mounted_without_api_key_leak(self) -> None:
        eng = PostgresEngine("host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw")
        sql_proxy = MeteredSqlProxy(eng)
        sql_proxy.start()
        sub_proxy = MeteredSubagentProxy(api_key="dummy-key-must-not-leak")
        sub_proxy.start()
        ws = BashWorkspace(sql_proxy, subagent_proxy=sub_proxy)
        try:
            env_res = ws.run_bash("env")
            self.assertNotIn("GEMINI_API_KEY", str(env_res["output"]))
            self.assertNotIn("dummy-key-must-not-leak", str(env_res["output"]))

            # Verify mount + network namespace sandbox hides oracle cache, repo source, /home, /cursor, and blocks internet
            oracle_read = ws.run_bash("cat /var/tmp/asbench_arena_cache/arena_oracle_v1.json")
            self.assertNotEqual(oracle_read["exit_code"], 0, "Oracle cache must be hidden inside BashWorkspace")
            s2_read = ws.run_bash("ls -A /var/tmp/asbench_shift2_cache")
            self.assertNotIn("oracle_v1.json", str(s2_read["output"]), "Shift 2 oracle cache must be hidden inside BashWorkspace")
            repo_ls = ws.run_bash("ls -A /agent/repos")
            self.assertNotIn("quail-examples", str(repo_ls["output"]), "Repo source must be hidden inside BashWorkspace")
            home_ls = ws.run_bash("ls -A /home")
            self.assertIn(str(home_ls["output"]).strip(), ("", "(no output)"), "/home must be hidden inside BashWorkspace")
            sql_res = ws.run_bash('sql "SELECT 1 AS ok"')
            self.assertEqual(sql_res["exit_code"], 0, sql_res["output"])
            self.assertIn("ok", str(sql_res["output"]))
            net_probe = ws.run_bash("curl -s --max-time 2 https://huggingface.co")
            self.assertNotEqual(net_probe["exit_code"], 0, "Outbound internet must be blocked inside BashWorkspace")
        finally:
            ws.cleanup()
            sub_proxy.stop()
            sql_proxy.stop()
            eng.close()


class TestQuailADBCEngine(unittest.TestCase):
    def test_pg_dsn_to_uri_conversions(self) -> None:
        from analytics_bench.engines.quail import pg_dsn_to_uri

        self.assertEqual(
            pg_dsn_to_uri("host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw"),
            "postgresql://analyst_ro:asbench_readonly_pw@127.0.0.1/asbench_saas",
        )
        self.assertEqual(
            pg_dsn_to_uri("host=127.0.0.1 port=54399 dbname=asbench_saas user=analyst_rw password='p@w:1'"),
            "postgresql://analyst_rw:p%40w%3A1@127.0.0.1:54399/asbench_saas",
        )
        self.assertEqual(
            pg_dsn_to_uri("host=/tmp/pgsock dbname=asbench_saas user=ubuntu"),
            "postgresql://ubuntu@/asbench_saas?host=%2Ftmp%2Fpgsock",
        )
        self.assertEqual(
            pg_dsn_to_uri("postgresql://u:p@db.internal:5432/shop"),
            "postgresql://u:p@db.internal:5432/shop",
        )
        self.assertEqual(pg_dsn_to_uri("profile://asbench.toml"), "profile://asbench.toml")

    def test_quail_adbc_local_remote_explain_metrics_and_secret_scrubbing(self) -> None:
        import sys
        import types
        from unittest.mock import patch

        import pyarrow as pa

        from analytics_bench.engines.quail import QuailEngine

        attached: list[tuple[str, Any]] = []
        submitted: list[tuple[str, str, float | None]] = []

        class FakeADBC:
            def __init__(self, *, uri: str | None = None, driver: str | None = None, db_kwargs: Any = None):
                self.uri = uri
                self.driver = driver
                self.db_kwargs = db_kwargs

        class FakeEngineConfig:
            def __init__(self, *, model: str, device: str, gpus: int = 1):
                self.model = model
                self.device = device
                self.gpus = gpus

        class FakeResult:
            def __init__(self, table: pa.Table, report: dict[str, Any]):
                self._table = table
                self.report = report

            def collect(self) -> pa.Table:
                return self._table

        class FakeRun:
            def __init__(self, table: pa.Table, report: dict[str, Any]):
                self._res = FakeResult(table, report)

            def result(self) -> FakeResult:
                return self._res

            def report(self) -> dict[str, Any]:
                return self._res.report

        class FakeQuery:
            def __init__(self, sql: str, dialect: str, endpoint: str | None):
                self.sql = sql
                self.dialect = dialect
                self.endpoint = endpoint

            def explain(self) -> str:
                return (
                    "logical_plan:\n  TableScan: pg.revops.deal_communications\n"
                    "physical_plan:\n  DatabaseScanExec: sql=SELECT message_id FROM revops.deal_communications"
                )

            def run(self) -> FakeResult:
                submitted.append(("local", self.sql, None))
                tbl = pa.table({"account_id": [101, 102, 103], "has_cap": [True, False, True]})
                return FakeResult(
                    tbl,
                    {
                        "wall_s": 0.42,
                        "boot_s": 1.1,
                        "fresh_tokens": 1200,
                        "cached_tokens": 300,
                        "usd_per_query": 0.0008,
                    },
                )

            def submit(self, *, timeout_s: float | None = None) -> FakeRun:
                submitted.append(("remote", self.sql, timeout_s))
                tbl = pa.table({"account_id": [201]})
                return FakeRun(
                    tbl,
                    {
                        "regions": [
                            {"wall_s": 0.25, "boot_s": 0.0, "fresh_tokens": 500, "cached_tokens": 100, "usd_per_query": 0.0003},
                            {"wall_s": 0.15, "boot_s": 0.0, "fresh_tokens": 250, "cached_tokens": 50, "usd_per_query": 0.0002},
                        ]
                    },
                )

        class FakeSession:
            def __init__(self, *, config: FakeEngineConfig, endpoint: str | None = None):
                self.config = config
                self.endpoint = endpoint
                self.closed = False

            def attach(self, name: str, source: FakeADBC) -> None:
                attached.append((name, source))

            def sql(self, text: str, dialect: str = "snowflake") -> FakeQuery:
                if "FAIL_SECRET" in text:
                    raise RuntimeError("connect failed for postgresql://analyst_ro:super_secret_pw@127.0.0.1/asbench_saas")
                return FakeQuery(text, dialect, self.endpoint)

            def close(self) -> None:
                self.closed = True

        fake_mod = types.ModuleType("quail")
        fake_mod.ADBC = FakeADBC  # type: ignore[attr-defined]
        fake_mod.EngineConfig = FakeEngineConfig  # type: ignore[attr-defined]
        fake_mod.Session = FakeSession  # type: ignore[attr-defined]

        with patch.dict(sys.modules, {"quail": fake_mod}):
            eng = QuailEngine(
                pg_dsn="host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=super_secret_pw",
                catalog="pg",
                adbc_driver="postgresql",
            )
            try:
                exp = eng.execute_readonly("EXPLAIN SELECT message_id FROM pg.revops.deal_communications;")
                self.assertIsNone(exp.error)
                self.assertEqual(exp.columns, ["QUERY PLAN"])
                self.assertTrue(any("DatabaseScanExec" in row[0] for row in exp.rows))

                res = eng.execute_readonly(
                    "SELECT account_id, has_cap FROM pg.revops.deal_communications WHERE AI.IF(PROMPT('Exec? {0}', body));",
                    max_rows=2,
                )
                self.assertIsNone(res.error)
                self.assertEqual(res.columns, ["account_id", "has_cap"])
                self.assertEqual(res.row_count, 2)
                self.assertTrue(res.truncated)
                self.assertEqual(res.rows, [(101, True), (102, False)])

                err = eng.execute_readonly("SELECT FAIL_SECRET FROM pg.revops.deal_communications")
                self.assertIsNotNone(err.error)
                self.assertNotIn("super_secret_pw", err.error or "")
                self.assertIn("[REDACTED]", err.error or "")

                qm = eng.quail_metrics()
                self.assertEqual(qm["quail_queries"], 1)
                self.assertEqual(qm["fresh_tokens"], 1200)
                self.assertEqual(qm["cached_tokens"], 300)
                self.assertAlmostEqual(qm["ai_wall_s"], 0.42, places=3)
            finally:
                eng.close()

            self.assertEqual(len(attached), 1)
            self.assertEqual(attached[0][0], "pg")
            self.assertEqual(attached[0][1].driver, "postgresql")
            self.assertEqual(
                attached[0][1].uri,
                "postgresql://analyst_ro:super_secret_pw@127.0.0.1/asbench_saas",
            )

            remote_eng = QuailEngine(
                endpoint="grpc://127.0.0.1:50051",
                adbc_profile_uri="profile://asbench.toml",
                catalog="warehouse",
                dialect="bq",
            )
            try:
                r2 = remote_eng.execute_readonly(
                    "SELECT account_id FROM warehouse.prod.dim_accounts",
                    timeout_s=45.0,
                )
                self.assertIsNone(r2.error)
                self.assertEqual(r2.rows, [(201,)])
                qm2 = remote_eng.quail_metrics()
                self.assertEqual(qm2["fresh_tokens"], 750)
                self.assertEqual(qm2["cached_tokens"], 150)
                self.assertAlmostEqual(qm2["ai_wall_s"], 0.40, places=3)
            finally:
                remote_eng.close()

            self.assertEqual(attached[1][0], "warehouse")
            self.assertIsNone(attached[1][1].driver)
            self.assertEqual(attached[1][1].uri, "profile://asbench.toml")
            self.assertEqual(submitted[-1][0], "remote")
            self.assertEqual(submitted[-1][2], 45.0)


class TestShift2_2060Catalog(unittest.TestCase):
    def test_11_2060_tasks_across_all_5_tracks_with_cow_bases_and_zero_spoilers(self) -> None:
        cfg = WorldConfig.from_seed(42)
        eng = PostgresEngine("host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw")
        try:
            tasks = compile_shift2_2060_tasks(cfg, eng)
        finally:
            eng.close()

        self.assertEqual(len(tasks), 11)
        self.assertEqual(len({t.task_id for t in tasks}), 11)
        self.assertEqual(len(SHIFT2_2060_TASK_CARDS), 11)

        by_track: dict[str, list[TaskSpec]] = {tr: [] for tr in SHIFT2_TRACKS}
        for t in tasks:
            self.assertIn(t.track, by_track)
            by_track[t.track].append(t)
        for tr, items in by_track.items():
            self.assertGreaterEqual(len(items), 1, f"Track {tr} must have >=1 2060 task")

        rw_tasks = [t for t in tasks if t.writable]
        self.assertEqual(len(rw_tasks), 4, f"Expected 4 writable CoW 2060 tasks, got {[t.task_id for t in rw_tasks]}")
        for t in rw_tasks:
            self.assertTrue(bool(t.cow_base_dir), f"Writable 2060 task {t.task_id} must set cow_base_dir")

        banned = [
            "use subagent",
            "run subagent",
            "do not use regex",
            "sample ratio mismatch",
            "dark pattern",
        ]
        for t in tasks:
            self.assertEqual(t.shift, 2)
            self.assertIn(t.task_id, SHIFT2_2060_TASK_CARDS, f"Missing 2060 task card for {t.task_id}")
            low = t.prompt.lower()
            for phrase in banned:
                self.assertNotIn(phrase, low, f"Banned spoiler {phrase!r} found in {t.task_id}")


if __name__ == "__main__":
    unittest.main()
