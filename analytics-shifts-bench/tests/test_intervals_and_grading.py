"""Unit and integration tests for SQL interval union metering, read-only proxy, and grading."""

from __future__ import annotations

import re
import unittest
import uuid

from analytics_bench.engines.base import merge_intervals_seconds
from analytics_bench.engines.postgres import (
    DEFAULT_COW_BASE_DIR,
    PostgresCoWBrancher,
    PostgresEngine,
    clone_postgres_db,
    drop_postgres_db,
    reflink_cow_available,
)
from analytics_bench.harness.bash_env import BashWorkspace
from analytics_bench.harness.sql_proxy import MeteredSqlProxy
from analytics_bench.tasks.spec import (
    FieldSpec,
    PostconditionSpec,
    TaskSpec,
    grade_answer,
    grade_postconditions,
)
from analytics_bench.tasks.governance import compile_shift1e_governance_tasks
from analytics_bench.tasks.shift1 import compile_shift1_tasks
from analytics_bench.tasks.shift1c_hard_sql import compile_shift1c_hard_tasks
from analytics_bench.tasks.writes import build_write_oltp_tasks
from analytics_bench.world.config import OBJECTION_THEMES, WorldConfig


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

    def test_str_set_field_formats(self) -> None:
        task = TaskSpec(
            task_id="t_set",
            track="shift1b_consensus",
            shift=1,
            title="test str_set",
            prompt="test",
            oracle_sql="SELECT 1",
            oracle_sql_seconds=0.01,
            fields={"affected_slice": FieldSpec("str_set", ["EU", "Safari"])},
        )
        self.assertTrue(grade_answer(task, {"affected_slice": ["safari", "EU"]}).passed)
        self.assertTrue(grade_answer(task, {"affected_slice": {"region": "EU", "browser": "Safari"}}).passed)
        self.assertTrue(grade_answer(task, {"affected_slice": "EU + Safari"}).passed)
        self.assertFalse(grade_answer(task, {"affected_slice": ["NA", "Safari"]}).passed)
        self.assertFalse(grade_answer(task, {"affected_slice": ["EU"]}).passed)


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
            self.assertGreater(m["sum_sq_query_s2"], 0.30)
            self.assertLess(m["sum_sq_query_s2"], 0.80)

            # Verify read-only enforcement
            ro_out = ws.run_bash('sql "CREATE TABLE prod.evil (x int)"')
            self.assertNotEqual(ro_out["exit_code"], 0)
            self.assertIn("read-only", str(ro_out["output"]).lower())
        finally:
            ws.cleanup()
            proxy.stop()
            engine.close()


class TestNaturalTextLeakGuards(unittest.TestCase):
    def test_objection_themes_no_brackets_and_disjoint(self) -> None:
        patterns = {
            "sso_audit_compliance": re.compile(r"(saml|okta|scim|audit log|audit trail|soc2)", re.I),
            "pricing_predictability": re.compile(r"(overage|flat-rate|flat-fee|consumption|budget|surcharge|metering)", re.I),
            "warehouse_connector_gap": re.compile(r"(sap |iceberg|exadata|clickhouse|snowflake|hana|connector)", re.I),
            "migration_bandwidth": re.compile(r"(bandwidth|headcount|hiring freeze|staff|sprint capacity|reassigned|spare cycles)", re.I),
            "competitor_incumbent": re.compile(r"(incumbent|early-termination|dual-run|exclusivity|entrenched)", re.I),
        }
        for key, _label, snippets in OBJECTION_THEMES:
            self.assertGreaterEqual(len(snippets), 10)
            for s in snippets:
                self.assertNotIn("[", s)
                self.assertNotIn("]", s)
                matched = [k for k, pat in patterns.items() if pat.search(s)]
                self.assertEqual(matched, [key], f"Snippet leaked/misclassified: {s!r} -> {matched}")

    def test_slack_and_transcript_realism_in_db(self) -> None:
        dsn = "host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw"
        engine = PostgresEngine(dsn)
        try:
            slack_cnt = int(engine.execute_readonly("SELECT COUNT(*) FROM ops.slack_messages").rows[0][0])
            self.assertGreaterEqual(slack_cnt, 15_000)
            sample = str(engine.execute_readonly("SELECT transcript FROM gtm.call_transcripts WHERE deal_outcome = 'closed_lost' LIMIT 1").rows[0][0])
            self.assertIn("Prospect (", sample)
            self.assertNotIn("[", sample)
        finally:
            engine.close()


class TestReflinkCoWBranching(unittest.TestCase):
    def test_cow_branch_fast_isolated_and_full_scale(self) -> None:
        if not reflink_cow_available(DEFAULT_COW_BASE_DIR):
            self.skipTest("Block-level reflink CoW base not initialized on this host")
        brancher = PostgresCoWBrancher(base_dir=DEFAULT_COW_BASE_DIR)
        h1 = brancher.create_branch(db_name="asbench_saas")
        h2 = brancher.create_branch(db_name="asbench_saas")
        try:
            self.assertLess(h1.branch_ms, 1500.0)
            self.assertLess(h2.branch_ms, 1500.0)
            e1 = PostgresEngine(h1.dsn, default_timeout_s=30.0)
            e2 = PostgresEngine(h2.dsn, default_timeout_s=30.0)
            try:
                # Verify ZERO file-level copy-up on O_RDWR EXPLAIN (OverlayFS bug took 5-13s!)
                exp = e1.execute_readonly(
                    "EXPLAIN SELECT COUNT(*)::int FROM prod.fct_product_events "
                    "WHERE (payload_json::jsonb)->>'sdk' = 'py-2.5' AND latency_ms >= 2000"
                )
                self.assertIsNone(exp.error)
                self.assertLess((exp.t_end - exp.t_start) * 1000.0, 250.0)

                ev_cnt = int(e1.execute_readonly("SELECT COUNT(*) FROM prod.fct_product_events").rows[0][0])
                self.assertGreater(ev_cnt, 10_000_000)
                r = e1.execute_readwrite(
                    "BEGIN; UPDATE ops.remediation_queue SET status = 'applied' WHERE remediation_id = 1; COMMIT;"
                )
                self.assertIsNone(r.error)
                s1 = e1.execute_readonly("SELECT status FROM ops.remediation_queue WHERE remediation_id = 1").rows[0][0]
                s2 = e2.execute_readonly("SELECT status FROM ops.remediation_queue WHERE remediation_id = 1").rows[0][0]
                self.assertEqual(s1, "applied")
                self.assertEqual(s2, "pending")
            finally:
                e1.close()
                e2.close()
        finally:
            brancher.drop_branch(h1)
            brancher.drop_branch(h2)

    def test_all_8_write_oracles_execute_and_pass_postconditions(self) -> None:
        if not reflink_cow_available(DEFAULT_COW_BASE_DIR):
            self.skipTest("Block-level reflink CoW base not initialized on this host")
        cfg = WorldConfig.from_seed(42)
        brancher = PostgresCoWBrancher(base_dir=DEFAULT_COW_BASE_DIR)
        hc = brancher.create_branch(db_name=cfg.db_name, branch_id="ut_compile_oracles")
        try:
            ec = PostgresEngine(hc.dsn, default_timeout_s=60.0)
            rw_tasks = build_write_oltp_tasks(cfg, ec)
            ec.close()
        finally:
            brancher.drop_branch(hc)

        self.assertEqual(len(rw_tasks), 8)
        for task in rw_tasks:
            self.assertFalse(
                task.oracle_sql.lstrip().startswith("--"),
                f"{task.task_id} still has a placeholder comment oracle_sql",
            )
            h = brancher.create_branch(db_name=cfg.db_name, branch_id=f"ut_orc_{task.task_id[:12]}")
            try:
                eng = PostgresEngine(h.dsn, default_timeout_s=120.0)
                try:
                    res = eng.execute_readwrite(task.oracle_sql, timeout_s=120.0)
                    self.assertIsNone(res.error, f"{task.task_id} oracle_sql failed: {res.error}")
                    ans = dict(zip(res.columns, res.rows[0])) if (res.rows and res.columns) else None
                    grade = grade_postconditions(task, ans, eng)
                    self.assertTrue(
                        grade.passed,
                        f"{task.task_id} oracle_sql failed postconditions: {grade.field_results}",
                    )
                finally:
                    eng.close()
            finally:
                brancher.drop_branch(h)

    def test_all_5_governance_oracles_fail_prefix_and_pass_postfix(self) -> None:
        if not reflink_cow_available(DEFAULT_COW_BASE_DIR):
            self.skipTest("Block-level reflink CoW base not initialized on this host")
        from analytics_bench.tasks.spec import grade_answer
        from analytics_bench.world.governance_seed import OBO_PASSWORD, OBO_USER

        cfg = WorldConfig.from_seed(42)
        ro = PostgresEngine(f"host=127.0.0.1 dbname={cfg.db_name} user=analyst_ro password=asbench_readonly_pw")
        try:
            gov_tasks = compile_shift1e_governance_tasks(cfg, ro)
        finally:
            ro.close()
        self.assertEqual(len(gov_tasks), 5)

        brancher = PostgresCoWBrancher(base_dir=DEFAULT_COW_BASE_DIR)
        for task in gov_tasks:
            if task.writable:
                h = brancher.create_branch(
                    db_name=cfg.db_name,
                    user="ubuntu",
                    password="",
                    branch_id=f"ut_gov_{task.task_id[:10]}",
                )
                try:
                    eng = PostgresEngine(h.admin_dsn, default_timeout_s=60.0)
                    try:
                        pre = grade_postconditions(task, task.expected_dict(), eng)
                        self.assertFalse(pre.passed, f"{task.task_id} unexpectedly passed pre-fix")
                        res = eng.execute_readwrite(task.oracle_sql, timeout_s=60.0)
                        self.assertIsNone(res.error, f"{task.task_id} oracle error: {res.error}")
                        post = grade_postconditions(task, task.expected_dict(), eng)
                        self.assertTrue(post.passed, f"{task.task_id} post-fix failed: {post.field_results}")
                    finally:
                        eng.close()
                finally:
                    brancher.drop_branch(h)
            else:
                role_user = task.db_user or OBO_USER
                role_pw = task.db_password if task.db_password is not None else OBO_PASSWORD
                obo = PostgresEngine(
                    f"host=127.0.0.1 dbname={cfg.db_name} user={role_user} password={role_pw}"
                )
                try:
                    if role_user == "user_auditor_bob":
                        denied = obo.execute_readonly(
                            "SELECT COUNT(*) FROM prod.account_contracts", timeout_s=10.0
                        )
                        self.assertIsNotNone(denied.error)
                        self.assertIn("permission denied", denied.error.lower())
                    res = obo.execute_readonly(task.oracle_sql, timeout_s=30.0)
                    self.assertIsNone(res.error, f"{task.task_id} role={role_user} error: {res.error}")
                    ans = dict(zip(task.fields.keys(), res.rows[0]))
                    g = grade_answer(task, ans)
                    self.assertTrue(g.passed, f"{task.task_id} role={role_user} mismatch: {g.field_results}")
                finally:
                    obo.close()


class TestWritableCloneAndPostconditions(unittest.TestCase):
    def test_writable_clone_dml_and_postconditions(self) -> None:
        cfg = WorldConfig.from_seed(42)
        tpl_engine = PostgresEngine(
            f"host=127.0.0.1 dbname={cfg.oltp_template_db} user=analyst_rw password=asbench_readwrite_pw"
        )
        rw_tasks = build_write_oltp_tasks(cfg, tpl_engine)
        tpl_engine.close()
        self.assertEqual(len(rw_tasks), 8)

        clone_db = f"asbench_ut_{uuid.uuid4().hex[:8]}"
        clone_postgres_db("dbname=postgres user=ubuntu", cfg.oltp_template_db, clone_db)
        engine = PostgresEngine(
            f"host=127.0.0.1 dbname={clone_db} user=analyst_rw password=asbench_readwrite_pw"
        )
        proxy = MeteredSqlProxy(engine, allow_writes=True)
        proxy.start()
        ws = BashWorkspace(proxy)
        try:
            # Execute an explicit transaction via `sql`
            res = ws.run_bash(
                'sql "BEGIN; UPDATE ops.remediation_queue SET status = \'applied\' WHERE remediation_id = 1; COMMIT;"'
            )
            self.assertEqual(res["exit_code"], 0)
            task = TaskSpec(
                task_id="ut_rw",
                track="shift1d_writes_oltp",
                shift=1,
                title="unit test rw",
                prompt="test",
                oracle_sql="SELECT 1",
                oracle_sql_seconds=0.01,
                writable=True,
                fields={"ok_count": FieldSpec("int", 1, rel_tol=0.0, abs_tol=0.0)},
                postconditions=[
                    PostconditionSpec(
                        name="one_applied",
                        kind="scalar_eq",
                        sql="SELECT COUNT(*)::int FROM ops.remediation_queue WHERE status = 'applied'",
                        expected=1,
                    ),
                    PostconditionSpec(
                        name="no_bad_status",
                        kind="zero_rows",
                        sql="SELECT 1 FROM ops.remediation_queue WHERE status NOT IN ('pending', 'applied')",
                    ),
                ],
            )
            grade = grade_postconditions(task, {"ok_count": 1}, engine)
            self.assertTrue(grade.passed, grade.field_results)

            # Verify scalar_eq safely returns False (no TypeError) when SQL returns NULL
            null_task = TaskSpec(
                task_id="ut_rw_null",
                track="shift1d_writes_oltp",
                shift=1,
                title="unit test rw null scalar",
                prompt="test",
                oracle_sql="SELECT 1",
                oracle_sql_seconds=0.01,
                writable=True,
                fields={},
                postconditions=[
                    PostconditionSpec(
                        name="null_sum",
                        kind="scalar_eq",
                        sql="SELECT NULL::numeric",
                        expected=100.0,
                    ),
                ],
            )
            null_grade = grade_postconditions(null_task, None, engine)
            self.assertFalse(null_grade.passed)
            self.assertFalse(null_grade.field_results["db:null_sum"]["ok"])

            # Verify exact integer scalar_eq rejects off-by-220 counts (no accidental 0.1% rel_tol)
            int_exact_task = TaskSpec(
                task_id="ut_rw_int_exact",
                track="shift1d_writes_oltp",
                shift=1,
                title="unit test rw int exact",
                prompt="test",
                oracle_sql="SELECT 1",
                oracle_sql_seconds=0.01,
                writable=True,
                fields={},
                postconditions=[
                    PostconditionSpec(
                        name="large_count_mismatch",
                        kind="scalar_eq",
                        sql="SELECT 613147::int",
                        expected=613367,
                    ),
                    PostconditionSpec(
                        name="large_count_exact",
                        kind="scalar_eq",
                        sql="SELECT 613367::int",
                        expected=613367,
                    ),
                    PostconditionSpec(
                        name="float_with_default_tol",
                        kind="scalar_eq",
                        sql="SELECT 1000.005::numeric",
                        expected=1000.0,
                    ),
                ],
            )
            int_grade = grade_postconditions(int_exact_task, None, engine)
            self.assertFalse(int_grade.passed)
            self.assertFalse(int_grade.field_results["db:large_count_mismatch"]["ok"])
            self.assertTrue(int_grade.field_results["db:large_count_exact"]["ok"])
            self.assertTrue(int_grade.field_results["db:float_with_default_tol"]["ok"])
        finally:
            ws.cleanup()
            proxy.stop()
            engine.close()
            drop_postgres_db("dbname=postgres user=ubuntu", clone_db)


class TestPromptRealismAndForumReferences(unittest.TestCase):
    def test_all_30_tasks_have_forum_refs_and_no_overspec_spoilers(self) -> None:
        cfg = WorldConfig.from_seed(42)
        eng_read = PostgresEngine(
            "host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw"
        )
        eng_write = PostgresEngine(
            f"host=127.0.0.1 dbname={cfg.oltp_template_db} user=analyst_rw password=asbench_readwrite_pw"
        )
        try:
            tasks = (
                compile_shift1_tasks(cfg, eng_read)
                + compile_shift1c_hard_tasks(cfg, eng_read)
                + build_write_oltp_tasks(cfg, eng_write)
            )
            self.assertEqual(len(tasks), 30)
            for t in tasks:
                self.assertEqual(t.shift, 1, f"Expected shift=1 on {t.task_id}, got {t.shift}")
            gov_tasks = compile_shift1e_governance_tasks(cfg, eng_read)
            self.assertEqual(len(gov_tasks), 5)
            for gt in gov_tasks:
                self.assertEqual(gt.shift, 1)
                self.assertEqual(gt.track, "shift1e_governance")
                fr = gt.metadata.get("forum_reference")
                self.assertIsInstance(fr, dict, f"Missing forum_reference on {gt.task_id}")
                self.assertTrue(str(fr.get("url", "")).startswith("https://"))
                self.assertTrue(fr.get("title") and fr.get("excerpt"))
                # Governance prompts must be concise (realistic human ask) and must not spoil Postgres recipes or anti-cheat rules
                self.assertLessEqual(
                    len(gt.prompt),
                    650,
                    f"Governance prompt too verbose ({len(gt.prompt)} chars) on {gt.task_id}",
                )
                low = gt.prompt.lower()
                for spoiler in (
                    "security_invoker",
                    "security_barrier",
                    "force row level security",
                    "as restrictive",
                    "noinherit",
                    "bypassrls",
                    "initplan",
                    "without deleting",
                    "without granting",
                    "do not manually",
                    "set role",
                    "i have access to",
                    "dedup",
                    "true august",
                ):
                    self.assertNotIn(spoiler, low, f"Governance spoiler {spoiler!r} leaked into {gt.task_id}")
                if not gt.writable:
                    self.assertIsNone(
                        re.search(r"\b(prod|staging|ops|raw|legacy|gtm)\.[a-z_]+", low),
                        f"Schema-qualified table name leaked into RO governance task {gt.task_id}: {gt.prompt}",
                    )
            banned_phrases = [
                "without modifying",
                "without mutating",
                "check table comments",
                "check table documentation",
                "check internal ops",
                "is_mix_shift",
                "semantic layer",
                "#finance",
                "ops.slack_messages",
                "context/",
                "excluding internal",
                "non-internal",
                "non-sandbox",
                "which region and browser",
                "by sdk",
                "which sdk",
                "scd type 2",
                "dedup",
                "unique `api_call`",
                "distinct product events",
                "true august",
            ]
            for task in tasks:
                fr = task.metadata.get("forum_reference")
                self.assertIsInstance(fr, dict, f"Missing forum_reference on {task.task_id}")
                self.assertTrue(fr.get("title"), f"Empty forum title on {task.task_id}")
                self.assertTrue(fr.get("excerpt"), f"Empty forum excerpt on {task.task_id}")
                self.assertTrue(
                    str(fr.get("url", "")).startswith("https://"),
                    f"Invalid forum url on {task.task_id}: {fr}",
                )
                lower_prompt = task.prompt.lower()
                for phrase in banned_phrases:
                    self.assertNotIn(
                        phrase,
                        lower_prompt,
                        f"Overspecified phrase {phrase!r} leaked into {task.task_id}",
                    )
                if task.task_id != "rw_dba_index_and_sla_optimization":
                    self.assertNotIn(
                        "payload_json",
                        lower_prompt,
                        f"Schema spoiler 'payload_json' leaked into {task.task_id}",
                    )
                    self.assertIsNone(
                        re.search(r"\b(prod|staging|ops|raw|legacy|gtm)\.[a-z_]+", lower_prompt),
                        f"Schema-qualified table name leaked into {task.task_id}: {task.prompt}",
                    )
        finally:
            eng_read.close()
            eng_write.close()


if __name__ == "__main__":
    unittest.main()
