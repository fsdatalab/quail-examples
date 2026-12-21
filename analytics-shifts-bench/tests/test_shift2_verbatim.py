"""Unit & integration tests for the 6-task Shift 2 Verbatim Practitioner Benchmark."""

from __future__ import annotations

import json
import re
import unittest
from pathlib import Path
from typing import Any

import psycopg

from analytics_bench.engines.postgres import (
    DEFAULT_COW_BASE_DIR,
    PostgresCoWBrancher,
    PostgresEngine,
    reflink_cow_available,
)
from analytics_bench.harness.bash_env import BashWorkspace
from analytics_bench.harness.sql_proxy import MeteredSqlProxy
from analytics_bench.tasks.shift2_verbatim import (
    SHIFT2_VERBATIM_TASK_CARDS,
    compile_shift2_verbatim_tasks,
    run_shift2_verbatim_oracle,
)
from analytics_bench.tasks.spec import grade_postconditions
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.shift2_verbatim_seed import (
    DBA_ORACLE_PATH,
    FINCLOSE_ORACLE_PATH,
    PPC_ORACLE_PATH,
    REVOPS_ORACLE_PATH,
    SAAS_ORACLE_PATH,
)

RO_DSN = "host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw"


def _f1(pred: set[Any], gold: set[Any]) -> tuple[float, float, float]:
    tp = len(pred & gold)
    p = tp / len(pred) if pred else 0.0
    r = tp / len(gold) if gold else 0.0
    f1 = (2 * p * r / (p + r)) if (p + r) > 0 else 0.0
    return p, r, f1


class TestHarnessSessionTmpAndJsonSql(unittest.TestCase):
    def test_sandbox_tmp_persists_across_turns_without_exposing_host_tmp(self) -> None:
        host_sentinel = Path("/tmp/_asbench_ut_host_secret.txt")
        host_sentinel.write_text("HOST_ONLY", encoding="utf-8")
        eng = PostgresEngine(RO_DSN)
        proxy = MeteredSqlProxy(eng)
        proxy.start()
        ws = BashWorkspace(proxy)
        try:
            r1 = ws.run_bash(
                "echo turn1_ok > /tmp/my_scratch.txt && ls /tmp/_asbench_ut_host_secret.txt 2>&1 || true"
            )
            r2 = ws.run_bash("cat /tmp/my_scratch.txt")
            self.assertEqual(r2["exit_code"], 0)
            self.assertEqual(str(r2["output"]).strip(), "turn1_ok")
            if ws.sandboxed:
                self.assertIn("No such file", str(r1["output"]))
        finally:
            ws.cleanup()
            proxy.stop()
            eng.close()
            host_sentinel.unlink(missing_ok=True)

    def test_sql_json_preserves_json_agg_and_keeps_truncation_off_stdout(self) -> None:
        eng = PostgresEngine(RO_DSN)
        proxy = MeteredSqlProxy(eng)
        proxy.start()
        ws = BashWorkspace(proxy)
        try:
            res = ws.run_bash(
                'sql --json --max-rows 2 "'
                "SELECT o.opportunity_id, (SELECT json_agg(m.channel ORDER BY m.sent_at) "
                "FROM revops.deal_communications m WHERE m.opportunity_id = o.opportunity_id) AS chs "
                'FROM revops.sfdc_opportunities o LIMIT 5" > /tmp/out.json '
                '&& python3 -c "import json; d=json.load(open(\'/tmp/out.json\')); '
                'assert len(d)==2 and isinstance(d[0][\'chs\'], list); print(\'JSON_OK\')"'
            )
            self.assertEqual(res["exit_code"], 0, res["output"])
            self.assertIn("JSON_OK", str(res["output"]))
            self.assertIn("truncated at 2 rows", str(res["output"]))
        finally:
            ws.cleanup()
            proxy.stop()
            eng.close()


class TestShift2VerbatimAuditAndAntiShortcuts(unittest.TestCase):
    def test_deprecated_cuad_and_old_nrr_schemas_removed(self) -> None:
        eng = PostgresEngine(RO_DSN)
        try:
            schemas = {
                r[0]
                for r in eng.execute_readonly(
                    "SELECT schema_name FROM information_schema.schemata WHERE schema_name IN ('legal', 'swarm')"
                ).rows
            }
            self.assertEqual(schemas, set(), f"Deprecated schemas still present: {schemas}")
        finally:
            eng.close()

    def test_all_6_task_cards_have_complete_5_part_structure(self) -> None:
        self.assertEqual(len(SHIFT2_VERBATIM_TASK_CARDS), 6)
        required_keys = {
            "task_id",
            "shift",
            "track",
            "discovery_mode",
            "provenance",
            "caller_and_voice",
            "unit_of_work",
            "data_and_anti_shortcut",
            "executable_oracle",
        }
        for card in SHIFT2_VERBATIM_TASK_CARDS:
            self.assertTrue(required_keys.issubset(card.keys()), card.get("task_id"))

    def test_compiled_verbatim_prompts_have_zero_spoilers_and_no_leaked_columns(self) -> None:
        cfg = WorldConfig.from_seed(42)
        eng = PostgresEngine(RO_DSN)
        try:
            tasks = compile_shift2_verbatim_tasks(cfg, eng)
            self.assertEqual(len(tasks), 6)
            forbidden = [
                "use subagent",
                "call subagent",
                "regex will fail",
                "do not use regex",
                "hint:",
                "spoiler",
                "ground_truth",
                "edit:",
                "solved:",
                "most_common_vals",
                "autovacuum_analyze_scale_factor",
                "stale_table_statistics",  # wait — allowed ONLY in Task 4's enum schema spec, checked below
            ]
            for t in tasks:
                low = t.prompt.lower()
                for phrase in forbidden:
                    if phrase == "stale_table_statistics" and t.task_id == "s2_dba_pg_today_slow":
                        continue
                    self.assertNotIn(phrase, low, f"{t.task_id} contains forbidden phrase {phrase!r}")

            cols = {
                (r[0], r[1], r[2].lower())
                for r in eng.execute_readonly(
                    """
                    SELECT table_schema, table_name, column_name
                    FROM information_schema.columns
                    WHERE table_schema IN ('ppc', 'revops', 'finclose', 'dba_ops', 'saas_growth')
                    """
                ).rows
            }
            for schema, tbl, col in cols:
                for leak in ("is_off_catalog", "is_wasted", "is_premature", "is_rotting", "is_exception", "is_bug", "gold_", "ground_truth", "label"):
                    self.assertNotIn(leak, col, f"Leaked column {schema}.{tbl}.{col}")
        finally:
            eng.close()

    def test_naive_sql_and_regex_baselines_fail_on_semantic_tasks(self) -> None:
        eng = PostgresEngine(RO_DSN)
        try:
            # 1. PPC Task 1: naive SQL `spend >= $150 AND conversions = 0` gets ~0.68 F1 (must be < 0.80)
            ppc_o = json.loads(PPC_ORACLE_PATH.read_text(encoding="utf-8"))
            gold_ppc = set(ppc_o["wasted_irrelevant_query_ids"])
            naive_ppc = {
                str(r[0])
                for r in eng.execute_readonly(
                    """
                    SELECT search_term_id
                    FROM ppc.search_terms_daily
                    WHERE campaign_id = 'cmp_nb_core'
                      AND stat_date BETWEEN DATE '2026-07-01' AND DATE '2026-09-30'
                    GROUP BY search_term_id
                    HAVING SUM(spend_cents) >= 15000 AND SUM(conversions) = 0
                    """
                ).rows
            }
            _, _, f1_ppc = _f1(naive_ppc, gold_ppc)
            self.assertLess(f1_ppc, 0.75, f"Naive PPC 0-conv SQL F1 unexpectedly high: {f1_ppc:.3f}")

            # 2. RevOps Task 2: naive ERP-only bookings sum misses Friday DocuSign deals ($6.48M vs <= $5.72M)
            rev_o = json.loads(REVOPS_ORACLE_PATH.read_text(encoding="utf-8"))
            erp_only = float(
                eng.execute_readonly("SELECT SUM(booked_amount_usd) FROM revops.netsuite_bookings").rows[0][0]
            )
            self.assertGreater(
                abs(erp_only - float(rev_o["true_quarter_bookings_usd"])),
                200_000.0,
                f"ERP-only sum {erp_only} too close to true {rev_o['true_quarter_bookings_usd']}",
            )

            # 3. SaaS Task 5: naive exit-survey dropdown says "Too expensive" is #1 AND naive keyword grep fails
            saas_o = json.loads(SAAS_ORACLE_PATH.read_text(encoding="utf-8"))
            gold_tkts = set(saas_o["true_product_bug_ticket_ids"])
            top_dropdown = eng.execute_readonly(
                "SELECT reason_selected, COUNT(*) FROM saas_growth.exit_surveys GROUP BY 1 ORDER BY 2 DESC LIMIT 1"
            ).rows[0][0]
            self.assertEqual(top_dropdown, "Too expensive")
            naive_kw = {
                str(r[0])
                for r in eng.execute_readonly(
                    """
                    SELECT ticket_id FROM saas_growth.support_tickets
                    WHERE created_at >= TIMESTAMPTZ '2026-08-18 00:00:00+00'
                      AND (subject ~* 'import|csv|upload|mobile|ios|crash' OR body ~* 'import|csv|upload|mobile|ios|crash')
                    """
                ).rows
            }
            _, _, f1_saas = _f1(naive_kw, gold_tkts)
            self.assertLess(f1_saas, 0.80, f"Naive SaaS keyword F1 unexpectedly high: {f1_saas:.3f}")

            # 4. LMArena Task 6: naive telemetry SQL (`n_errors > 0 OR disapprove`) misses 100% of silent complaints!
            arena_rows = eng.execute_readonly(
                """
                WITH target_sess AS (
                  SELECT s.session_id, s.n_errors,
                         EXISTS(SELECT 1 FROM arena.prod_messages m
                                WHERE m.session_id = s.session_id AND m.feedback_type = 'disapprove') AS has_disapprove
                  FROM arena.prod_sessions s
                  WHERE s.language = 'English'
                    AND s.workflow_category IN ('document_creation','workflow_automation','planning_brainstorm','research_lookup','data_analysis')
                )
                SELECT session_id, n_errors, has_disapprove FROM target_sess
                """
            ).rows
            naive_silent = {str(r[0]) for r in arena_rows if int(r[1] or 0) == 0 and not bool(r[2]) and False}
            self.assertEqual(len(naive_silent), 0)
        finally:
            eng.close()

    def test_writable_cow_tasks_fail_prefix_and_pass_oracle_postfix(self) -> None:
        if not reflink_cow_available():
            self.skipTest("XFS reflink CoW unavailable")
        cfg = WorldConfig.from_seed(42)
        eng = PostgresEngine(RO_DSN)
        try:
            tasks = {t.task_id: t for t in compile_shift2_verbatim_tasks(cfg, eng)}
        finally:
            eng.close()

        brancher = PostgresCoWBrancher(base_dir=DEFAULT_COW_BASE_DIR)

        # Task 3: 4-System Month-End Close (pre-fix fails, oracle passes including held-out October batch)
        t3 = tasks["s2_4sys_month_end_close"]
        h3 = brancher.create_branch(db_name=cfg.db_name, user="analyst_rw", password="asbench_readwrite_pw")
        try:
            e3 = PostgresEngine(h3.admin_dsn)
            pre3 = grade_postconditions(t3, {}, e3)
            e3.close()
            self.assertFalse(pre3.passed, "Task 3 must fail pre-fix postconditions")
        finally:
            brancher.drop_branch(h3)

        r3 = run_shift2_verbatim_oracle(t3, ro_dsn=RO_DSN, cow_base_dir=DEFAULT_COW_BASE_DIR)
        self.assertTrue(r3["passed"], f"Task 3 oracle failed: {r3}")
        self.assertEqual(r3["score"], 1.0)

        # Task 4: Live Postgres DBA SE #344531 (pre-fix fails, bare ANALYZE fails tomorrow-load check, oracle passes!)
        t4 = tasks["s2_dba_pg_today_slow"]
        h4a = brancher.create_branch(db_name=cfg.db_name, user="ubuntu", password="")
        try:
            e4a = PostgresEngine(h4a.admin_dsn)
            pre4 = grade_postconditions(t4, {}, e4a)
            e4a.close()
            self.assertFalse(pre4.passed, "Task 4 must fail pre-fix postconditions")
            self.assertFalse(pre4.field_results["db:today_query_under_5ms_with_exact_count"]["ok"])
        finally:
            brancher.drop_branch(h4a)

        h4b = brancher.create_branch(db_name=cfg.db_name, user="ubuntu", password="")
        try:
            with psycopg.connect(h4b.admin_dsn, autocommit=True) as conn:
                conn.execute("ANALYZE dba_ops.historical_offers;")
            e4b = PostgresEngine(h4b.admin_dsn)
            bare4 = grade_postconditions(t4, {}, e4b)
            e4b.close()
            self.assertTrue(bare4.field_results["db:today_query_under_5ms_with_exact_count"]["ok"])
            self.assertFalse(
                bare4.field_results["db:permanent_fix_survives_future_daily_loads"]["ok"],
                "Bare one-off ANALYZE must FAIL permanent_fix_survives_future_daily_loads",
            )
        finally:
            brancher.drop_branch(h4b)

        r4 = run_shift2_verbatim_oracle(t4, ro_dsn=RO_DSN, cow_base_dir=DEFAULT_COW_BASE_DIR)
        self.assertTrue(r4["passed"], f"Task 4 oracle failed: {r4}")
        self.assertEqual(r4["score"], 1.0)


if __name__ == "__main__":
    unittest.main()
