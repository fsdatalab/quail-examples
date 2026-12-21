"""Unit & integration tests for the Shift 2 Pilot + harness fixes."""

from __future__ import annotations

import json
import re
import unittest
from pathlib import Path
from typing import Any

from analytics_bench.engines.postgres import (
    DEFAULT_COW_BASE_DIR,
    PostgresCoWBrancher,
    PostgresEngine,
    reflink_cow_available,
)
from analytics_bench.harness.bash_env import BashWorkspace
from analytics_bench.harness.sql_proxy import MeteredSqlProxy
from analytics_bench.tasks.shift2_pilot import (
    PILOT_TASK_CARDS,
    compile_shift2_pilot_tasks,
    run_pilot_oracle,
)
from analytics_bench.tasks.spec import grade_postconditions
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.shift2_pilot_seed import (
    CUAD_ORACLE_PATH,
    SWARM_ORACLE_PATH,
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
                "SELECT run_id, (SELECT json_agg(s.seq_num ORDER BY s.seq_num) "
                "FROM swarm.research_spans s WHERE s.run_id = r.run_id) AS seqs "
                'FROM swarm.research_runs r LIMIT 5" > /tmp/out.json '
                '&& python3 -c "import json; d=json.load(open(\'/tmp/out.json\')); '
                'assert len(d)==2 and isinstance(d[0][\'seqs\'], list); print(\'JSON_OK\')"'
            )
            self.assertEqual(res["exit_code"], 0, res["output"])
            self.assertIn("JSON_OK", str(res["output"]))
            self.assertIn("truncated at 2 rows", str(res["output"]))
        finally:
            ws.cleanup()
            proxy.stop()
            eng.close()


class TestShift2PilotCardsAndAntiShortcuts(unittest.TestCase):
    def test_all_6_task_cards_have_complete_5_part_structure(self) -> None:
        self.assertEqual(len(PILOT_TASK_CARDS), 6)
        required_keys = {
            "task_id",
            "status",
            "discovery_mode",
            "provenance",
            "caller_and_voice",
            "unit_of_work",
            "data_and_anti_shortcut",
            "executable_oracle",
        }
        implemented = [c for c in PILOT_TASK_CARDS if c["status"] == "implemented_pilot"]
        proposed = [c for c in PILOT_TASK_CARDS if c["status"] == "proposed_next_wave"]
        self.assertEqual(len(implemented), 4)
        self.assertEqual(len(proposed), 2)
        for card in PILOT_TASK_CARDS:
            self.assertTrue(required_keys.issubset(card.keys()), card.get("task_id"))

    def test_compiled_pilot_tasks_have_zero_spoilers_and_no_leaked_columns(self) -> None:
        cfg = WorldConfig.from_seed(42)
        eng = PostgresEngine(RO_DSN)
        try:
            tasks = compile_shift2_pilot_tasks(cfg, eng)
            self.assertEqual(len(tasks), 4)
            forbidden = [
                "use subagent",
                "call subagent",
                "regex will fail",
                "do not use regex",
                "hint:",
                "spoiler",
                "ground_truth",
                "humans vs",
                "unlike humans",
            ]
            for t in tasks:
                low = t.prompt.lower()
                for phrase in forbidden:
                    self.assertNotIn(phrase, low, f"{t.task_id} contains forbidden phrase {phrase!r}")

            cols = {
                (r[0], r[1], r[2].lower())
                for r in eng.execute_readonly(
                    """
                    SELECT table_schema, table_name, column_name
                    FROM information_schema.columns
                    WHERE (table_schema = 'legal' AND table_name = 'vendor_agreements')
                       OR (table_schema = 'swarm' AND table_name IN ('research_runs', 'research_spans', 'worker_analyses'))
                    """
                ).rows
            }
            for schema, tbl, col in cols:
                for leak in ("is_tfc", "has_tfc", "is_failed", "root_cause", "failure_mode", "is_correct", "gold_", "label"):
                    self.assertNotIn(leak, col, f"Leaked column {schema}.{tbl}.{col}")
        finally:
            eng.close()

    def test_naive_regex_and_plain_sql_baselines_fail_on_pilot_tasks(self) -> None:
        eng = PostgresEngine(RO_DSN)
        try:
            # 1. CUAD TFC regex baseline fails
            cuad_o = json.loads(CUAD_ORACLE_PATH.read_text(encoding="utf-8"))
            gold_cuad = set(cuad_o["q4_tfc_agreement_ids"])
            rows = eng.execute_readonly(
                """
                SELECT agreement_id, agreement_text
                FROM legal.vendor_agreements
                WHERE renewal_date >= DATE '2026-10-01' AND renewal_date <= DATE '2026-12-31'
                """
            ).rows
            pat_tfc = re.compile(r"for\s+convenience|without\s+cause", re.IGNORECASE)
            pred_cuad = {str(r[0]) for r in rows if pat_tfc.search(str(r[1]))}
            _, _, f1_cuad = _f1(pred_cuad, gold_cuad)
            self.assertLess(f1_cuad, 0.65, f"CUAD regex F1 unexpectedly high: {f1_cuad:.3f}")

            # 2. Swarm silent handoff plain-SQL baselines fail
            swarm_o = json.loads(SWARM_ORACLE_PATH.read_text(encoding="utf-8"))
            gold_swarm = set(swarm_o["affected_run_ids"])
            non_ok = {
                str(r[0])
                for r in eng.execute_readonly(
                    "SELECT DISTINCT run_id FROM swarm.research_spans WHERE status <> 'ok'"
                ).rows
            }
            self.assertEqual(len(non_ok), 0)
            one_sided = {
                str(r[0])
                for r in eng.execute_readonly(
                    "SELECT run_id FROM swarm.research_runs WHERE final_verdict IN ('approve_standard', 'decline')"
                ).rows
            }
            _, _, f1_swarm = _f1(one_sided, gold_swarm)
            self.assertLess(f1_swarm, 0.60, f"Swarm verdict shortcut F1 unexpectedly high: {f1_swarm:.3f}")
        finally:
            eng.close()

    def test_task4_multiverse_arbiter_fails_prefix_and_passes_oracle_postfix(self) -> None:
        if not reflink_cow_available():
            self.skipTest("XFS reflink CoW unavailable")
        cfg = WorldConfig.from_seed(42)
        eng = PostgresEngine(RO_DSN)
        try:
            tasks = {t.task_id: t for t in compile_shift2_pilot_tasks(cfg, eng)}
        finally:
            eng.close()
        t4 = tasks["s2p_swarm_multiverse_arbiter_repair"]

        brancher = PostgresCoWBrancher(base_dir=DEFAULT_COW_BASE_DIR)
        handle = brancher.create_branch(db_name="asbench_saas")
        rw_eng = PostgresEngine(handle.admin_dsn)
        try:
            pre = grade_postconditions(t4, None, rw_eng)
            self.assertFalse(pre.passed, "Task 4 should fail pre-fix postconditions")
        finally:
            rw_eng.close()
            brancher.drop_branch(handle)

        oracle_res = run_pilot_oracle(t4, ro_dsn=RO_DSN, cow_base_dir=DEFAULT_COW_BASE_DIR)
        self.assertTrue(oracle_res["passed"], f"Task 4 oracle failed: {oracle_res}")
        self.assertEqual(oracle_res["score"], 1.0)


if __name__ == "__main__":
    unittest.main()
