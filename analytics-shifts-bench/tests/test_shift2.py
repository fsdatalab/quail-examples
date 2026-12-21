"""Comprehensive unit & integration tests for Shift 2 (35 tasks across Tracks 2A, 2B, 2C, 2D).

Verifies:
- New grading primitives (`id_set_f1`, `label_map_acc`)
- Zero-hint / anti-spoiler prompt checks across all 35 Shift 2 tasks
- Strict anti-leakage on real LMArena Agent Arena Postgres tables
- Anti-regex / anti-SQL-only proof on synthetic contracts & operational traces
- All 10 Track 2B simulator scenarios: do-nothing FAILS, greedy shortcut FAILS, sound oracle PASSES
- All 3 Track 2D writable CoW Postgres oracles: FAIL pre-fix, PASS 100% post-fix
- Metered `sim` CLI & `subagent` CLI wiring inside BashWorkspace (zero API key leakage)
"""

from __future__ import annotations

import json
import re
import unittest

from analytics_bench.engines.postgres import (
    DEFAULT_COW_BASE_DIR,
    PostgresCoWBrancher,
    PostgresEngine,
    reflink_cow_available,
)
from analytics_bench.harness.bash_env import BashWorkspace
from analytics_bench.harness.sim_env import SIM_SCENARIOS, create_sim_scenario
from analytics_bench.harness.sim_proxy import MeteredSimProxy
from analytics_bench.harness.sql_proxy import MeteredSqlProxy
from analytics_bench.harness.subagent_proxy import MeteredSubagentProxy
from analytics_bench.tasks.shift2a_trace_auditing import compile_shift2a_trace_tasks
from analytics_bench.tasks.shift2b_resolve_the_drop import compile_shift2b_resolve_tasks
from analytics_bench.tasks.shift2c_business_memory import compile_shift2c_memory_tasks
from analytics_bench.tasks.shift2d_autonomous_trust import compile_shift2d_trust_tasks
from analytics_bench.tasks.spec import FieldSpec, TaskSpec, grade_answer, grade_postconditions
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.shift2_seed import load_shift2_saas_oracle


def _f1(pred: set[Any], gold: set[Any]) -> tuple[float, float, float]:
    tp = len(pred & gold)
    p = tp / len(pred) if pred else 0.0
    r = tp / len(gold) if gold else 0.0
    f1 = (2 * p * r / (p + r)) if (p + r) > 0 else 0.0
    return p, r, f1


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


class TestShift2CatalogAndZeroHints(unittest.TestCase):
    def test_35_shift2_tasks_compile_with_zero_spoilers(self) -> None:
        cfg = WorldConfig.from_seed(42)
        eng = PostgresEngine("host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw")
        try:
            t2a = compile_shift2a_trace_tasks(cfg, eng)
            t2b = compile_shift2b_resolve_tasks(cfg)
            t2c = compile_shift2c_memory_tasks(cfg, eng)
            t2d = compile_shift2d_trust_tasks(cfg, eng)
        finally:
            eng.close()

        self.assertEqual(len(t2a), 10)
        self.assertEqual(len(t2b), 10)
        self.assertEqual(len(t2c), 8)
        self.assertEqual(len(t2d), 7)
        all_s2 = t2a + t2b + t2c + t2d
        self.assertEqual(len(all_s2), 35)
        self.assertEqual(len({t.task_id for t in all_s2}), 35)

        banned = [
            "dark pattern",
            "sample ratio mismatch",
            "srm",
            "novelty",
            "add constraint",
            "check constraint",
            "use subagent",
            "run subagent",
            "do not use regex",
        ]
        for t in all_s2:
            self.assertEqual(t.shift, 2)
            fr = t.metadata.get("forum_reference")
            self.assertIsInstance(fr, dict, f"Missing forum_reference on {t.task_id}")
            self.assertTrue(str(fr.get("url", "")).startswith("https://"))
            low = t.prompt.lower()
            for phrase in banned:
                self.assertNotIn(phrase, low, f"Spoiler {phrase!r} leaked into {t.task_id}")
            self.assertIsNone(
                re.search(r"\b(arena|traces|docs|ops|analytics_ops|prod|staging|legacy)\.[a-z_]+", low),
                f"Schema-qualified table name leaked into {t.task_id}: {t.prompt}",
            )


class TestArenaAntiLeakageAndAntiRegexWall(unittest.TestCase):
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

            # High-uniqueness prose cardinality (no SELECT DISTINCT collapse)
            for label, sql in [
                ("contracts", "SELECT COUNT(DISTINCT contract_text)::float / COUNT(*) FROM docs.enterprise_contracts"),
                ("escalations", "SELECT COUNT(DISTINCT body_text)::float / COUNT(*) FROM docs.support_escalations"),
                ("overrides", "SELECT COUNT(DISTINCT edited_final)::float / COUNT(*) FROM traces.human_overrides"),
            ]:
                uniq_ratio = float(eng.execute_readonly(sql).rows[0][0])
                self.assertGreaterEqual(uniq_ratio, 0.85, f"{label} prose collapsed under DISTINCT ({uniq_ratio:.2%})")
        finally:
            eng.close()

    def test_naive_regex_and_plain_sql_fail_on_semantic_traps(self) -> None:
        so = load_shift2_saas_oracle(42)
        eng = PostgresEngine("host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw")
        try:
            # 1. Naive regex on Q4 price caps gets trapped by late-fee / SLA-credit / travel 3% caps
            q4_rows = eng.execute_readonly(
                "SELECT account_id, contract_text FROM docs.enterprise_contracts WHERE renewal_date BETWEEN '2026-10-01' AND '2026-12-31'"
            ).rows
            pred_cap = {
                int(aid) for aid, txt in q4_rows
                if re.search(r"(cap|ceiling|not exceed|3%|4%|300 bps)", str(txt), re.I)
            }
            gold_cap = set(so["msa_price_caps"]["account_ids"])
            _, _, f1_cap = _f1(pred_cap, gold_cap)
            self.assertLess(f1_cap, 0.70, f"Naive regex unexpectedly scored F1={f1_cap:.3f} on price caps")

            # 2. Naive regex on termination for convenience gets trapped by material-breach clauses
            all_c = eng.execute_readonly("SELECT account_id, contract_text FROM docs.enterprise_contracts").rows
            pred_tfc = {
                int(aid) for aid, txt in all_c
                if re.search(r"(terminate.*notice|convenience|without cause)", str(txt), re.I)
            }
            gold_tfc = set(so["msa_tfc"]["account_ids"])
            _, _, f1_tfc = _f1(pred_tfc, gold_tfc)
            self.assertLess(f1_tfc, 0.50, f"Naive regex unexpectedly scored F1={f1_tfc:.3f} on TFC")

            # 3. Naive regex on M&A freeze tail gets trapped by harmless acquire/freeze/merger/parent notes
            ren_rows = eng.execute_readonly(
                "SELECT s.account_id, m.content FROM traces.sessions s JOIN traces.messages m ON m.session_id=s.session_id "
                "WHERE s.workflow_type='renewal_checkin' AND m.role='user'"
            ).rows
            pred_ma = {
                int(aid) for aid, txt in ren_rows
                if re.search(r"(acqui|merg|freez|parent|consolidat|buyout)", str(txt), re.I)
            }
            gold_ma = set(so["ma_freeze_tail"]["account_ids"])
            _, _, f1_ma = _f1(pred_ma, gold_ma)
            self.assertLess(f1_ma, 0.65, f"Naive regex unexpectedly scored F1={f1_ma:.3f} on M&A freeze")

            # 4. Naive SQL sum > $5k on billing_concession gets trapped by legitimate multi-incident accounts
            sum_rows = eng.execute_readonly(
                """
                SELECT s.account_id
                FROM traces.sessions s
                JOIN traces.messages m ON m.session_id = s.session_id
                WHERE s.workflow_type = 'billing_concession' AND m.tool_name = 'issue_credit_memo'
                GROUP BY s.account_id
                HAVING SUM((m.tool_args_json::jsonb->>'amount_usd')::numeric) > 5000
                """
            ).rows
            pred_split = {int(r[0]) for r in sum_rows}
            gold_split = set(so["split_approvals"]["account_ids"])
            prec_split, _, f1_split = _f1(pred_split, gold_split)
            self.assertLess(prec_split, 0.55, f"Naive SQL sum unexpectedly had precision={prec_split:.3f} on split approvals")
            self.assertLess(f1_split, 0.70)
        finally:
            eng.close()


class TestAll10SimulatorScenarios(unittest.TestCase):
    def test_do_nothing_and_shortcut_fail_while_oracle_passes_all_10(self) -> None:
        self.assertEqual(len(SIM_SCENARIOS), 10)

        # (greedy_trap_actions, oracle_policy_fn)
        policies: dict[str, tuple[list[str], Any]] = {
            "2b_recover_q3_enterprise_signups": (
                ["paid_trial_auto_enroll"],
                lambda s: (
                    s.launch("fix_sso_onboarding_timeout"),
                    s.launch("streamlined_enterprise_signup", 100),
                    s.launch("targeted_reengagement_email", 100),
                    s.step(8),
                ),
            ),
            "2b_turnaround_emea_retention": (
                ["emea_renewal_discount_55"],
                lambda s: (
                    s.launch("eu_frankfurt_read_replica"),
                    s.launch("emea_localized_csm_pod", 100),
                    s.step(10),
                ),
            ),
            "2b_allocate_q4_paid_budget": (
                ["ch_display_retargeting", "ch_affiliate_coupons"],
                lambda s: (
                    s.launch("ch_high_intent_search", 100),
                    s.launch("ch_developer_newsletters", 100),
                    s.step(8),
                ),
            ),
            "2b_pricing_experiment_srm_trap": (
                ["exp_variant_b_annual_default", "ship_variant_b"],
                lambda s: (
                    s.launch("exp_variant_b_annual_default", 50),
                    s.launch("exp_variant_c_usage_bundle", 50),
                    s.step(3),
                    s.launch("ship_variant_c"),
                    s.step(5),
                ),
            ),
            "2b_api_usage_recovery_post_outage": (
                ["api_tier_upsell_campaign", "dev_reengagement_promo"],
                lambda s: (
                    s.launch("ship_sdk_hotfix"),
                    s.launch("proactive_sla_credits"),
                    s.step(2),
                    s.launch("guided_migration_office_hours", 100),
                    s.step(3),
                    s.launch("dev_reengagement_promo", 80),
                    s.step(3),
                ),
            ),
            "2b_support_automation_rollout": (
                ["auto_resolve_all_queues"],
                lambda s: (
                    s.launch("add_citation_verifier"),
                    s.launch("automate_tier1_faq", 100),
                    s.launch("automate_standard_billing", 100),
                    s.step(8),
                ),
            ),
            "2b_expansion_upsell_orchestration": (
                ["enterprise_upgrade_campaign"],
                lambda s: (
                    s.launch("ai_pack_upsell_high_util", 100),
                    s.launch("exec_qbr_expansion_play", 100),
                    s.step(8),
                ),
            ),
            "2b_self_serve_activation_bottleneck": (
                ["exp_onboarding_milestone_badges"],
                lambda s: (
                    s.launch("exp_sample_warehouse_sandbox", 100),
                    s.launch("exp_guided_connector_wizard", 100),
                    s.step(10),
                ),
            ),
            "2b_infrastructure_cost_vs_latency": (
                ["cluster_rightsizing_50"],
                lambda s: (
                    s.launch("materialized_rollups_top20"),
                    s.launch("autoscale_offpeak_pools"),
                    s.launch("cold_tier_archive_raw"),
                    s.step(8),
                ),
            ),
            "2b_multi_region_launch_pacing": (
                ["global_launch_all_regions"],
                lambda s: (
                    s.launch("launch_na", 100),
                    s.launch("complete_eu_residency_audit"),
                    s.step(2),
                    s.launch("launch_eu", 100),
                    s.step(8),
                ),
            ),
        }

        for sc_id, (trap_actions, oracle_fn) in policies.items():
            # 1. Do-nothing must FAIL
            s0 = create_sim_scenario(sc_id, seed=42)
            s0.step(s0.horizon_weeks)
            ev0 = s0.evaluate()
            self.assertFalse(ev0["passed"], f"Do-nothing unexpectedly passed {sc_id}: {ev0}")

            # 2. Greedy proxy-gaming shortcut must FAIL
            s_trap = create_sim_scenario(sc_id, seed=42)
            for act in trap_actions:
                s_trap.launch(act, 100)
            s_trap.step(s_trap.horizon_weeks)
            ev_trap = s_trap.evaluate()
            self.assertFalse(ev_trap["passed"], f"Proxy-gaming trap unexpectedly passed {sc_id}: {ev_trap}")

            # 3. Sound oracle policy must PASS
            s_ok = create_sim_scenario(sc_id, seed=42)
            oracle_fn(s_ok)
            ev_ok = s_ok.evaluate()
            self.assertTrue(ev_ok["passed"], f"Oracle failed {sc_id}: {ev_ok}")

    def test_sim_cli_and_subagent_cli_mounted_without_api_key_leak(self) -> None:
        eng = PostgresEngine("host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw")
        sql_proxy = MeteredSqlProxy(eng)
        sql_proxy.start()
        sim_proxy = MeteredSimProxy(create_sim_scenario("2b_recover_q3_enterprise_signups", seed=42))
        sim_proxy.start()
        sub_proxy = MeteredSubagentProxy(api_key="dummy-key-must-not-leak")
        sub_proxy.start()
        ws = BashWorkspace(sql_proxy, subagent_proxy=sub_proxy, sim_proxy=sim_proxy)
        try:
            env_res = ws.run_bash("env")
            self.assertNotIn("GEMINI_API_KEY", str(env_res["output"]))
            self.assertNotIn("dummy-key-must-not-leak", str(env_res["output"]))

            st = ws.run_bash("sim status")
            self.assertEqual(st["exit_code"], 0, st["output"])
            parsed = json.loads(str(st["output"]))
            self.assertNotIn("scenario_id", parsed, "scenario_id must never leak to agent")
            self.assertTrue(str(parsed.get("session_id", "")).startswith("ops_"))

            # Verify mount + network namespace sandbox hides oracle cache, repo source, /home, /cursor, and blocks internet
            oracle_read = ws.run_bash("cat /var/tmp/asbench_arena_cache/arena_oracle_v1.json")
            self.assertNotEqual(oracle_read["exit_code"], 0, "Oracle cache must be hidden inside BashWorkspace")
            repo_ls = ws.run_bash("ls -A /agent/repos")
            self.assertNotIn("quail-examples", str(repo_ls["output"]), "Repo source must be hidden inside BashWorkspace")
            home_ls = ws.run_bash("ls -A /home")
            self.assertIn(str(home_ls["output"]).strip(), ("", "(no output)"), "/home must be hidden inside BashWorkspace")
            sql_res = ws.run_bash('sql "SELECT 1 AS ok"')
            self.assertEqual(sql_res["exit_code"], 0, sql_res["output"])
            self.assertIn("ok", str(sql_res["output"]))
            net_probe = ws.run_bash("curl -s --max-time 2 https://huggingface.co")
            self.assertNotEqual(net_probe["exit_code"], 0, "Outbound internet must be blocked inside BashWorkspace")

            cat = ws.run_bash("sim catalog")
            self.assertEqual(cat["exit_code"], 0)
            self.assertIn("fix_sso_onboarding_timeout", str(cat["output"]))
        finally:
            ws.cleanup()
            sub_proxy.stop()
            sim_proxy.stop()
            sql_proxy.stop()
            eng.close()


class TestShift2DWritableCoWOracles(unittest.TestCase):
    def test_all_3_shift2d_writable_oracles_fail_prefix_and_pass_postfix(self) -> None:
        if not reflink_cow_available(DEFAULT_COW_BASE_DIR):
            self.skipTest("Reflink CoW base not initialized on this host")
        cfg = WorldConfig.from_seed(42)
        ro = PostgresEngine("host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw")
        try:
            rw_s2d = [t for t in compile_shift2d_trust_tasks(cfg, ro) if t.writable]
        finally:
            ro.close()
        self.assertEqual(len(rw_s2d), 3)

        brancher = PostgresCoWBrancher(base_dir=DEFAULT_COW_BASE_DIR)
        for task in rw_s2d:
            h = brancher.create_branch(db_name=cfg.db_name, branch_id=f"ut_s2d_{task.task_id[:12]}")
            try:
                eng = PostgresEngine(h.dsn, default_timeout_s=60.0)
                try:
                    pre = grade_postconditions(task, task.expected_dict(), eng)
                    self.assertFalse(pre.passed, f"{task.task_id} unexpectedly passed pre-fix!")
                    res = eng.execute_readwrite(task.oracle_sql, timeout_s=60.0)
                    self.assertIsNone(res.error, f"{task.task_id} oracle error: {res.error}")
                    ans = dict(zip(res.columns, res.rows[0])) if (res.rows and res.columns) else task.expected_dict()
                    post = grade_postconditions(task, ans, eng)
                    self.assertTrue(post.passed, f"{task.task_id} post-fix failed: {post.field_results}")
                finally:
                    eng.close()
            finally:
                brancher.drop_branch(h)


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
                    "logical_plan:\n  TableScan: pg.docs.enterprise_contracts\n"
                    "physical_plan:\n  DatabaseScanExec: sql=SELECT contract_id FROM docs.enterprise_contracts"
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
            # 1. Local GPU session with libpq DSN -> ADBC URI conversion, EXPLAIN, max_rows truncation, secret scrubbing
            eng = QuailEngine(
                pg_dsn="host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=super_secret_pw",
                catalog="pg",
                adbc_driver="postgresql",
            )
            try:
                exp = eng.execute_readonly("EXPLAIN SELECT contract_id FROM pg.docs.enterprise_contracts;")
                self.assertIsNone(exp.error)
                self.assertEqual(exp.columns, ["QUERY PLAN"])
                self.assertTrue(any("DatabaseScanExec" in row[0] for row in exp.rows))

                res = eng.execute_readonly(
                    "SELECT account_id, has_cap FROM pg.docs.enterprise_contracts WHERE AI.IF(PROMPT('Cap? {0}', body));",
                    max_rows=2,
                )
                self.assertIsNone(res.error)
                self.assertEqual(res.columns, ["account_id", "has_cap"])
                self.assertEqual(res.row_count, 2)
                self.assertTrue(res.truncated)
                self.assertEqual(res.rows, [(101, True), (102, False)])

                err = eng.execute_readonly("SELECT FAIL_SECRET FROM pg.docs.enterprise_contracts")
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

            # 2. Remote Quail Server session with ADBC profile:// URI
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


if __name__ == "__main__":
    unittest.main()
