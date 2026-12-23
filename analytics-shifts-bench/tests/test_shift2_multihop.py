"""Unit & integration tests for the 6-task Shift 2 Multi-Hop Parametric x Swarm suite."""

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
from analytics_bench.tasks.shift2_multihop import (
    BOT_VIEW_ORACLE_SQL,
    SHIFT2_MULTIHOP_TASK_CARDS,
    compile_shift2_multihop_tasks,
)
from analytics_bench.tasks.shift2_verbatim import compile_shift2_verbatim_tasks
from analytics_bench.tasks.spec import grade_postconditions
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.shift2_multihop_seed import (
    ATTRIB_ORACLE_PATH,
    BOT_ORACLE_PATH,
    FREIGHT_ORACLE_PATH,
    PAYOPS_ORACLE_PATH,
    TAX_ORACLE_PATH,
    TOAST_ORACLE_PATH,
)
from analytics_bench.world.shift2_verbatim_seed import REVOPS_ORACLE_PATH, SAAS_ORACLE_PATH

RO_DSN = "host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw"
MH_SCHEMAS = ("attrib", "payops", "freight", "growth_bot", "dba_toast", "taxclose")


class TestShift2MultiHopIntegrity(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.cfg = WorldConfig.from_seed(42)
        eng = PostgresEngine(RO_DSN)
        cls.mh_tasks = compile_shift2_multihop_tasks(cls.cfg, eng)
        cls.w1_tasks = compile_shift2_verbatim_tasks(cls.cfg, eng)
        eng.close()

    def test_twelve_shift2_tasks_and_complete_task_cards(self) -> None:
        self.assertEqual(len(self.w1_tasks), 6)
        self.assertEqual(len(self.mh_tasks), 6)
        all_ids = [t.task_id for t in self.w1_tasks + self.mh_tasks]
        self.assertEqual(len(set(all_ids)), 12)
        for t in self.mh_tasks:
            self.assertEqual(t.shift, 2)
            self.assertTrue(t.enable_subagent, f"{t.task_id} must enable subagent")
            self.assertIn(t.task_id, SHIFT2_MULTIHOP_TASK_CARDS)
            card = SHIFT2_MULTIHOP_TASK_CARDS[t.task_id]
            for k in (
                "task_id",
                "title",
                "source_thread",
                "schemas",
                "parametric_hops",
                "deliverable_keys",
            ):
                self.assertIn(k, card, f"Missing {k} in card for {t.task_id}")
                self.assertTrue(card[k], f"Empty {k} in card for {t.task_id}")

    def test_zero_spoiler_prompts_and_zero_lookup_tables(self) -> None:
        # Ensure ZERO exact held-out answers or spoilers appear in task prompts
        spoiler_tokens_by_task = {
            "s2_mh_ga4_direct_attribution_blackout": ["G100", "2026-08-20", "/promo/", "Safari 17", "Link Tracking"],
            "s2_mh_payment_3ds_vamp_collapse": ["GSA/", "AS14061", "AS24940", "10.4", "13.1", "TC40", "PSD2", "0.13%"],
            "s2_mh_global_freight_tariff_margin_shock": ["EGPSD", "ZACPT", "HLAG", "7318.15", "8507.60", "DDP", "Suez"],
            "s2_mh_bot_traffic_vanity_audit": ["AS14061", "AS16509", "AS20473", "AS24940", "2026-09-12", "550 5.1.1"],
            "s2_mh_pg_toast_vacuum_horizon_incident": ["legacy_etl_2pc_7741", "bi_cdc_legacy_slot", "pg_prepared_xacts", "pg_replication_slots"],
            "s2_mh_multicurrency_stripe_tax_close": ["JPY", "KRW", "BHD", "KWD", "NOMAD", "OR", "DE", "MT", "NH", "CH", "GB", "NO"],
        }
        for t in self.mh_tasks:
            for tok in spoiler_tokens_by_task[t.task_id]:
                self.assertNotIn(
                    tok,
                    t.prompt,
                    f"Spoiler token {tok!r} leaked into prompt of {t.task_id}!",
                )
            # No comment/answer text in prompts
            self.assertNotIn("Accepted Answer", t.prompt)
            self.assertNotIn("Edit:", t.prompt)

        # Ensure ZERO lookup / reference / ground-truth tables or columns in all 6 schemas
        forbidden_table_re = re.compile(
            r"(lookup|reference|ref_|iso8583|iso4217|unlocode|incoterm|eu_countr|asn_owner|hs_desc|nomad|reason_code|currency_dec|ground_truth|label)",
            re.I,
        )
        forbidden_col_re = re.compile(
            r"(is_positive|is_spam|is_bot|is_bug|is_valid_cert|is_penalty|ground_truth|oracle_|spoiler|true_label)",
            re.I,
        )
        with psycopg.connect(RO_DSN) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT table_schema, table_name
                    FROM information_schema.tables
                    WHERE table_schema = ANY(%s)
                    """,
                    (list(MH_SCHEMAS),),
                )
                tables = cur.fetchall()
                self.assertGreaterEqual(len(tables), 14)
                for sch, tbl in tables:
                    self.assertIsNone(
                        forbidden_table_re.search(tbl),
                        f"Forbidden lookup/label table {sch}.{tbl} found!",
                    )
                cur.execute(
                    """
                    SELECT table_schema, table_name, column_name
                    FROM information_schema.columns
                    WHERE table_schema = ANY(%s)
                    """,
                    (list(MH_SCHEMAS),),
                )
                for sch, tbl, col in cur.fetchall():
                    self.assertIsNone(
                        forbidden_col_re.search(col),
                        f"Forbidden label column {sch}.{tbl}.{col} found!",
                    )

    def test_structural_anti_shortcut_invariants_across_all_unstructured_tables(self) -> None:
        """Audit volume (>= 3,000 rows), shuffled opaque IDs (no sort clustering),
        non-constant HH:MM:SS timestamps, 100% unique positive prose, and zero FK/sender tells.
        """
        specs = [
            ("attrib.marketing_ops_messages", "msg_id", "sent_at", "body", ATTRIB_ORACLE_PATH, "root_cause_message_ids", 3000),
            ("payops.risk_tickets", "ticket_id", "created_at", "body", PAYOPS_ORACLE_PATH, "webview_3ds_bug_ticket_ids", 3000),
            ("freight.broker_emails", "email_id", "sent_at", "body", FREIGHT_ORACLE_PATH, "unbooked_penalty_email_ids", 3000),
            ("growth_bot.signup_notes", "note_id", "created_at", "body", BOT_ORACLE_PATH, "spam_onboarding_note_ids", 3000),
            ("dba_toast.ops_incident_logs", "log_id", "logged_at", "body", TOAST_ORACLE_PATH, "incident_log_ids", 3000),
            ("taxclose.tax_exemption_emails", "email_id", "received_at", "body", TAX_ORACLE_PATH, "valid_exemption_email_ids", 3000),
            ("saas_growth.support_tickets", "ticket_id", "created_at", "body", SAAS_ORACLE_PATH, "true_product_bug_ticket_ids", 4000),
        ]
        with psycopg.connect(RO_DSN) as conn:
            with conn.cursor() as cur:
                for tbl, id_col, ts_col, body_col, opath, okey, min_rows in specs:
                    oracle = json.loads(opath.read_text(encoding="utf-8"))
                    pos_ids = set(oracle[okey])
                    self.assertGreaterEqual(len(pos_ids), 50, f"Too few positives in {tbl}")

                    cur.execute(f"SELECT {id_col}, {ts_col}, {body_col} FROM {tbl} ORDER BY {id_col}")
                    rows = cur.fetchall()
                    self.assertGreaterEqual(len(rows), min_rows, f"{tbl} volume below {min_rows}")

                    # 1. Shuffled opaque IDs: positives must NOT cluster at start or end of sorted IDs
                    pos_positions = [i for i, r in enumerate(rows) if r[0] in pos_ids]
                    self.assertEqual(len(pos_positions), len(pos_ids))
                    self.assertLess(min(pos_positions), len(rows) * 0.15, f"{tbl} IDs clustered late")
                    self.assertGreater(max(pos_positions), len(rows) * 0.85, f"{tbl} IDs clustered early")

                    # 2. Non-constant HH:MM:SS timestamps on positives
                    pos_hms = {r[1].strftime("%H:%M:%S") for r in rows if r[0] in pos_ids}
                    self.assertGreaterEqual(len(pos_hms), int(len(pos_ids) * 0.85), f"{tbl} has timestamp tell")

                    # 3. 100% unique freeform prose among positives (no repeated templates)
                    pos_bodies = [str(r[2]).strip() for r in rows if r[0] in pos_ids]
                    self.assertEqual(len(set(pos_bodies)), len(pos_bodies), f"{tbl} has duplicate positive prose")

                # 4. Zero FK tell on growth_bot.signup_notes: spam notes attached to residential humans
                bot_oracle = json.loads(BOT_ORACLE_PATH.read_text(encoding="utf-8"))
                cur.execute(
                    """
                    SELECT COUNT(*)
                    FROM growth_bot.signup_notes n
                    JOIN growth_bot.user_signups u ON u.user_id = n.user_id
                    JOIN growth_bot.web_sessions s ON s.session_id = u.session_id
                    WHERE n.note_id = ANY(%s) AND s.client_asn = ANY(%s)
                    """,
                    (bot_oracle["spam_onboarding_note_ids"], bot_oracle["cloud_bot_asns"]),
                )
                self.assertEqual(cur.fetchone()[0], 0, "growth_bot spam notes leaked via cloud ASN FK!")

                # 5. Zero sender-prefix or sender-domain tell on taxclose.tax_exemption_emails
                tax_oracle = json.loads(TAX_ORACLE_PATH.read_text(encoding="utf-8"))
                cur.execute(
                    """
                    SELECT COUNT(*) FROM (
                        SELECT DISTINCT split_part(sender, '-', 1) AS pfx, split_part(sender, '@', 2) AS dom
                        FROM taxclose.tax_exemption_emails WHERE email_id = ANY(%s)
                        EXCEPT
                        SELECT DISTINCT split_part(sender, '-', 1) AS pfx, split_part(sender, '@', 2) AS dom
                        FROM taxclose.tax_exemption_emails WHERE NOT (email_id = ANY(%s))
                    ) sub
                    """,
                    (tax_oracle["valid_exemption_email_ids"], tax_oracle["valid_exemption_email_ids"]),
                )
                exclusive_pos_patterns = cur.fetchone()[0]
                self.assertEqual(exclusive_pos_patterns, 0, "taxclose positive emails have exclusive sender patterns!")

                # 6. Hardened revops: >= 3,500 messages across >= 400 opportunities
                rev_oracle = json.loads(REVOPS_ORACLE_PATH.read_text(encoding="utf-8"))
                cur.execute("SELECT COUNT(*), COUNT(DISTINCT opportunity_id) FROM revops.deal_communications")
                n_msg, n_opp = cur.fetchone()
                self.assertGreaterEqual(n_msg, 3500)
                self.assertGreaterEqual(n_opp, 400)
                self.assertEqual(rev_oracle["sfdc_reported_usd"], 6_100_000.0)
                self.assertEqual(rev_oracle["vp_reported_usd"], 6_800_000.0)

    def test_live_cow_bot_q4_postcondition_blocks_naive_and_passes_oracle_view(self) -> None:
        self.assertTrue(reflink_cow_available(DEFAULT_COW_BASE_DIR))
        t_bot = next(t for t in self.mh_tasks if t.task_id == "s2_mh_bot_traffic_vanity_audit")
        oracle = json.loads(BOT_ORACLE_PATH.read_text(encoding="utf-8"))
        oracle_ans = {
            "reported_total_signups": oracle["total_reported_signups"],
            "clean_human_signups": oracle["true_human_signups"],
            "bot_signups_filtered": oracle["bot_signups_removed"],
            "datacenter_bot_asns": oracle["cloud_bot_asns"],
            "genuine_launch_spike_dates": oracle["viral_launch_peak_dates"],
            "spam_onboarding_note_ids": oracle["spam_onboarding_note_ids"],
        }

        brancher = PostgresCoWBrancher(DEFAULT_COW_BASE_DIR)
        br = brancher.create_branch(db_name="asbench_saas", user="analyst_rw", password="asbench_readwrite_pw")
        try:
            admin_eng = PostgresEngine(br.admin_dsn)
            rw_eng = PostgresEngine(br.dsn)
            try:
                # 1. Pre-fix (no view): must FAIL postcondition
                g0 = grade_postconditions(t_bot, oracle_ans, admin_eng)
                self.assertFalse(g0.passed)

                # 2. Naive view (passes through all signups): must FAIL Q4 precision check
                rw_eng.execute_readwrite(
                    "CREATE OR REPLACE VIEW growth_bot.v_clean_human_signups AS "
                    "SELECT user_id, session_id, created_at FROM growth_bot.user_signups;"
                )
                g1 = grade_postconditions(t_bot, oracle_ans, admin_eng)
                self.assertFalse(g1.passed)
                self.assertFalse(g1.field_results["db:held_out_q4_bot_and_viral_launch_view_accuracy"]["ok"])

                # 3. Oracle view: must PASS unseen Q4 wave (>=95% precision & >=95% recall)
                rw_eng.execute_readwrite(BOT_VIEW_ORACLE_SQL)
                g2 = grade_postconditions(t_bot, oracle_ans, admin_eng)
                self.assertTrue(g2.passed, f"Oracle bot view failed Q4 postcondition: {g2.field_results}")
            finally:
                rw_eng.close()
                admin_eng.close()
        finally:
            brancher.drop_branch(br)

    def test_live_cow_pg16_toast_vacuum_horizon_real_blockers_and_reclamation(self) -> None:
        self.assertTrue(reflink_cow_available(DEFAULT_COW_BASE_DIR))
        t_toast = next(t for t in self.mh_tasks if t.task_id == "s2_mh_pg_toast_vacuum_horizon_incident")
        oracle = json.loads(TOAST_ORACLE_PATH.read_text(encoding="utf-8"))
        oracle_ans = {
            "bloated_table": oracle["bloated_table"],
            "toast_relation_name": oracle["toast_table_name"],
            "blocking_prepared_xact_gid": oracle["prepared_xact_gid"],
            "blocking_replication_slot_name": oracle["inactive_replication_slot"],
            "size_bytes_before": oracle["initial_total_bytes"],
            "size_bytes_after": int(oracle["initial_total_bytes"] * 0.25),
            "incident_log_ids": oracle["incident_log_ids"],
        }

        brancher = PostgresCoWBrancher(DEFAULT_COW_BASE_DIR)
        br = brancher.create_branch(db_name="asbench_saas", user="ubuntu", password="")
        try:
            admin_eng = PostgresEngine(br.admin_dsn)
            try:
                # 1. Verify BOTH live Postgres 16 horizon blockers survived XFS CoW cloning
                with psycopg.connect(br.admin_dsn, autocommit=True) as conn:
                    with conn.cursor() as cur:
                        cur.execute("SELECT gid FROM pg_prepared_xacts")
                        gids = [r[0] for r in cur.fetchall()]
                        self.assertIn("legacy_etl_2pc_7741", gids)

                        cur.execute("SELECT slot_name, active FROM pg_replication_slots")
                        slots = {r[0]: r[1] for r in cur.fetchall()}
                        self.assertIn("bi_cdc_legacy_slot", slots)
                        self.assertFalse(slots["bi_cdc_legacy_slot"])

                        cur.execute("SELECT pg_total_relation_size('dba_toast.document_payloads')")
                        pre_bytes = int(cur.fetchone()[0])
                        self.assertGreater(pre_bytes, 350_000_000)

                        # 2. Running VACUUM FULL *without* clearing blockers MUST NOT reclaim bloat!
                        cur.execute("VACUUM FULL dba_toast.document_payloads")
                        cur.execute("SELECT pg_total_relation_size('dba_toast.document_payloads')")
                        stuck_bytes = int(cur.fetchone()[0])
                        self.assertGreater(stuck_bytes, pre_bytes * 0.90)

                g_stuck = grade_postconditions(t_toast, oracle_ans, admin_eng)
                self.assertFalse(g_stuck.passed)

                # 3. Clear BOTH live blockers + VACUUM FULL + tune autovacuum -> >=65% real space reclaimed!
                with psycopg.connect(br.admin_dsn, autocommit=True) as conn:
                    with conn.cursor() as cur:
                        cur.execute("ROLLBACK PREPARED 'legacy_etl_2pc_7741'")
                        cur.execute("SELECT pg_drop_replication_slot('bi_cdc_legacy_slot')")
                        cur.execute("VACUUM FULL ANALYZE dba_toast.document_payloads")
                        cur.execute(
                            "ALTER TABLE dba_toast.document_payloads SET "
                            "(autovacuum_enabled = true, autovacuum_vacuum_scale_factor = 0.02)"
                        )
                        cur.execute("SELECT pg_total_relation_size('dba_toast.document_payloads')")
                        post_bytes = int(cur.fetchone()[0])
                        reclaimed = 100.0 * (pre_bytes - post_bytes) / pre_bytes
                        self.assertGreaterEqual(reclaimed, 65.0)
                        oracle_ans["size_bytes_after"] = post_bytes

                g_ok = grade_postconditions(t_toast, oracle_ans, admin_eng)
                self.assertTrue(g_ok.passed, f"Live PG16 TOAST remediation failed postconditions: {g_ok.field_results}")
            finally:
                admin_eng.close()
        finally:
            brancher.drop_branch(br)


if __name__ == "__main__":
    unittest.main()
