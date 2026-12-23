"""Shift 2 Multi-Hop Parametric x Swarm Benchmark Seeder (6 Practitioner Tasks).

Seeds 6 enterprise schemas into `asbench_saas` (and updates the XFS reflink CoW base
at `/var/tmp/asbench_pg_cow/base` with `vacuum_analyze=False` so BOTH `dba_ops`'s stale
stats AND `dba_toast`'s live orphaned 2PC transaction + inactive logical replication slot
+ real `pg_toast` bloat persist cleanly across CoW clones):

  1. `attrib.*`     — r/analytics `1o5edcv` + r/PPC `1idflm7` (GA4 Direct attribution blackout:
                      `gcs=G100` EU/EEA vs CH/GB, Safari 17+ LTP, Nginx HTTP 301 query-strip)
  2. `payops.*`     — r/stripe `nve2hw`, `1srfszz`, `1lp2lvc` (ISO-8583 `65` SCA soft declines,
                      Android `GSA/` WebView 3DS2 crashes, PSD2 13 bps TRA ceiling, Visa 10.4
                      vs 13.1 VAMP double-counting, datacenter ASNs AS14061/AS24940)
  3. `freight.*`    — r/logistics `1w76ws8`, `1slra2t` + r/supplychain `1x1wnyf` (UN/LOCODEs
                      EGPSD vs ZACPT, SCAC HLAG, HS 7318.15/8507.60 tariffs, DDP vs FOB)
  4. `growth_bot.*` — r/analytics `1vx306i`, `lapexs` (Writable CoW: spoofed cloud ASNs,
                      impossible UAs, TZ-geo mismatch, RFC-5321 550 5.1.1, Gmail dot/+alias,
                      disposable domains, genuine viral human spike, held-out Q4 test wave)
  5. `dba_toast.*`  — DBA SE `#274100` + `#274949` (Writable CoW, 100% LIVE PostgreSQL 16:
                      real `pg_toast` bloat pinned simultaneously by a live `pg_prepared_xacts`
                      orphaned 2PC txn AND a live inactive logical `pg_replication_slots` slot)
  6. `taxclose.*`   — r/Accounting `14sewdt`, `1ts02fv` (ISO-4217 0-dec JPY/KRW & 3-dec KWD/BHD
                      `/100` ETL bug, non-EU CH/NO/GB VAT bug, US NOMAD zero-tax states, and
                      freeform tax-exemption certificate email triage)

Anti-Shortcut & Quail-Differentiation Invariants enforced across ALL 6 schemas:
  - ZERO lookup tables explaining raw standards/codes/headers.
  - Opaque hashed IDs assigned AFTER full shuffling of positives & negatives.
  - Identical timestamp (`HH:MM:SS`), FK, queue, priority, and sender distributions.
  - 3,000+ unstructured rows per semantic table mixing 100%-freeform LLM-authored positives,
    400 100%-freeform same-vocabulary hard negatives, and 2,500+ real `Tobi-Bueck` tickets.
  - All held-out oracle JSONs live strictly outside Postgres in `/var/tmp/asbench_shift2_cache/`.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import random
from pathlib import Path
from typing import Any

import psycopg

from .config import WorldConfig
from .freeform_prose import ensure_freeform_corpus
from .shift2_verbatim_seed import (
    SHIFT2_CACHE_DIR,
    _copy_rows,
    _ensure_real_support_tickets,
    _grant_schema_privs,
    _pseudo_id,
    _write_private_json,
)

ATTRIB_ORACLE_PATH = SHIFT2_CACHE_DIR / "mh_attrib_oracle_v1.json"
PAYOPS_ORACLE_PATH = SHIFT2_CACHE_DIR / "mh_payops_oracle_v1.json"
FREIGHT_ORACLE_PATH = SHIFT2_CACHE_DIR / "mh_freight_oracle_v1.json"
BOT_ORACLE_PATH = SHIFT2_CACHE_DIR / "mh_bot_oracle_v1.json"
TOAST_ORACLE_PATH = SHIFT2_CACHE_DIR / "mh_toast_oracle_v1.json"
TAX_ORACLE_PATH = SHIFT2_CACHE_DIR / "mh_tax_oracle_v1.json"


def _rand_ts(rng: random.Random, day: dt.date) -> str:
    return f"{day} {rng.randint(0, 23):02d}:{rng.randint(0, 59):02d}:{rng.randint(0, 59):02d}+00"


# ---------------------------------------------------------------------------
# Task 7 (MH-1): GA4 Direct Attribution Blackout — Schema `attrib`
# ---------------------------------------------------------------------------

def seed_attrib_ga4_blackout(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed `attrib.*` — ZERO lookup tables for `gcs`, EEA vs CH/GB, Safari LTP, or HTTP 301."""
    rng = random.Random(cfg.seed + 701)
    real_tickets = _ensure_real_support_tickets()
    rng.shuffle(real_tickets)

    ff_pos = ensure_freeform_corpus(
        "mh_attrib_pos_v1",
        target_count=70,
        batch_size=20,
        system_prompt=(
            "You write realistic, completely unique MarTech/DevOps Slack and Jira messages. "
            "Every single message must have completely different structure, voice, and wording. "
            "Return ONLY a JSON array of objects."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct internal Slack/ops messages reporting or investigating "
            "the ACTUAL PRODUCTION attribution breakage that started Aug 20, 2026: either (a) the EU/EEA Consent Mode v2 "
            "CMP banner update causing default denied storage (`gcs=G100`) and paid clicks collapsing into Direct while CH/GB stayed normal, "
            "(b) the Nginx `/promo/` 301 redirect rule deployed Aug 20 dropping URL query parameters (`utm_source`/`gclid`), or "
            "(c) Safari 17/18 Link Tracking Protection stripping click IDs on paid landing pages. "
            "Do NOT use uniform phrasing or templates. Return JSON array: [{\"body\": \"...\"}]."
        ),
        required_keys=("body",),
    )
    ff_hn = ensure_freeform_corpus(
        "mh_attrib_hn_v2",
        target_count=2200,
        batch_size=25,
        system_prompt=(
            "You write realistic, detailed, completely unique MarTech/analytics/DevOps Slack messages (3-4 sentences each). "
            "Every item must be distinct in style and content. Return ONLY a JSON array of objects."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct, detailed (3-4 sentence) internal Slack/ops messages that naturally mention "
            "GA4, Direct traffic, UTM parameters, gclid, fbclid, Safari, Nginx 301 redirects, Consent Mode, OneTrust, or EU/EEA "
            "WITHOUT reporting an actual broken production attribution incident from Aug 2026! Examples: "
            "(1) staging/QA test where CMP banner passed cleanly; (2) old Q1 2025 redirect audit already closed; "
            "(3) asking how GA4 attribution lookback windows work; (4) praising a clean Nginx 302 cache rule that preserved query strings; "
            "(5) unrelated Meta creative refresh, SEO blog post, or BigQuery export cost alert; "
            "(6) Safari dark-mode CSS alignment tweak; (7) routine GDPR privacy policy copy update with no tracking change. "
            "Vary wildly. Return JSON array: [{\"body\": \"...\"}]."
        ),
        required_keys=("body",),
    )

    eea_countries = ["DE", "FR", "NL", "ES", "IT", "SE", "PL", "BE", "AT", "IE", "NO"]
    non_eea_eur = ["CH", "GB"]
    other_countries = ["US", "CA", "AU"]
    all_countries = eea_countries + non_eea_eur + other_countries

    chrome_uas = [
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Mobile Safari/537.36",
    ]
    safari17_uas = [
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_5) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Safari/605.1.15",
        "Mozilla/5.0 (iPhone; CPU iPhone OS 17_6 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.6 Mobile/15E148 Safari/604.1",
        "Mozilla/5.0 (iPhone; CPU iPhone OS 18_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/18.0 Mobile/15E148 Safari/604.1",
    ]
    firefox_uas = [
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:129.0) Gecko/20100101 Firefox/129.0",
    ]

    blackout_date = dt.date(2026, 8, 20)
    start_d = dt.date(2026, 7, 1)
    n_days = 92  # Jul 1 .. Sep 30

    sess_raw: list[tuple[Any, ...]] = []
    order_raw: list[tuple[Any, ...]] = []
    edge_raw: list[tuple[Any, ...]] = []

    eea_denied_rev = 0.0
    safari_ltp_rev = 0.0
    nginx_strip_clicks = 0

    for i in range(42_000):
        day = start_d + dt.timedelta(days=(i * n_days) // 42_000)
        is_post = day >= blackout_date
        cc = rng.choices(
            all_countries,
            weights=[5, 5, 4, 4, 4, 3, 3, 2, 2, 2, 2, 6, 8, 22, 6, 4],
            k=1,
        )[0]
        is_eea = cc in eea_countries
        ua_bucket = rng.choices(["chrome", "safari17", "firefox"], weights=[62, 28, 10], k=1)[0]
        ua = rng.choice(chrome_uas if ua_bucket == "chrome" else (safari17_uas if ua_bucket == "safari17" else firefox_uas))

        # True acquisition channel before measurement breakage
        true_chan = rng.choices(["Paid Search", "Paid Social", "Organic Search", "Email", "Direct"], weights=[34, 24, 20, 10, 12], k=1)[0]
        is_promo_path = (true_chan in ("Paid Search", "Paid Social")) and (rng.random() < 0.22)
        req_path = rng.choice(["/promo/fall-sale", "/promo/bundle-20", "/promo/vip-launch"]) if is_promo_path else rng.choice(["/shop/running", "/shop/outerwear", "/shop/accessories", "/"])

        orig_utm = "google" if true_chan == "Paid Search" else ("meta" if true_chan == "Paid Social" else ("klaviyo" if true_chan == "Email" else None))
        orig_gclid = f"EAIaIQobChMI{i:08x}" if true_chan == "Paid Search" else None
        orig_fbclid = f"IwAR2{i:08x}xyz" if true_chan == "Paid Social" else None

        # Simulate what actually reaches GA4:
        chan_ga4 = true_chan
        utm_ga4 = orig_utm
        gclid_ga4 = orig_gclid
        fbclid_ga4 = orig_fbclid
        gcs = "G111"
        landing = req_path
        ts = _rand_ts(rng, day)

        # Edge access log entry for landing request
        q_parts = []
        if orig_utm:
            q_parts.append(f"utm_source={orig_utm}&utm_medium=cpc")
        if orig_gclid:
            q_parts.append(f"gclid={orig_gclid}")
        if orig_fbclid:
            q_parts.append(f"fbclid={orig_fbclid}")
        req_query = "&".join(q_parts)

        cause_tag = "clean"
        if is_post and is_promo_path:
            # Mechanism 3: Nginx 301 on /promo/* strips entire query string!
            edge_raw.append((ts, cc, req_path, req_query, 301, "/shop/fall-collection", ua))
            nginx_strip_clicks += 1
            landing = "/shop/fall-collection"
            utm_ga4 = None
            gclid_ga4 = None
            fbclid_ga4 = None
            chan_ga4 = "Direct"
            cause_tag = "nginx_301"
        else:
            edge_raw.append((ts, cc, req_path, req_query, 200, None, ua))
            if is_post and is_eea and rng.random() < 0.78:
                # Mechanism 1: EU/EEA Consent Mode v2 denied (`G100`) — CH & GB unaffected!
                gcs = "G100"
                if true_chan in ("Paid Search", "Paid Social"):
                    utm_ga4 = None
                    gclid_ga4 = None
                    fbclid_ga4 = None
                    chan_ga4 = "Direct"
                    cause_tag = "eea_consent"
            elif is_post and ua_bucket == "safari17" and true_chan in ("Paid Search", "Paid Social") and rng.random() < 0.72:
                # Mechanism 2: Safari 17+/18+ Link Tracking Protection strips gclid/fbclid (keeps utm or falls back to Direct on click-id-only autotagged campaigns)
                gclid_ga4 = None
                fbclid_ga4 = None
                utm_ga4 = None
                chan_ga4 = "Direct"
                cause_tag = "safari_ltp"

        converted = rng.random() < (0.055 if true_chan in ("Paid Search", "Paid Social") else 0.032)
        rev = round(rng.uniform(45.0, 260.0), 2) if converted else 0.0
        if cause_tag == "eea_consent" and rev > 0:
            eea_denied_rev += rev
        elif cause_tag == "safari_ltp" and rev > 0:
            safari_ltp_rev += rev

        sess_raw.append((ts, cc, chan_ga4, landing, utm_ga4, gclid_ga4, fbclid_ga4, gcs, ua, rev, converted))

    rng.shuffle(sess_raw)
    sess_rows: list[tuple[Any, ...]] = []
    for idx, (ts, cc, ch, land, utm, gcl, fbc, gcs, ua, rev, conv) in enumerate(sess_raw):
        sid = _pseudo_id("ses", f"attrib_{cfg.seed}", f"{idx}_{ts}_{cc}", 12)
        sess_rows.append((sid, ts, cc, ch, land, utm, gcl, fbc, gcs, ua, rev))
        if conv:
            oid = _pseudo_id("ord", f"attrib_{cfg.seed}", f"{idx}_{sid}", 12)
            order_raw.append((oid, sid, ts, cc, rev))

    rng.shuffle(edge_raw)
    edge_rows = [
        (_pseudo_id("elg", f"attrib_{cfg.seed}", f"{idx}_{r[0]}", 12), *r)
        for idx, r in enumerate(edge_raw)
    ]

    # Build 3,165 unstructured marketing/ops messages (65 freeform pos + 2,200 rich same-vocab HN [1,760 post-blackout] + 900 real Tobi-Bueck)
    channels_m = ["#analytics-ops", "#paid-media", "#web-infra", "#martech-alerts"]
    authors_m = ["maya.k", "devon.r", "lucas.b", "priya.n", "samir.t", "elena.v", "ops-bot"]
    raw_msgs: list[tuple[bool, str, str, str, str]] = []
    for idx in range(65):
        d = blackout_date + dt.timedelta(days=rng.randint(0, 38))
        raw_msgs.append((True, _rand_ts(rng, d), rng.choice(channels_m), rng.choice(authors_m), ff_pos[idx]["body"]))
    for idx in range(2200):
        if idx < 1760:
            d = blackout_date + dt.timedelta(days=rng.randint(0, 38))
        else:
            d = start_d + dt.timedelta(days=rng.randint(0, 48))
        raw_msgs.append((False, _rand_ts(rng, d), rng.choice(channels_m), rng.choice(authors_m), ff_hn[idx]["body"]))
    for idx in range(900):
        rt = real_tickets[idx % len(real_tickets)]
        d = start_d + dt.timedelta(days=rng.randint(0, 90))
        raw_msgs.append((False, _rand_ts(rng, d), rng.choice(channels_m), rng.choice(authors_m), f"{rt['subject']} — {rt['body']}"))

    rng.shuffle(raw_msgs)
    msg_rows: list[tuple[Any, ...]] = []
    pos_msg_ids: list[str] = []
    for idx, (is_pos, ts, ch, auth, body) in enumerate(raw_msgs):
        mid = _pseudo_id("mmsg", f"attrib_{cfg.seed}", f"{idx}_{ts}", 10)
        msg_rows.append((mid, ts, ch, auth, body))
        if is_pos:
            pos_msg_ids.append(mid)

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS attrib CASCADE;")
        cur.execute("CREATE SCHEMA attrib;")
        cur.execute(
            """
            CREATE TABLE attrib.ga4_sessions (
                session_id TEXT PRIMARY KEY,
                started_at TIMESTAMPTZ NOT NULL,
                country_code TEXT NOT NULL,
                channel_group TEXT NOT NULL,
                landing_url TEXT NOT NULL,
                utm_source TEXT,
                gclid TEXT,
                fbclid TEXT,
                gcs_param TEXT NOT NULL,
                user_agent TEXT NOT NULL,
                revenue_usd NUMERIC(12,2) NOT NULL
            );
            CREATE TABLE attrib.order_ledger (
                order_id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL REFERENCES attrib.ga4_sessions(session_id),
                ordered_at TIMESTAMPTZ NOT NULL,
                country_code TEXT NOT NULL,
                net_revenue_usd NUMERIC(12,2) NOT NULL
            );
            CREATE TABLE attrib.edge_access_logs (
                log_id TEXT PRIMARY KEY,
                req_at TIMESTAMPTZ NOT NULL,
                country_code TEXT NOT NULL,
                req_path TEXT NOT NULL,
                req_query TEXT NOT NULL,
                http_status INTEGER NOT NULL,
                redirect_location TEXT,
                user_agent TEXT NOT NULL
            );
            CREATE TABLE attrib.marketing_ops_messages (
                msg_id TEXT PRIMARY KEY,
                sent_at TIMESTAMPTZ NOT NULL,
                channel TEXT NOT NULL,
                author TEXT NOT NULL,
                body TEXT NOT NULL
            );
            """
        )
        _copy_rows(cur, "attrib.ga4_sessions", ["session_id", "started_at", "country_code", "channel_group", "landing_url", "utm_source", "gclid", "fbclid", "gcs_param", "user_agent", "revenue_usd"], sess_rows)
        _copy_rows(cur, "attrib.order_ledger", ["order_id", "session_id", "ordered_at", "country_code", "net_revenue_usd"], order_raw)
        _copy_rows(cur, "attrib.edge_access_logs", ["log_id", "req_at", "country_code", "req_path", "req_query", "http_status", "redirect_location", "user_agent"], edge_rows)
        _copy_rows(cur, "attrib.marketing_ops_messages", ["msg_id", "sent_at", "channel", "author", "body"], msg_rows)
        cur.execute("CREATE INDEX idx_attrib_sess_dt ON attrib.ga4_sessions (started_at, country_code);")
        cur.execute("CREATE INDEX idx_attrib_edge_st ON attrib.edge_access_logs (http_status, req_path);")
        cur.execute("ANALYZE attrib.ga4_sessions, attrib.order_ledger, attrib.edge_access_logs, attrib.marketing_ops_messages;")

    _grant_schema_privs(conn, "attrib")
    oracle = {
        "version": "mh_attrib_oracle_v1",
        "consent_blackout_start_date": "2026-08-20",
        "eea_consent_denied_revenue_usd": round(eea_denied_rev, 2),
        "non_eea_control_countries": ["CH", "GB"],
        "nginx_301_stripped_path_prefix": "/promo/",
        "nginx_301_stripped_click_count": nginx_strip_clicks,
        "safari_ltp_stripped_revenue_usd": round(safari_ltp_rev, 2),
        "root_cause_message_ids": sorted(pos_msg_ids),
        "total_messages": len(msg_rows),
    }
    _write_private_json(ATTRIB_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 8 (MH-2): Payment 3DS2 & Visa VAMP Collapse — Schema `payops`
# ---------------------------------------------------------------------------

def seed_payops_3ds_vamp(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed `payops.*` — ZERO lookup tables for ISO-8583 `65`, `GSA/`, PSD2 13 bps, Visa 10.4/13.1, or ASNs."""
    rng = random.Random(cfg.seed + 802)
    real_tickets = _ensure_real_support_tickets()
    rng.shuffle(real_tickets)

    ff_pos = ensure_freeform_corpus(
        "mh_payops_pos_v1",
        target_count=75,
        batch_size=20,
        system_prompt=(
            "You write realistic, completely unique e-commerce customer support tickets about checkout payment issues. "
            "Every ticket must sound like a different real shopper with unique phrasing, device, and tone. "
            "Return ONLY a JSON array of objects."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct customer support tickets reporting an ACTUAL UNRESOLVED "
            "checkout verification / 3D Secure screen crash, blank white popup, frozen bank authentication frame, "
            "or broken spinner specifically when opening our store inside the **Android Google Search App / Google App in-app browser** "
            "(clicking a link from Google Discover / Google app on an Android phone). "
            "Vary phrasing wildly (no stock boilerplate). Return JSON array: [{\"subject\": \"...\", \"body\": \"...\"}]."
        ),
        required_keys=("subject", "body"),
    )
    ff_hn = ensure_freeform_corpus(
        "mh_payops_hn_v2",
        target_count=2200,
        batch_size=25,
        system_prompt=(
            "You write realistic, detailed, completely unique e-commerce customer support tickets (3-4 sentences each). "
            "Every ticket must be distinct. Return ONLY a JSON array of objects."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct, detailed (3-4 sentence) customer support tickets that naturally mention "
            "Android, Google app, 3D Secure, bank verification, OTP, Visa, checkout, payment decline, or blank screen "
            "WITHOUT being an unresolved Android Google Search App in-app WebView 3DS2 checkout crash! Examples: "
            "(1) bank OTP / 3D Secure worked fine on Android, asking to change shipping address or apply promo code; "
            "(2) card declined for insufficient funds / expired card / wrong CVV; "
            "(3) iPhone Apple Pay / Safari FaceID question; (4) SMS verification code never arrived from carrier; "
            "(5) asking for a VAT invoice or refund after successful Visa checkout; "
            "(6) desktop Windows Firefox ad-blocker blocking PayPal popup; (7) billing dispute / non-delivery (`13.1`) inquiry. "
            "Vary wildly. Return JSON array: [{\"subject\": \"...\", \"body\": \"...\"}]."
        ),
        required_keys=("subject", "body"),
    )

    eu_issuers = ["DE", "FR", "NL", "ES", "IT", "IE", "BE", "AT", "SE"]
    us_issuers = ["US", "CA"]
    res_asns = ["AS3320", "AS3215", "AS1136", "AS7922", "AS701", "AS2856"]
    bad_asns = ["AS14061", "AS24940"]  # DigitalOcean & Hetzner datacenter card-testing!

    gsa_uas = [
        "Mozilla/5.0 (Linux; Android 14; SM-S921B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.6533.103 Mobile Safari/537.36 GSA/15.32.37.28.arm64",
        "Mozilla/5.0 (Linux; Android 13; Pixel 7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.6478.186 Mobile Safari/537.36 GSA/15.29.34.28.arm64",
        "Mozilla/5.0 (Linux; Android 14; OnePlus 12) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Mobile Safari/537.36 GSA/15.31.35.29.arm64",
    ]
    normal_uas = [
        "Mozilla/5.0 (Linux; Android 14; SM-S921B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Mobile Safari/537.36",
        "Mozilla/5.0 (iPhone; CPU iPhone OS 17_6 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.6 Mobile/15E148 Safari/604.1",
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36",
    ]

    tra_revoked_date = dt.date(2026, 8, 14)
    start_d = dt.date(2026, 7, 1)
    n_days = 92

    auth_raw: list[tuple[Any, ...]] = []
    dispute_raw: list[tuple[Any, ...]] = []

    eu_visa_volume_eur = 0.0
    eu_visa_fraud_eur = 0.0
    vamp_double_eur = 0.0

    # Generate 48,000 card authorizations
    for i in range(48_000):
        day = start_d + dt.timedelta(days=(i * n_days) // 48_000)
        is_post = day >= tra_revoked_date
        is_eu = rng.random() < 0.72
        iss = rng.choice(eu_issuers) if is_eu else rng.choice(us_issuers)
        reg = "EU" if is_eu else "NA"
        net = "Visa" if rng.random() < 0.64 else "Mastercard"

        # Card-testing wave from datacenter ASNs AS14061 / AS24940 between Aug 1 and Aug 28
        is_attack = (
            is_eu and net == "Visa"
            and dt.date(2026, 8, 1) <= day <= dt.date(2026, 8, 28)
            and rng.random() < 0.012
        )
        asn = rng.choice(bad_asns) if is_attack else rng.choice(res_asns)
        amt = round(rng.uniform(110.0, 240.0), 2) if (is_eu and rng.random() < 0.65) else round(rng.uniform(25.0, 95.0), 2)
        is_gsa = (not is_attack) and (rng.random() < 0.16)
        ua = rng.choice(gsa_uas) if is_gsa else rng.choice(normal_uas)

        # Auth & 3DS outcomes
        if is_attack:
            # Stolen cards slipping through pre-SCA TRA exemption -> later hit Visa 10.4 TC40 + TC15!
            resp = "00"
            tds_st = "frictionless_exempt"
            tds_ver = "2.2"
            approved = True
        elif is_eu and is_post and amt >= 100.0 and rng.random() < 0.42:
            # Acquirer revoked PSD2 TRA exemption -> issuer returns ISO-8583 `65` (SCA required) on non-3DS retries!
            resp = "65"
            tds_st = "not_attempted"
            tds_ver = None
            approved = False
        elif is_eu and is_post and rng.random() < 0.55:
            # 3DS2 challenge invoked: Android GSA/ WebView crashes 91%!
            tds_ver = "2.2"
            if is_gsa and rng.random() < 0.91:
                resp = "N7"
                tds_st = "challenge_abandoned"
                approved = False
            else:
                resp = "00" if rng.random() < 0.94 else "51"
                tds_st = "authenticated" if resp == "00" else "authenticated"
                approved = resp == "00"
        else:
            resp = "00" if rng.random() < 0.93 else rng.choice(["51", "54", "05"])
            tds_st = "frictionless" if is_eu else "not_applicable"
            tds_ver = "2.2" if is_eu else None
            approved = resp == "00"

        ts = _rand_ts(rng, day)
        auth_raw.append((ts, reg, net, iss, amt, resp, tds_st, tds_ver, ua, asn, approved, is_attack))

    rng.shuffle(auth_raw)
    auth_rows: list[tuple[Any, ...]] = []
    for idx, (ts, reg, net, iss, amt, resp, tds_st, tds_ver, ua, asn, appr, is_att) in enumerate(auth_raw):
        aid = _pseudo_id("auth", f"payops_{cfg.seed}", f"{idx}_{ts}_{iss}", 12)
        auth_rows.append((aid, ts, reg, net, iss, amt, resp, tds_st, tds_ver, ua, asn, appr))

        if appr and reg == "EU" and net == "Visa":
            eu_visa_volume_eur += amt
            if is_att:
                # Fraudulent stolen-card auth -> Visa `10.4` generates BOTH TC40 fraud report AND TC15 chargeback (VAMP double-counting!)
                d_day = dt.date.fromisoformat(ts[:10]) + dt.timedelta(days=rng.randint(2, 9))
                d_ts = _rand_ts(rng, min(dt.date(2026, 9, 30), d_day))
                dispute_raw.append((aid, d_ts, "Visa", "10.4", "TC40_FRAUD_REPORT", amt))
                dispute_raw.append((aid, _rand_ts(rng, min(dt.date(2026, 9, 30), d_day + dt.timedelta(days=3))), "Visa", "10.4", "TC15_CHARGEBACK", amt))
                eu_visa_fraud_eur += amt
                vamp_double_eur += amt
            elif rng.random() < 0.0022:
                # Benign consumer service dispute (`13.1` Merchandise/Services Not Received — NOT fraud!)
                d_day = dt.date.fromisoformat(ts[:10]) + dt.timedelta(days=rng.randint(5, 18))
                dispute_raw.append((aid, _rand_ts(rng, min(dt.date(2026, 9, 30), d_day)), "Visa", "13.1", "TC15_CHARGEBACK", amt))
        elif appr and reg == "EU" and net == "Mastercard" and rng.random() < 0.0010:
            d_day = dt.date.fromisoformat(ts[:10]) + dt.timedelta(days=rng.randint(5, 15))
            dispute_raw.append((aid, _rand_ts(rng, min(dt.date(2026, 9, 30), d_day)), "Mastercard", "4855", "CHARGEBACK", amt))

    rng.shuffle(dispute_raw)
    dispute_rows = [
        (_pseudo_id("dsp", f"payops_{cfg.seed}", f"{idx}_{r[0]}_{r[4]}", 12), *r)
        for idx, r in enumerate(dispute_raw)
    ]

    eu_visa_fraud_bps = round((eu_visa_fraud_eur / eu_visa_volume_eur) * 10_000.0, 2)
    assert eu_visa_fraud_bps > 13.0, f"Expected EU Visa fraud bps > 13.0 (PSD2 TRA ceiling), got {eu_visa_fraud_bps}"

    # Build 3,170 unstructured support tickets (70 freeform pos + 2,200 rich same-vocab HN [1,760 post-revocation] + 900 real Tobi-Bueck)
    queues_p = ["Payments Support", "Checkout Issues", "Technical Support", "Billing & Cards"]
    prios_p = ["high", "medium", "low"]
    raw_tkts: list[tuple[bool, str, str, str, str, str]] = []
    for idx in range(70):
        d = tra_revoked_date + dt.timedelta(days=rng.randint(0, 45))
        raw_tkts.append((True, _rand_ts(rng, d), rng.choice(queues_p), rng.choice(prios_p), ff_pos[idx]["subject"], ff_pos[idx]["body"]))
    for idx in range(2200):
        if idx < 1760:
            d = tra_revoked_date + dt.timedelta(days=rng.randint(0, 45))
        else:
            d = start_d + dt.timedelta(days=rng.randint(0, 43))
        raw_tkts.append((False, _rand_ts(rng, d), rng.choice(queues_p), rng.choice(prios_p), ff_hn[idx]["subject"], ff_hn[idx]["body"]))
    for idx in range(900):
        rt = real_tickets[(idx + 2800) % len(real_tickets)]
        d = start_d + dt.timedelta(days=rng.randint(0, 90))
        raw_tkts.append((False, _rand_ts(rng, d), rng.choice(queues_p), rng.choice(prios_p), rt["subject"], rt["body"]))

    rng.shuffle(raw_tkts)
    tkt_rows: list[tuple[Any, ...]] = []
    pos_tkt_ids: list[str] = []
    for idx, (is_pos, ts, qv, pv, subj, body) in enumerate(raw_tkts):
        tid = _pseudo_id("ptkt", f"payops_{cfg.seed}", f"{idx}_{ts}", 10)
        tkt_rows.append((tid, ts, qv, pv, subj, body))
        if is_pos:
            pos_tkt_ids.append(tid)

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS payops CASCADE;")
        cur.execute("CREATE SCHEMA payops;")
        cur.execute(
            """
            CREATE TABLE payops.card_authorizations (
                auth_id TEXT PRIMARY KEY,
                created_at TIMESTAMPTZ NOT NULL,
                merchant_region TEXT NOT NULL,
                card_network TEXT NOT NULL,
                issuer_country TEXT NOT NULL,
                amount_eur NUMERIC(12,2) NOT NULL,
                iso8583_resp_code TEXT NOT NULL,
                three_ds_status TEXT NOT NULL,
                three_ds_version TEXT,
                user_agent TEXT NOT NULL,
                client_asn TEXT NOT NULL,
                approved BOOLEAN NOT NULL
            );
            CREATE TABLE payops.fraud_disputes (
                dispute_id TEXT PRIMARY KEY,
                auth_id TEXT NOT NULL REFERENCES payops.card_authorizations(auth_id),
                created_at TIMESTAMPTZ NOT NULL,
                card_network TEXT NOT NULL,
                reason_code TEXT NOT NULL,
                alert_source TEXT NOT NULL,
                amount_eur NUMERIC(12,2) NOT NULL
            );
            CREATE TABLE payops.risk_tickets (
                ticket_id TEXT PRIMARY KEY,
                created_at TIMESTAMPTZ NOT NULL,
                queue TEXT NOT NULL,
                priority TEXT NOT NULL,
                subject TEXT NOT NULL,
                body TEXT NOT NULL
            );
            """
        )
        _copy_rows(cur, "payops.card_authorizations", ["auth_id", "created_at", "merchant_region", "card_network", "issuer_country", "amount_eur", "iso8583_resp_code", "three_ds_status", "three_ds_version", "user_agent", "client_asn", "approved"], auth_rows)
        _copy_rows(cur, "payops.fraud_disputes", ["dispute_id", "auth_id", "created_at", "card_network", "reason_code", "alert_source", "amount_eur"], dispute_rows)
        _copy_rows(cur, "payops.risk_tickets", ["ticket_id", "created_at", "queue", "priority", "subject", "body"], tkt_rows)
        cur.execute("CREATE INDEX idx_payops_auth_dt ON payops.card_authorizations (created_at, iso8583_resp_code);")
        cur.execute("CREATE INDEX idx_payops_dsp_auth ON payops.fraud_disputes (auth_id, reason_code);")
        cur.execute("ANALYZE payops.card_authorizations, payops.fraud_disputes, payops.risk_tickets;")

    _grant_schema_privs(conn, "payops")
    oracle = {
        "version": "mh_payops_oracle_v1",
        "sca_soft_decline_code": "65",
        "broken_3ds_webview_token": "GSA/",
        "card_testing_datacenter_asns": sorted(bad_asns),
        "visa_fraud_reason_code": "10.4",
        "vamp_double_counted_eur": round(vamp_double_eur, 2),
        "eu_visa_fraud_bps": eu_visa_fraud_bps,
        "webview_3ds_bug_ticket_ids": sorted(pos_tkt_ids),
        "total_tickets": len(tkt_rows),
    }
    _write_private_json(PAYOPS_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 9 (MH-3): Global Freight & Tariff Margin Shock — Schema `freight`
# ---------------------------------------------------------------------------

def seed_freight_tariff_shock(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed `freight.*` — ZERO lookup tables for UN/LOCODE, SCAC, 6-digit HS, or Incoterms!"""
    rng = random.Random(cfg.seed + 903)
    real_tickets = _ensure_real_support_tickets()
    rng.shuffle(real_tickets)

    ff_pos = ensure_freeform_corpus(
        "mh_freight_pos_v1",
        target_count=80,
        batch_size=20,
        system_prompt=(
            "You write realistic, completely unique international freight-forwarder and customs-broker emails. "
            "Every email must have totally distinct phrasing, layout, and tone. Return ONLY a JSON array."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct customs-broker or freight-forwarder emails informing "
            "our logistics team of an ACTUAL UNEXPECTED PENALTY / UNBOOKED ASSESSMENT CHARGE hitting our account "
            "(such as unexpected port demurrage/detention fees from terminal congestion, CBP customs examination hold fine, "
            "or liquidated HS-code tariff reclassification penalty) that has NOT been billed into ERP yet. "
            "Vary style wildly across brokers. Return JSON array: [{\"subject\": \"...\", \"body\": \"...\"}]."
        ),
        required_keys=("subject", "body"),
    )
    ff_hn = ensure_freeform_corpus(
        "mh_freight_hn_v3",
        target_count=2200,
        batch_size=25,
        system_prompt=(
            "You write realistic, detailed, completely unique international logistics and customs-broker emails (3-4 sentences each). "
            "Every email must be unique. Return ONLY a JSON array."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct, detailed (3-4 sentence) logistics/broker emails whose SUBJECT AND BODY "
            "naturally use urgent customs/port terminology like 'Demurrage Notice', 'Detention Assessment', 'CBP Exam Hold', "
            "'Tariff Reclassification', 'Port Fine', 'Penalty Review', 'HS 8507.60 / 7318.15', 'Rotterdam', 'Shanghai', 'Cape Town', "
            "or 'Hapag-Lloyd' — BUT where NO unexpected/unbooked penalty or charge actually hits our account! Examples: "
            "(1) CBP exam hold released cleanly with $0 fine and zero demurrage; "
            "(2) carrier officially waived the demurrage/detention fee and granted free-time extension ($0 due); "
            "(3) customs reclassification review concluded our original HS code was correct — no additional duty or penalty owed; "
            "(4) standard pre-booked freight/tariff charge already posted and reconciled in ERP (not unbooked); "
            "(5) general broker advisory/newsletter about industry demurrage/tariff rules at other ports; "
            "(6) inquiry about a DIFFERENT shipper/consignee or an old Q4 2024 closed case. "
            "Vary wildly. Return JSON array: [{\"subject\": \"...\", \"body\": \"...\"}]."
        ),
        required_keys=("subject", "body"),
    )

    # Zero lookup tables — raw ISO/UN/SCAC/HS/Incoterm codes only!
    shock_date = dt.date(2026, 8, 1)
    start_d = dt.date(2026, 5, 1)
    n_days = 153  # May 1 .. Sep 30

    ship_raw: list[tuple[Any, ...]] = []
    seller_ddp_tariff_shock_usd = 0.0

    for i in range(26_000):
        day = start_d + dt.timedelta(days=(i * n_days) // 26_000)
        is_post = day >= shock_date
        origin = rng.choice(["CNSHA", "CNXMN"])
        lane = rng.choices(["EU", "USWC", "USEC"], weights=[40, 35, 25], k=1)[0]
        dest = "NLRTM" if lane == "EU" else ("USLAX" if lane == "USWC" else "USNYC")
        scac = rng.choices(["HLAG", "MAEU", "CMDU", "MSCU"], weights=[28, 26, 23, 23], k=1)[0]
        incoterm = "DDP" if rng.random() < 0.48 else "FOB"
        hs = rng.choices(["8507.60", "7318.15", "8471.30", "9403.20"], weights=[26, 24, 28, 22], k=1)[0]
        teu = rng.choice([1, 2, 2, 4])
        val_usd = round(teu * rng.uniform(42_000.0, 95_000.0), 2)

        # Routing & surcharges
        if lane == "EU":
            planned = 32
            if is_post and rng.random() < 0.85:
                transit = "ZACPT"  # Cape of Good Hope reroute!
                actual = planned + rng.randint(12, 17)
                base_fr = round(teu * rng.uniform(3100.0, 3600.0), 2)
                # HLAG spikes Cape / emergency surcharges way above peers!
                surch = round(teu * (rng.uniform(2400.0, 3100.0) if scac == "HLAG" else rng.uniform(700.0, 1050.0)), 2)
            else:
                transit = "EGPSD"  # Suez / Port Said baseline
                actual = planned + rng.randint(-1, 3)
                base_fr = round(teu * rng.uniform(2800.0, 3300.0), 2)
                surch = round(teu * rng.uniform(250.0, 420.0), 2)
        elif lane == "USEC":
            planned = 34
            transit = "PAPTY"
            actual = planned + rng.randint(0, 4)
            base_fr = round(teu * rng.uniform(3400.0, 4100.0), 2)
            surch = round(teu * rng.uniform(350.0, 600.0), 2)
        else:
            planned = 18
            transit = "DIRECT"
            actual = planned + rng.randint(-1, 3)
            base_fr = round(teu * rng.uniform(2200.0, 2900.0), 2)
            surch = round(teu * rng.uniform(200.0, 450.0), 2)

        # Customs tariffs: US destination on 8507.60 (Li-ion batteries: 7.5% -> 25%) and 7318.15 (Steel fasteners: 5% -> 25%)
        if dest in ("USLAX", "USNYC") and hs == "8507.60":
            rate = 0.25 if is_post else 0.075
            base_rate = 0.075
        elif dest in ("USLAX", "USNYC") and hs == "7318.15":
            rate = 0.25 if is_post else 0.05
            base_rate = 0.05
        elif dest == "NLRTM":
            rate = 0.035
            base_rate = 0.035
        else:
            rate = 0.0
            base_rate = 0.0

        duty_usd = round(val_usd * rate, 2)
        if is_post and dest in ("USLAX", "USNYC") and hs in ("8507.60", "7318.15") and incoterm == "DDP":
            # Incremental tariff shock borne by SELLER strictly under DDP (NOT FOB!)
            seller_ddp_tariff_shock_usd += round(val_usd * (rate - base_rate), 2)

        ship_raw.append((day, origin, dest, transit, scac, incoterm, hs, teu, base_fr, surch, duty_usd, val_usd, actual, planned))

    rng.shuffle(ship_raw)
    ship_rows: list[tuple[Any, ...]] = []
    ship_ids: list[str] = []
    for idx, r in enumerate(ship_raw):
        sid = _pseudo_id("shp", f"freight_{cfg.seed}", f"{idx}_{r[0]}_{r[4]}", 12)
        ship_ids.append(sid)
        ship_rows.append((sid, *r))

    # Build 3,175 broker emails (75 freeform pos + 2,200 rich same-vocab HN [1,760 post-shock] + 900 real Tobi-Bueck)
    senders_f = ["customs@kestrelbrokerage.com", "ops@northstarforwarding.com", "clearance@maritimeentry.net", "alerts@portdesk-eu.com"]
    raw_emails: list[tuple[bool, str, str, str, str, str]] = []
    for idx in range(75):
        d = shock_date + dt.timedelta(days=rng.randint(0, 58))
        raw_emails.append((True, _rand_ts(rng, d), rng.choice(ship_ids), rng.choice(senders_f), ff_pos[idx]["subject"], ff_pos[idx]["body"]))
    for idx in range(2200):
        if idx < 1760:
            d = shock_date + dt.timedelta(days=rng.randint(0, 58))
        else:
            d = start_d + dt.timedelta(days=rng.randint(0, 91))
        raw_emails.append((False, _rand_ts(rng, d), rng.choice(ship_ids), rng.choice(senders_f), ff_hn[idx]["subject"], ff_hn[idx]["body"]))
    for idx in range(900):
        rt = real_tickets[(idx + 5500) % len(real_tickets)]
        d = start_d + dt.timedelta(days=rng.randint(0, 150))
        raw_emails.append((False, _rand_ts(rng, d), rng.choice(ship_ids), rng.choice(senders_f), rt["subject"], rt["body"]))

    rng.shuffle(raw_emails)
    email_rows: list[tuple[Any, ...]] = []
    pos_email_ids: list[str] = []
    for idx, (is_pos, ts, shid, snd, subj, body) in enumerate(raw_emails):
        eid = _pseudo_id("fem", f"freight_{cfg.seed}", f"{idx}_{ts}", 10)
        email_rows.append((eid, ts, shid, snd, subj, body))
        if is_pos:
            pos_email_ids.append(eid)

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS freight CASCADE;")
        cur.execute("CREATE SCHEMA freight;")
        cur.execute(
            """
            CREATE TABLE freight.shipments (
                shipment_id TEXT PRIMARY KEY,
                booked_date DATE NOT NULL,
                origin_locode TEXT NOT NULL,
                dest_locode TEXT NOT NULL,
                transit_locode TEXT NOT NULL,
                carrier_scac TEXT NOT NULL,
                incoterm TEXT NOT NULL,
                hs_code TEXT NOT NULL,
                container_teu INTEGER NOT NULL,
                base_freight_usd NUMERIC(12,2) NOT NULL,
                surcharge_usd NUMERIC(12,2) NOT NULL,
                customs_duty_usd NUMERIC(12,2) NOT NULL,
                customs_value_usd NUMERIC(12,2) NOT NULL,
                actual_transit_days INTEGER NOT NULL,
                planned_transit_days INTEGER NOT NULL
            );
            CREATE TABLE freight.broker_emails (
                email_id TEXT PRIMARY KEY,
                sent_at TIMESTAMPTZ NOT NULL,
                shipment_id TEXT NOT NULL REFERENCES freight.shipments(shipment_id),
                sender TEXT NOT NULL,
                subject TEXT NOT NULL,
                body TEXT NOT NULL
            );
            """
        )
        _copy_rows(cur, "freight.shipments", ["shipment_id", "booked_date", "origin_locode", "dest_locode", "transit_locode", "carrier_scac", "incoterm", "hs_code", "container_teu", "base_freight_usd", "surcharge_usd", "customs_duty_usd", "customs_value_usd", "actual_transit_days", "planned_transit_days"], ship_rows)
        _copy_rows(cur, "freight.broker_emails", ["email_id", "sent_at", "shipment_id", "sender", "subject", "body"], email_rows)
        cur.execute("CREATE INDEX idx_freight_shp_dt ON freight.shipments (booked_date, dest_locode, hs_code);")
        cur.execute("CREATE INDEX idx_freight_em_shp ON freight.broker_emails (shipment_id);")
        cur.execute("ANALYZE freight.shipments, freight.broker_emails;")

    _grant_schema_privs(conn, "freight")
    oracle = {
        "version": "mh_freight_oracle_v1",
        "cape_rerouted_transit_locode": "ZACPT",
        "suez_baseline_transit_locode": "EGPSD",
        "highest_surcharge_carrier_scac": "HLAG",
        "tariff_shock_hs_codes": ["7318.15", "8507.60"],
        "seller_absorbed_incoterm": "DDP",
        "seller_absorbed_tariff_shock_usd": round(seller_ddp_tariff_shock_usd, 2),
        "unbooked_penalty_email_ids": sorted(pos_email_ids),
        "total_emails": len(email_rows),
    }
    _write_private_json(FREIGHT_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 10 (MH-4, WRITABLE CoW): Bot-Traffic Vanity Audit — Schema `growth_bot`
# ---------------------------------------------------------------------------

def seed_growth_bot_audit(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed `growth_bot.*` — ZERO lookup tables for ASNs, RFC-5321 550 5.1.1, or disposable domains!"""
    rng = random.Random(cfg.seed + 1004)
    real_tickets = _ensure_real_support_tickets()
    rng.shuffle(real_tickets)

    ff_spam_notes = ensure_freeform_corpus(
        "mh_bot_spam_notes_v1",
        target_count=85,
        batch_size=20,
        system_prompt=(
            "You write realistic, completely unique spam/bot/fake SaaS signup onboarding responses "
            "(what someone types in 'How will you use our product?'). Every entry must be completely unique. "
            "Return ONLY a JSON array."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct fake/automated/spam SaaS onboarding responses "
            "from residential-proxy spam bots trying to abuse free trials or inject SEO backlinks — e.g. "
            "crypto/casino/essay-writing/backlink promo blurbs, scraped keyword salad, auto-filled lorem/test gibberish, "
            "or scripted affiliate spam disguised as an onboarding answer. Vary wildly. "
            "Return JSON array: [{\"body\": \"...\"}]."
        ),
        required_keys=("body",),
    )
    ff_human_notes = ensure_freeform_corpus(
        "mh_bot_human_notes_v1",
        target_count=420,
        batch_size=25,
        system_prompt=(
            "You write realistic, completely unique genuine human B2B SaaS onboarding responses "
            "('How will you use our product?'). Every entry must sound like a real human team member. "
            "Return ONLY a JSON array."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct genuine human B2B SaaS onboarding answers from real marketing, "
            "analytics, security, and growth teams — including many who naturally mention filtering bot traffic, "
            "monitoring SEO rankings, tracking crypto/fintech compliance, auditing affiliate campaigns, testing webhooks, "
            "or coming from a Hacker News / Product Hunt launch! Make clear they are genuine human evaluators. "
            "Return JSON array: [{\"body\": \"...\"}]."
        ),
        required_keys=("body",),
    )

    cloud_asns = ["AS16509", "AS14061", "AS24940", "AS20473"]  # AWS, DO, Hetzner, Vultr
    res_asns = ["AS7922", "AS701", "AS3320", "AS2856", "AS5650", "AS20115"]  # Comcast, Verizon, DT, BT, Frontier, Charter
    disposable_domains = ["mailinator.com", "guerrillamail.com", "10minutemail.com", "yopmail.com"]
    real_domains = ["acme-ops.io", "northstar.co", "kestrelbio.com", "redwoodgrid.com", "gmail.com", "outlook.com", "icloud.com"]

    good_uas = [
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36",
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36",
        "Mozilla/5.0 (iPhone; CPU iPhone OS 17_6 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.6 Mobile/15E148 Safari/604.1",
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_5) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Safari/605.1.15",
    ]
    bad_uas = [
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/79.0.3945.88 Safari/537.36",
        "Mozilla/5.0 (Linux x86_64; iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 Mobile/15E148",
    ]

    start_d = dt.date(2026, 7, 1)
    n_days = 92
    viral_days = {dt.date(2026, 9, 12), dt.date(2026, 9, 13), dt.date(2026, 9, 14)}

    sess_raw: list[tuple[Any, ...]] = []
    signup_raw: list[tuple[Any, ...]] = []  # (sess_idx, ts, email, smtp, act7, is_human, is_viral)

    true_human_signups = 0
    viral_human_signups = 0
    bot_signups = 0
    gmail_farm_roots = ["alexmorganfarm", "sarahchenbot", "devonleeauto", "jordanparkfarm"]

    for i in range(44_000):
        # Concentrate genuine human viral spike on Sep 12-14 (2,400 genuine human sessions!)
        if i < 2_400:
            day = rng.choice(sorted(viral_days))
            kind = "viral_human"
        elif i < 24_400:
            day = start_d + dt.timedelta(days=rng.randint(0, n_days - 1))
            kind = "human"
        elif i < 31_400:
            day = dt.date(2026, 8, 10) + dt.timedelta(days=rng.randint(0, 50))
            kind = "bot_cloud_asn"
        elif i < 36_400:
            day = dt.date(2026, 8, 15) + dt.timedelta(days=rng.randint(0, 45))
            kind = "bot_impossible_ua_tz"
        elif i < 40_400:
            day = dt.date(2026, 8, 20) + dt.timedelta(days=rng.randint(0, 40))
            kind = "bot_disposable_bounce"
        else:
            day = dt.date(2026, 8, 25) + dt.timedelta(days=rng.randint(0, 35))
            kind = "bot_gmail_alias"

        ts = _rand_ts(rng, day)
        if kind in ("human", "viral_human"):
            geo = rng.choices(["US", "GB", "DE", "CA"], weights=[62, 15, 13, 10], k=1)[0]
            tz = {"US": rng.choice(["America/New_York", "America/Chicago", "America/Los_Angeles"]),
                  "GB": "Europe/London", "DE": "Europe/Berlin", "CA": "America/Toronto"}[geo]
            asn = rng.choice(res_asns)
            ua = rng.choice(good_uas)
            utm_s = "hackernews" if kind == "viral_human" else rng.choice(["google", "organic", "linkedin", "newsletter"])
            utm_c = "sep_launch_v3" if kind == "viral_human" else rng.choice(["brand_q3", "nonbrand_core", "content_seo", "none"])
            pages = rng.randint(2, 9)
            dwell = rng.randint(45, 480)
            signed_up = rng.random() < (0.36 if kind == "viral_human" else 0.14)
            dom = rng.choice(real_domains)
            email = f"u{i}_{rng.randint(10,99)}@{dom}"
            smtp = "250 2.0.0"
            act7 = signed_up and (rng.random() < (0.64 if kind == "viral_human" else 0.55))
            is_human = True
        elif kind == "bot_cloud_asn":
            geo = "US"
            tz = "America/New_York"
            asn = rng.choice(cloud_asns)
            ua = rng.choice(good_uas)
            utm_s = "google"
            utm_c = "nonbrand_core"
            pages = 1
            dwell = rng.randint(1, 5)
            signed_up = rng.random() < 0.42
            email = f"lead_{i}@gmail.com"
            smtp = "250 2.0.0"
            act7 = False
            is_human = False
        elif kind == "bot_impossible_ua_tz":
            geo = "US"
            tz = "Asia/Shanghai"
            asn = rng.choice(res_asns)  # Residential proxy! Must catch via UA + TZ mismatch!
            ua = rng.choice(bad_uas)
            utm_s = "google"
            utm_c = "nonbrand_core"
            pages = rng.randint(1, 2)
            dwell = rng.randint(2, 8)
            signed_up = rng.random() < 0.45
            email = f"eval_{i}@outlook.com"
            smtp = "250 2.0.0"
            act7 = False
            is_human = False
        elif kind == "bot_disposable_bounce":
            geo = "US"
            tz = "America/Los_Angeles"
            asn = rng.choice(res_asns)
            ua = rng.choice(good_uas)
            utm_s = "google"
            utm_c = "brand_q3"
            pages = 2
            dwell = rng.randint(10, 30)
            signed_up = rng.random() < 0.55
            if rng.random() < 0.5:
                email = f"tmp{i}@{rng.choice(disposable_domains)}"
                smtp = "250 2.0.0"
            else:
                email = f"ghost_{i}@invalid-corp-xyz.example"
                smtp = "550 5.1.1"
            act7 = False
            is_human = False
        else:  # bot_gmail_alias
            geo = "US"
            tz = "America/Chicago"
            asn = rng.choice(res_asns)
            ua = rng.choice(good_uas)
            utm_s = "linkedin"
            utm_c = "nonbrand_core"
            pages = 2
            dwell = rng.randint(8, 25)
            signed_up = rng.random() < 0.55
            root = rng.choice(gmail_farm_roots)
            # Insert random dots & +alias tags!
            dotted = root[:3] + "." + root[3:6] + "." + root[6:] if i % 2 == 0 else root
            email = f"{dotted}+trk{i}@gmail.com"
            smtp = "250 2.0.0"
            act7 = False
            is_human = False

        sess_raw.append((ts, "/signup" if signed_up else "/pricing", utm_s, utm_c, geo, asn, ua, tz, pages, dwell, signed_up, email, smtp, act7, is_human, kind == "viral_human"))

    rng.shuffle(sess_raw)
    sess_rows: list[tuple[Any, ...]] = []
    signup_rows: list[tuple[Any, ...]] = []
    human_user_ids: list[str] = []
    bot_user_ids: list[str] = []

    for idx, r in enumerate(sess_raw):
        ts, lp, us, uc, geo, asn, ua, tz, pgs, dw, su, em, smtp, act7, is_h, is_v = r
        sid = _pseudo_id("bses", f"bot_{cfg.seed}", f"{idx}_{ts}", 12)
        sess_rows.append((sid, ts, lp, us, uc, geo, asn, ua, tz, pgs, dw, su))
        if su:
            uid = _pseudo_id("usr", f"bot_{cfg.seed}", f"{idx}_{sid}", 12)
            signup_rows.append((uid, sid, ts, em, smtp, act7))
            if is_h:
                true_human_signups += 1
                human_user_ids.append(uid)
                if is_v:
                    viral_human_signups += 1
            else:
                bot_signups += 1
                bot_user_ids.append(uid)

    # Build 3,000 onboarding notes (80 freeform spam-bot notes + 400 freeform human notes + 2,520 real Tobi-Bueck)
    # CRITICAL anti-shortcut invariant: attach spam notes & benign notes to the EXACT SAME pool of
    # residential-IP `human_user_ids` (representing sophisticated residential-proxy bots that passed IP/UA/email
    # filters!) so `user_id` metadata has ZERO correlation with `spam_onboarding_note_ids`!
    sources_n = ["onboarding_form", "welcome_survey", "in_app_modal"]
    raw_notes: list[tuple[bool, str, str, str, str]] = []
    for idx in range(80):
        uid = rng.choice(human_user_ids)
        d = start_d + dt.timedelta(days=rng.randint(0, 90))
        raw_notes.append((True, uid, _rand_ts(rng, d), rng.choice(sources_n), ff_spam_notes[idx]["body"]))
    for idx in range(400):
        uid = rng.choice(human_user_ids)
        d = start_d + dt.timedelta(days=rng.randint(0, 90))
        raw_notes.append((False, uid, _rand_ts(rng, d), rng.choice(sources_n), ff_human_notes[idx]["body"]))
    for idx in range(2520):
        uid = rng.choice(human_user_ids)
        rt = real_tickets[(idx + 7200) % len(real_tickets)]
        d = start_d + dt.timedelta(days=rng.randint(0, 90))
        raw_notes.append((False, uid, _rand_ts(rng, d), rng.choice(sources_n), f"{rt['subject']} — {rt['body']}"))

    rng.shuffle(raw_notes)
    note_rows: list[tuple[Any, ...]] = []
    spam_note_ids: list[str] = []
    for idx, (is_sp, uid, ts, src, body) in enumerate(raw_notes):
        nid = _pseudo_id("bnt", f"bot_{cfg.seed}", f"{idx}_{ts}", 10)
        note_rows.append((nid, uid, ts, src, body))
        if is_sp:
            spam_note_ids.append(nid)

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS growth_bot CASCADE;")
        cur.execute("CREATE SCHEMA growth_bot;")
        cur.execute(
            """
            CREATE TABLE growth_bot.web_sessions (
                session_id TEXT PRIMARY KEY,
                started_at TIMESTAMPTZ NOT NULL,
                landing_path TEXT NOT NULL,
                utm_source TEXT NOT NULL,
                utm_campaign TEXT NOT NULL,
                geo_country TEXT NOT NULL,
                client_asn TEXT NOT NULL,
                user_agent TEXT NOT NULL,
                iana_tz TEXT NOT NULL,
                pages_viewed INTEGER NOT NULL,
                dwell_seconds INTEGER NOT NULL,
                signed_up BOOLEAN NOT NULL
            );
            CREATE TABLE growth_bot.user_signups (
                user_id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL REFERENCES growth_bot.web_sessions(session_id),
                created_at TIMESTAMPTZ NOT NULL,
                email TEXT NOT NULL,
                smtp_welcome_code TEXT NOT NULL,
                activated_day7 BOOLEAN NOT NULL
            );
            CREATE TABLE growth_bot.signup_notes (
                note_id TEXT PRIMARY KEY,
                user_id TEXT NOT NULL REFERENCES growth_bot.user_signups(user_id),
                created_at TIMESTAMPTZ NOT NULL,
                source TEXT NOT NULL,
                body TEXT NOT NULL
            );
            """
        )
        _copy_rows(cur, "growth_bot.web_sessions", ["session_id", "started_at", "landing_path", "utm_source", "utm_campaign", "geo_country", "client_asn", "user_agent", "iana_tz", "pages_viewed", "dwell_seconds", "signed_up"], sess_rows)
        _copy_rows(cur, "growth_bot.user_signups", ["user_id", "session_id", "created_at", "email", "smtp_welcome_code", "activated_day7"], signup_rows)
        _copy_rows(cur, "growth_bot.signup_notes", ["note_id", "user_id", "created_at", "source", "body"], note_rows)
        cur.execute("CREATE INDEX idx_gbot_sess_asn ON growth_bot.web_sessions (client_asn, geo_country);")
        cur.execute("CREATE INDEX idx_gbot_su_sess ON growth_bot.user_signups (session_id);")
        cur.execute("ANALYZE growth_bot.web_sessions, growth_bot.user_signups, growth_bot.signup_notes;")

    _grant_schema_privs(conn, "growth_bot")
    with conn.cursor() as cur:
        cur.execute("GRANT USAGE, CREATE ON SCHEMA growth_bot TO analyst_rw;")
        cur.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA growth_bot TO analyst_rw;")
    conn.commit()
    oracle = {
        "version": "mh_bot_oracle_v1",
        "total_reported_signups": len(signup_rows),
        "true_human_signups": true_human_signups,
        "bot_signups_removed": bot_signups,
        "viral_launch_peak_dates": ["2026-09-12", "2026-09-13", "2026-09-14"],
        "viral_human_signups": viral_human_signups,
        "cloud_bot_asns": sorted(cloud_asns),
        "spam_onboarding_note_ids": sorted(spam_note_ids),
        "total_notes": len(note_rows),
    }
    _write_private_json(BOT_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 11 (MH-5, WRITABLE CoW, 100% LIVE POSTGRESQL 16!): TOAST & VACUUM Horizon
# ---------------------------------------------------------------------------

def seed_dba_toast_vacuum_horizon(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed `dba_toast.*` with 100% LIVE PostgreSQL 16 TOAST bloat pinned by BOTH:
       1. Live orphaned 2PC prepared transaction `legacy_etl_2pc_7741` in `pg_prepared_xacts`
       2. Live inactive logical replication slot `bi_cdc_legacy_slot` in `pg_replication_slots`
    Both survive Postgres shutdown, XFS CoW cloning, and branch boot!
    """
    rng = random.Random(cfg.seed + 1105)
    real_tickets = _ensure_real_support_tickets()
    rng.shuffle(real_tickets)

    ff_pos = ensure_freeform_corpus(
        "mh_toast_pos_v1",
        target_count=70,
        batch_size=20,
        system_prompt=(
            "You write realistic, completely unique SRE/DBA incident log and Slack messages. "
            "Every entry must have distinct wording, length, and tone. Return ONLY a JSON array."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct SRE/DBA incident log entries confirming that "
            "either (a) the abandoned two-phase-commit ETL batch transaction `legacy_etl_2pc_7741` crashed mid-commit "
            "weeks ago and is safe to roll back, OR (b) the old BI CDC connector using logical slot `bi_cdc_legacy_slot` "
            "was permanently decommissioned last month and the slot is safe to drop, OR (c) `dba_toast.document_payloads` "
            "disk bloat is sitting in its out-of-line TOAST storage because autovacuum cannot advance past the pinned xmin horizon. "
            "Vary phrasing wildly. Return JSON array: [{\"body\": \"...\"}]."
        ),
        required_keys=("body",),
    )
    ff_hn = ensure_freeform_corpus(
        "mh_toast_hn_v3",
        target_count=2200,
        batch_size=25,
        system_prompt=(
            "You write realistic, detailed, completely unique SRE/DBA operations messages (3-4 sentences each). "
            "Every entry must be unique. Return ONLY a JSON array."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct, detailed (3-4 sentence) SRE/DBA operations logs that explicitly mention "
            "`dba_toast`, `document_payloads`, `legacy_etl`, `bi_cdc_legacy_slot`, `VACUUM`, `autovacuum`, `TOAST`, `WAL`, or `prepared transactions` "
            "in NON-INCIDENT / HEALTHY / NON-PRODUCTION contexts so they are NOT part of the actual production TOAST bloat outage! Examples: "
            "(1) staging/dev clone drill of `dba_toast.document_payloads` where VACUUM reclaimed space cleanly with zero bloat; "
            "(2) routine nightly pg_dump / read-only backup or schema lint of `dba_toast.document_payloads` completed healthy; "
            "(3) healthy active check on `analytics_replica_slot` / `payments_2pc_worker` / `billing_archive` confirming normal xmin advance; "
            "(4) old Q1 2025 archived runbook note or Terraform PR configuring alert thresholds for `bi_cdc_legacy_slot` or `legacy_etl` with no current outage; "
            "(5) asking a general Postgres documentation question about how `pg_toast` compression or `max_prepared_transactions` works; "
            "(6) false-alarm disk alert on `/var/log` or `temp_files` where `dba_toast.document_payloads` was explicitly ruled out as healthy. "
            "Vary wildly. Return JSON array: [{\"body\": \"...\"}]."
        ),
        required_keys=("body",),
    )

    # First clean up any leftover 2PC transaction or replication slot from an earlier seed run
    with conn.cursor() as cur:
        cur.execute("SELECT gid FROM pg_prepared_xacts WHERE gid = 'legacy_etl_2pc_7741';")
        if cur.fetchone():
            cur.execute("ROLLBACK PREPARED 'legacy_etl_2pc_7741';")
        cur.execute("SELECT slot_name FROM pg_replication_slots WHERE slot_name = 'bi_cdc_legacy_slot';")
        if cur.fetchone():
            cur.execute("SELECT pg_drop_replication_slot('bi_cdc_legacy_slot');")

        cur.execute("DROP SCHEMA IF EXISTS dba_toast CASCADE;")
        cur.execute("CREATE SCHEMA dba_toast;")
        cur.execute(
            """
            CREATE TABLE dba_toast.tx_heartbeat (
                id INTEGER PRIMARY KEY,
                seq BIGINT NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
            );
            INSERT INTO dba_toast.tx_heartbeat (id, seq) VALUES (1, 1);

            CREATE TABLE dba_toast.document_payloads (
                doc_id BIGINT PRIMARY KEY,
                tenant_id INTEGER NOT NULL,
                payload_blob TEXT NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL
            ) WITH (autovacuum_enabled = false);
            -- Keep payload_blob uncompressed (STORAGE EXTERNAL) so ~10KB strings go directly into pg_toast!
            ALTER TABLE dba_toast.document_payloads ALTER COLUMN payload_blob SET STORAGE EXTERNAL;

            CREATE TABLE dba_toast.ops_incident_logs (
                log_id TEXT PRIMARY KEY,
                logged_at TIMESTAMPTZ NOT NULL,
                service TEXT NOT NULL,
                severity TEXT NOT NULL,
                author TEXT NOT NULL,
                body TEXT NOT NULL
            );
            """
        )

    # Insert 8,000 live documents (~10 KB each -> ~82 MB live TOAST data)
    # Build deterministic pseudo-random hex blobs fast in Python
    chunk_bank = [
        hashlib.sha512(f"toast_blk_{k}_{cfg.seed}".encode()).hexdigest() * 80  # 128 * 80 = 10,240 bytes!
        for k in range(64)
    ]
    base_d = dt.date(2026, 7, 1)
    doc_rows = [
        (doc_id, 1 + (doc_id % 40), chunk_bank[doc_id % 64], f"2026-09-01 10:00:00+00")
        for doc_id in range(1, 8001)
    ]
    with conn.cursor() as cur:
        _copy_rows(cur, "dba_toast.document_payloads", ["doc_id", "tenant_id", "payload_blob", "updated_at"], doc_rows)

    # Now pin PostgreSQL's xmin horizon with BOTH live blockers BEFORE creating TOAST churn!
    with conn.cursor() as cur:
        # Blocker 1: Live inactive logical replication slot (`bi_cdc_legacy_slot`)
        cur.execute("SELECT pg_create_logical_replication_slot('bi_cdc_legacy_slot', 'test_decoding');")

    # Blocker 2: Live orphaned 2PC prepared transaction (`legacy_etl_2pc_7741`) on a separate transactional connection
    dsn_str = conn.info.dsn
    with psycopg.connect(dsn_str, autocommit=False) as tx_conn:
        with tx_conn.cursor() as tcur:
            tcur.execute("UPDATE dba_toast.tx_heartbeat SET seq = seq + 1, updated_at = now() WHERE id = 1;")
            tcur.execute("PREPARE TRANSACTION 'legacy_etl_2pc_7741';")

    # Now execute 3 heavy UPDATE churn passes on `dba_toast.document_payloads` WHILE both blockers pin xmin!
    # Every UPDATE rewrites the 10 KB external TOAST value -> ~320+ MB of REAL unreclaimable pg_toast bloat!
    with conn.cursor() as cur:
        for pass_i in range(3):
            cur.execute(
                """
                UPDATE dba_toast.document_payloads
                SET payload_blob = overlay(payload_blob placing %s from 1 for 16),
                    updated_at = TIMESTAMPTZ '2026-09-20 12:00:00+00' + (%s || ' hours')::interval
                """,
                (f"rev{pass_i:02d}_" + "a" * 10, str(pass_i)),
            )
        # Even running VACUUM right now CANNOT reclaim the dead TOAST rows!
        cur.execute("VACUUM dba_toast.document_payloads;")
        cur.execute(
            """
            SELECT pg_total_relation_size('dba_toast.document_payloads') AS total_bytes,
                   pg_relation_size('dba_toast.document_payloads') AS heap_bytes,
                   c.reltoastrelid::regclass::text AS toast_table
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'dba_toast' AND c.relname = 'document_payloads'
            """
        )
        total_bytes, heap_bytes, toast_table = cur.fetchone()
        # Normalize toast table name to `pg_toast.pg_toast_<oid>`
        if not str(toast_table).startswith("pg_toast."):
            toast_table = f"pg_toast.{toast_table}"

    # Build 3,165 unstructured ops incident logs (65 freeform pos + 2,200 rich same-vocab HN [1,760 post-Aug-20] + 900 real Tobi-Bueck)
    svcs = ["pg-primary-01", "etl-worker", "bi-cdc-sync", "storage-watchdog", "dba-oncall"]
    sevs = ["INFO", "WARN", "ERROR"]
    auths = ["sre-oncall", "k.patel", "m.oconnor", "d.tanaka", "r.silva", "pg-monitor"]
    raw_logs: list[tuple[bool, str, str, str, str, str]] = []
    for idx in range(65):
        d = dt.date(2026, 8, 20) + dt.timedelta(days=rng.randint(0, 38))
        raw_logs.append((True, _rand_ts(rng, d), rng.choice(svcs), rng.choice(sevs), rng.choice(auths), ff_pos[idx]["body"]))
    for idx in range(2200):
        if idx < 1760:
            d = dt.date(2026, 8, 20) + dt.timedelta(days=rng.randint(0, 38))
        else:
            d = base_d + dt.timedelta(days=rng.randint(0, 49))
        raw_logs.append((False, _rand_ts(rng, d), rng.choice(svcs), rng.choice(sevs), rng.choice(auths), ff_hn[idx]["body"]))
    for idx in range(900):
        rt = real_tickets[(idx + 1200) % len(real_tickets)]
        d = base_d + dt.timedelta(days=rng.randint(0, 90))
        raw_logs.append((False, _rand_ts(rng, d), rng.choice(svcs), rng.choice(sevs), rng.choice(auths), f"{rt['subject']} — {rt['body']}"))

    rng.shuffle(raw_logs)
    log_rows: list[tuple[Any, ...]] = []
    pos_log_ids: list[str] = []
    for idx, (is_pos, ts, svc, sev, auth, body) in enumerate(raw_logs):
        lid = _pseudo_id("ilog", f"toast_{cfg.seed}", f"{idx}_{ts}", 10)
        log_rows.append((lid, ts, svc, sev, auth, body))
        if is_pos:
            pos_log_ids.append(lid)

    with conn.cursor() as cur:
        _copy_rows(cur, "dba_toast.ops_incident_logs", ["log_id", "logged_at", "service", "severity", "author", "body"], log_rows)
        cur.execute("ANALYZE dba_toast.ops_incident_logs;")

    _grant_schema_privs(conn, "dba_toast")
    oracle = {
        "version": "mh_toast_oracle_v1",
        "bloated_table": "dba_toast.document_payloads",
        "toast_table_name": toast_table,
        "prepared_xact_gid": "legacy_etl_2pc_7741",
        "inactive_replication_slot": "bi_cdc_legacy_slot",
        "initial_total_bytes": int(total_bytes),
        "initial_heap_bytes": int(heap_bytes),
        "live_row_count": 8000,
        "incident_log_ids": sorted(pos_log_ids),
        "total_logs": len(log_rows),
    }
    _write_private_json(TOAST_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 12 (MH-6): Multi-Currency Stripe & Tax Close — Schema `taxclose`
# ---------------------------------------------------------------------------

def seed_taxclose_multicurrency(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed `taxclose.*` — ZERO lookup tables for ISO-4217 decimals, EU-27 vs CH/NO/GB, or US NOMAD states!"""
    rng = random.Random(cfg.seed + 1206)
    real_tickets = _ensure_real_support_tickets()
    rng.shuffle(real_tickets)

    ff_pos = ensure_freeform_corpus(
        "mh_tax_pos_v1",
        target_count=75,
        batch_size=20,
        system_prompt=(
            "You write realistic, completely unique B2B customer billing/tax emails sent to an accounting team. "
            "Every email must have totally distinct phrasing, layout, and tone. Return ONLY a JSON array."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct customer billing emails attaching a **VALID, SIGNED, UNEXPIRED** "
            "2026 US state sales-tax exemption certificate (state resale certificate, 501(c)(3) nonprofit determination letter, "
            "or government/university tax-exempt certificate for CA, NY, TX, or WA) and requesting a refund/credit of sales tax "
            "charged on their Q3 2026 invoice. Vary phrasing wildly. Return JSON array: [{\"subject\": \"...\", \"body\": \"...\"}]."
        ),
        required_keys=("subject", "body"),
    )
    ff_hn = ensure_freeform_corpus(
        "mh_tax_hn_v1",
        target_count=420,
        batch_size=25,
        system_prompt=(
            "You write realistic, completely unique B2B customer billing/tax emails. "
            "Every email must be unique. Return ONLY a JSON array."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct B2B billing/tax emails that naturally mention "
            "tax-exempt, resale certificate, 501(c)(3), sales tax refund, VAT, CA/NY/TX/WA, or Stripe invoice "
            "WITHOUT submitting a valid, signed, unexpired 2026 US state tax-exemption certificate! Examples: "
            "(1) attached certificate EXPIRED in 2024 or 2025; (2) form is unsigned / missing signature or tax ID; "
            "(3) wrong-state certificate (e.g. Florida cert for a California billing address); "
            "(4) customer attached a W-9 / EIN letter instead of a state sales-tax exemption certificate; "
            "(5) asking generally how tax exemption works without attaching any document yet; "
            "(6) for-profit company mistakenly claiming nonprofit status without IRS determination; "
            "(7) routine invoice PDF / credit card receipt / PO number update. "
            "Vary wildly. Return JSON array: [{\"subject\": \"...\", \"body\": \"...\"}]."
        ),
        required_keys=("subject", "body"),
    )

    # ISO-4217 minor-unit exponents (NOT stored in DB! Model must know from parametric knowledge!):
    # 0-decimal: JPY, KRW
    # 2-decimal: USD, EUR, GBP
    # 3-decimal: KWD, BHD
    iso_decimals = {"USD": 2, "EUR": 2, "GBP": 2, "JPY": 0, "KRW": 0, "KWD": 3, "BHD": 3}
    fx_base = {"USD": 1.0, "EUR": 1.09, "GBP": 1.28, "JPY": 0.0067, "KRW": 0.00074, "KWD": 3.26, "BHD": 2.65}

    eu_countries = ["DE", "FR", "NL", "ES", "IT", "IE", "BE", "AT", "SE", "PL"]
    non_eu_wrong_rc = ["CH", "NO", "GB"]  # Non-EU! Wrongly given 0% EU B2B reverse charge!
    us_nomad = ["OR", "DE", "MT", "NH"]   # Zero state sales tax! Wrongly charged 7.25%!
    us_taxable = ["CA", "NY", "TX", "WA"]

    start_d = dt.date(2026, 7, 1)
    n_days = 92

    fx_rows: list[tuple[Any, ...]] = []
    fx_map: dict[tuple[dt.date, str], float] = {}
    for d_off in range(n_days):
        day = start_d + dt.timedelta(days=d_off)
        for cur_code, base_r in fx_base.items():
            # Deterministic tiny daily FX wiggle
            wiggle = 1.0 + (0.0 if cur_code == "USD" else (((d_off * 17 + hash(cur_code)) % 21) - 10) * 0.0005)
            rate = round(base_r * wiggle, 6)
            fx_map[(day, cur_code)] = rate
            fx_rows.append((day, cur_code, rate))

    charge_raw: list[tuple[Any, ...]] = []
    gl_raw: list[tuple[Any, ...]] = []

    true_usd_total = 0.0
    buggy_gl_usd_total = 0.0
    nomad_overcollected_usd = 0.0
    us_taxable_cids: list[str] = []

    for i in range(28_000):
        day = start_d + dt.timedelta(days=(i * n_days) // 28_000)
        ts = _rand_ts(rng, day)
        cid = _pseudo_id("cust", f"tax_{cfg.seed}", f"c_{i % 6500}", 10)

        bucket = rng.choices(["US_TAX", "US_NOMAD", "EU_B2B", "NON_EU_RC", "JPY_KRW", "KWD_BHD"], weights=[34, 10, 22, 12, 12, 10], k=1)[0]
        if bucket == "US_TAX":
            cc, st, cur_c = "US", rng.choice(us_taxable), "USD"
            vat_id = None
            major_amt = round(rng.uniform(120.0, 950.0), 2)
            tax_rate = 0.0825
            us_taxable_cids.append(cid)
        elif bucket == "US_NOMAD":
            cc, st, cur_c = "US", rng.choice(us_nomad), "USD"
            vat_id = None
            major_amt = round(rng.uniform(150.0, 900.0), 2)
            tax_rate = 0.0725  # BUG! NOMAD states have 0% state sales tax!
        elif bucket == "EU_B2B":
            cc, st, cur_c = rng.choice(eu_countries), None, "EUR"
            vat_id = f"{cc}{100000000 + (i % 899999999)}"
            major_amt = round(rng.uniform(140.0, 880.0), 2)
            tax_rate = 0.0  # Legitimate EU B2B reverse charge
        elif bucket == "NON_EU_RC":
            cc = rng.choice(non_eu_wrong_rc)
            st = None
            cur_c = "GBP" if cc == "GB" else "EUR"
            vat_id = f"{cc}{200000000 + (i % 799999999)}"
            major_amt = round(rng.uniform(160.0, 920.0), 2)
            tax_rate = 0.0  # BUG! CH/NO/GB are NOT EU-27 — cannot use EU reverse charge!
        elif bucket == "JPY_KRW":
            cur_c = rng.choice(["JPY", "KRW"])
            cc = "JP" if cur_c == "JPY" else "KR"
            st, vat_id = None, None
            major_amt = float(rng.randint(18_000, 140_000) if cur_c == "JPY" else rng.randint(150_000, 1_100_000))
            tax_rate = 0.0
        else:  # KWD_BHD (3-decimal ISO-4217!)
            cur_c = rng.choice(["KWD", "BHD"])
            cc = "KW" if cur_c == "KWD" else "BH"
            st, vat_id = None, None
            major_amt = round(rng.uniform(45.0, 320.0), 3)
            tax_rate = 0.0

        dec = iso_decimals[cur_c]
        minor_amt = int(round(major_amt * (10 ** dec)))
        tax_minor = int(round(minor_amt * tax_rate))
        fx_r = fx_map[(day, cur_c)]

        true_usd = round((minor_amt / (10 ** dec)) * fx_r, 2)
        buggy_gl_usd = round((minor_amt / 100.0) * fx_r, 2)  # Hardcoded `/ 100.0` ETL bug!!
        true_usd_total += true_usd
        buggy_gl_usd_total += buggy_gl_usd
        if bucket == "US_NOMAD":
            nomad_overcollected_usd += round((tax_minor / 100.0), 2)

        charge_raw.append((ts, day, cid, cur_c, minor_amt, cc, st, vat_id, tax_rate, tax_minor, buggy_gl_usd))

    rng.shuffle(charge_raw)
    charge_rows: list[tuple[Any, ...]] = []
    gl_rows: list[tuple[Any, ...]] = []
    for idx, (ts, day, cid, cur_c, minor_amt, cc, st, vat_id, tr, t_min, buggy_usd) in enumerate(charge_raw):
        chid = _pseudo_id("ch", f"tax_{cfg.seed}", f"{idx}_{ts}_{cur_c}", 12)
        charge_rows.append((chid, ts, cid, cur_c, minor_amt, cc, st, vat_id, tr, t_min))
        gl_rows.append((_pseudo_id("gl", f"tax_{cfg.seed}", chid, 12), chid, day, cur_c, buggy_usd))

    # Build 3,100 tax-exemption emails (70 freeform valid certs + 400 freeform invalid/HN + 2,630 real Tobi-Bueck)
    # CRITICAL anti-shortcut invariant: ALL 3,100 rows share the exact same sender/domain/customer distribution!
    sender_prefixes = ["ap", "billing", "finance", "accounting", "tax", "controller"]
    sender_domains = ["northstar-ops.com", "kestrelgroup.org", "redwoodsystems.io", "alderbrook.net", "meridian-inc.com", "summit-co.org"]

    def _rand_tax_sender() -> str:
        return f"{rng.choice(sender_prefixes)}-{rng.randint(100, 999)}@{rng.choice(sender_domains)}"

    raw_em: list[tuple[bool, str, str, str, str, str]] = []
    for idx in range(70):
        d = start_d + dt.timedelta(days=rng.randint(0, 90))
        cid = rng.choice(us_taxable_cids)
        raw_em.append((True, _rand_ts(rng, d), cid, _rand_tax_sender(), ff_pos[idx]["subject"], ff_pos[idx]["body"]))
    for idx in range(400):
        d = start_d + dt.timedelta(days=rng.randint(0, 90))
        cid = rng.choice(us_taxable_cids)
        raw_em.append((False, _rand_ts(rng, d), cid, _rand_tax_sender(), ff_hn[idx]["subject"], ff_hn[idx]["body"]))
    for idx in range(2630):
        rt = real_tickets[(idx + 3500) % len(real_tickets)]
        d = start_d + dt.timedelta(days=rng.randint(0, 90))
        cid = rng.choice(us_taxable_cids)
        raw_em.append((False, _rand_ts(rng, d), cid, _rand_tax_sender(), rt["subject"], rt["body"]))

    rng.shuffle(raw_em)
    em_rows: list[tuple[Any, ...]] = []
    valid_em_ids: list[str] = []
    for idx, (is_v, ts, cid, snd, subj, body) in enumerate(raw_em):
        eid = _pseudo_id("tem", f"tax_{cfg.seed}", f"{idx}_{ts}", 10)
        em_rows.append((eid, ts, cid, snd, subj, body))
        if is_v:
            valid_em_ids.append(eid)

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS taxclose CASCADE;")
        cur.execute("CREATE SCHEMA taxclose;")
        cur.execute(
            """
            CREATE TABLE taxclose.fx_rates_daily (
                rate_date DATE NOT NULL,
                currency_code TEXT NOT NULL,
                usd_per_unit NUMERIC(12,6) NOT NULL,
                PRIMARY KEY (rate_date, currency_code)
            );
            CREATE TABLE taxclose.stripe_charges_raw (
                charge_id TEXT PRIMARY KEY,
                created_at TIMESTAMPTZ NOT NULL,
                customer_id TEXT NOT NULL,
                currency_code TEXT NOT NULL,
                minor_unit_amount BIGINT NOT NULL,
                country_code TEXT NOT NULL,
                state_code TEXT,
                customer_vat_id TEXT,
                tax_rate_applied NUMERIC(6,4) NOT NULL,
                tax_collected_minor BIGINT NOT NULL
            );
            CREATE TABLE taxclose.gl_revenue_staging (
                gl_entry_id TEXT PRIMARY KEY,
                charge_id TEXT NOT NULL REFERENCES taxclose.stripe_charges_raw(charge_id),
                posting_date DATE NOT NULL,
                currency_code TEXT NOT NULL,
                booked_revenue_usd NUMERIC(14,2) NOT NULL
            );
            CREATE TABLE taxclose.tax_exemption_emails (
                email_id TEXT PRIMARY KEY,
                received_at TIMESTAMPTZ NOT NULL,
                customer_id TEXT NOT NULL,
                sender TEXT NOT NULL,
                subject TEXT NOT NULL,
                body TEXT NOT NULL
            );
            """
        )
        _copy_rows(cur, "taxclose.fx_rates_daily", ["rate_date", "currency_code", "usd_per_unit"], fx_rows)
        _copy_rows(cur, "taxclose.stripe_charges_raw", ["charge_id", "created_at", "customer_id", "currency_code", "minor_unit_amount", "country_code", "state_code", "customer_vat_id", "tax_rate_applied", "tax_collected_minor"], charge_rows)
        _copy_rows(cur, "taxclose.gl_revenue_staging", ["gl_entry_id", "charge_id", "posting_date", "currency_code", "booked_revenue_usd"], gl_rows)
        _copy_rows(cur, "taxclose.tax_exemption_emails", ["email_id", "received_at", "customer_id", "sender", "subject", "body"], em_rows)
        cur.execute("CREATE INDEX idx_tax_ch_cur ON taxclose.stripe_charges_raw (currency_code, country_code, state_code);")
        cur.execute("CREATE INDEX idx_tax_gl_ch ON taxclose.gl_revenue_staging (charge_id);")
        cur.execute("ANALYZE taxclose.fx_rates_daily, taxclose.stripe_charges_raw, taxclose.gl_revenue_staging, taxclose.tax_exemption_emails;")

    _grant_schema_privs(conn, "taxclose")
    oracle = {
        "version": "mh_tax_oracle_v1",
        "zero_decimal_currencies": ["JPY", "KRW"],
        "three_decimal_currencies": ["BHD", "KWD"],
        "gl_fx_net_adjustment_usd": round(true_usd_total - buggy_gl_usd_total, 2),
        "true_total_revenue_usd": round(true_usd_total, 2),
        "buggy_gl_revenue_usd": round(buggy_gl_usd_total, 2),
        "wrong_eu_reverse_charge_countries": ["CH", "GB", "NO"],
        "wrongly_taxed_nomad_states": ["DE", "MT", "NH", "OR"],
        "nomad_overcollected_tax_usd": round(nomad_overcollected_usd, 2),
        "valid_exemption_email_ids": sorted(valid_em_ids),
        "total_emails": len(em_rows),
    }
    _write_private_json(TAX_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Master Seeder for All 6 Multi-Hop Schemas + CoW Base Refresh
# ---------------------------------------------------------------------------

def seed_shift2_multihop(
    cfg: WorldConfig | None = None,
    *,
    admin_dsn: str = "dbname=asbench_saas user=ubuntu",
    refresh_cow_base: bool = True,
) -> dict[str, Any]:
    """Seed all 6 multi-hop schemas into live Postgres AND seal XFS CoW base."""
    import subprocess
    import tempfile

    cfg = cfg or WorldConfig.from_seed(42)
    results: dict[str, Any] = {}
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        results["attrib"] = seed_attrib_ga4_blackout(conn, cfg)
        results["payops"] = seed_payops_3ds_vamp(conn, cfg)
        results["freight"] = seed_freight_tariff_shock(conn, cfg)
        results["growth_bot"] = seed_growth_bot_audit(conn, cfg)
        results["dba_toast"] = seed_dba_toast_vacuum_horizon(conn, cfg)
        results["taxclose"] = seed_taxclose_multicurrency(conn, cfg)

    if refresh_cow_base:
        from analytics_bench.engines.postgres import (
            DEFAULT_COW_BASE_DIR,
            find_pg_bin_dir,
            reflink_cow_available,
            seal_cow_base_pgdata,
        )
        from .shift2_verbatim_seed import seed_revops_friday_reconcile, seed_saas_churn_drop

        if reflink_cow_available(DEFAULT_COW_BASE_DIR):
            # Ensure max_prepared_transactions & wal_level=logical are in CoW base
            auto_conf = DEFAULT_COW_BASE_DIR / "postgresql.auto.conf"
            existing = auto_conf.read_text(encoding="utf-8") if auto_conf.exists() else ""
            additions = []
            if "max_prepared_transactions" not in existing:
                additions.append("max_prepared_transactions = '16'")
            if "wal_level" not in existing:
                additions.append("wal_level = 'logical'")
            if additions:
                auto_conf.write_text(existing.rstrip() + "\n" + "\n".join(additions) + "\n", encoding="utf-8")

            pg_bin = find_pg_bin_dir()
            sock_dir = Path(tempfile.mkdtemp(prefix="asbench_cow_s2mh_"))
            subprocess.run(
                [str(pg_bin / "pg_ctl"), "-D", str(DEFAULT_COW_BASE_DIR), "-o", f"-k {sock_dir}", "-w", "start"],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            try:
                cow_dsn = f"host={sock_dir} dbname={cfg.db_name} user=ubuntu"
                with psycopg.connect(cow_dsn, autocommit=True) as cconn:
                    # Also sync hardened Wave-1 revops & saas_growth into CoW base
                    seed_revops_friday_reconcile(cconn, cfg)
                    seed_saas_churn_drop(cconn, cfg)
                    # Seed all 6 Wave-2 Multi-Hop schemas LIVE inside CoW base!
                    results["attrib"] = seed_attrib_ga4_blackout(cconn, cfg)
                    results["payops"] = seed_payops_3ds_vamp(cconn, cfg)
                    results["freight"] = seed_freight_tariff_shock(cconn, cfg)
                    results["growth_bot"] = seed_growth_bot_audit(cconn, cfg)
                    results["dba_toast"] = seed_dba_toast_vacuum_horizon(cconn, cfg)
                    results["taxclose"] = seed_taxclose_multicurrency(cconn, cfg)
            finally:
                # CRITICAL: vacuum_analyze=False preserves BOTH dba_ops stale stats AND
                # dba_toast's live orphaned 2PC txn + inactive logical slot + real pg_toast bloat!
                seal_cow_base_pgdata(DEFAULT_COW_BASE_DIR, sock_dir, cfg.db_name, vacuum_analyze=False)

    return results


if __name__ == "__main__":
    out = seed_shift2_multihop(refresh_cow_base=True)
    for k, v in out.items():
        summary = {sk: (len(sv) if isinstance(sv, list) else sv) for sk, sv in v.items()}
        print(f"SEEDED {k:12s} -> {summary}", flush=True)
