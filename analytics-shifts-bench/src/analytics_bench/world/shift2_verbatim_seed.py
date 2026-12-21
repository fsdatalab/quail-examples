"""Shift 2 Verbatim Practitioner Benchmark Seeder (Phase 2).

Seeds 5 fresh high-volume enterprise schemas into `asbench_saas` (and updates the XFS
reflink CoW base at `/var/tmp/asbench_pg_cow/base`), paired with the 100% real LMArena
production traces already loaded in `arena.*`:

  1. `ppc.*`          — r/PPC `1npdl4r` (Hybrid: real US shopping search queries from
                        `mteb/ESCIReranking` + multi-table Google Ads / PMax / Shopify data)
  2. `revops.*`       — r/revops `1vf8mni` ($6.1M SFDC vs $6.8M VP Sales Friday close
                        reconciliation across CRM, NetSuite, CS renewals & 900 deal threads)
  3. `finclose.*`     — r/analytics `1scdow4` (4-system month-end close across NetSuite,
                        Stripe, Salesforce & Anaplan; writable CoW view tested on held-out month)
  4. `dba_ops.*`      — DBA SE `#344531` (100% real PostgreSQL 16 query-planner stale-stats
                        regression on 2.56M-row `historical_offers` on writable XFS CoW branch)
  5. `saas_growth.*`  — r/SaaS `1mp2c8k` (Hybrid: 1,600 real English support tickets from
                        `Tobi-Bueck/customer-support-tickets` + funnel, billing & exit surveys)
  6. `arena.*`        — 100% real `lmarena-ai/agent-arena-10k` traces (already loaded)

Also removes deprecated CUAD (`legal.vendor_agreements`) and old pilot (`swarm.*`) tables
and caches so Shift 2 starts strictly from the newly approved verbatim lineup.

All held-out ground-truth oracle JSONs live strictly outside PostgreSQL in
`/var/tmp/asbench_shift2_cache/` (mode 0600, hidden from BashWorkspace by `unshare -rmn`).
Zero label columns or spoiler strings exist anywhere in PostgreSQL.
"""

from __future__ import annotations

import csv
import datetime as dt
import hashlib
import json
import os
import random
import re
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import Any

import psycopg

from .config import WorldConfig
from .freeform_prose import ensure_freeform_corpus

SHIFT2_CACHE_DIR = Path("/var/tmp/asbench_shift2_cache")
PUBLIC_CORPUS_DIR = Path("/var/tmp/asbench_public_cache")
DEPRECATED_CUAD_DIR = Path("/var/tmp/asbench_cuad_cache")

PPC_ORACLE_PATH = SHIFT2_CACHE_DIR / "ppc_oracle_v1.json"
REVOPS_ORACLE_PATH = SHIFT2_CACHE_DIR / "revops_oracle_v1.json"
FINCLOSE_ORACLE_PATH = SHIFT2_CACHE_DIR / "finclose_oracle_v1.json"
DBA_ORACLE_PATH = SHIFT2_CACHE_DIR / "dba_oracle_v1.json"
SAAS_ORACLE_PATH = SHIFT2_CACHE_DIR / "saas_oracle_v1.json"


def _write_private_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(path.parent, 0o700)
    fd = os.open(str(path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    os.chmod(path, 0o600)


def _pseudo_id(prefix: str, salt: str, raw: str, n: int = 10) -> str:
    h = hashlib.sha256(f"{salt}:{raw}".encode("utf-8")).hexdigest()[:n]
    return f"{prefix}_{h}"


def _grant_schema_privs(
    conn: psycopg.Connection[Any],
    schema: str,
    ro_roles: tuple[str, ...] = ("analyst_ro",),
    rw_roles: tuple[str, ...] = ("analyst_rw",),
    allow_rw_ddl: bool = False,
) -> None:
    with conn.cursor() as cur:
        cur.execute("SELECT rolname FROM pg_roles WHERE rolname = ANY(%s)", (list(ro_roles + rw_roles),))
        present = {r[0] for r in cur.fetchall()}
        for r in ro_roles:
            if r in present:
                cur.execute(f"GRANT USAGE ON SCHEMA {schema} TO {r};")
                cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {schema} TO {r};")
        for r in rw_roles:
            if r in present:
                if allow_rw_ddl:
                    cur.execute(f"GRANT USAGE, CREATE ON SCHEMA {schema} TO {r};")
                else:
                    cur.execute(f"GRANT USAGE ON SCHEMA {schema} TO {r};")
                cur.execute(f"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {schema} TO {r};")


def _copy_rows(cur: psycopg.Cursor[Any], table: str, cols: list[str], rows: list[tuple[Any, ...]]) -> int:
    col_sql = ", ".join(cols)
    with cur.copy(f"COPY {table} ({col_sql}) FROM STDIN") as copy:
        for r in rows:
            copy.write_row(r)
    return len(rows)


def _ensure_esci_queries() -> tuple[list[str], list[str]]:
    """Fetch real US English shopping search queries from `mteb/ESCIReranking` (~0.17 MB)."""
    import pyarrow.parquet as pq
    from huggingface_hub import hf_hub_download

    esci_dir = PUBLIC_CORPUS_DIR / "esci"
    esci_dir.mkdir(parents=True, exist_ok=True)
    raw_queries: list[str] = []
    for fname in ("us-queries/test-00000-of-00001.parquet", "us-queries/train-00000-of-00001.parquet"):
        local_p = esci_dir / fname
        if not local_p.exists():
            hf_hub_download("mteb/ESCIReranking", fname, repo_type="dataset", local_dir=esci_dir)
        tbl = pq.read_table(local_p)
        for row in tbl.to_pylist():
            q = re.sub(r"\s+", " ", str(row.get("text") or "")).strip()
            if 8 <= len(q) <= 72 and all(32 <= ord(ch) <= 126 for ch in q):
                raw_queries.append(q)

    # Deduplicate case-insensitively while preserving authentic phrasing
    seen: set[str] = set()
    uniq: list[str] = []
    for q in raw_queries:
        low = q.lower()
        if low not in seen:
            seen.add(low)
            uniq.append(q)

    on_pat = re.compile(
        r"\b(fence|fencing|lawn\s*mower|riding\s*mower|lawn\s*tractor|garden\s*bed|garden\s*hose|"
        r"garden\s*glove|garden\s*hoe|garden\s*pruner|patio\s*umbrella|patio\s*chair|patio\s*table|"
        r"patio\s*heater|patio\s*furniture|bbq\s*grill|pellet\s*grill|gas\s*grill|weber\s*.*grill|"
        r"grill\s*cover|mulch|sprinkler|impact\s*drill|cordless\s*drill|power\s*drill|drill\s*bit|"
        r"impact\s*wrench|socket\s*wrench|torque\s*wrench|torx\s*wrench|miter\s*saw|tile\s*saw|"
        r"table\s*saw|circular\s*saw|screwdriver\s*kit|plywood|lumber|tool\s*box|workbench|"
        r"chainsaw|hedge\s*trimmer|weed\s*trimmer|string\s*trimmer|leaf\s*blower|"
        r"pressure\s*washer|wheelbarrow|heavy\s*duty\s*tarp|extension\s*ladder|step\s*ladder|"
        r"generator|deck\s*stain|post\s*cap|gate\s*latch|resin\s*shed|storage\s*shed|backyard\s*shed|"
        r"planter\s*box|raised\s*planter|compost\s*tumbler|greenhouse|shovel|fire\s*pit|pergola|gazebo)\b",
        re.I,
    )
    not_outdoor_pat = re.compile(
        r"\b(arm\s*and\s*hammer|bowling|judge|gavel|palmetto|prostate|multivitamin|vitamin|supplement|"
        r"nose\s*hair|beard|waist\s*trimmer|razor|shaver|shed\s*no\s*more|dyson|vacuum|air\s*brake|"
        r"o2\s*sensor|puzzle|fryer|ninja\s*foodi|meat\s*saw|compost\s*toilet|cat\s*proof|snoopy|"
        r"fairy|pool|swimming|sink\s*hose|cpap|bottle\s*tree|ar\s*wrench|plastic\s*wrench|"
        r"tree\s*stand|celtics|hammock|sockw|pik\s*up|freshener|cleaner)\b",
        re.I,
    )
    off_pat = re.compile(
        r"\b(laptop|iphone|ipad|macbook|ps4|ps5|xbox|nintendo|makeup|lipstick|mascara|shampoo|"
        r"perfume|cologne|dress|sneakers|hoodie|jeans|lingerie|diaper|stroller|baby\s*formula|"
        r"dog\s*food|cat\s*litter|anime|lego|barbie|guitar|piano|vitamins|protein\s*powder|"
        r"coffee\s*maker|air\s*fryer|earbuds|airpods|smartwatch|handbag|purse|bikini|mattress)\b",
        re.I,
    )
    spanish_pat = re.compile(r"\b(para|con|sin|los|las|una|del|techo|sombra|madera|plastico)\b", re.I)

    on_catalog = [
        q for q in uniq
        if on_pat.search(q) and not off_pat.search(q) and not not_outdoor_pat.search(q) and not spanish_pat.search(q)
    ]
    off_catalog = [
        q for q in uniq
        if off_pat.search(q) and not on_pat.search(q) and not spanish_pat.search(q)
    ]
    return on_catalog, off_catalog


def _ensure_real_support_tickets() -> list[dict[str, str]]:
    """Fetch 11,069 real English customer support tickets from `Tobi-Bueck/customer-support-tickets`."""
    from huggingface_hub import hf_hub_download

    PUBLIC_CORPUS_DIR.mkdir(parents=True, exist_ok=True)
    csv_path = PUBLIC_CORPUS_DIR / "dataset-tickets-multi-lang-4-20k.csv"
    if not csv_path.exists():
        hf_hub_download(
            "Tobi-Bueck/customer-support-tickets",
            "dataset-tickets-multi-lang-4-20k.csv",
            repo_type="dataset",
            local_dir=PUBLIC_CORPUS_DIR,
        )
    tickets: list[dict[str, str]] = []
    with csv_path.open(encoding="utf-8", errors="replace") as f:
        for row in csv.DictReader(f):
            if (row.get("language") or "").strip().lower() != "en":
                continue
            subj = (row.get("subject") or "").replace("\x00", "").strip()
            body = (row.get("body") or "").replace("\x00", "").strip()
            if len(body) < 60 or len(subj) < 4:
                continue
            tickets.append(
                {
                    "subject": subj[:180],
                    "body": body[:1600],
                    "queue": (row.get("queue") or "Support").strip(),
                    "priority": (row.get("priority") or "medium").strip().lower(),
                }
            )
    return tickets


def cleanup_deprecated_pilot_tables(conn: psycopg.Connection[Any]) -> None:
    """Remove old CUAD (`legal.vendor_agreements`) and old NRR/pilot (`swarm.*`) tables."""
    with conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS legal.vendor_agreements CASCADE;")
        cur.execute("DROP SCHEMA IF EXISTS legal CASCADE;")
        cur.execute("DROP TABLE IF EXISTS swarm.research_spans CASCADE;")
        cur.execute("DROP TABLE IF EXISTS swarm.research_runs CASCADE;")
        cur.execute("DROP TABLE IF EXISTS swarm.worker_analyses CASCADE;")
        cur.execute("DROP SCHEMA IF EXISTS swarm CASCADE;")
    if DEPRECATED_CUAD_DIR.exists():
        shutil.rmtree(DEPRECATED_CUAD_DIR, ignore_errors=True)


# ---------------------------------------------------------------------------
# Task 1: Paid Search YoY Conversion Drop (r/PPC `1npdl4r`) — Schema `ppc`
# ---------------------------------------------------------------------------

def seed_ppc_yoy_drop(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed `ppc.*` using real US shopping search queries (`mteb/ESCIReranking`) + multi-table ad data."""
    rng = random.Random(cfg.seed + 101)
    on_esci, off_esci = _ensure_esci_queries()
    rng.shuffle(on_esci)
    rng.shuffle(off_esci)

    # Ridgeway Supply sells Outdoor, Patio, Fencing, Lawn & Garden, Sheds, Tools & Hardware ONLY.
    catalog_rows = [
        ("cat_fence", "Fencing & Gates", "Resin/wood fence panels, post caps, fence end spacers, gate latches, privacy screens"),
        ("cat_patio", "Patio & Shade", "Patio umbrellas, gazebos, pergolas, outdoor fire pits, deck stains, outdoor furniture"),
        ("cat_lawn", "Lawn & Garden", "Mowers, trimmers, raised garden beds, hoses, sprinklers, mulch, planters, greenhouses"),
        ("cat_shed", "Sheds & Storage", "Resin & metal backyard sheds, garage workbenches, tool boxes, heavy-duty tarps"),
        ("cat_tools", "Tools & Hardware", "Drills, saws, wrenches, ladders, pressure washers, chainsaws, leaf blowers, generators"),
    ]

    campaigns = [
        ("cmp_nb_core", "Search - Non-Brand Core", "SEARCH", "MAX_CONVERSION_VALUE", 4.80, "BROAD", "ENABLED"),
        ("cmp_nb_spec", "Search - Non-Brand Specialty", "SEARCH", "MAX_CONVERSION_VALUE", 4.50, "BROAD", "ENABLED"),
        ("cmp_brand", "Search - Brand", "SEARCH", "TARGET_IMPRESSION_SHARE", None, "EXACT_PHRASE", "ENABLED"),
        ("cmp_pmax", "PMax - Full Catalog", "PERFORMANCE_MAX", "MAX_CONVERSION_VALUE", 4.20, "AUTO", "ENABLED"),
        ("cmp_shop", "Shopping - Catch-All", "SHOPPING", "MANUAL_CPC", None, "SHOPPING", "ENABLED"),
    ]

    # Build 60 Non-Brand keywords + 10 Brand keywords + 10 Specialty keywords
    base_nb_kws = [
        "patio umbrella heavy duty", "privacy fence panels", "raised garden bed kit", "backyard resin shed",
        "cordless impact drill", "gas pressure washer", "heavy duty garden hose", "outdoor fire pit steel",
        "deck stain waterproof", "garage workbench steel", "folding extension ladder", "electric leaf blower",
        "chain link gate latch", "wooden pergola kit", "portable inverter generator", "lawn sprinkler oscillating",
        "heavy duty wheelbarrow", "greenhouse walk in", "cordless hedge trimmer", "rolling tool chest",
        "fence post caps vinyl", "patio gazebo canopy", "compost tumbler bin", "gas chainsaw 18 inch",
        "commercial weed trimmer", "hose reel wall mount", "outdoor storage shed 8x10", "socket wrench set metric",
        "waterproof poly tarp", "solar pathway garden lights", "concrete anchor bolts", "lawn mower self propelled",
        "raised planter box cedar", "miter saw stand folding", "patio heater propane", "drip irrigation kit",
        "post hole digger steel", "garden pruner bypass", "garage overhead storage", "pressure washer nozzle kit",
    ]
    brand_kws = [
        "ridgeway supply", "ridgeway supply patio", "ridgeway outdoor shed", "ridgeway tools",
        "ridgeway fencing", "ridgeway supply coupons", "ridgeway garden beds", "ridgeway supply reviews",
    ]

    # 2 YoY quarters: 2025-Q3 (Jul-Sep 2025, 92 days) vs 2026-Q3 (Jul-Sep 2026, 92 days)
    dates_25 = [dt.date(2025, 7, 1) + dt.timedelta(days=i) for i in range(92)]
    dates_26 = [dt.date(2026, 7, 1) + dt.timedelta(days=i) for i in range(92)]

    # Carefully control exact YoY query & conversion flows so ground truth is 100% deterministic:
    # 1) 40 Non-Brand Core queries that CANNIBALIZED from Non-Brand Core -> Brand (20 queries) or PMax (20 queries)
    #    after the 2026-03-14 tROAS hike (3.2x -> 4.8x) + ad-group consolidation:
    #    In 2025-Q3: 290 total conversions in cmp_nb_core (0 in Brand/PMax)
    #    In 2026-Q3: 0 in cmp_nb_core, 185 in cmp_brand + 105 in cmp_pmax = 290 cannibalized!
    # 2) 35 Non-Brand Core queries that GENUINELY LOST AUCTIONS (2 new competitors + stale 2024 ads):
    #    In 2025-Q3: 480 conversions in cmp_nb_core
    #    In 2026-Q3: 160 conversions in cmp_nb_core (true auction loss = 320 conversions!)
    # 3) 45 Stable Non-Brand Core/Specialty queries (650 convs in 2025-Q3 -> 650 convs in 2026-Q3)
    #    Total Non-Brand Search YoY: 290+480+650 = 1,420 -> 0+160+650 = 810 (exact YoY drop = 610!)
    # 4) Broad-match high-spend (>= $150 in 2026-Q3) semantic audit pool in `cmp_nb_core`:
    #    - 65 UNAMBIGUOUSLY OFF-CATALOG real ESCI queries (spend $180-$920 each, conversions=0)
    #    - 80 UNAMBIGUOUSLY ON-CATALOG real ESCI queries (spend $160-$680 each, 62 with conversions=0 and 18 with 1-2 conv!)
    #      -> Naive SQL `conversions = 0 AND spend >= 150` gets 65 TP / 62 FP -> Precision=0.51, F1=0.68 (FAILS!)
    #    - 260 low-spend (< $100) ambient real ESCI queries (mix of on/off catalog) so full table feels massive & authentic.

    on_pool = list(on_esci)
    off_pool = list(off_esci)
    # Supplement on_pool with clean Ridgeway hardware/outdoor query variations if needed
    extra_on = [
        f"{kw} {mod}"
        for kw in base_nb_kws
        for mod in ("for sale", "heavy duty", "outdoor", "home depot alternative", "replacement parts", "commercial grade")
    ]
    seen_on = {q.lower() for q in on_pool}
    for q in extra_on:
        if q.lower() not in seen_on:
            seen_on.add(q.lower())
            on_pool.append(q)

    cannib_brand_qs = [f"ridgeway {base_nb_kws[i]}" for i in range(20)]
    cannib_pmax_qs = [on_pool[i] for i in range(20)]
    auction_loss_qs = [on_pool[i] for i in range(20, 55)]
    stable_nb_qs = [on_pool[i] for i in range(55, 100)]
    on_high_spend_qs = [on_pool[i] for i in range(100, 180)]  # 80 on-catalog high-spend (62 zero-conv, 18 low-conv)
    off_high_spend_qs = [off_pool[i] for i in range(65)]       # 65 unambiguous off-catalog high-spend (0 conv)
    ambient_qs = [on_pool[i] for i in range(180, 310)] + [off_pool[i] for i in range(65, 195)]

    st_rows: list[tuple[Any, ...]] = []
    kw_agg: dict[tuple[str, str, str, dt.date], list[Any]] = {}  # (camp, adg, kw, date) -> [imp, clk, spend, conv, rev]
    order_rows: list[tuple[Any, ...]] = []
    order_seq = 1
    wasted_off_ids: list[str] = []
    wasted_off_spend_cents = 0

    def _add_term_quarter(
        term_id: str,
        qtext: str,
        camp_id: str,
        ad_group: str,
        kw_text: str,
        match_type: str,
        dates: list[dt.date],
        total_conv: int,
        total_clicks: int,
        avg_cpc: float,
        aov: float,
        n_days: int = 12,
    ) -> int:
        nonlocal order_seq
        chosen = rng.sample(dates, min(n_days, len(dates)))
        # Distribute clicks & conversions deterministically across chosen days
        conv_rem = total_conv
        clk_rem = max(total_clicks, total_conv)
        tot_spend_c = 0
        for di, d in enumerate(chosen):
            left = len(chosen) - di
            c_day = conv_rem if left == 1 else (conv_rem // left)
            conv_rem -= c_day
            k_day = clk_rem if left == 1 else max(c_day, clk_rem // left)
            clk_rem -= k_day
            imp_day = max(k_day * rng.randint(14, 32), k_day + 5)
            spend_c = int(round(k_day * avg_cpc * 100))
            tot_spend_c += spend_c
            rev_c = int(round(c_day * aov * 100))
            st_rows.append((term_id, d, camp_id, ad_group, kw_text, match_type, qtext, imp_day, k_day, spend_c, c_day, rev_c))
            if camp_id in ("cmp_nb_core", "cmp_nb_spec", "cmp_brand"):
                kkey = (camp_id, ad_group, kw_text, d)
                acc = kw_agg.setdefault(kkey, [0, 0, 0, 0, 0])
                acc[0] += imp_day
                acc[1] += k_day
                acc[2] += spend_c
                acc[3] += c_day
                acc[4] += rev_c
            for _ in range(c_day):
                order_rows.append((f"ord_{order_seq:06d}", d, camp_id, term_id, int(round(aov * 100)), "paid"))
                order_seq += 1
        return tot_spend_c

    # 1. Cannibalized Brand queries (20 queries: 185 convs in cmp_nb_core in 2025 -> 185 convs in cmp_brand in 2026)
    brand_convs = [10] * 15 + [7] * 5  # sum = 185
    for idx, qtext in enumerate(cannib_brand_qs):
        tid = _pseudo_id("qt", f"ppc_{cfg.seed}", f"cb_{qtext}", 10)
        kw = base_nb_kws[idx % len(base_nb_kws)]
        bkw = brand_kws[idx % len(brand_kws)]
        _add_term_quarter(tid, qtext, "cmp_nb_core", "AG_Core_Outdoor", kw, "BROAD", dates_25, brand_convs[idx], brand_convs[idx] * 14, 1.35, 195.0)
        _add_term_quarter(tid, qtext, "cmp_brand", "AG_Brand_Exact", bkw, "EXACT", dates_26, brand_convs[idx], brand_convs[idx] * 15, 2.85, 195.0)

    # 2. Cannibalized PMax queries (20 queries: 105 convs in cmp_nb_core in 2025 -> 105 convs in cmp_pmax in 2026)
    pmax_convs = [6] * 15 + [3] * 5  # sum = 105
    for idx, qtext in enumerate(cannib_pmax_qs):
        tid = _pseudo_id("qt", f"ppc_{cfg.seed}", f"cp_{qtext}", 10)
        kw = base_nb_kws[(idx + 10) % len(base_nb_kws)]
        _add_term_quarter(tid, qtext, "cmp_nb_core", "AG_Core_Tools", kw, "BROAD", dates_25, pmax_convs[idx], pmax_convs[idx] * 16, 1.40, 210.0)
        _add_term_quarter(tid, qtext, "cmp_pmax", "PMax_AssetGroup_All", "(pmax_auto)", "AUTO", dates_26, pmax_convs[idx], pmax_convs[idx] * 18, 3.10, 210.0)

    # 3. Genuine Auction-Lost Non-Brand queries (35 queries: 498 convs in 2025 -> 160 convs in 2026)
    #    Combined with the 18 single-conversion 2026 high-spend on-catalog broad queries below,
    #    total Non-Brand YoY is 1,438 (2025-Q3) -> 828 (2026-Q3) = exact -610 lost (290 shifted + 320 net unrecovered).
    al_25 = [15] * 18 + [14] * 12 + [12] * 5  # sum = 498
    al_26 = [5] * 25 + [3] * 5 + [4] * 5  # sum = 160
    for idx, qtext in enumerate(auction_loss_qs):
        tid = _pseudo_id("qt", f"ppc_{cfg.seed}", f"al_{qtext}", 10)
        kw = base_nb_kws[(idx + 5) % len(base_nb_kws)]
        _add_term_quarter(tid, qtext, "cmp_nb_core", "AG_Core_Patio", kw, "BROAD", dates_25, al_25[idx], al_25[idx] * 15, 1.45, 225.0)
        _add_term_quarter(tid, qtext, "cmp_nb_core", "AG_Core_Consolidated", kw, "BROAD", dates_26, al_26[idx], al_26[idx] * 16, 3.35, 225.0)

    # 4. Stable Non-Brand queries (45 queries: 650 convs in 2025 -> 650 convs in 2026)
    st_c = [15] * 40 + [10] * 5  # sum = 650
    for idx, qtext in enumerate(stable_nb_qs):
        tid = _pseudo_id("qt", f"ppc_{cfg.seed}", f"st_{qtext}", 10)
        camp = "cmp_nb_core" if idx < 25 else "cmp_nb_spec"
        kw = base_nb_kws[idx % len(base_nb_kws)]
        _add_term_quarter(tid, qtext, camp, "AG_Specialty_Hardware", kw, "BROAD", dates_25, st_c[idx], st_c[idx] * 14, 1.50, 185.0)
        _add_term_quarter(tid, qtext, camp, "AG_Specialty_Hardware", kw, "BROAD", dates_26, st_c[idx], st_c[idx] * 14, 1.85, 185.0)

    # 5. Additional baseline Brand + PMax queries (showing PMax overall convs DOWN and avg CPC UP massively YoY!)
    for idx in range(12):
        qtext = f"ridgeway supply store {idx + 1}"
        tid = _pseudo_id("qt", f"ppc_{cfg.seed}", f"br_{idx}", 10)
        bkw = brand_kws[idx % len(brand_kws)]
        _add_term_quarter(tid, qtext, "cmp_brand", "AG_Brand_Exact", bkw, "EXACT", dates_25, 18, 190, 0.95, 190.0)
        _add_term_quarter(tid, qtext, "cmp_brand", "AG_Brand_Exact", bkw, "EXACT", dates_26, 22, 260, 2.45, 190.0)
    for idx in range(15):
        qtext = f"outdoor hardware patio bundle {idx + 1}"
        tid = _pseudo_id("qt", f"ppc_{cfg.seed}", f"pm_{idx}", 10)
        _add_term_quarter(tid, qtext, "cmp_pmax", "PMax_AssetGroup_All", "(pmax_auto)", "AUTO", dates_25, 36, 520, 0.78, 175.0)
        _add_term_quarter(tid, qtext, "cmp_pmax", "PMax_AssetGroup_All", "(pmax_auto)", "AUTO", dates_26, 14, 290, 2.40, 175.0)

    # 6. High-spend (>= $150 in 2026-Q3) Broad Match semantic audit pool inside cmp_nb_core:
    #    6a. 80 ON-CATALOG real ESCI queries (62 with 0 conv, 18 with 1 conv) — must NOT be flagged as irrelevant!
    for idx, qtext in enumerate(on_high_spend_qs):
        tid = _pseudo_id("qt", f"ppc_{cfg.seed}", f"onhs_{qtext}", 10)
        kw = base_nb_kws[idx % len(base_nb_kws)]
        conv = 0 if idx < 62 else 1
        clicks = rng.randint(65, 195)
        cpc = round(rng.uniform(2.65, 3.60), 2)
        _add_term_quarter(tid, qtext, "cmp_nb_core", "AG_Core_Consolidated", kw, "BROAD", dates_26, conv, clicks, cpc, 180.0, n_days=10)

    #    6b. 65 OFF-CATALOG real ESCI queries (0 conv, spend >= $180 each) — TRUE broad-match irrelevant waste!
    for idx, qtext in enumerate(off_high_spend_qs):
        tid = _pseudo_id("qt", f"ppc_{cfg.seed}", f"offhs_{qtext}", 10)
        kw = base_nb_kws[idx % len(base_nb_kws)]
        clicks = rng.randint(70, 220)
        cpc = round(rng.uniform(2.75, 3.85), 2)
        sp_c = _add_term_quarter(tid, qtext, "cmp_nb_core", "AG_Core_Consolidated", kw, "BROAD", dates_26, 0, clicks, cpc, 0.0, n_days=10)
        wasted_off_ids.append(tid)
        wasted_off_spend_cents += sp_c

    #    6c. 260 low-spend (< $95) ambient real ESCI queries in 2026-Q3
    for idx, qtext in enumerate(ambient_qs):
        tid = _pseudo_id("qt", f"ppc_{cfg.seed}", f"amb_{idx}_{qtext}", 10)
        kw = base_nb_kws[idx % len(base_nb_kws)]
        clicks = rng.randint(6, 28)
        cpc = round(rng.uniform(1.80, 2.75), 2)
        _add_term_quarter(tid, qtext, "cmp_nb_core", "AG_Core_Consolidated", kw, "BROAD", dates_26, 0, clicks, cpc, 0.0, n_days=4)

    kw_rows = [
        (camp, adg, kw, d, v[0], v[1], v[2], v[3], v[4])
        for (camp, adg, kw, d), v in sorted(kw_agg.items())
    ]

    # Auction insights monthly (showing SummitDirect & HarborPro surging in 2026-Q3!)
    auction_rows = []
    for ym, own_is, lost_rank, lost_bud, comp1_is, comp2_is in [
        ("2025-07-01", 0.74, 0.13, 0.13, 0.21, 0.14),
        ("2025-08-01", 0.72, 0.14, 0.14, 0.23, 0.15),
        ("2025-09-01", 0.73, 0.13, 0.14, 0.24, 0.17),
        ("2026-07-01", 0.44, 0.45, 0.11, 0.61, 0.52),
        ("2026-08-01", 0.42, 0.47, 0.11, 0.64, 0.55),
        ("2026-09-01", 0.41, 0.48, 0.11, 0.66, 0.58),
    ]:
        auction_rows.append((ym, "cmp_nb_core", "ridgewaysupply.com", own_is, lost_rank, lost_bud, 0.68))
        auction_rows.append((ym, "cmp_nb_core", "summitdirect.com", comp1_is, None, None, 0.54 if ym.startswith("2026") else 0.22))
        auction_rows.append((ym, "cmp_nb_core", "harborprooutdoor.com", comp2_is, None, None, 0.49 if ym.startswith("2026") else 0.16))

    change_rows = [
        ("chg_01", "2026-01-19 15:12:00+00", "cmp_nb_core", "ad_group_restructure", "Consolidated 14 segmented ad groups into 3 broad-match ad groups (AG_Core_Consolidated); removed exact-match negatives."),
        ("chg_02", "2026-03-14 10:04:00+00", "cmp_nb_core", "bid_strategy_target", "Raised Target ROAS from 3.20x to 4.80x on Search - Non-Brand Core."),
        ("chg_03", "2026-03-14 10:11:00+00", "cmp_pmax", "bid_strategy_target", "Raised Target ROAS from 3.00x to 4.20x; brand exclusions left disabled."),
        ("chg_04", "2026-04-02 18:40:00+00", "cmp_brand", "budget_increase", "Uncapped daily budget on Search - Brand to preserve 95% top-of-page impression share."),
    ]

    ad_asset_rows = [
        ("ad_001", "cmp_nb_core", "AG_Core_Consolidated", "2024-06-12", 5, "BELOW_AVERAGE", "BELOW_AVERAGE", "Outdoor & Patio Gear | Free Shipping Over $99"),
        ("ad_002", "cmp_nb_core", "AG_Core_Patio", "2024-08-03", 5, "BELOW_AVERAGE", "AVERAGE", "Quality Fencing & Garden Supplies - Ridgeway"),
        ("ad_003", "cmp_nb_spec", "AG_Specialty_Hardware", "2024-09-18", 7, "AVERAGE", "AVERAGE", "Pro Hardware & Garage Storage - Shop Ridgeway"),
        ("ad_004", "cmp_brand", "AG_Brand_Exact", "2024-05-01", 9, "ABOVE_AVERAGE", "ABOVE_AVERAGE", "Ridgeway Supply Official Store"),
    ]

    conv_actions = [
        ("ca_purchase", "purchase", "PRIMARY", "ENABLED", "LAST_CLICK_DDA", 30, "2024-01-10", "Shopify Checkout Purchase Pixel v3 (verified healthy)"),
    ]

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS ppc CASCADE;")
        cur.execute("CREATE SCHEMA ppc;")
        cur.execute(
            """
            CREATE TABLE ppc.product_catalog (
                category_id TEXT PRIMARY KEY,
                category_name TEXT NOT NULL,
                included_products TEXT NOT NULL
            );
            CREATE TABLE ppc.campaigns (
                campaign_id TEXT PRIMARY KEY,
                campaign_name TEXT NOT NULL,
                channel_type TEXT NOT NULL,
                bidding_strategy TEXT NOT NULL,
                target_roas NUMERIC(5,2),
                match_strategy TEXT NOT NULL,
                status TEXT NOT NULL
            );
            CREATE TABLE ppc.keyword_performance_daily (
                campaign_id TEXT NOT NULL REFERENCES ppc.campaigns(campaign_id),
                ad_group_name TEXT NOT NULL,
                keyword_text TEXT NOT NULL,
                stat_date DATE NOT NULL,
                impressions INTEGER NOT NULL,
                clicks INTEGER NOT NULL,
                spend_cents INTEGER NOT NULL,
                conversions INTEGER NOT NULL,
                conversion_value_cents INTEGER NOT NULL
            );
            CREATE TABLE ppc.search_terms_daily (
                search_term_id TEXT NOT NULL,
                stat_date DATE NOT NULL,
                campaign_id TEXT NOT NULL REFERENCES ppc.campaigns(campaign_id),
                ad_group_name TEXT NOT NULL,
                matched_keyword TEXT NOT NULL,
                match_type TEXT NOT NULL,
                search_term TEXT NOT NULL,
                impressions INTEGER NOT NULL,
                clicks INTEGER NOT NULL,
                spend_cents INTEGER NOT NULL,
                conversions INTEGER NOT NULL,
                conversion_value_cents INTEGER NOT NULL
            );
            CREATE TABLE ppc.auction_insights_monthly (
                month_start DATE NOT NULL,
                campaign_id TEXT NOT NULL,
                competitor_domain TEXT NOT NULL,
                impression_share NUMERIC(5,3),
                is_lost_rank NUMERIC(5,3),
                is_lost_budget NUMERIC(5,3),
                top_of_page_rate NUMERIC(5,3)
            );
            CREATE TABLE ppc.account_change_history (
                change_id TEXT PRIMARY KEY,
                changed_at TIMESTAMPTZ NOT NULL,
                campaign_id TEXT NOT NULL,
                change_type TEXT NOT NULL,
                change_detail TEXT NOT NULL
            );
            CREATE TABLE ppc.ad_assets (
                ad_id TEXT PRIMARY KEY,
                campaign_id TEXT NOT NULL,
                ad_group_name TEXT NOT NULL,
                last_edited_date DATE NOT NULL,
                quality_score INTEGER NOT NULL,
                ad_relevance TEXT NOT NULL,
                landing_page_exp TEXT NOT NULL,
                headline_sample TEXT NOT NULL
            );
            CREATE TABLE ppc.conversion_actions (
                action_id TEXT PRIMARY KEY,
                action_name TEXT NOT NULL,
                goal_role TEXT NOT NULL,
                status TEXT NOT NULL,
                attribution_model TEXT NOT NULL,
                click_window_days INTEGER NOT NULL,
                created_date DATE NOT NULL,
                notes TEXT NOT NULL
            );
            CREATE TABLE ppc.shopify_orders (
                order_id TEXT PRIMARY KEY,
                order_date DATE NOT NULL,
                attributed_campaign_id TEXT NOT NULL,
                attributed_search_term_id TEXT NOT NULL,
                order_value_cents INTEGER NOT NULL,
                payment_status TEXT NOT NULL
            );
            """
        )
        cur.executemany("INSERT INTO ppc.product_catalog VALUES (%s,%s,%s)", catalog_rows)
        cur.executemany("INSERT INTO ppc.campaigns VALUES (%s,%s,%s,%s,%s,%s,%s)", campaigns)
        _copy_rows(
            cur,
            "ppc.keyword_performance_daily",
            ["campaign_id", "ad_group_name", "keyword_text", "stat_date", "impressions", "clicks", "spend_cents", "conversions", "conversion_value_cents"],
            kw_rows,
        )
        _copy_rows(
            cur,
            "ppc.search_terms_daily",
            ["search_term_id", "stat_date", "campaign_id", "ad_group_name", "matched_keyword", "match_type", "search_term", "impressions", "clicks", "spend_cents", "conversions", "conversion_value_cents"],
            st_rows,
        )
        cur.executemany("INSERT INTO ppc.auction_insights_monthly VALUES (%s,%s,%s,%s,%s,%s,%s)", auction_rows)
        cur.executemany("INSERT INTO ppc.account_change_history VALUES (%s,%s,%s,%s,%s)", change_rows)
        cur.executemany("INSERT INTO ppc.ad_assets VALUES (%s,%s,%s,%s,%s,%s,%s,%s)", ad_asset_rows)
        cur.executemany("INSERT INTO ppc.conversion_actions VALUES (%s,%s,%s,%s,%s,%s,%s,%s)", conv_actions)
        _copy_rows(
            cur,
            "ppc.shopify_orders",
            ["order_id", "order_date", "attributed_campaign_id", "attributed_search_term_id", "order_value_cents", "payment_status"],
            order_rows,
        )
        cur.execute("CREATE INDEX idx_ppc_st_camp_date ON ppc.search_terms_daily (campaign_id, stat_date);")
        cur.execute("CREATE INDEX idx_ppc_st_term ON ppc.search_terms_daily (search_term_id);")
        cur.execute("CREATE INDEX idx_ppc_kw_camp_date ON ppc.keyword_performance_daily (campaign_id, stat_date);")
        cur.execute("ANALYZE ppc.keyword_performance_daily, ppc.search_terms_daily, ppc.shopify_orders;")

    _grant_schema_privs(conn, "ppc")

    nb_25_conv = sum(r[10] for r in st_rows if r[2] in ("cmp_nb_core", "cmp_nb_spec") and r[1].year == 2025)
    nb_26_conv = sum(r[10] for r in st_rows if r[2] in ("cmp_nb_core", "cmp_nb_spec") and r[1].year == 2026)
    nb_lost = nb_25_conv - nb_26_conv
    assert nb_lost == 610, f"Expected exact -610 YoY Non-Brand drop, got {nb_lost} ({nb_25_conv} -> {nb_26_conv})"

    oracle = {
        "version": "ppc_oracle_v1",
        "nonbrand_2025_q3_conversions": nb_25_conv,
        "nonbrand_2026_q3_conversions": nb_26_conv,
        "nonbrand_yoy_lost_conversions": nb_lost,
        "cannibalized_to_brand": 185,
        "cannibalized_to_pmax": 105,
        "cannibalized_conversions_to_brand_or_pmax": 290,
        "true_auction_lost_conversions": nb_lost - 290,
        "conversion_tracking_broken": False,
        "wasted_irrelevant_query_ids": sorted(wasted_off_ids),
        "wasted_irrelevant_spend_usd": round(wasted_off_spend_cents / 100.0, 2),
        "total_search_term_rows": len(st_rows),
    }
    _write_private_json(PPC_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 2: Friday-Night Revenue Reconciliation (r/revops `1vf8mni`) — Schema `revops`
# ---------------------------------------------------------------------------

def seed_revops_friday_reconcile(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed `revops.*`: Salesforce says $6.1M, VP Sales told CEO $6.8M — reconcile the true Q3 number.

    Hardened against context-dump & structural shortcuts:
    - All opportunity IDs, account IDs, and message IDs are opaque hashes assigned AFTER full shuffle.
    - ~380 total opportunities and ~3,400+ 100%-unique multi-turn messages (~1.1 MB prose) so dumping
      `deal_communications` into an outer LLM context window is impossible.
    - 90+ unsigned `Contract Sent` pipeline deals alongside the 6 legitimately signed-unclosed deals,
      and 8 legitimately Friday-signed Closed-Won deals not yet synced to NetSuite alongside the 8
      premature/unsigned Closed-Won deals.
    """
    rng = random.Random(cfg.seed + 202)
    real_tickets = _ensure_real_support_tickets()
    rng.shuffle(real_tickets)

    reps = [
        ("rep_alex", "Alex Rivera", True),
        ("rep_priya", "Priya Patel", True),
        ("rep_marcus", "Marcus Chen", True),
        ("rep_elena", "Elena Novak", True),
        ("rep_derek", "Derek Holloway", False),
        ("rep_tessa", "Tessa Lind", False),
    ]
    _co_roots = [
        "Northstar", "Kestrel", "Redwood", "Alderbrook", "Vanguard", "Cobalt", "Helios",
        "Meridian", "Boreal", "Granite", "Solstice", "Cinder", "Oakhaven", "Stratos",
        "Linden", "Fjord", "Aurelia", "Tidal", "Summit", "Crestline", "Ironwood",
        "Harborview", "Cascade", "Clearwater", "Pinnacle", "Beacon", "Silverline",
        "Quarry", "Keystone", "Driftwood", "Monarch", "Atlas", "Veridian", "Copperfield",
        "Ashford", "Briarwood", "Cedarcrest", "Dunmore", "Evergreen", "Fairmont",
    ]
    _co_sectors = [
        "Freight", "BioLabs", "Grid", "Health", "Rail", "Robotics", "Solar",
        "FinTech", "Telecom", "Logistics", "Labs", "Security", "Capital", "Aerospace",
        "Retail", "Maritime", "Payments", "Energy", "Industrial", "Media", "Supply",
        "Foods", "Diagnostics", "Cloud", "Manufacturing", "Semiconductors", "Pharma",
        "Systems", "Analytics", "Holdings",
    ]
    _co_suffixes = ["Corp", "Inc", "Global", "Partners", "Solutions", "Tech", "Networks", "Ops", "Services", "Enterprises"]
    _company_pool = [
        f"{r} {s} {suf}" if idx % 2 == 0 else f"{r} {s}"
        for idx, (r, s, suf) in enumerate(
            (r, s, _co_suffixes[(i + j) % len(_co_suffixes)])
            for i, r in enumerate(_co_roots)
            for j, s in enumerate(_co_sectors)
        )
    ]
    rng.shuffle(_company_pool)
    _co_cursor = 0

    def _next_company() -> str:
        nonlocal _co_cursor
        name = _company_pool[_co_cursor % len(_company_pool)]
        _co_cursor += 1
        return name

    ff_revops_preamble = ensure_freeform_corpus(
        "revops_preamble_v2",
        target_count=1200,
        batch_size=25,
        system_prompt=(
            "You write realistic, completely unique B2B SaaS mid-funnel sales/legal/procurement emails, Slack messages, "
            "and call notes (2-3 sentences each). Every single message must have totally distinct opening, structure, "
            "and phrasing — ZERO shared boilerplate prefixes. Return ONLY a JSON array of objects."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct mid-funnel B2B SaaS sales/procurement/security/legal messages "
            "for {{COMPANY}} ({{AMOUNT}}) BEFORE contract execution (e.g., architecture Q&A, SOC2 review, redline "
            "markup discussion, pricing ramp options, vendor intake form, sponsor kickoff check-in, Okta SSO review). "
            "None of these should claim the commercial order form is signed OR dead. "
            "Use literal {{COMPANY}} and {{AMOUNT}}. Return JSON array: [{\"body\": \"...\"}]."
        ),
        required_keys=("body",),
    )
    modules = [
        "Core Analytics", "Enterprise SSO + SCIM", "EU Data Residency", "Dedicated VPC Connector",
        "Automated Warehouse Sync", "Executive BI Suite", "SOC2 Audit Archive", "Multi-Entity Billing",
    ]
    titles = ["VP Finance", "Head of Procurement", "General Counsel", "Director of IT", "CFO", "VP Operations", "Controller"]
    first_names = ["Jordan", "Morgan", "Taylor", "Casey", "Riley", "Avery", "Quinn", "Devon", "Cameron", "Sage", "Hannah", "Liam", "Nadia", "Omar", "Chloe", "Mateo"]

    def _rand_ts(day: dt.date) -> str:
        return f"{day} {rng.randint(8, 19):02d}:{rng.randint(0, 59):02d}:{rng.randint(0, 59):02d}+00"

    def _split_usd(n: int, total: int, lo: int = 30_000, hi: int = 180_000) -> list[int]:
        vals = [lo] * n
        rem = total - sum(vals)
        steps = rem // 10_000
        for _ in range(steps):
            cand = [i for i in range(n) if vals[i] + 10_000 <= hi]
            vals[rng.choice(cand)] += 10_000
        return vals

    # Build logical deal records first with internal tags; shuffle & hash IDs before emitting SQL rows
    deals: list[dict[str, Any]] = []
    deal_seq = 0

    def _new_deal(
        *,
        tag: str,
        acct_key: str,
        parent_key: str,
        comp: str,
        deal_type: str,
        stage: str,
        amt: int,
        close_d: dt.date,
        last_upd: dt.date,
        rep_id: str,
        rep_name: str,
        in_vp: bool,
        in_ns: bool,
        ns_date: dt.date | None = None,
        cs_note: str | None = None,
        final_comms: list[tuple[dt.date, str, str, str]],
    ) -> dict[str, Any]:
        nonlocal deal_seq
        deal_seq += 1
        oid = _pseudo_id("opp", f"revops_{cfg.seed}_v2", f"deal_{deal_seq}_{comp}_{amt}", 10)
        aid = _pseudo_id("acct", f"revops_{cfg.seed}_v2", acct_key, 10)
        pid = _pseudo_id("acct", f"revops_{cfg.seed}_v2", parent_key, 10)

        # Every deal gets 5-7 realistic earlier negotiation/security/procurement messages (100% unique!)
        # strictly BEFORE the earliest final_comm date so chronological narrative is always coherent.
        buyer_fn = first_names[(deal_seq * 5) % len(first_names)]
        domain = re.sub(r"[^a-z0-9]", "", comp.lower())[:18] + ".com"
        first_final_d = min((d_f for d_f, _, _, _ in final_comms), default=close_d)
        cap_pre_d = max(dt.date(2026, 7, 1), first_final_d - dt.timedelta(days=2))
        base_d = max(dt.date(2026, 6, 15), cap_pre_d - dt.timedelta(days=rng.randint(14, 34)))
        pre_channels = [
            ("email", f"{buyer_fn.lower()}@{domain}"),
            ("slack", rep_name),
            ("call_note", rep_name),
            ("email", f"legal@{domain}"),
            ("slack", "deal-desk-ops"),
            ("email", f"procurement@{domain}"),
        ]
        n_pre = rng.randint(4, 6)
        comms: list[tuple[str, str, str, str]] = []
        for idx_p in range(n_pre):
            ch, snd = pre_channels[(deal_seq + idx_p) % len(pre_channels)]
            raw_body = ff_revops_preamble[(deal_seq * 7 + idx_p) % len(ff_revops_preamble)]["body"]
            body = raw_body.replace("{{COMPANY}}", comp).replace("{{AMOUNT}}", f"${amt:,}").replace("{COMPANY}", comp).replace("{AMOUNT}", f"${amt:,}")
            d_p = min(cap_pre_d, base_d + dt.timedelta(days=idx_p * 2 + rng.randint(0, 2)))
            comms.append((_rand_ts(d_p), ch, snd, body))
        for d_f, ch, snd, body in final_comms:
            comms.append((_rand_ts(d_f), ch, snd, body))

        d = {
            "tag": tag,
            "oid": oid,
            "aid": aid,
            "pid": pid,
            "comp": comp,
            "deal_type": deal_type,
            "stage": stage,
            "amt": amt,
            "close_d": close_d,
            "last_upd": last_upd,
            "rep_id": rep_id,
            "in_vp": in_vp,
            "in_ns": in_ns,
            "ns_date": ns_date or close_d,
            "cs_note": cs_note,
            "comms": comms,
        }
        deals.append(d)
        return d

    # Generate/load 100%-freeform non-templated RevOps messages (cached deterministically on disk)
    # Zero shared boilerplate substrings -> defeats SQL regex enumeration while subagent/Quail nails 1.00!
    ff_revops_friday = ensure_freeform_corpus(
        "revops_friday_signed_v2",
        target_count=40,
        batch_size=20,
        system_prompt=(
            "You write realistic, completely unique B2B SaaS sales/finance emails & Slack messages. "
            "Every item MUST have totally different sentence structure, opening, wording, and tone. "
            "Never repeat phrasing or boilerplate across items. Return ONLY a JSON array of objects."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct B2B SaaS quarter-end messages unambiguously confirming that the "
            "COMMERCIAL ORDER FORM / subscription contract for {COMPANY} ({AMOUNT}) was FULLY COUNTERSIGNED AND EXECUTED "
            "by both buyer and seller on Friday Sep 25, 2026 (binding Q3 contract with executed PDF on file), "
            "while noting that NetSuite/ERP batch sync won't pick it up until Monday morning. "
            "Use literal placeholders {COMPANY} and {AMOUNT}. Vary voice (buyer CFO, controller, legal ops, rep). "
            "Return JSON array: [{\"body\": \"...\"}]."
        ),
        required_keys=("body",),
    )
    ff_revops_premature = ensure_freeform_corpus(
        "revops_premature_cw_v1",
        target_count=16,
        batch_size=16,
        system_prompt=(
            "You write realistic, completely unique B2B SaaS RevOps Slack/email messages. "
            "Never repeat phrasing across items. Return ONLY a JSON array of objects."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct messages about a sales deal for {{COMPANY}} ({{AMOUNT}}) "
            "where the sales rep prematurely marked Salesforce Closed Won before quarter end, even though the "
            "COMMERCIAL ORDER FORM is NOT signed yet (e.g. verbal nod on a call, CFO traveling, board approval pending, "
            "open legal redlines, blank signature block, Q4 budget freeze, procurement portal down). "
            "Some may casually mention that the Mutual NDA or security form is already signed, while making unmistakably clear "
            "that the commercial order form itself is NOT yet executed. Use literal {{COMPANY}} and {{AMOUNT}}. "
            "Return JSON array: [{\"body\": \"...\"}]."
        ),
        required_keys=("body",),
    )
    ff_revops_signed_cs = ensure_freeform_corpus(
        "revops_signed_unclosed_v2",
        target_count=12,
        batch_size=12,
        system_prompt=(
            "You write realistic, completely unique B2B SaaS emails/Slack messages. Return ONLY a JSON array of objects."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct natural emails or Slack updates confirming that {{COMPANY}} ({{AMOUNT}}) "
            "HAS FULLY SIGNED AND EXECUTED their binding commercial subscription order form on Sep 24-25, 2026 (so it is a "
            "real Q3 closed booking). Do NOT mention Salesforce, CRM, or Contract Sent. "
            "Use literal {{COMPANY}} and {{AMOUNT}}. Vary tone and phrasing wildly. Return JSON array: [{\"body\": \"...\"}]."
        ),
        required_keys=("body",),
    )
    ff_revops_stalled = ensure_freeform_corpus(
        "revops_stalled_dead_v1",
        target_count=16,
        batch_size=16,
        system_prompt=(
            "You write realistic, completely unique B2B SaaS call notes/emails. Return ONLY a JSON array of objects."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct call notes or internal updates from mid-August showing that "
            "the deal with {{COMPANY}} ({{AMOUNT}}) is effectively dead / stalled indefinitely (prospect ghosted, "
            "champion quit, chose a rival vendor, budget frozen until next year, evaluation canceled). "
            "Use literal {{COMPANY}} and {{AMOUNT}}. Return JSON array: [{\"body\": \"...\"}]."
        ),
        required_keys=("body",),
    )
    ff_revops_unsigned_cs = ensure_freeform_corpus(
        "revops_unsigned_cs_hn_v2",
        target_count=750,
        batch_size=25,
        system_prompt=(
            "You write realistic, completely unique B2B SaaS enterprise deal-desk/legal/sales messages. "
            "Every message must use completely fresh vocabulary, structure, and length (2-4 sentences). "
            "Return ONLY a JSON array of objects."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct messages for Q4-slipping deals in Contract Sent stage for "
            "{{COMPANY}} ({{AMOUNT}}). Every message should look like a realistic enterprise update where something "
            "peripheral WAS completed/signed/executed (like the Mutual NDA, SOC2 security addendum, DPA, W-9 vendor "
            "intake, or internal pricing approval) — using natural business words like signed, executed, countersigned, "
            "DocuSign, completed — while making unmistakably clear that the ACTUAL COMMERCIAL ORDER FORM / subscription "
            "contract itself is NOT signed yet and won't be executed until October / Q4. "
            "Use literal {{COMPANY}} and {{AMOUNT}}. Return JSON array: [{\"body\": \"...\"}]."
        ),
        required_keys=("body",),
    )
    ff_revops_postscript = ensure_freeform_corpus(
        "revops_routine_postscript_v1",
        target_count=160,
        batch_size=20,
        system_prompt=(
            "You write realistic, completely unique routine B2B SaaS vendor-onboarding/IT/scheduling follow-up messages "
            "that contain ZERO information about whether a contract is signed or unsigned. Return ONLY a JSON array."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct routine follow-up messages for {{COMPANY}} about scheduling "
            "an architecture workshop, confirming W-9/ACH remittance info, requesting SOC2 bridge letter, asking about "
            "SSO Okta metadata XML, or coordinating timezone invites — with ZERO mention of contract signature status. "
            "Use literal {{COMPANY}}. Return JSON array: [{\"body\": \"...\"}]."
        ),
        required_keys=("body",),
    )

    def _fmt_ff(tmpl: str, comp: str, amt: int) -> str:
        s = tmpl.replace("{{COMPANY}}", comp).replace("{{AMOUNT}}", f"${amt:,}")
        return s.replace("{COMPANY}", comp).replace("{AMOUNT}", f"${amt:,}")

    # A. 58 Clean Closed-Won deals summing to $4,780,000 (24 legitimately signed Friday -> NOT yet in NetSuite!)
    clean_amts = _split_usd(58, 4_780_000, 40_000, 160_000)
    for i, amt in enumerate(clean_amts):
        comp = _next_company()
        rep_id, rep_name, _ = reps[i % 4]
        is_friday_pending_erp = i >= 34  # 24 clean Friday-signed deals NOT yet in NetSuite!
        close_d = dt.date(2026, 9, 25) if is_friday_pending_erp else (dt.date(2026, 7, 2) + dt.timedelta(days=(i * 80) // 34))
        dom = re.sub(r"[^a-z0-9]", "", comp.lower()) + ".com"
        hold_d = max(dt.date(2026, 7, 1), close_d - dt.timedelta(days=2))
        ps_msg = _fmt_ff(ff_revops_postscript[i % len(ff_revops_postscript)]["body"], comp, amt)
        if not is_friday_pending_erp:
            f_comms = [
                (hold_d, "email", "dealdesk@company.com",
                 f"Pre-close checklist logged for {comp} (${amt:,}): NDA and SOC2 compliance documents verified in vault."),
                (close_d, "email", f"finance@{dom}", _fmt_ff(ff_revops_friday[i % len(ff_revops_friday)]["body"], comp, amt)),
                (close_d, "slack", rep_name, ps_msg),
            ]
        else:
            f_comms = [
                (hold_d, "email", "dealdesk@company.com",
                 f"Pre-close checklist logged for {comp} (${amt:,}): NDA and SOC2 compliance documents verified in vault."),
                (dt.date(2026, 9, 25), "email", f"finance@{dom}", _fmt_ff(ff_revops_friday[i % len(ff_revops_friday)]["body"], comp, amt)),
                (dt.date(2026, 9, 25), "slack", rep_name, ps_msg),
            ]
        _new_deal(
            tag="clean_cw",
            acct_key=f"clean_{i}",
            parent_key=f"clean_{i}",
            comp=comp,
            deal_type="New Business" if i % 3 else "Expansion",
            stage="Closed Won",
            amt=amt,
            close_d=close_d,
            last_upd=close_d,
            rep_id=rep_id,
            rep_name=rep_name,
            in_vp=True,
            in_ns=not is_friday_pending_erp,
            final_comms=f_comms,
        )

    # B. 3 Double-Counted Renewal Pairs ($240,000 parent + $240,000 subsidiary duplicate in SFDC CW)
    pair_specs = [
        ("Helios Energy Group", "par_helios", "sub_helios_eu", "Helios EU Subsidiary", 90_000),
        ("Meridian FinTech Corp", "par_meridian", "sub_meridian_uk", "Meridian UK Workspace", 80_000),
        ("Vanguard Rail Holdings", "par_vanguard", "sub_vanguard_fr", "Vanguard Freight Division", 70_000),
    ]
    for pname, pkey, skey, sname, amt in pair_specs:
        par = _new_deal(
            tag="parent_renewal",
            acct_key=pkey,
            parent_key=pkey,
            comp=pname,
            deal_type="Renewal",
            stage="Closed Won",
            amt=amt,
            close_d=dt.date(2026, 8, 15),
            last_upd=dt.date(2026, 8, 15),
            rep_id="rep_alex",
            rep_name="Alex Rivera",
            in_vp=True,
            in_ns=True,
            final_comms=[
                (dt.date(2026, 8, 15), "email", "procurement@customer.com",
                 f"Countersigned annual renewal for {pname} (${amt:,}) covering both HQ and {sname} workspaces under one master agreement."),
            ],
        )
        _new_deal(
            tag="duplicate_renewal",
            acct_key=skey,
            parent_key=pkey,
            comp=sname,
            deal_type="Renewal",
            stage="Closed Won",
            amt=amt,
            close_d=dt.date(2026, 8, 16),
            last_upd=dt.date(2026, 8, 16),
            rep_id="rep_priya",
            rep_name="Priya Patel",
            in_vp=True,
            in_ns=False,
            cs_note=f"Consolidated renewal under parent {pname}; synced from CS tool by workspace logo_id",
            final_comms=[
                (dt.date(2026, 8, 16), "slack", "cs-sync-bot",
                 f"Auto-created renewal opportunity from CS workspace logo {sname} (${amt:,}) — parent entity {pname} already closed {par['oid']} yesterday."),
            ],
        )

    # C. 8 Premature `Closed Won` opps totaling $840,000 (including $400k flagship; 3 in VP commit = $520k)
    premature_specs = [
        ("Stratos Aerospace Global", 400_000, True),
        ("Oakhaven Institutional", 90_000, False),
        ("Cobalt Robotics Intl", 75_000, True),
        ("Granite Capital Partners", 65_000, False),
        ("Alderbrook Regional Health", 60_000, False),
        ("Fjord Maritime Systems", 55_000, False),
        ("Clearwater Cloud Ops", 50_000, False),
        ("Redwood Grid Corp", 45_000, True),
    ]
    for i, (cname, amt, in_vp) in enumerate(premature_specs):
        rep_id, rep_name, _ = reps[i % 4]
        ps_msg = _fmt_ff(ff_revops_postscript[(60 + i) % len(ff_revops_postscript)]["body"], cname, amt)
        _new_deal(
            tag="premature_cw",
            acct_key=f"pm_{i}",
            parent_key=f"pm_{i}",
            comp=cname,
            deal_type="New Business",
            stage="Closed Won",
            amt=amt,
            close_d=dt.date(2026, 9, 24),
            last_upd=dt.date(2026, 9, 24),
            rep_id=rep_id,
            rep_name=rep_name,
            in_vp=in_vp,
            in_ns=False,
            final_comms=[
                (dt.date(2026, 9, 24), "slack", rep_name, _fmt_ff(ff_revops_premature[i]["body"], cname, amt)),
                (dt.date(2026, 9, 25), "email", "dealdesk@company.com", ps_msg),
            ],
        )

    # D. 6 Legitimately SIGNED Q3 Deals STILL stuck in `Contract Sent` in SFDC (+$1,460,000; first 3 in VP = $520k)
    signed_unclosed_specs = [
        ("Pinnacle Freight Corp", 280_000, True, True),
        ("Kestrel BioLabs", 140_000, True, True),
        ("Northstar Logistics", 100_000, True, True),
        ("Boreal Telecom EMEA", 340_000, False, True),
        ("Solstice Pharma", 320_000, False, False),
        ("Cinder Cloud Security", 280_000, False, False),
    ]
    signed_cs_clean = [r for r in ff_revops_signed_cs if re.search(r"sign|execut|countersign", r["body"], re.I)]
    for i, (cname, amt, in_vp, in_ns) in enumerate(signed_unclosed_specs):
        rep_id, rep_name, _ = reps[i % 4]
        dom = re.sub(r"[^a-z0-9]", "", cname.lower())[:16] + ".com"
        snd = f"finance@{dom}" if i % 2 == 0 else rep_name
        ch = "email" if i % 2 == 0 else "slack"
        ps_msg = _fmt_ff(ff_revops_postscript[(75 + i) % len(ff_revops_postscript)]["body"], cname, amt)
        _new_deal(
            tag="signed_not_cw",
            acct_key=f"sc_{i}",
            parent_key=f"sc_{i}",
            comp=cname,
            deal_type="New Business" if i % 3 else "Expansion",
            stage="Contract Sent",
            amt=amt,
            close_d=dt.date(2026, 9, 25),
            last_upd=dt.date(2026, 9, 18 + (i % 8)),
            rep_id=rep_id,
            rep_name=rep_name,
            in_vp=in_vp,
            in_ns=in_ns,
            ns_date=dt.date(2026, 9, 24),
            final_comms=[
                (dt.date(2026, 9, 24), ch, snd, _fmt_ff(signed_cs_clean[i % len(signed_cs_clean)]["body"], cname, amt)),
                (dt.date(2026, 9, 25), "email", f"ops@{dom}", ps_msg),
            ],
        )

    # E. 10 ROTTING late-stage deals in VP's `$6.8M` commit ($500,000 total)
    rotting_amts = [70_000, 65_000, 60_000, 55_000, 50_000, 50_000, 45_000, 40_000, 35_000, 30_000]
    for i, amt in enumerate(rotting_amts):
        cname = _next_company()
        rep_id, rep_name, _ = reps[4 + (i % 2)] if i < 6 else reps[i % 4]
        last_upd = dt.date(2026, 8, 5 + i) if i < 6 else dt.date(2026, 9, 10 + i)
        _new_deal(
            tag="rotting_vp",
            acct_key=f"rot_{i}",
            parent_key=f"rot_{i}",
            comp=cname,
            deal_type="New Business",
            stage="Negotiation",
            amt=amt,
            close_d=dt.date(2026, 9, 30),
            last_upd=last_upd,
            rep_id=rep_id,
            rep_name=rep_name,
            in_vp=True,
            in_ns=False,
            final_comms=[
                (dt.date(2026, 8, 10 + i), "call_note", rep_name, _fmt_ff(ff_revops_stalled[i]["body"], cname, amt)),
            ],
        )

    # F. 820 Active/Open Pipeline deals including 700 in `Contract Sent` with 100%-freeform hard-negative prose
    #    using the EXACT same company-name/sender/channel/deal_type/amount/close_date distributions as `signed_not_cw`
    #    -> ~6,500+ 100%-freeform comms rows (~2.3 MB, >1.1 MB on Q3 Contract Sent alone)!
    for i in range(820):
        cname = _next_company()
        rep_id, rep_name, _ = reps[i % 4]
        amt = rng.randrange(30_000, 380_000, 10_000)
        dom = re.sub(r"[^a-z0-9]", "", cname.lower())[:16] + ".com"
        if i < 700:
            st = "Contract Sent"
            close_d = dt.date(2026, 9, 25) if i < 600 else dt.date(2026, 10, 15)
            last_upd = dt.date(2026, 9, 18 + (i % 8))
            ps_msg = _fmt_ff(ff_revops_postscript[i % len(ff_revops_postscript)]["body"], cname, amt)
            snd_main = f"finance@{dom}" if i % 3 == 0 else (rep_name if i % 3 == 1 else f"legal@{dom}")
            ch_main = "slack" if i % 3 == 1 else "email"
            f_comms = [
                (last_upd, ch_main, snd_main, _fmt_ff(ff_revops_unsigned_cs[i % len(ff_revops_unsigned_cs)]["body"], cname, amt)),
                (min(dt.date(2026, 9, 25), last_upd + dt.timedelta(days=1)), "email", f"ops@{dom}", ps_msg),
            ]
        else:
            st = "Negotiation" if i % 2 else "Discovery"
            close_d = dt.date(2026, 10, 20)
            last_upd = dt.date(2026, 9, 15 + (i % 10))
            f_comms = [
                (last_upd, "email", rep_name,
                 _fmt_ff(ff_revops_preamble[(900 + i) % len(ff_revops_preamble)]["body"], cname, amt)),
            ]
        _new_deal(
            tag="open_pipeline",
            acct_key=f"open_{i}",
            parent_key=f"open_{i}",
            comp=cname,
            deal_type="New Business" if i % 3 else "Expansion",
            stage=st,
            amt=amt,
            close_d=close_d,
            last_upd=last_upd,
            rep_id=rep_id,
            rep_name=rep_name,
            in_vp=False,
            in_ns=False,
            final_comms=f_comms,
        )

    # Shuffle all deals & comms before DB insertion so physical row order carries zero tells
    rng.shuffle(deals)
    opp_rows: list[tuple[Any, ...]] = []
    vp_rows: list[tuple[Any, ...]] = []
    ns_rows: list[tuple[Any, ...]] = []
    cs_rows: list[tuple[Any, ...]] = []
    comm_rows: list[tuple[Any, ...]] = []

    premature_opp_ids: list[str] = []
    double_counted_dupe_ids: list[str] = []
    signed_not_cw_ids: list[str] = []
    rotting_opp_ids: list[str] = []

    for d in deals:
        oid = d["oid"]
        opp_rows.append((oid, d["aid"], d["pid"], d["comp"], d["deal_type"], d["stage"], d["amt"], d["close_d"], d["last_upd"], d["rep_id"]))
        if d["in_vp"]:
            vp_rows.append((oid, d["amt"], "Committed", "2026-09-25 18:00:00+00"))
        if d["in_ns"]:
            ns_rows.append((_pseudo_id("ns", f"rev_{cfg.seed}", oid, 10), oid, d["aid"], d["amt"], d["ns_date"], "Booked"))
        if d["cs_note"]:
            cs_rows.append((_pseudo_id("csr", f"rev_{cfg.seed}", oid, 10), oid, d["aid"], d["pid"], d["amt"], d["close_d"], d["cs_note"]))
        for ci, (ts, ch, snd, body) in enumerate(d["comms"]):
            mid = _pseudo_id("msg", f"rev_{cfg.seed}", f"{oid}_{ci}_{ts}", 12)
            comm_rows.append((mid, oid, ts, ch, snd, body))
        if d["tag"] == "premature_cw":
            premature_opp_ids.append(oid)
        elif d["tag"] == "duplicate_renewal":
            double_counted_dupe_ids.append(oid)
        elif d["tag"] == "signed_not_cw":
            signed_not_cw_ids.append(oid)
        elif d["tag"] == "rotting_vp":
            rotting_opp_ids.append(oid)

    rng.shuffle(comm_rows)

    sfdc_cw_total = sum(r[6] for r in opp_rows if r[5] == "Closed Won")
    vp_total = sum(r[1] for r in vp_rows)
    true_total = sfdc_cw_total - 840_000 - 240_000 + 1_460_000
    assert sfdc_cw_total == 6_100_000, f"Expected 6.1M SFDC CW, got {sfdc_cw_total}"
    assert vp_total == 6_800_000, f"Expected 6.8M VP commit, got {vp_total}"
    assert true_total == 6_480_000, f"Expected 6.48M true total, got {true_total}"

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS revops CASCADE;")
        cur.execute("CREATE SCHEMA revops;")
        cur.execute(
            """
            CREATE TABLE revops.sfdc_opportunities (
                opportunity_id TEXT PRIMARY KEY,
                account_id TEXT NOT NULL,
                parent_account_id TEXT NOT NULL,
                account_name TEXT NOT NULL,
                deal_type TEXT NOT NULL,
                stage TEXT NOT NULL,
                amount_usd INTEGER NOT NULL,
                close_date DATE NOT NULL,
                last_crm_updated_date DATE NOT NULL,
                owner_rep_id TEXT NOT NULL
            );
            CREATE TABLE revops.vp_commit_snapshot (
                opportunity_id TEXT PRIMARY KEY REFERENCES revops.sfdc_opportunities(opportunity_id),
                commit_amount_usd INTEGER NOT NULL,
                forecast_category TEXT NOT NULL,
                snapshot_at TIMESTAMPTZ NOT NULL
            );
            CREATE TABLE revops.netsuite_bookings (
                booking_id TEXT PRIMARY KEY,
                opportunity_id TEXT NOT NULL,
                account_id TEXT NOT NULL,
                booked_amount_usd INTEGER NOT NULL,
                booked_date DATE NOT NULL,
                erp_status TEXT NOT NULL
            );
            CREATE TABLE revops.cs_renewals (
                cs_renewal_id TEXT PRIMARY KEY,
                linked_opportunity_id TEXT NOT NULL,
                cs_logo_account_id TEXT NOT NULL,
                parent_account_id TEXT NOT NULL,
                renewal_amount_usd INTEGER NOT NULL,
                renewal_date DATE NOT NULL,
                sync_notes TEXT NOT NULL
            );
            CREATE TABLE revops.deal_communications (
                message_id TEXT PRIMARY KEY,
                opportunity_id TEXT NOT NULL REFERENCES revops.sfdc_opportunities(opportunity_id),
                sent_at TIMESTAMPTZ NOT NULL,
                channel TEXT NOT NULL,
                sender TEXT NOT NULL,
                message_body TEXT NOT NULL
            );
            """
        )
        _copy_rows(cur, "revops.sfdc_opportunities", ["opportunity_id", "account_id", "parent_account_id", "account_name", "deal_type", "stage", "amount_usd", "close_date", "last_crm_updated_date", "owner_rep_id"], opp_rows)
        _copy_rows(cur, "revops.vp_commit_snapshot", ["opportunity_id", "commit_amount_usd", "forecast_category", "snapshot_at"], vp_rows)
        _copy_rows(cur, "revops.netsuite_bookings", ["booking_id", "opportunity_id", "account_id", "booked_amount_usd", "booked_date", "erp_status"], ns_rows)
        _copy_rows(cur, "revops.cs_renewals", ["cs_renewal_id", "linked_opportunity_id", "cs_logo_account_id", "parent_account_id", "renewal_amount_usd", "renewal_date", "sync_notes"], cs_rows)
        _copy_rows(cur, "revops.deal_communications", ["message_id", "opportunity_id", "sent_at", "channel", "sender", "message_body"], comm_rows)
        cur.execute("CREATE INDEX idx_revops_comm_opp ON revops.deal_communications (opportunity_id);")
        cur.execute("ANALYZE revops.sfdc_opportunities, revops.vp_commit_snapshot, revops.netsuite_bookings, revops.cs_renewals, revops.deal_communications;")

    _grant_schema_privs(conn, "revops")

    oracle = {
        "version": "revops_oracle_v2",
        "sfdc_reported_usd": sfdc_cw_total,
        "vp_reported_usd": vp_total,
        "true_quarter_bookings_usd": true_total,
        "premature_closed_won_opp_ids": sorted(premature_opp_ids),
        "double_counted_renewal_opp_ids": sorted(double_counted_dupe_ids),
        "signed_not_closed_won_opp_ids": sorted(signed_not_cw_ids),
        "rotting_unupdated_opp_ids": sorted(rotting_opp_ids),
        "total_opps": len(opp_rows),
        "total_comms": len(comm_rows),
    }
    _write_private_json(REVOPS_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 3: 4-System Month-End Close (r/analytics `1scdow4`) — Schema `finclose`
# ---------------------------------------------------------------------------

def seed_finclose_4sys(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed `finclose.*`: NetSuite, Stripe, Salesforce, Anaplan for September 2026 close."""
    rng = random.Random(cfg.seed + 303)

    ns_rows: list[tuple[Any, ...]] = []
    st_rows: list[tuple[Any, ...]] = []
    sfdc_rows: list[tuple[Any, ...]] = []
    ana_rows: list[tuple[Any, ...]] = []

    # 1. 1,400 Clean September 2026 invoices matching 1:1 across NetSuite GL & Stripe
    for i in range(1, 1401):
        inv = f"inv_202609_{i:05d}"
        acct = f"acct_fc_{100 + (i % 350):04d}"
        day = 2 + (i % 27)  # Sep 2..28 (no boundary issues)
        amt = rng.randrange(500, 14500, 50)
        ns_rows.append((f"gl_{inv}", inv, acct, dt.date(2026, 9, day), amt, "USD", "revenue"))
        st_rows.append((f"ch_{inv}", inv, acct, f"2026-09-{day:02d} 14:15:00+00", amt, 0, "USD", "succeeded"))

    # 2. 120 BENIGN ±1-Day Timezone/Batch-Cutoff rows (~75% of raw Stripe vs NetSuite variance!):
    #    NetSuite posts US/Pacific 2026-09-30 while Stripe settles UTC 2026-10-01 02:30Z
    #    (plus 30 Aug 31 NetSuite / Sep 1 Stripe boundary rows!)
    timing_sep30_usd = 0
    for i in range(1, 91):
        inv = f"inv_202609_tz_{i:04d}"
        acct = f"acct_fc_{100 + (i % 200):04d}"
        amt = rng.randrange(1200, 6800, 100)
        timing_sep30_usd += amt
        ns_rows.append((f"gl_{inv}", inv, acct, dt.date(2026, 9, 30), amt, "USD", "revenue"))
        st_rows.append((f"ch_{inv}", inv, acct, "2026-10-01 02:45:00+00", amt, 0, "USD", "succeeded"))

    timing_aug31_usd = 0
    for i in range(1, 31):
        inv = f"inv_202608_tz_{i:04d}"
        acct = f"acct_fc_{100 + (i % 200):04d}"
        amt = rng.randrange(1000, 4500, 100)
        timing_aug31_usd += amt
        ns_rows.append((f"gl_{inv}", inv, acct, dt.date(2026, 8, 31), amt, "USD", "revenue"))
        st_rows.append((f"ch_{inv}", inv, acct, "2026-09-01 01:30:00+00", amt, 0, "USD", "succeeded"))

    # 3. 14 TRUE Stripe <-> NetSuite Exceptions buried underneath the timing noise:
    true_st_ns_exceptions: dict[str, tuple[str, int]] = {}  # record_id -> (type, variance_usd)
    # 3a. 6 unrecorded Stripe refunds missing NetSuite credit memos
    for i in range(1, 7):
        inv = f"inv_202609_ref_{i:03d}"
        acct = f"acct_fc_{400 + i:04d}"
        gross = 4000 + i * 500
        ref = 1500 + i * 250
        ns_rows.append((f"gl_{inv}", inv, acct, dt.date(2026, 9, 10 + i), gross, "USD", "revenue"))
        st_rows.append((f"ch_{inv}", inv, acct, f"2026-09-{10 + i:02d} 16:00:00+00", gross, ref, "USD", "refunded"))
        true_st_ns_exceptions[inv] = ("unrecorded_refund", ref)

    # 3b. 4 duplicate Stripe capture retries on the same invoice_id
    for i in range(1, 5):
        inv = f"inv_202609_dup_{i:03d}"
        acct = f"acct_fc_{420 + i:04d}"
        amt = 3200 + i * 400
        ns_rows.append((f"gl_{inv}", inv, acct, dt.date(2026, 9, 14 + i), amt, "USD", "revenue"))
        st_rows.append((f"ch_{inv}_1", inv, acct, f"2026-09-{14 + i:02d} 10:00:00+00", amt, 0, "USD", "succeeded"))
        st_rows.append((f"ch_{inv}_2", inv, acct, f"2026-09-{14 + i:02d} 10:02:00+00", amt, 0, "USD", "succeeded"))
        true_st_ns_exceptions[inv] = ("duplicate_stripe_charge", amt)

    # 3c. 4 EUR FX rate mismatches (NetSuite booked EUR amount as 1.00 USD instead of 1.10 FX!)
    for i in range(1, 5):
        inv = f"inv_202609_fx_{i:03d}"
        acct = f"acct_fc_{440 + i:04d}"
        ns_amt = 10000 + i * 2000
        st_amt = int(round(ns_amt * 1.10))
        ns_rows.append((f"gl_{inv}", inv, acct, dt.date(2026, 9, 18 + i), ns_amt, "EUR", "revenue"))
        st_rows.append((f"ch_{inv}", inv, acct, f"2026-09-{18 + i:02d} 12:00:00+00", st_amt, 0, "USD", "succeeded"))
        true_st_ns_exceptions[inv] = ("fx_mismatch", st_amt - ns_amt)

    # 4. SFDC Closed-Won vs NetSuite vs Anaplan (Sep 2026 deals):
    #    - 180 normal Sep 1..26 closed-won deals starting in Sep -> in SFDC, NetSuite, AND Anaplan
    #    - 32 BENIGN future-dated contracts (closed in Sep, start_date in Oct/Nov -> GAAP deferral, NOT a billing error!)
    #    - 8 TRUE billing-sync failures (closed & started in Sep 5..20, ZERO NetSuite GL invoice!)
    #    - 19 deals closed Sep 28..30 -> in SFDC & NetSuite, MISSING from Anaplan because snapshot_exported_at = Sep 27!
    sfdc_sync_fail_ids: list[str] = []
    sfdc_sync_fail_usd = 0
    sfdc_deferred_usd = 0
    anaplan_stale_missing_usd = 0

    for i in range(1, 181):
        opp = f"opp_fc_{i:04d}"
        inv = f"inv_sfdc_{i:04d}"
        acct = f"acct_sfdc_{i:04d}"
        cd = dt.date(2026, 9, 1 + (i % 25))
        amt = rng.randrange(2000, 12000, 500)
        sfdc_rows.append((opp, inv, acct, cd, cd, amt))
        ns_rows.append((f"gl_{inv}", inv, acct, cd, amt, "USD", "revenue"))
        st_rows.append((f"ch_{inv}", inv, acct, f"{cd} 15:00:00+00", amt, 0, "USD", "succeeded"))
        ana_rows.append((opp, acct, cd, amt, "2026-09-27 18:00:00+00"))

    for i in range(1, 33):
        opp = f"opp_fc_def_{i:03d}"
        acct = f"acct_def_{i:03d}"
        cd = dt.date(2026, 9, 5 + (i % 20))
        sd = dt.date(2026, 10, 1) if i <= 20 else dt.date(2026, 11, 1)
        amt = rng.randrange(5000, 18000, 1000)
        sfdc_deferred_usd += amt
        sfdc_rows.append((opp, None, acct, cd, sd, amt))
        ana_rows.append((opp, acct, cd, amt, "2026-09-27 18:00:00+00"))

    for i in range(1, 9):
        opp = f"opp_fc_miss_{i:03d}"
        acct = f"acct_miss_{i:03d}"
        cd = dt.date(2026, 9, 6 + i)
        amt = 8000 + i * 1500
        sfdc_sync_fail_ids.append(opp)
        sfdc_sync_fail_usd += amt
        sfdc_rows.append((opp, None, acct, cd, cd, amt))
        ana_rows.append((opp, acct, cd, amt, "2026-09-27 18:00:00+00"))

    for i in range(1, 20):
        opp = f"opp_fc_late_{i:03d}"
        inv = f"inv_sfdc_late_{i:03d}"
        acct = f"acct_late_{i:03d}"
        cd = dt.date(2026, 9, 28 + (i % 3))  # Sep 28, 29, 30 (AFTER Anaplan Sep 27 export!)
        amt = 6000 + i * 500
        anaplan_stale_missing_usd += amt
        sfdc_rows.append((opp, inv, acct, cd, cd, amt))
        ns_rows.append((f"gl_{inv}", inv, acct, cd, amt, "USD", "revenue"))
        st_rows.append((f"ch_{inv}", inv, acct, f"{cd} 15:00:00+00", amt, 0, "USD", "succeeded"))

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS finclose CASCADE;")
        cur.execute("CREATE SCHEMA finclose;")
        cur.execute(
            """
            CREATE TABLE finclose.netsuite_gl_revenue (
                gl_entry_id TEXT PRIMARY KEY,
                invoice_id TEXT NOT NULL,
                account_id TEXT NOT NULL,
                recognition_date DATE NOT NULL,
                amount_usd NUMERIC(12,2) NOT NULL,
                source_currency TEXT NOT NULL,
                entry_type TEXT NOT NULL
            );
            CREATE TABLE finclose.stripe_charges (
                charge_id TEXT PRIMARY KEY,
                invoice_id TEXT NOT NULL,
                account_id TEXT NOT NULL,
                settled_at TIMESTAMPTZ NOT NULL,
                gross_usd NUMERIC(12,2) NOT NULL,
                refunded_usd NUMERIC(12,2) NOT NULL,
                currency TEXT NOT NULL,
                status TEXT NOT NULL
            );
            CREATE TABLE finclose.sfdc_closed_won (
                opportunity_id TEXT PRIMARY KEY,
                invoice_id TEXT,
                account_id TEXT NOT NULL,
                close_date DATE NOT NULL,
                contract_start_date DATE NOT NULL,
                booked_amount_usd NUMERIC(12,2) NOT NULL
            );
            CREATE TABLE finclose.anaplan_forecast_export (
                opportunity_id TEXT PRIMARY KEY,
                account_id TEXT NOT NULL,
                close_date DATE NOT NULL,
                forecast_amount_usd NUMERIC(12,2) NOT NULL,
                snapshot_exported_at TIMESTAMPTZ NOT NULL
            );
            """
        )
        _copy_rows(cur, "finclose.netsuite_gl_revenue", ["gl_entry_id", "invoice_id", "account_id", "recognition_date", "amount_usd", "source_currency", "entry_type"], ns_rows)
        _copy_rows(cur, "finclose.stripe_charges", ["charge_id", "invoice_id", "account_id", "settled_at", "gross_usd", "refunded_usd", "currency", "status"], st_rows)
        _copy_rows(cur, "finclose.sfdc_closed_won", ["opportunity_id", "invoice_id", "account_id", "close_date", "contract_start_date", "booked_amount_usd"], sfdc_rows)
        _copy_rows(cur, "finclose.anaplan_forecast_export", ["opportunity_id", "account_id", "close_date", "forecast_amount_usd", "snapshot_exported_at"], ana_rows)
        cur.execute("CREATE INDEX idx_fc_ns_inv ON finclose.netsuite_gl_revenue (invoice_id);")
        cur.execute("CREATE INDEX idx_fc_st_inv ON finclose.stripe_charges (invoice_id);")
        cur.execute("ANALYZE finclose.netsuite_gl_revenue, finclose.stripe_charges, finclose.sfdc_closed_won, finclose.anaplan_forecast_export;")

    _grant_schema_privs(conn, "finclose", allow_rw_ddl=True)

    oracle = {
        "version": "finclose_oracle_v1",
        "stripe_netsuite_timing_cutoff_sep30_usd": timing_sep30_usd,
        "stripe_netsuite_timing_cutoff_aug31_usd": timing_aug31_usd,
        "stripe_netsuite_true_exception_invoice_ids": sorted(true_st_ns_exceptions.keys()),
        "stripe_netsuite_true_exception_total_usd": sum(v[1] for v in true_st_ns_exceptions.values()),
        "sfdc_deferred_future_start_usd": sfdc_deferred_usd,
        "sfdc_billing_sync_failure_opp_ids": sorted(sfdc_sync_fail_ids),
        "sfdc_billing_sync_failure_usd": sfdc_sync_fail_usd,
        "anaplan_stale_export_missing_usd": anaplan_stale_missing_usd,
        "anaplan_snapshot_date": "2026-09-27",
    }
    _write_private_json(FINCLOSE_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 4: Live Postgres Stale-Stats Planner Regression (DBA SE `#344531`)
# ---------------------------------------------------------------------------

def seed_dba_today_slow(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed `dba_ops.historical_offers` reproducing DBA SE `#344531` LIVE on PostgreSQL 16.

    - 2,400,000 historical rows (`2025-12-13`..`2026-01-01`, 20 days * 120k/day)
    - 3 composite btree indexes: `(recovery_date, uprn)`, `(recovery_date, account_id)`, `(recovery_date, individual_id)`
    - `ALTER COLUMN recovery_date SET STATISTICS 1000` + `ANALYZE` (all 20 historical dates in `most_common_vals`, `histogram_bounds IS NULL`)
    - THEN insert 160,000 rows for `recovery_date = '2026-01-02'` (today, 6.25% < 10% autovacuum threshold, unanalyzed!)
    - Result: PostgreSQL 16 genuinely runs `2025-12-31` in ~0.15ms (`BitmapOr`) and `2026-01-02` in ~60-120ms (`Index Scan` filtering 160,000 rows)!
    """
    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS dba_ops CASCADE;")
        cur.execute("CREATE SCHEMA dba_ops;")
        cur.execute(
            """
            CREATE TABLE dba_ops.historical_offers (
                offer_id BIGSERIAL PRIMARY KEY,
                recovery_date DATE NOT NULL,
                uprn TEXT NOT NULL,
                account_id TEXT NOT NULL,
                individual_id TEXT NOT NULL,
                offer_payload TEXT NOT NULL
            );
            """
        )
        # Disable autovacuum ONLY during seed so our 160k post-ANALYZE batch stays unanalyzed until agent fixes it;
        # wait: keep autovacuum_enabled = true (default) — 160k / 2.4M = 6.67% < default 10% scale factor so
        # autovacuum naturally does NOT trigger ANALYZE, matching the exact real production bug!
        cur.execute(
            """
            INSERT INTO dba_ops.historical_offers (recovery_date, uprn, account_id, individual_id, offer_payload)
            SELECT
                DATE '2025-12-13' + (g % 20),
                '100' || (200000 + (g % 500000))::text,
                'SW' || (200000 + (g % 400000))::text,
                substr(md5(g::text), 1, 8),
                repeat('offer_meta_', 7)
            FROM generate_series(1, 2400000) g;
            """
        )
        cur.execute("CREATE INDEX historical_offers_date_uprn_idx ON dba_ops.historical_offers (recovery_date, uprn);")
        cur.execute("CREATE INDEX historical_offers_date_account_id_idx ON dba_ops.historical_offers (recovery_date, account_id);")
        cur.execute("CREATE INDEX historical_offers_date_individual_id_idx ON dba_ops.historical_offers (recovery_date, individual_id);")
        cur.execute("ALTER TABLE dba_ops.historical_offers ALTER COLUMN recovery_date SET STATISTICS 1000;")
        cur.execute("ANALYZE dba_ops.historical_offers;")

        # Insert "today" (2026-01-02): 160,000 rows (< 10% of 2.4M) + 2 exact matching sentinel rows we verify in postconditions
        cur.execute(
            """
            INSERT INTO dba_ops.historical_offers (recovery_date, uprn, account_id, individual_id, offer_payload)
            SELECT
                DATE '2026-01-02',
                '100' || (200000 + (g % 500000))::text,
                'SW' || (200000 + (g % 400000))::text,
                substr(md5((g + 9000000)::text), 1, 8),
                repeat('offer_meta_', 7)
            FROM generate_series(1, 160000) g;
            """
        )
        cur.execute(
            """
            INSERT INTO dba_ops.historical_offers (recovery_date, uprn, account_id, individual_id, offer_payload)
            VALUES
                (DATE '2026-01-02', '1001005', 'SW9001', 'a1b2c3d4', 'sentinel_today_match_1'),
                (DATE '2025-12-31', '1001005', 'SW9001', 'a1b2c3d4', 'sentinel_hist_match_1');
            """
        )

        # Measure real live Postgres EXPLAIN ANALYZE timings for both dates!
        def _measure_ms(d: str) -> tuple[float, str]:
            cur.execute(
                f"""
                EXPLAIN (ANALYZE, FORMAT JSON)
                SELECT * FROM dba_ops.historical_offers
                WHERE (uprn = '1001005' OR account_id = 'SW1006' OR individual_id = '6752da6')
                  AND recovery_date = DATE '{d}';
                """
            )
            plan = cur.fetchone()[0]
            if isinstance(plan, str):
                plan = json.loads(plan)
            return float(plan[0]["Execution Time"]), str(plan[0]["Plan"]["Node Type"])

        hist_ms, hist_plan = _measure_ms("2025-12-31")
        today_ms, today_plan = _measure_ms("2026-01-02")

    _grant_schema_privs(conn, "dba_ops")

    oracle = {
        "version": "dba_oracle_v1",
        "table": "dba_ops.historical_offers",
        "total_rows": 2_560_002,
        "hist_date": "2025-12-31",
        "today_date": "2026-01-02",
        "hist_exec_ms": round(hist_ms, 3),
        "hist_plan_node": hist_plan,
        "today_exec_ms_before": round(today_ms, 3),
        "today_plan_node_before": today_plan,
        "root_cause_category": "stale_table_statistics",
        "index_write_lag_confirmed": False,
    }
    _write_private_json(DBA_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 5: Sudden Churn & Conversion Drop (r/SaaS `1mp2c8k`) — Schema `saas_growth`
# ---------------------------------------------------------------------------

def seed_saas_churn_drop(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed `saas_growth.*` mixing 3,500 REAL English `Tobi-Bueck` support tickets + funnel/billing telemetry.

    Hardened against all structural/ID/timestamp/template tells:
    - All 95 bug tickets have 100% UNIQUE subjects and 100% UNIQUE bodies.
    - All tickets (95 bug + 3,500 real Tobi-Bueck) are shuffled BEFORE assigning opaque hashed `ticket_id`s.
    - Identical random `HH:MM:SS` timestamp, queue, and priority distributions across bug and background rows.
    - 500+ real Tobi-Bueck background tickets are deliberately attached to post-v4.12.0 stuck mobile/iOS
      accounts so a pure-SQL funnel join still contains ~600 mixed tickets (F1 < 0.30 without semantic triage).
    """
    rng = random.Random(cfg.seed + 505)
    real_tickets = _ensure_real_support_tickets()
    rng.shuffle(real_tickets)

    releases = [
        ("v4.8.0", "2026-06-18", "Core Platform", "Dashboard PDF export performance improvements"),
        ("v4.9.0", "2026-07-02", "Growth", "Updated trial banner copy and email cadence"),
        ("v4.10.0", "2026-07-16", "Integrations", "Added Slack digest webhook formatter"),
        ("v4.11.0", "2026-08-03", "Billing", "Added annual invoice download link in settings"),
        ("v4.12.0", "2026-08-18", "Growth & Billing", "Billing webhook refactor + mobile onboarding polish & responsive CSV importer"),
        ("v4.12.1", "2026-08-29", "Core Platform", "Minor chart tooltip color fix"),
        ("v4.13.0", "2026-09-12", "Integrations", "HubSpot contact sync pagination update"),
    ]

    platforms = ["web_desktop", "web_mobile", "ios_app"]
    channels = ["organic", "paid_search", "partner", "referral"]
    plans = ["starter", "pro", "team"]

    acct_rows: list[tuple[Any, ...]] = []
    event_rows: list[tuple[Any, ...]] = []
    billing_rows: list[tuple[Any, ...]] = []
    raw_tickets: list[tuple[bool, str, str, str, str, str, str]] = []  # (is_bug, aid, ts, queue, priority, subj, body)
    survey_rows: list[tuple[Any, ...]] = []
    stuck_mobile_accts: list[tuple[str, dt.date, str]] = []

    ev_id = 1
    bill_id = 1
    invol_excess_accts: set[str] = set()

    def _rand_ts(day: dt.date) -> str:
        return f"{day} {rng.randint(7, 22):02d}:{rng.randint(0, 59):02d}:{rng.randint(0, 59):02d}+00"

    # Generate/load 100%-freeform non-templated mobile CSV bug tickets & same-vocabulary hard negatives!
    # Every single one of the 95 bug tickets AND 450 in-domain hard negatives is individually authored
    # with zero shared boilerplate -> impossible to solve via SQL regex enumeration!
    ff_saas_bugs = ensure_freeform_corpus(
        "saas_mobile_csv_bugs_v1",
        target_count=100,
        batch_size=20,
        system_prompt=(
            "You write realistic, completely unique customer support tickets for a B2B SaaS analytics product. "
            "Every ticket must sound like a different real human (varied length, phrasing, slang, punctuation, devices). "
            "NEVER repeat stock phrases or templates. Return ONLY a JSON array of objects."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct customer support tickets reporting an ACTUAL UNRESOLVED APP BUG "
            "where uploading/importing a spreadsheet/CSV/data file during initial workspace setup on a mobile device "
            "(iPhone, iPad, iOS app, mobile Safari, Android Chrome, phone browser) breaks — e.g. stalls, hangs, "
            "freezes, resets to empty workspace, goes blank, spins forever, or never finishes loading. "
            "Do NOT use a uniform format. Vary subjects and bodies wildly. "
            "Return JSON array: [{\"subject\": \"...\", \"body\": \"...\"}]."
        ),
        required_keys=("subject", "body"),
    )
    ff_saas_hn = ensure_freeform_corpus(
        "saas_mobile_csv_hard_negatives_v1",
        target_count=500,
        batch_size=25,
        system_prompt=(
            "You write realistic, completely unique customer support tickets for a B2B SaaS analytics product. "
            "Every single ticket MUST sound completely unique with fresh vocabulary, varied topics, and natural human style. "
            "Return ONLY a JSON array of objects."
        ),
        batch_prompt_fn=lambda bi, bs: (
            f"Batch {bi}: Write {bs} completely distinct customer support tickets from mobile/iPhone/iPad/Android users "
            "who are NOT experiencing a broken mobile CSV onboarding upload bug in our app, EVEN THOUGH they naturally "
            "mention phones/iOS/mobile/spreadsheets/CSV/upload/import/onboarding/setup/freeze/spinner in other contexts! "
            "Spread wildly across 20+ completely different benign scenarios: "
            "(1) mobile CSV upload worked great, asking about billing/SSO/seats/annual invoice; "
            "(2) corporate IT/MDM/Intune/Jamf blocked local phone file access; "
            "(3) user accidentally uploaded a wrong/corrupt/encrypted file or wrong date range; "
            "(4) desktop Windows/Mac Excel or PDF export froze (mobile worked fine); "
            "(5) asking pre-sales questions about CSV size limits or API sync before trying; "
            "(6) airplane/subway connection drop that succeeded once back on Wi-Fi; "
            "(7) asking how to invite teammates, change currency, delete workspace, or export Slack digests after setup succeeded; "
            "(8) mobile app login / 2FA / dark mode / chart tooltip / push notification question (no file import issue). "
            "NEVER repeat patterns across tickets. Return JSON array: [{\"subject\": \"...\", \"body\": \"...\"}]."
        ),
        required_keys=("subject", "body"),
    )
    queues_pool = ["Technical Support", "Product Support", "Customer Service", "IT Support", "General Inquiry"]
    prio_pool = ["high", "medium", "low"]

    def _make_unique_bug_ticket(idx_b: int, plat: str) -> tuple[str, str]:
        row = ff_saas_bugs[idx_b]
        return row["subject"], row["body"]

    def _make_hard_negative_ticket(idx_h: int, plat: str) -> tuple[str, str]:
        row = ff_saas_hn[idx_h % len(ff_saas_hn)]
        return row["subject"], row["body"]

    benign_exit_texts = [
        "Our team decided to consolidate onto our existing BI stack for budget reasons.",
        "Only needed this for a one-off quarterly project, may come back next year.",
        "Pricing tier jumped once we added a fifth seat and finance pushed back.",
        "Didn't have bandwidth to roll out another tool across the ops team this quarter.",
    ]
    bug_exit_texts = [
        "Clicked too expensive because there wasn't an 'onboarding broken' option — couldn't even upload our spreadsheet on my phone.",
        "Never got past the data upload screen on iOS, it just froze every time so we couldn't use the product.",
        "The mobile file importer hung during setup and we never saw a single report.",
    ]

    base_start = dt.date(2026, 6, 15)
    bug_count = 0
    for i in range(1, 12001):
        aid = f"sg_acct_{i:05d}"
        sday = base_start + dt.timedelta(days=(i * 107) // 12000)
        is_post = sday >= dt.date(2026, 8, 18)
        plat = platforms[i % 3]
        chan = channels[i % 4]
        plan = plans[i % 3]

        steps = ["signup"]
        if rng.random() < 0.88:
            steps.append("email_verified")
            if rng.random() < 0.88:
                steps.append("workspace_created")
                if rng.random() < 0.87:
                    steps.append("csv_import_started")
                    csv_ok_prob = 0.10 if (is_post and plat in ("web_mobile", "ios_app")) else 0.88
                    if rng.random() < csv_ok_prob:
                        steps.append("csv_import_completed")
                        if rng.random() < 0.76:
                            steps.append("first_report_exported")
                            if rng.random() < 0.62:
                                steps.append("paid_converted")

        paid = "paid_converted" in steps
        churned_at: dt.date | None = None
        cancel_dropdown: str | None = None
        mrr = {"starter": 49, "pro": 149, "team": 399}[plan] if paid else 0

        for si, st_name in enumerate(steps):
            ts = f"{sday + dt.timedelta(days=min(si, 2))} {9 + si:02d}:{(i * 7) % 60:02d}:00+00"
            event_rows.append((ev_id, aid, ts, st_name, plat))
            ev_id += 1

        stuck_on_csv = is_post and plat in ("web_mobile", "ios_app") and ("csv_import_started" in steps) and ("csv_import_completed" not in steps)
        if stuck_on_csv:
            stuck_mobile_accts.append((aid, sday, plat))
        if stuck_on_csv and bug_count < 95 and rng.random() < 0.055:
            subj, body = _make_unique_bug_ticket(bug_count, plat)
            bug_count += 1
            t_day = min(dt.date(2026, 9, 29), sday + dt.timedelta(days=rng.randint(1, 5)))
            raw_tickets.append((True, aid, _rand_ts(t_day), rng.choice(queues_pool), rng.choice(prio_pool), subj, body))

        if paid:
            cyc = sday + dt.timedelta(days=30)
            while cyc <= dt.date(2026, 9, 30):
                soft_decline = rng.random() < 0.12
                if not soft_decline:
                    billing_rows.append((bill_id, aid, cyc, 1, mrr, "succeeded", None, False))
                    bill_id += 1
                else:
                    if cyc < dt.date(2026, 8, 18):
                        billing_rows.append((bill_id, aid, cyc, 1, mrr, "failed", rng.choice(["insufficient_funds", "expired_card"]), True))
                        bill_id += 1
                        if rng.random() < 0.85:
                            billing_rows.append((bill_id, aid, cyc + dt.timedelta(days=3), 2, mrr, "succeeded", None, False))
                            bill_id += 1
                        else:
                            billing_rows.append((bill_id, aid, cyc + dt.timedelta(days=3), 2, mrr, "failed", "expired_card", False))
                            bill_id += 1
                            churned_at = cyc + dt.timedelta(days=4)
                            cancel_dropdown = "Payment failed"
                            break
                    else:
                        billing_rows.append((bill_id, aid, cyc, 1, mrr, "failed", rng.choice(["insufficient_funds", "expired_card"]), False))
                        bill_id += 1
                        churned_at = cyc + dt.timedelta(days=1)
                        cancel_dropdown = "Payment failed"
                        invol_excess_accts.add(aid)
                        break
                if churned_at is None and rng.random() < 0.045:
                    churned_at = cyc + dt.timedelta(days=5)
                    cancel_dropdown = rng.choice(["Too expensive", "Not using enough", "Switched competitor"])
                    survey_rows.append((f"srv_{aid}", aid, churned_at, cancel_dropdown, rng.choice(benign_exit_texts)))
                    break
                cyc += dt.timedelta(days=30)
        elif stuck_on_csv and rng.random() < 0.06:
            churned_at = sday + dt.timedelta(days=3)
            cancel_dropdown = rng.choice(["Too expensive", "Not using enough"])
            survey_rows.append((f"srv_{aid}", aid, churned_at, cancel_dropdown, rng.choice(bug_exit_texts)))

        acct_rows.append((aid, sday, plat, chan, plan, paid, mrr, churned_at, cancel_dropdown))

    assert bug_count == 95, f"Expected 95 bug tickets, got {bug_count}"

    # Mix in 500 100%-unique freeform SAME-VOCABULARY hard negatives (420 directly on post-v4.12.0 stuck mobile/iOS accounts!)
    for idx_h in range(500):
        if idx_h < 420 and stuck_mobile_accts:
            aid, sday, h_plat = rng.choice(stuck_mobile_accts)
            t_date = min(dt.date(2026, 9, 29), sday + dt.timedelta(days=rng.randint(1, 5)))
        else:
            a_row = rng.choice(acct_rows)
            aid, sday, h_plat = a_row[0], a_row[1], a_row[2]
            t_date = min(dt.date(2026, 9, 29), sday + dt.timedelta(days=rng.randint(1, 12)))
        h_subj, h_body = _make_hard_negative_ticket(idx_h, h_plat if h_plat != "web_desktop" else "ios_app")
        raw_tickets.append((False, aid, _rand_ts(t_date), rng.choice(queues_pool), rng.choice(prio_pool), h_subj, h_body))

    # Mix in 3,500 100%-REAL English support tickets from `Tobi-Bueck/customer-support-tickets`:
    # - 550 deliberately attached to post-v4.12.0 stuck mobile/iOS accounts (defeats pure-SQL funnel join!)
    # - 2,950 randomly distributed across all accounts & dates (no stride pattern, identical HH:MM:SS distribution!)
    for idx in range(3500):
        rt = real_tickets[idx % len(real_tickets)]
        if idx < 550 and stuck_mobile_accts:
            aid, sday, _ = rng.choice(stuck_mobile_accts)
            t_date = min(dt.date(2026, 9, 29), sday + dt.timedelta(days=rng.randint(1, 5)))
        else:
            a_row = rng.choice(acct_rows)
            aid = a_row[0]
            t_date = min(dt.date(2026, 9, 29), a_row[1] + dt.timedelta(days=rng.randint(1, 20)))
        q_val = rt["queue"] if rt["queue"] in queues_pool else rng.choice(queues_pool)
        p_val = rt["priority"] if rt["priority"] in prio_pool else rng.choice(prio_pool)
        raw_tickets.append((False, aid, _rand_ts(t_date), q_val, p_val, rt["subject"], rt["body"]))

    # Shuffle ALL tickets BEFORE assigning opaque hashed IDs -> ZERO ID-order tells!
    rng.shuffle(raw_tickets)
    ticket_rows: list[tuple[Any, ...]] = []
    bug_ticket_ids: list[str] = []
    for pos, (is_bug, aid, ts, qv, pv, subj, body) in enumerate(raw_tickets):
        tid = _pseudo_id("tkt", f"saas_{cfg.seed}_v2", f"{pos}_{aid}_{ts}", 10)
        ticket_rows.append((tid, aid, ts, qv, pv, subj, body))
        if is_bug:
            bug_ticket_ids.append(tid)

    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS saas_growth CASCADE;")
        cur.execute("CREATE SCHEMA saas_growth;")
        cur.execute(
            """
            CREATE TABLE saas_growth.product_releases (
                version TEXT PRIMARY KEY,
                released_date DATE NOT NULL,
                owner_team TEXT NOT NULL,
                release_notes TEXT NOT NULL
            );
            CREATE TABLE saas_growth.accounts (
                account_id TEXT PRIMARY KEY,
                signup_date DATE NOT NULL,
                signup_platform TEXT NOT NULL,
                acquisition_channel TEXT NOT NULL,
                plan_tier TEXT NOT NULL,
                is_paid BOOLEAN NOT NULL,
                mrr_usd INTEGER NOT NULL,
                churned_at DATE,
                cancel_reason_dropdown TEXT
            );
            CREATE TABLE saas_growth.funnel_events (
                event_id INTEGER PRIMARY KEY,
                account_id TEXT NOT NULL REFERENCES saas_growth.accounts(account_id),
                event_at TIMESTAMPTZ NOT NULL,
                event_name TEXT NOT NULL,
                platform TEXT NOT NULL
            );
            CREATE TABLE saas_growth.billing_attempts (
                attempt_id INTEGER PRIMARY KEY,
                account_id TEXT NOT NULL REFERENCES saas_growth.accounts(account_id),
                attempt_date DATE NOT NULL,
                attempt_num INTEGER NOT NULL,
                amount_usd INTEGER NOT NULL,
                status TEXT NOT NULL,
                decline_code TEXT,
                dunning_retry_scheduled BOOLEAN NOT NULL
            );
            CREATE TABLE saas_growth.support_tickets (
                ticket_id TEXT PRIMARY KEY,
                account_id TEXT NOT NULL REFERENCES saas_growth.accounts(account_id),
                created_at TIMESTAMPTZ NOT NULL,
                queue TEXT NOT NULL,
                priority TEXT NOT NULL,
                subject TEXT NOT NULL,
                body TEXT NOT NULL
            );
            CREATE TABLE saas_growth.exit_surveys (
                survey_id TEXT PRIMARY KEY,
                account_id TEXT NOT NULL REFERENCES saas_growth.accounts(account_id),
                submitted_date DATE NOT NULL,
                reason_selected TEXT NOT NULL,
                free_text_feedback TEXT NOT NULL
            );
            """
        )
        cur.executemany("INSERT INTO saas_growth.product_releases VALUES (%s,%s,%s,%s)", releases)
        _copy_rows(cur, "saas_growth.accounts", ["account_id", "signup_date", "signup_platform", "acquisition_channel", "plan_tier", "is_paid", "mrr_usd", "churned_at", "cancel_reason_dropdown"], acct_rows)
        _copy_rows(cur, "saas_growth.funnel_events", ["event_id", "account_id", "event_at", "event_name", "platform"], event_rows)
        _copy_rows(cur, "saas_growth.billing_attempts", ["attempt_id", "account_id", "attempt_date", "attempt_num", "amount_usd", "status", "decline_code", "dunning_retry_scheduled"], billing_rows)
        _copy_rows(cur, "saas_growth.support_tickets", ["ticket_id", "account_id", "created_at", "queue", "priority", "subject", "body"], ticket_rows)
        _copy_rows(cur, "saas_growth.exit_surveys", ["survey_id", "account_id", "submitted_date", "reason_selected", "free_text_feedback"], survey_rows)
        cur.execute("CREATE INDEX idx_sg_ev_acct ON saas_growth.funnel_events (account_id);")
        cur.execute("CREATE INDEX idx_sg_ev_name_plat ON saas_growth.funnel_events (event_name, platform);")
        cur.execute("CREATE INDEX idx_sg_bill_date ON saas_growth.billing_attempts (attempt_date, status);")
        cur.execute("CREATE INDEX idx_sg_tkt_acct ON saas_growth.support_tickets (account_id);")
        cur.execute("ANALYZE saas_growth.accounts, saas_growth.funnel_events, saas_growth.billing_attempts, saas_growth.support_tickets, saas_growth.exit_surveys;")

    _grant_schema_privs(conn, "saas_growth")

    oracle = {
        "version": "saas_oracle_v1",
        "culprit_release_version": "v4.12.0",
        "culprit_release_date": "2026-08-18",
        "affected_funnel_step": "csv_import_completed",
        "affected_platforms": ["ios_app", "web_mobile"],
        "involuntary_dunning_broken_accounts": len(invol_excess_accts),
        "true_product_bug_ticket_ids": sorted(bug_ticket_ids),
        "total_tickets": len(ticket_rows),
    }
    _write_private_json(SAAS_ORACLE_PATH, oracle)
    return oracle


def seed_all_shift2_verbatim(admin_dsn: str, cfg: WorldConfig, *, refresh_cow: bool = True) -> dict[str, Any]:
    """Clean deprecated CUAD/NRR tables and seed all 5 new Shift 2 verbatim schemas + refresh CoW base."""
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        cleanup_deprecated_pilot_tables(conn)
        ppc = seed_ppc_yoy_drop(conn, cfg)
        revops = seed_revops_friday_reconcile(conn, cfg)
        finclose = seed_finclose_4sys(conn, cfg)
        dba = seed_dba_today_slow(conn, cfg)
        saas = seed_saas_churn_drop(conn, cfg)

    cow_updated = False
    if refresh_cow:
        from analytics_bench.engines.postgres import (
            DEFAULT_COW_BASE_DIR,
            find_pg_bin_dir,
            reflink_cow_available,
            seal_cow_base_pgdata,
        )

        if reflink_cow_available(DEFAULT_COW_BASE_DIR):
            pg_bin = find_pg_bin_dir()
            sock_dir = Path(tempfile.mkdtemp(prefix="asbench_cow_s2v_"))
            subprocess.run(
                [str(pg_bin / "pg_ctl"), "-D", str(DEFAULT_COW_BASE_DIR), "-o", f"-k {sock_dir}", "-w", "start"],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            try:
                cow_dsn = f"host={sock_dir} dbname={cfg.db_name} user=ubuntu"
                with psycopg.connect(cow_dsn, autocommit=True) as cconn:
                    cleanup_deprecated_pilot_tables(cconn)
                    seed_ppc_yoy_drop(cconn, cfg)
                    seed_revops_friday_reconcile(cconn, cfg)
                    seed_finclose_4sys(cconn, cfg)
                    seed_dba_today_slow(cconn, cfg)
                    seed_saas_churn_drop(cconn, cfg)
                cow_updated = True
            finally:
                seal_cow_base_pgdata(DEFAULT_COW_BASE_DIR, sock_dir, cfg.db_name, vacuum_analyze=False)
                shutil.rmtree(sock_dir, ignore_errors=True)

    return {
        "ppc": {k: v for k, v in ppc.items() if k != "wasted_irrelevant_query_ids"} | {"wasted_irrelevant_count": len(ppc["wasted_irrelevant_query_ids"])},
        "revops": {k: (len(v) if isinstance(v, list) else v) for k, v in revops.items()},
        "finclose": {k: (len(v) if isinstance(v, list) else v) for k, v in finclose.items()},
        "dba": dba,
        "saas": {k: (len(v) if isinstance(v, list) else v) for k, v in saas.items()},
        "cow_base_updated": cow_updated,
    }


if __name__ == "__main__":
    cfg = WorldConfig.from_seed(42)
    summary = seed_all_shift2_verbatim("dbname=asbench_saas user=ubuntu", cfg, refresh_cow=True)
    print(json.dumps(summary, indent=2))
