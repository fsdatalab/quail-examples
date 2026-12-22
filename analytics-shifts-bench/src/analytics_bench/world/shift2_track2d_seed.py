"""Shift 2 Track 2D (`shift2d_domain_ops`) Benchmark Seeder (6 Practitioner Tasks).

Seeds 6 enterprise schemas:

  1. `finops.*`   — r/aws `1kbctcj`, `7obna5` (NAT gateway spend spike)
  2. `invops.*`   — r/supplychain `1jh9d7i`, `1wo1xo7` (stockouts: book-vs-bin, lead time, demand)
  3. `retfraud.*` — r/FulfillmentByAmazon `1sqviyy`, `bpey9g` (junk returns vs defective lot)
  4. `affops.*`   — r/ecommerce `1p1v14a`, `1k6zjfa` (code leakage and commission hijacking)
  5. `rcm.*`      — r/CodingandBilling `1rkfa6b`, `1lqy5ae` (X12 835 bundling denials)
  6. `secops.*`   — r/sysadmin `1fca7ge`, r/blueteamsec `1t53uh0` (session takeover despite MFA)

Invariants shared by all 6 schemas:
  - No lookup table explains prices, prefix lists, CARC/RARC, Entra codes or ASNs.
  - Rows are shuffled before `_pseudo_id` is assigned.
  - Positive and negative prose share the same length target, writer personas, sender/queue/priority
    distributions and `HH:MM:SS` distribution.
  - Every structured expected value is recomputed from the generated rows with the same definition
    the prompt gives, never copied from a generator label.
  - Oracle JSONs live outside Postgres in `SHIFT2_CACHE_DIR` (mode 0600).
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import random
import re
import statistics
from collections import Counter, defaultdict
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

FINOPS_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2d_finops_oracle_v1.json"
INVOPS_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2d_invops_oracle_v1.json"
RETFRAUD_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2d_retfraud_oracle_v1.json"
AFFOPS_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2d_affops_oracle_v1.json"
RCM_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2d_rcm_oracle_v1.json"
SECOPS_ORACLE_PATH = SHIFT2_CACHE_DIR / "t2d_secops_oracle_v1.json"

N_POS = 70
N_HN = 2200
N_HN_POST = 1760
N_REAL = 900

Q3_START = dt.date(2026, 7, 1)
Q3_END = dt.date(2026, 9, 30)
Q3_DAYS = 92


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def _rand_ts(rng: random.Random, day: dt.date) -> str:
    return f"{day} {rng.randint(0, 23):02d}:{rng.randint(0, 59):02d}:{rng.randint(0, 59):02d}+00"


def _rand_dt(rng: random.Random, day: dt.date) -> dt.datetime:
    return dt.datetime(
        day.year, day.month, day.day, rng.randint(0, 23), rng.randint(0, 59), rng.randint(0, 59), tzinfo=dt.timezone.utc
    )


def _rand_day(rng: random.Random, lo: dt.date, hi: dt.date) -> dt.date:
    return lo + dt.timedelta(days=rng.randint(0, (hi - lo).days))


def _hex(raw: str, n: int) -> str:
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:n]


_STYLES = [
    "blunt and lower-case, like someone typing between meetings",
    "careful and formal, full sentences",
    "chatty, with a small personal aside",
    "dense with concrete numbers and identifiers",
    "written by a non-native English speaker, clear but slightly awkward",
    "slightly annoyed, but professional",
    "methodical: what was checked, then what was found",
    "a handover note for the next shift",
    "a reply that picks up mid-conversation",
]


def _domain_corpus(
    cache_name: str,
    *,
    target_count: int,
    batch_size: int,
    artifact: str,
    facts: str,
    scenarios: list[str],
    with_subject: bool,
) -> list[dict[str, Any]]:
    """Generate a cached corpus; scenarios and styles rotate by batch so no batch shares one template.

    Positive and negative corpora go through this same function so that length, voice and layout
    cannot separate them.
    """
    keys = ("subject", "body") if with_subject else ("body",)
    shape = '[{"subject": "...", "body": "..."}]' if with_subject else '[{"body": "..."}]'
    subject_rule = (
        "Subjects must be neutral and must not give away the outcome described in the body. " if with_subject else ""
    )

    def _prompt(bi: int, bs: int) -> str:
        first = scenarios[bi % len(scenarios)]
        second = scenarios[(bi * 5 + 2) % len(scenarios)]
        style_a = _STYLES[bi % len(_STYLES)]
        style_b = _STYLES[(bi * 4 + 3) % len(_STYLES)]
        return (
            f"Batch {bi}. Write {bs} different {artifact}.\n\n"
            f"Background facts (use naturally, never quote as a block):\n{facts}\n\n"
            f"About half must fit scenario A, the rest scenario B.\n"
            f"Scenario A: {first}\nScenario B: {second}\n\n"
            f"Voices to alternate between: ({style_a}); ({style_b}).\n"
            "The facts that make an item fit its scenario must be stated in the text itself, in the "
            "writer's own words, so a careful reader could tell what happened. Do not label or name the scenario. "
            "Each body is 3 or 4 sentences, 45 to 95 words. Vary openings, names, numbers and sentence order. "
            f"{subject_rule}"
            f"Return JSON array: {shape}."
        )

    return ensure_freeform_corpus(
        cache_name,
        target_count=target_count,
        batch_size=batch_size,
        system_prompt=(
            f"You write realistic, completely unique {artifact}. Every item differs in structure, wording, "
            "people and details. Return ONLY a JSON array of objects."
        ),
        batch_prompt_fn=_prompt,
        required_keys=keys,
        max_workers=6,
    )


def _build_text_rows(
    rng: random.Random,
    *,
    id_prefix: str,
    salt: str,
    pos: list[dict[str, Any]],
    hn: list[dict[str, Any]],
    real: list[dict[str, str]],
    incident_start: dt.date,
    attrs: list[list[str]],
    with_subject: bool,
) -> tuple[list[tuple[Any, ...]], list[str]]:
    """Mix positives, hard negatives and real tickets; return rows `(id, ts, *attrs, [subject], body)`."""
    raw: list[tuple[bool, dt.date, str, str]] = []
    for item in pos[:N_POS]:
        raw.append((True, _rand_day(rng, incident_start, Q3_END), item.get("subject", ""), item["body"]))
    for idx, item in enumerate(hn[:N_HN]):
        lo, hi = (incident_start, Q3_END) if idx < N_HN_POST else (Q3_START, incident_start - dt.timedelta(days=1))
        raw.append((False, _rand_day(rng, lo, hi), item.get("subject", ""), item["body"]))
    for item in real[:N_REAL]:
        raw.append((False, _rand_day(rng, Q3_START, Q3_END), item["subject"], item["body"]))

    rng.shuffle(raw)
    rows: list[tuple[Any, ...]] = []
    pos_ids: list[str] = []
    for idx, (is_pos, day, subject, body) in enumerate(raw):
        ts = _rand_ts(rng, day)
        rid = _pseudo_id(id_prefix, salt, f"{idx}_{ts}", 10)
        meta = tuple(rng.choice(vals) for vals in attrs)
        rows.append((rid, ts, *meta, subject, body) if with_subject else (rid, ts, *meta, body))
        if is_pos:
            pos_ids.append(rid)
    if len(rows) != N_POS + N_HN + N_REAL or len({r[0] for r in rows}) != len(rows):
        raise RuntimeError(f"{salt}: expected {N_POS + N_HN + N_REAL} unique text rows, got {len(rows)}")
    return rows, sorted(pos_ids)


def _real_slice(rng: random.Random) -> list[dict[str, str]]:
    tickets = _ensure_real_support_tickets()
    rng.shuffle(tickets)
    return tickets[:N_REAL]


def _load_schema(
    conn: psycopg.Connection[Any],
    schema: str,
    ddl: str,
    tables: list[tuple[str, list[str], list[tuple[Any, ...]]]],
    index_sql: str,
) -> None:
    """Rebuild one schema atomically: readers see either the old schema or the complete new one."""
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE;")
            cur.execute(f"CREATE SCHEMA {schema};")
            cur.execute(ddl)
            for table, cols, rows in tables:
                _copy_rows(cur, f"{schema}.{table}", cols, rows)
            cur.execute(index_sql)
            for table, _, _ in tables:
                cur.execute(f"ANALYZE {schema}.{table};")
        _grant_schema_privs(conn, schema)
    if not conn.autocommit:
        conn.commit()


# ---------------------------------------------------------------------------
# Task 1: NAT gateway spend spike — schema `finops`
# ---------------------------------------------------------------------------

GIB = 2**30
NAT_PROC_USD = 0.045
NAT_HOUR_USD = 0.045
CROSS_AZ_USD = 0.01
EGRESS_USD = 0.09
INTER_REGION_USD = 0.02

PL_S3_USE1 = "pl-63a5400a"
PL_DDB_USE1 = "pl-02cd2c6b"
S3_USE1_CIDRS = ["52.216.0.0/15", "54.231.0.0/16", "3.5.0.0/19"]
S3_USW2_CIDRS = ["52.218.128.0/17", "52.92.128.0/17"]
AWS_USE1_CIDRS = ["3.216.0.0/14", "44.192.0.0/11"]
DDB_USE1_CIDRS = ["52.94.0.0/22"]
EXTERNAL_CIDRS = ["104.16.0.0/13", "151.101.0.0/16", "34.120.0.0/14"]

NEW_AZ_DATE = dt.date(2026, 8, 14)
NAT_C_DATE = dt.date(2026, 9, 9)

_FINOPS_FACTS = (
    "- AWS account, region us-east-1, production VPC in us-east-1a and us-east-1b; us-east-1c was added in mid-August 2026.\n"
    "- Private subnets reach the internet through managed NAT gateways. S3 and DynamoDB have gateway endpoints that "
    "work only for route tables they are associated with.\n"
    "- The batch/ETL workers that landed in us-east-1c read and write large volumes in same-region S3 buckets.\n"
    "- Finance noticed the NAT gateway data-processing charge climbing sharply after mid-August."
)

# The negatives get their own background: sharing the incident facts above makes the model retell the incident.
_FINOPS_HN_FACTS = (
    "- AWS account, region us-east-1. The production VPC spans us-east-1a, us-east-1b and us-east-1c; staging and "
    "sandbox VPCs are separate, and a second AWS account belongs to the analytics team.\n"
    "- Private subnets reach the internet through managed NAT gateways. S3 and DynamoDB have gateway endpoints.\n"
    "- Each item is only about the ordinary matter in its scenario. No item says or suspects that production "
    "us-east-1c lacks an S3 route or endpoint, that its workers reach S3 through NAT, or that a new zone raised the NAT bill. "
    "No item vouches that S3 routing in production us-east-1c is correct either."
)

_NONPROD = re.compile(r"\b(staging|sandbox|non-?prod\w*)\b", re.I)
_NEW_ZONE = re.compile(r"\b(us-east-)?1c\b|\b(new|newly|third|added|additional|latest)\b[^.]{0,40}\b(zones?|azs?|subnets?)\b", re.I)
_S3_PATH = re.compile(r"\bs3\b|\bbuckets?\b|gateway endpoint", re.I)
_BAD_PATH = re.compile(
    r"\b(missing|missed|lack\w*|without|absent|omitted|forgot\w*|fail\w*|never|not|needs?|isn['’]t|aren['’]t|wasn['’]t|weren['’]t|"
    r"haven['’]t|don['’]t|bypass\w*|leak\w*|skip\w*|hair-?pin\w*|instead|explicitly|ensure|include|nat)\b",
    re.I,
)
_SPEND = re.compile(r"\b(costs?|costing|bills?|billing|fees?|charges?|spend|expens\w*|spik\w*|surg\w*|climb\w*|egress)\b", re.I)
# Phrases that show S3 or NAT is named for another reason than the production us-east-1c S3 route.
_S3_ELSEWHERE = re.compile(
    r"\b(not (to |for |about |from |an? )?(aws )?s3|(nothing to do with|unrelated to|rather than) s3|out of scope|"
    r"not (been )?touched|not a concern|us-west-2|cross-region|replicat\w*|denied|denials?|403|polic(y|ies)|permissions?|kms|iam|"
    r"lifecycle|versioning)\b",
    re.I,
)
_OTHER_NAT_USE = re.compile(
    r"\b(payments?|partners?|saas|stripe|third-party|external|vendors?|registry|images?|pull-through|dynamo\w*|ports?|"
    r"port-allocation|elastic ips?|ebs|rds|cloudwatch)\b",
    re.I,
)
_REPORTING = re.compile(r"\b(dashboards?|tags?|tagg\w+|widgets?|panels?|thresholds?)\b", re.I)
_ANOMALY = re.compile(
    r"\b(bypass\w*|leak\w*|hitting|through (the |our |a )?nat|via (the |our )?nat|spik\w*|surg\w*|climb\w*|jump\w*|balloon\w*)\b", re.I
)


def _retells_nat_incident(item: dict[str, Any]) -> bool:
    """True if a generated finops negative may describe the production us-east-1c S3-through-NAT incident."""
    text = f"{item.get('subject', '')}. {item['body']}"
    if _NONPROD.search(text) or not _NEW_ZONE.search(text):
        return False

    def harmless(part: str) -> bool:
        return bool(_S3_ELSEWHERE.search(part) or (_REPORTING.search(part) and not _ANOMALY.search(part)))

    if re.search(r"\bnat\b", text, re.I) and _SPEND.search(text) and not harmless(text) and not _OTHER_NAT_USE.search(text):
        return True
    return any(
        _S3_PATH.search(part) and _BAD_PATH.search(part) and not harmless(part)
        for part in re.split(r"(?<=[.!?;])\s+", text)
        if re.search(r"\bs3\b", part, re.I) or not re.search(r"dynamo", part, re.I)
    )


def _finops_corpora() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    artifact = "internal infrastructure tickets, pull request comments and Slack messages"
    pos = _domain_corpus(
        "w3_t2d_finops_pos_v1",
        target_count=N_POS,
        batch_size=14,
        artifact=artifact,
        facts=_FINOPS_FACTS,
        with_subject=True,
        scenarios=[
            "The writer traced the production NAT cost jump to same-region S3 traffic from the new us-east-1c private "
            "subnets going through NAT, because that zone's route table never got the S3 gateway endpoint route.",
            "A reviewer points out, after the fact, that the merged change adding us-east-1c to production left the new "
            "private route table out of the S3 endpoint association, and that this is what is driving the NAT bill now.",
            "An engineer looking at production flow data reports that the ETL workers in us-east-1c are pulling S3 objects "
            "through the NAT gateway since mid-August while the same jobs in 1a and 1b do not, and the bill shows it.",
            "Someone in finance or ops reports the live production NAT data-processing spike since the new zone launch and "
            "says the S3 reads from that zone are the traffic behind it; it is not fixed yet.",
            "On-call describes comparing production route tables across zones and finding the S3 route absent only in the "
            "us-east-1c private table, which explains the NAT gateway charges.",
        ],
    )
    generated = _domain_corpus(
        "w3_t2d_finops_hn_v2",
        target_count=N_HN + 300,
        batch_size=25,
        artifact=artifact,
        facts=_FINOPS_HN_FACTS,
        with_subject=True,
        scenarios=[
            "A third-party SaaS or payment API is called from production us-east-1c workers, so outbound internet traffic "
            "through NAT grew with customer volume. It is legitimate, and the writer notes the destination is not S3.",
            "A staging or sandbox VPC (named as such) lacked the S3 endpoint route in its us-east-1c subnet; it was fixed "
            "there and the writer says production was never involved.",
            "A routine check of the us-east-1a or us-east-1b production route tables confirms the S3 endpoint route is "
            "present and NAT traffic from those two zones is normal. Nothing needs doing.",
            "A planned S3 copy job runs from production us-east-1c workers to buckets in us-west-2 and raised NAT and "
            "inter-region charges as budgeted and approved; it crosses regions, so a gateway endpoint cannot carry it.",
            "The DynamoDB gateway endpoint was added to the us-east-1c route table; DynamoDB is the only service "
            "discussed and the writer says S3 is out of scope for this change.",
            "A job in us-east-1c gets S3 access denied because of an IAM role, bucket policy or KMS key grant. It is a "
            "permissions request only; routing and cost are not discussed.",
            "The us-east-1c NAT gateway ran out of ports or timed out on connections to an external host and was fixed "
            "with more elastic IPs; bytes and spend were flat.",
            "A 2025 NAT cost incident in the analytics team's separate AWS account, closed last year and cited only as "
            "history; the writer says it has no link to the current production VPC.",
            "A theoretical question about NAT pricing, prefix lists or gateway versus interface endpoints, asked for "
            "training or a certification, with no environment, zone or bill mentioned.",
            "A cost alert on RDS storage, EC2 instance hours, CloudWatch Logs or EBS snapshots in us-east-1c, traced to "
            "that service itself. Networking is not involved.",
            "A Terraform refactor that only renames route table modules; the plan is empty as intended and the reviewer approves it.",
            "Planning notes for a possible future eu-west-1 region with the S3 endpoint association as one checklist "
            "item; nothing is deployed there and no past problem is mentioned.",
            "Container image pulls from a public registry in us-east-1c went through NAT and were cut with a "
            "pull-through cache; only registry traffic is discussed.",
            "A dashboard, cost-allocation tag or budget-threshold change that lists NAT and S3 spend for us-east-1a, "
            "us-east-1b and us-east-1c side by side, with no abnormal spend described.",
            "S3 storage charges for a bucket went up because of versioning or missing lifecycle rules; it is about "
            "stored gigabytes, not about data transfer.",
            "A request to open a security group or network ACL for a new service in us-east-1c, with no cost aspect.",
        ],
    )
    hn = [item for item in generated if not _retells_nat_incident(item)][:N_HN]
    if len(hn) < N_HN:
        raise RuntimeError(f"finops: only {len(hn)}/{N_HN} negatives left after dropping {len(generated) - len(hn)} incident retellings")
    return pos, hn


def seed_finops_nat_spike(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed `finops.*`: only one route table both lacks the S3 route and pays NAT for S3 traffic."""
    rng = random.Random(cfg.seed + 2101)
    pos, hn = _finops_corpora()
    real = _real_slice(rng)
    salt = f"finops_{cfg.seed}"

    def aws_id(prefix: str, name: str) -> str:
        return f"{prefix}-0{_hex(f'{salt}:{prefix}:{name}', 16)}"

    vpc = aws_id("vpc", "prod")
    nats = {z: aws_id("nat", z) for z in ("a", "b", "c")}
    vpce_s3, vpce_ddb = aws_id("vpce", "s3"), aws_id("vpce", "ddb")
    igw, pcx = aws_id("igw", "prod"), aws_id("pcx", "shared")

    # name -> (zone, default route target, has S3 route, has DynamoDB route, attached to subnets)
    table_defs: dict[str, tuple[str, str | None, bool, bool, bool]] = {
        "prod-app-1a": ("a", nats["a"], True, True, True),
        "prod-app-1b": ("b", nats["b"], True, True, True),
        "prod-svc-1c": ("c", nats["c"], True, True, True),
        "prod-batch-1c": ("c", nats["c"], False, True, True),
        "prod-data-1a": ("a", None, True, True, True),
        "prod-data-1b": ("b", None, True, True, True),
        "prod-data-1c": ("c", None, False, False, True),
        "prod-edge-1a": ("a", igw, False, False, True),
        "prod-edge-1b": ("b", igw, False, False, True),
        "prod-edge-1c": ("c", igw, False, False, True),
        "prod-legacy-1b": ("b", nats["b"], False, False, False),
        "prod-tools-1a": ("a", nats["a"], True, False, True),
    }
    table_ids = {name: aws_id("rtb", name) for name in table_defs}
    subnets = {name: aws_id("subnet", name) for name in table_defs}
    cidrs = {name: f"10.40.{16 * i}.0/20" for i, name in enumerate(table_defs)}

    rt_rows: list[tuple[Any, ...]] = []
    for name, (zone, default, s3, ddb, attached) in table_defs.items():
        routes: list[dict[str, str]] = [{"DestinationCidrBlock": "10.40.0.0/16", "GatewayId": "local", "State": "active"}]
        if default is not None:
            key = "NatGatewayId" if default.startswith("nat-") else "GatewayId"
            routes.append({"DestinationCidrBlock": "0.0.0.0/0", key: default, "State": "active"})
        if s3:
            routes.append({"DestinationPrefixListId": PL_S3_USE1, "GatewayId": vpce_s3, "State": "active"})
        if ddb:
            routes.append({"DestinationPrefixListId": PL_DDB_USE1, "GatewayId": vpce_ddb, "State": "active"})
        routes.append({"DestinationCidrBlock": "10.41.0.0/16", "VpcPeeringConnectionId": pcx, "State": "active"})
        rng.shuffle(routes)
        rt_rows.append(
            (table_ids[name], vpc, f"us-east-1{zone}", [subnets[name]] if attached else [], json.dumps(routes), json.dumps({"Name": name}))
        )
    rng.shuffle(rt_rows)

    def daily_gib(name: str, group: str, day: dt.date) -> float:
        """Mean GiB per day for one subnet and destination group; 0 means no such traffic."""
        in_c = table_defs[name][0] == "c"
        if in_c and day < NEW_AZ_DATE:
            return 0.0
        ramp = 1.0 if day >= dt.date(2026, 8, 17) else 0.0
        table: dict[tuple[str, str], float] = {
            ("prod-app-1a", "s3e"): 1450.0,
            ("prod-app-1a", "s3w"): 70.0 + 1380.0 * ramp,
            ("prod-app-1a", "aws"): 85.0,
            ("prod-app-1a", "ext"): 310.0 + 190.0 * ramp,
            ("prod-app-1a", "ddb"): 120.0,
            ("prod-app-1b", "s3e"): 1320.0,
            ("prod-app-1b", "s3w"): 45.0,
            ("prod-app-1b", "aws"): 80.0,
            ("prod-app-1b", "ext"): 290.0 + 120.0 * ramp,
            ("prod-app-1b", "ddb"): 110.0,
            ("prod-svc-1c", "s3e"): 520.0,
            ("prod-svc-1c", "aws"): 60.0,
            ("prod-svc-1c", "ext"): 240.0,
            ("prod-svc-1c", "ddb"): 75.0,
            ("prod-batch-1c", "s3e"): 3950.0,
            ("prod-batch-1c", "s3w"): 230.0,
            ("prod-batch-1c", "aws"): 95.0,
            ("prod-batch-1c", "ext"): 130.0,
            ("prod-batch-1c", "ddb"): 60.0,
            ("prod-data-1a", "s3e"): 640.0,
            ("prod-data-1b", "s3e"): 610.0,
            ("prod-edge-1a", "s3e"): 90.0,
            ("prod-edge-1b", "s3e"): 85.0,
            ("prod-edge-1c", "s3e"): 380.0,
            ("prod-tools-1a", "s3e"): 40.0,
            ("prod-tools-1a", "ext"): 25.0,
        }
        return table.get((name, group), 0.0)

    def next_hop(name: str, group: str, day: dt.date) -> str:
        zone, default, s3, ddb, _ = table_defs[name]
        if group == "s3e" and s3:
            return vpce_s3
        if group == "ddb" and ddb:
            return vpce_ddb
        if zone == "c" and default == nats["c"] and day < NAT_C_DATE:
            return nats["a"]
        assert default is not None
        return default

    groups = {
        "s3e": S3_USE1_CIDRS,
        "s3w": S3_USW2_CIDRS,
        "aws": AWS_USE1_CIDRS,
        "ddb": DDB_USE1_CIDRS,
        "ext": EXTERNAL_CIDRS,
    }
    nat_zone = {v: k for k, v in nats.items()}
    flow_raw: list[tuple[Any, ...]] = []
    nat_hour: dict[tuple[str, dt.date, int], int] = defaultdict(int)
    transfer: dict[tuple[str, str, str, dt.date], int] = defaultdict(int)
    first_bad_day: dt.date | None = None
    sep_s3_nat = sep_s3_cross = sep_remote_nat = 0

    for d_off in range(Q3_DAYS):
        day = Q3_START + dt.timedelta(days=d_off)
        weekday_factor = 0.86 if day.weekday() >= 5 else 1.0
        for name in table_defs:
            zone = table_defs[name][0]
            for group, dst_list in groups.items():
                mean = daily_gib(name, group, day)
                if mean <= 0:
                    continue
                hop = next_hop(name, group, day)
                shares = [rng.uniform(0.7, 1.3) for _ in dst_list]
                for dst, share in zip(dst_list, shares):
                    dst_bytes = mean * GIB * weekday_factor * rng.uniform(0.93, 1.07) * share / sum(shares)
                    for slot in range(4):
                        n_bytes = int(dst_bytes / 4 * rng.uniform(0.85, 1.15))
                        ts = f"{day} {slot * 6 + rng.randint(0, 5):02d}:{rng.randint(0, 59):02d}:{rng.randint(0, 59):02d}+00"
                        flow_raw.append((ts, vpc, subnets[name], f"us-east-1{zone}", cidrs[name], dst, hop, n_bytes))
                        if hop not in nat_zone:
                            continue
                        left = n_bytes
                        for h in range(6):
                            part = left if h == 5 else n_bytes // 6
                            nat_hour[(hop, day, slot * 6 + h)] += part
                            left -= part
                        if nat_zone[hop] != zone:
                            transfer[(name, f"us-east-1{zone}", "USE1-DataTransfer-Regional-Bytes", day)] += n_bytes
                        if group == "ext":
                            transfer[(name, f"us-east-1{zone}", "USE1-DataTransfer-Out-Bytes", day)] += n_bytes
                        if group == "s3w":
                            transfer[(name, f"us-east-1{zone}", "USE1-USW2-AWS-Out-Bytes", day)] += n_bytes
                        if group == "s3e":
                            first_bad_day = first_bad_day or day
                        if day.month == 9:
                            if group == "s3e":
                                sep_s3_nat += n_bytes
                                sep_s3_cross += n_bytes if nat_zone[hop] != zone else 0
                            elif group == "s3w":
                                sep_remote_nat += n_bytes

    rng.shuffle(flow_raw)
    flow_rows = [(_pseudo_id("flw", salt, f"{i}_{r[0]}", 12), *r) for i, r in enumerate(flow_raw)]

    acct = "418273950164"
    cur_raw: list[tuple[Any, ...]] = []

    def add_cur(ts: str, usage_type: str, op: str, res: str, az: str, amount: float, rate: float) -> None:
        cur_raw.append((ts, usage_type, op, res, az, round(amount, 6), round(amount * rate, 6)))

    for z, nat in nats.items():
        arn = f"arn:aws:ec2:us-east-1:{acct}:natgateway/{nat}"
        for d_off in range(Q3_DAYS):
            day = Q3_START + dt.timedelta(days=d_off)
            if z == "c" and day < NAT_C_DATE:
                continue
            for hour in range(24):
                ts = f"{day} {hour:02d}:00:00+00"
                add_cur(ts, "USE1-NatGateway-Bytes", "NatGateway", arn, f"us-east-1{z}", nat_hour[(nat, day, hour)] / GIB, NAT_PROC_USD)
                add_cur(ts, "USE1-NatGateway-Hours", "NatGateway", arn, f"us-east-1{z}", 1.0, NAT_HOUR_USD)
    rates = {
        "USE1-DataTransfer-Regional-Bytes": (CROSS_AZ_USD, "InterZone-Out"),
        "USE1-DataTransfer-Out-Bytes": (EGRESS_USD, "RunInstances"),
        "USE1-USW2-AWS-Out-Bytes": (INTER_REGION_USD, "RunInstances"),
    }
    for (name, az, usage_type, day), n_bytes in transfer.items():
        rate, op = rates[usage_type]
        pieces = [rng.uniform(0.6, 1.4) for _ in range(3)]
        for k, piece in enumerate(pieces):
            add_cur(f"{day} {rng.randint(0, 23):02d}:00:00+00", usage_type, op, aws_id("i", f"{name}-{k}"), az, n_bytes / GIB * piece / sum(pieces), rate)
    # Database replication is ordinary cross-AZ traffic that has nothing to do with NAT.
    for d_off in range(Q3_DAYS):
        day = Q3_START + dt.timedelta(days=d_off)
        for name, az in (("prod-data-1a", "us-east-1a"), ("prod-data-1b", "us-east-1b")):
            for k in range(3):
                add_cur(f"{day} {rng.randint(0, 23):02d}:00:00+00", "USE1-DataTransfer-Regional-Bytes", "InterZone-Out", aws_id("i", f"{name}-{k}"), az, rng.uniform(120, 210), CROSS_AZ_USD)
    fleet = [("m6i.2xlarge", 0.384), ("r6g.xlarge", 0.2016), ("c6i.4xlarge", 0.68), ("m6g.large", 0.077)]
    hosts = [(aws_id("i", f"{n}-{k}"), f"us-east-1{table_defs[n][0]}", n) for n in table_defs if table_defs[n][4] for k in range(3)]
    slots = [(h, d, hr) for h in hosts for d in range(Q3_DAYS) for hr in range(24) if not (h[1].endswith("c") and Q3_START + dt.timedelta(days=d) < NEW_AZ_DATE)]
    for (host, az, name), d_off, hour in rng.sample(slots, max(0, 42_000 - len(cur_raw))):
        itype, price = fleet[int(_hex(host, 4), 16) % len(fleet)]
        add_cur(f"{Q3_START + dt.timedelta(days=d_off)} {hour:02d}:00:00+00", f"USE1-BoxUsage:{itype}", "RunInstances", host, az, 1.0, price)
    rng.shuffle(cur_raw)
    cur_rows = [(_pseudo_id("cur", salt, f"{i}_{r[0]}", 14), *r) for i, r in enumerate(cur_raw)]

    tkt_rows, pos_ids = _build_text_rows(
        rng, id_prefix="inf", salt=salt, pos=pos, hn=hn, real=real, incident_start=NEW_AZ_DATE, with_subject=True,
        attrs=[["slack", "jira", "github_pr"], ["platform", "data-eng", "sre", "finops"], ["high", "medium", "low"]],
    )

    _load_schema(
        conn,
        "finops",
        """
        CREATE TABLE finops.cur_line_items (
            line_item_id TEXT PRIMARY KEY,
            usage_start TIMESTAMPTZ NOT NULL,
            usage_type TEXT NOT NULL,
            operation TEXT NOT NULL,
            resource_id TEXT NOT NULL,
            az TEXT NOT NULL,
            usage_amount NUMERIC(18,6) NOT NULL,
            unblended_cost_usd NUMERIC(16,6) NOT NULL
        );
        CREATE TABLE finops.vpc_route_tables (
            route_table_id TEXT PRIMARY KEY,
            vpc_id TEXT NOT NULL,
            az TEXT NOT NULL,
            subnet_ids TEXT[] NOT NULL,
            routes JSONB NOT NULL,
            tags JSONB NOT NULL
        );
        CREATE TABLE finops.vpc_flow_summary (
            flow_id TEXT PRIMARY KEY,
            window_start TIMESTAMPTZ NOT NULL,
            vpc_id TEXT NOT NULL,
            subnet_id TEXT NOT NULL,
            src_az TEXT NOT NULL,
            src_cidr CIDR NOT NULL,
            dst_service_cidr CIDR NOT NULL,
            next_hop_id TEXT NOT NULL,
            bytes BIGINT NOT NULL
        );
        CREATE TABLE finops.infra_tickets (
            ticket_id TEXT PRIMARY KEY,
            created_at TIMESTAMPTZ NOT NULL,
            source TEXT NOT NULL,
            team TEXT NOT NULL,
            priority TEXT NOT NULL,
            subject TEXT NOT NULL,
            body TEXT NOT NULL
        );
        """,
        [
            ("cur_line_items", ["line_item_id", "usage_start", "usage_type", "operation", "resource_id", "az", "usage_amount", "unblended_cost_usd"], cur_rows),
            ("vpc_route_tables", ["route_table_id", "vpc_id", "az", "subnet_ids", "routes", "tags"], rt_rows),
            ("vpc_flow_summary", ["flow_id", "window_start", "vpc_id", "subnet_id", "src_az", "src_cidr", "dst_service_cidr", "next_hop_id", "bytes"], flow_rows),
            ("infra_tickets", ["ticket_id", "created_at", "source", "team", "priority", "subject", "body"], tkt_rows),
        ],
        """
        CREATE INDEX idx_finops_cur_ut ON finops.cur_line_items (usage_type, usage_start);
        CREATE INDEX idx_finops_flow_hop ON finops.vpc_flow_summary (next_hop_id, window_start);
        """,
    )

    assert first_bad_day == NEW_AZ_DATE
    cross_usd = sep_s3_cross / GIB * CROSS_AZ_USD
    oracle = {
        "version": "t2d_finops_oracle_v1",
        "misconfigured_route_table_id": table_ids["prod-batch-1c"],
        "misconfigured_az": "us-east-1c",
        "regression_start_date": str(first_bad_day),
        "avoidable_september_usd": round(sep_s3_nat / GIB * NAT_PROC_USD + cross_usd, 2),
        "avoidable_september_cross_az_usd": round(cross_usd, 2),
        "remaining_september_s3_nat_usd": round(sep_remote_nat / GIB * NAT_PROC_USD, 2),
        "root_cause_ticket_ids": pos_ids,
        "total_tickets": len(tkt_rows),
    }
    _write_private_json(FINOPS_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 2: Stockouts with inventory "in the system" — schema `invops`
# ---------------------------------------------------------------------------

INV_START = dt.date(2026, 6, 3)
INV_DAYS = 120
DRIFT_DATE = dt.date(2026, 7, 15)
DRIFT_DAYS = 7
COUNT_TOLERANCE = 0.02

_INVOPS_FACTS = (
    "- A manufacturer/distributor buys about 300 materials from two dozen suppliers. ERP drives reordering; a separate "
    "WMS holds physical bin counts.\n"
    "- Purchase orders carry a promised date in ERP. Receipts are unloaded at the dock and must then be posted in ERP.\n"
    "- During Q3 2026 the company ran out of several materials although ERP looked fine."
)


def _invops_corpora() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    artifact = "supply chain emails between suppliers, buyers, planners and warehouse staff"
    pos = _domain_corpus(
        "w3_t2d_invops_pos_v1",
        target_count=N_POS,
        batch_size=14,
        artifact=artifact,
        facts=_INVOPS_FACTS,
        with_subject=True,
        scenarios=[
            "A supplier tells the buyer that a specific open purchase order will ship or arrive later than promised, and "
            "it is clear the date in the buyer's ERP is still the old one.",
            "A buyer forwards a supplier's new, later delivery date for a specific order and notes nobody has changed the "
            "promised date in ERP.",
            "Warehouse staff report that a specific delivery was unloaded and is physically on site, but the receipt has "
            "not been posted in ERP, so the order still shows as open.",
            "A supplier shows proof of delivery for a specific order that the customer's system still lists as not "
            "received, and asks for it to be booked in.",
            "A planner discovers that a confirmed slip on a specific order was agreed by phone or email and never "
            "entered, so the system still expects the original date.",
        ],
    )
    hn = _domain_corpus(
        "w3_t2d_invops_hn_v1",
        target_count=N_HN,
        batch_size=25,
        artifact=artifact,
        facts=_INVOPS_FACTS,
        with_subject=True,
        scenarios=[
            "A supplier delay on a specific order where the writer confirms the new date has already been updated in ERP "
            "and planning has re-run.",
            "A delivery was received and the writer confirms it was posted in ERP the same day with matching quantity.",
            "A supplier confirms a specific order is on schedule for the original promised date.",
            "A supplier warned of a possible delay, then confirmed the order shipped on time after all; no date changed.",
            "A question about lead times or safety stock settings in general, with no specific order affected.",
            "A price increase, minimum order quantity or payment terms discussion that does not affect any delivery date.",
            "A quality or packaging complaint about goods already received and posted.",
            "An order that was cancelled or replaced, with the ERP order already closed to match.",
            "A receiving discrepancy that was investigated and closed: the ERP posting was found to be correct.",
            "A supplier holiday shutdown notice stating that all open orders ship before it and no dates move.",
            "A delay that belongs to a different customer or was sent to the wrong recipient, as the writer acknowledges.",
            "A 2025 late-delivery case mentioned in a supplier scorecard review, long since closed.",
            "A demand increase or forecast revision for a material, with supplier dates unchanged.",
            "A request for a quote, samples or a new item setup where no order exists yet.",
        ],
    )
    return pos, hn


def _simulate_sku(rng: random.Random, kind: str, sku: dict[str, Any]) -> dict[str, Any]:
    """Run one SKU day by day. Snapshots are start-of-day, after that day's receipts, before demand and ordering."""
    base, lt = sku["base"], sku["lt"]
    rop, qty = sku["rop"], sku["qty"]
    physical = erp = sku["ss"] + int(base * rng.uniform(6, 14))
    # Seed the pipeline so that the position starts just above the reorder point.
    pos_rows: list[dict[str, Any]] = []
    k = 0
    while erp + sum(p["qty"] for p in pos_rows) <= rop:
        arrive = 3 + int((k + 1) * qty / base * 0.8)
        pos_rows.append({"ordered": min(-1, arrive - lt), "dock": arrive, "post": arrive, "qty": qty})
        k += 1

    leak_start = rng.randint(35, 60)
    leak_total = {
        "phantom_frozen": 10**9,
        "phantom_partial": int(sku["ss"] * rng.uniform(1.7, 2.6)),
        "phantom_unposted": int(sku["ss"] * rng.uniform(1.8, 2.6)),
        "phantom_silent": int(sku["ss"] * rng.uniform(0.30, 0.45)),
    }.get(kind, 0)
    leaked = 0
    surge_start, surge_mult = rng.randint(45, 75), rng.uniform(2.2, 2.9)
    unposted_left = {"unposted": 2, "phantom_unposted": 1}.get(kind, 0)
    last_panic = -99
    snaps: list[tuple[int, int, int, int, int]] = []  # erp, open, demand, shipped, forecast
    phys_sod: list[int] = []

    for d in range(INV_DAYS):
        for p in pos_rows:
            if p["dock"] == d:
                physical += p["qty"]
                if unposted_left and 48 <= d <= 95:
                    p["post"] = None
                    unposted_left -= 1
                elif kind == "late_post" and d >= 28:
                    p["post"] = d + rng.randint(6, 8)
            if p["post"] == d:
                erp += p["qty"]
        open_units = sum(p["qty"] for p in pos_rows if p["ordered"] < d and (p["post"] is None or p["post"] > d))
        demand = max(1, round(base * rng.uniform(0.88, 1.12)))
        if kind == "surge" and d >= surge_start:
            demand = round(demand * surge_mult)
        shipped = min(physical, demand)
        snaps.append((erp, open_units, demand, shipped, base))
        phys_sod.append(physical)

        position = erp + open_units
        day = INV_START + dt.timedelta(days=d)
        lead = lt + rng.choice([-1, 0, 0])
        if kind.startswith("drift") and day >= DRIFT_DATE:
            lead = lt + DRIFT_DAYS + rng.choice([-1, 0, 0, 0, 1])
        if position <= rop:
            pos_rows.append({"ordered": d, "dock": d + lead, "post": d + lead, "qty": qty})
        elif shipped < demand and kind in ("drift_out", "surge") and d - last_panic > 18:
            pos_rows.append({"ordered": d, "dock": d + lead, "post": d + lead, "qty": int(qty * rng.uniform(1.0, 1.6))})
            last_panic = d

        physical -= shipped
        erp -= shipped
        if d >= leak_start and leaked < leak_total and physical > 0:
            loss = min(physical, leak_total - leaked, max(1, int(base * rng.uniform(0.5, 0.9))))
            physical -= loss
            leaked += loss
    return {"snaps": snaps, "physical": phys_sod, "pos": pos_rows}


def seed_invops_stockouts(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed `invops.*` from a daily per-SKU simulation, so each stockout follows from its cause."""
    rng = random.Random(cfg.seed + 2202)
    pos, hn = _invops_corpora()
    real = _real_slice(rng)
    salt = f"invops_{cfg.seed}"

    kinds = (
        ["drift_out"] * 40 + ["drift_masked"] * 20 + ["phantom_frozen"] * 14 + ["phantom_partial"] * 20
        + ["phantom_unposted"] * 12 + ["phantom_silent"] * 8 + ["unposted"] * 16 + ["late_post"] * 30
        + ["surge"] * 32 + ["healthy"] * 108
    )
    suppliers = [_pseudo_id("sup", salt, f"s{i}", 8) for i in range(24)]
    drift_suppliers, late_suppliers, other_suppliers = suppliers[:5], suppliers[5:9], suppliers[9:]
    rng.shuffle(kinds)

    sku_rows: list[tuple[Any, ...]] = []
    snap_rows: list[tuple[Any, ...]] = []
    po_raw: list[tuple[Any, ...]] = []
    count_raw: list[tuple[Any, ...]] = []
    phantom_stockout: list[str] = []
    surge_stockout: list[str] = []
    drift_stockout: list[str] = []
    stockout_all: set[str] = set()
    writeoff_usd = panic_usd = 0.0
    drift_excess: list[int] = []

    for i, kind in enumerate(kinds):
        sku_id = _pseudo_id("sku", salt, f"k{i}", 9)
        base = rng.randint(14, 60)
        lt = rng.randint(9, 13) if kind.startswith("phantom") else rng.randint(12, 24)
        ss_days = {"drift_out": rng.uniform(2.5, 4.0), "drift_masked": rng.uniform(11.0, 13.0)}.get(kind, rng.uniform(5.0, 7.5))
        qty_days = lt + rng.randint(9, 14) if kind == "phantom_frozen" else rng.randint(13, 20)
        ss = int(base * ss_days)
        sku = {"base": base, "lt": lt, "ss": ss, "rop": base * lt + ss, "qty": int(base * qty_days)}
        cost = round(rng.uniform(6.0, 140.0), 2)
        supplier = rng.choice(
            drift_suppliers if kind.startswith("drift") else late_suppliers if kind == "late_post" else other_suppliers
        )
        sim = _simulate_sku(rng, kind, sku)
        sku_rows.append((sku_id, supplier, cost, lt, ss, sku["rop"]))

        stocked_out = False
        for d, (erp, open_units, demand, shipped, forecast) in enumerate(sim["snaps"]):
            day = INV_START + dt.timedelta(days=d)
            snap_rows.append((sku_id, day, erp, open_units, forecast, demand, shipped))
            if day >= Q3_START and shipped < demand:
                stocked_out = True

        for p in sim["pos"]:
            ordered = INV_START + dt.timedelta(days=p["ordered"])
            dock = INV_START + dt.timedelta(days=p["dock"])
            seen_dock = dock <= Q3_END
            posted = INV_START + dt.timedelta(days=p["post"]) if p["post"] is not None else None
            po_raw.append(
                (
                    sku_id, supplier, ordered, ordered + dt.timedelta(days=lt), p["qty"],
                    _rand_ts(rng, dock) if seen_dock else None,
                    _rand_ts(rng, posted) if posted is not None and posted <= Q3_END else None,
                )
            )
            if p["ordered"] >= 0:
                erp, open_units = sim["snaps"][p["ordered"]][:2]
                if ordered >= Q3_START and erp + open_units > sku["rop"]:
                    panic_usd += p["qty"] * cost
                if kind.startswith("drift") and ordered >= DRIFT_DATE and seen_dock:
                    drift_excess.append((dock - ordered).days - lt)

        bins = [f"{rng.choice('ABCDEFGH')}{rng.randint(1, 40):02d}-{rng.randint(1, 6)}-{j}" for j in range(rng.randint(2, 5))]
        count_days = sorted([rng.randint(8, 30), rng.randint(45, 70), rng.randint(76, 95), rng.randint(104, 117)])
        for c_idx, d in enumerate(count_days):
            day = INV_START + dt.timedelta(days=d)
            actual = sim["physical"][d]
            if actual >= 200:
                actual -= rng.randint(0, int(actual * 0.012))
            cuts = sorted(rng.randint(0, actual) for _ in bins[1:])
            parts = [b - a for a, b in zip([0, *cuts], [*cuts, actual])]
            for bin_id, units in zip(bins, parts):
                t0 = dt.datetime(day.year, day.month, day.day, rng.randint(0, 15), rng.randint(0, 59), rng.randint(0, 59), tzinfo=dt.timezone.utc)
                if units > 12 and rng.random() < 0.14:
                    count_raw.append((sku_id, bin_id, t0, max(0, units + rng.choice([-1, 1]) * rng.randint(units // 4, units // 2))))
                    t0 += dt.timedelta(minutes=rng.randint(35, 420), seconds=rng.randint(0, 59))
                count_raw.append((sku_id, bin_id, t0, units))
            if c_idx == len(count_days) - 1:
                unbooked = sum(p["qty"] for p in sim["pos"] if p["dock"] <= d and (p["post"] is None or p["post"] > d))
                book = sim["snaps"][d][0] + unbooked
                short = book - actual
                is_short = short > COUNT_TOLERANCE * book
                if is_short != kind.startswith("phantom"):
                    raise RuntimeError(f"invops: {kind} SKU has short={short} of book={book}")
                if is_short:
                    writeoff_usd += short * cost

        if stocked_out:
            stockout_all.add(sku_id)
            if kind.startswith("phantom"):
                phantom_stockout.append(sku_id)
            elif kind == "surge":
                surge_stockout.append(sku_id)
            elif kind == "drift_out":
                drift_stockout.append(sku_id)
            else:
                raise RuntimeError(f"invops: unexpected stockout in a {kind} SKU")
        elif kind in ("phantom_frozen", "phantom_partial", "phantom_unposted", "surge", "drift_out"):
            raise RuntimeError(f"invops: {kind} SKU never stocked out")

    rng.shuffle(sku_rows)
    rng.shuffle(snap_rows)
    rng.shuffle(po_raw)
    rng.shuffle(count_raw)
    po_rows = [(_pseudo_id("po", salt, f"{i}_{r[0]}_{r[2]}", 11), *r) for i, r in enumerate(po_raw)]
    count_rows = [(_pseudo_id("cc", salt, f"{i}_{r[0]}_{r[1]}", 12), *r) for i, r in enumerate(count_raw)]
    email_rows, pos_ids = _build_text_rows(
        rng, id_prefix="sem", salt=salt, pos=pos, hn=hn, real=real, incident_start=DRIFT_DATE, with_subject=True,
        attrs=[["buyer-desk", "planning", "dc-receiving", "supplier-portal"], ["normal", "high", "low"]],
    )

    _load_schema(
        conn,
        "invops",
        """
        CREATE TABLE invops.sku_master (
            sku_id TEXT PRIMARY KEY,
            supplier_id TEXT NOT NULL,
            unit_cost_usd NUMERIC(10,2) NOT NULL,
            configured_lead_time_days INTEGER NOT NULL,
            safety_stock_units INTEGER NOT NULL,
            reorder_point_units INTEGER NOT NULL
        );
        CREATE TABLE invops.erp_inventory_snapshots (
            sku_id TEXT NOT NULL REFERENCES invops.sku_master(sku_id),
            snapshot_date DATE NOT NULL,
            on_hand_units INTEGER NOT NULL,
            open_po_units INTEGER NOT NULL,
            forecast_units INTEGER NOT NULL,
            demand_units INTEGER NOT NULL,
            shipped_units INTEGER NOT NULL,
            PRIMARY KEY (sku_id, snapshot_date)
        );
        CREATE TABLE invops.wms_cycle_counts (
            count_id TEXT PRIMARY KEY,
            sku_id TEXT NOT NULL REFERENCES invops.sku_master(sku_id),
            bin_id TEXT NOT NULL,
            counted_at TIMESTAMPTZ NOT NULL,
            counted_units INTEGER NOT NULL
        );
        CREATE TABLE invops.po_receipts (
            po_id TEXT PRIMARY KEY,
            sku_id TEXT NOT NULL REFERENCES invops.sku_master(sku_id),
            supplier_id TEXT NOT NULL,
            ordered_date DATE NOT NULL,
            promised_date DATE NOT NULL,
            ordered_units INTEGER NOT NULL,
            dock_received_at TIMESTAMPTZ,
            erp_posted_at TIMESTAMPTZ
        );
        CREATE TABLE invops.supply_emails (
            email_id TEXT PRIMARY KEY,
            sent_at TIMESTAMPTZ NOT NULL,
            mailbox TEXT NOT NULL,
            importance TEXT NOT NULL,
            subject TEXT NOT NULL,
            body TEXT NOT NULL
        );
        """,
        [
            ("sku_master", ["sku_id", "supplier_id", "unit_cost_usd", "configured_lead_time_days", "safety_stock_units", "reorder_point_units"], sku_rows),
            ("erp_inventory_snapshots", ["sku_id", "snapshot_date", "on_hand_units", "open_po_units", "forecast_units", "demand_units", "shipped_units"], snap_rows),
            ("wms_cycle_counts", ["count_id", "sku_id", "bin_id", "counted_at", "counted_units"], count_rows),
            ("po_receipts", ["po_id", "sku_id", "supplier_id", "ordered_date", "promised_date", "ordered_units", "dock_received_at", "erp_posted_at"], po_rows),
            ("supply_emails", ["email_id", "sent_at", "mailbox", "importance", "subject", "body"], email_rows),
        ],
        """
        CREATE INDEX idx_invops_cc_sku ON invops.wms_cycle_counts (sku_id, counted_at);
        CREATE INDEX idx_invops_po_sku ON invops.po_receipts (sku_id, ordered_date);
        """,
    )

    drift_present = sorted({r[1] for r in po_raw if r[1] in drift_suppliers})
    oracle = {
        "version": "t2d_invops_oracle_v1",
        "phantom_stockout_sku_ids": sorted(phantom_stockout),
        "phantom_writeoff_usd": round(writeoff_usd, 2),
        "lead_time_drift_supplier_ids": drift_present,
        "lead_time_drift_days": int(statistics.median(drift_excess)),
        "demand_surge_stockout_sku_count": len(surge_stockout),
        "lead_time_stockout_sku_count": len(drift_stockout),
        "total_stockout_sku_count": len(stockout_all),
        "above_reorder_point_po_usd": round(panic_usd, 2),
        "unentered_supply_email_ids": pos_ids,
        "total_emails": len(email_rows),
    }
    _write_private_json(INVOPS_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 3: Junk returns vs a defective lot — schema `retfraud`
# ---------------------------------------------------------------------------

RING_START = dt.date(2026, 7, 12)

_RETFRAUD_FACTS = (
    "- An online retailer's fulfilment centres (FCs) inspect customer returns of electronics, tools, apparel and home goods.\n"
    "- Inspectors compare what came back with what was shipped: item, serial number, accessories, weight, condition.\n"
    "- In Q3 2026 there were both dishonest returns and a genuinely faulty production lot."
)


def _retfraud_corpora() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    artifact = "return inspection notes and customer service notes from a retail fulfilment centre"
    pos = _domain_corpus(
        "w3_t2d_retfraud_pos_v1",
        target_count=N_POS,
        batch_size=14,
        artifact=artifact,
        facts=_RETFRAUD_FACTS,
        with_subject=False,
        scenarios=[
            "The inspector opened the return and found junk of no value (for example a brick, old cables, a bag of sand, "
            "a book) in place of the product; the shipped item is missing.",
            "The return contains a different, older or broken unit of the same kind; the serial number does not match the "
            "one that was shipped, so the customer kept the new one.",
            "The product housing came back but valuable parts such as the battery, motor or circuit board were removed "
            "before return, and the inspector rules out a packing mistake.",
            "The return box arrived sealed but empty or with filler only, the carrier confirms no damage, and the "
            "inspector concludes the item was never sent back.",
            "The customer returned a cheap look-alike or counterfeit in the original packaging, confirmed by comparing "
            "labels and serial numbers.",
        ],
    )
    hn = _domain_corpus(
        "w3_t2d_retfraud_hn_v1",
        target_count=N_HN,
        batch_size=25,
        artifact=artifact,
        facts=_RETFRAUD_FACTS,
        with_subject=False,
        scenarios=[
            "A genuine manufacturing fault (battery will not charge, motor dead); serial number matches the shipped unit "
            "and all parts are present.",
            "Buyer's remorse: correct item, unused or lightly tried, serial number matches, back to stock.",
            "The weight looked wrong at first, but it was only missing outer packaging or a scale fault; the correct item "
            "and serial number were confirmed.",
            "The wrong item was in the box because our own warehouse picked or labelled it wrong, as shipping records confirm.",
            "The serial number seemed not to match, but it was a typing error at our end and was corrected; same unit.",
            "An accessory such as a charger or cable was forgotten; the customer sent it separately and the case is closed.",
            "Damage in transit confirmed by the carrier; the correct item is in the box and a carrier claim was filed.",
            "Clothing or shoes returned for size or colour; correct item, tags on.",
            "The customer reported receiving a used or empty box from us; the investigation found a warehouse or carrier "
            "error on the outbound shipment, not the customer.",
            "A suspicious return was inspected in full and cleared; the writer states that contents and serial number are right.",
            "Training or procedure note on how to spot swapped items, with no specific return described.",
            "Two customers' returns were mixed up at the inspection bench and then matched back to the right orders.",
            "A refund timing or return label question from a customer; the item has not arrived for inspection yet.",
            "A batch of faulty units from one production lot is held for the supplier; every unit is authentic and complete.",
        ],
    )
    return pos, hn


def seed_retfraud_switcheroo(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed `retfraud.*`: a ring linked through addresses and devices, next to an honest defective lot."""
    rng = random.Random(cfg.seed + 2303)
    pos, hn = _retfraud_corpora()
    real = _real_slice(rng)
    salt = f"retfraud_{cfg.seed}"

    streets = ["ALDER", "BIRCH", "CEDAR", "DOGWOOD", "ELM", "FOSTER", "GRANT", "HARBOR", "IRVING", "JUNIPER", "KNOLL", "LAUREL", "MAPLE", "NORTON", "OAK", "PARKER", "QUINCY", "RIDGE", "SPRUCE", "TILDEN"]
    places = ["COLUMBUS OH 43215", "TUCSON AZ 85719", "RALEIGH NC 27607", "BOISE ID 83702", "DAYTON OH 45402", "TACOMA WA 98405", "MOBILE AL 36604", "RENO NV 89502", "ALBANY NY 12208", "WACO TX 76706", "SALEM OR 97301", "NEWARK NJ 07104"]

    used_addr: set[str] = set()

    def address() -> str:
        while True:
            unit = f" APT {rng.randint(1, 48)}" if rng.random() < 0.4 else ""
            a = f"{rng.randint(10, 9899)} {rng.choice(streets)} {rng.choice(['ST', 'AVE', 'RD', 'LN'])}{unit} {rng.choice(places)}"
            if a not in used_addr:
                used_addr.add(a)
                return a

    def device(tag: str) -> str:
        return _hex(f"{salt}:dev:{tag}", 16)

    buyers = [_pseudo_id("byr", salt, f"b{i}", 10) for i in range(14_000)]
    rng.shuffle(buyers)
    ring, forwarder_users, reseller = buyers[:36], buyers[36:82], buyers[82]
    dorm_users = buyers[83:119]
    lone, twice = buyers[119:209], buyers[209:215]
    ordinary = buyers[215:]
    home = {b: address() for b in buyers}
    dev = {b: device(b) for b in buyers}

    # Neighbouring accounts overlap on either an address or a device, so the full ring needs both links.
    forwarder_addr, dorm_addr = address(), address()
    ring_addrs = [address() for _ in range(9)]
    ring_addrs[4] = forwarder_addr
    ring_devs = [device(f"ring{j}") for j in range(10)]
    for i, b in enumerate(ring):
        home[b] = ring_addrs[i // 4]
        dev[b] = ring_devs[(i + 2) // 4]
    for b in forwarder_users:
        home[b] = forwarder_addr
    shared_kiosk = device("kiosk")
    for b in dorm_users:
        home[b] = dorm_addr
        if rng.random() < 0.5:
            dev[b] = shared_kiosk

    skus: list[dict[str, Any]] = []
    for i in range(120):
        cat = rng.choices(["electronics", "tools", "apparel", "home"], weights=[34, 22, 24, 20], k=1)[0]
        price = {"electronics": rng.uniform(120, 520), "tools": rng.uniform(60, 320), "apparel": rng.uniform(25, 140), "home": rng.uniform(20, 180)}[cat]
        weight = {"electronics": rng.randint(450, 4200), "tools": rng.randint(900, 5200), "apparel": rng.randint(220, 1100), "home": rng.randint(400, 6000)}[cat]
        sku_id = _pseudo_id("itm", salt, f"i{i}", 9)
        lots = [f"L26{rng.randint(10, 39)}{_hex(f'{salt}{i}{j}', 3).upper()}" for j in range(rng.randint(4, 7))]
        skus.append({"id": sku_id, "cat": cat, "price": round(price, 2), "weight": weight, "lots": lots, "rate": {"apparel": 0.36}.get(cat, rng.uniform(0.12, 0.24))})
    hero = next(s for s in skus if s["cat"] == "electronics")
    hero.update(price=349.0, weight=2380, rate=0.10)
    bad_lot = hero["lots"][1]
    high_value = [s for s in skus if s["price"] > 180 and s is not hero]

    orders: list[dict[str, Any]] = []

    def add_order(buyer: str, sku: dict[str, Any], lot: str, day: dt.date, kind: str) -> None:
        orders.append({"buyer": buyer, "sku": sku, "lot": lot, "at": _rand_dt(rng, day), "kind": kind, "addr": home[buyer], "dev": dev[buyer] if rng.random() < 0.94 else device(f"{buyer}{len(orders)}")})

    for i, b in enumerate(ring):
        for k in range(rng.randint(6, 9)):
            on_bad_lot = k == 0 or rng.random() < 0.12
            sku = hero if on_bad_lot else rng.choice(high_value)
            lot = bad_lot if on_bad_lot else rng.choice(sku["lots"])
            add_order(b, sku, lot, _rand_day(rng, RING_START, dt.date(2026, 9, 14)), "ring")
            if k < 3:
                orders[-1]["dev"] = dev[b]
    for _ in range(236):
        sku = rng.choice(skus)
        add_order(reseller, sku, rng.choice([x for x in sku["lots"] if x != bad_lot]), _rand_day(rng, Q3_START, dt.date(2026, 9, 14)), "reseller")
    for b in lone + twice:
        for _ in range(2 if b in twice else 1):
            sku = rng.choice(high_value)
            add_order(b, sku, rng.choice(sku["lots"]), _rand_day(rng, Q3_START, dt.date(2026, 9, 14)), "odd_weight")
    for b in forwarder_users + dorm_users:
        for _ in range(rng.randint(2, 5)):
            sku = rng.choice(skus)
            add_order(b, sku, rng.choice([x for x in sku["lots"] if x != bad_lot]), _rand_day(rng, Q3_START, Q3_END), "shared")
    for _ in range(640):
        add_order(rng.choice(ordinary), hero, bad_lot, _rand_day(rng, dt.date(2026, 7, 20), dt.date(2026, 9, 12)), "bad_lot")
    while len(orders) < 35_000:
        sku = rng.choice(skus)
        lot = rng.choice([x for x in sku["lots"] if x != bad_lot])
        add_order(rng.choice(ordinary), sku, lot, _rand_day(rng, Q3_START, Q3_END), "ordinary")

    rng.shuffle(orders)
    order_rows: list[tuple[Any, ...]] = []
    ret_raw: list[dict[str, Any]] = []
    for idx, o in enumerate(orders):
        sku = o["sku"]
        oid = _pseudo_id("ord", salt, f"{idx}_{o['at']}", 12)
        order_rows.append((oid, o["at"], o["buyer"], sku["id"], o["lot"], sku["weight"], o["addr"], o["dev"], sku["price"]))
        rate = {"ring": 0.90, "reseller": 0.35, "odd_weight": 1.0, "bad_lot": 0.46}.get(o["kind"], sku["rate"])
        back = o["at"] + dt.timedelta(days=rng.randint(5, 16), seconds=rng.randint(0, 86_399))
        if rng.random() >= rate or back.date() > Q3_END:
            continue
        outbound = sku["weight"] + rng.randint(120, 420)
        swapped = o["kind"] == "odd_weight" or (o["kind"] == "ring" and rng.random() < 0.88)
        if swapped:
            mode = rng.random()
            factor = rng.uniform(0.01, 0.05) if mode < 0.35 else rng.uniform(0.18, 0.58) if mode < 0.75 else rng.uniform(1.42, 2.1)
        elif o["kind"] != "bad_lot" and rng.random() < 0.06:
            factor = rng.uniform(0.81, 0.92)
        else:
            factor = rng.uniform(0.982, 1.012)
        reason = {
            "bad_lot": rng.choices(["DEFECTIVE", "NOT_AS_DESCRIBED"], [9, 1])[0],
            "ring": rng.choice(["DEFECTIVE", "NO_LONGER_NEEDED", "NOT_AS_DESCRIBED", "ARRIVED_LATE"]),
        }.get(o["kind"]) or (
            rng.choice(["SIZE_OR_FIT", "SIZE_OR_FIT", "STYLE", "NO_LONGER_NEEDED"]) if sku["cat"] == "apparel"
            else rng.choice(["DEFECTIVE", "NO_LONGER_NEEDED", "NOT_AS_DESCRIBED", "ARRIVED_LATE", "ORDERED_BY_MISTAKE"])
        )
        refund = sku["price"] if rng.random() < 0.9 else round(sku["price"] * rng.choice([0.0, 0.5, 0.8]), 2)
        ret_raw.append({"oid": oid, "at": back, "out": outbound, "ret": max(4, round(outbound * factor)), "refund": refund, "reason": reason, "buyer": o["buyer"], "lot": o["lot"]})

    ring_set = set(ring)
    severe = [r for r in ret_raw if abs(r["ret"] - r["out"]) / r["out"] > 0.35]
    ring_severe = [r for r in severe if r["buyer"] in ring_set]
    per_ring = Counter(r["buyer"] for r in ring_severe)
    if len(per_ring) != len(ring) or min(per_ring.values()) < 2:
        raise RuntimeError("retfraud: every ring account needs at least 2 mismatched returns")
    if any(r["lot"] == bad_lot and r["buyer"] not in ring_set for r in severe):
        raise RuntimeError("retfraud: defective lot must not contain mismatched returns from honest buyers")
    lot_returns = [r for r in ret_raw if r["lot"] == bad_lot and abs(r["ret"] - r["out"]) / r["out"] <= 0.35]

    rng.shuffle(ret_raw)
    carriers = ["UPS", "FEDEX", "USPS"]
    ret_rows = [
        (_pseudo_id("rma", salt, f"{i}_{r['oid']}", 12), r["oid"], r["at"], rng.choice(carriers), r["out"], r["ret"], r["refund"], r["reason"])
        for i, r in enumerate(ret_raw)
    ]
    # Notes carry no return_id: a join to weight data would hand over the positive set without reading.
    note_rows, pos_ids = _build_text_rows(
        rng, id_prefix="ins", salt=salt, pos=pos, hn=hn, real=real, incident_start=RING_START, with_subject=False,
        attrs=[["CMH2", "PHX5", "RDU1", "BOI1"], ["bench", "cs_desk", "returns_audit"], ["insp-11", "insp-14", "insp-19", "insp-23", "insp-31", "insp-37"]],
    )

    _load_schema(
        conn,
        "retfraud",
        """
        CREATE TABLE retfraud.orders (
            order_id TEXT PRIMARY KEY,
            ordered_at TIMESTAMPTZ NOT NULL,
            buyer_account_id TEXT NOT NULL,
            sku_id TEXT NOT NULL,
            lot_code TEXT NOT NULL,
            item_weight_g INTEGER NOT NULL,
            ship_to_address_norm TEXT NOT NULL,
            device_fp TEXT NOT NULL,
            order_total_usd NUMERIC(10,2) NOT NULL
        );
        CREATE TABLE retfraud.return_shipments (
            return_id TEXT PRIMARY KEY,
            order_id TEXT NOT NULL REFERENCES retfraud.orders(order_id),
            received_at TIMESTAMPTZ NOT NULL,
            carrier TEXT NOT NULL,
            outbound_weight_g INTEGER NOT NULL,
            return_scan_weight_g INTEGER NOT NULL,
            refund_issued_usd NUMERIC(10,2) NOT NULL,
            return_reason TEXT NOT NULL
        );
        CREATE TABLE retfraud.fc_inspection_notes (
            note_id TEXT PRIMARY KEY,
            noted_at TIMESTAMPTZ NOT NULL,
            fc_code TEXT NOT NULL,
            source TEXT NOT NULL,
            author TEXT NOT NULL,
            body TEXT NOT NULL
        );
        """,
        [
            ("orders", ["order_id", "ordered_at", "buyer_account_id", "sku_id", "lot_code", "item_weight_g", "ship_to_address_norm", "device_fp", "order_total_usd"], order_rows),
            ("return_shipments", ["return_id", "order_id", "received_at", "carrier", "outbound_weight_g", "return_scan_weight_g", "refund_issued_usd", "return_reason"], ret_rows),
            ("fc_inspection_notes", ["note_id", "noted_at", "fc_code", "source", "author", "body"], note_rows),
        ],
        """
        CREATE INDEX idx_retfraud_ord_buyer ON retfraud.orders (buyer_account_id);
        CREATE INDEX idx_retfraud_ord_lot ON retfraud.orders (sku_id, lot_code);
        CREATE INDEX idx_retfraud_ret_ord ON retfraud.return_shipments (order_id);
        """,
    )

    oracle = {
        "version": "t2d_retfraud_oracle_v1",
        "ring_buyer_account_ids": sorted(ring),
        "ring_mismatched_refund_usd": round(sum(r["refund"] for r in ring_severe), 2),
        "defective_sku_id": hero["id"],
        "defective_lot_code": bad_lot,
        "defective_lot_refund_usd": round(sum(r["refund"] for r in lot_returns), 2),
        "substituted_return_note_ids": pos_ids,
        "total_notes": len(note_rows),
    }
    _write_private_json(RETFRAUD_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 4: Code leakage and commission hijacking — schema `affops`
# ---------------------------------------------------------------------------

AFF_INCIDENT = dt.date(2026, 7, 20)
COUPON_SITES = ["retailmenot.com", "couponfollow.com", "simplycodes.com", "joinhoney.com"]

_AFFOPS_FACTS = (
    "- An online store runs an affiliate programme and has private codes: support-recovery codes sent to single customers "
    "and welcome codes for first orders.\n"
    "- Affiliate terms forbid publishing private codes, bidding on the brand name, and setting affiliate cookies without a "
    "real click.\n"
    "- In Q3 2026 the partnerships and compliance inbox received thousands of messages."
)


def _affops_corpora() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    artifact = "emails in the partnerships and compliance inbox of an online store"
    pos = _domain_corpus(
        "w3_t2d_affops_pos_v1",
        target_count=N_POS,
        batch_size=14,
        artifact=artifact,
        facts=_AFFOPS_FACTS,
        with_subject=True,
        scenarios=[
            "Someone reports, with specifics, that a private support-recovery or welcome code of ours is publicly listed on "
            "a coupon site right now and strangers are redeeming it.",
            "An affiliate reports that another partner's browser extension replaces their tracking at checkout and takes "
            "the commission, with an example they reproduced on our store.",
            "A compliance check confirms that a named partner sets affiliate cookies on our store without a real click, in "
            "breach of our terms.",
            "A creator discovers that a coupon aggregator scraped their exclusive code and published it without "
            "permission, and asks us to act.",
            "Customer service noticed that a one-time apology code issued to a single customer is being used by many "
            "unrelated people who found it online.",
        ],
    )
    hn = _domain_corpus(
        "w3_t2d_affops_hn_v1",
        target_count=N_HN,
        batch_size=25,
        artifact=artifact,
        facts=_AFFOPS_FACTS,
        with_subject=True,
        scenarios=[
            "A suspected code leak was checked and turned out to be the public sitewide sale code, which is meant to be on "
            "coupon sites.",
            "An affiliate asks about a late or missing commission payout; the cause was a bank detail or threshold, not "
            "tracking interference.",
            "A new creator applies to the programme and asks about commission rates and cookie duration.",
            "A coupon site asks for permission to list our offers and has not published anything.",
            "An affiliate suspected that an extension took their commission, but the review showed the customer clicked "
            "the other partner's link days earlier; no violation.",
            "A customer cannot get a welcome or apology code to work because it expired or was already used by them.",
            "A partner asks for a new exclusive code or a higher discount for an upcoming campaign.",
            "Compliance completed a routine partner audit and found no breaches; the partner is in good standing.",
            "A general question or policy draft about browser extensions, cookie rules or code sharing, without any "
            "specific case.",
            "A leaked-code case from 2025 is cited as background; that code was disabled then and nothing is active.",
            "A returned order led to a normal commission reversal, and the affiliate asks for an explanation.",
            "A family member or friend used a customer's referral code as the referral scheme allows.",
            "Creative assets, banner sizes, product feeds or tracking link formatting for a partner.",
            "A report about a different store or brand that reached us by mistake, as the reply points out.",
        ],
    )
    return pos, hn


def seed_affops_leakage(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed `affops.*`: last-second affiliate clicks on sessions another channel had already won."""
    rng = random.Random(cfg.seed + 2404)
    pos, hn = _affops_corpora()
    real = _real_slice(rng)
    salt = f"affops_{cfg.seed}"

    stems = ["KITE", "MAPLE", "RIVER", "COMET", "EMBER", "LUNA", "ORBIT", "PEARL", "QUILL", "RAVEN", "SOLAR", "TULIP", "VELVET", "WILLOW", "ZEPHYR", "AMBER", "BLOOM", "CORAL", "DRIFT", "FABLE", "GLADE", "HAZEL", "INDIGO", "JOLLY"]
    channels = ["affiliate"] * 24 + ["cs_recovery"] * 12 + ["welcome_email"] * 4 + ["sitewide"] * 6
    names: list[str] = []
    while len(names) < len(channels):
        c = f"{rng.choice(stems)}{rng.choice(stems)[:3]}{rng.randint(10, 99)}"
        if c not in names:
            names.append(c)
    promos: dict[str, dict[str, Any]] = {}
    for code, channel in zip(names, channels):
        disc = {"affiliate": rng.choice([10, 12, 15]), "cs_recovery": rng.choice([20, 25, 30]), "welcome_email": rng.choice([15, 20]), "sitewide": rng.choice([5, 10])}[channel]
        promos[code] = {"channel": channel, "disc": disc, "comm": rng.choice([6, 8, 10]) if channel == "affiliate" else 0}
    by_channel: dict[str, list[str]] = defaultdict(list)
    for code, p in promos.items():
        by_channel[p["channel"]].append(code)
    promo_rows = [(c, p["channel"], p["disc"], p["comm"], _rand_ts(rng, _rand_day(rng, dt.date(2026, 5, 1), dt.date(2026, 6, 28)))) for c, p in promos.items()]
    rng.shuffle(promo_rows)

    affiliates = [_pseudo_id("aff", salt, f"a{i}", 8) for i in range(40)]
    hijackers = affiliates[:3]
    aff_domain = {a: f"{rng.choice(['the', 'my', 'daily', 'best'])}{rng.choice(stems).lower()}{rng.choice(['reviews', 'blog', 'finds', 'gear'])}.com" for a in affiliates}
    base_rate = {a: rng.choice([5, 6, 8, 10]) for a in affiliates}

    plan = (
        ["plain"] * 14_600 + ["sitewide"] * 6_100 + ["aff_first"] * 8_300 + ["aff_mid"] * 900 + ["aff_express"] * 600
        + ["aff_reclick"] * 500 + ["hijack"] * 1_850 + ["welcome_ok"] * 2_750 + ["welcome_leak"] * 780
        + ["cs_ok"] * 1_000 + ["cs_leak"] * 620
    )
    rng.shuffle(plan)

    order_rows: list[tuple[Any, ...]] = []
    event_raw: list[tuple[Any, ...]] = []
    hij_n = 0
    hij_usd = legit_comm = leak_disc = 0.0
    for idx, kind in enumerate(plan):
        lo = AFF_INCIDENT if kind in ("hijack", "welcome_leak", "cs_leak") else Q3_START
        done = _rand_dt(rng, _rand_day(rng, lo, Q3_END))
        sid = _pseudo_id("ses", salt, f"{idx}_{done}", 13)
        oid = _pseudo_id("ord", salt, f"{idx}_{sid}", 12)
        subtotal = round(rng.uniform(38.0, 290.0), 2)
        first = rng.random() < 0.34
        code: str | None = None
        aff: str | None = None
        entry = rng.choices(["organic", "google_cpc", "direct", "email"], [36, 30, 22, 12])[0]
        ref = {"organic": rng.choice(["google.com", "bing.com", "duckduckgo.com"]), "google_cpc": "google.com", "direct": None, "email": "mail.google.com"}[entry]
        clicks: list[float] = []

        if kind == "sitewide":
            code = rng.choice(by_channel["sitewide"])
            if rng.random() < 0.35:
                entry, ref = "referral", rng.choice(COUPON_SITES)
        elif kind.startswith("aff_"):
            aff = rng.choice(affiliates)
            code = rng.choice(by_channel["affiliate"]) if rng.random() < 0.7 else None
        elif kind == "hijack":
            aff = rng.choice(hijackers)
            entry = rng.choice(["organic", "google_cpc"])
            ref = "google.com" if entry == "google_cpc" else rng.choice(["google.com", "bing.com"])
            r = rng.random()
            code = rng.choice(by_channel["sitewide"]) if r < 0.4 else rng.choice(by_channel["affiliate"]) if r < 0.62 else rng.choice(by_channel["welcome_email"]) if r < 0.72 else None
        elif kind.startswith("welcome"):
            code, first = rng.choice(by_channel["welcome_email"]), kind == "welcome_ok"
            if rng.random() < (0.12 if first else 0.5):
                entry, ref = "referral", rng.choice(COUPON_SITES)
        elif kind == "cs_ok":
            code, first = rng.choice(by_channel["cs_recovery"]), False
            entry = rng.choice(["email", "direct"])
            ref = "mail.google.com" if entry == "email" else None
        elif kind == "cs_leak":
            code = rng.choice(by_channel["cs_recovery"])
            if rng.random() < 0.45:
                first = True
            else:
                first, entry, ref = False, "referral", rng.choice(COUPON_SITES)

        session_len = rng.uniform(240, 2700)
        if kind in ("aff_first", "aff_reclick"):
            entry, ref, clicks = "affiliate", aff_domain[aff], [session_len]
            if kind == "aff_reclick":
                clicks.append(rng.uniform(2, 14))
        elif kind == "aff_express":
            session_len = rng.uniform(6, 14)
            entry, ref, clicks = "affiliate", aff_domain[aff], [session_len]
        elif kind == "aff_mid":
            session_len = rng.uniform(1300, 3000)
            clicks = [rng.uniform(150, 1100)]
        elif kind == "hijack":
            clicks = [rng.uniform(1, 14)]

        disc = round(subtotal * (promos[code]["disc"] if code else 0) / 100, 2)
        rate = 0 if aff is None else promos[code]["comm"] if code and promos[code]["channel"] == "affiliate" else base_rate[aff]
        comm = round((subtotal - disc) * rate / 100, 2)
        customer = _pseudo_id("cus", salt, f"c{idx}" if first else f"r{rng.randint(0, 9500)}", 10)
        order_rows.append((oid, sid, done, customer, code, aff, subtotal, disc, comm, first, ref))

        if kind == "hijack":
            hij_n += 1
            hij_usd += disc + comm
        else:
            legit_comm += comm
        channel = promos[code]["channel"] if code else None
        if (channel == "welcome_email" and not first) or (channel == "cs_recovery" and (first or ref in COUPON_SITES)):
            leak_disc += disc

        # Clickstream is retained for every affiliate-attributed session and a sample of the others.
        if aff is None and rng.random() > 0.29:
            continue
        start = done - dt.timedelta(seconds=round(session_len))
        event_raw.append((sid, start, "session_start", entry, aff if entry == "affiliate" else None))
        if kind == "aff_express":
            event_raw.append((sid, start + dt.timedelta(seconds=1), "affiliate_click", "affiliate", aff))
            event_raw.append((sid, start + dt.timedelta(seconds=2), "add_to_cart", None, None))
        else:
            cart_before = rng.uniform(0.35, 0.85) * session_len
            if kind == "aff_mid":
                cart_before = rng.uniform(clicks[0] + 60, session_len - 60)
            event_raw.append((sid, done - dt.timedelta(seconds=round(max(cart_before, 60))), "add_to_cart", None, None))
            for before in clicks:
                event_raw.append((sid, done - dt.timedelta(seconds=max(1, round(before))), "affiliate_click", "affiliate", aff))
            event_raw.append((sid, done - dt.timedelta(seconds=rng.randint(20, 55)), "checkout_start", None, None))
        event_raw.append((sid, done, "order_completed", None, None))

    rng.shuffle(event_raw)
    event_rows = [(_pseudo_id("evt", salt, f"{i}_{r[0]}", 14), *r) for i, r in enumerate(event_raw)]
    email_rows, pos_ids = _build_text_rows(
        rng, id_prefix="pem", salt=salt, pos=pos, hn=hn, real=real, incident_start=AFF_INCIDENT, with_subject=True,
        attrs=[["partners@", "compliance@", "affiliates@", "support@"], ["normal", "high", "low"]],
    )

    _load_schema(
        conn,
        "affops",
        """
        CREATE TABLE affops.promo_codes (
            promo_code TEXT PRIMARY KEY,
            intended_channel TEXT NOT NULL,
            discount_pct NUMERIC(5,2) NOT NULL,
            commission_pct NUMERIC(5,2) NOT NULL,
            created_at TIMESTAMPTZ NOT NULL
        );
        CREATE TABLE affops.checkout_orders (
            order_id TEXT PRIMARY KEY,
            session_id TEXT NOT NULL,
            ordered_at TIMESTAMPTZ NOT NULL,
            customer_id TEXT NOT NULL,
            promo_code TEXT REFERENCES affops.promo_codes(promo_code),
            affiliate_id TEXT,
            subtotal_usd NUMERIC(10,2) NOT NULL,
            discount_usd NUMERIC(10,2) NOT NULL,
            commission_paid_usd NUMERIC(10,2) NOT NULL,
            is_first_order BOOLEAN NOT NULL,
            referrer_domain TEXT
        );
        CREATE TABLE affops.checkout_clickstream (
            event_id TEXT PRIMARY KEY,
            session_id TEXT NOT NULL,
            event_at TIMESTAMPTZ NOT NULL,
            event_type TEXT NOT NULL,
            traffic_source TEXT,
            affiliate_id TEXT
        );
        CREATE TABLE affops.partner_emails (
            email_id TEXT PRIMARY KEY,
            received_at TIMESTAMPTZ NOT NULL,
            mailbox TEXT NOT NULL,
            importance TEXT NOT NULL,
            subject TEXT NOT NULL,
            body TEXT NOT NULL
        );
        """,
        [
            ("promo_codes", ["promo_code", "intended_channel", "discount_pct", "commission_pct", "created_at"], promo_rows),
            ("checkout_orders", ["order_id", "session_id", "ordered_at", "customer_id", "promo_code", "affiliate_id", "subtotal_usd", "discount_usd", "commission_paid_usd", "is_first_order", "referrer_domain"], order_rows),
            ("checkout_clickstream", ["event_id", "session_id", "event_at", "event_type", "traffic_source", "affiliate_id"], event_rows),
            ("partner_emails", ["email_id", "received_at", "mailbox", "importance", "subject", "body"], email_rows),
        ],
        """
        CREATE INDEX idx_affops_ord_sess ON affops.checkout_orders (session_id);
        CREATE INDEX idx_affops_evt_sess ON affops.checkout_clickstream (session_id, event_at);
        """,
    )

    oracle = {
        "version": "t2d_affops_oracle_v1",
        "hijacking_affiliate_ids": sorted(hijackers),
        "hijacked_order_count": hij_n,
        "hijacked_payout_usd": round(hij_usd, 2),
        "leaked_private_code_discount_usd": round(leak_disc, 2),
        "legitimate_affiliate_commission_usd": round(legit_comm, 2),
        "violation_email_ids": pos_ids,
        "total_emails": len(email_rows),
    }
    _write_private_json(AFFOPS_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 5: Bundling denials in raw 835 data — schema `rcm`
# ---------------------------------------------------------------------------

RCM_SURGE = dt.date(2026, 8, 1)

_RCM_FACTS = (
    "- An outpatient group bills office visits (99213, 99214, 99203) together with minor procedures (joint injection 20610, "
    "lesion destruction 17110, biopsy 11102, ear wax removal 69210) and therapy codes (97140 with 97530).\n"
    "- From August 2026 Aetna and Cigna deny many of these pairs as bundled when billed with modifier 25 or 59.\n"
    "- Modifier 25 needs a significant, separately identifiable visit. XS means a separate anatomical site, XE a separate encounter.\n"
    "- Staff review each denied claim's chart and write a note."
)


def _rcm_corpora() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    artifact = "claim review notes written by medical coders, billers and clinicians"
    pos = _domain_corpus(
        "w3_t2d_rcm_pos_v1",
        target_count=N_POS,
        batch_size=14,
        artifact=artifact,
        facts=_RCM_FACTS,
        with_subject=False,
        scenarios=[
            "The chart documents a separate problem evaluated and managed at the visit (own history, exam and plan) beyond "
            "the procedure; the claim was denied as bundled and has not been corrected yet.",
            "The chart documents the two procedures at clearly different anatomical sites, named in the note, and the "
            "bundling denial is still open.",
            "The chart documents two separate encounters on the same day with different times and reasons; the second "
            "service was denied as bundled and is still unpaid.",
            "The clinician confirms from the signed visit note that a new, unrelated complaint was worked up and treated on "
            "the day of the procedure; the visit was denied as included and awaits a corrected claim.",
            "Therapy or lesion codes were denied as bundled, but signed records show separate body regions or separate "
            "timed blocks for each service; nothing has been resubmitted.",
        ],
    )
    hn = _domain_corpus(
        "w3_t2d_rcm_hn_v1",
        target_count=N_HN,
        batch_size=25,
        artifact=artifact,
        facts=_RCM_FACTS,
        with_subject=False,
        scenarios=[
            "The visit only covered the decision to do the procedure; no separate problem is documented, so the bundling "
            "denial is correct.",
            "Both procedures were on the same site in the same session, so the bundling denial stands and will be written off.",
            "The provider says the services were distinct, but the signed chart does not document it, so the reviewer "
            "cannot support a modifier.",
            "The documentation did support a separate service; the corrected claim was already sent and has been paid. Closed.",
            "The balance is a contractual write-off to the fee schedule, not a denial.",
            "The balance is the patient's deductible or coinsurance and goes to a patient statement.",
            "The claim was denied for late filing and no proof of timely submission exists, so it cannot be recovered.",
            "The denial was for missing prior authorisation; bundling is not involved.",
            "The claim was rejected for missing or invalid information such as a member ID or NPI, and will be resent unchanged.",
            "The denial was for medical necessity or a coverage policy; the reviewer notes that a modifier would not help.",
            "A coding education note or question on when modifier 25, 59, XS or XE applies, with no specific claim.",
            "The claim was billed with one service only, so there is no code pair to unbundle.",
            "The procedure fell within the global period of an earlier surgery and the visit was routine follow-up for it.",
            "The claim was billed twice by mistake; the original was paid and the duplicate is being voided.",
        ],
    )
    return pos, hn


def seed_rcm_denials(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed `rcm.*`: adjustment amounts share one column, so group and reason codes must be interpreted."""
    rng = random.Random(cfg.seed + 2505)
    pos, hn = _rcm_corpora()
    real = _real_slice(rng)
    salt = f"rcm_{cfg.seed}"

    payers = ["Aetna", "Cigna", "UnitedHealthcare", "BCBS", "Humana", "Medicare"]
    surge_payers = {"Aetna", "Cigna"}
    visit_codes, procs = ["99213", "99214", "99203"], ["20610", "17110", "11102", "69210"]
    fees = {"99213": 165, "99214": 235, "99203": 210, "20610": 190, "17110": 205, "11102": 240, "69210": 120, "97140": 85, "97530": 95, "93000": 70, "80053": 45}

    claims: list[dict[str, Any]] = []
    for i in range(31_500):
        dos = _rand_day(rng, dt.date(2026, 6, 5), dt.date(2026, 9, 16))
        payer = rng.choices(payers, [22, 19, 20, 18, 9, 12])[0]
        r = rng.random()
        if r < 0.30:
            a, b, mod = rng.choice(visit_codes), rng.choice(procs), rng.choices(["25", "XU"], [92, 8])[0]
        elif r < 0.50:
            a, b = rng.choice([("97530", "97140"), ("17110", "11102")])
            mod = rng.choices(["59", "XS", "XE"], [62, 24, 14])[0]
        else:
            a, b, mod = rng.choice([*visit_codes, "93000", "80053"]), None, None
        billed = round((fees[a] + (fees[b] if b else 0)) * rng.uniform(0.92, 1.18), 2)
        claims.append({"dos": dos, "payer": payer, "a": a, "b": b, "mod": mod, "billed": billed})
    rng.shuffle(claims)

    claim_rows: list[tuple[Any, ...]] = []
    remits: list[dict[str, Any]] = []

    def paid_line(c: dict[str, Any], cid: str, at: dt.datetime) -> dict[str, Any]:
        group, carc = rng.choices([("CO", "45"), ("PR", "1"), ("PR", "2"), ("OA", "23")], [70, 14, 12, 4])[0]
        adj = round(c["billed"] * (rng.uniform(0.18, 0.48) if carc != "1" else rng.uniform(0.35, 1.0)), 2)
        return {"cid": cid, "at": at, "group": group, "carc": carc, "rarc": "N19" if carc == "45" and rng.random() < 0.02 else None, "paid": round(c["billed"] - adj, 2), "adj": adj}

    def denial_line(c: dict[str, Any], cid: str, at: dt.datetime, reason: str) -> dict[str, Any]:
        carc, rarc = {
            "bundle": lambda: (rng.choice(["97", "97", "236"]), rng.choice(["N19", "M15"])),
            "info": lambda: ("16", "MA130"),
            "auth": lambda: ("197", None),
            "late": lambda: ("29", None),
            "coverage": lambda: ("50", "N386"),
        }[reason]()
        return {"cid": cid, "at": at, "group": "CO", "carc": carc, "rarc": rarc, "paid": 0.0, "adj": c["billed"]}

    for idx, c in enumerate(claims):
        cid = _pseudo_id("clm", salt, f"{idx}_{c['dos']}", 12)
        c["id"] = cid
        claim_rows.append((cid, c["payer"], c["dos"], c["a"], c["b"], c["mod"], c["billed"]))
        at = _rand_dt(rng, c["dos"] + dt.timedelta(days=rng.randint(7, 14)))
        paired = c["b"] is not None
        bundle_p = 0.022 if paired else 0.0
        if at.date() >= RCM_SURGE and c["payer"] in surge_payers and c["mod"] in ("25", "59"):
            bundle_p = 0.64
        r = rng.random()
        if r < bundle_p:
            remits.append(denial_line(c, cid, at, "bundle"))
            if rng.random() < 0.36:
                again = _rand_dt(rng, at.date() + dt.timedelta(days=rng.randint(12, 34)))
                if again.date() <= Q3_END:
                    outcome = rng.choices(["paid", "late", "bundle"], [52, 16, 32])[0]
                    remits.append(paid_line(c, cid, again) if outcome == "paid" else denial_line(c, cid, again, outcome))
        elif r < bundle_p + 0.075:
            remits.append(denial_line(c, cid, at, rng.choices(["info", "auth", "late", "coverage"], [34, 26, 22, 18])[0]))
        else:
            remits.append(paid_line(c, cid, at))

    latest: dict[str, dict[str, Any]] = {}
    for m in remits:
        if m["cid"] not in latest or m["at"] > latest[m["cid"]]["at"]:
            latest[m["cid"]] = m
    payer_of = {c["id"]: c["payer"] for c in claims}
    open_denied = [m for m in latest.values() if m["group"] == "CO" and m["carc"] != "45"]
    timely = sum(m["adj"] for m in open_denied if m["carc"] == "29")
    recoverable = sum(
        m["adj"] for m in open_denied
        if m["carc"] in ("97", "236") and payer_of[m["cid"]] in surge_payers and m["at"].date() >= RCM_SURGE
    )

    rng.shuffle(remits)
    remit_rows = [
        (_pseudo_id("era", salt, f"{i}_{m['cid']}", 13), m["cid"], m["at"], m["group"], m["carc"], m["rarc"], m["paid"], m["adj"])
        for i, m in enumerate(remits)
    ]
    note_rows, pos_ids = _build_text_rows(
        rng, id_prefix="can", salt=salt, pos=pos, hn=hn, real=real, incident_start=RCM_SURGE, with_subject=False,
        attrs=[["coding", "billing", "clinic", "appeals"], ["draft", "final", "addendum"], ["rv-02", "rv-05", "rv-08", "rv-11", "rv-17"]],
    )

    _load_schema(
        conn,
        "rcm",
        """
        CREATE TABLE rcm.claims (
            claim_id TEXT PRIMARY KEY,
            payer TEXT NOT NULL,
            dos DATE NOT NULL,
            cpt_primary TEXT NOT NULL,
            cpt_secondary TEXT,
            modifier_billed TEXT,
            billed_usd NUMERIC(10,2) NOT NULL
        );
        CREATE TABLE rcm.x12_835_remittances (
            remit_id TEXT PRIMARY KEY,
            claim_id TEXT NOT NULL REFERENCES rcm.claims(claim_id),
            posted_at TIMESTAMPTZ NOT NULL,
            adj_group_code TEXT NOT NULL,
            carc_code TEXT NOT NULL,
            rarc_code TEXT,
            paid_usd NUMERIC(10,2) NOT NULL,
            denied_usd NUMERIC(10,2) NOT NULL
        );
        CREATE TABLE rcm.clinical_appeal_notes (
            note_id TEXT PRIMARY KEY,
            written_at TIMESTAMPTZ NOT NULL,
            department TEXT NOT NULL,
            note_status TEXT NOT NULL,
            reviewer TEXT NOT NULL,
            body TEXT NOT NULL
        );
        """,
        [
            ("claims", ["claim_id", "payer", "dos", "cpt_primary", "cpt_secondary", "modifier_billed", "billed_usd"], claim_rows),
            ("x12_835_remittances", ["remit_id", "claim_id", "posted_at", "adj_group_code", "carc_code", "rarc_code", "paid_usd", "denied_usd"], remit_rows),
            ("clinical_appeal_notes", ["note_id", "written_at", "department", "note_status", "reviewer", "body"], note_rows),
        ],
        """
        CREATE INDEX idx_rcm_era_claim ON rcm.x12_835_remittances (claim_id, posted_at);
        CREATE INDEX idx_rcm_claims_payer ON rcm.claims (payer, dos);
        """,
    )

    oracle = {
        "version": "t2d_rcm_oracle_v1",
        "surge_payers": sorted(surge_payers),
        "surge_start_date": str(RCM_SURGE),
        "failing_modifiers": ["25", "59"],
        "open_denied_usd": round(sum(m["adj"] for m in open_denied), 2),
        "timely_filing_denied_usd": round(timely, 2),
        "recoverable_bundling_usd": round(recoverable, 2),
        "rebill_candidate_note_ids": pos_ids,
        "total_notes": len(note_rows),
    }
    _write_private_json(RCM_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Task 6: Mailbox takeover despite MFA — schema `secops`
# ---------------------------------------------------------------------------

SEC_START = dt.date(2026, 8, 24)
ATTACKER_ASNS = ["AS14061", "AS20473", "AS399629"]
RESIDENTIAL_ASNS = ["AS7922", "AS701", "AS20115", "AS22773", "AS21928", "AS7018"]
CORP_VPN_ASN = "AS22616"
CONSUMER_VPN_ASN = "AS9009"
CLOUD_APP_ASN = "AS16509"
EXFIL_DOMAINS = ["northgate-billing.co", "docs-remit.net"]

_SECOPS_FACTS = (
    "- A mid-size company uses Microsoft 365 with number-matching MFA and a corporate VPN.\n"
    "- In late August and September 2026 some mailboxes were taken over even though MFA was on.\n"
    "- Employees and vendors write to the security desk about sign-in prompts, odd emails, payments and access problems."
)


def _secops_corpora() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    artifact = "tickets sent to a company's security and IT desk"
    pos = _domain_corpus(
        "w3_t2d_secops_pos_v1",
        target_count=N_POS,
        batch_size=14,
        artifact=artifact,
        facts=_SECOPS_FACTS,
        with_subject=True,
        scenarios=[
            "An employee opened a link to a shared document or voicemail, signed in on the page it showed, approved the MFA "
            "prompt, and only then realised the page was not genuine.",
            "An employee approved or received a sign-in prompt they had not started, and has since seen activity in their "
            "account that they did not do.",
            "A vendor or customer received changed bank details from an employee's real mailbox, and the employee says they "
            "never wrote that message.",
            "An employee found an inbox rule or a sign-in method on their account that they did not create.",
            "A colleague noticed replies missing from an employee's mailbox and messages sent in that person's name that "
            "they did not send, after that person had signed in through an emailed link.",
        ],
    )
    hn = _domain_corpus(
        "w3_t2d_secops_hn_v1",
        target_count=N_HN,
        batch_size=25,
        artifact=artifact,
        facts=_SECOPS_FACTS,
        with_subject=True,
        scenarios=[
            "An impossible-travel or risky sign-in alert that was the employee on the corporate VPN or on a business trip, "
            "confirmed by the employee.",
            "A suspicious email that the employee reported without clicking anything or entering a password.",
            "A phishing email that the mail filter blocked or quarantined; nobody interacted with it.",
            "An employee got a new phone and needs MFA set up again; ordinary device change.",
            "A routine password reset or account lockout after holidays or mistyped passwords.",
            "An MFA prompt that the employee did start themselves, for example from a second device, as they confirm.",
            "A planned phishing simulation; the clicked link belonged to the internal training campaign.",
            "An inbox rule that the employee created and forgot about, as they confirm.",
            "A vendor's bank detail change that finance verified by phone and that is genuine.",
            "A question about security policy, travel access or which authenticator app to use.",
            "A shared mailbox or permission change requested and approved by a manager.",
            "A spoofed message using the company name from an outside domain; the employee's own account was checked and clean.",
            "A VPN or Conditional Access block on an unmanaged laptop, fixed by enrolling the device.",
            "Missing emails that turned out to be a full mailbox, sync fault or archive policy.",
        ],
    )
    return pos, hn


def seed_secops_takeover(conn: psycopg.Connection[Any], cfg: WorldConfig) -> dict[str, Any]:
    """Seed `secops.*`: each single indicator of the takeover also occurs in a benign population."""
    rng = random.Random(cfg.seed + 2606)
    pos, hn = _secops_corpora()
    real = _real_slice(rng)
    salt = f"secops_{cfg.seed}"

    users = [_pseudo_id("usr", salt, f"u{i}", 9) for i in range(900)]
    rng.shuffle(users)
    victims, blocked = users[:24], users[24:38]
    corp_vpn, consumer_vpn = users[38:128], users[128:158]
    cloud_app, byod = users[158:172], users[172:262]

    used_ips: set[str] = set()

    def new_ip(first: list[int]) -> str:
        while True:
            ip = f"{rng.choice(first)}.{rng.randint(1, 254)}.{rng.randint(1, 254)}.{rng.randint(2, 253)}"
            if ip not in used_ips:
                used_ips.add(ip)
                return ip

    home_ip = {u: new_ip([24, 67, 71, 73, 98, 108]) for u in users}
    home_asn = {u: rng.choice(RESIDENTIAL_ASNS) for u in users}
    device = {u: None if u in set(byod) else _hex(f"{salt}:dev:{u}", 24) for u in users}
    method = {u: rng.choices(["number_match", "fido2"], [74, 26])[0] for u in users}
    vpn_ips = [new_ip([136, 165]) for _ in range(12)]
    app_ips = [new_ip([52, 54]) for _ in range(3)]

    signins: list[tuple[Any, ...]] = []
    mailbox: list[tuple[Any, ...]] = []

    def corr() -> str:
        h = _hex(f"{salt}:corr:{len(signins)}:{rng.random()}", 32)
        return f"{h[:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:]}"

    def sign(at: dt.datetime, user: str, cid: str, result: str, mfa: str, dev: str | None, ip: str, asn: str, geo: str, risk: str) -> None:
        signins.append((at, user, cid, rng.choice(["Exchange Online", "Office 365", "SharePoint Online", "Microsoft Teams"]), result, "multiFactorAuthentication", mfa, dev, ip, asn, geo, risk))

    def mail(at: dt.datetime, user: str, op: str, params: dict[str, Any], ip: str) -> None:
        mailbox.append((at, user, op, json.dumps(params), ip))

    compromise_first: list[dt.datetime] = []
    persistence = 0
    exfil_seen: set[str] = set()
    attacker_seen: set[str] = set()
    for i, u in enumerate(victims):
        asn = ATTACKER_ASNS[i % 3]
        relay_ip, replay_ip = new_ip([45, 104, 159, 167]), new_ip([45, 104, 159, 167])
        t0 = _rand_dt(rng, _rand_day(rng, SEC_START, dt.date(2026, 9, 19)))
        cid = corr()
        geo = rng.choice(["US", "US", "NL", "DE"])
        sign(t0, u, cid, "50074", "none", None, relay_ip, asn, geo, "none")
        t1 = t0 + dt.timedelta(seconds=rng.randint(18, 70))
        sign(t1, u, cid, "0", "number_match", None, relay_ip, asn, geo, rng.choice(["none", "low"]))
        t2 = t1 + dt.timedelta(minutes=rng.randint(2, 38), seconds=rng.randint(0, 59))
        sign(t2, u, cid, "0", "previously_satisfied", None, replay_ip, asn, geo, rng.choice(["none", "low", "medium"]))
        compromise_first.append(t1)
        attacker_seen.add(asn)
        for _ in range(rng.randint(1, 4)):
            later = t2 + dt.timedelta(hours=rng.randint(1, 60), seconds=rng.randint(0, 3599))
            sign(later, u, corr(), "0", "previously_satisfied", None, replay_ip, asn, geo, rng.choice(["none", "low"]))
        for _ in range(rng.randint(2, 7)):
            mail(t2 + dt.timedelta(minutes=rng.randint(3, 900)), u, "MailItemsAccessed", {"MailAccessType": "Bind", "ItemCount": rng.randint(3, 60)}, replay_ip)
        if i % 5 == 4:
            continue  # the session was replayed, but nothing was changed in the mailbox
        for k in range(rng.choice([1, 1, 2])):
            params: dict[str, Any] = {"Name": rng.choice([".", "..", "sync", "rss"]), "SubjectOrBodyContainsWords": rng.sample(["invoice", "payment", "remittance", "wire", "ACH"], 2)}
            if (i + k) % 3 == 0:
                dom = EXFIL_DOMAINS[(i + k) // 3 % 2]
                params.update({"ForwardTo": f"ap.{_hex(u, 4)}@{dom}", "MarkAsRead": True})
                exfil_seen.add(dom)
            elif (i + k) % 3 == 1:
                params.update({"MarkAsRead": True, "DeleteMessage": True})
            else:
                params.update({"MarkAsRead": True, "MoveToFolder": "RSS Subscriptions"})
            mail(t2 + dt.timedelta(minutes=rng.randint(4, 180)), u, "New-InboxRule", params, replay_ip)
            persistence += 1
        if rng.random() < 0.6:
            mail(t2 + dt.timedelta(minutes=rng.randint(4, 240)), u, "Add-StrongAuthenticationMethod", {"MethodType": rng.choice(["PhoneAppNotification", "PhoneAppOTP"])}, replay_ip)
            persistence += 1

    for i, u in enumerate(blocked):
        asn, ip = ATTACKER_ASNS[i % 3], new_ip([45, 104, 159, 167])
        ip2 = new_ip([45, 104, 159, 167])
        t0, cid = _rand_dt(rng, _rand_day(rng, SEC_START, dt.date(2026, 9, 24))), corr()
        sign(t0, u, cid, "50074", "none", None, ip, asn, "US", "medium")
        for _ in range(rng.randint(1, 3)):
            t0 += dt.timedelta(minutes=rng.randint(1, 25))
            sign(t0, u, cid, "53003", "previously_satisfied" if rng.random() < 0.6 else "none", None, ip2, asn, "US", rng.choice(["medium", "high"]))

    for u in corp_vpn:
        for _ in range(rng.randint(5, 12)):
            t0, cid = _rand_dt(rng, _rand_day(rng, Q3_START, Q3_END)), corr()
            sign(t0, u, cid, "0", "fido2", device[u], home_ip[u], home_asn[u], "US", "none")
            sign(t0 + dt.timedelta(minutes=rng.randint(1, 30)), u, cid, "0", "previously_satisfied", device[u], rng.choice(vpn_ips), CORP_VPN_ASN, rng.choice(["GB", "SG", "DE", "JP"]), rng.choice(["medium", "high"]))
    for u in consumer_vpn:
        for _ in range(rng.randint(4, 9)):
            t0 = _rand_dt(rng, _rand_day(rng, Q3_START, Q3_END))
            sign(t0, u, corr(), "0", rng.choice(["fido2", "previously_satisfied"]), device[u], new_ip([185, 193]), CONSUMER_VPN_ASN, rng.choice(["NL", "SE", "RO"]), rng.choice(["medium", "high"]))
    for u in cloud_app:
        for _ in range(rng.randint(20, 40)):
            t0 = _rand_dt(rng, _rand_day(rng, Q3_START, Q3_END))
            sign(t0, u, corr(), "0", "previously_satisfied", None, rng.choice(app_ips), CLOUD_APP_ASN, "US", "low")
    for u in byod:
        for _ in range(rng.randint(4, 9)):
            t0, cid = _rand_dt(rng, _rand_day(rng, Q3_START, Q3_END)), corr()
            sign(t0, u, cid, "0", method[u], None, home_ip[u], home_asn[u], "US", "none")
            sign(t0 + dt.timedelta(minutes=rng.randint(1, 45)), u, cid, "0", "previously_satisfied", None, new_ip([172, 174]), "AS21928", "US", "low")

    while len(signins) < 48_000:
        u = rng.choice(users)
        t0, cid = _rand_dt(rng, _rand_day(rng, Q3_START, Q3_END)), corr()
        roll = rng.random()
        if roll < 0.05:
            sign(t0, u, cid, "50126", "none", device[u], home_ip[u], home_asn[u], "US", "none")
        elif roll < 0.10:
            sign(t0, u, cid, "50074", "none", device[u], home_ip[u], home_asn[u], "US", "none")
            sign(t0 + dt.timedelta(seconds=rng.randint(8, 60)), u, cid, "0", method[u], device[u], home_ip[u], home_asn[u], "US", "none")
        elif roll < 0.12:
            sign(t0, u, cid, "50126", "none", None, new_ip([45, 104, 159, 185]), rng.choice([*ATTACKER_ASNS, CONSUMER_VPN_ASN]), rng.choice(["RU", "VN", "BR"]), "medium")
        else:
            sign(t0, u, cid, "0", rng.choice(["previously_satisfied", "previously_satisfied", method[u]]), device[u], home_ip[u], home_asn[u], "US", "none")

    benign_rules = [
        {"Name": "Newsletters", "From": ["news@industryweekly.com"], "MarkAsRead": True, "MoveToFolder": "Reading"},
        {"Name": "Build alerts", "SubjectContainsWords": ["build failed"], "MoveToFolder": "CI"},
        {"Name": "Old promos", "From": ["offers@travelclub.com"], "DeleteMessage": True},
        {"Name": "Invoices to AP", "SubjectContainsWords": ["invoice"], "ForwardTo": "accounts.payable@contoso-mfg.com"},
        {"Name": "Assistant copy", "ForwardTo": "exec.assistant@contoso-mfg.com", "MarkAsRead": True},
        {"Name": "Personal copy", "SubjectContainsWords": ["payslip"], "ForwardTo": "me.personal@gmail.com"},
        {"Name": "Vendor remittance", "SubjectContainsWords": ["remittance", "payment"], "MoveToFolder": "Finance", "MarkAsRead": True},
    ]
    for u in victims:
        if rng.random() < 0.5:
            mail(_rand_dt(rng, _rand_day(rng, Q3_START, Q3_END)), u, "New-InboxRule", rng.choice(benign_rules), home_ip[u])
    for _ in range(1_150):
        u = rng.choice(users)
        mail(_rand_dt(rng, _rand_day(rng, Q3_START, Q3_END)), u, "New-InboxRule", rng.choice(benign_rules), home_ip[u])
    for _ in range(420):
        u = rng.choice(users)
        mail(_rand_dt(rng, _rand_day(rng, Q3_START, Q3_END)), u, "Add-StrongAuthenticationMethod", {"MethodType": rng.choice(["PhoneAppNotification", "PhoneAppOTP", "Fido2"])}, home_ip[u])
    while len(mailbox) < 22_000:
        u = rng.choice(users)
        op, params = rng.choice(
            [
                ("MailItemsAccessed", {"MailAccessType": "Bind", "ItemCount": rng.randint(1, 40)}),
                ("Send", {"RecipientCount": rng.randint(1, 12)}),
                ("MoveToDeletedItems", {"ItemCount": rng.randint(1, 9)}),
                ("UpdateCalendarDelegation", {"AccessRights": "Reviewer"}),
            ]
        )
        mail(_rand_dt(rng, _rand_day(rng, Q3_START, Q3_END)), u, op, params, home_ip[u])

    cap = dt.datetime(2026, 9, 30, 23, 59, 59, tzinfo=dt.timezone.utc)
    signins = [(min(r[0], cap), *r[1:]) for r in signins]
    mailbox = [(min(r[0], cap), *r[1:]) for r in mailbox]
    rng.shuffle(signins)
    rng.shuffle(mailbox)
    sign_rows = [(_pseudo_id("sgn", salt, f"{i}_{r[0]}_{r[1]}", 13), *r) for i, r in enumerate(signins)]
    mail_rows = [(_pseudo_id("exa", salt, f"{i}_{r[0]}_{r[1]}", 13), *r) for i, r in enumerate(mailbox)]
    tkt_rows, pos_ids = _build_text_rows(
        rng, id_prefix="soc", salt=salt, pos=pos, hn=hn, real=real, incident_start=SEC_START, with_subject=True,
        attrs=[["email", "portal", "phone", "chat"], ["security", "it-helpdesk", "identity"], ["high", "medium", "low"]],
    )

    _load_schema(
        conn,
        "secops",
        """
        CREATE TABLE secops.entra_signin_logs (
            signin_id TEXT PRIMARY KEY,
            created_at TIMESTAMPTZ NOT NULL,
            user_id TEXT NOT NULL,
            correlation_id TEXT NOT NULL,
            app_display_name TEXT NOT NULL,
            result_type TEXT NOT NULL,
            auth_requirement TEXT NOT NULL,
            mfa_detail TEXT NOT NULL,
            device_id TEXT,
            ip_address INET NOT NULL,
            client_asn TEXT NOT NULL,
            geo_country TEXT NOT NULL,
            risk_level TEXT NOT NULL
        );
        CREATE TABLE secops.exchange_audit_logs (
            event_id TEXT PRIMARY KEY,
            created_at TIMESTAMPTZ NOT NULL,
            user_id TEXT NOT NULL,
            operation TEXT NOT NULL,
            parameters JSONB NOT NULL,
            client_ip INET NOT NULL
        );
        CREATE TABLE secops.soc_tickets (
            ticket_id TEXT PRIMARY KEY,
            created_at TIMESTAMPTZ NOT NULL,
            channel TEXT NOT NULL,
            queue TEXT NOT NULL,
            priority TEXT NOT NULL,
            subject TEXT NOT NULL,
            body TEXT NOT NULL
        );
        """,
        [
            ("entra_signin_logs", ["signin_id", "created_at", "user_id", "correlation_id", "app_display_name", "result_type", "auth_requirement", "mfa_detail", "device_id", "ip_address", "client_asn", "geo_country", "risk_level"], sign_rows),
            ("exchange_audit_logs", ["event_id", "created_at", "user_id", "operation", "parameters", "client_ip"], mail_rows),
            ("soc_tickets", ["ticket_id", "created_at", "channel", "queue", "priority", "subject", "body"], tkt_rows),
        ],
        """
        CREATE INDEX idx_secops_sign_corr ON secops.entra_signin_logs (correlation_id);
        CREATE INDEX idx_secops_sign_user ON secops.entra_signin_logs (user_id, created_at);
        CREATE INDEX idx_secops_exa_user ON secops.exchange_audit_logs (user_id, operation);
        """,
    )

    oracle = {
        "version": "t2d_secops_oracle_v1",
        "compromised_user_ids": sorted(victims),
        "attacker_asns": sorted(attacker_seen),
        "first_takeover_date": str(min(compromise_first).date()),
        "persistence_action_count": persistence,
        "exfil_forward_domains": sorted(exfil_seen),
        "compromise_report_ticket_ids": pos_ids,
        "total_tickets": len(tkt_rows),
    }
    _write_private_json(SECOPS_ORACLE_PATH, oracle)
    return oracle


# ---------------------------------------------------------------------------
# Master seeder
# ---------------------------------------------------------------------------

TRACK2D_SEEDERS = {
    "finops": seed_finops_nat_spike,
    "invops": seed_invops_stockouts,
    "retfraud": seed_retfraud_switcheroo,
    "affops": seed_affops_leakage,
    "rcm": seed_rcm_denials,
    "secops": seed_secops_takeover,
}


def seed_all_track2d(conn: psycopg.Connection[Any], cfg: WorldConfig | None = None) -> dict[str, Any]:
    """Seed all 6 Track 2D schemas (with read grants for `analyst_ro`) on an open admin connection."""
    cfg = cfg or WorldConfig.from_seed(42)
    return {schema: seeder(conn, cfg) for schema, seeder in TRACK2D_SEEDERS.items()}


if __name__ == "__main__":
    with psycopg.connect("dbname=asbench_saas user=ubuntu", autocommit=True) as _conn:
        for _schema, _oracle in seed_all_track2d(_conn).items():
            _summary = {k: (len(v) if isinstance(v, list) and len(v) > 6 else v) for k, v in _oracle.items()}
            print(f"SEEDED {_schema:9s} -> {_summary}", flush=True)
