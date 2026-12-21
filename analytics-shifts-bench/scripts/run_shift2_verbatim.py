#!/usr/bin/env python3
"""Run the Shift 2 Verbatim Practitioner Benchmark verification suite (12 tasks):

- Wave-1 (6 tasks): PPC, RevOps, SaaS Growth, DBA Planner, E-Commerce, LMArena Traces
- Multi-Hop Parametric x Swarm (6 tasks): GA4 Attribution Blackout, Payment 3DS/VAMP,
  Ocean Freight & Tariffs, Bot-Traffic Audit (writable CoW), Live Postgres 16 TOAST &
  VACUUM Horizon (writable CoW), Multi-Currency Stripe Tax Close.

Supports 3-way engine comparison:
  1. Pure Postgres (`--engine postgres --no-subagent`) -> failure gate on semantic tasks
  2. Postgres + Subagent (`--engine postgres`) -> strong models succeed via parallel swarm
  3. QuailEngine (`--engine quail`) -> native semantic SQL engine when GPU/Quail available
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from analytics_bench.engines.postgres import DEFAULT_COW_BASE_DIR, PostgresEngine
from analytics_bench.tasks.runner import run_benchmark_suite
from analytics_bench.tasks.shift2_multihop import (
    compile_shift2_multihop_tasks,
    run_shift2_multihop_oracle,
)
from analytics_bench.tasks.shift2_verbatim import (
    compile_shift2_verbatim_tasks,
    run_shift2_verbatim_oracle,
)
from analytics_bench.world.config import WorldConfig


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--suite",
        choices=["all", "wave1", "multihop"],
        default="all",
        help="Which Shift 2 Verbatim tasks to run (all=12, wave1=6, multihop=6)",
    )
    ap.add_argument(
        "--models",
        nargs="+",
        default=["gemini-3.1-flash-lite", "gemini-4-hydrogen", "gemini-4-neon"],
    )
    ap.add_argument("--tasks", nargs="*", default=None, help="Optional subset of task_ids")
    ap.add_argument(
        "--subagent-model",
        default="gemini-3.1-flash-lite",
        help="Worker model for metered `subagent` CLI in postgres+subagent mode (unused with --engine quail)",
    )
    ap.add_argument("--engine", choices=["postgres", "quail"], default="postgres")
    ap.add_argument("--quail-endpoint", default=None, help="Remote Quail Server gRPC endpoint e.g. grpc://127.0.0.1:50051 (omit for local GPU)")
    ap.add_argument("--quail-model", default=None, help="Quail model spec (default: $QUAIL_MODEL or qwen4-35b-a3b-fp8)")
    ap.add_argument("--quail-device", default=None, help="Quail GPU device spec (default: $QUAIL_DEVICE or h100-sxm)")
    ap.add_argument("--quail-gpus", type=int, default=None, help="Number of Quail GPUs (default: $QUAIL_GPUS or 1)")
    ap.add_argument("--quail-catalog", default=None, help="Attached ADBC catalog name in Quail SQL (default: pg)")
    ap.add_argument("--quail-adbc-driver", default=None, help="ADBC PostgreSQL driver name or shared library path")
    ap.add_argument("--quail-adbc-profile", default=None, help="Optional ADBC profile URI e.g. profile://asbench.toml")
    ap.add_argument("--quail-dialect", choices=["snowflake", "bq"], default=None, help="Quail SQL dialect (default: snowflake)")
    ap.add_argument("--no-subagent", action="store_true", help="Disable subagent tool (pure-Postgres failure gate)")
    ap.add_argument("--max-turns", type=int, default=32)
    ap.add_argument("--workers", type=int, default=2)
    ap.add_argument("--out", type=Path, default=Path("results/shift2_verbatim_rollouts.jsonl"))
    ap.add_argument("--oracle-out", type=Path, default=Path("results/shift2_verbatim_oracles.json"))
    ap.add_argument("--skip-oracle", action="store_true")
    args = ap.parse_args()

    ro_dsn = "host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw"
    cfg = WorldConfig.from_seed(42)
    eng = PostgresEngine(ro_dsn)
    tasks = []
    if args.suite in ("all", "wave1"):
        tasks.extend(compile_shift2_verbatim_tasks(cfg, eng))
    if args.suite in ("all", "multihop"):
        tasks.extend(compile_shift2_multihop_tasks(cfg, eng))
    eng.close()

    if args.tasks:
        wanted = set(args.tasks)
        tasks = [t for t in tasks if t.task_id in wanted]

    oracle_rows: list[dict[str, Any]] = []
    if not args.skip_oracle:
        print(f"=== Running REAL Executable Reference Oracles ({len(tasks)} Verbatim Tasks) ===", flush=True)
        for t in tasks:
            if t.task_id.startswith("s2_mh_"):
                r = run_shift2_multihop_oracle(
                    t,
                    ro_dsn=ro_dsn,
                    cow_base_dir=DEFAULT_COW_BASE_DIR,
                    subagent_model=args.subagent_model,
                )
            else:
                r = run_shift2_verbatim_oracle(
                    t,
                    ro_dsn=ro_dsn,
                    cow_base_dir=DEFAULT_COW_BASE_DIR,
                    subagent_model=args.subagent_model,
                )
            oracle_rows.append(r)
            t.oracle_sql_seconds = max(0.001, float(r["sql_metrics"]["sql_seconds"]))
            sm = r["sql_metrics"]
            sem = r["semantic_metrics"] or {}
            print(
                f"  ORACLE | {t.task_id:42s} | pass={str(r['passed']):5s} score={r['score']:.3f} | "
                f"sql={sm['sql_seconds']*1000:7.1f}ms (q={sm['num_queries']}) | "
                f"sem={sem.get('semantic_seconds', 0.0):5.2f}s (c={sem.get('semantic_calls', 0)})",
                flush=True,
            )
        args.oracle_out.parent.mkdir(parents=True, exist_ok=True)
        args.oracle_out.write_text(json.dumps(oracle_rows, indent=2), encoding="utf-8")
    elif args.oracle_out.exists():
        oracle_rows = json.loads(args.oracle_out.read_text(encoding="utf-8"))
        by_id = {r["task_id"]: r for r in oracle_rows}
        for t in tasks:
            if t.task_id in by_id:
                t.oracle_sql_seconds = max(0.001, float(by_id[t.task_id]["sql_metrics"]["sql_seconds"]))

    if args.no_subagent:
        for t in tasks:
            t.enable_subagent = False

    mode_label = f"{args.engine}{'+no-subagent' if args.no_subagent else '+subagent'}"
    print(f"\n=== Running Live Agent Rollouts ({mode_label}): {args.models} ===", flush=True)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    if args.out.exists():
        args.out.unlink()

    quail_options = {
        k: v
        for k, v in {
            "endpoint": args.quail_endpoint,
            "model": args.quail_model,
            "device": args.quail_device,
            "gpus": args.quail_gpus,
            "catalog": args.quail_catalog,
            "adbc_driver": args.quail_adbc_driver,
            "adbc_profile_uri": args.quail_adbc_profile,
            "dialect": args.quail_dialect,
        }.items()
        if v is not None
    }

    records = run_benchmark_suite(
        tasks=tasks,
        models=args.models,
        context_modes=["none"],
        cfg=cfg,
        ro_dsn=ro_dsn,
        trials=1,
        max_turns=args.max_turns,
        workers=args.workers,
        output_jsonl=args.out,
        cow_base_dir=DEFAULT_COW_BASE_DIR,
        subagent_model=args.subagent_model,
        engine_name=args.engine,
        quail_options=quail_options or None,
    )

    print("\n=== SUMMARY TABLE ===", flush=True)
    print(
        f"{'Model':24s} | {'Pass':6s} | {'Avg Score':9s} | {'Sum SQL':10s} | {'Sum Sem':9s} | {'Avg Q':6s} | {'Avg T':5s}",
        flush=True,
    )
    print("-" * 86, flush=True)
    if oracle_rows:
        op = sum(1 for r in oracle_rows if r["passed"])
        oscore = sum(r["score"] for r in oracle_rows) / len(oracle_rows)
        osql = sum(r["sql_metrics"]["sql_seconds"] for r in oracle_rows)
        osem = sum((r["semantic_metrics"] or {}).get("semantic_seconds", 0.0) for r in oracle_rows)
        oq = sum(r["sql_metrics"]["num_queries"] for r in oracle_rows) / len(oracle_rows)
        print(
            f"{'verified_oracle':24s} | {op}/{len(oracle_rows):<4d} | {oscore:9.3f} | {osql*1000:8.1f}ms | {osem:8.2f}s | {oq:6.1f} | {'1.0':>5s}",
            flush=True,
        )
    for m in args.models:
        sub = [r for r in records if r["model"] == m]
        if not sub:
            continue
        mp = sum(1 for r in sub if r["passed"])
        mscore = sum(r["score"] for r in sub) / len(sub)
        msql = sum(r["sql_metrics"]["sql_seconds"] for r in sub)
        msem = sum((r["semantic_metrics"] or {}).get("semantic_seconds", 0.0) for r in sub)
        mq = sum(r["sql_metrics"]["num_queries"] for r in sub) / len(sub)
        mt = sum(r["turns"] for r in sub) / len(sub)
        print(
            f"{m:24s} | {mp}/{len(sub):<4d} | {mscore:9.3f} | {msql*1000:8.1f}ms | {msem:8.2f}s | {mq:6.1f} | {mt:5.1f}",
            flush=True,
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
