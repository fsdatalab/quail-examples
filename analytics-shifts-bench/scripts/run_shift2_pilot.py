#!/usr/bin/env python3
"""Run the Shift 2 Pilot empirical verification suite:
1. Measure naive SQL/regex baselines.
2. Execute and meter all 4 REAL reference oracles (through MeteredSqlProxy + MeteredSubagentProxy).
3. Run live agent rollouts across 3 models (weak -> medium -> strong):
   `gemini-3.1-flash-lite`, `gemini-4-hydrogen`, `gemini-4-neon`.
4. Save full trajectories (JSONL) and print monotonic accuracy + SQL/semantic latency + oracle headroom table.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from analytics_bench.engines.postgres import DEFAULT_COW_BASE_DIR, PostgresEngine
from analytics_bench.tasks.runner import run_benchmark_suite
from analytics_bench.tasks.shift2_pilot import compile_shift2_pilot_tasks, run_pilot_oracle
from analytics_bench.world.config import WorldConfig


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--models",
        nargs="+",
        default=["gemini-3.1-flash-lite", "gemini-4-hydrogen", "gemini-4-neon"],
    )
    ap.add_argument("--tasks", nargs="*", default=None, help="Optional subset of task_ids")
    ap.add_argument("--semantic-model", default="gemini-4-hydrogen")
    ap.add_argument("--max-turns", type=int, default=30)
    ap.add_argument("--workers", type=int, default=2)
    ap.add_argument("--out", type=Path, default=Path("results/shift2_pilot_rollouts.jsonl"))
    ap.add_argument("--oracle-out", type=Path, default=Path("results/shift2_pilot_oracles.json"))
    ap.add_argument("--skip-oracle", action="store_true")
    args = ap.parse_args()

    ro_dsn = "host=127.0.0.1 dbname=asbench_saas user=analyst_ro password=asbench_readonly_pw"
    cfg = WorldConfig.from_seed(42)
    eng = PostgresEngine(ro_dsn)
    tasks = compile_shift2_pilot_tasks(cfg, eng)
    eng.close()

    if args.tasks:
        wanted = set(args.tasks)
        tasks = [t for t in tasks if t.task_id in wanted]

    oracle_rows: list[dict[str, Any]] = []
    if not args.skip_oracle:
        print("=== Running REAL Executable Reference Oracles ===", flush=True)
        for t in tasks:
            r = run_pilot_oracle(
                t,
                ro_dsn=ro_dsn,
                cow_base_dir=DEFAULT_COW_BASE_DIR,
                semantic_model=args.semantic_model,
            )
            oracle_rows.append(r)
            # Patch true measured oracle_sql_seconds into the TaskSpec for accurate overhead ratios
            t.oracle_sql_seconds = max(0.001, float(r["sql_metrics"]["sql_seconds"]))
            sm = r["sql_metrics"]
            sem = r["semantic_metrics"] or {}
            print(
                f"  ORACLE | {t.task_id:38s} | pass={str(r['passed']):5s} score={r['score']:.3f} | "
                f"sql={sm['sql_seconds']*1000:6.1f}ms (q={sm['num_queries']}) | "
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

    print(f"\n=== Running Live Agent Rollouts: {args.models} ===", flush=True)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    if args.out.exists():
        args.out.unlink()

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
        semantic_model=args.semantic_model,
    )

    # Print crisp summary table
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
