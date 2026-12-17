"""Command-line entrypoint (`asbench`) for Analytics Shifts Benchmark."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from analytics_bench.engines.postgres import PostgresEngine
from analytics_bench.tasks.runner import (
    format_summary_table,
    run_benchmark_suite,
    run_shift2a_curation_eval,
)
from analytics_bench.tasks.shift1 import compile_shift1_tasks
from analytics_bench.tasks.shift2 import (
    compile_shift2b_hard_tasks,
    compile_shift2c_trace_tasks,
    ingest_traces_to_postgres,
)
from analytics_bench.tasks.writes import build_write_oltp_tasks
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.generator import build_oltp_template_warehouse, build_postgres_warehouse


DEFAULT_ADMIN_DSN = "dbname=postgres user=ubuntu"
DEFAULT_RO_USER = "analyst_ro"
DEFAULT_RO_PW = "asbench_readonly_pw"
DEFAULT_RW_USER = "analyst_rw"
DEFAULT_RW_PW = "asbench_readwrite_pw"


def _ro_dsn(db_name: str, ro_user: str = DEFAULT_RO_USER, ro_pw: str = DEFAULT_RO_PW) -> str:
    return f"host=127.0.0.1 dbname={db_name} user={ro_user} password={ro_pw}"


def _rw_dsn(db_name: str, rw_user: str = DEFAULT_RW_USER, rw_pw: str = DEFAULT_RW_PW) -> str:
    return f"host=127.0.0.1 dbname={db_name} user={rw_user} password={rw_pw}"


def main() -> int:
    parser = argparse.ArgumentParser(prog="asbench", description="Analytics Shifts Benchmark CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    # setup-db
    p_setup = sub.add_parser("setup-db", help="Build the seeded PostgreSQL warehouse")
    p_setup.add_argument("--seed", type=int, default=42)
    p_setup.add_argument("--fast-scale", action="store_true")
    p_setup.add_argument("--admin-dsn", default=DEFAULT_ADMIN_DSN)

    # list-tasks
    p_list = sub.add_parser("list-tasks", help="Compile and print Shift-1 tasks and oracle SQL timings")
    p_list.add_argument("--seed", type=int, default=42)

    # run
    p_run = sub.add_parser("run", help="Run Shift-1 benchmark tasks across models and context ablations")
    p_run.add_argument("--seed", type=int, default=42)
    p_run.add_argument("--models", nargs="+", default=["gemini-4-hydrogen", "gemini-4-neon"])
    p_run.add_argument("--context-modes", nargs="+", default=["none", "full"])
    p_run.add_argument("--tracks", nargs="*", default=None, help="Filter tracks e.g. shift1a_index shift1b_consensus")
    p_run.add_argument("--task-ids", nargs="*", default=None)
    p_run.add_argument("--trials", type=int, default=1)
    p_run.add_argument("--max-turns", type=int, default=24)
    p_run.add_argument("--workers", type=int, default=1)
    p_run.add_argument("--out", type=Path, default=Path("results/shift1_runs.jsonl"))

    # eval-curation (Shift 2A)
    p_cur = sub.add_parser("eval-curation", help="Run Track 2A (Shift 2: Context Curation)")
    p_cur.add_argument("--seed", type=int, default=42)
    p_cur.add_argument("--curators", nargs="+", default=["gemini-4-hydrogen", "gemini-4-neon"])
    p_cur.add_argument("--evaluator", default="gemini-4-neon")
    p_cur.add_argument("--out", type=Path, default=Path("results/shift2a_curation.json"))

    # run-traces (Shift 2C)
    p_tr = sub.add_parser("run-traces", help="Ingest Shift-1 traces into Postgres and run Track 2C")
    p_tr.add_argument("--seed", type=int, default=42)
    p_tr.add_argument("--trace-file", type=Path, required=True)
    p_tr.add_argument("--models", nargs="+", default=["gemini-4-hydrogen", "gemini-4-neon"])
    p_tr.add_argument("--out", type=Path, default=Path("results/shift2c_runs.jsonl"))

    # report
    p_rep = sub.add_parser("report", help="Print markdown summary table from a JSONL results file")
    p_rep.add_argument("jsonl", type=Path)

    args = parser.parse_args()

    if args.cmd == "setup-db":
        cfg = WorldConfig.from_seed(args.seed, fast_scale=args.fast_scale)
        stats_ro = build_postgres_warehouse(cfg, admin_dsn=args.admin_dsn)
        stats_rw = build_oltp_template_warehouse(cfg, admin_dsn=args.admin_dsn)
        print(json.dumps({"warehouse": stats_ro, "oltp_template": stats_rw}, indent=2))
        return 0

    if args.cmd == "list-tasks":
        cfg = WorldConfig.from_seed(args.seed)
        engine = PostgresEngine(_ro_dsn(cfg.db_name))
        tasks = compile_shift1_tasks(cfg, engine) + compile_shift2b_hard_tasks(cfg, engine)
        engine.close()
        try:
            oltp_eng = PostgresEngine(_rw_dsn(cfg.oltp_template_db))
            tasks += build_write_oltp_tasks(cfg, oltp_eng)
            oltp_eng.close()
        except Exception as exc:  # noqa: BLE001
            print(f"[warn] Could not compile shift_writes_oltp tasks (run setup-db): {exc}")
        for t in tasks:
            mode_tag = "RW" if t.writable else "RO"
            print(
                f"{t.task_id:36s} | {mode_tag} | {t.track:18s} | oracle={t.oracle_sql_seconds*1000:6.1f}ms | expected={t.expected_dict()}"
            )
        return 0

    if args.cmd == "run":
        cfg = WorldConfig.from_seed(args.seed)
        requested_tracks = set(args.tracks) if args.tracks else None
        tasks = []
        need_ro = (requested_tracks is None) or bool(
            requested_tracks & {"shift1a_index", "shift1b_consensus", "shift2b_hard"}
        )
        need_rw = (requested_tracks is not None and "shift_writes_oltp" in requested_tracks) or (
            args.task_ids is not None and any(tid.startswith("rw_") for tid in args.task_ids)
        )
        if need_ro:
            engine = PostgresEngine(_ro_dsn(cfg.db_name))
            tasks += compile_shift1_tasks(cfg, engine) + compile_shift2b_hard_tasks(cfg, engine)
            engine.close()
        if need_rw:
            oltp_eng = PostgresEngine(_rw_dsn(cfg.oltp_template_db))
            tasks += build_write_oltp_tasks(cfg, oltp_eng)
            oltp_eng.close()
        if requested_tracks:
            tasks = [t for t in tasks if t.track in requested_tracks]
        elif not args.task_ids:
            # Default to Shift-1 tracks unless specific tracks/task-ids are requested
            tasks = [t for t in tasks if t.shift == 1]
        if args.task_ids:
            tasks = [t for t in tasks if t.task_id in set(args.task_ids)]
        if args.out.exists():
            args.out.unlink()
        results = run_benchmark_suite(
            tasks=tasks,
            models=args.models,
            context_modes=args.context_modes,
            cfg=cfg,
            ro_dsn=_ro_dsn(cfg.db_name),
            trials=args.trials,
            max_turns=args.max_turns,
            workers=args.workers,
            output_jsonl=args.out,
        )
        print("\n" + format_summary_table(results))
        return 0

    if args.cmd == "eval-curation":
        cfg = WorldConfig.from_seed(args.seed)
        all_out = []
        for curator in args.curators:
            print(f"\n=== Shift 2A Context Curation: curator={curator}, evaluator={args.evaluator} ===")
            res = run_shift2a_curation_eval(
                curator_model=curator,
                evaluator_model=args.evaluator,
                cfg=cfg,
                ro_dsn=_ro_dsn(cfg.db_name),
            )
            print(
                f"Curator={curator}: stale_pass={res['stale_downstream_pass_rate']*100:.1f}% -> "
                f"curated_pass={res['curated_downstream_pass_rate']*100:.1f}% "
                f"(lift={res['pass_rate_lift']*100:+.1f}pp, curator_sql={res['curator_sql_metrics']['sql_seconds']*1000:.1f}ms)"
            )
            all_out.append(res)
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(all_out, indent=2), encoding="utf-8")
        return 0

    if args.cmd == "run-traces":
        cfg = WorldConfig.from_seed(args.seed)
        ing = ingest_traces_to_postgres(
            args.trace_file,
            admin_dsn=f"dbname={cfg.db_name} user=ubuntu",
        )
        print(f"Ingested traces: {ing}")
        engine = PostgresEngine(_ro_dsn(cfg.db_name))
        tasks = compile_shift2c_trace_tasks(cfg, engine)
        engine.close()
        if args.out.exists():
            args.out.unlink()
        results = run_benchmark_suite(
            tasks=tasks,
            models=args.models,
            context_modes=["none"],
            cfg=cfg,
            ro_dsn=_ro_dsn(cfg.db_name),
            output_jsonl=args.out,
        )
        print("\n" + format_summary_table(results))
        return 0

    if args.cmd == "report":
        results = [json.loads(line) for line in args.jsonl.read_text(encoding="utf-8").splitlines() if line.strip()]
        print(format_summary_table(results))
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
