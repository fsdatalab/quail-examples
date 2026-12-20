"""Command-line entrypoint (`asbench`) for Analytics Shifts Benchmark."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from analytics_bench.engines.postgres import (
    DEFAULT_COW_BASE_DIR,
    PostgresCoWBrancher,
    PostgresEngine,
    reflink_cow_available,
)
from analytics_bench.tasks.runner import (
    format_summary_table,
    run_benchmark_suite,
    run_shift2a_curation_eval,
)
from analytics_bench.tasks.governance import compile_shift1e_governance_tasks
from analytics_bench.tasks.shift1 import compile_shift1_tasks
from analytics_bench.tasks.shift2 import (
    compile_shift2b_hard_tasks,
    compile_shift2c_trace_tasks,
    ingest_traces_to_postgres,
)
from analytics_bench.tasks.writes import build_write_oltp_tasks
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.generator import (
    build_cow_oltp_base,
    build_oltp_template_warehouse,
    build_postgres_warehouse,
)


DEFAULT_ADMIN_DSN = "dbname=postgres user=ubuntu"
DEFAULT_RO_USER = "analyst_ro"
DEFAULT_RO_PW = "asbench_readonly_pw"
DEFAULT_RW_USER = "analyst_rw"
DEFAULT_RW_PW = "asbench_readwrite_pw"


def _ro_dsn(db_name: str, ro_user: str = DEFAULT_RO_USER, ro_pw: str = DEFAULT_RO_PW) -> str:
    return f"host=127.0.0.1 dbname={db_name} user={ro_user} password={ro_pw}"


def _rw_dsn(db_name: str, rw_user: str = DEFAULT_RW_USER, rw_pw: str = DEFAULT_RW_PW) -> str:
    return f"host=127.0.0.1 dbname={db_name} user={rw_user} password={rw_pw}"


def _compile_write_tasks(cfg: WorldConfig, cow_base_dir: Path = DEFAULT_COW_BASE_DIR) -> list:
    """Compile all 8 write task specs from the FULL-scale CoW base when available, else template DB."""
    if reflink_cow_available(cow_base_dir):
        brancher = PostgresCoWBrancher(base_dir=cow_base_dir)
        handle = brancher.create_branch(
            db_name=cfg.db_name,
            user=DEFAULT_RW_USER,
            password=DEFAULT_RW_PW,
            branch_id="compile_gt",
        )
        try:
            eng = PostgresEngine(handle.dsn, default_timeout_s=60.0)
            try:
                return build_write_oltp_tasks(cfg, eng)
            finally:
                eng.close()
        finally:
            brancher.drop_branch(handle)
    oltp_eng = PostgresEngine(_rw_dsn(cfg.oltp_template_db), default_timeout_s=60.0)
    try:
        return build_write_oltp_tasks(cfg, oltp_eng)
    finally:
        oltp_eng.close()


def main() -> int:
    parser = argparse.ArgumentParser(prog="asbench", description="Analytics Shifts Benchmark CLI")
    sub = parser.add_subparsers(dest="cmd", required=True)

    # setup-db
    p_setup = sub.add_parser("setup-db", help="Build the seeded PostgreSQL warehouse + CoW OLTP base")
    p_setup.add_argument("--seed", type=int, default=42)
    p_setup.add_argument("--fast-scale", action="store_true")
    p_setup.add_argument("--admin-dsn", default=DEFAULT_ADMIN_DSN)
    p_setup.add_argument("--cow-base-dir", type=Path, default=DEFAULT_COW_BASE_DIR)
    p_setup.add_argument("--no-cow", action="store_true", help="Skip XFS/Btrfs reflink CoW base and build compact template DB instead")

    # list-tasks
    p_list = sub.add_parser("list-tasks", help="Compile and print Shift-1 tasks and oracle SQL timings")
    p_list.add_argument("--seed", type=int, default=42)
    p_list.add_argument("--json", action="store_true", dest="as_json", help="Output task catalog (including forum_reference sources) as JSON")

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
        if not args.no_cow and reflink_cow_available():
            stats_rw = build_cow_oltp_base(cfg, base_dir=str(args.cow_base_dir))
            print(json.dumps({"warehouse": stats_ro, "cow_oltp_base": stats_rw}, indent=2))
        else:
            stats_rw = build_oltp_template_warehouse(cfg, admin_dsn=args.admin_dsn)
            print(json.dumps({"warehouse": stats_ro, "oltp_template": stats_rw}, indent=2))
        return 0

    if args.cmd == "list-tasks":
        cfg = WorldConfig.from_seed(args.seed)
        engine = PostgresEngine(_ro_dsn(cfg.db_name))
        tasks = (
            compile_shift1_tasks(cfg, engine)
            + compile_shift2b_hard_tasks(cfg, engine)
            + compile_shift1e_governance_tasks(cfg, engine)
        )
        engine.close()
        try:
            tasks += _compile_write_tasks(cfg)
        except Exception as exc:  # noqa: BLE001
            print(f"[warn] Could not compile shift1d_writes_oltp tasks (run setup-db): {exc}")
        if args.as_json:
            payload = [
                {
                    "task_id": t.task_id,
                    "track": t.track,
                    "shift": t.shift,
                    "writable": t.writable,
                    "title": t.title,
                    "prompt": t.prompt,
                    "forum_reference": t.metadata.get("forum_reference"),
                }
                for t in tasks
            ]
            print(json.dumps(payload, indent=2))
            return 0
        for t in tasks:
            mode_tag = "RW" if t.writable else "RO"
            src = (t.metadata.get("forum_reference") or {}).get("url", "")
            print(
                f"{t.task_id:36s} | {mode_tag} | {t.track:18s} | oracle={t.oracle_sql_seconds*1000:6.1f}ms | source={src}"
            )
        return 0

    if args.cmd == "run":
        cfg = WorldConfig.from_seed(args.seed)
        requested_tracks = set(args.tracks) if args.tracks else None
        tasks = []
        need_ro = (requested_tracks is None) or bool(
            requested_tracks & {"shift1a_index", "shift1b_consensus", "shift1c_hard_sql"}
        )
        need_rw = (
            (requested_tracks is None and args.task_ids is None)
            or (requested_tracks is not None and "shift1d_writes_oltp" in requested_tracks)
            or (args.task_ids is not None and any(tid.startswith("rw_") for tid in args.task_ids))
        )
        need_gov = (
            (requested_tracks is None and args.task_ids is None)
            or (requested_tracks is not None and "shift1e_governance" in requested_tracks)
            or (args.task_ids is not None and any(tid.startswith("gov_") for tid in args.task_ids))
        )
        if need_ro or need_gov:
            engine = PostgresEngine(_ro_dsn(cfg.db_name))
            if need_ro:
                tasks += compile_shift1_tasks(cfg, engine) + compile_shift2b_hard_tasks(cfg, engine)
            if need_gov:
                tasks += compile_shift1e_governance_tasks(cfg, engine)
            engine.close()
        if need_rw:
            tasks += _compile_write_tasks(cfg)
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
