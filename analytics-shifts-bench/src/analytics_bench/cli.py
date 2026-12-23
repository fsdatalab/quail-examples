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
)
from analytics_bench.tasks.governance import compile_shift1e_governance_tasks
from analytics_bench.tasks.shift1 import compile_shift1_tasks
from analytics_bench.tasks.shift1c_hard_sql import compile_shift1c_hard_tasks
from analytics_bench.tasks.shift2_catalog import SHIFT2_TRACKS, compile_shift2_all_tasks
from analytics_bench.tasks.writes import build_write_oltp_tasks
from analytics_bench.world.arena_loader import load_arena_into_postgres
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

    # setup-shift2
    p_s2 = sub.add_parser("setup-shift2", help="Load real Arena traces + seed Shift 2 SaaS schemas into Postgres & CoW base")
    p_s2.add_argument("--seed", type=int, default=42)
    p_s2.add_argument("--admin-dsn", default=DEFAULT_ADMIN_DSN)
    p_s2.add_argument("--cow-base-dir", type=Path, default=DEFAULT_COW_BASE_DIR)

    # list-tasks
    p_list = sub.add_parser("list-tasks", help="Compile and print Shift-1 and Shift-2 tasks and oracle SQL timings")
    p_list.add_argument("--seed", type=int, default=42)
    p_list.add_argument("--shift", choices=["1", "2", "all"], default="all", help="Filter by shift (1, 2, or all)")
    p_list.add_argument("--json", action="store_true", dest="as_json", help="Output task catalog (including forum_reference sources) as JSON")

    # run
    p_run = sub.add_parser("run", help="Run Shift-1 / Shift-2 benchmark tasks across models, engines, and context ablations")
    p_run.add_argument("--seed", type=int, default=42)
    p_run.add_argument("--shift", choices=["1", "2", "all"], default="1")
    p_run.add_argument("--engine", choices=["postgres", "quail"], default="postgres")
    p_run.add_argument("--quail-endpoint", default=None, help="Remote Quail Server gRPC endpoint e.g. grpc://127.0.0.1:50051 (omit for local GPU)")
    p_run.add_argument("--quail-model", default=None, help="Quail model spec (default: $QUAIL_MODEL or qwen4-35b-a3b-fp8)")
    p_run.add_argument("--quail-device", default=None, help="Quail GPU device spec (default: $QUAIL_DEVICE or h100-sxm)")
    p_run.add_argument("--quail-gpus", type=int, default=None, help="Number of Quail GPUs (default: $QUAIL_GPUS or 1)")
    p_run.add_argument("--quail-catalog", default=None, help="Attached ADBC catalog name in Quail SQL (default: pg)")
    p_run.add_argument("--quail-adbc-driver", default=None, help="ADBC PostgreSQL driver name or shared library path")
    p_run.add_argument("--quail-adbc-profile", default=None, help="Optional ADBC profile URI e.g. profile://asbench.toml")
    p_run.add_argument("--quail-dialect", choices=["snowflake", "bq"], default=None, help="Quail SQL dialect (default: snowflake)")
    p_run.add_argument(
        "--subagent-model",
        default=None,
        help="Worker model for metered `subagent` CLI in postgres+subagent mode (unused with --engine quail; default: gemini-4-hydrogen)",
    )
    p_run.add_argument("--models", nargs="+", default=["gemini-4-hydrogen", "gemini-4-neon"])
    p_run.add_argument("--context-modes", nargs="+", default=["none", "full"])
    p_run.add_argument("--tracks", nargs="*", default=None, help="Filter tracks e.g. shift1a_index shift2a_trace_auditing")
    p_run.add_argument("--task-ids", nargs="*", default=None)
    p_run.add_argument("--trials", type=int, default=1)
    p_run.add_argument("--max-turns", type=int, default=24)
    p_run.add_argument("--workers", type=int, default=1)
    p_run.add_argument("--out", type=Path, default=Path("results/shift1_runs.jsonl"))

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

    if args.cmd == "setup-shift2":
        import subprocess
        import tempfile

        import psycopg

        from analytics_bench.engines.postgres import find_pg_bin_dir, seal_cow_base_pgdata
        from analytics_bench.world.shift2_multihop_seed import seed_shift2_multihop
        from analytics_bench.world.shift2_track2a_seed import seed_all_track2a
        from analytics_bench.world.shift2_track2bc_seed import seed_all_track2bc, seed_revrec
        from analytics_bench.world.shift2_track2d_seed import seed_all_track2d
        from analytics_bench.world.shift2_track2e_seed import seed_all_track2e
        from analytics_bench.world.shift2_verbatim_seed import (
            seed_all_shift2_verbatim,
            seed_dba_today_slow,
            seed_finclose_4sys,
        )

        cfg = WorldConfig.from_seed(args.seed)
        db_dsn = args.admin_dsn.replace("dbname=postgres", f"dbname={cfg.db_name}")
        arena_stats = load_arena_into_postgres(db_dsn, seed=cfg.seed)
        v_stats = seed_all_shift2_verbatim(db_dsn, cfg, refresh_cow=False)
        with psycopg.connect(db_dsn, autocommit=True) as conn:
            t2a_stats = seed_all_track2a(conn, cfg)
            t2bc_stats = seed_all_track2bc(conn, cfg)
            t2d_stats = seed_all_track2d(conn, cfg)
            t2e_stats = seed_all_track2e(conn, cfg)
        # Seed Wave-2 Multi-Hop last so dba_toast's live 2PC txn & inactive slot are created cleanly
        mh_stats = seed_shift2_multihop(cfg, admin_dsn=db_dsn, refresh_cow_base=False)

        cow_updated = False
        if reflink_cow_available(args.cow_base_dir):
            auto_conf = args.cow_base_dir / "postgresql.auto.conf"
            existing = auto_conf.read_text(encoding="utf-8") if auto_conf.exists() else ""
            additions = []
            if "max_prepared_transactions" not in existing:
                additions.append("max_prepared_transactions = '16'")
            if "wal_level" not in existing:
                additions.append("wal_level = 'logical'")
            if additions:
                auto_conf.write_text(existing.rstrip() + "\n" + "\n".join(additions) + "\n", encoding="utf-8")

            pg_bin = find_pg_bin_dir()
            sock_dir = Path(tempfile.mkdtemp(prefix="asbench_cow_s2_"))
            subprocess.run(
                [str(pg_bin / "pg_ctl"), "-D", str(args.cow_base_dir), "-o", f"-k {sock_dir}", "-w", "start"],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            try:
                cow_dsn = f"host={sock_dir} dbname={cfg.db_name} user=ubuntu"
                with psycopg.connect(cow_dsn, autocommit=True) as cconn:
                    # Seed all writable Shift 2 schemas cleanly into CoW base before dba_toast's 2PC
                    seed_finclose_4sys(cconn, cfg)
                    seed_dba_today_slow(cconn, cfg)
                    seed_revrec(cconn, cfg)
                    seed_all_track2e(cconn, cfg)
                seed_shift2_multihop(cfg, admin_dsn=cow_dsn, refresh_cow_base=False)
                cow_updated = True
            finally:
                # Preserve dba_ops stale stats, dba_freeze truncated VM, and dba_toast live 2PC/slot/bloat
                seal_cow_base_pgdata(args.cow_base_dir, sock_dir, cfg.db_name, vacuum_analyze=False)
        print(
            json.dumps(
                {
                    "arena": arena_stats,
                    "wave1": v_stats,
                    "multihop": mh_stats,
                    "track2a": t2a_stats,
                    "track2bc": t2bc_stats,
                    "track2d": t2d_stats,
                    "track2e": t2e_stats,
                    "cow_base_updated": cow_updated,
                },
                indent=2,
                default=str,
            )
        )
        return 0

    if args.cmd == "list-tasks":
        cfg = WorldConfig.from_seed(args.seed)
        tasks = []
        engine = PostgresEngine(_ro_dsn(cfg.db_name))
        try:
            if args.shift in ("1", "all"):
                tasks += (
                    compile_shift1_tasks(cfg, engine)
                    + compile_shift1c_hard_tasks(cfg, engine)
                    + compile_shift1e_governance_tasks(cfg, engine)
                )
            if args.shift in ("2", "all"):
                tasks += compile_shift2_all_tasks(cfg, engine)
        finally:
            engine.close()
        if args.shift in ("1", "all"):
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
                    "enable_subagent": t.enable_subagent,
                    "title": t.title,
                    "prompt": t.prompt,
                    "forum_reference": t.metadata.get("forum_reference"),
                }
                for t in tasks
            ]
            print(json.dumps(payload, indent=2))
            return 0
        for t in tasks:
            mode_tag = "RW " if t.writable else "RO "
            fr = t.metadata.get("forum_reference")
            src = fr.get("url", "") if isinstance(fr, dict) else (str(fr) if fr else "")
            print(
                f"{t.task_id:42s} | S{t.shift} | {mode_tag} | {t.track:24s} | oracle={t.oracle_sql_seconds*1000:6.1f}ms | source={src}"
            )
        return 0

    if args.cmd == "run":
        cfg = WorldConfig.from_seed(args.seed)
        requested_tracks = set(args.tracks) if args.tracks else None
        tasks = []
        shift2_tracks = set(SHIFT2_TRACKS)
        want_s1 = (
            args.shift in ("1", "all")
            or (requested_tracks is not None and bool(requested_tracks - shift2_tracks))
            or (args.task_ids is not None and any(not tid.startswith("s2_") for tid in args.task_ids))
        )
        want_s2 = (
            args.shift in ("2", "all")
            or (requested_tracks is not None and bool(requested_tracks & shift2_tracks))
            or (args.task_ids is not None and any(tid.startswith("s2_") for tid in args.task_ids))
        )

        engine = PostgresEngine(_ro_dsn(cfg.db_name))
        try:
            if want_s1:
                need_ro = (requested_tracks is None) or bool(
                    requested_tracks & {"shift1a_index", "shift1b_consensus", "shift1c_hard_sql"}
                )
                need_gov = (
                    (requested_tracks is None and args.task_ids is None)
                    or (requested_tracks is not None and "shift1e_governance" in requested_tracks)
                    or (args.task_ids is not None and any(tid.startswith("gov_") for tid in args.task_ids))
                )
                if need_ro:
                    tasks += compile_shift1_tasks(cfg, engine) + compile_shift1c_hard_tasks(cfg, engine)
                if need_gov:
                    tasks += compile_shift1e_governance_tasks(cfg, engine)
            if want_s2:
                tasks += compile_shift2_all_tasks(cfg, engine)
        finally:
            engine.close()

        if want_s1:
            need_rw = (
                (requested_tracks is None and args.task_ids is None)
                or (requested_tracks is not None and "shift1d_writes_oltp" in requested_tracks)
                or (args.task_ids is not None and any(tid.startswith("rw_") for tid in args.task_ids))
            )
            if need_rw:
                tasks += _compile_write_tasks(cfg)

        if requested_tracks:
            tasks = [t for t in tasks if t.track in requested_tracks]
        elif not args.task_ids and args.shift != "all":
            tasks = [t for t in tasks if t.shift == int(args.shift)]
        if args.task_ids:
            tasks = [t for t in tasks if t.task_id in set(args.task_ids)]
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
            subagent_model=args.subagent_model,
            engine_name=args.engine,
            quail_options=quail_options or None,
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
