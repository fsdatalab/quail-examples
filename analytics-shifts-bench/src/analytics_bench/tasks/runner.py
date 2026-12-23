"""End-to-end benchmark runner, parallel task execution, and report aggregation."""

from __future__ import annotations

import json
import shutil
import statistics
import tempfile
import threading
import uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

from tabulate import tabulate

from analytics_bench.engines.postgres import (
    DEFAULT_COW_BASE_DIR,
    PostgresBranchHandle,
    PostgresCoWBrancher,
    PostgresEngine,
    clone_postgres_db,
    drop_postgres_db,
    reflink_cow_available,
)
from analytics_bench.harness.agent import (
    SYSTEM_PROMPT,
    SYSTEM_PROMPT_QUAIL,
    SYSTEM_PROMPT_RW,
    SYSTEM_PROMPT_SHIFT2,
    SYSTEM_PROMPT_SHIFT2_RW,
    create_bash_agent,
)
from analytics_bench.harness.bash_env import BashWorkspace
from analytics_bench.harness.sql_proxy import MeteredSqlProxy
from analytics_bench.harness.subagent_proxy import MeteredSubagentProxy
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.context import write_context_layer

from .spec import GradeResult, TaskSpec, grade_answer, grade_postconditions


def run_single_task(
    *,
    task: TaskSpec,
    model: str,
    context_mode: str,
    cfg: WorldConfig,
    ro_dsn: str,
    trial: int = 1,
    max_turns: int = 24,
    custom_context_dir: Path | None = None,
    exec_lock: threading.Lock | None = None,
    admin_dsn: str = "dbname=postgres user=ubuntu",
    rw_user: str = "analyst_rw",
    rw_password: str = "asbench_readwrite_pw",
    clone_lock: threading.Lock | None = None,
    cow_brancher: PostgresCoWBrancher | None = None,
    subagent_model: str | None = None,
    engine_name: str = "postgres",
    quail_options: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Execute one (model, task, context_mode, trial) run with isolated proxy & workspace.

    For writable (`task.writable=True`) tasks:
    - When Linux XFS/Btrfs reflink CoW branching is available and `cow_brancher` is configured,
      forks an isolated block-level copy-on-write branch of the FULL ~15M-row stock PostgreSQL 16
      warehouse in ~150 ms O(1) with zero copy-up on `O_RDWR` opens and full concurrency.
    - Otherwise falls back to `CREATE DATABASE <clone> TEMPLATE <oltp_template_db>`.
    """
    qopts = dict(quail_options or {})
    quail_engine_ref: Any = None
    clone_db: str | None = None
    cow_handle: PostgresBranchHandle | None = None
    admin_engine: PostgresEngine | None = None
    branch_mode = "readonly"
    branch_create_ms = 0.0
    if task.writable:
        eff_user = task.db_user or rw_user
        eff_password = task.db_password if task.db_user is not None else rw_password
        if cow_brancher is not None:
            cow_handle = cow_brancher.create_branch(
                db_name=cfg.db_name,
                user=eff_user,
                password=eff_password or "",
                branch_id=f"rw_{task.task_id[:14]}_{uuid.uuid4().hex[:8]}",
            )
            branch_mode = "reflink_cow"
            branch_create_ms = cow_handle.branch_ms
            agent_dsn = cow_handle.admin_dsn if eff_user == "ubuntu" else cow_handle.dsn
            if engine_name == "quail":
                from analytics_bench.engines.quail import QuailEngine

                engine = QuailEngine(pg_dsn=agent_dsn, default_timeout_s=120.0, **qopts)
                quail_engine_ref = engine
            else:
                engine = PostgresEngine(agent_dsn, default_timeout_s=60.0)
            admin_engine = PostgresEngine(cow_handle.admin_dsn, default_timeout_s=60.0)
            proxy = MeteredSqlProxy(
                engine,
                default_timeout_s=120.0 if engine_name == "quail" else 60.0,
                allow_writes=True,
            )
        else:
            clone_db = f"asbench_rw_{uuid.uuid4().hex[:10]}"
            branch_mode = "pg_template"
            if clone_lock is not None:
                with clone_lock:
                    clone_postgres_db(admin_dsn, cfg.oltp_template_db, clone_db)
            else:
                clone_postgres_db(admin_dsn, cfg.oltp_template_db, clone_db)
            clone_admin_dsn = admin_dsn.replace("dbname=postgres", f"dbname={clone_db}")
            if eff_user == "ubuntu":
                target_dsn = clone_admin_dsn
            else:
                target_dsn = f"host=127.0.0.1 dbname={clone_db} user={eff_user} password={eff_password or ''}"
            if engine_name == "quail":
                from analytics_bench.engines.quail import QuailEngine

                engine = QuailEngine(pg_dsn=target_dsn, default_timeout_s=120.0, **qopts)
                quail_engine_ref = engine
            else:
                engine = PostgresEngine(target_dsn, default_timeout_s=60.0)
            admin_engine = PostgresEngine(clone_admin_dsn, default_timeout_s=60.0)
            proxy = MeteredSqlProxy(
                engine,
                default_timeout_s=120.0 if engine_name == "quail" else 60.0,
                allow_writes=True,
            )
    else:
        target_ro_dsn = (
            f"host=127.0.0.1 dbname={cfg.db_name} user={task.db_user} password={task.db_password or ''}"
            if task.db_user is not None
            else ro_dsn
        )
        if engine_name == "quail":
            from analytics_bench.engines.quail import QuailEngine

            engine = QuailEngine(pg_dsn=target_ro_dsn, default_timeout_s=120.0, **qopts)
            quail_engine_ref = engine
        else:
            engine = PostgresEngine(target_ro_dsn, default_timeout_s=30.0)
        proxy = MeteredSqlProxy(
            engine,
            default_timeout_s=120.0 if engine_name == "quail" else (60.0 if task.shift == 2 else 30.0),
            allow_writes=False,
        )
    proxy.start()

    subagent_proxy: MeteredSubagentProxy | None = None
    if task.enable_subagent and engine_name != "quail":
        subagent_proxy = MeteredSubagentProxy(model=subagent_model)
        subagent_proxy.start()

    ctx_tmp: Path | None = None
    ctx_dir: Path | None = None
    if custom_context_dir is not None:
        ctx_dir = custom_context_dir
    elif context_mode != "none":
        ctx_tmp = Path(tempfile.mkdtemp(prefix="asbench_ctx_"))
        ctx_dir = write_context_layer(cfg, ctx_tmp / "context", context_mode)

    ws = BashWorkspace(
        proxy,
        context_dir=ctx_dir,
        exec_lock=exec_lock,
        subagent_proxy=subagent_proxy,
    )
    try:
        agent = create_bash_agent(model=model, max_turns=max_turns)
        if engine_name == "quail":
            cat_name = quail_engine_ref.catalog if quail_engine_ref is not None else "pg"
            sys_prompt = SYSTEM_PROMPT_QUAIL.format(catalog=cat_name)
        elif task.writable and task.enable_subagent:
            sys_prompt = SYSTEM_PROMPT_SHIFT2_RW
        elif task.writable:
            sys_prompt = SYSTEM_PROMPT_RW
        elif task.enable_subagent:
            sys_prompt = SYSTEM_PROMPT_SHIFT2
        else:
            sys_prompt = SYSTEM_PROMPT
        run_res = agent.run(
            task_id=task.task_id,
            prompt=task.prompt,
            workspace=ws,
            context_mode=context_mode,
            expect_answer_json=bool(task.fields),
            system_prompt=sys_prompt,
        )
        if task.writable and task.postconditions:
            grade_eng = admin_engine if admin_engine is not None else engine
            if exec_lock is not None:
                with exec_lock:
                    grade = grade_postconditions(task, run_res.answer, grade_eng)
            else:
                grade = grade_postconditions(task, run_res.answer, grade_eng)
        else:
            grade = grade_answer(task, run_res.answer)
        sql_s = float(run_res.sql_metrics["sql_seconds"])
        overhead = round(sql_s / task.oracle_sql_seconds, 2) if task.oracle_sql_seconds > 0 else 0.0
        sem_metrics = subagent_proxy.metrics() if subagent_proxy is not None else None
        sem_s = float(sem_metrics["semantic_seconds"]) if sem_metrics is not None else 0.0
        sem_overhead = (
            round(sem_s / task.oracle_semantic_seconds, 2)
            if task.oracle_semantic_seconds > 0
            else None
        )
        oracle_total_s = task.oracle_sql_seconds + task.oracle_semantic_seconds
        total_exec_overhead = (
            round((sql_s + sem_s) / oracle_total_s, 2) if oracle_total_s > 0 else 0.0
        )
        return {
            "run_id": f"{model}_{task.task_id}_{context_mode}_t{trial}_{uuid.uuid4().hex[:6]}",
            "model": model,
            "task_id": task.task_id,
            "track": task.track,
            "shift": task.shift,
            "engine": engine_name,
            "forum_reference": task.metadata.get("forum_reference"),
            "context_mode": context_mode,
            "trial": trial,
            "branch_mode": branch_mode,
            "branch_create_ms": branch_create_ms,
            "passed": grade.passed,
            "score": grade.score,
            "field_results": grade.field_results,
            "expected": task.expected_dict(),
            "answer": run_res.answer,
            "answer_error": run_res.answer_error,
            "oracle_sql_seconds": task.oracle_sql_seconds,
            "oracle_semantic_seconds": task.oracle_semantic_seconds,
            "sql_overhead_x": overhead,
            "semantic_overhead_x": sem_overhead,
            "total_exec_overhead_x": total_exec_overhead,
            "sql_metrics": run_res.sql_metrics,
            "semantic_metrics": sem_metrics,
            "quail_metrics": quail_engine_ref.quail_metrics() if quail_engine_ref is not None else None,
            "turns": run_res.turns,
            "wall_seconds": run_res.wall_seconds,
            "llm_seconds": run_res.llm_seconds,
            "prompt_tokens": run_res.prompt_tokens,
            "output_tokens": run_res.output_tokens,
            "thought_tokens": run_res.thought_tokens,
            "cache_read_tokens": run_res.cache_read_tokens,
            "cache_write_tokens": run_res.cache_write_tokens,
            "error": run_res.error,
            "sql_records": run_res.sql_records,
            "bash_history": run_res.bash_history,
        }
    finally:
        ws.cleanup()
        if ctx_tmp is not None:
            shutil.rmtree(ctx_tmp, ignore_errors=True)
        if subagent_proxy is not None:
            subagent_proxy.stop()
        proxy.stop()
        engine.close()
        if admin_engine is not None:
            admin_engine.close()
        if cow_handle is not None and cow_brancher is not None:
            cow_brancher.drop_branch(cow_handle)
        elif clone_db is not None:
            if clone_lock is not None:
                with clone_lock:
                    drop_postgres_db(admin_dsn, clone_db)
            else:
                drop_postgres_db(admin_dsn, clone_db)


def run_benchmark_suite(
    *,
    tasks: list[TaskSpec],
    models: list[str],
    context_modes: list[str],
    cfg: WorldConfig,
    ro_dsn: str,
    trials: int = 1,
    max_turns: int = 24,
    workers: int = 1,
    output_jsonl: Path | None = None,
    cow_base_dir: str | Path | None = DEFAULT_COW_BASE_DIR,
    subagent_model: str | None = None,
    engine_name: str = "postgres",
    quail_options: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Run all (model, context_mode, task, trial) combinations.

    Note: keep `workers=1` for clean, uncontended Postgres `sql_seconds` timing, or use
    `workers > 1` with `db_exec_lock` to parallelize LLM API calls while keeping Postgres
    timing uncontended.
    """
    jobs: list[tuple[str, str, TaskSpec, int]] = []
    for model in models:
        for mode in context_modes:
            for trial in range(1, trials + 1):
                for task in tasks:
                    jobs.append((model, mode, task, trial))

    results: list[dict[str, Any]] = []
    if output_jsonl is not None:
        output_jsonl.parent.mkdir(parents=True, exist_ok=True)

    cow_branchers: dict[Path, PostgresCoWBrancher] = {}
    for t in tasks:
        if not t.writable:
            continue
        base = Path(t.cow_base_dir) if t.cow_base_dir else (Path(cow_base_dir) if cow_base_dir is not None else None)
        if base is not None and base not in cow_branchers and reflink_cow_available(base):
            cow_branchers[base] = PostgresCoWBrancher(base_dir=base)

    # Serialize bash/Postgres execution across workers so LLM API calls run concurrently
    # while Postgres sql_seconds stays completely uncontended (and intra-task parallel SQL
    # via `sql ... & sql ... & wait` still uses all Postgres cores!).
    db_exec_lock = threading.Lock()
    template_clone_lock = threading.Lock()
    write_lock = threading.Lock()

    def _exec(job: tuple[str, str, TaskSpec, int]) -> dict[str, Any]:
        model, mode, task, trial = job
        task_brancher: PostgresCoWBrancher | None = None
        if task.writable:
            base = Path(task.cow_base_dir) if task.cow_base_dir else (Path(cow_base_dir) if cow_base_dir is not None else None)
            if base is not None:
                task_brancher = cow_branchers.get(base)
        return run_single_task(
            task=task,
            model=model,
            context_mode=mode,
            cfg=cfg,
            ro_dsn=ro_dsn,
            trial=trial,
            max_turns=max_turns,
            exec_lock=db_exec_lock if workers > 1 else None,
            clone_lock=template_clone_lock,
            cow_brancher=task_brancher,
            subagent_model=subagent_model,
            engine_name=engine_name,
            quail_options=quail_options,
        )

    def _record(rec: dict[str, Any], idx: int) -> None:
        with write_lock:
            results.append(rec)
            if output_jsonl is not None:
                with output_jsonl.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(rec) + "\n")
            status = "PASS" if rec["passed"] else "FAIL"
            sm = rec["sql_metrics"]
            sem = rec.get("semantic_metrics") or {}
            sem_part = ""
            if sem:
                sem_s = float(sem.get("semantic_seconds", 0.0))
                sem_x = rec.get("semantic_overhead_x")
                sem_x_s = f", {sem_x:.1f}x" if sem_x is not None else ""
                sem_part = f" | sem={sem_s:5.1f}s (c={sem.get('semantic_calls', 0)}{sem_x_s})"
            print(
                f"[{idx:02d}/{len(jobs):02d}] {status} | {rec['model']:22s} | ctx={rec['context_mode']:8s} | "
                f"{rec['task_id']:38s} | sql={sm['sql_seconds']*1000:7.1f}ms "
                f"(ora={rec['oracle_sql_seconds']*1000:5.1f}ms, {rec['sql_overhead_x']:.1f}x, q={sm['num_queries']:2d}, t={rec['turns']:2d}){sem_part}",
                flush=True,
            )

    if workers <= 1:
        for idx, job in enumerate(jobs, 1):
            rec = _exec(job)
            _record(rec, idx)
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            fut_to_job = {pool.submit(_exec, job): job for job in jobs}
            for idx, fut in enumerate(as_completed(fut_to_job), 1):
                job = fut_to_job[fut]
                try:
                    rec = fut.result()
                except Exception as exc:  # noqa: BLE001
                    model, mode, task, trial = job
                    print(
                        f"[{idx:02d}/{len(jobs):02d}] ERROR | {model:22s} | ctx={mode:8s} | "
                        f"{task.task_id:32s} | {exc!r}",
                        flush=True,
                    )
                    continue
                _record(rec, idx)

    return results


def format_summary_table(results: list[dict[str, Any]]) -> str:
    """Format an aggregate markdown summary table grouped by (model, context_mode, track).

    Reports correctness (Pass Rate) and SQL efficiency (Passed Mean/Median SQL) separately,
    alongside Pass@Budget (<=250ms, <=500ms, <=1s) with no arbitrary failure penalty constant.
    """
    groups: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for r in results:
        groups[(r["model"], r["context_mode"], r["track"])].append(r)
        groups[(r["model"], r["context_mode"], "ALL")].append(r)

    rows = []
    for (model, mode, track), items in sorted(groups.items()):
        n = len(items)
        passed_items = [x for x in items if x["passed"]]
        n_pass = len(passed_items)
        pass_rate = 100.0 * n_pass / n
        n_pass_250 = sum(1 for x in passed_items if x["sql_metrics"]["sql_seconds"] <= 0.25)
        n_pass_500 = sum(1 for x in passed_items if x["sql_metrics"]["sql_seconds"] <= 0.50)
        n_pass_1000 = sum(1 for x in passed_items if x["sql_metrics"]["sql_seconds"] <= 1.00)
        pass_250_rate = 100.0 * n_pass_250 / n
        pass_500_rate = 100.0 * n_pass_500 / n
        pass_1000_rate = 100.0 * n_pass_1000 / n
        if passed_items:
            p_sql_ms = [1000.0 * x["sql_metrics"]["sql_seconds"] for x in passed_items]
            p_mean_str = f"{sum(p_sql_ms) / len(p_sql_ms):.1f} ms"
            p_med_str = f"{statistics.median(p_sql_ms):.1f} ms"
            p_sq_vals = [
                x["sql_metrics"].get(
                    "sum_sq_query_s2",
                    sum(q["duration_s"] ** 2 for q in x.get("sql_records", [])),
                )
                for x in passed_items
            ]
            p_sq_str = f"{sum(p_sq_vals) / len(p_sq_vals):.4f} s²"
            p_q_str = f"{sum(x['sql_metrics']['num_queries'] for x in passed_items) / len(passed_items):.1f}"
        else:
            p_mean_str = "n/a"
            p_med_str = "n/a"
            p_sq_str = "n/a"
            p_q_str = "n/a"
        mean_turns = sum(x["turns"] for x in items) / n
        rows.append(
            [
                model,
                mode,
                track,
                f"{n_pass}/{n} ({pass_rate:.1f}%)",
                f"{pass_250_rate:.1f}% / {pass_500_rate:.1f}% / {pass_1000_rate:.1f}%",
                p_mean_str,
                p_med_str,
                p_sq_str,
                p_q_str,
                f"{mean_turns:.1f}",
            ]
        )
    headers = [
        "Model",
        "Context",
        "Track",
        "Pass Rate",
        "Pass@250/500/1000ms",
        "Session SQL (Mean)",
        "Session SQL (Med)",
        "Sum Sq Latency",
        "Queries/Sess",
        "Turns/Sess",
    ]
    return tabulate(rows, headers=headers, tablefmt="github")
