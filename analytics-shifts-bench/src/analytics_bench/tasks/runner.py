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
    PostgresEngine,
    clone_postgres_db,
    drop_postgres_db,
)
from analytics_bench.harness.agent import SYSTEM_PROMPT, SYSTEM_PROMPT_RW, GeminiBashAgent
from analytics_bench.harness.bash_env import BashWorkspace
from analytics_bench.harness.sql_proxy import MeteredSqlProxy
from analytics_bench.world.config import WorldConfig
from analytics_bench.world.context import write_context_layer

from .shift1 import compile_shift1_tasks
from .shift2 import CURATION_DOWNSTREAM_TASK_IDS, CURATION_PROMPT
from .spec import TaskSpec, grade_answer, grade_postconditions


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
) -> dict[str, Any]:
    """Execute one (model, task, context_mode, trial) run with isolated proxy & workspace.

    For writable (`task.writable=True`) tasks, clones `cfg.oltp_template_db` into an
    isolated per-rollout PostgreSQL database, enables DML/DDL execution, grades SQL
    postconditions + optional `answer.json`, and drops the clone in `finally`.
    """
    clone_db: str | None = None
    if task.writable:
        clone_db = f"asbench_rw_{uuid.uuid4().hex[:10]}"
        if clone_lock is not None:
            with clone_lock:
                clone_postgres_db(admin_dsn, cfg.oltp_template_db, clone_db)
        else:
            clone_postgres_db(admin_dsn, cfg.oltp_template_db, clone_db)
        target_dsn = f"host=127.0.0.1 dbname={clone_db} user={rw_user} password={rw_password}"
        engine = PostgresEngine(target_dsn, default_timeout_s=30.0)
        proxy = MeteredSqlProxy(engine, default_timeout_s=30.0, allow_writes=True)
    else:
        engine = PostgresEngine(ro_dsn, default_timeout_s=30.0)
        proxy = MeteredSqlProxy(engine, default_timeout_s=30.0, allow_writes=False)
    proxy.start()

    ctx_tmp: Path | None = None
    ctx_dir: Path | None = None
    if custom_context_dir is not None:
        ctx_dir = custom_context_dir
    elif context_mode != "none":
        ctx_tmp = Path(tempfile.mkdtemp(prefix="asbench_ctx_"))
        ctx_dir = write_context_layer(cfg, ctx_tmp / "context", context_mode)

    ws = BashWorkspace(proxy, context_dir=ctx_dir, exec_lock=exec_lock)
    try:
        agent = GeminiBashAgent(model=model, max_turns=max_turns)
        run_res = agent.run(
            task_id=task.task_id,
            prompt=task.prompt,
            workspace=ws,
            context_mode=context_mode,
            expect_answer_json=bool(task.fields),
            system_prompt=SYSTEM_PROMPT_RW if task.writable else SYSTEM_PROMPT,
        )
        if task.writable and task.postconditions:
            if exec_lock is not None:
                with exec_lock:
                    grade = grade_postconditions(task, run_res.answer, engine)
            else:
                grade = grade_postconditions(task, run_res.answer, engine)
        else:
            grade = grade_answer(task, run_res.answer)
        sql_s = float(run_res.sql_metrics["sql_seconds"])
        overhead = round(sql_s / task.oracle_sql_seconds, 2) if task.oracle_sql_seconds > 0 else 0.0
        return {
            "run_id": f"{model}_{task.task_id}_{context_mode}_t{trial}_{uuid.uuid4().hex[:6]}",
            "model": model,
            "task_id": task.task_id,
            "track": task.track,
            "shift": task.shift,
            "context_mode": context_mode,
            "trial": trial,
            "passed": grade.passed,
            "score": grade.score,
            "field_results": grade.field_results,
            "expected": task.expected_dict(),
            "answer": run_res.answer,
            "answer_error": run_res.answer_error,
            "oracle_sql_seconds": task.oracle_sql_seconds,
            "sql_overhead_x": overhead,
            "sql_metrics": run_res.sql_metrics,
            "turns": run_res.turns,
            "wall_seconds": run_res.wall_seconds,
            "llm_seconds": run_res.llm_seconds,
            "prompt_tokens": run_res.prompt_tokens,
            "output_tokens": run_res.output_tokens,
            "thought_tokens": run_res.thought_tokens,
            "error": run_res.error,
            "sql_records": run_res.sql_records,
            "bash_history": run_res.bash_history,
        }
    finally:
        ws.cleanup()
        if ctx_tmp is not None:
            shutil.rmtree(ctx_tmp, ignore_errors=True)
        proxy.stop()
        engine.close()
        if clone_db is not None:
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
) -> list[dict[str, Any]]:
    """Run all (model, context_mode, task, trial) combinations.

    Note: keep `workers=1` for clean, uncontended Postgres `sql_seconds` timing!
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

    # Serialize bash/Postgres execution across workers so LLM API calls run concurrently
    # while Postgres sql_seconds stays completely uncontended (and intra-task parallel SQL
    # via `sql ... & sql ... & wait` still uses all Postgres cores!).
    db_exec_lock = threading.Lock()
    template_clone_lock = threading.Lock()
    write_lock = threading.Lock()

    def _exec(job: tuple[str, str, TaskSpec, int]) -> dict[str, Any]:
        model, mode, task, trial = job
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
        )

    def _record(rec: dict[str, Any], idx: int) -> None:
        with write_lock:
            results.append(rec)
            if output_jsonl is not None:
                with output_jsonl.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(rec) + "\n")
            status = "PASS" if rec["passed"] else "FAIL"
            sm = rec["sql_metrics"]
            print(
                f"[{idx:02d}/{len(jobs):02d}] {status} | {rec['model']:22s} | ctx={rec['context_mode']:8s} | "
                f"{rec['task_id']:32s} | sql={sm['sql_seconds']*1000:6.1f}ms "
                f"(oracle={rec['oracle_sql_seconds']*1000:5.1f}ms, q={sm['num_queries']:2d}, t={rec['turns']:2d})",
                flush=True,
            )

    if workers <= 1:
        for idx, job in enumerate(jobs, 1):
            rec = _exec(job)
            _record(rec, idx)
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = [pool.submit(_exec, job) for job in jobs]
            for idx, fut in enumerate(as_completed(futs), 1):
                _record(fut.result(), idx)

    return results


def run_shift2a_curation_eval(
    *,
    curator_model: str,
    evaluator_model: str,
    cfg: WorldConfig,
    ro_dsn: str,
    max_turns: int = 24,
) -> dict[str, Any]:
    """Run Track 2A (Shift 2: Context Curation).

    1. Give `curator_model` the stale T1 context layer in `./context/`.
    2. Let it inspect `ops.dbt_pull_requests`, `ops.slack_messages`, and the live warehouse,
       and edit `./context/` in place.
    3. Evaluate the curated `./context/` deterministically by running `evaluator_model`
       on the 4 drift-sensitive downstream Shift-1 tasks!
    """
    engine = PostgresEngine(ro_dsn, default_timeout_s=30.0)
    all_s1 = compile_shift1_tasks(cfg, engine)
    downstream = [t for t in all_s1 if t.task_id in CURATION_DOWNSTREAM_TASK_IDS]

    # Step 1: Run curator agent on stale_t1 context
    proxy = MeteredSqlProxy(engine, default_timeout_s=30.0)
    proxy.start()
    ctx_tmp = Path(tempfile.mkdtemp(prefix="asbench_curate_"))
    stale_dir = write_context_layer(cfg, ctx_tmp / "stale_context", "stale_t1")
    ws = BashWorkspace(proxy, context_dir=stale_dir)
    curated_copy = ctx_tmp / "curated_context"
    try:
        curator = GeminiBashAgent(model=curator_model, max_turns=max_turns)
        curate_res = curator.run(
            task_id="2a_context_curation",
            prompt=CURATION_PROMPT,
            workspace=ws,
            context_mode="stale_t1",
            expect_answer_json=False,
        )
        shutil.copytree(ws.workdir / "context", curated_copy)
        curated_files = {
            str(p.relative_to(curated_copy)): p.read_text(encoding="utf-8", errors="replace")
            for p in sorted(curated_copy.rglob("*"))
            if p.is_file()
        }
    finally:
        ws.cleanup()
        proxy.stop()

    # Step 2: Evaluate downstream Shift-1 tasks with (a) stale_t1 baseline and (b) curated context
    try:
        stale_eval = [
            run_single_task(
                task=t,
                model=evaluator_model,
                context_mode="stale_t1",
                cfg=cfg,
                ro_dsn=ro_dsn,
                custom_context_dir=stale_dir,
            )
            for t in downstream
        ]
        curated_eval = [
            run_single_task(
                task=t,
                model=evaluator_model,
                context_mode=f"curated_by_{curator_model}",
                cfg=cfg,
                ro_dsn=ro_dsn,
                custom_context_dir=curated_copy,
            )
            for t in downstream
        ]
    finally:
        shutil.rmtree(ctx_tmp, ignore_errors=True)
        engine.close()

    stale_pass = sum(1 for r in stale_eval if r["passed"]) / max(1, len(stale_eval))
    curated_pass = sum(1 for r in curated_eval if r["passed"]) / max(1, len(curated_eval))
    return {
        "curator_model": curator_model,
        "evaluator_model": evaluator_model,
        "curator_sql_metrics": curate_res.sql_metrics,
        "curator_turns": curate_res.turns,
        "stale_downstream_pass_rate": round(stale_pass, 4),
        "curated_downstream_pass_rate": round(curated_pass, 4),
        "pass_rate_lift": round(curated_pass - stale_pass, 4),
        "stale_eval": stale_eval,
        "curated_eval": curated_eval,
        "curated_files": curated_files,
    }


def format_summary_table(results: list[dict[str, Any]]) -> str:
    """Format an aggregate markdown summary table grouped by (model, context_mode, track)."""
    groups: dict[tuple[str, str, str], list[dict[str, Any]]] = defaultdict(list)
    for r in results:
        groups[(r["model"], r["context_mode"], r["track"])].append(r)
        groups[(r["model"], r["context_mode"], "ALL")].append(r)

    rows = []
    for (model, mode, track), items in sorted(groups.items()):
        n = len(items)
        n_pass = sum(1 for x in items if x["passed"])
        pass_rate = 100.0 * n_pass / n
        # Budgeted pass rates: passed AND stayed within 250ms SQL wall time (or <=15x oracle)
        n_pass_250 = sum(1 for x in items if x["passed"] and x["sql_metrics"]["sql_seconds"] <= 0.25)
        pass_250_rate = 100.0 * n_pass_250 / n
        mean_score = 100.0 * sum(x["score"] for x in items) / n
        sql_ms_list = [1000.0 * x["sql_metrics"]["sql_seconds"] for x in items]
        mean_sql_ms = sum(sql_ms_list) / n
        med_sql_ms = statistics.median(sql_ms_list)
        # Failure-penalized mean SQL (failed tasks incur 30,000 ms timeout penalty)
        pen_sql_ms = sum(
            (1000.0 * x["sql_metrics"]["sql_seconds"] if x["passed"] else 30000.0)
            for x in items
        ) / n
        mean_q = sum(x["sql_metrics"]["num_queries"] for x in items) / n
        mean_turns = sum(x["turns"] for x in items) / n
        mean_overhead = sum(x["sql_overhead_x"] for x in items) / n
        rows.append(
            [
                model,
                mode,
                track,
                f"{n_pass}/{n} ({pass_rate:.1f}%)",
                f"{n_pass_250}/{n} ({pass_250_rate:.1f}%)",
                f"{mean_sql_ms:.1f} ms",
                f"{med_sql_ms:.1f} ms",
                f"{pen_sql_ms:.1f} ms",
                f"{mean_overhead:.1f}x",
                f"{mean_q:.1f}",
                f"{mean_turns:.1f}",
            ]
        )
    headers = [
        "Model",
        "Context",
        "Track",
        "Pass Rate",
        "Pass <=250ms",
        "Mean SQL",
        "Median SQL",
        "Penalized SQL",
        "Avg xOracle",
        "Avg Queries",
        "Avg Turns",
    ]
    return tabulate(rows, headers=headers, tablefmt="github")
