"""Unified Shift 2 Verbatim + Multi-Hop Benchmark Catalog (35 tasks across 5 tracks × 7).

Canonical Shift 2 tracks:
  1. shift2a_trace_auditing  (7 RO)  — Real LMArena Agent Arena traces + RAG/support-bot traces
  2. shift2b_growth_funnel   (6 RO + 1 RW CoW) — Paid search, SaaS churn, GA4 attribution, bots, A/B SRM, DMARC, App Store/Stripe
  3. shift2c_finance_revops  (5 RO + 2 RW CoW) — RevOps bookings, 4-sys close, PSD2/VAMP, FX/VAT, ASC 606 rev-rec, Stripe proration, AP fraud
  4. shift2d_domain_ops      (7 RO)  — Freight/tariffs, AWS FinOps, phantom inventory, switcheroo fraud, affiliate leakage, RCM denials, Entra AiTM
  5. shift2e_pg_reliability  (7 RW CoW) — Live PostgreSQL 16 planner, TOAST/VACUUM horizon, unindexed FK, partition pruning, expr/partial index, freeze/VM, CDC backfill
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from analytics_bench.engines.base import QueryEngine
from analytics_bench.engines.postgres import DEFAULT_COW_BASE_DIR
from analytics_bench.world.config import WorldConfig

from .shift2_multihop import (
    SHIFT2_MULTIHOP_TASK_CARDS,
    compile_shift2_multihop_tasks,
    run_shift2_multihop_oracle,
)
from .shift2_track2a import (
    SHIFT2_TRACK2A_TASK_CARDS,
    compile_shift2_track2a_new_tasks,
    run_shift2_track2a_oracle,
)
from .shift2_track2bc import (
    SHIFT2_TRACK2BC_TASK_CARDS,
    compile_shift2_track2bc_new_tasks,
    run_shift2_track2bc_oracle,
)
from .shift2_track2d import (
    SHIFT2_TRACK2D_TASK_CARDS,
    compile_shift2_track2d_new_tasks,
    run_shift2_track2d_oracle,
)
from .shift2_track2e import (
    SHIFT2_TRACK2E_TASK_CARDS,
    compile_shift2_track2e_new_tasks,
    run_shift2_track2e_oracle,
)
from .shift2_verbatim import (
    SHIFT2_VERBATIM_TASK_CARDS,
    compile_shift2_verbatim_tasks,
    run_shift2_verbatim_oracle,
)
from .spec import TaskSpec

SHIFT2_TRACKS: tuple[str, ...] = (
    "shift2a_trace_auditing",
    "shift2b_growth_funnel",
    "shift2c_finance_revops",
    "shift2d_domain_ops",
    "shift2e_pg_reliability",
)

SHIFT2_ALL_TASK_CARDS: dict[str, dict[str, Any]] = {
    **{c["task_id"]: c for c in SHIFT2_VERBATIM_TASK_CARDS},
    **SHIFT2_MULTIHOP_TASK_CARDS,
    **SHIFT2_TRACK2A_TASK_CARDS,
    **SHIFT2_TRACK2BC_TASK_CARDS,
    **SHIFT2_TRACK2D_TASK_CARDS,
    **SHIFT2_TRACK2E_TASK_CARDS,
}


def compile_shift2_all_tasks(cfg: WorldConfig, engine: QueryEngine) -> list[TaskSpec]:
    """Compile all 35 hardened Shift 2 tasks ordered canonically by the 5 tracks (7 each)."""
    raw: list[TaskSpec] = (
        compile_shift2_verbatim_tasks(cfg, engine)
        + compile_shift2_multihop_tasks(cfg, engine)
        + compile_shift2_track2a_new_tasks(cfg, engine)
        + compile_shift2_track2bc_new_tasks(cfg, engine)
        + compile_shift2_track2d_new_tasks(cfg, engine)
        + compile_shift2_track2e_new_tasks(cfg, engine)
    )
    track_order = {tr: idx for idx, tr in enumerate(SHIFT2_TRACKS)}
    raw.sort(key=lambda t: track_order.get(t.track, 99))
    return raw


def run_shift2_oracle(
    task: TaskSpec,
    *,
    ro_dsn: str,
    cow_base_dir: Path = DEFAULT_COW_BASE_DIR,
    subagent_model: str = "gemini-3.1-flash-lite",
) -> dict[str, Any]:
    """Dispatch any of the 35 Shift 2 tasks to its real metered executable oracle."""
    tid = task.task_id
    if tid.startswith("s2_mh_"):
        return run_shift2_multihop_oracle(
            task, ro_dsn=ro_dsn, cow_base_dir=cow_base_dir, subagent_model=subagent_model
        )
    if tid.startswith("s2_t2a_"):
        return run_shift2_track2a_oracle(
            task, ro_dsn=ro_dsn, cow_base_dir=cow_base_dir, subagent_model=subagent_model
        )
    if tid.startswith(("s2_t2b_", "s2_t2c_")):
        return run_shift2_track2bc_oracle(
            task, ro_dsn=ro_dsn, cow_base_dir=cow_base_dir, subagent_model=subagent_model
        )
    if tid.startswith("s2_t2d_"):
        return run_shift2_track2d_oracle(
            task, ro_dsn=ro_dsn, cow_base_dir=cow_base_dir, subagent_model=subagent_model
        )
    if tid.startswith("s2_t2e_"):
        return run_shift2_track2e_oracle(
            task, ro_dsn=ro_dsn, cow_base_dir=cow_base_dir, subagent_model=subagent_model
        )
    return run_shift2_verbatim_oracle(
        task, ro_dsn=ro_dsn, cow_base_dir=cow_base_dir, subagent_model=subagent_model
    )
