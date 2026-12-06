"""Compute agreement, correlation, extraction, and cost-per-1M-docs metrics.

All outputs are aggregate statistics (counts, rates, correlations, and per-1M
document cost projections) with zero raw web-page text so summary artifacts can
be committed safely under `results/` without vendoring Common Crawl content.
"""

from __future__ import annotations

import collections
import math
import re
from statistics import median

CASCADE_STAGE_ORDER = (
    "pooled_accept",
    "modernbert_accept",
    "modernbert_drop",
    "pooled_drop",
    "fasttext_drop",
)

# Modal on-demand GPU hourly rates matching Quail's built-in cost accounting.
GPU_USD_PER_HOUR = {
    "h100-sxm": 3.95,
    "b200": 6.25,
    "l40s": 1.95,
}

_WORD_RE = re.compile(r"\w+")


def _pearson(xs: list[float], ys: list[float]) -> float | None:
    n = len(xs)
    if n < 2:
        return None
    mx = sum(xs) / n
    my = sum(ys) / n
    num = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    dx = math.sqrt(sum((x - mx) ** 2 for x in xs))
    dy = math.sqrt(sum((y - my) ** 2 for y in ys))
    if dx == 0.0 or dy == 0.0:
        return None
    return round(num / (dx * dy), 4)


def _average_ranks(values: list[float]) -> list[float]:
    indexed = sorted(enumerate(values), key=lambda kv: kv[1])
    ranks = [0.0] * len(values)
    i = 0
    while i < len(indexed):
        j = i
        while j + 1 < len(indexed) and indexed[j + 1][1] == indexed[i][1]:
            j += 1
        avg_rank = (i + j) / 2.0 + 1.0
        for k in range(i, j + 1):
            ranks[indexed[k][0]] = avg_rank
        i = j + 1
    return ranks


def _spearman(xs: list[float], ys: list[float]) -> float | None:
    if len(xs) < 2:
        return None
    return _pearson(_average_ranks(xs), _average_ranks(ys))


def _roc_auc(labels: list[bool], scores: list[float]) -> float | None:
    n_pos = sum(1 for y in labels if y)
    n_neg = len(labels) - n_pos
    if n_pos == 0 or n_neg == 0:
        return None
    ranks = _average_ranks(scores)
    pos_rank_sum = sum(r for r, y in zip(ranks, labels) if y)
    auc = (pos_rank_sum - n_pos * (n_pos + 1) / 2.0) / (n_pos * n_neg)
    return round(auc, 4)


def _binary_metrics(y_true: list[bool], y_pred: list[bool]) -> dict:
    tp = sum(1 for t, p in zip(y_true, y_pred) if t and p)
    fp = sum(1 for t, p in zip(y_true, y_pred) if not t and p)
    tn = sum(1 for t, p in zip(y_true, y_pred) if not t and not p)
    fn = sum(1 for t, p in zip(y_true, y_pred) if t and not p)
    n = len(y_true)
    acc = (tp + tn) / n if n else 0.0
    prec = tp / (tp + fp) if (tp + fp) else 0.0
    rec = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = (2 * prec * rec / (prec + rec)) if (prec + rec) else 0.0
    p_yes_true = (tp + fn) / n if n else 0.0
    p_yes_pred = (tp + fp) / n if n else 0.0
    p_exp = p_yes_true * p_yes_pred + (1.0 - p_yes_true) * (1.0 - p_yes_pred)
    kappa = (acc - p_exp) / (1.0 - p_exp) if (1.0 - p_exp) > 1e-12 else 0.0
    return {
        "n": n,
        "tp": tp,
        "fp": fp,
        "tn": tn,
        "fn": fn,
        "agreement": round(acc, 4),
        "precision": round(prec, 4),
        "recall": round(rec, 4),
        "f1": round(f1, 4),
        "cohen_kappa": round(kappa, 4),
        "cascade_keep_rate": round(p_yes_true, 4),
        "quail_keep_rate": round(p_yes_pred, 4),
    }


def _token_f1(pred: str, ref: str) -> tuple[float, float, float]:
    pred_counts = collections.Counter(_WORD_RE.findall(pred.lower()))
    ref_counts = collections.Counter(_WORD_RE.findall(ref.lower()))
    p_total = sum(pred_counts.values())
    r_total = sum(ref_counts.values())
    if p_total == 0 or r_total == 0:
        return 0.0, 0.0, 0.0
    overlap = sum((pred_counts & ref_counts).values())
    prec = overlap / p_total
    rec = overlap / r_total
    f1 = (2 * prec * rec / (prec + rec)) if (prec + rec) else 0.0
    return prec, rec, f1


def extract_quail_totals(report: dict, *, device: str, gpus: int) -> dict:
    """Summarize wall time, boot time, tokens, and estimated USD cost from result.report."""
    if not report:
        return {}
    if "wall_s" in report:
        wall_s = float(report.get("wall_s", 0.0))
        boot_s = float(report.get("boot_s", 0.0))
        fresh_tokens = int(report.get("fresh_tokens", 0) or 0)
        cached_tokens = int(report.get("cached_tokens", 0) or 0)
        usd = report.get("usd_per_query")
        regions = 1
    elif isinstance(report.get("regions"), list) and report["regions"]:
        regs = [r for r in report["regions"] if isinstance(r, dict)]
        wall_s = sum(float(r.get("wall_s", 0.0)) for r in regs)
        boot_s = sum(float(r.get("boot_s", 0.0)) for r in regs)
        fresh_tokens = sum(int(r.get("fresh_tokens", 0) or 0) for r in regs)
        cached_tokens = sum(int(r.get("cached_tokens", 0) or 0) for r in regs)
        usd_vals = [float(r["usd_per_query"]) for r in regs if isinstance(r.get("usd_per_query"), (int, float))]
        usd = sum(usd_vals) if usd_vals else None
        regions = len(regs)
    else:
        return {}

    rate_hr = GPU_USD_PER_HOUR.get(device, 3.95) * gpus
    est_usd = float(usd) if isinstance(usd, (int, float)) and usd > 0 else (wall_s / 3600.0) * rate_hr
    return {
        "regions": regions,
        "wall_s": round(wall_s, 3),
        "boot_s": round(boot_s, 3),
        "fresh_tokens": fresh_tokens,
        "cached_tokens": cached_tokens,
        "gpu_usd_per_hour": round(rate_hr, 2),
        "est_query_usd": round(est_usd, 4),
    }


def compute_cost_per_million(input_rows: int, quail_totals: dict) -> dict:
    """Project throughput, GPU-hours, and USD cost per 1,000,000 pages."""
    wall_s = float(quail_totals.get("wall_s", 0.0) or 0.0)
    est_usd = float(quail_totals.get("est_query_usd", 0.0) or 0.0)
    if input_rows <= 0 or wall_s <= 0.0:
        return {}
    docs_per_sec = input_rows / wall_s
    gpu_hours_per_1m = (1_000_000.0 / docs_per_sec) / 3600.0
    usd_per_1m = (est_usd / input_rows) * 1_000_000.0
    return {
        "input_rows": input_rows,
        "docs_per_sec": round(docs_per_sec, 3),
        "sec_per_1k_docs": round((wall_s / input_rows) * 1000.0, 2),
        "gpu_hours_per_1m_docs": round(gpu_hours_per_1m, 2),
        "usd_per_1m_docs": round(usd_per_1m, 2),
    }


def analyze_curation_run(
    input_rows: list[dict],
    output_rows: list[dict],
    *,
    query_mode: str,
    quail_totals: dict,
) -> dict:
    """Compute agreement, per-stage breakdown, score correlation, extraction, and cost stats."""
    out_by_id = {row["doc_id"]: row for row in output_rows}
    evaluated: list[dict] = []

    for inp in input_rows:
        doc_id = inp["doc_id"]
        out = out_by_id.get(doc_id)
        if query_mode == "filter":
            quail_keep = bool(out["quail_keep"]) if out and out.get("quail_keep") is not None else False
            quail_score = (
                float(out["quail_score"]) if out and out.get("quail_score") is not None else None
            )
            clean_text = None
        else:
            quail_keep = out is not None
            quail_score = None
            clean_text = str(out.get("clean_text") or "") if out is not None else None

        evaluated.append({
            "doc_id": doc_id,
            "cascade_kept": bool(inp["cascade_kept"]),
            "cascade_stage": str(inp["cascade_stage"]),
            "fasttext_score": inp.get("fasttext_score"),
            "pooled_prob": inp.get("pooled_prob"),
            "modernbert_prob": inp.get("modernbert_prob"),
            "plain_text": inp.get("plain_text", ""),
            "plain_text_chars": int(inp.get("plain_text_chars", 0) or 0),
            "quail_keep": quail_keep,
            "quail_score": quail_score,
            "clean_text": clean_text,
        })

    y_true = [r["cascade_kept"] for r in evaluated]
    y_pred = [r["quail_keep"] for r in evaluated]
    overall = _binary_metrics(y_true, y_pred)

    # Also compute agreement on fastText survivors only (where pooled + ModernBERT ran).
    ft_surv = [r for r in evaluated if r["cascade_stage"] != "fasttext_drop"]
    fasttext_survivors_agreement = (
        _binary_metrics([r["cascade_kept"] for r in ft_surv], [r["quail_keep"] for r in ft_surv])
        if ft_surv
        else None
    )

    by_stage: list[dict] = []
    for stage in CASCADE_STAGE_ORDER:
        sub = [r for r in evaluated if r["cascade_stage"] == stage]
        if not sub:
            continue
        cascade_expected = sub[0]["cascade_kept"]
        q_keep = sum(1 for r in sub if r["quail_keep"])
        agree = sum(1 for r in sub if r["quail_keep"] == cascade_expected)
        scores = [r["quail_score"] for r in sub if r["quail_score"] is not None]
        pooled_vals = [float(r["pooled_prob"]) for r in sub if r["pooled_prob"] is not None]
        mb_vals = [float(r["modernbert_prob"]) for r in sub if r["modernbert_prob"] is not None]
        by_stage.append({
            "cascade_stage": stage,
            "cascade_decision": "keep" if cascade_expected else "drop",
            "docs": len(sub),
            "quail_kept": q_keep,
            "quail_keep_rate": round(q_keep / len(sub), 4),
            "agreement_with_cascade": round(agree / len(sub), 4),
            "mean_quail_score": round(sum(scores) / len(scores), 4) if scores else None,
            "mean_pooled_prob": round(sum(pooled_vals) / len(pooled_vals), 4) if pooled_vals else None,
            "mean_modernbert_prob": round(sum(mb_vals) / len(mb_vals), 4) if mb_vals else None,
        })

    score_calibration = None
    scored = [r for r in evaluated if r["quail_score"] is not None]
    if scored:
        mb_pairs = [
            (r["quail_score"], float(r["modernbert_prob"]))
            for r in scored
            if r["modernbert_prob"] is not None
        ]
        pooled_pairs = [
            (r["quail_score"], float(r["pooled_prob"]))
            for r in scored
            if r["pooled_prob"] is not None
        ]
        # Threshold sweep on AI.SCORE to find best F1 vs cascade_kept.
        best_f1 = -1.0
        best_thresh = 0.5
        best_acc = 0.0
        for step in range(5, 96, 5):
            th = step / 100.0
            m = _binary_metrics(
                [r["cascade_kept"] for r in scored],
                [r["quail_score"] >= th for r in scored],
            )
            if m["f1"] > best_f1:
                best_f1 = m["f1"]
                best_thresh = th
                best_acc = m["agreement"]

        # Score decile / quintile calibration buckets.
        buckets: list[dict] = []
        edges = [0.0, 0.1, 0.3, 0.5, 0.7, 0.9, 1.0001]
        for lo, hi in zip(edges[:-1], edges[1:]):
            sub = [r for r in scored if lo <= r["quail_score"] < hi]
            if not sub:
                continue
            c_kept = sum(1 for r in sub if r["cascade_kept"])
            mb_sub = [float(r["modernbert_prob"]) for r in sub if r["modernbert_prob"] is not None]
            buckets.append({
                "quail_score_bucket": f"[{lo:.1f}, {min(hi, 1.0):.1f})",
                "docs": len(sub),
                "cascade_keep_rate": round(c_kept / len(sub), 4),
                "mean_modernbert_prob": round(sum(mb_sub) / len(mb_sub), 4) if mb_sub else None,
            })

        score_calibration = {
            "scored_docs": len(scored),
            "roc_auc_vs_cascade_kept": _roc_auc(
                [r["cascade_kept"] for r in scored],
                [r["quail_score"] for r in scored],
            ),
            "vs_modernbert_prob": {
                "n": len(mb_pairs),
                "spearman_rho": _spearman([a for a, _ in mb_pairs], [b for _, b in mb_pairs]),
                "pearson_r": _pearson([a for a, _ in mb_pairs], [b for _, b in mb_pairs]),
            },
            "vs_pooled_prob": {
                "n": len(pooled_pairs),
                "spearman_rho": _spearman([a for a, _ in pooled_pairs], [b for _, b in pooled_pairs]),
                "pearson_r": _pearson([a for a, _ in pooled_pairs], [b for _, b in pooled_pairs]),
            },
            "best_threshold_f1": {
                "threshold": best_thresh,
                "f1": best_f1,
                "agreement": best_acc,
            },
            "calibration_buckets": buckets,
        }

    extraction_stats = None
    if query_mode != "filter":
        kept_rows = [r for r in evaluated if r["quail_keep"]]
        if kept_rows:
            non_empty = [r for r in kept_rows if (r["clean_text"] or "").strip()]
            char_lens = [len((r["clean_text"] or "").strip()) for r in non_empty]
            word_lens = [len(_WORD_RE.findall(r["clean_text"] or "")) for r in non_empty]
            ref_char_lens = [len(r["plain_text"]) for r in non_empty]
            precs, recs, f1s = [], [], []
            for r in non_empty:
                p, rc, f = _token_f1(r["clean_text"] or "", r["plain_text"])
                precs.append(p)
                recs.append(rc)
                f1s.append(f)
            extraction_stats = {
                "quail_kept_docs": len(kept_rows),
                "non_empty_extractions": len(non_empty),
                "empty_extractions": len(kept_rows) - len(non_empty),
                "mean_clean_chars": round(sum(char_lens) / len(char_lens), 1) if char_lens else 0.0,
                "median_clean_chars": round(float(median(char_lens)), 1) if char_lens else 0.0,
                "mean_clean_words": round(sum(word_lens) / len(word_lens), 1) if word_lens else 0.0,
                "median_clean_words": round(float(median(word_lens)), 1) if word_lens else 0.0,
                "mean_resiliparse_chars": (
                    round(sum(ref_char_lens) / len(ref_char_lens), 1) if ref_char_lens else 0.0
                ),
                "vs_resiliparse_token_precision": (
                    round(sum(precs) / len(precs), 4) if precs else 0.0
                ),
                "vs_resiliparse_token_recall": (
                    round(sum(recs) / len(recs), 4) if recs else 0.0
                ),
                "vs_resiliparse_token_f1": (
                    round(sum(f1s) / len(f1s), 4) if f1s else 0.0
                ),
            }

    return {
        "overall_agreement": overall,
        "fasttext_survivors_agreement": fasttext_survivors_agreement,
        "by_cascade_stage": by_stage,
        "score_calibration": score_calibration,
        "extraction_stats": extraction_stats,
        "cost_per_million": compute_cost_per_million(len(input_rows), quail_totals),
    }
