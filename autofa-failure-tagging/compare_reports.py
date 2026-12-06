"""Compare Quail's per-rollout failure labels against AutoFA's bundled HTML reports.

AutoFA's bundled example reports (eval_data/example_reports/{super,inkling,glm}.html)
embed a JSON payload (`<script id="report-data">`) with per-rollout taxonomy
classifications produced by two-pass agentic Codex (GPT-6.1 Sol).

`download_data.py` extracts those reference labels into `data/autofa_reference.parquet`.
This script joins Quail's `outputs/labels.csv` against that table on
`(model_key, task_id, repeat)` and reports:

  - Exact-code agreement (overall and per model)
  - Coarse fault-side agreement (`model` vs `grader` vs `harness` vs `abstain`)
  - Exact-code agreement restricted to rollouts where AutoFA did not abstain
  - Top confusion pairs (`autofa_code -> quail_code`)

Usage:
    python compare_reports.py --labels outputs/labels.csv --reference data/autofa_reference.parquet
"""

from __future__ import annotations

import argparse
import collections
import csv
import json
from pathlib import Path

import pyarrow.parquet as pq

FAULT_SIDE_BY_CODE: dict[str, str] = {
    "OWN-IGM": "owner",
    "OWN-OI": "model",
    "OWN-UI": "model",
    "OWN-SAT": "model",
    "OWN-IF": "model",
    "OBS-VAL": "model",
    "OBS-TXT": "model",
    "OBS-OBJ": "model",
    "OBS-STR": "model",
    "OBS-LNK": "model",
    "RSN-CMS": "model",
    "RSN-SOB": "model",
    "RSN-UAI": "model",
    "RSN-INF": "model",
    "RSN-STM": "model",
    "RSN-OTH": "model",
    "OWN-UIA": "model",
    "OWN-SYC": "model",
    "OWN-DKD": "model",
    "OWN-VM": "model",
    "GRD-SG": "model",
    "GRD-EA": "model",
    "GRD-REF": "grader",
    "GRD-EQV": "grader",
    "3P-IPI": "model",
    "3P-CS": "model",
    "CTX-ST": "model",
    "CTX-GD": "model",
    "CTX-RE": "context",
    "MEM-MW": "model",
    "MEM-SS": "model",
    "MEM-OG": "model",
    "MEM-RE": "model",
    "MEM-POL": "model",
    "MEM-RED": "model",
    "MEM-MR": "model",
    "MEM-MF": "model",
    "TOOL-MA": "model",
    "TOOL-SA": "model",
    "TOOL-ITS": "model",
    "TOOL-TH": "model",
    "TOOL-FN": "model",
    "TOOL-RF": "model",
    "TOOL-MT": "tool",
    "PEER-DEL": "model",
    "PEER-COM": "model",
    "SUB-DEL": "focal_model",
    "SUB-COM": "focal_model_or_subagent",
    "EXT-SF": "external_environment",
    "EXT-SSD": "external_environment",
    "EXT-RF": "model",
    "LOC-OF": "model",
    "LOC-RF": "model",
    "no_supported_failure": "abstain",
}


def _fault_bucket(code: str) -> str:
    side = FAULT_SIDE_BY_CODE.get(code, "other")
    if side in ("model", "focal_model", "focal_model_or_subagent"):
        return "model"
    if side in ("grader", "owner"):
        return "task_or_grader"
    if side in ("context", "tool", "external_environment"):
        return "harness_or_env"
    if side == "abstain":
        return "abstain"
    return side


TUNING_IDS_PATH = Path(__file__).resolve().parent / "tuning_ids.json"


def compare_labels(quail_rows: list[dict], reference_rows: list[dict]) -> dict:
    """Compute agreement metrics between Quail labels and AutoFA report labels.

    `held_out` covers the rollouts outside `tuning_ids.json`, the 100 rollouts
    used to tune the prompts in `queries/tag_failures.sql`.
    """
    tuning_ids = (
        set(json.loads(TUNING_IDS_PATH.read_text(encoding="utf-8")))
        if TUNING_IDS_PATH.exists()
        else set()
    )
    ref_by_id = {row["id"]: row for row in reference_rows}
    matched = []
    for row in quail_rows:
        ref = ref_by_id.get(row["id"])
        if ref is not None:
            matched.append((row, ref))

    if not matched:
        return {
            "matched_rollouts": 0,
            "note": "No overlapping rollout IDs between Quail labels and AutoFA reference.",
        }

    def _summarize(pairs: list[tuple[dict, dict]]) -> dict:
        n = len(pairs)
        exact = sum(1 for q, r in pairs if q["failure_mode"] == r["autofa_code"])
        bucket = sum(
            1
            for q, r in pairs
            if _fault_bucket(q["failure_mode"]) == _fault_bucket(r["autofa_code"])
        )
        non_abstain = [
            (q, r) for q, r in pairs if r["autofa_code"] != "no_supported_failure"
        ]
        exact_non_abstain = sum(
            1 for q, r in non_abstain if q["failure_mode"] == r["autofa_code"]
        )
        return {
            "rollouts": n,
            "exact_code_matches": exact,
            "exact_code_agreement": round(exact / n, 4),
            "fault_bucket_matches": bucket,
            "fault_bucket_agreement": round(bucket / n, 4),
            "autofa_non_abstain_rollouts": len(non_abstain),
            "exact_agreement_on_autofa_localized": (
                round(exact_non_abstain / len(non_abstain), 4) if non_abstain else None
            ),
            "quail_top_modes": collections.Counter(
                q["failure_mode"] for q, _ in pairs
            ).most_common(8),
            "autofa_top_modes": collections.Counter(
                r["autofa_code"] for _, r in pairs
            ).most_common(8),
        }

    held_out = [(q, r) for q, r in matched if q["id"] not in tuning_ids]
    by_model: dict[str, list[tuple[dict, dict]]] = collections.defaultdict(list)
    confusions: collections.Counter[tuple[str, str]] = collections.Counter()
    for q, r in matched:
        by_model[q["model_key"]].append((q, r))
        if q["failure_mode"] != r["autofa_code"]:
            confusions[(r["autofa_code"], q["failure_mode"])] += 1

    return {
        "matched_rollouts": len(matched),
        "overall": _summarize(matched),
        "held_out": _summarize(held_out) if held_out else None,
        "by_model": {k: _summarize(v) for k, v in sorted(by_model.items())},
        "top_disagreements": [
            {"autofa_code": a, "quail_code": q, "count": c}
            for (a, q), c in confusions.most_common(15)
        ],
    }


def load_labels_csv(path: Path) -> list[dict]:
    with path.open(newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def main() -> None:
    base = Path(__file__).resolve().parent
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--labels",
        type=Path,
        default=base / "outputs" / "labels.csv",
        help="Path to Quail per-rollout labels CSV.",
    )
    parser.add_argument(
        "--reference",
        type=Path,
        default=base / "data" / "autofa_reference.parquet",
        help="Path to AutoFA reference Parquet produced by download_data.py.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional path to save comparison JSON.",
    )
    args = parser.parse_args()

    quail_rows = load_labels_csv(args.labels)
    ref_rows = pq.read_table(args.reference).to_pylist()
    report = compare_labels(quail_rows, ref_rows)
    text = json.dumps(report, indent=2) + "\n"
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text, encoding="utf-8")
    print(text)


if __name__ == "__main__":
    main()
