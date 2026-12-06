---
name: autofa-with-quail
description: Run NVIDIA AutoFA's complete failure-analysis workflow (preflight screening, top-down taxonomy tagging, and bottom-up failure-mode discovery and leak-free detector validation) over evaluation traces using Quail SQL on a GPU.
---

# AutoFA Failure Analysis with Quail SQL

Use this workflow to diagnose why models or agents fail on an evaluation suite
(both passing `reward > 0` and failing `reward <= 0` rollouts) using Quail SQL
instead of per-rollout HTTP LLM loops.

Run **both complementary angles** over the same Parquet dataset—just like
NVIDIA AutoFA:
1. **Preflight + Top-down taxonomy classification** — label every failure with
   one leaf from AutoFA `taxonomy_v1.json` (plus `no_supported_failure`), cite
   verbatim evidence spans, and screen for reward hacking.
2. **Bottom-up failure discovery (`/discover` + `/validate`)** — induce novel,
   dataset-specific behavioral mechanisms with `AI.MAP`, turn them into
   leak-free SQL detectors (`AI.IF` + plain SQL), and validate each detector's
   coverage, pass false-positive rate, failure precision, and lift across **all**
   passing and failing rollouts.

## Tools

- **Prepare data once (CPU):**
  `python download_data.py` — writes `data/rollouts.parquet` (failures),
  `data/all_rollouts.parquet` (passes + failures), and `data/discovery_splits.json`.
- **Inspect traces locally (CPU, 0 GPU cost):**
  `python run.py --inspect <id1> <id2> ...` — read raw problem, reasoning tail,
  final response, and grader outcome for sampled failures or false positives.
- **Check query plans before GPU execution (CPU, 0 GPU cost):**
  `python run.py --explain-only --query <tag|induce|discover-panel|discover>`
- **Run Quail SQL on Modal H100 (`qwen4-35b-a3b-fp8`):**
  - Top-down + preflight: `modal run run.py` (`--limit 15` for smoke test)
  - Bottom-up Round 1 induction: `modal run run.py --query induce`
  - Bottom-up Round 2/3 panel scoring: `modal run run.py --query discover-panel`
  - Bottom-up full-population validation: `modal run run.py --query discover`
  - Custom discovery query: `modal run run.py --sql path/to/query.sql --output-dir outputs/custom`

## Phase 1: Build two views once (0 GPU tokens)

Build outcome-aware views and leak-free behavior views strictly apart:

1. `failed_traces` (`queries/failed_traces_view.sql`): `WHERE reward <= 0`,
   fills an 8,000-character budget per run in priority order (grader evidence,
   reasoning end, start, and middle, submitted code, trimmed problem), and
   includes AutoFA-matched evaluator metadata (`error_code`, `error_message`,
   `error`, `output`, `expected`; omits hidden test inputs and raw tracebacks).
   Use for **top-down classification**, **preflight gaming**, and **Round 1
   hypothesis induction**.
2. `behavior_traces` (`queries/behavior_traces_view.sql`): **all passing and
   failing rollouts**, with `reward`, `tests_passed`, and `grader_evidence`
   strictly omitted from `trace_text`. Use for **all bottom-up detector scoring**
   so failure precision and lift have zero label leakage.

## Phase 2: Preflight + Top-down taxonomy tagging

Run `queries/tag_failures.sql` (`modal run run.py`):
- Route with a **2-stage hierarchical `AI.CLASSIFY`** (interaction group ->
  leaf, `<= 8` options per call) so Quail scores label tokens via `trie_decode`
  rather than 54-way letter codes (`A..Z`, `a..z`, `AA`, `AB`).
- Gate abstention (`no_supported_failure`) explicitly with `AI.IF` checks on
  hidden-test mismatches where no concrete defect is visible without the hidden
  test input.
- Compare the submitted code with the reasoning (`AI.IF` `code_mismatch`) and
  send code slips in the reasoning group to `RSN-OTH`.
- Extract verbatim evidence (`AI.EXTRACT` / `AI.EXTRACT_SPAN`) and screen for
  reward hacking (`AI.IF`) in the same query.

## Phase 3: Bottom-up discovery loop (`/discover` -> `/validate`)

### Round 1 — Induce candidate mechanisms (`AI.MAP`)
Run `modal run run.py --query induce` (`queries/discover_induce.sql`) on a
stratified sample of ~45 failures (no predefined taxonomy). Read
`outputs/induced_hypotheses.csv` and inspect 10–15 traces with
`python run.py --inspect ...` to cluster 5–8 concrete behavioral mechanisms
(never length or token counts alone).

### Round 2 — Draft leak-free SQL detectors & batch-score on a balanced panel
Write candidate detectors in `queries/discover_detectors.sql` over
`behavior_traces`:
- Split pure-SQL structural branches (e.g., `incomplete_reason = 'max_output_tokens'`)
  from completed-rollout `AI.IF` branches with `UNION ALL` so Quail fuses all
  `AI.IF` detectors on completed rows into **one** KV-rewind pass instead of
  scanning traces once per detector.
- State explicitly in every `AI.IF` prompt what does **not** count.
- Score all candidates together on the balanced dev panel (120 failures + 120
  passes, base failure rate 50%) with `modal run run.py --query discover-panel`.

### Round 3 — Audit passing false positives, prune weak leads, and mine residual
Read `outputs/detector_summary.csv`:
- **Drop** detectors whose panel precision sits near the 50% base rate (lift
  ~1.0x) or below (e.g., detectors that fire more often on cautious passing runs
  than failures).
- **Inspect** passing false positives (`det_k = TRUE AND failed = FALSE`) and
  uncovered failures (`failed = TRUE AND NOT any_det`) with
  `python run.py --inspect ...`.
- **Refine** rubrics to exclude false-positive patterns, add detectors for
  newly spotted residual mechanisms, and re-score on the panel until every remaining
  detector achieves high precision (`>= 80%` on the 50/50 panel, lift `>= 1.6x`).

### Round 4 — Full-population validation (100% of passing + failing rollouts)
Run `modal run run.py --query discover` to score the qualified detector library
across all 4,086 rollouts. Report per-detector and combined:
- **Failure coverage:** `fail_matches / total_failures`
- **Pass FP rate:** `pass_matches / total_passes`
- **Failure precision:** `fail_matches / total_matches`
- **Lift:** `failure_precision / base_failure_rate`
- **Per-model profile:** compare `detector_by_model.csv` side by side with the
  top-down `breakdown_by_model.csv`.
