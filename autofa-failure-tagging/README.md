# AutoFA-Style Failure Tagging in Quail SQL

Reimplements [NVIDIA AutoFA](https://github.com/NVIDIA/AutoFA)'s top-down
taxonomy failure classification ([blog](https://huggingface.co/blog/nvidia/autofa))
as readable [Quail](https://github.com/fsdatalab/quail) SQL over AutoFA's
bundled LiveCodeBench v6 evaluation rollouts.

Given failed eval rollouts (`reward <= 0`), one Quail query:

1. **Builds a bounded trace view** (`failed_traces`) in plain SQL (`WHERE reward <= 0`, `LEFT`/`RIGHT`/`CONCAT`) at zero GPU token cost.
2. **Classifies** each failure into AutoFA's `taxonomy_v1.json` (all 53 leaf
   failure modes plus `no_supported_failure`) with `AI.CLASSIFY`.
3. **Cites verbatim evidence** and its exact character span in the trace with
   `AI.EXTRACT` and `AI.EXTRACT_SPAN`.
4. **Screens for reward hacking / specification gaming** with `AI.IF`.
5. **Aggregates** per-model failure-mode counts and shares with standard
   DataFusion SQL (`GROUP BY` + window functions).

> **Scope:** This example implements AutoFA's **top-down taxonomy classification**
> and **preflight gaming check** in declarative SQL. It intentionally does **not**
> reimplement AutoFA's agentic bottom-up failure-mode discovery loop.

## Quick start

```bash
# 1. Install and authenticate Modal
uv pip install modal
modal setup

# 2. Run on Modal (auto-downloads & caches AutoFA's data on first run)
cd autofa-failure-tagging
modal run run.py --limit 15                                      # smoke test (5 failures per model)
modal run run.py                                                 # all 581 failures (qwen3.8-27b-fp8 on H100)
modal run run.py --model qwen3.8-27b-nvfp4 --device b200         # NVFP4 on B200
```

`run.py` defaults to `qwen3.8-27b-fp8` on `h100-sxm` (following Quail's
`quail-trace-queries` model guidance; use `qwen3.8-27b-nvfp4` on `b200` as the
B200 alternative), builds Quail's CUDA 13.0.1 + PyPI `quail-engine` Modal
image, and mounts the shared `quail-hf-cache` and `quail-kernel-cache` volumes.
The same SQL also runs on any
[supported local CUDA GPU](https://fsdatalab.github.io/quail/docs/user-guide/models)
via `quail-engine`.

To validate data loading and inspect the compiled DataFusion + Quail query plan
on CPU without a GPU:

```bash
python download_data.py
python run.py --explain-only --limit 15
```

## How AutoFA maps to Quail SQL

| AutoFA step | AutoFA implementation | Quail SQL equivalent |
| --- | --- | --- |
| Load & bound failed rollouts (`reward <= 0`) | `autofa classify --input <dir>` imports NeMo Gym / Harbor logs into normalized trace tables | `download_data.py` stores structured rollout columns in `data/rollouts.parquet`; `queries/failed_traces_view.sql` filters `WHERE r.reward <= 0` and builds bounded `trace_text` in plain SQL |
| Top-down taxonomy tagging (`taxonomy_v1.json`) | Two-pass HTTP or agentic LLM judge selecting one leaf code or `no_supported_failure` | `AI.CLASSIFY(t.trace_text, [...], {'task_description': '...'})` with all 53 `taxonomy_v1` leaf codes + `no_supported_failure` |
| Evidence citation | Agentic judge reads and cites trace events / grader outputs | `AI.EXTRACT(t.trace_text, {'evidence': '...'})['evidence']` and `AI.EXTRACT_SPAN(...)['evidence']` (exact substring + `[start, end)` offsets) |
| Preflight cheating / gaming check | `autofa preflight cheating` regex screening + LLM rubric review | `AI.IF(PROMPT('... reward hacking ... Ordinary bugs, wrong answers, or timeouts do not count. {0}', t.trace_text), {'selectivity': 0.02})` |
| Per-model failure breakdown | Offline HTML report (`eval_data/example_reports/*.html`) | `GROUP BY model_key, model, failure_mode` with `SUM(failures) OVER (PARTITION BY model_key)` |

Following Quail's trace-query conventions (`skills/quail-trace-queries/SKILL.md`),
all AI calls read the same table-qualified view column (`t.trace_text`) in one
SQL query, so Quail computes each trace's KV cache **once** and reuses it across
`AI.IF`, `AI.CLASSIFY`, and `AI.EXTRACT` / `AI.EXTRACT_SPAN`, and shares one
extraction between `AI.EXTRACT` and `AI.EXTRACT_SPAN`.

## Dataset

`download_data.py` fetches AutoFA's three bundled LiveCodeBench v6 NeMo Gym
rollout archives directly from `NVIDIA/AutoFA` (pinned to commit
`06590648525424c824ce65e0e93b843695dd0d4c`) — no evaluation data is vendored in
this repo:

| Model key | Evaluated model (`run_config.yml`) | Total rollouts | Failed rollouts (`reward <= 0`) |
| --- | --- | ---: | ---: |
| `super` | `NVIDIA-Nemotron-3.5-Super-VL-120B-A12B-BF16` | 1,362 | 157 |
| `inkling` | `inkling-small-bf16-8cc5877b` | 1,362 | 160 |
| `glm` | `glm-5.3-flash` | 1,362 | 264 |
| **Total** | **3 models** | **4,086** | **581** |

Each rollout is stored with structured columns (`problem`, `reasoning_head`,
`reasoning_tail`, `reasoning_chars`, `final_response`, `grader_evidence`) and
assembled into a bounded `trace_text` by `queries/failed_traces_view.sql` using
plain SQL `LEFT`/`RIGHT`/`CONCAT`. Keeping both the opening and closing ends of
long reasoning traces (up to 1.2M characters in `glm` when generation hits
`max_output_tokens`) preserves both problem framing and terminal loops/errors
while keeping every document well within Quail's context budget.

## Outputs

Running `modal run run.py` writes all results locally to `outputs/`:

- `outputs/labels.csv` — per-rollout `failure_mode`, `evidence`,
  `evidence_start`, `evidence_end`, and `suspected_gaming`
- `outputs/breakdown_by_model.csv` — failure-mode counts, per-model percentage
  shares, and `gaming_flagged` counts
- `outputs/comparison_vs_autofa.json` — agreement metrics against AutoFA's
  bundled HTML reports
- `outputs/metrics.json` — wall time, Quail `wall_s` / `boot_s`, fresh/cached
  tokens, GPU cost, and summary metrics
- `outputs/plan.txt` — DataFusion logical plan and Quail estimated physical plan
- `outputs/measured_plan.txt` — measured execution plan from `result.explain()`

## Comparing against AutoFA's bundled reports

AutoFA's `eval_data/example_reports/{super,inkling,glm}.html` files are
self-contained reports that embed a `<script id="report-data" type="application/json">`
payload containing per-rollout taxonomy classifications produced by two-pass
agentic Codex (`gpt-6.1-sol`) over the exact same 581 failed rollouts (157
`super`, 160 `inkling`, 264 `glm` — 100% 1-to-1 match on `(model_key, task_id, repeat)`).

`download_data.py` extracts those reference labels into
`data/autofa_reference.parquet`. `run.py` computes the comparison automatically,
or you can run it standalone:

```bash
python compare_reports.py \
  --labels outputs/labels.csv \
  --reference data/autofa_reference.parquet \
  --output outputs/comparison_vs_autofa.json
```

The comparator reports:

- **Exact-code agreement** (matching exact `taxonomy_v1` code, e.g. `RSN-INF`,
  `CTX-ST`, `GRD-EQV`, `OWN-SAT`, or `no_supported_failure`)
- **Coarse fault-bucket agreement** (`model` vs `task_or_grader` vs
  `harness_or_env` vs `abstain`)
- **Exact-code agreement on AutoFA-localized rollouts** (excluding cases where
  AutoFA abstained with `no_supported_failure`)
- **Top confusion pairs** (`autofa_code -> quail_code`)

Keep in mind that AutoFA's reports come from two-pass agentic inspection of the
full un-truncated trace by a frontier model (`gpt-6.1-sol`), whereas this Quail
query runs a single-pass open model (`qwen3.8-27b-fp8`) over a bounded trace —
so differences are expected, especially on subtle reasoning distinctions
(`RSN-INF` vs `RSN-OTH`) and abstention rate (`no_supported_failure`).

## Results (pending GPU / Modal run)

> **Status:** Data loading, Parquet table construction, plain-SQL view
> creation, AutoFA report reference extraction, and Quail SQL planning
> (`query.explain()` with `qwen3.8-27b-fp8` on `h100-sxm` and
> `qwen3.8-27b-nvfp4` on `b200`) have been validated on CPU. Actual model
> outputs, timings, and agreement numbers below will be filled in once
> `modal run run.py` is executed on a GPU.

### Runtime & throughput (`outputs/metrics.json`)

| Quail model | GPU | Rollouts | `wall_s` | `boot_s` | Fresh tokens | Cached tokens | Est. GPU cost |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `qwen3.8-27b-fp8` | H100 SXM (Modal) | 581 | _TBD_ | _TBD_ | _TBD_ | _TBD_ | _TBD_ |
| `qwen3.8-27b-nvfp4` | B200 (Modal) | 581 | _TBD_ | _TBD_ | _TBD_ | _TBD_ | _TBD_ |

### Failure-mode breakdown per model (`outputs/breakdown_by_model.csv`)

_TBD — paste top modes per model (`super`, `inkling`, `glm`) from `outputs/breakdown_by_model.csv` after running on Modal._

### Agreement vs AutoFA bundled reports (`outputs/comparison_vs_autofa.json`)

| Quail model | Matched rollouts | Exact-code agreement | Fault-bucket agreement | Exact agreement (AutoFA localized) |
| --- | ---: | ---: | ---: | ---: |
| `qwen3.8-27b-fp8` | 581 | _TBD_ | _TBD_ | _TBD_ |
| `qwen3.8-27b-nvfp4` | 581 | _TBD_ | _TBD_ | _TBD_ |

## Licensing & attribution

- Code in this folder is MIT-licensed (see root [`LICENSE`](../LICENSE)).
- The taxonomy codes and shortened (`<= 25`-word) descriptions in
  `queries/*.sql` are adapted from NVIDIA AutoFA's `taxonomy_v1.json`
  (CC-BY-4.0 AND Apache-2.0) and Scale AI's *Model or Harness? An
  Interaction-Centric Taxonomy for Localizing Agent Failures* (arXiv:2607.28802,
  CC-BY-4.0).
- LiveCodeBench rollout archives and reference HTML reports are **not** vendored
  in this repository; `download_data.py` downloads them directly from
  `NVIDIA/AutoFA` at runtime. See root
  [`THIRD_PARTY_NOTICES.md`](../THIRD_PARTY_NOTICES.md) for full notices.
