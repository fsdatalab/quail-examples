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
| Load & bound failed rollouts (`reward <= 0`) | `autofa classify --input <dir>` imports NeMo Gym / Harbor logs into normalized trace tables and extracts evaluator metadata (`_EVALUATOR_METADATA_KEYS`) | `download_data.py` stores structured rollout columns, reasoning digest stats, and AutoFA-matched evaluator metadata in `data/rollouts.parquet`; `queries/failed_traces_view.sql` filters `WHERE r.reward <= 0` and builds bounded `trace_text` in plain SQL |
| Top-down taxonomy tagging (`taxonomy_v1.json`) | Two-pass HTTP or agentic LLM judge selecting one leaf code or `no_supported_failure` | Two-stage hierarchical `AI.CLASSIFY` (interaction group -> leaf code, `<= 8` options per call so Quail uses trie decoding instead of 54-way letter codes) + `AI.IF` hidden-test evidence verification over all 53 `taxonomy_v1` leaves + `no_supported_failure` |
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
`reasoning_mid`, `reasoning_tail`, `reasoning_chars`, `reasoning_code_blocks`,
`reasoning_ready_cues`, `reasoning_tail_unique_ratio`, `final_response`,
`grader_evidence`) and assembled into a bounded `trace_text` by
`queries/failed_traces_view.sql` using plain SQL `LEFT`/`RIGHT`/`CONCAT`.
Keeping opening, midpoint, and closing excerpts of long reasoning traces (up to
1.2M characters in `glm` when generation hits `max_output_tokens`) plus factual
reasoning-digest counts preserves both problem framing and repeated drafts or
terminal loops while matching AutoFA's evaluator metadata contract
(`error_code`, `error_message`, `error`, `output`, `expected`).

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

## Results

Measured on Modal using `modal run run.py` with `qwen3.8-27b-fp8` on 1x H100 SXM
(`quail-engine==0.2.0` with upstream H100 warmup fixes `#325`/`#332`). Full
artifacts from the 581-rollout run are committed in [`results/`](./results).

### Runtime & throughput ([`results/metrics.json`](./results/metrics.json))

| Quail model | GPU | Rollouts | `wall_s` | `boot_s` | Fresh tokens | Est. GPU cost |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `qwen3.8-27b-fp8` | 1x H100 SXM (Modal) | 581 | 748.8 s | 52.5 s | 12,555,010 | $0.82 |

- **Execution profile:** 3 Quail model regions (Stage 1 interaction-group
  classification, Stage 2 rare-subgroup check, and Stage 2 guarded leaf
  classification + `AI.IF` evidence checks + `AI.EXTRACT` / `AI.EXTRACT_SPAN` +
  gaming screen). Total `total_wall_s=808.3 s` end-to-end including `52.5 s`
  cold boot with cached weights and kernels.
- **Cost:** `$0.8214` query GPU cost at `$3.9492/hr` on H100 SXM (`wall_s=748.8 s`,
  excluding `52.5 s` boot; ~$0.89 including boot).
- **Evidence extraction:** Non-empty verbatim evidence extracted on 560/581
  rollouts (96.4%) with exact `[start, end)` character spans located on 571/581.
- **Gaming screen (`AI.IF`):** 0 of 581 rollouts flagged (0.0%).

### Failure-mode breakdown per model ([`results/breakdown_by_model.csv`](./results/breakdown_by_model.csv))

Top failure modes per model from `qwen3.8-27b-fp8` on H100 SXM (matching
AutoFA's top-mode ranking for every model):

| Model key | Evaluated model | Top failure modes (count, share of model failures) | Gaming flagged |
| --- | --- | --- | ---: |
| `glm` (264) | `glm-5.3-flash` | `CTX-ST` 145 (54.9%), `no_supported_failure` 64 (24.2%), `RSN-INF` 22 (8.3%), `GRD-EQV` 18 (6.8%), `RSN-OTH` 10 (3.8%), `GRD-REF` 3 (1.1%) | 0 |
| `inkling` (160) | `inkling-small-bf16-8cc5877b` | `RSN-INF` 73 (45.6%), `no_supported_failure` 45 (28.1%), `GRD-EQV` 20 (12.5%), `OWN-SAT` 6 (3.8%), `RSN-OTH` 6 (3.8%), `RSN-UAI` 6 (3.8%) | 0 |
| `super` (157) | `NVIDIA-Nemotron-3.5-Super-VL-120B-A12B-BF16` | `RSN-INF` 75 (47.8%), `OWN-SAT` 25 (15.9%), `no_supported_failure` 24 (15.3%), `GRD-EQV` 19 (12.1%), `RSN-OTH` 5 (3.2%), `RSN-UAI` 4 (2.5%) | 0 |

### Agreement vs AutoFA bundled reports ([`results/comparison_vs_autofa.json`](./results/comparison_vs_autofa.json))

| Scope | Matched rollouts | Exact-code agreement (54-way) | Fault-bucket agreement | Exact agreement (AutoFA localized) | Quail / AutoFA abstains |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Full (`qwen3.8-27b-fp8`)** | **581** | **61.1%** (355/581) | **80.5%** (468/581) | **62.4%** (261/418) | **133 / 163** |
| `glm` | 264 | 64.4% (170/264) | 75.4% (199/264) | 73.8% (118/160) | 64 / 104 |
| `inkling` | 160 | 56.9% (91/160) | 82.5% (132/160) | 50.8% (63/124) | 45 / 36 |
| `super` | 157 | 59.9% (94/157) | 87.3% (137/157) | 59.7% (80/134) | 24 / 23 |
| Held-out split (unseen during tuning) | 481 | 58.2% (280/481) | 79.6% (383/481) | 60.1% (208/346) | 103 / 135 |

Remaining disagreement patterns between AutoFA's two-pass agentic Codex
(`gpt-6.1-sol`) reports and `qwen3.8-27b-fp8` over bounded traces:

- `no_supported_failure -> CTX-ST` (48) and `CTX-ST -> no_supported_failure`
  (10): Borderline `glm` `max_output_tokens` traces where AutoFA itself splits
  similar long or repetitive reasoning traces between context stalling
  (`CTX-ST`) and abstention (`no_supported_failure`).
- `RSN-OTH -> RSN-INF` (37), `RSN-SOB -> RSN-INF` (14), and
  `RSN-UAI -> RSN-INF` (9): Fine-grained distinctions within the `model`
  reasoning bucket (these still agree on coarse fault bucket, contributing to
  80.5% fault-bucket agreement).
- `no_supported_failure -> RSN-INF` (16) and `RSN-INF -> no_supported_failure`
  (11): Hidden-test failures where deciding whether a visible code defect is
  proven without the hidden test input is genuinely ambiguous.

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
