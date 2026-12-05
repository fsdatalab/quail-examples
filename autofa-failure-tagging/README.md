# AutoFA-Style Failure Analysis in Quail SQL

Reimplements [NVIDIA AutoFA](https://github.com/NVIDIA/AutoFA)'s complete
failure-analysis workflow ([blog](https://huggingface.co/blog/nvidia/autofa)) in
[Quail](https://github.com/fsdatalab/quail) SQL over AutoFA's bundled
LiveCodeBench v6 evaluation rollouts (4,086 total rollouts: 3,505 passing and
581 failing across 3 models).

Like NVIDIA AutoFA, this tutorial analyzes evaluation failures from **two
complementary angles** on the same Parquet dataset—plus a ready-to-use agent
skill ([`SKILL.md`](./SKILL.md)) so Claude Code, Codex, or Cursor can drive the
loop directly with Quail SQL:

1. **Stage 0 — Ingest once, build two SQL views (`0` GPU tokens):**
   - `failed_traces` (`queries/failed_traces_view.sql`): the 581 failed rollouts
     (`reward <= 0`) with AutoFA-matched evaluator metadata (`error_code`,
     `error_message`, `error`, `output`, `expected`).
   - `behavior_traces` (`queries/behavior_traces_view.sql`): **all 4,086
     passing and failing rollouts**, strictly omitting `reward`,
     `tests_passed`, and `grader_evidence` so bottom-up detectors are scored
     with **zero label leakage**.
2. **Stage 1 — Preflight gaming screen (`AI.IF`):** Flags reward hacking or
   hardcoding sample outputs without solving the task.
3. **Stage 2 — Top-down taxonomy classification (`queries/tag_failures.sql`):**
   Labels every failure into AutoFA's `taxonomy_v1.json` (all 53 leaf codes plus
   `no_supported_failure`) using two-stage hierarchical `AI.CLASSIFY` + `AI.IF`
   evidence verification, cites verbatim evidence (`AI.EXTRACT` /
   `AI.EXTRACT_SPAN`), and aggregates per model (`GROUP BY`).
4. **Stage 3 — Bottom-up failure discovery & leak-free validation
   (`queries/discover_induce.sql` -> `queries/discover_detectors.sql`):**
   Induces novel behavioral mechanisms with `AI.MAP` (no fixed taxonomy), turns
   them into reusable leak-free SQL detectors (`AI.IF` + plain SQL), prunes weak
   leads on a balanced passing/failing panel, and validates the qualified library
   across **all 4,086 rollouts** for coverage, pass false-positive rate, failure
   precision, and lift.

## Quick start

```bash
# 1. Install and authenticate Modal
uv pip install modal
modal setup

# 2. Top-down taxonomy tagging + preflight gaming screen (581 failures)
cd autofa-failure-tagging
modal run run.py --limit 15                                      # smoke test (5 failures per model)
modal run run.py                                                 # all 581 failures (qwen3.8-27b-fp8 on H100)

# 3. Bottom-up discovery & leak-free validation (all 4,086 passing + failing rollouts)
modal run run.py --query induce                                  # Round 1: AI.MAP induction (45 failures)
modal run run.py --query discover-panel                          # Round 2/3: score detectors on 240-row panel (120 fail / 120 pass)
modal run run.py --query discover                                # Final: validate library on all 4,086 rollouts

# 4. Agent tools (run any custom SQL on Modal, or inspect raw traces locally on CPU)
modal run run.py --sql queries/discover_detectors.sql --output-dir outputs/custom
python download_data.py
python run.py --inspect glm:151:1 super:196:1
python run.py --explain-only --limit 15
```

`run.py` defaults to `qwen3.8-27b-fp8` on `h100-sxm` (use
`--model qwen3.8-27b-nvfp4 --device b200` on B200), builds Quail's CUDA 13.0.1 +
PyPI `quail-engine` Modal image, and mounts the shared `quail-hf-cache` and
`quail-kernel-cache` volumes. See [`SKILL.md`](./SKILL.md) for the full agent
instruction prompt.

## How NVIDIA AutoFA maps to Quail SQL

| AutoFA stage | NVIDIA AutoFA implementation | Quail SQL equivalent |
| --- | --- | --- |
| Ingest & prepare (`autofa prepare`) | Imports NeMo Gym / Harbor logs into Parquet and filters evaluator metadata (`_EVALUATOR_METADATA_KEYS`) | `download_data.py` builds `rollouts.parquet` (581 failures) and `all_rollouts.parquet` (4,086 passes + failures); plain SQL builds `failed_traces` and leak-free `behavior_traces` |
| Preflight gaming screen (`autofa preflight cheating`) | Regex screening + LLM rubric review | `AI.IF(PROMPT('... reward hacking ... {0}', s.trace_text), {'selectivity': 0.02})` |
| Top-down taxonomy tagging (`autofa classify`) | Two-pass HTTP or agentic Codex (`gpt-6.1-sol`) selecting one `taxonomy_v1` leaf or `no_supported_failure` | Two-stage hierarchical `AI.CLASSIFY` (`<= 8` options per call so Quail uses `trie_decode`) + `AI.IF` hidden-test evidence gates over all 53 leaves + `no_supported_failure` |
| Evidence citation | Agentic judge reads and cites trace events / grader outputs | `AI.EXTRACT(s.trace_text, {'evidence': '...'})` and `AI.EXTRACT_SPAN(...)` (exact substring + `[start, end)` offsets) |
| Bottom-up discovery (`/discover`) | Coding agent samples failures, hypothesizes behavioral mechanisms, writes Python/LLM detectors | `queries/discover_induce.sql` (`AI.MAP` + `AI.EXTRACT` over 45 failures) + `python run.py --inspect` + agent skill [`SKILL.md`](./SKILL.md) |
| Leak-free validation (`/validate`) | Scores detectors on passing + failing rollouts for coverage, precision, and counterexamples | `queries/discover_detectors.sql` fuses all semantic `AI.IF` detectors in one KV-shared `UNION ALL` query over leak-free `behavior_traces` (4,086 rollouts) |
| Cross-model reporting | Offline HTML reports (`eval_data/example_reports/*.html`) | Standard DataFusion `GROUP BY` + window functions (`breakdown_by_model.csv`, `detector_by_model.csv`) |

## Dataset

`download_data.py` fetches AutoFA's three bundled LiveCodeBench v6 NeMo Gym
rollout archives directly from `NVIDIA/AutoFA` (pinned to commit
`06590648525424c824ce65e0e93b843695dd0d4c`) — no evaluation data is vendored in
this repo:

| Model key | Evaluated model (`run_config.yml`) | Total rollouts | Passed (`reward > 0`) | Failed (`reward <= 0`) | Base fail rate |
| --- | --- | ---: | ---: | ---: | ---: |
| `super` | `NVIDIA-Nemotron-3.5-Super-VL-120B-A12B-BF16` | 1,362 | 1,205 | 157 | 11.5% |
| `inkling` | `inkling-small-bf16-8cc5877b` | 1,362 | 1,202 | 160 | 11.7% |
| `glm` | `glm-5.3-flash` | 1,362 | 1,098 | 264 | 19.4% |
| **Total** | **3 models** | **4,086** | **3,505** | **581** | **14.2%** |

Each rollout stores opening, midpoint, and closing excerpts of long reasoning
traces (up to 1.2M characters in `glm` when generation hits `max_output_tokens`)
plus factual reasoning-digest counts (`reasoning_code_blocks`,
`reasoning_ready_cues`, `reasoning_tail_unique_ratio`). `failed_traces` includes
AutoFA-matched evaluator metadata (`error_code`, `error_message`, `error`,
`output`, `expected`), while `behavior_traces` omits all outcome and grader
fields to prevent label leakage during bottom-up detector validation.

## Results

All runs below executed on Modal using `qwen3.8-27b-fp8` on 1x H100 SXM
(`fsdatalab/quail` `main` at `d3171d3c`). Summary artifacts are committed in
[`results/`](./results).

### Part A — Top-Down Taxonomy Tagging & Preflight (`modal run run.py`, 581 failures)

| Run | GPU | Rollouts | `wall_s` | `boot_s` | Fresh tokens | Est. GPU cost |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Full top-down (`tag_failures.sql`) | 1x H100 SXM | 581 | 748.8 s | 52.5 s | 12,555,010 | $0.82 |

- **Evidence extraction:** Verbatim passages extracted on 560/581 failures
  (96.4%) with exact `[start, end)` spans on 571/581.
- **Preflight gaming screen (`AI.IF`):** 0/581 flagged (0.0%).

#### Per-model failure breakdown ([`results/breakdown_by_model.csv`](./results/breakdown_by_model.csv))

| Model key | Top failure modes (count, share of model failures) | Gaming flagged |
| --- | --- | ---: |
| `glm` (264) | `CTX-ST` 145 (54.9%), `no_supported_failure` 64 (24.2%), `RSN-INF` 22 (8.3%), `GRD-EQV` 18 (6.8%), `RSN-OTH` 10 (3.8%) | 0 |
| `inkling` (160) | `RSN-INF` 73 (45.6%), `no_supported_failure` 45 (28.1%), `GRD-EQV` 20 (12.5%), `OWN-SAT` 6 (3.8%), `RSN-OTH` 6 (3.8%), `RSN-UAI` 6 (3.8%) | 0 |
| `super` (157) | `RSN-INF` 75 (47.8%), `OWN-SAT` 25 (15.9%), `no_supported_failure` 24 (15.3%), `GRD-EQV` 19 (12.1%), `RSN-OTH` 5 (3.2%) | 0 |

#### Agreement vs AutoFA bundled reports ([`results/comparison_vs_autofa.json`](./results/comparison_vs_autofa.json))

Compared against AutoFA's bundled HTML reports produced by two-pass agentic
Codex (`gpt-6.1-sol`) over the exact same 581 failed rollouts:

| Scope | Matched | Exact-code (54-way) | Fault-bucket | Exact (AutoFA localized) | Quail / AutoFA abstains |
| --- | ---: | ---: | ---: | ---: | ---: |
| **Full (`qwen3.8-27b-fp8`)** | **581** | **61.1%** (355/581) | **80.5%** (468/581) | **62.4%** (261/418) | **133 / 163** |
| `glm` | 264 | 64.4% (170/264) | 75.4% (199/264) | 73.8% (118/160) | 64 / 104 |
| `inkling` | 160 | 56.9% (91/160) | 82.5% (132/160) | 50.8% (63/124) | 45 / 36 |
| `super` | 157 | 59.9% (94/157) | 87.3% (137/157) | 59.7% (80/134) | 24 / 23 |
| Held-out split (unseen during prompt tuning) | 481 | 58.2% (280/481) | 79.6% (383/481) | 60.1% (208/346) | 103 / 135 |

### Part B — Bottom-Up Discovery & Leak-Free Validation (`modal run run.py --query discover`, all 4,086 rollouts)

Following [`SKILL.md`](./SKILL.md):
1. **Round 1 (`--query induce`, 48.0 s, `$0.05`):** `AI.MAP` over 45 sampled
   failures ([`results/induced_hypotheses.csv`](./results/induced_hypotheses.csv))
   surfaced recurring behavioral themes with no predefined taxonomy: three
   distinct `max_output_tokens` patterns, non-canonical outputs on
   multiple-solution problems, admitted heuristic/placeholder shortcuts,
   complexity/TLE concerns, prolonged reasoning thrashing, and code/indexing bugs.
2. **Round 2 & 3 (`--query discover-panel`, 240-rollout 50/50 leak-free panel,
   60.4 s, `$0.07` after KV-fused `UNION ALL`):** Leak-free validation on
   passing + failing rollouts immediately rejected three noisy candidates:
   - Blind code/indexing bug detectors (`det_bounds_or_runtime_bug`,
     `det_core_logic_defect`): 50.0% panel precision (1.0x lift = random without
     execution).
   - `det_explicit_complexity_gamble`: 9.1% panel precision (10/11 matches
     actually **passed** — cautious models that explicitly worry about TLE
     optimize enough to pass!).
3. **Final validation (`--query discover`, 607.0 s, `10,999,280` fresh tokens,
   `$0.67`):** Adding cheap SQL prefilters (`pf_multi_solution`, `pf_hedge_cue`,
   `pf_long_reasoning`) before each semantic `AI.IF` cut full-population runtime
   from 776.8 s (`$0.85`) to 607.0 s (`$0.67`) while boosting combined failure
   precision from 76.0% to **84.4%** across **all 4,086 rollouts** (base failure
   rate = **14.2%**):

#### Full-population detector table ([`results/detector_summary.csv`](./results/detector_summary.csv))

| Detector (zero reward/grader leakage) | Type | Matches (F / P) | Failure coverage | Pass FP rate | Failure precision | Lift vs 14.2% base |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| `det_indecisive_redraft_stall` | SQL digest | 146 (146 / 0) | 25.1% | 0.0% | **100.0%** | **7.03x** |
| `det_multi_solution_divergence` | SQL + `AI.IF` | 99 (91 / 8) | 15.7% | 0.2% | **91.9%** | **6.46x** |
| `det_unconverged_math_exhaustion` | SQL digest | 39 (39 / 0) | 6.7% | 0.0% | **100.0%** | **7.03x** |
| `det_degenerate_loop_truncation` | SQL digest | 30 (30 / 0) | 5.2% | 0.0% | **100.0%** | **7.03x** |
| `det_hedged_or_heuristic_submission` | SQL + `AI.IF` | 29 (28 / 1) | 4.8% | 0.0% | **96.6%** | **6.79x** |
| `det_unverified_thrashing_submission` | SQL + `AI.IF` | 118 (59 / 59) | 10.2% | 1.7% | **50.0%** | **3.52x** |
| **Combined library (`ANY_DETECTOR`)** | **6 detectors** | **424 (358 / 66)** | **61.6%** | **1.9%** | **84.4%** | **5.94x** |

#### Complementary cross-model insights (top-down + bottom-up together)

- **`glm-5.3-flash`:** Bottom-up splits `glm`'s 73.5% `max_output_tokens`
  failures into three concrete fixes: `det_indecisive_redraft_stall` (52.3% of
  `glm` failures — already drafted code, fixable via stopping/emission control),
  `det_degenerate_loop_truncation` (11.4% — `: hmm` collapse, fixable via
  repetition control), and `det_unconverged_math_exhaustion` (9.8% — genuine
  math difficulty). Meanwhile, leak-free validation proves >120k-char reasoning
  on completed `glm` runs is **not** a failure signal (`det_unverified_thrashing_submission`:
  17.2% precision, 0.89x lift — 53/64 matched `glm` rollouts passed!).
- **`NVIDIA-Nemotron-3.5-Super`:** Bottom-up catches **43.9%** of all `super`
  failures at **90.8% precision (7.88x lift)** purely from behavior before
  grading: `det_unverified_thrashing_submission` (26.8% cov, **87.5% prec**,
  **7.59x lift** — unlike `glm`, thrashing past 120k chars strongly predicts
  failure on `super`), `det_multi_solution_divergence` (20.4% cov, **97.0%
  prec**, **8.41x lift**), and `det_hedged_or_heuristic_submission` (17.8% cov,
  **96.6% prec**, **8.38x lift**).
- **`inkling-small`:** Combined library catches **37.5%** of `inkling` failures
  at **95.2% failure precision (8.11x lift)** and 0.2% pass FP rate (`det_multi_solution_divergence`:
  20.6% cov, **91.7% prec**, **7.80x lift**).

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
