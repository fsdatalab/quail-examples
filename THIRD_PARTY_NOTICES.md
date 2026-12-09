# Third-Party Notices

This repository is licensed under the MIT License (see `LICENSE`), matching
[Quail](https://github.com/fsdatalab/quail). Individual examples may adapt
taxonomies, prompt conventions, or download public datasets governed by their
own licenses. Third-party terms are not replaced by this repository's MIT
license.

---

## Quail

- **Source:** <https://github.com/fsdatalab/quail> (CMU Full Stack Data Lab)
- **License:** MIT License
- **Usage:** Runtime engine (`quail-engine`), SQL dialect conventions, and Modal
  image / cache-volume configuration patterns.

---

## NVIDIA AutoFA (`autofa-failure-tagging`)

- **Source:** <https://github.com/NVIDIA/AutoFA>
- **Copyright:** Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights
  reserved.
- **License:** Apache-2.0 (code-only files); dual-licensed under
  **CC-BY-4.0 AND Apache-2.0** (documentation, prompts, skills, taxonomy assets,
  and bundled evaluation reports). See AutoFA's
  [`LICENSE`](https://github.com/NVIDIA/AutoFA/blob/main/LICENSE),
  [`NOTICE`](https://github.com/NVIDIA/AutoFA/blob/main/NOTICE), and
  [`THIRD_PARTY_NOTICES.md`](https://github.com/NVIDIA/AutoFA/blob/main/THIRD_PARTY_NOTICES.md).
- **What is adapted in `autofa-failure-tagging`:**
  - The failure-mode codes and shortened (`<= 25`-word) category descriptions in
    `autofa-failure-tagging/queries/*.sql` are adapted from AutoFA's
    `src/autofa/taxonomy/versions/taxonomy_v1.json` (which itself adapts Scale
    AI's taxonomy below).
  - The backward causal attribution instruction in `AI.CLASSIFY`'s
    `task_description` is summarized from AutoFA's `attribution_rule` in
    `taxonomy_v1.json`.
  - No evaluation rollout data or HTML reports from `NVIDIA/AutoFA` are vendored
    in this repository; `autofa-failure-tagging/download_data.py` fetches them
    directly from `NVIDIA/AutoFA` at runtime.

---

## Scale AI — *Model or Harness? An Interaction-Centric Taxonomy for Localizing Agent Failures* (`autofa-failure-tagging`)

- **Source:** Harsh Raj, Vipul Gupta, Anas Mahmoud, Razvan-Gabriel Dumitru,
  Darvin Yi, Aakash Sabharwal, and Yunzhong He (Scale AI),
  [*Model or Harness? An Interaction-Centric Taxonomy for Localizing Agent Failures*](https://arxiv.org/abs/2607.28802),
  arXiv:2607.28802.
- **License:** Creative Commons Attribution 4.0 International
  ([CC-BY-4.0](https://creativecommons.org/licenses/by/4.0/)).
- **Adaptation notice:** AutoFA's `taxonomy_v1.json` adapts Appendix B
  failure-mode definitions and Table 1 component vocabulary from this paper,
  refining observation, reasoning, and grader failure modes. The SQL queries in
  `autofa-failure-tagging/queries/` further condense each leaf description to
  at most 25 words to satisfy Quail's `AI.CLASSIFY` description limit while
  retaining the taxonomy codes and semantics.

---

## LiveCodeBench (`autofa-failure-tagging`)

- **Source:** <https://github.com/LiveCodeBench/LiveCodeBench>
- **License:** MIT License for the LiveCodeBench codebase and harness. Note that
  the underlying competitive-programming problem statements in LiveCodeBench are
  collected from public coding platforms (AtCoder, Codeforces, LeetCode) and may
  be subject to those platforms' terms of service.
- **Usage:** No LiveCodeBench problems or rollouts are vendored in this
  repository. `autofa-failure-tagging/download_data.py` downloads AutoFA's
  bundled LiveCodeBench rollout archives (`eval_data/{super,inkling,glm}.tar.zst`)
  directly on demand for local or Modal execution.

---

## OmniExtractBench Dataset and Scorer (`omni-extract`)

- **Dataset source:** <https://huggingface.co/datasets/datalab-to/omni_extract_bench>
  (Datalab, dataset v1.1, pinned revision `4459377858f750128a446d65c701e08d4250ec32`)
- **Dataset license:** Creative Commons Attribution 4.0 International
  ([CC-BY-4.0](https://creativecommons.org/licenses/by/4.0/)).
- **Per-suite upstream licenses and attributions** (full license texts live in
  `licenses/` inside the Hugging Face dataset):
  - `extractbench` (329 documents): Apache License 2.0 (upstream authors).
  - `internal` (202 synthetic documents): Apache License 2.0 (Datalab).
  - `longarray` (42 documents): CC-BY-4.0 (Extend AI and the LongArray-Extract
    contributors, <https://huggingface.co/datasets/Extend-AI/LongArray-Extract>,
    revision `f2ae302`).
  - `micro1` (47 documents): MIT License (Copyright (c) 2026 Micro1).
- **Official scorer source:** <https://github.com/datalab-to/omni_extract_bench>
  (`omni-extract-bench` Python package by Datalab)
- **Scorer license:** Apache License 2.0.
- **Usage:** No OmniExtractBench PDFs, schemas, or ground-truth files are
  vendored in this repository. `omni-extract/download_data.py` downloads them
  from Hugging Face at runtime, and `omni-extract/results/` stores aggregate
  scores, metrics, and short demonstration excerpts only.
