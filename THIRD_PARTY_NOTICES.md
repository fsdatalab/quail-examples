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

## Atlantic-CC / Generative Curation (`atlantic-cc-curation`)

- **Paper:** Michael J. Ryan, William Held, Suhas Kotha, Yejin Choi, Diyi Yang,
  and Percy Liang (Stanford University & Open Athena),
  [*Generative Curation Yields Bigger and Better Data for Pretraining LLMs*](https://arxiv.org/abs/2612.02061),
  arXiv:2612.02061 (2026).
- **Code Repository:** <https://github.com/marin-community/atlantic-cc>
  (Apache-2.0 License, pinned at commit `5df9bcc48e7b5e968565725546580efc0350ac30`).
- **Classifier Weights & Release Card:**
  <https://huggingface.co/datasets/commoncrawl/atlantic-cc-v1.0> and
  <https://huggingface.co/collections/marin-community/atlantic-cc>.
- **What is adapted in `atlantic-cc-curation`:**
  - `atlantic-cc-curation/queries/curate_pages.sql` copies the Phase 2
    Extraction Spec verbatim from Appendix D of arXiv:2612.02061 and preserves
    every rule of the Phase 1 Filter Spec verbatim while mapping the final
    `KEEP` / `[NO_USEFUL_CONTENT]` output directive onto Quail's boolean
    `TRUE` / `FALSE` answer format (`AI.IF` and `AI.SCORE`).
  - `atlantic-cc-curation/queries/filter_and_score.sql` uses the same Appendix D
    Phase 1 Filter Spec for `AI.IF` and `AI.SCORE`.
  - `atlantic-cc-curation/download_data.py` adapts the HTML charset decoding
    cascade and `<body>` prefilter logic from `marin-community/atlantic-cc`
    (Apache-2.0) and downloads the pinned per-WARC `survivors.parquet` score
    tables (document IDs and classifier floats only, no web text) at runtime.

---

## Common Crawl (`atlantic-cc-curation`)

- **Source:** Common Crawl Foundation — <https://commoncrawl.org>
  (`https://data.commoncrawl.org/crawl-data/...` and
  <https://huggingface.co/datasets/commoncrawl/atlantic-cc-v1.0>).
- **Terms of Use (NOT an open-source license):** Common Crawl distributes raw
  WARC archives and Atlantic-CC v1.0 under the
  [Common Crawl Terms of Use](https://commoncrawl.org/terms-of-use), which
  grant a limited, non-assignable, non-transferable, non-sublicensable license
  to access and use the crawled content. Third-party web pages in Common Crawl
  remain subject to their respective owners' copyrights and terms of service.
- **Usage:** No Common Crawl WARC records or Atlantic-CC dataset rows are
  vendored, redistributed, or sublicensed in this repository.
  `atlantic-cc-curation/download_data.py` fetches Common Crawl WARC files
  directly from `https://data.commoncrawl.org` at runtime into the gitignored
  `data/` directory (or a user's private Modal volume), and committed files
  under `atlantic-cc-curation/results/` contain aggregate statistics only.
