# Quail Examples

Runnable, copy-pasteable examples for [Quail](https://github.com/fsdatalab/quail)
— an [Apache DataFusion](https://datafusion.apache.org) extension from the
[CMU Full Stack Data Lab](https://fsdatalab.github.io/) that runs SQL with AI
functions (`AI.IF`, `AI.SCORE`, `AI.CLASSIFY`, `AI.EXTRACT`, `AI.EXTRACT_SPAN`,
`AI.MAP`, `AI.SAE_FEATURES`, `AI.PARSE_DOCUMENT`) on CUDA GPUs with open models.

Each example lives in its own folder with readable SQL, a data download script,
and a single-command [Modal](https://modal.com) runner (`modal run run.py`) so
anyone can run it on a GPU out of the box.

[Quail Docs](https://fsdatalab.github.io/quail/docs) |
[Quickstart](https://fsdatalab.github.io/quail/docs/user-guide/quickstart) |
[SQL Reference](https://fsdatalab.github.io/quail/docs/user-guide/sql) |
[Supported Models & GPUs](https://fsdatalab.github.io/quail/docs/user-guide/models) |
[QUAIL-B Benchmark](https://github.com/fsdatalab/quail-bench)

## Examples

| Example | What it shows | Quail functions | Dataset | Inspired by |
| --- | --- | --- | --- | --- |
| [`autofa-failure-tagging`](./autofa-failure-tagging) | Full NVIDIA AutoFA workflow in SQL: preflight gaming screen, top-down 53-leaf taxonomy classification + evidence spans, and bottom-up failure discovery + leak-free detector validation across all passing & failing rollouts (plus agent [`SKILL.md`](./autofa-failure-tagging/SKILL.md)) | `AI.CLASSIFY`, `AI.MAP`, `AI.EXTRACT`, `AI.EXTRACT_SPAN`, `AI.IF` | LiveCodeBench v6 rollouts for 3 models (4,086 total: 3,505 pass + 581 fail, fetched at runtime from AutoFA) | [NVIDIA AutoFA](https://github.com/NVIDIA/AutoFA) ([blog](https://huggingface.co/blog/nvidia/autofa)) |
| [`omni-extract`](./omni-extract) | Schema-driven PDF field extraction with character-span citations in Quail SQL, scored on OmniExtractBench (620 PDFs, 20,001 pages) at $0.74 per 1,000 pages | `AI.PARSE_DOCUMENT`, `AI.PDF_PAGES`, `AI.EXTRACT`, `AI.EXTRACT_SPAN`, `AI.CLASSIFY`, `AI.IF`, `AI.MAP` | OmniExtractBench v1.1 (620 PDFs, 20,001 pages, 4 suites, fetched at runtime from Hugging Face) | [Datalab Lumen Extract](https://www.datalab.to/blog/introducing-lumen-extract) & [OmniExtractBench](https://github.com/datalab-to/omni_extract_bench) |

## Quick start

With [Modal](https://modal.com) installed and authenticated (`uv pip install modal && modal setup`),
pick an example and run it:

```bash
cd autofa-failure-tagging
modal run run.py --limit 15
```

Every example's SQL also runs on any
[supported local CUDA GPU](https://fsdatalab.github.io/quail/docs/user-guide/models)
or [Quail Server](https://fsdatalab.github.io/quail/docs/user-guide/server) via
`uv pip install quail-engine` (Python 3.12).

## Repository layout

Every example follows the same layout so you can jump straight to the SQL:

```text
<example-name>/
├── README.md            # Workload overview, SQL mapping, usage, and results
├── pyproject.toml       # Example-specific Python 3.12 dependencies
├── download_data.py     # Fetches public data at a pinned revision into data/
├── queries/             # Standalone Quail SQL files
└── run.py               # Modal GPU app (`modal run run.py`) + `--explain-only` CPU check
```

See [`CONTRIBUTING.md`](./CONTRIBUTING.md) for adding new examples.

## License and attributions

This repository is licensed under the [MIT License](./LICENSE). Adapted
taxonomies, prompt rules, and downloaded datasets retain their upstream licenses
as documented in [`THIRD_PARTY_NOTICES.md`](./THIRD_PARTY_NOTICES.md).
