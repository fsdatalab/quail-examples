# Adding an Example to `quail-examples`

This repository grows by adding focused, copy-pasteable Quail SQL examples
across domains (eval traces, legal/financial documents, multimodal scans,
support tickets, scientific literature, etc.).

## Checklist for a new example

1. **Create one directory per example** using lowercase kebab-case (for example
   `autofa-failure-tagging/`).
2. **Keep the files predictable:**
   - `README.md` — what the workload does, how it maps to Quail SQL, a short
     quickstart (`modal run run.py`), and a results section (real GPU runs
     only; never fabricate numbers).
   - `pyproject.toml` — minimal Python 3.12 dependencies (`modal` plus only
     what data loading needs; optional `quail-engine` for local GPU runs).
   - `download_data.py` — downloads and prepares public data into `data/` as
     Parquet/Arrow; pin upstream revisions and never vendor large or
     separately-licensed datasets.
   - `queries/*.sql` — readable, standalone Quail SQL queries people can copy.
   - `run.py` — Modal GPU app (`modal run run.py --limit ...`) using the
     documented Quail API (`quail.EngineConfig`, `quail.Session`,
     `quail.DocumentProvider`, `session.sql(...).run()` / `.collect()`), writing
     outputs back to `outputs/`, and supporting `--explain-only` for CPU plan
     validation.
3. **Update the root catalog:** add a row to the examples table in the
   top-level `README.md` with the example name, what it shows, Quail functions
   used, dataset, and inspired-by link.
4. **Keep licensing clean:** this repo is MIT-licensed. Record any adapted
   taxonomies, prompts, or datasets in `THIRD_PARTY_NOTICES.md`.
5. **Validate before opening a PR:** verify `download_data.py` and table
   construction on CPU, check SQL compilation/planning with `--explain-only`,
   and run a Modal smoke test (`modal run run.py --limit ...`) when available.
