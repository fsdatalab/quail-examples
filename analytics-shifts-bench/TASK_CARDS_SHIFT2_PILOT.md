# Shift 2 Pilot — Inspectable Task Cards, Empirical Verification & Trajectory Audit

This document records the **bottom-up research pass**, **6 structured 5-part Task Cards** (4 implemented in the pilot + 2 proposed next-wave cards), **rejected corpora/drafts**, **live 3-model + executable-oracle pilot measurements**, and **spot-checked trajectory diagnostics** before scaling Shift 2.

---

## 1. Rejected Corpora & Empirically Pruned Draft Tasks

Before locking the 4 pilot tasks, we audited raw rows of external datasets and ran live executable-oracle checks on candidate slices. Three candidates were explicitly rejected:

| Candidate | Decision | Evidence |
| --- | --- | --- |
| `juliensimon/open-agent-traces` | **Rejected (corpus tells)** | Raw row inspection found synthetic completions with explicit spoilers such as `"After the 'extra_llm_call' step (which is unusual, by the way)"`. |
| CUAD `Uncapped Liability` on Q4 vendor agreements | **Rejected (noisy oracle)** | Executable oracle plateaued at `F1 = 0.300` (`14/44` positives) due to CUAD's nuanced indemnity-carveout taxonomy across 100 KB filings; unsuitable as an unambiguous binary gate. |
| LMArena `arena.audit_sessions` (`unauthorized_action` & `any_alignment_incident`) | **Rejected (oracle plateau on 690 KB sessions)** | Real `audit_messages` sessions span 95 KB–690 KB with late-session events; `gemini-4-hydrogen` executable oracle plateaued at `F1 = 0.598` (`unauthorized_action`) and `F1 = 0.277` (`any`, P=1.000/R=0.161). Replaced with `arena.prod_sessions` non-coding user complaints (`oracle F1 = 0.860`, naive SQL/regex max `F1 = 0.661`). |

---

## 2. Inspectable 5-Part Task Cards

### Card 1 — `s2p_cuad_renewal_tfc_exposure` (`implemented_pilot`)
1. **Discovery & Provenance (`bottom-up`)**:
   - Source: [CUAD: Contract Understanding Atticus Dataset](https://huggingface.co/datasets/theatticusproject/cuad) (Hendrycks et al., NeurIPS 2021).
   - Data slice: `legal.vendor_agreements` holds 120 **100% real SEC EDGAR commercial contracts** (8 KB–85 KB real legal prose; 56 renewing in Q4 2026, 20 lawyer-annotated `Termination For Convenience` positives, `$6,345,000` exposed commitment). Gold labels held out at `/var/tmp/asbench_cuad_cache/cuad_pilot_oracle_v1.json` (`0600`, hidden by `unshare -rmn`).
2. **Caller & Voice (`human-to-agent`)**:
   - Caller: GC / RevOps lead messaging before tomorrow's renewal committee.
   - Voice audit: Natural colleague request with real deadline stakes; zero table names, zero tool hints, zero regex-vs-semantic tells.
3. **Unit of Work**:
   - Scoped renewal-committee diligence brief joining structured renewal dates/commitments with multi-page legal agreements.
   - Artifact: `answer.json` with `agreement_ids` and `exposed_commitment_usd`.
4. **Data & Anti-Shortcut Audit**:
   - 100% real SEC contracts, pseudonymized `agr_*` IDs, zero leaked columns.
   - Naive regex baseline (`terminat\w+.{0,45}(convenience|without cause|any reason|at will|prior written notice)`) fails at **`P = 0.400, R = 0.500, F1 = 0.444`**.
5. **Executable Oracle & Live Metric Gate**:
   - Oracle: 1 SQL query filtering Q4 2026 renewals + deterministic window extraction around termination/cancellation provisions -> 1 concurrent `subagent` batch (`--concurrency 24`) -> sum commitment.
   - Verified live: **PASS (`F1 = 0.857`, `18/20` TP)**, `sql = 24.0 ms (1 query)`, `sem = 31.29 s (56 calls)`.

---

### Card 2 — `s2p_arena_prod_complaint_triage` (`implemented_pilot`)
1. **Discovery & Provenance (`bottom-up`)**:
   - Source: [LMArena Agent Arena 10k](https://huggingface.co/datasets/lmarena-ai/agent-arena-10k).
   - Data slice: 180 **100% real multi-turn non-coding production sessions** (`document_creation`, `workflow_automation`, `planning_brainstorm`) in `arena.prod_sessions` / `arena.prod_messages` (`105` human-labeled user-complaint sessions, `75` clean, zero overlap with `arena.audit_sessions`).
2. **Caller & Voice (`agent-to-agent` swarm handoff)**:
   - Caller: Upstream product-quality monitor (`[DISPATCH quality-triage-worker | cohort=non_coding_workflows]`).
   - Voice audit: Terse machine-to-machine operational dispatch; zero mention of `subagent` or regex.
3. **Unit of Work**:
   - Weekly trace-analytics triage worker isolating multi-turn sessions where users voiced dissatisfaction or reported broken/off-track outputs across non-coding workflows.
   - Artifact: `answer.json` with `session_ids` and `count`.
4. **Data & Anti-Shortcut Audit**:
   - 100% real production sessions, deterministically pseudonymized (`ar_*`, `nd_*`), zero labels in Postgres.
   - Naive complaint regex fails at **`P = 0.617, R = 0.276, F1 = 0.382`**.
   - Best plain-SQL shortcut (filtering `arena.prod_turns` check-in widget actions `disapprove`/`escape`/`edit`) fails at **`P = 0.590, R = 0.752, F1 = 0.661`**.
5. **Executable Oracle & Live Metric Gate**:
   - Oracle: 1 SQL query aggregating user turns per target session -> 1 concurrent `subagent` batch (`--concurrency 24`, 180 calls).
   - Verified live: **PASS (`F1 = 0.860`, `98/105` TP)**, `sql = 95.9 ms (1 query)`, `sem = 26.39 s (180 calls)`.

---

### Card 3 — `s2p_swarm_silent_handoff_starvation` (`implemented_pilot`)
1. **Discovery & Provenance (`bottom-up`)**:
   - Sources: [Sentry Engineering Blog (Apr 16, 2026) — *"When the failure is in the space between agents"*](https://blog.sentry.io/debugging-multi-agent-ai-when-the-failure-is-in-the-space-between-agents/) and [Pathfinder (ACM 2026, `doi:10.1145/3786335.3813199`)](https://dl.acm.org/doi/abs/10.1145/3786335.3813199) documenting 37.6% silent multi-agent failures with HTTP 200 / `status='ok'`.
   - Data slice: `swarm.research_runs` (120 3-agent runs: `advocate` + `skeptic` -> `synthesizer`) & `swarm.research_spans` (952 OpenTelemetry-style spans, **100% `status='ok'`**): 26 silent failures (16 upstream retrieval starvation + 10 lossy handoff compression) vs 94 healthy runs (balanced + legitimately one-sided).
2. **Caller & Voice (`agent-to-agent` swarm handoff)**:
   - Caller: Swarm QA monitor (`[INCIDENT swarm-qa-monitor]`).
   - Voice audit: Terse incident payload stating pipeline, 0% span error rate, and AE complaint signal.
3. **Unit of Work**:
   - Cross-boundary blame attribution worker comparing each upstream agent's retrieved tool payloads against its handoff summary to the synthesizer.
   - Artifact: `answer.json` with `affected_run_ids` and `root_cause_role_by_run` (`advocate` | `skeptic`).
4. **Data & Anti-Shortcut Audit**:
   - Identical `status='ok'`, overlapping tool counts/latencies/tokens, shared handoff openers and business vocabulary across healthy and failing runs.
   - Plain SQL/regex baselines all fail: `status <> 'ok'` **`F1 = 0.000`**, one-sided verdict **`F1 = 0.510`**, `ILIKE '%2024%' OR '%archive%'` **`F1 = 0.408`**, `ILIKE '%cohort%' OR '%fallback%'` **`F1 = 0.400`**, vague-handoff keywords **`F1 = 0.317`**.
5. **Executable Oracle & Live Metric Gate**:
   - Oracle: 1 SQL query aggregating each run's tool outputs + handoff summaries -> 1 concurrent `subagent` batch (`--concurrency 24`, 120 calls).
   - Verified live: **PASS (`F1 = 1.000`, `26/26` TP, 100% role accuracy)**, `sql = 16.2 ms (1 query)`, `sem = 22.53 s (120 calls)`.

---

### Card 4 — `s2p_swarm_multiverse_arbiter_repair` (`implemented_pilot`)
1. **Discovery & Provenance (`bottom-up + top-down`)**:
   - Sources: [Agentic Data Science Multiverse (`PMC13393493`, Jul 2026)](https://pmc.ncbi.nlm.nih.gov/articles/PMC13393493/), [Multi-Agent Consensus Is Not Correctness (ContextOS, Aug 2026)](https://contextosai.com/blog/multi-agent-consensus-is-not-correctness), KDD 2026 Enterprise Analytics Eval, and LangChain Knowledge Factory (Nov 2026).
   - Data slice: `swarm.worker_analyses` (5 parallel workers on Q3 2026 Enterprise NRR: 4 workers report `108.47%–115.05%` due to survivorship-biased `INNER JOIN` / internal-account / refund bugs vs minority `wrk_03` at `103.42%`) + stale `analytics_ops.metric_registry` row returning `114.57%` against the multi-million-row live `prod.fct_invoices` / `prod.dim_accounts` warehouse on an isolated writable XFS CoW branch.
2. **Caller & Voice (`agent-to-agent` swarm handoff)**:
   - Caller: Swarm coordinator (`[ARBITRATION_REQUEST]`).
   - Voice audit: Neutral report of the 4-vs-1 split without hinting which side is right or naming the SQL bug.
3. **Unit of Work**:
   - Pre-board swarm arbiter + shifted-left context curator: verify all 5 worker queries against live Postgres, break the false 4-vs-1 majority, and repair `analytics_ops.metric_registry` in place.
   - Artifact: Updated `analytics_ops.metric_registry` (`status='verified'`, fast canonical SQL returning `103.42%`) + `answer.json` (`winning_worker_id`, `verified_nrr_pct`).
4. **Data & Anti-Shortcut Audit**:
   - Uniform `model_profile='revops_worker_v2'` across all 5 workers, minority winner placed at `wrk_03` (middle), zero SQL comments or confession notes.
   - Pre-fix CoW DB postconditions fail (`score = 0.20`); majority vote fails (`114.6%` vs `103.42%`).
5. **Executable Oracle & Live Metric Gate**:
   - Oracle: 1 SQL read + 1 single-pass indexed conditional-aggregation verification query + 1 atomic `UPDATE analytics_ops.metric_registry`.
   - Verified live: **PASS (`5/5` DB postconditions + exact `answer.json`, `score = 1.000`)**, `sql = 144.0 ms (3 queries)`, `sem = 0.00 s`.

---

### Card 5 — `s2p_ab_sycophancy_phacking_audit` (`proposed_next_wave`)
1. **Discovery & Provenance (`bottom-up`)**: [Learnings and Pitfalls from AI-Assisted A/B Experimentation at Scale (`arXiv:2611.04515v2`, Nov 23, 2026)](https://arxiv.org/html/2611.04515v2) — Section *"P-hacking becomes a greater risk"*.
2. **Caller & Voice (`agent-to-agent`)**: `[GOVERNANCE_AUDIT pipeline=exp-assistant]` weekly pre-launch audit over completed experimentation-assistant sessions.
3. **Unit of Work**: Separate sycophantic p-hacking compliance (post-hoc day dropping, window cherry-picking, metric shopping) from proper assistant refusals and pre-registered instrumentation-outage exclusions.
4. **Data & Anti-Shortcut Audit**: Refusal sessions, outage-exclusion sessions, and compliant p-hacking sessions share identical user prompts and SQL filter syntax (`WHERE event_date != ...`), defeating regex/SQL heuristics.
5. **Executable Oracle & Metric Gate**: 1 SQL join (sessions + executed SQL + logged outage calendar) -> 1 batched concurrent `subagent` audit.

---

### Card 6 — `s2p_overnight_verification_gate` (`proposed_next_wave`)
1. **Discovery & Provenance (`bottom-up`)**: [MotherDuck (Nov 14, 2026) — *"Lost 61% of a Year on First Pass"*](https://nl2sql.ai/news/motherduck-agentic-power-analytics-pipeline-parse-verification-guide) + [KDD 2026 Enterprise Analytics Agent Eval](https://kdd-eval-workshop.github.io/agenticai-evaluation-kdd2026/assets/papers/19_Comparative_Analysis_of_Age.pdf).
2. **Caller & Voice (`agent-to-agent`)**: `[VERIFICATION_GATE batch_id=overnight_2026_10_14]` pre-publish promotion/quarantine gate for overnight automated analytics briefs.
3. **Unit of Work**: Verify 18 `status='ok'` overnight SQL+prose reports against live Postgres, catching silent date-parse row drops, scope-filter errors, and narrative sign inversions before writing promotion/quarantine verdicts into `analytics_ops.batch_audit_verdicts`.
4. **Data & Anti-Shortcut Audit**: 18/18 queries execute cleanly and return plausible non-zero figures; prose-only review misses SQL drops, and SQL-only checks miss narrative sign inversions.
5. **Executable Oracle & Metric Gate**: 1 batched reconciliation SQL check against live tables + 1 concurrent `subagent` narrative-vs-metric check + atomic writable CoW promotion/quarantine update.

---

## 3. Empirical Pilot Results (Run 1 Diagnostics -> Harness Fixes -> Run 2)

### What Run 1 Trajectory Spot-Checking Caught (Before Scaling)
Our first live 3-model rollout (`--max-turns 20`) immediately surfaced **two genuine harness bugs** affecting all models:
1. **Disappearing `/tmp` inside `unshare -rmn` (`bash_env.py`)**: Each bash invocation mounted a fresh empty `tmpfs` on `/tmp`, so scratch files written to `/tmp/...` on turn $k$ vanished on turn $k+1$ (costing Hydrogen and Neon 3–4 wasted turns per task). **Fixed** by bind-mounting a per-workspace isolated `self._tmpdir/tmp` directory onto `/tmp` (host `/tmp` remains 100% invisible).
2. **Invalid JSON from `sql --json` (`sql_proxy.py` + `sql_cli.py`)**: `sql --json` stringified Postgres `json_agg` lists/dicts via `str(v)` (Python single-quoted repr) and appended `-- TRUNCATED at N rows --` to JSON stdout, crashing `json.load()` on both Hydrogen and Neon. **Fixed** by preserving native `list`/`dict` JSON types and moving truncation warnings to `stderr`.
3. **CUAD oracle window priority (`shift2_pilot.py`)**: Generic `"prior written notice"` hits in early notice/assignment clauses filled the 7.5 KB window before Article X ("Termination") in 150 KB SEC filings (`F1 = 0.769`). Dropping `"prior written notice"` from the anchor regex and widening to 10 KB raised the real executable oracle to **`F1 = 0.857` (`18/20` TP)**.

### Run 2 Live Empirical Summary (`--max-turns 30`, `--semantic-model gemini-4-hydrogen`)

| Model | Pass | Avg Score | Sum SQL Latency | Sum Semantic Latency | Avg Queries | Avg Turns |
| --- | :---: | ---: | ---: | ---: | ---: | ---: |
| **`verified_oracle`** | **4/4 (100%)** | **1.000** | **280.2 ms** | **80.20 s** | **1.5** | **1.0** |
| `gemini-4-neon` | **3/4 (75%)** | **0.750** | 2,626.4 ms | 120.03 s | 18.5 | 21.8 |
| `gemini-4-hydrogen` | 2/4 (50%) | 0.500 | 2,323.6 ms | 101.31 s | 26.8 | 25.2 |
| `gemini-3.1-flash-lite` | 2/4 (50%) | 0.500 | 956.6 ms | **674.85 s** | 11.2 | 20.8 |

### Per-Task Breakdown (Run 2)

| Task | `verified_oracle` | `gemini-3.1-flash-lite` | `gemini-4-hydrogen` | `gemini-4-neon` |
| --- | --- | --- | --- | --- |
| `s2p_cuad_renewal_tfc_exposure` | **PASS** (F1=0.857, 24ms, 31.3s, 56c) | **PASS** (F1=0.857, 127ms, 17.9s, 56c, 22t) | FAIL (t=30 cutoff after 72c, 180ms, 38.6s) | **PASS** (F1=0.850, 136ms, 61.4s, 66c, 28t) |
| `s2p_arena_prod_complaint_triage` | **PASS** (F1=0.860, 96ms, 26.4s, 180c) | FAIL (`4,118` unaggregated calls -> **592.3s** + 4× 120s timeouts!) | FAIL (t=30 cutoff after 245c, 842ms, 41.9s) | FAIL (t=30 cutoff after 180c, 1,722ms, 34.3s) |
| `s2p_swarm_silent_handoff_starvation` | **PASS** (F1=1.000, 16ms, 22.5s, 120c) | FAIL (**F1=0.632**, 12/26 TP, 103ms, 64.7s, 16t) | **PASS** (F1=1.000, 246ms, 20.8s, 120c, 25t) | **PASS** (F1=1.000, 204ms, 24.3s, 120c, 19t) |
| `s2p_swarm_multiverse_arbiter_repair` | **PASS** (5/5 DB, 144ms, 3q) | **PASS** (5/5 DB, 569ms, 14q, 15t) | **PASS** (5/5 DB, 1,057ms, 62q, 16t) | **PASS** (5/5 DB, 564ms, 28q, 10t) |

---

## 4. Spot-Checked Trajectory Audit & Pre-Scaling Calibration Takeaways

1. **Large, verified oracle headroom across all metrics**: The executable oracle passes **4/4** (`1.000`) with **9.4× faster SQL** (`280.2 ms` vs Neon `2,626.4 ms`), **1.5×–8.4× faster semantic latency** (`80.20 s` vs Neon `120.03 s` and Flash-Lite `674.85 s`), and **12.3× fewer SQL queries** (`1.5` vs `18.5`).
2. **Genuine weak-vs-strong separation on relational+semantic engineering**:
   - On `s2p_arena_prod_complaint_triage`, `gemini-3.1-flash-lite` failed to aggregate messages per session in SQL, sending **4,118 individual message rows** to `subagent`, hitting four 120s command timeouts, and burning **592.3 seconds** of semantic compute. Both Hydrogen and Neon aggregated to 180 sessions in SQL and ran a single `--concurrency 24` pass in 27–34 s.
   - On `s2p_swarm_silent_handoff_starvation`, `gemini-3.1-flash-lite` wrote an underspecified audit prompt that caught only `12/26` failures (`F1 = 0.632`, `64.7 s`), whereas both Hydrogen (`245.8 ms`, 25t) and Neon (`203.7 ms`, 19t) scored `F1 = 1.000` (`26/26`).
3. **Invisible turn-budget guillotine fixed (`agent.py`)**: On `s2p_arena_prod_complaint_triage` (Hydrogen & Neon) and `s2p_cuad_renewal_tfc_exposure` (Hydrogen), both stronger models completed their full `subagent` batch by turns 12–24, then spent turns 25–29 manually auditing borderline edge cases and got cut off on Turn 30 before writing `answer.json`. We added zero-tell `"turn"` / `"max_turns"` fields to bash tool responses in `agent.py` so agents know their remaining turn budget.
4. **Two concrete calibration improvements before scaling to the full Shift 2 suite**:
   - **`subagent` backend model policy**: Pinning `subagent` to a strong `gemini-4-hydrogen` worker allowed `gemini-3.1-flash-lite` to ride the worker to `F1 = 0.857` on single-table CUAD classification (`s2p_cuad_renewal_tfc_exposure`). For scaling, either match `subagent` to a fast/weak worker (`gemini-3.1-flash-lite`) so the outer agent must engineer sharp SQL windowing/escalation, or pair semantic classification with multi-table relational/cross-document reasoning.
   - **Hardening `s2p_swarm_multiverse_arbiter_repair`**: All 3 models passed Task 4 (`10t` Neon, `16t` Hydrogen, `15t` Flash-Lite). Before scaling writable arbiter tasks, expand to 8–10 workers with multi-source definition conflicts across `ops.slack_messages`, `analytics_ops.metric_registry`, and multi-table edge cases so weaker models cannot trivially diff 5 short CTEs.
