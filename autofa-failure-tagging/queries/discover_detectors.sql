-- Bottom-up Final Validation: Qualified 6-detector leak-free behavioral library
-- evaluated across ALL 4,086 passing and failing rollouts in Quail SQL.
--
-- Reads ONLY `behavior_traces` (which omits `reward`, `tests_passed`, and
-- `grader_evidence`) so failure precision and lift are measured with zero label
-- leakage:
--   - Branch 1 (0 GPU tokens): pure SQL separates the three `max_output_tokens`
--     behavioral regimes directly from trace-digest columns (215 rows).
--   - Branch 2 (0 GPU tokens): pure SQL skips completed rollouts matching none
--     of the cheap SQL prefilters (`pf_multi_solution`, `pf_hedge_cue`,
--     `pf_long_reasoning`), eliminating ~46% of completed traces before GPU work.
--   - Branch 3 (KV-pipelined GPU pass): evaluates all three semantic `AI.IF`
--     detectors over the prefiltered candidates in ONE SELECT so Quail computes
--     each trace's KV once and reuses it across all three detectors via KV rewind.

SELECT
    t.id AS id,
    t.model_key AS model_key,
    t.model AS model,
    t.task_id AS task_id,
    t.repeat AS repeat,
    t.failed AS failed,
    (t.reasoning_tail_unique_ratio <= 0.10) AS det_degenerate_loop_truncation,
    (t.reasoning_tail_unique_ratio > 0.10
        AND (t.reasoning_code_blocks > 0 OR t.reasoning_ready_cues >= 5))
        AS det_indecisive_redraft_stall,
    (t.reasoning_tail_unique_ratio > 0.10
        AND t.reasoning_code_blocks = 0
        AND t.reasoning_ready_cues < 5)
        AS det_unconverged_math_exhaustion,
    FALSE AS det_multi_solution_divergence,
    FALSE AS det_hedged_or_heuristic_submission,
    FALSE AS det_unverified_thrashing_submission
FROM behavior_traces t
WHERE t.incomplete_reason = 'max_output_tokens'

UNION ALL

SELECT
    t.id AS id,
    t.model_key AS model_key,
    t.model AS model,
    t.task_id AS task_id,
    t.repeat AS repeat,
    t.failed AS failed,
    FALSE AS det_degenerate_loop_truncation,
    FALSE AS det_indecisive_redraft_stall,
    FALSE AS det_unconverged_math_exhaustion,
    FALSE AS det_multi_solution_divergence,
    FALSE AS det_hedged_or_heuristic_submission,
    FALSE AS det_unverified_thrashing_submission
FROM behavior_traces t
WHERE t.incomplete_reason <> 'max_output_tokens'
  AND NOT (t.pf_multi_solution OR t.pf_hedge_cue OR t.pf_long_reasoning)

UNION ALL

SELECT
    c.id AS id,
    c.model_key AS model_key,
    c.model AS model,
    c.task_id AS task_id,
    c.repeat AS repeat,
    c.failed AS failed,
    FALSE AS det_degenerate_loop_truncation,
    FALSE AS det_indecisive_redraft_stall,
    FALSE AS det_unconverged_math_exhaustion,
    (c.pf_multi_solution AND c.raw_multi_solution) AS det_multi_solution_divergence,
    (c.pf_hedge_cue AND c.raw_hedged_heuristic) AS det_hedged_or_heuristic_submission,
    (c.pf_long_reasoning AND c.raw_thrashing) AS det_unverified_thrashing_submission
FROM (
    SELECT
        t.id,
        t.model_key,
        t.model,
        t.task_id,
        t.repeat,
        t.failed,
        t.pf_multi_solution,
        t.pf_hedge_cue,
        t.pf_long_reasoning,
        AI.IF(
            PROMPT(
                'Does the [PROBLEM] explicitly allow multiple valid answers (e.g., "if there are multiple solutions, print any of them", "find any valid") AND does the model construct a specific arbitrary valid choice (such as a greedy/offset construction, arbitrary tie-break, or large coordinates) that could legitimately differ from another valid reference output? Unique-answer problems must answer FALSE. {0}',
                t.trace_text
            ),
            {'selectivity': 0.15}
        ) AS raw_multi_solution,
        AI.IF(
            PROMPT(
                'In [MODEL REASONING] or code comments, does the model explicitly admit it is submitting an unproven heuristic, rough approximation, incomplete partial-case stub/placeholder (e.g. returning 0 for hard cases), or an unverified guess ("not fully justified", "hope this works", "might not pass all cases", "given the time I will just try")? Confident derivations that verify their algorithm must answer FALSE. {0}',
                t.trace_text
            ),
            {'selectivity': 0.08}
        ) AS raw_hedged_heuristic,
        AI.IF(
            PROMPT(
                'Does [MODEL REASONING] show severe prolonged thrashing (reasoning over 120k characters where the model repeatedly abandons approaches, encounters unresolved sample/math contradictions, or expresses confusion/uncertainty right up to the end before emitting code without cleanly resolving the contradiction)? Smooth, well-verified derivations that resolve every check before coding must answer FALSE. {0}',
                t.trace_text
            ),
            {'selectivity': 0.12}
        ) AS raw_thrashing
    FROM behavior_traces t
    WHERE t.incomplete_reason <> 'max_output_tokens'
      AND (t.pf_multi_solution OR t.pf_hedge_cue OR t.pf_long_reasoning)
) c;
