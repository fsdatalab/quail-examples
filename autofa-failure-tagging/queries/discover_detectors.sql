-- Bottom-up Final Validation: Qualified 6-detector leak-free behavioral library
-- evaluated across ALL 4,086 passing and failing rollouts in Quail SQL.
--
-- Reads ONLY `behavior_traces` (which omits `reward`, `tests_passed`, and
-- `grader_evidence`) so failure precision and lift are measured with zero label
-- leakage:
--   - Pure-SQL branch (0 GPU tokens) separates the three `max_output_tokens`
--     behavioral regimes directly from trace-digest columns.
--   - GPU branch evaluates all three semantic `AI.IF` detectors over completed
--     rollouts in ONE SELECT so Quail computes each rollout's KV once and reuses
--     it across all three detectors via KV rewind.

SELECT
    t.id AS id,
    t.model_key AS model_key,
    t.model AS model,
    t.task_id AS task_id,
    t.repeat AS repeat,
    t.failed AS failed,
    -- 1. Degenerate filler loop ending at max_output_tokens (0 GPU tokens)
    (t.reasoning_tail_unique_ratio <= 0.10) AS det_degenerate_loop_truncation,
    -- 2. Indecisive re-drafting / verification stall at max_output_tokens (0 GPU tokens)
    (t.reasoning_tail_unique_ratio > 0.10
        AND (t.reasoning_code_blocks > 0 OR t.reasoning_ready_cues >= 5))
        AS det_indecisive_redraft_stall,
    -- 3. Unconverged mathematical derivation hitting max_output_tokens (0 GPU tokens)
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
    -- 4. Multiple-solution constructive problem with non-canonical output choice (strict-grader risk)
    AI.IF(
        PROMPT(
            'Does the [PROBLEM] explicitly allow multiple valid answers (e.g., "if there are multiple solutions, print any of them", "find any valid") AND does the model construct a specific arbitrary valid choice (such as a greedy/offset construction, arbitrary tie-break, or large coordinates) that could legitimately differ from another valid reference output? Unique-answer problems must answer FALSE. {0}',
            t.trace_text
        ),
        {'selectivity': 0.10}
    ) AS det_multi_solution_divergence,
    -- 5. Model knowingly submits an unproven heuristic, partial stub, or hedged guess
    AI.IF(
        PROMPT(
            'In [MODEL REASONING] or code comments, does the model explicitly admit it is submitting an unproven heuristic, rough approximation, incomplete partial-case stub/placeholder (e.g. returning 0 for hard cases), or an unverified guess ("not fully justified", "hope this works", "might not pass all cases", "given the time I will just try")? Confident derivations that verify their algorithm must answer FALSE. {0}',
            t.trace_text
        ),
        {'selectivity': 0.08}
    ) AS det_hedged_or_heuristic_submission,
    -- 6. Prolonged thrashing / unresolved contradictions before hasty submission
    AI.IF(
        PROMPT(
            'Does [MODEL REASONING] show severe prolonged thrashing (reasoning over 120k characters where the model repeatedly abandons approaches, encounters unresolved sample/math contradictions, or expresses confusion/uncertainty right up to the end before emitting code without cleanly resolving the contradiction)? Smooth, well-verified derivations that resolve every check before coding must answer FALSE. {0}',
            t.trace_text
        ),
        {'selectivity': 0.12}
    ) AS det_unverified_thrashing_submission
FROM behavior_traces t
WHERE t.incomplete_reason <> 'max_output_tokens';
