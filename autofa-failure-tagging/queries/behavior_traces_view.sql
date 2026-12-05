-- Leak-free trace view over ALL rollouts (passing AND failing) for bottom-up
-- detector validation (CPU only, 0 GPU tokens).
--
-- Crucially omits `reward`, `tests_passed`, `tests_total`, `error_code`,
-- `error_message`, and `grader_evidence` from `trace_text` so every candidate
-- detector is judged purely on observable model behavior with zero label leakage.
-- Also computes cheap SQL prefilter flags (`pf_multi_solution`, `pf_hedge_cue`,
-- `pf_long_reasoning`) so rows matching no prefilter skip GPU inference at 0 cost.

CREATE VIEW behavior_traces AS
SELECT
    r.id,
    r.model_key,
    r.model,
    r.task_id,
    r.repeat,
    r.difficulty,
    r.reward,
    r.reward <= 0 AS failed,
    r.status,
    r.incomplete_reason,
    r.output_tokens,
    r.reasoning_chars,
    r.reasoning_code_blocks,
    r.reasoning_ready_cues,
    r.reasoning_tail_unique_ratio,
    regexp_count(
        r.problem,
        '(?i)(multiple|any of them|any valid|any solution|any answer|any optimal|any such|any one|any pair|any sequence|any order|any string|any permutation|find a |construct a |output any|print any|if there are several)'
    ) > 0 AS pf_multi_solution,
    regexp_count(
        CONCAT(r.reasoning_head, '\n', r.reasoning_mid, '\n', r.reasoning_tail, '\n', r.final_response),
        '(?i)(heuristic|approximat|placeholder|stub|might not|may not|hope |fallback|given the time|not fully|just try|let''s just|uncertain|not sure|guess)'
    ) > 0 AS pf_hedge_cue,
    r.reasoning_chars >= 100000 AS pf_long_reasoning,
    CONCAT(
        '[METADATA]\n',
        'Model: ', r.model, '\n',
        'Task ID: ', r.task_id, ' | Difficulty: ', COALESCE(NULLIF(r.difficulty, ''), 'unknown'), '\n',
        'Generation status: ', r.status,
        CASE WHEN r.incomplete_reason <> '' THEN CONCAT(' (', r.incomplete_reason, ')') ELSE '' END, '\n',
        'Reasoning digest: chars=', CAST(r.reasoning_chars AS VARCHAR),
        ', code_drafts_in_reasoning=', CAST(r.reasoning_code_blocks AS VARCHAR),
        ', finalization_cues_in_reasoning=', CAST(r.reasoning_ready_cues AS VARCHAR),
        ', tail_lexical_uniqueness=', CAST(r.reasoning_tail_unique_ratio AS VARCHAR), '\n\n',
        '[PROBLEM]\n',
        LEFT(r.problem, 3000), '\n\n',
        '[MODEL REASONING]\n',
        CASE
            WHEN r.reasoning_chars = 0 THEN '(no reasoning trace recorded)'
            WHEN r.reasoning_mid <> '' THEN CONCAT(
                LEFT(r.reasoning_head, 2800),
                '\n[... midpoint excerpt of ', CAST(r.reasoning_chars AS VARCHAR), '-char reasoning ...]\n',
                LEFT(r.reasoning_mid, 1600),
                '\n[... closing excerpt of ', CAST(r.reasoning_chars AS VARCHAR), '-char reasoning ...]\n',
                RIGHT(r.reasoning_tail, 2400)
            )
            WHEN r.reasoning_tail <> '' THEN CONCAT(
                LEFT(r.reasoning_head, 3600),
                '\n[... middle of ', CAST(r.reasoning_chars AS VARCHAR), '-char reasoning omitted ...]\n',
                RIGHT(r.reasoning_tail, 2400)
            )
            ELSE LEFT(r.reasoning_head, 4500)
        END, '\n\n',
        '[FINAL RESPONSE / SUBMITTED CODE]\n',
        CASE
            WHEN r.final_response <> '' THEN LEFT(r.final_response, 3200)
            WHEN r.incomplete_reason = 'max_output_tokens' THEN '(none - generation hit max_output_tokens before emitting a final response)'
            ELSE '(none)'
        END
    ) AS trace_text
FROM all_rollouts r;
