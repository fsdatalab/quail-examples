-- Build the bounded trace context view once in plain SQL (0 GPU tokens).
--
-- Follows Quail's trace-query conventions:
--   1. Filter failed rollouts (reward <= 0) in SQL before any AI call.
--   2. Cap long fields in SQL with LEFT/RIGHT so every trace fits cleanly in
--      GPU context while keeping opening, midpoint, and closing reasoning slices
--      plus factual reasoning-structure statistics.
--   3. Assemble one combined `trace_text` column so AI.IF, AI.CLASSIFY,
--      AI.EXTRACT, and AI.EXTRACT_SPAN all read the same column and share KV.

CREATE VIEW failed_traces AS
SELECT
    r.id,
    r.model_key,
    r.model,
    r.task_id,
    r.repeat,
    r.difficulty,
    r.status,
    r.incomplete_reason,
    r.output_tokens,
    r.tests_passed,
    r.tests_total,
    CONCAT(
        '[METADATA]\n',
        'Model: ', r.model, '\n',
        'Benchmark: ', r.benchmark, '\n',
        'Task ID: ', r.task_id, ' | Repeat: ', CAST(r.repeat AS VARCHAR),
        ' | Difficulty: ', COALESCE(NULLIF(r.difficulty, ''), 'unknown'), '\n',
        'Reward: ', CAST(r.reward AS VARCHAR),
        ' | Status: ', r.status,
        CASE WHEN r.incomplete_reason <> '' THEN CONCAT(' (', r.incomplete_reason, ')') ELSE '' END, '\n',
        'Tokens: input=', CAST(r.input_tokens AS VARCHAR),
        ', output=', CAST(r.output_tokens AS VARCHAR),
        ', reasoning=', CAST(r.reasoning_tokens AS VARCHAR), '\n',
        'Reasoning digest: chars=', CAST(r.reasoning_chars AS VARCHAR),
        ', code_drafts_in_reasoning=', CAST(r.reasoning_code_blocks AS VARCHAR),
        ', finalization_cues_in_reasoning=', CAST(r.reasoning_ready_cues AS VARCHAR),
        ', tail_lexical_uniqueness=', CAST(r.reasoning_tail_unique_ratio AS VARCHAR), '\n\n',
        '[PROBLEM]\n',
        LEFT(r.problem, 5000), '\n\n',
        '[MODEL REASONING]\n',
        CASE
            WHEN r.reasoning_chars = 0 THEN '(no reasoning trace recorded)'
            WHEN r.reasoning_mid <> '' THEN CONCAT(
                LEFT(r.reasoning_head, 5000),
                '\n[... midpoint excerpt of ', CAST(r.reasoning_chars AS VARCHAR), '-char reasoning ...]\n',
                LEFT(r.reasoning_mid, 3000),
                '\n[... closing excerpt of ', CAST(r.reasoning_chars AS VARCHAR), '-char reasoning ...]\n',
                RIGHT(r.reasoning_tail, 4000)
            )
            WHEN r.reasoning_tail <> '' THEN CONCAT(
                LEFT(r.reasoning_head, 6000),
                '\n[... middle of ', CAST(r.reasoning_chars AS VARCHAR), '-char reasoning omitted ...]\n',
                RIGHT(r.reasoning_tail, 4000)
            )
            ELSE LEFT(r.reasoning_head, 10000)
        END, '\n\n',
        '[FINAL RESPONSE / SUBMITTED CODE]\n',
        CASE
            WHEN r.final_response <> '' THEN LEFT(r.final_response, 5000)
            WHEN r.incomplete_reason = 'max_output_tokens' THEN '(none - generation hit max_output_tokens before emitting a final response)'
            ELSE '(none)'
        END, '\n\n',
        '[GRADER / VERIFIER EVIDENCE]\n',
        LEFT(r.grader_evidence, 3000)
    ) AS trace_text
FROM rollouts r
WHERE r.reward <= 0;
