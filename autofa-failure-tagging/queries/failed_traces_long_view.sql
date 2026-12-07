-- Build the longer trace view for Pass 2 escalated runs in plain SQL (0 GPU tokens).
--
-- Shows the full problem (up to 8,000 chars), the full reasoning when it fits
-- 28,000 chars (otherwise 28,000 chars of detailed in-order compact reasoning),
-- the full submitted code (up to 8,000 chars), and the grader evidence.

CREATE VIEW failed_traces_long AS
WITH parts AS (
    SELECT
        r.*,
        CASE
            WHEN r.final_response <> '' THEN r.final_response
            WHEN r.incomplete_reason = 'max_output_tokens' THEN '(none - generation hit max_output_tokens before emitting a final response)'
            ELSE '(none)'
        END AS code_text,
        regexp_replace(r.problem, '(?s)\s*Write Python code to solve the problem\. Please place the solution code.*$', '') AS problem_text
    FROM rollouts_escalated r
    WHERE r.reward <= 0
)
SELECT
    p.id,
    p.model_key,
    p.model,
    p.task_id,
    p.repeat,
    p.difficulty,
    p.status,
    p.incomplete_reason,
    p.output_tokens,
    p.tests_passed,
    p.tests_total,
    p.final_response <> '' AS has_code,
    CONCAT(
        '[PROBLEM]\n',
        LEFT(p.problem_text, 8000), '\n\n',
        '[MODEL REASONING]\n',
        p.reasoning_long, '\n\n',
        '[SUBMITTED CODE]\n',
        LEFT(p.code_text, 8000), '\n\n',
        '[GRADER / VERIFIER EVIDENCE]\n',
        LEFT(p.grader_evidence, 2000)
    ) AS trace_text
FROM parts p;
