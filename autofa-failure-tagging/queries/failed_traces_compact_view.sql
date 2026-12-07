-- Build the compact trace view in plain SQL (0 GPU tokens).
--
-- Retains every phase of the reasoning in chronological order using
-- `reasoning_compact` (built from the full raw reasoning in download_data.py):
-- repeated code drafts collapse to the first and last draft, repeated re-checks
-- and restarts collapse, filler lines drop, and an explicit header states what
-- was collapsed and how many reasoning characters were removed.
-- The grader evidence, trimmed problem, and submitted code stay as before.

CREATE VIEW failed_traces_compact AS
WITH parts AS (
    SELECT
        r.*,
        CASE
            WHEN r.final_response <> '' THEN r.final_response
            WHEN r.incomplete_reason = 'max_output_tokens' THEN '(none - generation hit max_output_tokens before emitting a final response)'
            ELSE '(none)'
        END AS code_text,
        regexp_replace(r.problem, '(?s)\s*Write Python code to solve the problem\. Please place the solution code.*$', '') AS problem_text,
        COALESCE(
            array_element(
                regexp_match(
                    r.problem,
                    '(?i)([^.\n]*(any of them|any valid|any one of them|multiple (solutions|answers)|print any|any such|any answer)[^.\n]*[.]?)'
                ),
                1
            ),
            ''
        ) AS any_answer_sentence
    FROM rollouts r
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
        CASE
            WHEN CHARACTER_LENGTH(p.problem_text) <= 2000 THEN p.problem_text
            ELSE CONCAT(
                LEFT(p.problem_text, 1200),
                '\n[... problem trimmed ...]\n',
                CASE WHEN p.any_answer_sentence <> '' THEN CONCAT(p.any_answer_sentence, '\n[...]\n') ELSE '' END,
                RIGHT(p.problem_text, 800)
            )
        END, '\n\n',
        '[MODEL REASONING]\n',
        p.reasoning_compact, '\n\n',
        '[SUBMITTED CODE]\n',
        CASE
            WHEN CHARACTER_LENGTH(p.code_text) <= 5000 THEN p.code_text
            ELSE CONCAT(LEFT(p.code_text, 2500), '\n[... code trimmed ...]\n', RIGHT(p.code_text, 2500))
        END, '\n\n',
        '[GRADER / VERIFIER EVIDENCE]\n',
        LEFT(p.grader_evidence, 2000)
    ) AS trace_text
FROM parts p;
