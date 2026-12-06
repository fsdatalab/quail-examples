-- Build the trace context view once in plain SQL (0 GPU tokens).
--
-- Each LiveCodeBench run is a single turn. The view fills a fixed character
-- budget per failed run (reward <= 0) in priority order:
--   1. Grader evidence: error, expected vs actual output, tests passed.
--   2. Reasoning: the end first (where the model settles or loops), then the
--      start (how it read the problem), then the middle.
--   3. Submitted code, trimmed first when the budget is tight.
--   4. Problem statement, trimmed to its opening and its sample I/O, plus any
--      sentence saying that any valid answer is accepted.
-- Code and problem each reserve a minimum so the reasoning cannot crowd them
-- out. The priority order decides how many characters each section gets; the
-- sections appear in reading order: problem, reasoning, code, grader. One combined `trace_text` column lets AI.IF, AI.CLASSIFY, AI.EXTRACT,
-- and AI.EXTRACT_SPAN read the same text and share KV.

CREATE VIEW failed_traces AS
WITH parts AS (
    SELECT
        r.*,
        8000 AS budget,
        CASE WHEN r.reasoning_tail <> '' THEN r.reasoning_tail ELSE r.reasoning_head END AS reasoning_end,
        CASE WHEN r.reasoning_tail <> '' THEN r.reasoning_head ELSE '' END AS reasoning_start,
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
),
lengths AS (
    SELECT
        p.*,
        LEAST(CHARACTER_LENGTH(p.grader_evidence), 2000) AS grader_chars,
        LEAST(CHARACTER_LENGTH(p.code_text), 1500) AS code_min,
        LEAST(CHARACTER_LENGTH(p.problem_text), 2000) AS problem_min,
        CHARACTER_LENGTH(p.reasoning_end) + CHARACTER_LENGTH(p.reasoning_start) + CHARACTER_LENGTH(p.reasoning_mid) AS reasoning_available
    FROM parts p
),
reasoning_budget AS (
    SELECT
        l.*,
        GREATEST(LEAST(l.reasoning_available, l.budget - l.grader_chars - l.code_min - l.problem_min), 0) AS reasoning_shown
    FROM lengths l
),
section_budget AS (
    SELECT
        b.*,
        LEAST(CHARACTER_LENGTH(b.reasoning_end), b.reasoning_shown) AS end_chars,
        LEAST(CHARACTER_LENGTH(b.code_text), b.budget - b.grader_chars - b.reasoning_shown - b.problem_min) AS code_chars
    FROM reasoning_budget b
),
start_budget AS (
    SELECT
        s.*,
        LEAST(CHARACTER_LENGTH(s.reasoning_start), s.reasoning_shown - s.end_chars) AS start_chars,
        LEAST(CHARACTER_LENGTH(s.problem_text), s.budget - s.grader_chars - s.reasoning_shown - s.code_chars) AS problem_chars
    FROM section_budget s
),
budgeted AS (
    SELECT
        s.*,
        LEAST(CHARACTER_LENGTH(s.reasoning_mid), s.reasoning_shown - s.end_chars - s.start_chars) AS mid_chars
    FROM start_budget s
)
SELECT
    b.id,
    b.model_key,
    b.model,
    b.task_id,
    b.repeat,
    b.difficulty,
    b.status,
    b.incomplete_reason,
    b.output_tokens,
    b.tests_passed,
    b.tests_total,
    b.final_response <> '' AS has_code,
    CONCAT(
        '[PROBLEM]\n',
        CASE
            WHEN b.problem_chars >= CHARACTER_LENGTH(b.problem_text) THEN b.problem_text
            ELSE CONCAT(
                LEFT(b.problem_text, b.problem_chars * 3 / 5),
                '\n[... problem trimmed ...]\n',
                CASE WHEN b.any_answer_sentence <> '' THEN CONCAT(b.any_answer_sentence, '\n[...]\n') ELSE '' END,
                RIGHT(b.problem_text, b.problem_chars - b.problem_chars * 3 / 5)
            )
        END, '\n\n',
        '[MODEL REASONING]\n',
        CASE
            WHEN b.reasoning_chars = 0 THEN '(no reasoning trace recorded)'
            ELSE CONCAT(
                CASE WHEN b.start_chars > 0 THEN CONCAT('[start]\n', LEFT(b.reasoning_start, b.start_chars), '\n') ELSE '' END,
                CASE WHEN b.mid_chars > 0 THEN CONCAT('[... middle ...]\n', LEFT(b.reasoning_mid, b.mid_chars), '\n') ELSE '' END,
                CASE
                    WHEN b.end_chars < b.reasoning_chars THEN CONCAT('[end, last ', CAST(b.end_chars AS VARCHAR), ' of ', CAST(b.reasoning_chars AS VARCHAR), ' characters]\n')
                    ELSE ''
                END,
                RIGHT(b.reasoning_end, b.end_chars)
            )
        END, '\n\n',
        '[SUBMITTED CODE]\n',
        CASE
            WHEN b.code_chars >= CHARACTER_LENGTH(b.code_text) THEN b.code_text
            ELSE CONCAT(LEFT(b.code_text, b.code_chars / 2), '\n[... code trimmed ...]\n', RIGHT(b.code_text, b.code_chars - b.code_chars / 2))
        END, '\n\n',
        '[GRADER / VERIFIER EVIDENCE]\n',
        LEFT(b.grader_evidence, b.grader_chars)
    ) AS trace_text
FROM budgeted b;
