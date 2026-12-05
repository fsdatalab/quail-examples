-- Bottom-up Round 1: Open-ended failure-mode hypothesis induction with AI.MAP.
--
-- Runs over a small stratified sample of failed rollouts (45 failures: 15 per
-- model) with NO predefined taxonomy. Returns a concise behavioral failure
-- mechanism, 1-sentence cause, and verbatim trace evidence per rollout so an
-- analyst or coding agent can cluster recurring patterns and write SQL detectors.

SELECT
    t.id AS id,
    t.model_key AS model_key,
    t.task_id AS task_id,
    t.status AS status,
    t.incomplete_reason AS incomplete_reason,
    t.tests_passed AS tests_passed,
    t.tests_total AS tests_total,
    AI.MAP(
        t.trace_text,
        'Name the concrete behavioral failure mechanism in 3 to 6 words, followed by a colon and a 1-sentence root cause visible in the reasoning, code, or grader output (never just "wrong answer" or "timeout"). Format: <short mechanism name>: <1-sentence cause>',
        48
    ) AS induced_mechanism,
    AI.EXTRACT(
        t.trace_text,
        {'evidence': 'What exact passage from the reasoning, code, or grader output best shows this behavioral failure mechanism?'}
    )['evidence'] AS evidence
FROM failed_traces t
ORDER BY t.model_key, t.task_id, t.repeat;
