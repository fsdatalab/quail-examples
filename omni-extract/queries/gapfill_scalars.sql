-- Fill scalar fields left NULL by verbatim `AI.EXTRACT` (such as derived counts,
-- reformatted dates, or multi-line titles) in one batched `AI.MAP` SQL query.
SELECT
    s.doc_id,
    AI.MAP(
        s.prompt_input,
        'Extract ONLY the requested MISSING FIELDS from the document text as a single compact JSON object mapping each field key to its typed value (or null if truly absent). Output valid JSON only, with no markdown fences or commentary.',
        512
    ) AS scalar_json
FROM scalar_gapfill_docs s
