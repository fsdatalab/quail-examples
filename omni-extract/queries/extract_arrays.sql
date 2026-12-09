-- Extract repeating array/table rows across matched page chunks in one batched
-- Quail SQL query. `WHERE AI.IF(...)` skips excerpts that clearly have no rows
-- for the target array, and Quail reuses each surviving chunk's resident KV
-- cache when running `AI.MAP`.
SELECT
    c.chunk_id,
    c.doc_id,
    c.array_key,
    c.chunk_idx,
    AI.MAP(
        c.prompt_input,
        'Extract every matching row or item from the DOCUMENT EXCERPT according to the TARGET ARRAY specification. Output ONLY valid JSON in the exact format requested (no markdown fences, no commentary). Use DOCUMENT HEADER (Page 1) for document-level fields like year, account number, or currency. Return [] if no matching items appear in this excerpt.',
        2048
    ) AS items_json
FROM array_chunks c
WHERE AI.IF(
    PROMPT(
        'Does the DOCUMENT EXCERPT contain rows, entries, or continuation rows belonging to the TARGET ARRAY specified below (considering the PREVIOUS PAGE HEADING for multi-page tables)? Answer YES if matching rows appear or continue here, or NO if this excerpt clearly belongs to a different table or has no matching rows. {0}',
        c.prompt_input
    ),
    {'selectivity': 0.5}
)
