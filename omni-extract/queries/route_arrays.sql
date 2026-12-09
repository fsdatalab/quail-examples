-- Route each page chunk of a multi-array document (3+ arrays) to the exact
-- target arrays whose table or section starts or continues on those pages.
SELECT
    r.route_id,
    r.doc_id,
    r.chunk_idx,
    AI.MAP(
        r.prompt_input,
        'Return ONLY a JSON array of the integer indices of target arrays whose table, schedule, or section starts OR continues in the DOCUMENT EXCERPT below (e.g. [0, 3] or []). Use the PREVIOUS PAGE HEADING to recognize continuation pages of a multi-page table. Exclude unrelated tables. Output valid JSON only.',
        96
    ) AS matched_indices_json
FROM array_route_chunks r
