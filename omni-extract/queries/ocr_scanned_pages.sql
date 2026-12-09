-- Render scanned (or image-only) PDF pages to PNGs on CPU with `AI.PDF_PAGES`
-- and transcribe each page with `AI.MAP` using Qwen4-35B-A3B's vision tower.
SELECT
    p.doc_id,
    p.u['page'] AS page_num,
    AI.MAP(
        p.u['image'],
        'Transcribe all text, tables, form fields, and checkboxes on this page verbatim in reading order. Mark checked boxes as [X] and unchecked boxes as [ ]. Separate table columns with | and keep all numbers exact. Output only the page transcription.',
        2560
    ) AS page_text
FROM (
    SELECT
        d.doc_id,
        UNNEST(AI.PDF_PAGES(d.pdf, 1536)) AS u
    FROM scanned_documents d
) p
