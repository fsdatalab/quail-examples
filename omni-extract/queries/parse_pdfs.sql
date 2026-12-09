-- Parse digital PDFs to page-separated text on CPU with Quail's built-in
-- `AI.PARSE_DOCUMENT` function (Rust `pdf-extract`, form feed '\f' between pages).
-- Scanned or unreadable PDFs return empty text or NULL and are routed to
-- `ocr_scanned_pages.sql`.
SELECT
    d.doc_id,
    AI.PARSE_DOCUMENT(d.pdf) AS doc_text
FROM documents d
WHERE NOT d.scanned
