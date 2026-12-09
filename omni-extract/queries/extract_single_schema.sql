-- Standalone single-schema extraction template in one Quail SQL query.
--
-- Point this query at any table `documents(doc_id STRING, pdf BINARY)` holding
-- your own PDFs. `AI.PARSE_DOCUMENT` reads text from each PDF on CPU,
-- `AI.EXTRACT` copies every schema field verbatim from the document text while
-- sharing KV across all fields, and `AI.EXTRACT_SPAN` returns `{start, end}`
-- character positions (citations) for every extracted field at zero extra model cost.
SELECT
    d.doc_id,
    AI.EXTRACT(
        AI.PARSE_DOCUMENT(d.pdf),
        {
            'account_number': 'Bank account number printed on the statement.',
            'iban': 'Account IBAN printed in the identifier block.',
            'invoice_number': 'Invoice or statement number printed in the closing table.',
            'settlement_date': 'Closing-statement settlement date.',
            'billing_period_start': 'Start date of the billing period.',
            'billing_period_end': 'End date of the billing period.',
            'balance_at_settlement': 'Account balance at the settlement date. Copy only the numeric value as printed.'
        }
    ) AS extracted,
    AI.EXTRACT_SPAN(
        AI.PARSE_DOCUMENT(d.pdf),
        {
            'account_number': 'Bank account number printed on the statement.',
            'iban': 'Account IBAN printed in the identifier block.',
            'invoice_number': 'Invoice or statement number printed in the closing table.',
            'settlement_date': 'Closing-statement settlement date.',
            'billing_period_start': 'Start date of the billing period.',
            'billing_period_end': 'End date of the billing period.',
            'balance_at_settlement': 'Account balance at the settlement date. Copy only the numeric value as printed.'
        }
    ) AS citations
FROM documents d
