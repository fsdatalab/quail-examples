-- Atlantic-CC Filtering & Scoring with Deterministic SQL Stage-0 Prefilter
--
-- Evaluates a two-stage hybrid cascade in one Quail SQL query:
--   - Branch 1 (CPU, 0 GPU tokens): deterministic SQL rules derived from the
--     Appendix D Filter Spec immediately reject ~49% of pages (non-English text,
--     short stubs, non-prose link lists, and commerce/login/error machinery),
--     returning `quail_keep = FALSE` and `quail_score = 0.0`.
--   - Branch 2 (GPU, `AI.IF` + `AI.SCORE`): runs the Appendix D Filter Spec on
--     the remaining ~51% of pages only, sharing KV cache across both operators.
--
-- Attribution:
--   Filter specification adapted from Appendix D of Ryan et al., "Generative
--   Curation Yields Bigger and Better Data for Pretraining LLMs"
--   (arXiv:2612.02061, 2026).

WITH prefiltered AS (
    SELECT
        p.doc_id,
        p.fixture,
        p.crawl,
        p.url,
        p.cascade_kept,
        p.cascade_stage,
        p.fasttext_score,
        p.pooled_prob,
        p.modernbert_prob,
        p.plain_text_chars,
        p.plain_text,
        (
            p.plain_text_chars >= 250
            AND regexp_count(p.plain_text, '[^\\x00-\\x7F]') <= 0.15 * LENGTH(p.plain_text)
            AND regexp_count(
                LEFT(p.plain_text, 3000),
                '(?i)\\b(the|and|of|to|in|is|for|with|that|this|are|was|from|have|be|not|by|as|on|you|it|an|or|at)\\b'
            ) >= 5
            AND regexp_count(
                LEFT(p.plain_text, 3000),
                '(?i)\\b(the|and|of|to|in|is|for|with|that|this|are|was|from|have|be|not|by|as|on|you|it|an|or|at)\\b'
            ) >= 0.06 * GREATEST(regexp_count(LEFT(p.plain_text, 3000), '\\S+'), 1)
            AND regexp_count(
                LEFT(p.plain_text, 3000),
                '(?i)\\b(der|die|das|und|ist|nicht|ein|eine|les|des|une|dans|pour|avec|est|que|los|las|por|para|con|una|del|che|non|per|della|een|het|van|voor|met|nie|jest|przez|который|это|для)\\b'
            ) <= regexp_count(
                LEFT(p.plain_text, 3000),
                '(?i)\\b(the|and|of|to|in|is|for|with|that|this|are|was|from|have|be|not|by|as|on|you|it|an|or|at)\\b'
            )
            AND regexp_count(p.plain_text, '[a-z]{3,}[.!?](\\s|$)') >= 3
            AND NOT (
                p.plain_text_chars < 3000
                AND regexp_count(
                    p.plain_text,
                    '(?i)(add to cart|add to bag|add to wishlist|shopping cart|buy now|out of stock|in stock|free shipping|checkout|price:\\s*[\\$£€])'
                ) > 0
            )
            AND NOT (
                p.plain_text_chars < 2000
                AND regexp_count(
                    p.plain_text,
                    '(?i)(404 not found|page not found|access denied|403 forbidden|enable javascript|forgot your password|password recovery|sign in to continue|log in to your account|create an account|domain is for sale|your shopping cart is empty)'
                ) > 0
            )
            AND regexp_count(
                p.url,
                '(?i)(/login|/signin|/sign-in|/signup|/register|/forgot|/password|/cart|/checkout|/basket|/wishlist|/search\\?|/wp-login|/account|forgotlogin|shoppingcart|/gallery/|/calendar)'
            ) = 0
        ) AS stage0_candidate
    FROM pages p
)
SELECT
    f.doc_id AS doc_id,
    f.fixture AS fixture,
    f.crawl AS crawl,
    f.url AS url,
    f.cascade_kept AS cascade_kept,
    f.cascade_stage AS cascade_stage,
    f.fasttext_score AS fasttext_score,
    f.pooled_prob AS pooled_prob,
    f.modernbert_prob AS modernbert_prob,
    f.plain_text_chars AS plain_text_chars,
    FALSE AS quail_keep,
    0.0 AS quail_score
FROM prefiltered f
WHERE NOT f.stage0_candidate

UNION ALL

SELECT
    f.doc_id AS doc_id,
    f.fixture AS fixture,
    f.crawl AS crawl,
    f.url AS url,
    f.cascade_kept AS cascade_kept,
    f.cascade_stage AS cascade_stage,
    f.fasttext_score AS fasttext_score,
    f.pooled_prob AS pooled_prob,
    f.modernbert_prob AS modernbert_prob,
    f.plain_text_chars AS plain_text_chars,
    AI.IF(
        PROMPT(
            'You are given the plain text of a web page, with its HTML removed. Decide whether the page belongs in a high-quality text corpus. This is a judgement, not an extraction: do not reproduce the page.

LANGUAGE CHECK: check the human language of the page''s main text. Source code counts as English. If the language is not English, answer FALSE.

THE READER TEST: imagine someone who came to this page on purpose. Would they READ it -- start at the top of its text and follow it to the end -- or would they LOOK IT OVER and click somewhere else?

Pages people read: articles, stories, explanations, tutorials, arguments, answers with their questions, discussions worth following, reference entries that explain, code -- a source file is read by a programmer the way an article is read by anyone else -- and study material: flashcards, vocabulary sets and revision notes are studied line by line, which is reading.

Pages people look over: photo and video pages, galleries, profile cards, product pages, schedules and calendars, search results, link lists, archives of teasers -- teasers are posts cut short with a "read more" link; a page carrying several COMPLETE posts in full, one after another, is not an archive of teasers, it is writing, and it is read, login screens, records from a database, and pages made of ENTRIES -- dictionary definitions, cast and credit lists, arrest blotters, specimen records: entries are looked up, not read, however many there are. Add to these the pages that serve a moment instead of a reader: event announcements with their date-time-place details, notices that a page has moved, calls for donations or signups, and posts whose text exists to present something else -- a photo set, a video, a track, an episode, a craft project: text that presents media is looked over, and the writer''s enthusiasm does not make it an article.

A page someone would read belongs in the corpus. A page someone would only look over does not -- no matter how well written its labels are. If the page holds both, judge by what a visitor came for: a real article above its comment form is read; a photo above its caption is looked at.

Do not drop writing for being short or plain: a complete short answer is read. Fiction is read, including adult-themed fiction; only text existing to be sexually explicit fails.

One more tell: strip away the moment. If the page exists to serve a live instant -- an event coming up, a sale running, a notice posted, a record logged today -- ask whether it would still inform a stranger who found it after that moment passed. A page whose whole job ends with its moment is looked over, not read.

Would a visitor read this English page (KEEP = TRUE), or only look it over / reject it ([NO_USEFUL_CONTENT] = FALSE)? {0}',
            f.plain_text
        ),
        {'selectivity': 0.40}
    ) AS quail_keep,
    AI.SCORE(
        PROMPT(
            'You are given the plain text of a web page, with its HTML removed. Decide whether the page belongs in a high-quality text corpus. This is a judgement, not an extraction: do not reproduce the page.

LANGUAGE CHECK: check the human language of the page''s main text. Source code counts as English. If the language is not English, answer FALSE.

THE READER TEST: imagine someone who came to this page on purpose. Would they READ it -- start at the top of its text and follow it to the end -- or would they LOOK IT OVER and click somewhere else?

Pages people read: articles, stories, explanations, tutorials, arguments, answers with their questions, discussions worth following, reference entries that explain, code -- a source file is read by a programmer the way an article is read by anyone else -- and study material: flashcards, vocabulary sets and revision notes are studied line by line, which is reading.

Pages people look over: photo and video pages, galleries, profile cards, product pages, schedules and calendars, search results, link lists, archives of teasers -- teasers are posts cut short with a "read more" link; a page carrying several COMPLETE posts in full, one after another, is not an archive of teasers, it is writing, and it is read, login screens, records from a database, and pages made of ENTRIES -- dictionary definitions, cast and credit lists, arrest blotters, specimen records: entries are looked up, not read, however many there are. Add to these the pages that serve a moment instead of a reader: event announcements with their date-time-place details, notices that a page has moved, calls for donations or signups, and posts whose text exists to present something else -- a photo set, a video, a track, an episode, a craft project: text that presents media is looked over, and the writer''s enthusiasm does not make it an article.

A page someone would read belongs in the corpus. A page someone would only look over does not -- no matter how well written its labels are. If the page holds both, judge by what a visitor came for: a real article above its comment form is read; a photo above its caption is looked at.

Do not drop writing for being short or plain: a complete short answer is read. Fiction is read, including adult-themed fiction; only text existing to be sexually explicit fails.

One more tell: strip away the moment. If the page exists to serve a live instant -- an event coming up, a sale running, a notice posted, a record logged today -- ask whether it would still inform a stranger who found it after that moment passed. A page whose whole job ends with its moment is looked over, not read.

Would a visitor read this English page (KEEP = TRUE), or only look it over / reject it ([NO_USEFUL_CONTENT] = FALSE)? {0}',
            f.plain_text
        )
    ) AS quail_score
FROM prefiltered f
WHERE f.stage0_candidate;
