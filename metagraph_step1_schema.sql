-- =====================================================================
-- metagraph_step1_schema.sql — clean articles: one row per article, one name
-- per author
--
-- core.author_aliases        the names an author appears under
-- core.documents_canonical   core.documents without duplicate articles and
--                            with the author aliases resolved. Everything
--                            downstream reads this view, not core.documents.
--
-- RUN (set PGHOST, PGDATABASE, PGUSER and PGPASSWORD for your own server first):
--   psql -f metagraph_step1_schema.sql
-- after step3_schema.sql. Idempotent: safe to re-run.
-- =====================================================================

\set ON_ERROR_STOP on

CREATE TABLE IF NOT EXISTS core.author_aliases (
    alias          text PRIMARY KEY,          -- as it appears in core.documents.author
    canonical_name text NOT NULL,
    source_tag     text,                      -- scope; NULL = applies everywhere
    note           text,
    added_at       timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS author_aliases_canonical_idx ON core.author_aliases (canonical_name);

-- INSERT INTO core.author_aliases (alias, canonical_name, source_tag, note) VALUES
--     ('<person-a-alias>', '<person-a>', '<source-tag>', 'same author, two names')
-- ON CONFLICT (alias) DO NOTHING;


-- Duplicates: articles with the same content_hash collapse to the lowest
-- document_id. COALESCE keeps articles without a hash apart from each other.
CREATE OR REPLACE VIEW core.documents_canonical AS
SELECT d.document_id,
       d.link_key,
       d.title,
       COALESCE(a.canonical_name, d.author)                AS author,
       d.author                                            AS author_raw,
       d.source_tag,
       d.source_name,
       d.published,
       d.char_count,
       (d.published IS NOT NULL)                           AS has_time_axis
FROM (
    SELECT *,
           row_number() OVER (PARTITION BY COALESCE(content_hash, link_key)
                              ORDER BY document_id) AS rn
    FROM core.documents
) d
LEFT JOIN core.author_aliases a
       ON a.alias = d.author
      AND (a.source_tag IS NULL OR a.source_tag = d.source_tag)
WHERE d.rn = 1;
