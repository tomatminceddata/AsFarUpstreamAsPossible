-- =====================================================================
-- bundle_step2_bridges.sql — the two bridge tables that let the page
-- "Entity bundle" answer questions about a SET OF ARTICLES
--
-- The idea (2026-12-20): every ordinary slicer defines a set of articles
-- (author, source, date: filters on core.documents). The visual shows the
-- knowledge inside that set. Power BI computes the per-set numbers with
-- measures, through these two bridges:
--
--   knowledgegraph.v_entity_bundle_mentions   entity_id, document_id, chunks
--       which ring entity is mentioned in which canonical article
--   knowledgegraph.v_entity_bundle_attests    row_key, document_id, chunks
--       which canonical article attests which ring relation
--       (row_key = the relation row's key in v_entity_bundle, 'r:<a>-<b>')
--
-- Plus knowledgegraph.v_entity_bundle_focus (entity_id, entity, type, articles): the table
-- behind the Entity focus slicer.
--
-- Both bridges cover only what v_entity_bundle can put on the ring, so they stay small.
-- The full lists (not the top 12 / top 6 of the view's `docs` column) are
-- what the measures count and rank.
--
-- In the model: both relate many-to-one to 'core documents'[document_id],
-- single direction, so an author slicer filters them. 'knowledgegraph
-- v_entity_bundle' itself must NOT relate to 'core documents' (that emptied
-- the visual: entity and relation rows have no document_id).
--
-- RUN after bundle_step1_entity_bundle.sql (PGHOST, PGDATABASE, PGUSER, PGPASSWORD set):
--   psql -f bundle_step2_bridges.sql
--
-- Idempotent (CREATE OR REPLACE VIEW). Read the checks at the end, especially
-- the CAP PROBE: it decides whether v_entity_bundle should send more.
-- =====================================================================

\set ON_ERROR_STOP on

SELECT current_user AS running_as, current_database() AS database;

CREATE OR REPLACE VIEW knowledgegraph.v_entity_bundle_mentions AS
WITH ring AS (
    SELECT entity_id FROM knowledgegraph.v_entity_bundle WHERE kind = 'entity'
),
canon AS (
    SELECT entity_id, COALESCE(canonical_id, entity_id) AS cid
    FROM knowledgegraph.entities
)
SELECT c.cid AS entity_id, ch.document_id, count(*)::int AS chunks
FROM knowledgegraph.entity_chunks ec
JOIN knowledgegraph.chunks ch ON ch.chunk_id = ec.chunk_id
JOIN canon c                  ON c.entity_id = ec.entity_id
WHERE c.cid IN (SELECT entity_id FROM ring)
  AND ch.document_id IN (SELECT document_id FROM core.documents_canonical)
GROUP BY 1, 2;

COMMENT ON VIEW knowledgegraph.v_entity_bundle_mentions IS
  'Bridge for the page "Entity bundle": ring entity x canonical article that mentions it. '
  'See bundle_step2_bridges.sql.';

CREATE OR REPLACE VIEW knowledgegraph.v_entity_bundle_attests AS
WITH rel AS (
    SELECT row_key, entity_id AS a, entity_b AS b
    FROM knowledgegraph.v_entity_bundle WHERE kind = 'relation'
),
canon AS (
    SELECT entity_id, COALESCE(canonical_id, entity_id) AS cid
    FROM knowledgegraph.entities
),
edge_map AS (                              -- same canonicalisation as v_entity_bundle
    SELECT ed.edge_id, LEAST(s.cid, d.cid) AS a, GREATEST(s.cid, d.cid) AS b
    FROM knowledgegraph.edges ed
    JOIN canon s ON s.entity_id = ed.src_entity_id
    JOIN canon d ON d.entity_id = ed.dst_entity_id
    WHERE s.cid <> d.cid
)
SELECT r.row_key, ch.document_id, count(*)::int AS chunks
FROM rel r
JOIN edge_map m                    ON m.a = r.a AND m.b = r.b
JOIN knowledgegraph.edge_chunks ec ON ec.edge_id = m.edge_id
JOIN knowledgegraph.chunks ch      ON ch.chunk_id = ec.chunk_id
WHERE ch.document_id IN (SELECT document_id FROM core.documents_canonical)
GROUP BY 1, 2;

COMMENT ON VIEW knowledgegraph.v_entity_bundle_attests IS
  'Bridge for the page "Entity bundle": ring relation (row_key) x canonical article that attests it. '
  'See bundle_step2_bridges.sql.';

-- The table behind the "Entity focus" slicer: the ring candidates, one row each.
-- Disconnected in the model (a parameter, not a filter). A view of its own, because the
-- first version (Table.SelectRows + RenameColumns in Power Query) failed to load with
-- "A cyclic reference was encountered during evaluation" (2026-12-20); every other table
-- in the model is a plain navigation to one view, and so is this one now.
CREATE OR REPLACE VIEW knowledgegraph.v_entity_bundle_focus AS
SELECT entity_id, name AS entity, grp AS type, n_docs AS articles
FROM knowledgegraph.v_entity_bundle
WHERE kind = 'entity';

COMMENT ON VIEW knowledgegraph.v_entity_bundle_focus IS
  'Slicer table "Entity focus" for the page "Entity bundle": the ring candidates. See bundle_step2_bridges.sql.';

-- GRANT SELECT ON knowledgegraph.v_entity_bundle_mentions,
--                 knowledgegraph.v_entity_bundle_attests,
--                 knowledgegraph.v_entity_bundle_focus
--     TO <your-reader-role>;


-- ---------------------------------------------------------------------
-- Checks
-- ---------------------------------------------------------------------
\echo ''
\echo '=== bridge sizes ==='
\timing on
SELECT 'mentions' AS bridge, count(*) AS rows, count(DISTINCT document_id) AS articles
FROM knowledgegraph.v_entity_bundle_mentions
UNION ALL
SELECT 'attests', count(*), count(DISTINCT document_id)
FROM knowledgegraph.v_entity_bundle_attests;
\timing off

\echo ''
\echo '=== consistency with v_entity_bundle.n_docs (expect 0 and 0) ==='
-- ⚠️ 2026-12-20: the first version counted per row with a correlated subquery. Each
-- bridge view re-reads v_entity_bundle (~3.4 s), so 2,265 rows took hours. Now every
-- view is read once and joined.
\timing on
WITH b AS (
    SELECT kind, entity_id, row_key, n_docs
    FROM knowledgegraph.v_entity_bundle WHERE kind IN ('entity', 'relation')
),
m AS (SELECT entity_id, count(*) AS n FROM knowledgegraph.v_entity_bundle_mentions GROUP BY 1),
a AS (SELECT row_key,   count(*) AS n FROM knowledgegraph.v_entity_bundle_attests  GROUP BY 1)
SELECT count(*) FILTER (WHERE b.kind = 'entity'   AND b.n_docs <> COALESCE(m.n, 0)) AS entity_mismatches,
       count(*) FILTER (WHERE b.kind = 'relation' AND b.n_docs <> COALESCE(a.n, 0)) AS relation_mismatches
FROM b
LEFT JOIN m ON b.kind = 'entity'   AND m.entity_id = b.entity_id
LEFT JOIN a ON b.kind = 'relation' AND a.row_key   = b.row_key;
\timing off

\echo ''
\echo '=== CAP PROBE: relations if v_entity_bundle sent more (top_n entities, cap per entity) ==='
\echo '    Deneb now receives entity + relation rows only (articles travel inside a measure),'
\timing on
\echo '    so the budget is ~30,000 minus top_n. Chosen 2026-12-20: top_n 400, no cap. Approximate: ranks relations by edge count.'
WITH canon AS (
    SELECT entity_id, COALESCE(canonical_id, entity_id) AS cid FROM knowledgegraph.entities
),
docs AS (SELECT document_id FROM core.documents_canonical),
freq AS (
    SELECT c.cid AS entity_id, count(DISTINCT ch.document_id) AS n_docs
    FROM knowledgegraph.entity_chunks ec
    JOIN knowledgegraph.chunks ch ON ch.chunk_id = ec.chunk_id
    JOIN canon c ON c.entity_id = ec.entity_id
    WHERE ch.document_id IN (SELECT document_id FROM docs)
    GROUP BY 1
),
ranked AS (                                -- same rules as v_entity_bundle, excluded list aside
    SELECT f.entity_id, row_number() OVER (ORDER BY f.n_docs DESC, e.name) AS rk
    FROM freq f JOIN knowledgegraph.entities e ON e.entity_id = f.entity_id
    WHERE f.n_docs >= 3 AND f.n_docs <= 0.15 * (SELECT count(*) FROM docs)
),
pairs AS (
    SELECT LEAST(s.cid, d.cid) AS a, GREATEST(s.cid, d.cid) AS b, count(*) AS w
    FROM knowledgegraph.edges ed
    JOIN canon s ON s.entity_id = ed.src_entity_id
    JOIN canon d ON d.entity_id = ed.dst_entity_id
    WHERE s.cid <> d.cid
    GROUP BY 1, 2
),
ranked_pairs AS (
    SELECT p.a, p.b, p.w, GREATEST(ra.rk, rb.rk) AS need_n
    FROM pairs p
    JOIN ranked ra ON ra.entity_id = p.a
    JOIN ranked rb ON rb.entity_id = p.b
),
grid AS (
    SELECT n.top_n, k.cap FROM (VALUES (250), (400), (600)) n(top_n)
    CROSS JOIN (VALUES (12), (25), (50), (100000)) k(cap)
),
ends AS (
    SELECT g.top_n, g.cap, x.node, x.a, x.b,
           row_number() OVER (PARTITION BY g.top_n, g.cap, x.node ORDER BY x.w DESC, x.a, x.b) AS r
    FROM grid g
    JOIN (SELECT a AS node, a, b, w, need_n FROM ranked_pairs
          UNION ALL SELECT b, a, b, w, need_n FROM ranked_pairs) x
      ON x.need_n <= g.top_n
)
SELECT top_n,
       CASE WHEN cap = 100000 THEN 'none' ELSE cap::text END AS cap_per_entity,
       count(DISTINCT (a, b)) AS relations,
       top_n + count(DISTINCT (a, b)) AS deneb_rows
FROM ends
WHERE r <= cap
GROUP BY top_n, cap
ORDER BY top_n, cap;
\timing off
