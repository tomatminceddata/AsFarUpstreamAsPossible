-- bundle_step3_docs_bridge.sql: ONE bridge for the page "Entity bundle",
-- keyed by v_entity_bundle.row_key ('e:<id>' entities, 'r:<a>-<b>' relations),
-- so Power BI can use real relationships instead of TREATAS per row.
-- Why (2026-12-20): Performance Analyzer: DAX query 5.8 s of 5.9 s.
-- Model: docs[row_key] *:1 v_entity_bundle[row_key], docs[document_id] *:1 core documents, single direction.

\set ON_ERROR_STOP on

SELECT current_user AS running_as, current_database() AS database;

CREATE OR REPLACE VIEW knowledgegraph.v_entity_bundle_docs AS
SELECT 'e:' || m.entity_id AS row_key, m.document_id, m.chunks
FROM knowledgegraph.v_entity_bundle_mentions m
UNION ALL
SELECT a.row_key, a.document_id, a.chunks
FROM knowledgegraph.v_entity_bundle_attests a;

COMMENT ON VIEW knowledgegraph.v_entity_bundle_docs IS
  'Bridge for the page "Entity bundle": v_entity_bundle.row_key (entity or relation) x canonical article. '
  'See bundle_step3_docs_bridge.sql.';

-- GRANT SELECT ON knowledgegraph.v_entity_bundle_docs TO <your-reader-role>;

\echo ''
\echo '=== rows per kind (my hub: 42,900 e: and 12,266 r:) ==='
SELECT left(row_key, 2) AS kind, count(*) AS rows, count(DISTINCT row_key) AS keys
FROM knowledgegraph.v_entity_bundle_docs GROUP BY 1 ORDER BY 1;

\echo ''
\echo '=== keys missing in v_entity_bundle (expect 0) ==='
SELECT count(*) AS orphan_rows
FROM knowledgegraph.v_entity_bundle_docs d
WHERE NOT EXISTS (SELECT 1 FROM knowledgegraph.v_entity_bundle b WHERE b.row_key = d.row_key);

\echo ''
\echo '=== row_key unique in v_entity_bundle (expect 0) ==='
SELECT count(*) - count(DISTINCT row_key) AS duplicate_keys FROM knowledgegraph.v_entity_bundle;
