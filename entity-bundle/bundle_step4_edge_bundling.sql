-- =====================================================================
-- bundle_step4_edge_bundling.sql: the table EdgeBundling, which the Deneb spec reads
--
-- One table structure for everything the spec can draw: objects (dots on the ring)
-- and links (curves between them). The same spec draws a knowledge hub and a
-- semantic model, only the rows and a block of settings differ.
--
-- knowledgegraph.v_edge_bundling reads knowledgegraph.v_entity_bundle and only
-- renames and reshapes its rows. Which entities and relations are on the ring,
-- the knobs and the exclusions stay in bundle_step1_entity_bundle.sql.
-- v_entity_bundle stays: the views _mentions, _attests, _focus and _docs read it.
--
--   column      object (an entity)            link (a relation)
--   ---------   ---------------------------   ------------------------------
--   kind        'object'                      'link'
--   row_key     'e:12'                        'r:12-57'  (both unchanged, the
--                                             bridge v_entity_bundle_docs uses them)
--   from_key                                  'e:12'     row_key of one end
--   to_key                                    'e:57'     row_key of the other end
--   name        label on the ring
--   arc         the community
--   type        the community, same as arc    'related'
--   direction                                 'none'
--   props       '312 articles in the hub'     '8 articles in the hub'
--   info        (empty here: a formula)       (empty)
--   note        first part of the description keywords and description
--   link_no     (empty here: link numbers)    (empty)
--
-- All columns are text, so Power BI never sums them. Articles are no rows here:
-- the visual gets them from the measure Bundle docs. The weight of a relation is
-- left out, it only decided the order of relations with the same number of articles.
--
-- In the model: load this view as EdgeBundling and relate the bridge to it,
-- v_entity_bundle_docs[row_key] many-to-one EdgeBundling[row_key]. v_entity_bundle
-- itself is no longer needed in the model.
--
-- RUN after bundle_step1 to bundle_step3 (PGHOST, PGDATABASE, PGUSER, PGPASSWORD set):
--   psql -f bundle_step4_edge_bundling.sql
--
-- Idempotent (CREATE OR REPLACE VIEW). It creates one view and changes nothing else.
-- To undo: DROP VIEW knowledgegraph.v_edge_bundling;
-- =====================================================================

\set ON_ERROR_STOP on

SELECT current_user AS running_as, current_database() AS database;

CREATE OR REPLACE VIEW knowledgegraph.v_edge_bundling AS
SELECT CASE b.kind WHEN 'entity' THEN 'object' ELSE 'link' END            AS kind,
       b.row_key,
       CASE WHEN b.kind = 'relation' THEN 'e:' || b.entity_id END         AS from_key,
       CASE WHEN b.kind = 'relation' THEN 'e:' || b.entity_b  END         AS to_key,
       b.name,
       b.grp                                                             AS arc,
       CASE b.kind WHEN 'entity' THEN b.grp ELSE 'related' END            AS type,
       CASE WHEN b.kind = 'relation' THEN 'none' END                      AS direction,
       b.n_docs || CASE b.n_docs WHEN 1 THEN ' article' ELSE ' articles' END
                || ' in the hub'                                         AS props,
       NULL::text                                                        AS info,
       NULLIF(b.info, '')                                                AS note,
       NULL::text                                                        AS link_no
FROM knowledgegraph.v_entity_bundle b
WHERE b.kind IN ('entity', 'relation');

COMMENT ON VIEW knowledgegraph.v_edge_bundling IS
  'Table EdgeBundling for the Deneb visual: v_entity_bundle as objects and links. '
  'See bundle_step4_edge_bundling.sql.';

-- GRANT SELECT ON knowledgegraph.v_edge_bundling TO <your-reader-role>;


-- ---------------------------------------------------------------------
-- Checks. The view is read once into a temporary table, which disappears
-- when psql ends.
-- ---------------------------------------------------------------------
\timing on
CREATE TEMP TABLE eb AS SELECT * FROM knowledgegraph.v_edge_bundling;
\timing off

\echo ''
\echo '=== rows per kind (my hub: 400 objects; objects + links should stay below 5,000,'
\echo '    above that the visual loses the breadcrumb when a slicer changes) ==='
SELECT kind, count(*) AS rows FROM eb GROUP BY ROLLUP (kind) ORDER BY kind;

\echo ''
\echo '=== problems (expect 0 everywhere) ==='
SELECT count(*) - count(DISTINCT row_key)                                 AS duplicate_keys,
       count(*) FILTER (WHERE kind = 'link' AND NOT EXISTS
           (SELECT 1 FROM eb o WHERE o.kind = 'object' AND o.row_key = eb.from_key)) AS links_without_from,
       count(*) FILTER (WHERE kind = 'link' AND NOT EXISTS
           (SELECT 1 FROM eb o WHERE o.kind = 'object' AND o.row_key = eb.to_key))   AS links_without_to,
       count(*) FILTER (WHERE kind = 'object' AND (name IS NULL OR arc IS NULL))     AS objects_without_name_or_arc,
       count(*) FILTER (WHERE type IS NULL OR props IS NULL)              AS rows_without_type_or_props
FROM eb;

\echo ''
\echo '=== keys of the bridge v_entity_bundle_docs that are missing here (expect 0) ==='
SELECT count(*) AS orphan_rows
FROM knowledgegraph.v_entity_bundle_docs d
WHERE NOT EXISTS (SELECT 1 FROM eb WHERE eb.row_key = d.row_key);

\echo ''
\echo '=== a few rows ==='
(SELECT kind, row_key, from_key, to_key, name, arc, type, direction, props FROM eb WHERE kind = 'object' ORDER BY row_key LIMIT 3)
UNION ALL
(SELECT kind, row_key, from_key, to_key, name, arc, type, direction, props FROM eb WHERE kind = 'link' ORDER BY row_key LIMIT 3);
