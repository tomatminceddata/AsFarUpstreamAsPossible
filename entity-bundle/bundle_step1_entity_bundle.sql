-- =====================================================================
-- bundle_step1_entity_bundle.sql — the table behind the Power BI page
-- "Entity bundle" (Deneb, Vega 6.4, hierarchical edge bundling)
--
-- knowledgegraph.v_entity_bundle: ONE table with three kinds of rows, because
-- a Deneb visual receives exactly one dataset:
--
--   kind = 'entity'    one row per ring leaf: the top_n canonical LightRAG
--                      entities by number of canonical articles that mention
--                      them (entity_id, name, grp = co-mention community from
--                      knowledgegraph.entity_community, 'other' without one,
--                      n_docs, info = first description segment,
--                      docs = 'id|id|…' the articles that mention it most)
--   kind = 'relation'  one row per LightRAG relation between two ring leaves,
--                      endpoints canonicalised and stored once (entity_id < entity_b),
--                      n_docs = articles whose chunks attest it, weight = summed
--                      LightRAG weight, info = keywords + description of the
--                      strongest underlying edge, docs = the attesting articles
--   kind = 'article'   one row per article referenced by any `docs` list
--                      (document_id, title, author, source_name, published)
--
-- The relations are LightRAG's reading of the CONTENT (an LLM's opinion), not
-- an exact relation like core.document_links. The visual says so on the canvas.
--
-- KNOBS (all in the `params` CTE)
--   top_n              400   CANDIDATES for the ring; the visual shows the 200 (maxLeaves)
--                            most mentioned IN THE CURRENT ARTICLE SET, so the other 200
--                            matter once a slicer narrows the set (a niche author's topics)
--   max_share          0.15  an entity in more
--                            than 15 % of the articles connects to everything
--   min_docs           3     an entity in one or two articles is noise on a ring
--   rel_per_entity     NULL  no cap: every LightRAG relation between two candidates. With a
--                            number k, a relation is kept if it is among the k strongest
--                            of EITHER endpoint (by attesting articles, then weight)
--   docs_per_entity    12    article ids in an entity's `docs`
--   docs_per_relation  6     article ids in a relation's `docs`
--
-- ⭐ 2026-12-21: grp = the entity's co-mention COMMUNITY (knowledgegraph.entity_community,
--   fitted by grouping_step1_fit_communities.py, table in
--   grouping_step0_schema.sql), no longer the bucketed LightRAG entity_type (knob
--   max_groups gone). The types answered "what kind of thing" (ambiguous: Databricks
--   company vs platform; often wrong: Excel = content); communities answer "which
--   neighborhood". A candidate without a stored community shows as 'other' until the
--   next refit. ORDER: the table must exist before this
--   file runs; it may still be empty, then every entity shows as 'other'.
--
-- ⭐ 2026-12-20: top_n 250 → 400, rel_per_entity 12 → no cap. The focus question ("what does
--   E relate to") needs E's FULL neighborhood, and the cap, not top_n, was what cut it.
--   Cap probe in bundle_step2_bridges.sql, Azure 2026-12-20 (entity + relation rows to Deneb):
--     top_n 250: cap 12 → 2,486   no cap → 3,110
--     top_n 400: cap 12 → 3,958   no cap → 5,007   ← chosen
--     top_n 600: cap 12 → 5,690   no cap → 7,129
--   (the probe ranks relations by edge count, the view by attesting articles: approximate)
--
-- EXCLUSIONS: the `excluded` CTE holds names that are not topics (ad text, footers,
-- generic words). These are examples: replace them with what you find in your data.
-- The check "the 25 biggest leaves" at the end is the place to look.
--
-- RUN (set PGHOST, PGDATABASE, PGUSER and PGPASSWORD for your own server first):
--   psql -f bundle_step1_entity_bundle.sql
--
-- Idempotent (CREATE OR REPLACE VIEW). The checks at the end print the row
-- counts per kind: Deneb 2.0 loads 30,000 rows unless "Override row limit" is on.
-- =====================================================================

\set ON_ERROR_STOP on

SELECT current_user AS running_as, current_database() AS database;

CREATE OR REPLACE VIEW knowledgegraph.v_entity_bundle AS
WITH params AS (
    SELECT 400  AS top_n,               -- 2026-12-20: was 250, see the header
           0.15 AS max_share,
           3    AS min_docs,
           NULL::int AS rel_per_entity, -- NULL = no cap. 2026-12-20: was 12, see the header
           12   AS docs_per_entity,
           6    AS docs_per_relation
),
excluded(name) AS (                      -- compared case-insensitively
    VALUES ('Carbon-Fiber Spikes'), ('Blog Post'), ('Data'), ('<a-blog-domain>'),
           ('The Power BI Team'), ('GitHub')
),
docs AS (
    SELECT document_id, title, author, source_name, published
    FROM core.documents_canonical
),
canon AS (                               -- every surface form -> its canonical entity
    SELECT entity_id, COALESCE(canonical_id, entity_id) AS cid
    FROM knowledgegraph.entities
),
mention AS (                             -- canonical entity x canonical article
    SELECT c.cid AS entity_id, ch.document_id, count(*) AS chunks
    FROM knowledgegraph.entity_chunks ec
    JOIN knowledgegraph.chunks ch ON ch.chunk_id  = ec.chunk_id
    JOIN canon c                  ON c.entity_id  = ec.entity_id
    WHERE ch.document_id IN (SELECT document_id FROM docs)
    GROUP BY 1, 2
),
freq AS (
    SELECT entity_id, count(*) AS n_docs FROM mention GROUP BY 1
),
picked AS (
    SELECT f.entity_id, e.name,
           lower(btrim(COALESCE(e.entity_type, ''))) AS etype,
           f.n_docs,
           left(btrim(split_part(COALESCE(e.description, ''), '<SEP>', 1)), 280) AS info
    FROM freq f
    JOIN knowledgegraph.entities e ON e.entity_id = f.entity_id
    WHERE f.n_docs >= (SELECT min_docs FROM params)
      AND f.n_docs <= (SELECT max_share FROM params) * (SELECT count(*) FROM docs)
      AND lower(e.name) NOT IN (SELECT lower(name) FROM excluded)
    ORDER BY f.n_docs DESC, e.name
    LIMIT (SELECT top_n FROM params)
),
nodes AS (                               -- 2026-12-21: grp from the community fit
    SELECT p.*, COALESCE(c.community_name, 'other') AS grp
    FROM picked p
    LEFT JOIN knowledgegraph.entity_community c USING (entity_id)
),
edge_map AS (                            -- LightRAG edges between two ring leaves, undirected
    SELECT ed.edge_id,
           LEAST(s.cid, d.cid)    AS a,
           GREATEST(s.cid, d.cid) AS b,
           COALESCE(ed.weight, 1) AS weight,
           ed.keywords, ed.description
    FROM knowledgegraph.edges ed
    JOIN canon s ON s.entity_id = ed.src_entity_id
    JOIN canon d ON d.entity_id = ed.dst_entity_id
    WHERE s.cid <> d.cid
      AND s.cid IN (SELECT entity_id FROM nodes)
      AND d.cid IN (SELECT entity_id FROM nodes)
),
rel_doc AS (                             -- which articles attest a relation
    SELECT m.a, m.b, ch.document_id, count(*) AS chunks
    FROM edge_map m
    JOIN knowledgegraph.edge_chunks ec ON ec.edge_id  = m.edge_id
    JOIN knowledgegraph.chunks ch      ON ch.chunk_id = ec.chunk_id
    WHERE ch.document_id IN (SELECT document_id FROM docs)
    GROUP BY 1, 2, 3
),
rel AS (
    SELECT g.*, COALESCE(n.n_docs, 0) AS n_docs
    FROM (SELECT m.a, m.b,
                 sum(m.weight) AS weight,
                 (array_agg(m.keywords    ORDER BY m.weight DESC, m.edge_id))[1] AS keywords,
                 (array_agg(m.description ORDER BY m.weight DESC, m.edge_id))[1] AS description
          FROM edge_map m
          GROUP BY m.a, m.b) g
    LEFT JOIN (SELECT a, b, count(*) AS n_docs FROM rel_doc GROUP BY a, b) n USING (a, b)
),
ends AS (                                -- each relation seen from both endpoints
    SELECT a AS node, a, b, n_docs, weight FROM rel
    UNION ALL
    SELECT b AS node, a, b, n_docs, weight FROM rel
),
kept AS (
    SELECT DISTINCT a, b
    FROM (SELECT a, b,
                 row_number() OVER (PARTITION BY node ORDER BY n_docs DESC, weight DESC, a, b) AS rk
          FROM ends) x
    WHERE (SELECT rel_per_entity FROM params) IS NULL
       OR rk <= (SELECT rel_per_entity FROM params)
),
rel_docs_top AS (
    SELECT a, b, string_agg(document_id::text, '|' ORDER BY chunks DESC, document_id DESC) AS docs
    FROM (SELECT rd.*, row_number() OVER (PARTITION BY rd.a, rd.b
                                          ORDER BY rd.chunks DESC, rd.document_id DESC) AS rn
          FROM rel_doc rd JOIN kept USING (a, b)) x
    WHERE rn <= (SELECT docs_per_relation FROM params)
    GROUP BY a, b
),
ent_docs_top AS (
    SELECT entity_id, string_agg(document_id::text, '|' ORDER BY rn) AS docs
    FROM (SELECT m.entity_id, m.document_id,
                 row_number() OVER (PARTITION BY m.entity_id
                                    ORDER BY m.chunks DESC, d.published DESC NULLS LAST,
                                             m.document_id DESC) AS rn
          FROM mention m
          JOIN nodes n ON n.entity_id   = m.entity_id
          JOIN docs  d ON d.document_id = m.document_id) x
    WHERE rn <= (SELECT docs_per_entity FROM params)
    GROUP BY entity_id
),
rows_entity AS (
    SELECT 'entity'::text AS kind, 'e:' || n.entity_id AS row_key,
           n.entity_id, NULL::bigint AS entity_b,
           n.name, n.grp, n.n_docs::int AS n_docs, NULL::double precision AS weight,
           n.info, COALESCE(t.docs, '') AS docs
    FROM nodes n LEFT JOIN ent_docs_top t USING (entity_id)
),
rows_relation AS (
    SELECT 'relation'::text AS kind, 'r:' || r.a || '-' || r.b AS row_key,
           r.a AS entity_id, r.b AS entity_b,
           NULL::text AS name, NULL::text AS grp, r.n_docs::int AS n_docs, r.weight,
           left(btrim(concat_ws(' — ', NULLIF(btrim(r.keywords), ''),
                                NULLIF(btrim(split_part(COALESCE(r.description, ''), '<SEP>', 1)), ''))), 280) AS info,
           COALESCE(t.docs, '') AS docs
    FROM rel r
    JOIN kept k USING (a, b)
    LEFT JOIN rel_docs_top t USING (a, b)
),
used_docs AS (
    SELECT DISTINCT unnest(string_to_array(docs, '|'))::bigint AS document_id
    FROM (SELECT docs FROM rows_entity UNION ALL SELECT docs FROM rows_relation) x
    WHERE docs <> ''
)
SELECT kind, row_key, entity_id, entity_b, name, grp, n_docs, weight, info, docs,
       NULL::bigint AS document_id, NULL::text AS title, NULL::text AS author,
       NULL::text AS source_name, NULL::text AS published
FROM rows_entity
UNION ALL
SELECT *, NULL::bigint, NULL::text, NULL::text, NULL::text, NULL::text
FROM rows_relation
UNION ALL
SELECT 'article', 'a:' || d.document_id,
       NULL::bigint, NULL::bigint, NULL::text, NULL::text, NULL::int, NULL::double precision,
       NULL::text, NULL::text,
       d.document_id, d.title, d.author, d.source_name, to_char(d.published, 'YYYY-MM-DD')
FROM used_docs u JOIN docs d USING (document_id);

COMMENT ON VIEW knowledgegraph.v_entity_bundle IS
  'One table for the Power BI page "Entity bundle" (Deneb edge bundling): '
  'kind = entity (top LightRAG entities), relation (LightRAG edges between them), '
  'article (the articles their docs lists point to). See bundle_step1_entity_bundle.sql.';

-- GRANT SELECT ON knowledgegraph.v_entity_bundle TO <your-reader-role>;


-- ---------------------------------------------------------------------
-- Checks
-- ---------------------------------------------------------------------
\echo ''
\echo '=== rows per kind (Deneb 2.0 default limit: 30,000 in total) ==='
\timing on
SELECT kind, count(*) AS rows FROM knowledgegraph.v_entity_bundle GROUP BY kind ORDER BY kind;
\timing off

\echo ''
\echo '=== groups on the ring (co-mention communities; other = no stored community) ==='
SELECT grp, count(*) AS entities, sum(n_docs) AS mentions
FROM knowledgegraph.v_entity_bundle WHERE kind = 'entity'
GROUP BY grp ORDER BY entities DESC;

\echo ''
\echo '=== candidates without a stored community (shown as other): refit when this grows ==='
SELECT count(*) FILTER (WHERE c.entity_id IS NULL) AS without_community, count(*) AS candidates
FROM knowledgegraph.v_entity_bundle v
LEFT JOIN knowledgegraph.entity_community c USING (entity_id)
WHERE v.kind = 'entity';

\echo ''
\echo '=== the 25 biggest leaves: look for boilerplate and add it to `excluded` ==='
SELECT name, grp, n_docs
FROM knowledgegraph.v_entity_bundle WHERE kind = 'entity'
ORDER BY n_docs DESC LIMIT 25;

\echo ''
\echo '=== relations per entity (min / median / max) and leaves without any ==='
WITH deg AS (
    SELECT e.entity_id,
           count(r.row_key) AS deg
    FROM knowledgegraph.v_entity_bundle e
    LEFT JOIN knowledgegraph.v_entity_bundle r
           ON r.kind = 'relation' AND e.entity_id IN (r.entity_id, r.entity_b)
    WHERE e.kind = 'entity'
    GROUP BY e.entity_id
)
SELECT min(deg), percentile_cont(0.5) WITHIN GROUP (ORDER BY deg) AS median, max(deg),
       count(*) FILTER (WHERE deg = 0) AS isolated
FROM deg;
