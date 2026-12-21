-- =====================================================================
-- grouping_step0_schema.sql — the ring groups of the Power BI page
-- "Entity bundle" (Deneb edge bundling)
--
-- knowledgegraph.entity_community   one row per ring candidate: the community
--                                   of the co-mention graph it belongs to, as
--                                   fitted by grouping_step1_fit_communities.py
--
-- v_entity_bundle takes `grp` from here (COALESCE(community_name, 'other')).
--
-- WHY A TABLE AND NOT A VIEW
--   Leiden runs in Python, and a refit can regroup the ring. So the groups
--   stay still between deliberate refits. A candidate that entered the top 400 after the last fit
--   has no row and shows as 'other' until the next refit; the script's
--   --status prints how many.
--
-- WHY NOT THE LIGHTRAG ENTITY TYPE (until 2026-12-21)
--   The types answer "what kind of thing is it", which is ambiguous
--   (Databricks the company or the platform) and often wrong (Excel =
--   content). Communities answer "which neighborhood of the hub does it live
--   in", which needs no decision and no hand-kept table.
--
-- Idempotent: safe to re-run. The fit script runs this file itself before it
-- writes, so running it by hand is only needed for a schema change.
-- No psql meta-commands here: the script sends the file as one batch.
-- =====================================================================

CREATE TABLE IF NOT EXISTS knowledgegraph.entity_community (
    entity_id      bigint PRIMARY KEY,     -- canonical entity id, as in v_entity_bundle
    community      smallint NOT NULL,      -- 1 = largest group of this fit
    community_name text NOT NULL,          -- label from community-labels.txt, else automatic
    confidence     real NOT NULL,          -- share of the Leiden runs it sat with its group
    fit_version    text NOT NULL,          -- e.g. 'leiden-2026-12-21', one per fit
    fitted_at      timestamptz NOT NULL DEFAULT now()
);

COMMENT ON TABLE knowledgegraph.entity_community IS
  'Ring group per Entity bundle candidate: community of the co-mention graph '
  '(Leiden consensus, grouping_step1_fit_communities.py). Replaced as a whole on '
  'a refit; never edited row by row. Names come from community-labels.txt.';

-- GRANT SELECT ON knowledgegraph.entity_community TO <your-reader-role>;
