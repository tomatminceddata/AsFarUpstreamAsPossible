# Entity Bundle

Part of **AsFarUpstreamAsPossible**: do the work as far upstream as possible, with the tooling of your choice. Here that is Python and SQL.

The Python and SQL behind the Entity Bundle, a hierarchical edge bundling visual for Power BI (Deneb / Vega): from the LightRAG store to the table the visual reads.

The Deneb spec and a live demo are in [this gist](https://gist.github.com/tomatminceddata/53ff9ba17f617b879e55d22a49ada16b).

> **Changed on December 26, 2026:** the visual now reads the table `EdgeBundling`, with new column names. Script 11 creates it from the main view. The scripts 1 to 10 are unchanged, so if you have run them already, you only need the new one.

## Before you start

- PostgreSQL with the `pgvector` extension, and `psql`
- Python 3 with `pip install "psycopg[binary]" chromadb numpy scipy igraph leidenalg`
- Articles in a ChromaDB collection (768-dimensional embeddings), and a LightRAG store with its default file storage

Everything in `<angle brackets>` is a placeholder. Set your own values as environment variables:

```bash
export PGHOST=<your-server> PGDATABASE=<your-database> PGUSER=<your-user> PGPASSWORD=<your-password>
export KNOWLEDGEHUB_CHROMA_ROOT=<path-to-your-chroma-store>
export KNOWLEDGEHUB_LIGHTRAG_ROOT=<path-to-your-lightrag-store>
```

On Azure, leave `PGPASSWORD` empty for the Python scripts and run `az login`: they then use a Microsoft Entra token. `psql` always needs `PGPASSWORD`. For a local server without TLS, also set `PGSSLMODE=prefer`.

## Run it, in this order

```bash
psql -f step3_schema.sql                                # tables
python3 step3_load_articles.py                          # articles
python3 step3_load_graph.py                             # LightRAG's graph
python3 step2_sync_canonicalisation.py --write --apply  # merge spellings (edit entity_canonicalisation.json first)
psql -f metagraph_step1_schema.sql                      # articles without duplicates
psql -f grouping_step0_schema.sql                       # table for the groups
psql -f bundle_step1_entity_bundle.sql                  # the main view
python3 grouping_step1_fit_communities.py --write       # the groups (edit community-labels.txt first)
psql -f bundle_step2_bridges.sql                        # mentions, attestations, focus slicer
psql -f bundle_step3_docs_bridge.sql                    # the bridge
psql -f bundle_step4_edge_bundling.sql                  # the table EdgeBundling for the visual
```

## What each script does

### 1. `step3_schema.sql`

Creates the tables for the articles and for LightRAG's graph: entities, relations, text chunks, their embeddings, and the links that say which chunk an entity or relation came from. It also creates the schemas and the `vector` extension if they are missing. You can run it again at any time, because it only creates what isn't there yet.

### 2. `step3_load_articles.py`

Reads the articles from ChromaDB and writes one row per article, plus its embedding. An article is identified by its URL, so two files with the same article become one row. Start with `--dry-run`: it reads everything, reports duplicates and dates it can't parse, and writes nothing.

### 3. `step3_load_graph.py`

Reads LightRAG's files (GraphML and JSON) and loads the entities, relations, chunks and embeddings into the tables. The large files are streamed, so memory use stays low. It also loads the links from entities and relations to their chunks, which is how the visual finds the articles behind a curve.

### 4. `step2_sync_canonicalisation.py`

Merges different spellings of the same thing, such as *Fabric* and *Microsoft Fabric*. You keep the list in `entity_canonicalisation.json`, and the script points every spelling to one canonical entity. If you remove a spelling from an entry, the next run takes that merge back. Without `--write` nothing is stored.

### 5. `metagraph_step1_schema.sql`

Creates the view `core.documents_canonical`, which everything after it reads instead of the raw articles. It keeps one row for articles with identical text, and it replaces an author's aliases with one name. The aliases live in the table `core.author_aliases`, which starts empty.

### 6. `grouping_step0_schema.sql`

Creates the table that stores the group of each entity. The groups are stored, not calculated on every refresh, so the ring keeps its order until you decide to fit it again.

### 7. `bundle_step1_entity_bundle.sql`

Creates the main view, `knowledgegraph.v_entity_bundle`: entities, relations and articles as rows of one table. It decides what can appear on the ring. All settings are at the top of the view, such as the number of candidates for the ring. The checks at the end list the most mentioned entities; use them to find names that aren't topics, and add those to the `excluded` list.

### 8. `grouping_step1_fit_communities.py`

Finds the groups for the ring. It links entities that are mentioned in the same articles, runs the Leiden algorithm 50 times, and keeps what the runs agree on. Without `--write` it only reports, and it refuses to store a result that isn't stable. `--status` shows how many entities have no group yet. The names of the groups come from `community-labels.txt`.

### 9. `bundle_step2_bridges.sql`

Creates two views that say which article mentions which entity, and which article attests which relation. A third view feeds the slicer that picks the entities to focus on. The checks at the end compare the views with the main view; the expected result is 0 differences.

### 10. `bundle_step3_docs_bridge.sql`

Combines the two views from script 9 into one bridge that uses the same key as the main view. With it, Power BI can use ordinary relationships, and the measure that counts articles becomes a simple `COUNTROWS`. In my report, this cut the DAX query for a slicer click from 5.8 seconds to 31 milliseconds.

### 11. `bundle_step4_edge_bundling.sql`

Creates `knowledgegraph.v_edge_bundling`, the table `EdgeBundling` that the visual reads. It takes the entities and relations of the main view and gives them neutral names: objects and links, with a key at both ends. The same table structure also works for other graphs, such as a semantic model, so one Deneb spec can draw them all. Load this view into Power BI instead of the main view, and relate the bridge from script 10 to it.

## The other files

- **`link_key.py`** turns a URL into the key that identifies an article. Both loaders import it, so they always build the same key. You don't run it yourself.
- **`entity_canonicalisation.json`** is the list of spellings for script 4. It holds one example entry; replace it with your own.
- **`community-labels.txt`** holds the group names for script 8, one `entity = label` per line. The group that contains the entity gets the label. The labels in the file are from my own hub.

## If other people read the database

The `GRANT` lines in the SQL files are commented out. Replace `<your-reader-role>` with your role and activate them.
