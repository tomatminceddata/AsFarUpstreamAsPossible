-- =====================================================================
-- step3_schema.sql — the tables for the articles and the LightRAG graph
--
-- RUN (set PGHOST, PGDATABASE, PGUSER and PGPASSWORD for your own server first):
--   psql -f step3_schema.sql
--
-- Needs the pgvector extension, because the loaders also store the embeddings.
-- On Azure Database for PostgreSQL, allow `vector` in the server parameter
-- azure.extensions and create it as an admin.
--
-- Idempotent: safe to re-run. Creates nothing that already exists.
-- =====================================================================

\set ON_ERROR_STOP on

CREATE EXTENSION IF NOT EXISTS vector;

CREATE SCHEMA IF NOT EXISTS core;
CREATE SCHEMA IF NOT EXISTS articles;
CREATE SCHEMA IF NOT EXISTS knowledgegraph;


-- ---------------------------------------------------------------------
-- core.documents — one row per article, identified by its normalised URL
-- (see link_key.py)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS core.documents (
    document_id   bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    link_key      text NOT NULL UNIQUE,   -- canonical identity, normalised
    vault_path    text NOT NULL,          -- winning capture; MAY change over time
    title         text,
    author        text,
    source_tag    text,                   -- short name of the source, e.g. MicrosoftFabricBlog
    source_name   text,                   -- display name, matches Chroma metadata
    published     timestamptz,            -- see the parsing note in the loader
    clipped       timestamptz,
    char_count    int,
    content_hash  text,                   -- sha256 of body → incremental re-projection
    indexed_articles_at timestamptz,
    indexed_graph_at    timestamptz,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS documents_source_tag_idx ON core.documents (source_tag);
CREATE INDEX IF NOT EXISTS documents_vault_path_idx ON core.documents (vault_path);
CREATE INDEX IF NOT EXISTS documents_published_idx  ON core.documents (published DESC NULLS LAST);


-- ---------------------------------------------------------------------
-- articles.article_vectors — one embedding per article
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS articles.article_vectors (
    document_id bigint PRIMARY KEY REFERENCES core.documents(document_id) ON DELETE CASCADE,
    embedding   vector(768) NOT NULL,
    model       text NOT NULL DEFAULT 'nomic-ai/nomic-embed-text-v1.5',
    embedded_at timestamptz NOT NULL DEFAULT now()
);


-- ---------------------------------------------------------------------
-- knowledgegraph — entities, relations, chunks, vectors, provenance.
-- LightRAG authors all of this; the loader only copies its output.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS knowledgegraph.entities (
    entity_id    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name         text NOT NULL UNIQUE,     -- LightRAG entity_name (a surface form)
    canonical_id bigint REFERENCES knowledgegraph.entities(entity_id),  -- NULL = is canonical
    entity_type  text,
    description  text,
    source_chunk_count int,
    lightrag_id  text UNIQUE               -- vdb_entities __id__, e.g. ent-<md5>
);

CREATE INDEX IF NOT EXISTS entities_type_idx         ON knowledgegraph.entities (entity_type);
CREATE INDEX IF NOT EXISTS entities_canonical_id_idx ON knowledgegraph.entities (canonical_id);
CREATE INDEX IF NOT EXISTS entities_lower_name_idx   ON knowledgegraph.entities (lower(name));

CREATE TABLE IF NOT EXISTS knowledgegraph.entity_vectors (
    entity_id bigint PRIMARY KEY REFERENCES knowledgegraph.entities(entity_id) ON DELETE CASCADE,
    embedding vector(768) NOT NULL
);

CREATE TABLE IF NOT EXISTS knowledgegraph.edges (
    edge_id       bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    src_entity_id bigint NOT NULL REFERENCES knowledgegraph.entities(entity_id) ON DELETE CASCADE,
    dst_entity_id bigint NOT NULL REFERENCES knowledgegraph.entities(entity_id) ON DELETE CASCADE,
    description   text,
    keywords      text,
    weight        double precision,
    lightrag_id   text UNIQUE,             -- vdb_relationships __id__, e.g. rel-<md5>
    UNIQUE (src_entity_id, dst_entity_id)
);

CREATE INDEX IF NOT EXISTS edges_src_idx ON knowledgegraph.edges (src_entity_id);
CREATE INDEX IF NOT EXISTS edges_dst_idx ON knowledgegraph.edges (dst_entity_id);

CREATE TABLE IF NOT EXISTS knowledgegraph.edge_vectors (
    edge_id   bigint PRIMARY KEY REFERENCES knowledgegraph.edges(edge_id) ON DELETE CASCADE,
    embedding vector(768) NOT NULL
);

CREATE TABLE IF NOT EXISTS knowledgegraph.chunks (
    chunk_id     bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    lightrag_id  text NOT NULL UNIQUE,     -- chunk-<md5>; the provenance join key
    document_id  bigint REFERENCES core.documents(document_id) ON DELETE CASCADE,
    chunk_index  int,
    content      text NOT NULL,
    tokens       int
);

CREATE INDEX IF NOT EXISTS chunks_document_id_idx ON knowledgegraph.chunks (document_id);

CREATE TABLE IF NOT EXISTS knowledgegraph.chunk_vectors (
    chunk_id  bigint PRIMARY KEY REFERENCES knowledgegraph.chunks(chunk_id) ON DELETE CASCADE,
    embedding vector(768) NOT NULL
);

-- provenance: mirrors kv_store_entity_chunks.json / kv_store_relation_chunks.json
CREATE TABLE IF NOT EXISTS knowledgegraph.entity_chunks (
    entity_id bigint REFERENCES knowledgegraph.entities(entity_id) ON DELETE CASCADE,
    chunk_id  bigint REFERENCES knowledgegraph.chunks(chunk_id)    ON DELETE CASCADE,
    PRIMARY KEY (entity_id, chunk_id)
);
CREATE INDEX IF NOT EXISTS entity_chunks_chunk_idx ON knowledgegraph.entity_chunks (chunk_id);

CREATE TABLE IF NOT EXISTS knowledgegraph.edge_chunks (
    edge_id  bigint REFERENCES knowledgegraph.edges(edge_id)    ON DELETE CASCADE,
    chunk_id bigint REFERENCES knowledgegraph.chunks(chunk_id)  ON DELETE CASCADE,
    PRIMARY KEY (edge_id, chunk_id)
);
CREATE INDEX IF NOT EXISTS edge_chunks_chunk_idx ON knowledgegraph.edge_chunks (chunk_id);
