#!/usr/bin/env python3
"""
step3_load_graph.py — LightRAG store -> knowledgegraph.{entities, edges, chunks,
                      *_vectors, *_chunks}

Run step3_load_articles.py first: chunks refer to core.documents, and this
script maps LightRAG's file_path onto those rows.

WHAT TO KNOW (LightRAG's default file storage)
----------------------------------------------
  * The vectors in the vdb_*.json files are float16, zlib-compressed and
    base64-encoded. Read as float32 they give half as many dimensions, and
    plausible-looking garbage.
  * They are not normalised. Use cosine distance, not L2.
  * The graph is undirected: each pair appears once.
  * Multiple values in source_id and file_path are joined with the literal
    "<SEP>". Relation keys are "Src<SEP>Tgt".
  * The vdb files are large, so they are streamed, not loaded with json.load().

USAGE
-----
    pip install "psycopg[binary]" chromadb numpy
    export KNOWLEDGEHUB_CHROMA_ROOT=<path-to-your-chroma-store>
    export KNOWLEDGEHUB_LIGHTRAG_ROOT=<path-to-your-lightrag-store>
    # set PGHOST, PGDATABASE, PGUSER and PGPASSWORD; without PGPASSWORD the
    # script asks for a Microsoft Entra token (run `az login` first)
    python3 step3_load_graph.py --dry-run
    python3 step3_load_graph.py
    python3 step3_load_graph.py --stages entities,edges     # a subset

    stages: entities, edges, chunks, entity_vectors, edge_vectors,
            chunk_vectors, provenance      (default: all, in this order)
    The Entity Bundle itself needs entities, edges, chunks and provenance.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import subprocess
import sys
import time
import zlib
from link_key import normalise_url
from xml.etree import ElementTree as ET

CHROMA_DIR = os.path.expanduser(
    os.environ.get("KNOWLEDGEHUB_CHROMA_ROOT", "<path-to-your-chroma-store>"))
LIGHTRAG_DIR = os.path.expanduser(
    os.environ.get("KNOWLEDGEHUB_LIGHTRAG_ROOT", "<path-to-your-lightrag-store>"))

COLLECTION   = "vault_articles"
PGHOST = os.environ.get("PGHOST", "<your-server>.postgres.database.azure.com")
PGDATABASE = os.environ.get("PGDATABASE", "<your-database>")
PGUSER = os.environ.get("PGUSER", "<you@your-domain>")
PGSSLMODE = os.environ.get("PGSSLMODE", "require")

# Optional: a dedicated loader role whose password is stored in Azure Key Vault.
LOADER_ROLE = "<your-loader-role>"
KEYVAULT = "<your-key-vault>"
KEYVAULT_SECRET = "<your-secret-name>"
KEYVAULT_SUBSCRIPTION_NAME = "<your-subscription>"
OSSRDBMS_SCOPE = "https://ossrdbms-aad.database.windows.net/.default"

SEP = "<SEP>"
EXPECTED_DIM = 768
ALL_STAGES = ["entities", "edges", "chunks",
              "entity_vectors", "edge_vectors", "chunk_vectors", "provenance"]


# ──────────────────────────────────────────────────────────────────────
# streaming readers
# ──────────────────────────────────────────────────────────────────────
def iter_vdb(path: str):
    """
    Yield each record of a nano-vectordb vdb_*.json without loading the file.

    Scans for the "data": [ array, then walks it with a brace counter that
    respects strings and escapes. Constant memory, ~1 GB/min on an SSD.
    """
    with open(path, "r", encoding="utf-8") as fh:
        buf = ""
        # find the start of the data array
        while '"data":' not in buf:
            chunk = fh.read(1 << 16)
            if not chunk:
                return
            buf += chunk
        i = buf.index('"data":')
        i = buf.index("[", i) + 1
        buf = buf[i:]

        while True:
            # find the next object start
            while True:
                j = buf.find("{")
                if j != -1:
                    break
                if "]" in buf:
                    return
                chunk = fh.read(1 << 16)
                if not chunk:
                    return
                buf = chunk
            buf = buf[j:]

            depth, k, instr, esc = 0, 0, False, False
            while True:
                while k < len(buf):
                    ch = buf[k]
                    if esc:
                        esc = False
                    elif ch == "\\":
                        esc = True
                    elif ch == '"':
                        instr = not instr
                    elif not instr:
                        if ch == "{":
                            depth += 1
                        elif ch == "}":
                            depth -= 1
                            if depth == 0:
                                yield json.loads(buf[: k + 1])
                                buf = buf[k + 1:]
                                break
                    k += 1
                else:
                    chunk = fh.read(1 << 16)
                    if not chunk:
                        return
                    buf += chunk
                    continue
                break


def decode_vector(blob: str) -> list[float]:
    """zlib+base64 -> float16 -> python floats (widened to float32 by pgvector)."""
    raw = zlib.decompress(base64.b64decode(blob))
    import numpy as np
    v = np.frombuffer(raw, dtype=np.float16)
    if v.shape[0] != EXPECTED_DIM:
        raise ValueError(f"expected {EXPECTED_DIM} dims, decoded {v.shape[0]}")
    return v.astype(np.float32).tolist()


def vec_literal(vals) -> str:
    # source is float16 (~3.3 decimal digits), so .5g is lossless and compact.
    return "[" + ",".join(f"{v:.5g}" for v in vals) + "]"


def iter_graphml(path: str):
    """Yield ('node', id, attrs) and ('edge', (src, dst), attrs), streaming."""
    keymap: dict[str, str] = {}
    ns = "{http://graphml.graphdrawing.org/xmlns}"
    for event, elem in ET.iterparse(path, events=("end",)):
        tag = elem.tag.replace(ns, "")
        if tag == "key":
            keymap[elem.attrib["id"]] = elem.attrib.get("attr.name", elem.attrib["id"])
            elem.clear()
        elif tag == "node":
            attrs = {keymap.get(d.attrib.get("key"), d.attrib.get("key")): (d.text or "")
                     for d in elem.findall(f"{ns}data")}
            yield "node", elem.attrib.get("id"), attrs
            elem.clear()
        elif tag == "edge":
            attrs = {keymap.get(d.attrib.get("key"), d.attrib.get("key")): (d.text or "")
                     for d in elem.findall(f"{ns}data")}
            yield "edge", (elem.attrib.get("source"), elem.attrib.get("target")), attrs
            elem.clear()


# ──────────────────────────────────────────────────────────────────────
# identity map: every file path -> document_id
# ──────────────────────────────────────────────────────────────────────
def build_path_map(cur) -> dict[str, int]:
    """
    vault_path -> document_id, covering every path, including duplicate
    captures whose article is stored under the other path.
    """
    import chromadb
    coll = chromadb.PersistentClient(path=CHROMA_DIR).get_collection(COLLECTION)
    total = coll.count()
    path_to_url: dict[str, str] = {}
    off = 0
    while off < total:
        got = coll.get(limit=500, offset=off, include=["metadatas"])
        for m in got["metadatas"] or []:
            vp, link = m.get("vault_path"), m.get("link")
            if vp and link:
                path_to_url[vp] = normalise_url(link)
        off += 500
    cur.execute("SELECT link_key, document_id FROM core.documents")
    url_to_id = dict(cur.fetchall())
    m = {vp: url_to_id[u] for vp, u in path_to_url.items() if u in url_to_id}
    print(f"  path map: {len(m)} vault paths -> {len(set(m.values()))} documents")
    return m


def first_path(field: str) -> str | None:
    if not field:
        return None
    return field.split(SEP)[0].strip() or None


# ──────────────────────────────────────────────────────────────────────
# db
# ──────────────────────────────────────────────────────────────────────
def get_keyvault_password() -> str:
    sub = subprocess.run(["az", "account", "list", "--all", "--query",
                          f"[?name=='{KEYVAULT_SUBSCRIPTION_NAME}'].id | [0]", "-o", "tsv"],
                         capture_output=True, text=True, check=True).stdout.strip()
    return subprocess.run(["az", "keyvault", "secret", "show", "--subscription", sub,
                           "--vault-name", KEYVAULT, "--name", KEYVAULT_SECRET,
                           "--query", "value", "-o", "tsv"],
                          capture_output=True, text=True, check=True).stdout.strip()


def entra_token() -> str:
    """Microsoft Entra access token, used as the password.

    Prefers azure-identity, falls back to the az CLI (`az login`).
    """
    try:
        from azure.identity import DefaultAzureCredential
        return DefaultAzureCredential().get_token(OSSRDBMS_SCOPE).token
    except Exception:                             # noqa: BLE001
        try:
            return subprocess.run(
                ["az", "account", "get-access-token",
                 "--resource-type", "oss-rdbms", "--query", "accessToken", "-o", "tsv"],
                capture_output=True, text=True, check=True).stdout.strip()
        except Exception as exc:                  # noqa: BLE001
            sys.exit(
                f"could not obtain a Microsoft Entra token ({exc}).\n"
                'Either `pip install azure-identity` and sign in, or run `az login`.\n'
            )


def get_credential() -> str:
    """Password or Entra token, depending on who we connect as.

    Order:
      1. PGPASSWORD   explicit password
      2. Key Vault    only when connecting as LOADER_ROLE
      3. Entra token  the default
    """
    pw = os.environ.get("PGPASSWORD")
    if pw:
        return pw
    if PGUSER == LOADER_ROLE:
        return get_keyvault_password()
    return entra_token()


class Timer:
    def __init__(self, label): self.label, self.t = label, time.time()
    def done(self, n=None):
        d = time.time() - self.t
        rate = f"  ({n/d:,.0f}/s)" if n and d > 0 else ""
        print(f"  {self.label}: {n:,} rows in {d:,.1f}s{rate}" if n is not None
              else f"  {self.label}: {d:,.1f}s")


# ──────────────────────────────────────────────────────────────────────
# stages
# ──────────────────────────────────────────────────────────────────────
def stage_entities(cur, graphml):
    t = Timer("entities")
    cur.execute("CREATE TEMP TABLE s_ent (name text, entity_type text, description text) ON COMMIT DROP")
    n = 0
    with cur.copy("COPY s_ent FROM STDIN") as cp:
        for kind, ident, a in iter_graphml(graphml):
            if kind != "node":
                continue
            name = a.get("entity_id") or ident
            if not name:
                continue
            cp.write_row((name, a.get("entity_type") or None, a.get("description") or None))
            n += 1
    cur.execute("""
        INSERT INTO knowledgegraph.entities (name, entity_type, description)
        SELECT name, entity_type, description FROM s_ent
        ON CONFLICT (name) DO UPDATE SET
            entity_type = EXCLUDED.entity_type,
            description = EXCLUDED.description
    """)
    t.done(n)


def stage_edges(cur, graphml):
    t = Timer("edges")
    cur.execute("""CREATE TEMP TABLE s_edge (src text, dst text, description text,
                   keywords text, weight double precision) ON COMMIT DROP""")
    n = 0
    with cur.copy("COPY s_edge FROM STDIN") as cp:
        for kind, ident, a in iter_graphml(graphml):
            if kind != "edge":
                continue
            src, dst = ident
            if not src or not dst:
                continue
            try:
                w = float(a.get("weight")) if a.get("weight") else None
            except ValueError:
                w = None
            cp.write_row((src, dst, a.get("description") or None, a.get("keywords") or None, w))
            n += 1
    cur.execute("""
        INSERT INTO knowledgegraph.edges (src_entity_id, dst_entity_id, description, keywords, weight)
        SELECT es.entity_id, ed.entity_id, s.description, s.keywords, s.weight
        FROM s_edge s
        JOIN knowledgegraph.entities es ON es.name = s.src
        JOIN knowledgegraph.entities ed ON ed.name = s.dst
        ON CONFLICT (src_entity_id, dst_entity_id) DO UPDATE SET
            description = EXCLUDED.description,
            keywords    = EXCLUDED.keywords,
            weight      = EXCLUDED.weight
    """)
    t.done(n)


def stage_chunks(cur, path_map):
    """Rows from vdb_chunks (has full_doc_id + file_path); tokens from the KV store."""
    t = Timer("chunks")
    tokens = {}
    kv = os.path.join(LIGHTRAG_DIR, "kv_store_text_chunks.json")
    if os.path.exists(kv):
        with open(kv, "r", encoding="utf-8") as fh:
            tokens = {k: v.get("tokens") for k, v in json.load(fh).items()}

    cur.execute("""CREATE TEMP TABLE s_chunk (lightrag_id text, document_id bigint,
                   content text, tokens int) ON COMMIT DROP""")
    n, unmapped = 0, 0
    with cur.copy("COPY s_chunk FROM STDIN") as cp:
        for r in iter_vdb(os.path.join(LIGHTRAG_DIR, "vdb_chunks.json")):
            cid = r.get("__id__")
            if not cid:
                continue
            fp = first_path(r.get("file_path", ""))
            doc_id = path_map.get(fp)
            if doc_id is None:
                unmapped += 1
            cp.write_row((cid, doc_id, r.get("content") or "", tokens.get(cid)))
            n += 1
    cur.execute("""
        INSERT INTO knowledgegraph.chunks (lightrag_id, document_id, content, tokens)
        SELECT lightrag_id, document_id, content, tokens FROM s_chunk
        ON CONFLICT (lightrag_id) DO UPDATE SET
            document_id = EXCLUDED.document_id,
            content     = EXCLUDED.content,
            tokens      = EXCLUDED.tokens
    """)
    t.done(n)
    if unmapped:
        print(f"    NOTE: {unmapped} chunks had no matching document (file not in Chroma)")


def _vector_stage(cur, label, vdb_file, temp_ddl, key_fn, insert_sql):
    t = Timer(label)
    cur.execute(temp_ddl)
    n = 0
    with cur.copy(f"COPY {label}_stage FROM STDIN") as cp:
        for r in iter_vdb(os.path.join(LIGHTRAG_DIR, vdb_file)):
            blob = r.get("vector")
            if not blob:
                continue
            key = key_fn(r)
            if key is None:
                continue
            cp.write_row((*key, vec_literal(decode_vector(blob))))
            n += 1
            if n % 20000 == 0:
                print(f"    {label}: {n:,} uploaded", end="\r", flush=True)
    cur.execute(insert_sql)
    t.done(n)


def stage_entity_vectors(cur):
    _vector_stage(
        cur, "entity_vectors", "vdb_entities.json",
        "CREATE TEMP TABLE entity_vectors_stage (name text, embedding vector(768)) ON COMMIT DROP",
        lambda r: (r["entity_name"],) if r.get("entity_name") else None,
        """INSERT INTO knowledgegraph.entity_vectors (entity_id, embedding)
           SELECT e.entity_id, s.embedding
           FROM entity_vectors_stage s JOIN knowledgegraph.entities e ON e.name = s.name
           ON CONFLICT (entity_id) DO UPDATE SET embedding = EXCLUDED.embedding""")


def stage_edge_vectors(cur):
    _vector_stage(
        cur, "edge_vectors", "vdb_relationships.json",
        "CREATE TEMP TABLE edge_vectors_stage (src text, dst text, embedding vector(768)) ON COMMIT DROP",
        lambda r: (r["src_id"], r["tgt_id"]) if r.get("src_id") and r.get("tgt_id") else None,
        """INSERT INTO knowledgegraph.edge_vectors (edge_id, embedding)
           SELECT g.edge_id, s.embedding
           FROM edge_vectors_stage s
           JOIN knowledgegraph.entities es ON es.name = s.src
           JOIN knowledgegraph.entities ed ON ed.name = s.dst
           JOIN knowledgegraph.edges g
             ON (g.src_entity_id = es.entity_id AND g.dst_entity_id = ed.entity_id)
             OR (g.src_entity_id = ed.entity_id AND g.dst_entity_id = es.entity_id)
           ON CONFLICT (edge_id) DO UPDATE SET embedding = EXCLUDED.embedding""")


def stage_chunk_vectors(cur):
    _vector_stage(
        cur, "chunk_vectors", "vdb_chunks.json",
        "CREATE TEMP TABLE chunk_vectors_stage (lightrag_id text, embedding vector(768)) ON COMMIT DROP",
        lambda r: (r["__id__"],) if r.get("__id__") else None,
        """INSERT INTO knowledgegraph.chunk_vectors (chunk_id, embedding)
           SELECT c.chunk_id, s.embedding
           FROM chunk_vectors_stage s JOIN knowledgegraph.chunks c ON c.lightrag_id = s.lightrag_id
           ON CONFLICT (chunk_id) DO UPDATE SET embedding = EXCLUDED.embedding""")


def stage_provenance(cur):
    t = Timer("entity_chunks")
    p = os.path.join(LIGHTRAG_DIR, "kv_store_entity_chunks.json")
    cur.execute("CREATE TEMP TABLE s_ec (name text, lightrag_id text) ON COMMIT DROP")
    n = 0
    with open(p, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    with cur.copy("COPY s_ec FROM STDIN") as cp:
        for name, v in data.items():
            for cid in v.get("chunk_ids", []):
                cp.write_row((name, cid)); n += 1
    del data
    cur.execute("""
        INSERT INTO knowledgegraph.entity_chunks (entity_id, chunk_id)
        SELECT DISTINCT e.entity_id, c.chunk_id
        FROM s_ec s JOIN knowledgegraph.entities e ON e.name = s.name
                    JOIN knowledgegraph.chunks   c ON c.lightrag_id = s.lightrag_id
        ON CONFLICT DO NOTHING""")
    t.done(n)

    t = Timer("edge_chunks")
    p = os.path.join(LIGHTRAG_DIR, "kv_store_relation_chunks.json")
    cur.execute("CREATE TEMP TABLE s_rc (src text, dst text, lightrag_id text) ON COMMIT DROP")
    n = 0
    with open(p, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    with cur.copy("COPY s_rc FROM STDIN") as cp:
        for key, v in data.items():
            if SEP not in key:
                continue
            src, dst = key.split(SEP, 1)
            for cid in v.get("chunk_ids", []):
                cp.write_row((src, dst, cid)); n += 1
    del data
    cur.execute("""
        INSERT INTO knowledgegraph.edge_chunks (edge_id, chunk_id)
        SELECT DISTINCT g.edge_id, c.chunk_id
        FROM s_rc s
        JOIN knowledgegraph.entities es ON es.name = s.src
        JOIN knowledgegraph.entities ed ON ed.name = s.dst
        JOIN knowledgegraph.edges g
          ON (g.src_entity_id = es.entity_id AND g.dst_entity_id = ed.entity_id)
          OR (g.src_entity_id = ed.entity_id AND g.dst_entity_id = es.entity_id)
        JOIN knowledgegraph.chunks c ON c.lightrag_id = s.lightrag_id
        ON CONFLICT DO NOTHING""")
    t.done(n)


# ──────────────────────────────────────────────────────────────────────
def main() -> int:
    ap = argparse.ArgumentParser(description="Project LightRAG's graph into PostgreSQL.")
    ap.add_argument("--dry-run", action="store_true", help="check inputs, write nothing")
    ap.add_argument("--stages", default=",".join(ALL_STAGES),
                    help=f"comma-separated subset of: {', '.join(ALL_STAGES)}")
    args = ap.parse_args()
    print(f"push target: {PGDATABASE} on {PGHOST}")
    stages = [s.strip() for s in args.stages.split(",") if s.strip()]
    bad = [s for s in stages if s not in ALL_STAGES]
    if bad:
        sys.exit(f"unknown stage(s): {bad}. Valid: {ALL_STAGES}")

    graphml = os.path.join(LIGHTRAG_DIR, "graph_chunk_entity_relation.graphml")
    for f in [graphml, "vdb_entities.json", "vdb_relationships.json", "vdb_chunks.json"]:
        p = f if os.path.isabs(f) else os.path.join(LIGHTRAG_DIR, f)
        if not os.path.exists(p):
            sys.exit(f"missing input: {p}")
        print(f"  {os.path.basename(p):<38} {os.path.getsize(p)/1e6:>8.1f} MB")

    if args.dry_run:
        r = next(iter_vdb(os.path.join(LIGHTRAG_DIR, "vdb_entities.json")))
        v = decode_vector(r["vector"])
        print(f"\nsample entity : {r.get('entity_name')!r}")
        print(f"decoded dims  : {len(v)}  first 4: {[round(x,5) for x in v[:4]]}")
        print(f"stages        : {stages}")
        print("\n--dry-run: nothing written.")
        return 0

    try:
        import psycopg
    except ImportError:
        sys.exit('psycopg not installed:  pip install "psycopg[binary]"')

    conn_str = (f"host={PGHOST} port=5432 dbname={PGDATABASE} "
                f"user={PGUSER} password={get_credential()} sslmode={PGSSLMODE}")
    overall = time.time()
    with psycopg.connect(conn_str, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT current_user, current_database()")
            print("connected as %s to %s\n" % cur.fetchone())

            path_map = build_path_map(cur) if "chunks" in stages else {}

            if "entities" in stages:       stage_entities(cur, graphml)
            if "edges" in stages:          stage_edges(cur, graphml)
            if "chunks" in stages:         stage_chunks(cur, path_map)
            if "entity_vectors" in stages: stage_entity_vectors(cur)
            if "edge_vectors" in stages:   stage_edge_vectors(cur)
            if "chunk_vectors" in stages:  stage_chunk_vectors(cur)
            if "provenance" in stages:     stage_provenance(cur)

        conn.commit()

        with conn.cursor() as cur:
            print("\nin PostgreSQL now:")
            for t in ["core.documents", "articles.article_vectors",
                      "knowledgegraph.entities", "knowledgegraph.entity_vectors",
                      "knowledgegraph.edges", "knowledgegraph.edge_vectors",
                      "knowledgegraph.chunks", "knowledgegraph.chunk_vectors",
                      "knowledgegraph.entity_chunks", "knowledgegraph.edge_chunks"]:
                cur.execute(f"SELECT count(*) FROM {t}")
                print(f"   {t:<34} {cur.fetchone()[0]:>9,}")

    print(f"\ntotal {time.time()-overall:,.1f}s")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(130)
