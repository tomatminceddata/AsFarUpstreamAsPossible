#!/usr/bin/env python3
"""
step3_load_articles.py — ChromaDB -> core.documents + articles.article_vectors

Loads one row per article, plus its embedding. Run it before
step3_load_graph.py: the text chunks of the graph refer to core.documents.

WHAT TO KNOW
------------
  * Vectors are read through the Chroma client, never from its files. The
    client also replays what is still queued; reading the files silently
    dropped articles.
  * An article's identity is its normalised URL (link_key.py). If two files hold
    the same article, the one with more characters wins, ties go to the smaller
    path. The winner is always the same, so document_id never changes.
  * `published` arrives in several shapes. A date without a time zone is read as
    UTC; a date that can't be parsed is counted and reported, not guessed.
  * COPY into a temporary table, then INSERT ... ON CONFLICT: fast, and a second
    run updates rows instead of duplicating them.

EXPECTED METADATA per Chroma record: link, title, author, source, source_name,
published, char_count, vault_path (the path of the article's file, the same
path LightRAG got as file_path).

USAGE
-----
    pip install "psycopg[binary]" chromadb numpy
    export KNOWLEDGEHUB_CHROMA_ROOT=<path-to-your-chroma-store>
    # set PGHOST, PGDATABASE, PGUSER and PGPASSWORD; without PGPASSWORD the
    # script asks for a Microsoft Entra token (run `az login` first)
    python3 step3_load_articles.py --dry-run      # read and report, write nothing
    python3 step3_load_articles.py --limit 200    # a small slice for a first try
    python3 step3_load_articles.py
"""

from __future__ import annotations

import argparse
import hashlib
import os
import subprocess
import sys
from collections import Counter
from datetime import datetime, timezone
from link_key import normalise_url

CHROMA_DIR = os.path.expanduser(
    os.environ.get("KNOWLEDGEHUB_CHROMA_ROOT", "<path-to-your-chroma-store>"))

COLLECTION = "vault_articles"
EXPECTED_DIM = 768
MODEL_NAME = "nomic-ai/nomic-embed-text-v1.5"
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

BATCH = 500


# ──────────────────────────────────────────────────────────────────────
# dates
# ──────────────────────────────────────────────────────────────────────
def parse_published(raw: str, stats: Counter) -> datetime | None:
    """
    Return an aware datetime, or None.

    Anything lacking an explicit offset is pinned to UTC. Otherwise it would be
    read in the server's time zone: wrong by hours, with no error anywhere.
    """
    if not raw or not raw.strip():
        stats["empty"] += 1
        return None
    s = raw.strip()

    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
            stats["naive -> assumed UTC"] += 1
        else:
            stats["iso with offset"] += 1
        return dt
    except ValueError:
        pass

    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d", "%B %d, %Y", "%b %d, %Y", "%d %B %Y"):
        try:
            dt = datetime.strptime(s, fmt).replace(tzinfo=timezone.utc)
            stats[f"parsed '{fmt}' -> assumed UTC"] += 1
            return dt
        except ValueError:
            continue

    stats["UNPARSEABLE (stored NULL)"] += 1
    stats.setdefault("_examples", [])
    return None


# ──────────────────────────────────────────────────────────────────────
# read Chroma
# ──────────────────────────────────────────────────────────────────────
def read_chroma(limit: int | None):
    try:
        import chromadb
    except ImportError:
        sys.exit("chromadb not installed:  pip install chromadb")

    client = chromadb.PersistentClient(path=CHROMA_DIR)
    coll = client.get_collection(COLLECTION)
    total = coll.count()
    print(f"Chroma collection '{COLLECTION}': {total} records")
    if limit:
        total = min(total, limit)
        print(f"  --limit {limit}: reading {total}")

    records, offset = [], 0
    while offset < total:
        n = min(BATCH, total - offset)
        got = coll.get(limit=n, offset=offset,
                       include=["metadatas", "embeddings", "documents"])
        ids = got["ids"]
        metas = got["metadatas"] or [{}] * len(ids)
        embs = got["embeddings"]
        docs = got["documents"] or [""] * len(ids)
        for cid, meta, emb, body in zip(ids, metas, embs, docs):
            records.append({"chroma_id": cid, "meta": meta or {},
                            "embedding": emb, "body": body or ""})
        offset += n
        print(f"  read {offset}/{total}", end="\r", flush=True)
    print(f"  read {offset}/{total}   ")
    return records


def build_rows(records, pub_stats: Counter):
    """Collapse to one row per normalised URL. Deterministic winner."""
    by_url: dict[str, dict] = {}
    unparsed_examples: list[str] = []
    collisions = 0

    for r in records:
        m = r["meta"]
        link = m.get("link") or ""
        if not link.strip():
            continue                       # no identity, cannot key it
        url = normalise_url(link)
        cc = int(m.get("char_count") or 0)
        vp = m.get("vault_path") or ""

        published_raw = m.get("published") or ""
        published = parse_published(published_raw, pub_stats)
        if published is None and published_raw.strip():
            if len(unparsed_examples) < 10:
                unparsed_examples.append(published_raw)

        row = {
            "link_key": url,
            "vault_path": vp,
            "title": m.get("title") or None,
            "author": (m.get("author") or "").strip() or None,
            "source_tag": m.get("source") or None,
            "source_name": m.get("source_name") or None,
            "published": published,
            "char_count": cc,
            "content_hash": hashlib.sha256(r["body"].encode("utf-8")).hexdigest(),
            "embedding": r["embedding"],
        }

        prev = by_url.get(url)
        if prev is None:
            by_url[url] = row
        else:
            collisions += 1
            # deterministic: higher char_count wins; tie -> smaller vault_path
            if (cc, ) > (prev["char_count"], ) or (cc == prev["char_count"] and vp < prev["vault_path"]):
                by_url[url] = row

    return list(by_url.values()), collisions, unparsed_examples


# ──────────────────────────────────────────────────────────────────────
# write PostgreSQL
# ──────────────────────────────────────────────────────────────────────
def get_keyvault_password() -> str:
    print("Fetching the loader password from Key Vault ...")
    try:
        sub = subprocess.run(
            ["az", "account", "list", "--all", "--query",
             f"[?name=='{KEYVAULT_SUBSCRIPTION_NAME}'].id | [0]", "-o", "tsv"],
            capture_output=True, text=True, check=True).stdout.strip()
        return subprocess.run(
            ["az", "keyvault", "secret", "show", "--subscription", sub,
             "--vault-name", KEYVAULT, "--name", KEYVAULT_SECRET,
             "--query", "value", "-o", "tsv"],
            capture_output=True, text=True, check=True).stdout.strip()
    except Exception as exc:                      # noqa: BLE001
        sys.exit(f"could not read the password from Key Vault ({exc}). "
                 f"Set PGPASSWORD instead.")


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


def vec_literal(embedding) -> str:
    """pgvector accepts its text form: [0.1,0.2,...]."""
    return "[" + ",".join(f"{float(x):.7g}" for x in embedding) + "]"


def load(rows, dry_run: bool):
    try:
        import psycopg
    except ImportError:
        sys.exit('psycopg not installed:  pip install "psycopg[binary]"')

    if dry_run:
        print("\n--dry-run: nothing written.")
        return

    conn_str = (f"host={PGHOST} port=5432 dbname={PGDATABASE} "
                f"user={PGUSER} password={get_credential()} sslmode={PGSSLMODE}")

    print(f"push target: {PGDATABASE} on {PGHOST}")

    with psycopg.connect(conn_str, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT current_user, current_database()")
            print("connected as %s to %s" % cur.fetchone())

            # ---------- documents ----------
            cur.execute("""
                CREATE TEMP TABLE stage_documents (
                    link_key text, vault_path text, title text, author text,
                    source_tag text, source_name text, published timestamptz,
                    char_count int, content_hash text
                ) ON COMMIT DROP
            """)
            print(f"COPY {len(rows)} documents ...")
            with cur.copy("COPY stage_documents FROM STDIN") as cp:
                for r in rows:
                    cp.write_row((r["link_key"], r["vault_path"], r["title"], r["author"],
                                  r["source_tag"], r["source_name"], r["published"],
                                  r["char_count"], r["content_hash"]))

            cur.execute("""
                INSERT INTO core.documents
                    (link_key, vault_path, title, author, source_tag, source_name,
                     published, char_count, content_hash, indexed_articles_at, updated_at)
                SELECT link_key, vault_path, title, author, source_tag, source_name,
                       published, char_count, content_hash, now(), now()
                FROM stage_documents
                ON CONFLICT (link_key) DO UPDATE SET
                    vault_path   = EXCLUDED.vault_path,
                    title        = EXCLUDED.title,
                    author       = EXCLUDED.author,
                    source_tag   = EXCLUDED.source_tag,
                    source_name  = EXCLUDED.source_name,
                    published    = EXCLUDED.published,
                    char_count   = EXCLUDED.char_count,
                    content_hash = EXCLUDED.content_hash,
                    indexed_articles_at = now(),
                    updated_at   = now()
            """)
            print(f"  core.documents upserted: {cur.rowcount}")

            # ---------- vectors ----------
            cur.execute("""
                CREATE TEMP TABLE stage_vectors (
                    link_key text, embedding vector(768)
                ) ON COMMIT DROP
            """)
            print(f"COPY {len(rows)} vectors ...")
            with cur.copy("COPY stage_vectors FROM STDIN") as cp:
                for r in rows:
                    cp.write_row((r["link_key"], vec_literal(r["embedding"])))

            cur.execute("""
                INSERT INTO articles.article_vectors (document_id, embedding, model, embedded_at)
                SELECT d.document_id, s.embedding, %s, now()
                FROM stage_vectors s
                JOIN core.documents d ON d.link_key = s.link_key
                ON CONFLICT (document_id) DO UPDATE SET
                    embedding   = EXCLUDED.embedding,
                    model       = EXCLUDED.model,
                    embedded_at = now()
            """, (MODEL_NAME,))
            print(f"  articles.article_vectors upserted: {cur.rowcount}")

        conn.commit()

        with conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM core.documents")
            docs = cur.fetchone()[0]
            cur.execute("SELECT count(*) FROM articles.article_vectors")
            vecs = cur.fetchone()[0]
            cur.execute("SELECT count(*) FROM core.documents WHERE published IS NULL")
            nopub = cur.fetchone()[0]
            print(f"\nin PostgreSQL now: core.documents={docs}  article_vectors={vecs}  "
                  f"(documents without a published date: {nopub})")


def main() -> int:
    ap = argparse.ArgumentParser(description="Project ChromaDB articles into PostgreSQL.")
    ap.add_argument("--dry-run", action="store_true", help="read and report, write nothing")
    ap.add_argument("--limit", type=int, help="only read the first N Chroma records")
    args = ap.parse_args()

    print(f"push target: {PGDATABASE} on {PGHOST}")
    records = read_chroma(args.limit)
    if not records:
        sys.exit("no records read from Chroma")

    dims = {len(r["embedding"]) for r in records if r["embedding"] is not None}
    print(f"embedding dimensions seen: {dims}")
    if dims != {EXPECTED_DIM}:
        sys.exit(f"REFUSING: expected every vector to be {EXPECTED_DIM} dims, saw {dims}. "
                 f"A different model or a partial rebuild would make every distance meaningless.")

    pub_stats: Counter = Counter()
    rows, collisions, unparsed = build_rows(records, pub_stats)

    print(f"\nrecords read      : {len(records)}")
    print(f"duplicate captures: {collisions}  (same URL, two vault files)")
    print(f"documents to load : {len(rows)}")
    print("\npublished dates:")
    for k, n in sorted(((k, n) for k, n in pub_stats.items() if not k.startswith("_")),
                       key=lambda x: -x[1]):
        print(f"   {k:<34} {n}")
    if unparsed:
        print("   unparseable examples:", unparsed[:5])

    load(rows, args.dry_run)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(130)
