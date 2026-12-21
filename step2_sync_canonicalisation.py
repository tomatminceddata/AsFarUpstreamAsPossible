#!/usr/bin/env python3
"""
step2_sync_canonicalisation.py — one entity per thing, however it is spelled

LightRAG extracts "Fabric" and "Microsoft Fabric" as two entities. A curated
JSON file says which spellings belong together. This script stores the file in
curation.knowledgehub_entity_canonicalisation and, with --apply, resolves it
onto knowledgegraph.entities.canonical_id.

THE FILE (entity_canonicalisation.json): a list of objects

    [
      {
        "canonical": "Microsoft Fabric",
        "variants": ["Microsoft Fabric", "Fabric"],
        "rationale": "Same product, short and long name",
        "comment": "",
        "fate": "COLLAPSE",
        "not_a_variant_of": []
      }
    ]

    fate (optional, default COLLAPSE)
      COLLAPSE       the variants fold into the canonical name
      KEEP_SEPARATE  the variants fold too, but this concept must never be merged
                     into another one
      EXCLUDE        not a concept; nothing folds
    not_a_variant_of (optional): concepts it is easily confused with

THE APPLY IS A RECONCILIATION. It sets canonical_id where the file says so and
clears it where the file no longer does, so a decision can be taken back.

USAGE
-----
    pip install "psycopg[binary]"
    # set PGHOST, PGDATABASE, PGUSER and PGPASSWORD; without PGPASSWORD the
    # script asks for a Microsoft Entra token (run `az login` first)
    python3 step2_sync_canonicalisation.py                  # dry run, writes nothing
    python3 step2_sync_canonicalisation.py --write          # store the file
    python3 step2_sync_canonicalisation.py --write --apply  # store and resolve
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.types.json import Json

CANON_JSON = Path(os.environ.get(
    "KH_CANON_JSON", Path(__file__).resolve().parent / "entity_canonicalisation.json"))

AZ_SCHEMA = "curation"
AZ_TABLE = "knowledgehub_entity_canonicalisation"
AZ_FQ = f"{AZ_SCHEMA}.{AZ_TABLE}"

PGHOST = os.environ.get("PGHOST", "<your-server>.postgres.database.azure.com")
PGDATABASE = os.environ.get("PGDATABASE", "<your-database>")
PGUSER = os.environ.get("PGUSER", "<you@your-domain>")
PGSSLMODE = os.environ.get("PGSSLMODE", "require")
PGPASSWORD = os.environ.get("PGPASSWORD", "")

_OSSRDBMS_SCOPE = "https://ossrdbms-aad.database.windows.net/.default"

VALID_FATES = {"COLLAPSE", "KEEP_SEPARATE", "EXCLUDE"}
COLS = ["canonical", "variants", "rationale", "comment",
        "fate", "not_a_variant_of"]

# psycopg reads JSONB as Python lists; wrap them in Json() before writing.
JSONB_COLS = {"variants", "not_a_variant_of"}
_JSONB_IDX = [COLS.index(c) for c in COLS if c in JSONB_COLS]


def _for_insert(row: tuple) -> tuple:
    """Re-wrap the JSONB columns so a read row can be written back."""
    out = list(row)
    for i in _JSONB_IDX:
        out[i] = Json(out[i])
    return tuple(out)


# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------
def _entra_token() -> str:
    try:
        from azure.identity import DefaultAzureCredential

        return DefaultAzureCredential().get_token(_OSSRDBMS_SCOPE).token
    except Exception:
        return subprocess.run(
            ["az", "account", "get-access-token", "--resource-type", "oss-rdbms",
             "--query", "accessToken", "-o", "tsv"],
            capture_output=True, text=True, check=True,
        ).stdout.strip()


def db_connect():
    return psycopg.connect(
        f"host={PGHOST} port=5432 dbname={PGDATABASE} "
        f"user={PGUSER} password={PGPASSWORD or _entra_token()} sslmode={PGSSLMODE}",
        autocommit=False,
    )


# ---------------------------------------------------------------------------
# Pre-flight: fail with the missing GRANT, not halfway through
# ---------------------------------------------------------------------------
def preflight(conn, need_apply: bool) -> None:
    problems: list[str] = []
    with conn.cursor() as cur:
        cur.execute("SELECT current_user, current_database()")
        who, db = cur.fetchone()
        print(f"  Connected as {who} to {db}")

        cur.execute("SELECT has_schema_privilege(%s, 'USAGE')", (AZ_SCHEMA,))
        if not cur.fetchone()[0]:
            problems.append(f"GRANT USAGE ON SCHEMA {AZ_SCHEMA} TO {who};")

        cur.execute(
            "SELECT to_regclass(%s) IS NOT NULL", (AZ_FQ,)
        )
        table_exists = cur.fetchone()[0]

        if not table_exists:
            cur.execute("SELECT has_schema_privilege(%s, 'CREATE')", (AZ_SCHEMA,))
            if not cur.fetchone()[0]:
                problems.append(f"GRANT CREATE ON SCHEMA {AZ_SCHEMA} TO {who};")
        else:
            cur.execute(
                "SELECT has_table_privilege(%s, 'INSERT') "
                "   AND has_table_privilege(%s, 'UPDATE')", (AZ_FQ, AZ_FQ)
            )
            if not cur.fetchone()[0]:
                problems.append(f"GRANT INSERT, UPDATE ON {AZ_FQ} TO {who};")

        if need_apply:
            cur.execute(
                "SELECT to_regclass('knowledgegraph.entities') IS NOT NULL")
            if not cur.fetchone()[0]:
                problems.append(
                    "knowledgegraph.entities does not exist — run step3_schema.sql first.")
            else:
                cur.execute(
                    "SELECT has_table_privilege('knowledgegraph.entities', 'UPDATE')")
                if not cur.fetchone()[0]:
                    problems.append(
                        f"GRANT UPDATE ON knowledgegraph.entities TO {who};")
            if table_exists:
                cur.execute("SELECT has_table_privilege(%s, 'SELECT')", (AZ_FQ,))
                if not cur.fetchone()[0]:
                    problems.append(f"GRANT SELECT ON {AZ_FQ} TO {who};")

    if problems:
        print("\n  REFUSING TO RUN, missing privileges or tables:\n")
        for p in problems:
            print(f"      {p}")
        raise SystemExit(6)


# ---------------------------------------------------------------------------
# DDL
# ---------------------------------------------------------------------------
DDL = f"""
CREATE TABLE IF NOT EXISTS {AZ_FQ} (
    canonical         TEXT         PRIMARY KEY,
    variants          JSONB        NOT NULL,
    rationale         TEXT         NOT NULL,
    comment           TEXT         NOT NULL,
    loaded_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    fate              TEXT         NOT NULL DEFAULT 'COLLAPSE',
    not_a_variant_of  JSONB        NOT NULL DEFAULT '[]'::jsonb
);
-- Separate ALTERs: CREATE TABLE IF NOT EXISTS does nothing when the table
-- already exists, so it would never add these to a table created earlier.
ALTER TABLE {AZ_FQ} ADD COLUMN IF NOT EXISTS fate TEXT NOT NULL DEFAULT 'COLLAPSE';
ALTER TABLE {AZ_FQ} ADD COLUMN IF NOT EXISTS not_a_variant_of JSONB NOT NULL DEFAULT '[]'::jsonb;
"""

# A GIN index makes the apply's unnest-and-join cheap.
INDEX_DDL = f"""
CREATE INDEX IF NOT EXISTS knowledgehub_entity_canon_variants_gin
    ON {AZ_FQ} USING gin (variants);
"""

# ---------------------------------------------------------------------------
# Read and check the curated file
# ---------------------------------------------------------------------------
def read_json() -> list[tuple]:
    """Rows in COLS order, sorted by canonical. Refuses a file that contradicts itself."""
    if not CANON_JSON.is_file():
        raise SystemExit(f"ERROR: file not found: {CANON_JSON}\n"
                         "       Set KH_CANON_JSON, or put the file next to this script.")
    entries = json.loads(CANON_JSON.read_text(encoding="utf-8"))
    rows, claimed, problems = [], {}, []
    for e in entries:
        name = e["canonical"]
        variants = list(dict.fromkeys([name, *e.get("variants", [])]))
        fate = e.get("fate", "COLLAPSE")
        if fate not in VALID_FATES:
            problems.append(f"{name!r}: unknown fate {fate!r}")
        for v in variants:
            if v in claimed:
                problems.append(f"{v!r} is claimed by both {claimed[v]!r} and {name!r}")
            claimed[v] = name
        rows.append((name, variants, e.get("rationale", ""), e.get("comment", ""),
                     fate, e.get("not_a_variant_of", [])))
    if problems:
        raise SystemExit("ERROR: nothing was written, the file contradicts itself:\n  "
                         + "\n  ".join(problems))
    return sorted(rows)


# ---------------------------------------------------------------------------
# Upsert
# ---------------------------------------------------------------------------
def upsert(conn, rows) -> dict:
    """Always writes. The DRY RUN is the surrounding transaction, not a skip.

    Skipping the INSERT would make --apply read an empty map and report the
    opposite of what the real run does. So: do the work, then roll it back.
    """
    with conn.cursor() as cur:
        cur.execute(
            sql.SQL("SELECT {} FROM {}.{}").format(
                sql.SQL(", ").join(map(sql.Identifier, COLS)),
                sql.Identifier(AZ_SCHEMA), sql.Identifier(AZ_TABLE))
        )
        before = {r[0]: r for r in cur.fetchall()}

    ins = upd = same = 0
    for r in rows:
        prev = before.get(r[0])
        if prev is None:
            ins += 1
        elif tuple(prev) != tuple(r):
            upd += 1
        else:
            same += 1
    db_only = sorted(set(before) - {r[0] for r in rows})

    if rows:
        others = [c for c in COLS if c != "canonical"]
        stmt = sql.SQL(
            "INSERT INTO {}.{} ({}) VALUES ({}) "
            "ON CONFLICT (canonical) DO UPDATE SET {}, loaded_at = now()"
        ).format(
            sql.Identifier(AZ_SCHEMA), sql.Identifier(AZ_TABLE),
            sql.SQL(", ").join(map(sql.Identifier, COLS)),
            sql.SQL(", ").join(sql.Placeholder() * len(COLS)),
            sql.SQL(", ").join(
                sql.SQL("{c} = EXCLUDED.{c}").format(c=sql.Identifier(c))
                for c in others),
        )
        with conn.cursor() as cur:
            cur.executemany(stmt, [_for_insert(r) for r in rows])

    return {"inserted": ins, "updated": upd, "unchanged": same,
            "db_only": db_only}


# ---------------------------------------------------------------------------
# Apply: skip EXCLUDE, set AND clear
# ---------------------------------------------------------------------------
_CHAINS = f"""
SELECT k1.canonical AS a, k2.canonical AS b
FROM {AZ_FQ} k1
JOIN {AZ_FQ} k2
  ON jsonb_exists(k2.variants, k1.canonical)
WHERE k1.canonical <> k2.canonical
  AND k1.fate <> 'EXCLUDE' AND k2.fate <> 'EXCLUDE'
"""

_RESOLVE = f"""
CREATE TEMP TABLE _res ON COMMIT DROP AS
SELECT DISTINCT ve.entity_id AS variant_id, ce.entity_id AS canon_id
FROM {AZ_FQ} k
CROSS JOIN LATERAL jsonb_array_elements_text(k.variants) AS v(name)
JOIN knowledgegraph.entities ve ON ve.name = v.name
JOIN knowledgegraph.entities ce ON ce.name = k.canonical
WHERE k.fate <> 'EXCLUDE'          -- COLLAPSE and KEEP_SEPARATE both fold their own variants
  AND ve.entity_id <> ce.entity_id -- the canonical is in its own variants list; skip the self-map
"""

_SET = """
UPDATE knowledgegraph.entities e
SET canonical_id = r.canon_id
FROM _res r
WHERE e.entity_id = r.variant_id
  AND e.canonical_id IS DISTINCT FROM r.canon_id
"""

_CLEAR = """
UPDATE knowledgegraph.entities e
SET canonical_id = NULL
WHERE e.canonical_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM _res r WHERE r.variant_id = e.entity_id)
"""

_EXCLUDED_PRESENT = f"""
SELECT count(*)
FROM {AZ_FQ} k
CROSS JOIN LATERAL jsonb_array_elements_text(k.variants) AS v(name)
JOIN knowledgegraph.entities e ON e.name = v.name
WHERE k.fate = 'EXCLUDE'
"""


def apply_map(conn, write: bool) -> None:
    with conn.cursor() as cur:
        cur.execute(_CHAINS)
        chains = cur.fetchall()
    if chains:
        print("\n  ⚠️  CHAINED MAPPINGS — A's canonical is claimed as a variant by B.")
        print("      The apply resolves one level, so A's variants would point at A,")
        print("      not at B. Flatten these before applying:")
        for a, b in chains[:20]:
            print(f"        {a!r} is a variant of {b!r}")
        raise SystemExit("Refusing to apply while chains exist.")

    with conn.cursor() as cur:
        cur.execute(_RESOLVE)
        cur.execute("SELECT count(*) FROM _res")
        n_res = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM knowledgegraph.entities "
                    "WHERE canonical_id IS NOT NULL")
        before = cur.fetchone()[0]
        cur.execute(_SET)
        n_set = cur.rowcount
        cur.execute(_CLEAR)
        n_clear = cur.rowcount
        cur.execute("SELECT count(*) FROM knowledgegraph.entities "
                    "WHERE canonical_id IS NOT NULL")
        after = cur.fetchone()[0]
        cur.execute(_EXCLUDED_PRESENT)
        n_excl = cur.fetchone()[0]

    print(f"\n  Variant->canonical pairs resolving to real entities : {n_res}")
    print(f"  canonical_id set/changed                            : {n_set}")
    print(f"  canonical_id CLEARED (map no longer says)           : {n_clear}")
    print(f"  aliases before -> after                             : {before} -> {after}")

    if n_excl:
        print(f"\n  ℹ️  {n_excl} EXCLUDE-fated surface form(s) still exist as entities.")
        print("      They are left untouched here: `canonical_id` has no way to")
        print("      say 'not a concept'.")
    # Indexes maintain themselves; the planner's statistics do not. Before this
    # runs, pg_stats may still read canonical_id as all-NULL and skip
    # entities_canonical_id_idx entirely.
    #
    # ANALYZE by a non-owner only raises a WARNING and reports success, so don't
    # trust the call; check the result.
    #
    # Run it in dry runs too: pg_statistic is transactional, so the rollback
    # undoes it, and exercising the path is the point of a dry run.
    null_frac = None
    try:
        with conn.cursor() as cur:
            cur.execute("ANALYZE knowledgegraph.entities")
            cur.execute(
                "SELECT null_frac FROM pg_stats WHERE schemaname='knowledgegraph' "
                "AND tablename='entities' AND attname='canonical_id'")
            row = cur.fetchone()
            null_frac = row[0] if row else None
    except Exception as exc:  # noqa: BLE001
        print(f"\n  ⚠️  ANALYZE raised: {exc}")

    if after == 0 or (null_frac is not None and null_frac < 1.0):
        print(f"  planner statistics                                  : "
              f"ANALYZE confirmed (null_frac={null_frac})")
    else:
        print("\n  ⚠️  ANALYZE DID NOT TAKE EFFECT — the non-owner WARNING path.")
        print(f"      {after} entities carry a canonical_id but the planner still")
        print(f"      reads the column as {null_frac!r} NULL. The canonicalisation")
        print("      commits fine; only the statistics are stale. Run as the owner:")
        print("        ANALYZE knowledgegraph.entities;")


# ---------------------------------------------------------------------------
def main() -> int:
    ap = argparse.ArgumentParser(
        description="Idempotent upsert of the canonicalisation map into PostgreSQL, "
                    "plus a reconciling apply onto entities.canonical_id.")
    ap.add_argument("--write", action="store_true",
                    help="Actually write. Without it everything is rolled back.")
    ap.add_argument("--apply", action="store_true",
                    help="Also resolve the map onto knowledgegraph.entities.canonical_id.")
    args = ap.parse_args()

    print(f"Source: {CANON_JSON}")
    print(f"Target: {PGUSER}@{PGHOST}/{PGDATABASE}")
    print(f"Mode  : {'WRITE' if args.write else 'DRY RUN (everything rolled back)'}\n")

    rows = read_json()
    fates: dict[str, int] = {}
    forms = 0
    for r in rows:
        fates[r[4]] = fates.get(r[4], 0) + 1
        forms += len(r[1])
    print(f"  Source rows: {len(rows)}   surface forms: {forms}")
    print("  By fate: " + "  ".join(f"{k}={v}" for k, v in sorted(fates.items())))

    conn = db_connect()
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {AZ_SCHEMA}")
        preflight(conn, need_apply=args.apply)

        with conn.cursor() as cur:
            cur.execute(DDL)
            cur.execute(INDEX_DDL)

        t0 = time.time()
        res = upsert(conn, rows)
        print(f"\n  Upsert ({time.time()-t0:.1f}s):")
        print(f"    inserted  : {res['inserted']}")
        print(f"    updated   : {res['updated']}")
        print(f"    unchanged : {res['unchanged']}")

        if res["db_only"]:
            print(f"\n  ⚠️  {len(res['db_only'])} row(s) in the database but not in the file.")
            print("      NOT deleted. Decide whether they belong:")
            for k in res["db_only"][:25]:
                print(f"        {k!r}")
        else:
            print("\n  No extra rows in the database: both sides agree.")

        if args.apply:
            apply_map(conn, args.write)

        if args.write:
            conn.commit()
            print("\n✅ Committed.")
        else:
            conn.rollback()
            print("\n  DRY RUN complete — everything rolled back. Nothing was written.")
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
