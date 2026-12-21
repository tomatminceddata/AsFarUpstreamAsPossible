#!/usr/bin/env python3
"""
grouping_step1_fit_communities.py — the ring groups of the Power BI page
"Entity bundle" (Deneb edge bundling). Read-only unless --write.

Until 2026-12-21 the ring grouped entities by LightRAG's entity_type. The
types don't work as groups: Excel is `content`, Power BI Service
`organization`, and "Databricks the company" vs "Databricks the platform"
can't be resolved at all. This script groups by NEIGHBORHOOD instead of KIND
and stores the result in knowledgegraph.entity_community, which
v_entity_bundle reads for `grp` (grouping_step0_schema.sql).

  ring candidates (kind = 'entity' rows of v_entity_bundle, 400 today)
    -> which canonical articles mention each one
    -> co-mention graph: two entities are linked by the articles that mention
       both, normalized as cosine  c_ab / sqrt(n_a * n_b), so a big hub such
       as Power BI Desktop does not pull everything to itself
    -> sparsified: an edge needs >= --min-co shared articles and must be among
       the --knn strongest of either endpoint
    -> Leiden (modularity with a resolution parameter)
    -> resolution scanned so that about --target groups of >= --min-size remain;
       members of smaller communities join the big group they share most with
    -> consensus: Leiden is run with --consensus seeds (50) at that resolution;
       pairs that land together in >= 30 % of the runs are clustered once more.
       A single run moved ~1/4 of the entities between seeds (v1, 2026-12-21:
       adjusted Rand 0.73; consensus 0.86)

NAMES. community-labels.txt holds "anchor = label" lines: the group
that holds the anchor entity gets the label, so a label survives a refit as
long as its anchor stays in the same neighborhood. A group without a label is
named after its 2 most mentioned members that mostly tie inside the group,
people (LightRAG type `person`) skipped. Entities with no tie to any group
get no row and show as 'other' on the ring.

OUTPUT. The resolution scan, the stability, the groups with their members and
LightRAG type, the entities between two groups, where the ambiguous ones land
and why, and how many ring relations fall inside a group (types vs
communities). Always writes out/communities-preview.csv (local file).

WRITING. Without --write the session is READ ONLY. With --write it runs
grouping_step0_schema.sql, then replaces the whole table in ONE transaction
(DELETE + INSERT), so Power BI never reads half a fit. Guard: the stability
(consensus vs a second batch of seeds) must be >= 0.8; --force overrides.
A refit regroups the ring: do it deliberately (a new topic, or many
candidates in 'other' per --status), not every week.

USAGE
-----
    python3 -m pip install numpy scipy "psycopg[binary]"   # once
    python3 -m pip install igraph leidenalg       # once
    # set PGHOST, PGDATABASE, PGUSER and PGPASSWORD for your own server.
    # Without PGPASSWORD the script asks for a Microsoft Entra token (run `az login`).
    python3 grouping_step1_fit_communities.py            # fit and report
    python3 grouping_step1_fit_communities.py --write    # fit and store
    python3 grouping_step1_fit_communities.py --status   # stored fit vs today's candidates
    python3 grouping_step1_fit_communities.py --labels-only --write
                                       # re-read the labels file, keep the stored groups
"""

import argparse
import csv
import os
import subprocess
import sys
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

import numpy as np

PGHOST = os.environ.get("PGHOST", "<your-server>.postgres.database.azure.com")
PGDATABASE = os.environ.get("PGDATABASE", "<your-database>")
PGUSER = os.environ.get("PGUSER", "<you@your-domain>")
PGSSLMODE = os.environ.get("PGSSLMODE", "require")
OSSRDBMS_SCOPE = "https://ossrdbms-aad.database.windows.net/.default"

HERE = Path(__file__).resolve().parent
SCHEMA_SQL = HERE / "grouping_step0_schema.sql"
LABELS = HERE / "community-labels.txt"
MIN_STABILITY = 0.8

DEFAULT_WATCH = ("Databricks,Power BI,Microsoft Fabric,Fabric,Power BI Service,"
                 "Excel,Power Query,SQL Server,Azure,Copilot,DAX,OneLake")

# The LightRAG type comes from the entities table: v_entity_bundle.grp is the
# community itself once the view reads entity_community.
SQL_CANDIDATES = """
SELECT v.entity_id, v.name, lower(btrim(COALESCE(e.entity_type, ''))) AS etype, v.n_docs
FROM knowledgegraph.v_entity_bundle v
JOIN knowledgegraph.entities e ON e.entity_id = v.entity_id
WHERE v.kind = 'entity'
"""

# Same mention rule as the view: surface forms -> canonical entity,
# chunks -> canonical articles. One row per (entity, article).
SQL_MENTIONS = """
WITH cand AS (
    SELECT entity_id FROM knowledgegraph.v_entity_bundle WHERE kind = 'entity'
),
canon AS (
    SELECT entity_id, COALESCE(canonical_id, entity_id) AS cid
    FROM knowledgegraph.entities
)
SELECT DISTINCT c.cid, ch.document_id
FROM knowledgegraph.entity_chunks ec
JOIN knowledgegraph.chunks ch ON ch.chunk_id = ec.chunk_id
JOIN canon c                  ON c.entity_id = ec.entity_id
WHERE c.cid IN (SELECT entity_id FROM cand)
  AND ch.document_id IN (SELECT document_id FROM core.documents_canonical)
"""

SQL_RELATIONS = """
SELECT entity_id, entity_b, n_docs
FROM knowledgegraph.v_entity_bundle
WHERE kind = 'relation'
"""


# ---------------------------------------------------------------------------
# database
# ---------------------------------------------------------------------------
def entra_token() -> str:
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
            sys.exit(f"could not obtain a Microsoft Entra token ({exc}).\n"
                     "Set PGPASSWORD, or run `az login` first.")


def connect(args, write):
    try:
        import psycopg
    except ImportError:
        sys.exit('psycopg not installed:  pip install "psycopg[binary]"')
    conn_str = args.dsn or (f"host={PGHOST} port=5432 dbname={PGDATABASE} "
                            f"user={PGUSER} password={os.environ.get('PGPASSWORD') or entra_token()} "
                            f"sslmode={PGSSLMODE}")
    conn = psycopg.connect(conn_str)
    conn.read_only = not write                    # read only unless --write
    return conn


def read(cur):
    cur.execute(SQL_CANDIDATES)
    cands = [dict(entity_id=r[0], name=r[1], etype=r[2] or "unknown", n_docs=r[3])
             for r in cur.fetchall()]
    print(f"read  candidates : {len(cands):>7,}")
    cur.execute(SQL_MENTIONS)
    pairs = cur.fetchall()
    print(f"read  mentions   : {len(pairs):>7,}  (entity x article)")
    cur.execute(SQL_RELATIONS)
    rels = cur.fetchall()
    print(f"read  relations  : {len(rels):>7,}  (LightRAG, between candidates)")
    return cands, pairs, rels


def table_exists(cur):
    cur.execute("SELECT to_regclass('knowledgegraph.entity_community') IS NOT NULL")
    return cur.fetchone()[0]


def status(cur):
    if not table_exists(cur):
        print("knowledgegraph.entity_community does not exist yet (no fit stored).")
        return
    cur.execute("SELECT max(fit_version), max(fitted_at), count(*) "
                "FROM knowledgegraph.entity_community")
    ver, at, n = cur.fetchone()
    cur.execute("""SELECT count(*), count(c.entity_id)
                   FROM knowledgegraph.v_entity_bundle v
                   LEFT JOIN knowledgegraph.entity_community c USING (entity_id)
                   WHERE v.kind = 'entity'""")
    cand, covered = cur.fetchone()
    print(f"stored fit : {ver}  fitted {at}  ({n} entities)")
    print(f"candidates : {cand}, with a stored group {covered}, shown as 'other' "
          f"{cand - covered}" + (f" ({(cand - covered) / cand:.0%})" if cand else ""))
    cur.execute("""SELECT community, community_name, count(*), round(avg(confidence)::numeric, 2)
                   FROM knowledgegraph.entity_community GROUP BY 1, 2 ORDER BY 1""")
    for c, nm, k, cf in cur.fetchall():
        print(f"  [{c}] {nm:<40} {k:>4} entities, mean confidence {cf}")


def read_labels(path):
    """'anchor = label' per line, '#' starts a comment. -> [(anchor_lower, anchor, label)]"""
    out = []
    if not path or not path.exists():
        return out
    for ln, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = line.split("#", 1)[0].strip()
        if not line:
            continue
        if "=" not in line:
            print(f"  labels line {ln} ignored (no '='): {line}")
            continue
        anchor, label = (x.strip() for x in line.split("=", 1))
        if anchor and label:
            out.append((anchor.lower(), anchor, label))
    return out


def write(conn, ids, memb, gname, conf, version):
    with conn.cursor() as cur:
        cur.execute(SCHEMA_SQL.read_text(encoding="utf-8"))
        cur.execute("DELETE FROM knowledgegraph.entity_community")
        rows = [(int(ids[v]), int(memb[v]) + 1, gname[memb[v]], float(round(conf[v], 3)), version)
                for v in range(len(ids)) if memb[v] >= 0]
        cur.executemany("INSERT INTO knowledgegraph.entity_community "
                        "(entity_id, community, community_name, confidence, fit_version) "
                        "VALUES (%s, %s, %s, %s, %s)", rows)
    conn.commit()
    print(f"\nwrote knowledgegraph.entity_community: {len(rows)} entities, "
          f"{len(set(memb.tolist()) - {-1})} groups, version {version}  (one transaction)")


def relabel(conn, labels):
    """--labels-only: keep the stored groups, apply the labels file again."""
    with conn.cursor() as cur:
        if not table_exists(cur):
            sys.exit("no stored fit yet: run with --write first")
        cur.execute("""SELECT c.community, c.community_name, lower(e.name)
                       FROM knowledgegraph.entity_community c
                       JOIN knowledgegraph.entities e USING (entity_id)""")
        members, names = defaultdict(set), {}
        for c, nm, en in cur.fetchall():
            members[c].add(en)
            names[c] = nm
        used = set()
        for c in sorted(members):
            hit = [(a, lab) for al, a, lab in labels if al in members[c] and al not in used]
            if hit:
                used.add(hit[0][0].lower())
                names[c] = hit[0][1]
                cur.execute("UPDATE knowledgegraph.entity_community SET community_name = %s "
                            "WHERE community = %s", (names[c], c))
            print(f"  [{c}] {names[c]}" + (f"   (anchor {hit[0][0]})" if hit else "   (unchanged)"))
    conn.commit()
    print("labels applied (one transaction)")


# ---------------------------------------------------------------------------
# graph and communities
# ---------------------------------------------------------------------------
def co_mention_graph(ids, pairs, min_co, knn):
    """Return (edges [(i, j, w)], co-count matrix) over the candidate index."""
    from scipy import sparse
    idx = {e: i for i, e in enumerate(ids)}
    docs = {}
    rows, cols = [], []
    for e, d in pairs:
        if e in idx:
            rows.append(idx[e])
            cols.append(docs.setdefault(d, len(docs)))
    m = sparse.csr_matrix((np.ones(len(rows), dtype=np.float32), (rows, cols)),
                          shape=(len(ids), max(len(docs), 1)))
    co = (m @ m.T).toarray()
    n = np.diag(co).copy()
    np.fill_diagonal(co, 0)
    with np.errstate(divide="ignore", invalid="ignore"):
        cos = co / np.sqrt(np.outer(n, n))
    cos[~np.isfinite(cos)] = 0
    cos[co < min_co] = 0
    # kNN sparsification: keep i-j if j is among i's knn strongest, or vice versa
    keep = np.zeros_like(cos, dtype=bool)
    for i in range(len(ids)):
        nz = np.flatnonzero(cos[i])
        if nz.size:
            top = nz[np.argsort(-cos[i, nz])[:knn]]
            keep[i, top] = True
    keep |= keep.T
    iu, ju = np.nonzero(np.triu(keep, 1))
    edges = [(int(i), int(j), float(cos[i, j])) for i, j in zip(iu, ju)]
    return edges, co, n


def leiden(n_nodes, edges, resolution, seed):
    import igraph as ig
    import leidenalg as la
    g = ig.Graph(n=n_nodes, edges=[(i, j) for i, j, _ in edges])
    g.es["weight"] = [w for _, _, w in edges]
    part = la.find_partition(g, la.RBConfigurationVertexPartition, weights="weight",
                             resolution_parameter=resolution, seed=seed, n_iterations=-1)
    return np.array(part.membership), part.quality(), g


def modularity(g, memb):
    return g.modularity(list(memb), weights="weight")


def fold_small(memb, edges, min_size):
    """Members of communities smaller than min_size join the big community they
    share most edge weight with; nodes without any tie to a big one get -1."""
    size = Counter(memb.tolist())
    big = {c for c, s in size.items() if s >= min_size}
    out = memb.copy()
    tie = defaultdict(lambda: defaultdict(float))
    for i, j, w in edges:
        tie[i][memb[j]] += w
        tie[j][memb[i]] += w
    for v in range(len(memb)):
        if memb[v] not in big:
            cand = {c: w for c, w in tie[v].items() if c in big}
            out[v] = max(cand, key=cand.get) if cand else -1
    # renumber by size, largest first; -1 (other) stays -1
    order = [c for c, _ in Counter(x for x in out.tolist() if x >= 0).most_common()]
    remap = {c: k for k, c in enumerate(order)}
    return np.array([remap.get(x, -1) for x in out.tolist()])


def ari(a, b):
    """Adjusted Rand index of two labelings (no sklearn needed)."""
    from math import comb
    n = len(a)
    cont = Counter(zip(a.tolist(), b.tolist()))
    sa = sum(comb(c, 2) for c in Counter(a.tolist()).values())
    sb = sum(comb(c, 2) for c in Counter(b.tolist()).values())
    sij = sum(comb(c, 2) for c in cont.values())
    exp = sa * sb / comb(n, 2) if n > 1 else 0
    mx = (sa + sb) / 2
    return 1.0 if mx == exp else (sij - exp) / (mx - exp)


def consensus(n_nodes, edges, resolution, seeds, min_size):
    """Co-assignment matrix over many seeds, then Leiden on that matrix.
    Pairs that share a group in >= 30 % of the runs are linked; nodes left
    alone join the big group they share most original edge weight with."""
    seeds = list(seeds)
    P = np.zeros((n_nodes, n_nodes))
    for s in seeds:
        m = fold_small(leiden(n_nodes, edges, resolution, s)[0], edges, min_size)
        P += (m[:, None] == m[None, :]) & (m[:, None] >= 0)
    P /= len(seeds)
    iu, ju = np.nonzero(np.triu(P >= 0.3, 1))
    cedges = [(int(i), int(j), float(P[i, j])) for i, j in zip(iu, ju)]
    memb, _, _ = leiden(n_nodes, cedges, 1.0, 0)
    return fold_small(memb, edges, min_size), P


def run(cands, pairs, rels, args, out_csv=None):
    cands = sorted(cands, key=lambda c: (-c["n_docs"], c["name"]))
    ids = [c["entity_id"] for c in cands]
    names = [c["name"] for c in cands]
    types = [c["etype"] or "unknown" for c in cands]
    ndocs = np.array([c["n_docs"] for c in cands])
    N = len(ids)

    edges, co, _ = co_mention_graph(ids, pairs, args.min_co, args.knn)
    deg = Counter()
    for i, j, _ in edges:
        deg[i] += 1
        deg[j] += 1
    isolated = sum(1 for v in range(N) if deg[v] == 0)
    print(f"\nco-mention graph : {N} entities, {len(edges):,} edges "
          f"(min_co {args.min_co}, knn {args.knn}), {isolated} without any edge")

    # --- resolution scan ----------------------------------------------------
    if args.resolution is not None:
        grid = [args.resolution]
    else:
        grid = [round(x, 2) for x in np.arange(0.2, 3.01, 0.1)]
    scan = []
    for r in grid:
        memb, _, g = leiden(N, edges, r, args.seed)
        folded = fold_small(memb, edges, args.min_size)
        k = len(set(folded.tolist()) - {-1})
        scan.append((r, len(set(memb.tolist())), k, modularity(g, folded)))
    print("\n=== resolution scan (groups = communities with >= "
          f"{args.min_size} members after folding the small ones) ===")
    print(f"{'resolution':>10} {'raw':>5} {'groups':>7} {'modularity':>11}")
    for r, raw, k, q in scan:
        print(f"{r:>10.2f} {raw:>5} {k:>7} {q:>11.3f}")
    res, _, k, q = min(scan, key=lambda s: (abs(s[2] - args.target), -s[3]))
    print(f"\n-> chosen resolution {res:.2f}: {k} groups at seed {args.seed}, modularity {q:.3f}"
          f"  (target {args.target}; override with --resolution)")

    # --- consensus over many seeds (one Leiden run is seed-dependent) -------
    nrun = args.consensus
    memb, P = consensus(N, edges, res, range(nrun), args.min_size)
    stab = None
    if args.stability:
        memb_b, _ = consensus(N, edges, res, range(nrun, 2 * nrun), args.min_size)
        stab = ari(memb, memb_b)
        print(f"stability        : consensus of seeds 0-{nrun - 1} vs {nrun}-{2 * nrun - 1}: "
              f"adjusted Rand {stab:.2f} (1 = identical; above ~0.8 is stable)")
    single = fold_small(leiden(N, edges, res, args.seed)[0], edges, args.min_size)
    print(f"                   consensus vs the single run at seed {args.seed}: "
          f"adjusted Rand {ari(memb, single):.2f}")
    print(f"consensus        : {len(set(memb.tolist()) - {-1})} groups from {nrun} runs")

    # --- names: labels file, else most mentioned members mostly inside ------
    s_in = np.zeros(N)
    s_all = np.zeros(N)
    for i, j, w in edges:
        s_all[i] += w
        s_all[j] += w
        if memb[i] == memb[j]:
            s_in[i] += w
            s_in[j] += w
    inside = np.divide(s_in, s_all, out=np.zeros(N), where=s_all > 0)
    groups = sorted(set(memb.tolist()) - {-1})
    gname = {}
    for c in groups:
        mem = [v for v in range(N) if memb[v] == c]
        pool = [v for v in mem if types[v] != "person"] or mem
        top = sorted(pool, key=lambda v: -(ndocs[v] * inside[v] ** 2))[:2]
        gname[c] = " · ".join(names[v] for v in top)
    labels = read_labels(Path(args.labels)) if args.labels else []
    if labels:
        lname_all = {n.lower(): v for v, n in enumerate(names)}
        used = {}
        print(f"\nlabels from {args.labels}:")
        for al, anchor, label in labels:
            v = lname_all.get(al)
            if v is None or memb[v] < 0:
                print(f"  {anchor:<24} not in any group: label '{label}' unused")
            elif memb[v] in used:
                print(f"  {anchor:<24} is in group [{memb[v] + 1}], already labelled through "
                      f"{used[memb[v]]}: '{label}' unused")
            else:
                used[memb[v]] = anchor
                gname[memb[v]] = label
                print(f"  {anchor:<24} -> [{memb[v] + 1}] {label}")
        for c in groups:
            if c not in used:
                print(f"  group [{c + 1}] has no label: automatic name '{gname[c]}'")
    gname[-1] = "other"

    # --- confidence: how often an entity sat with its final group ------------
    conf = np.zeros(N)
    alt = np.full(N, -1)
    for v in range(N):
        if memb[v] < 0:
            continue
        own = [u for u in range(N) if memb[u] == memb[v] and u != v]
        conf[v] = P[v, own].mean() if own else 1.0
        best_alt = -1.0
        for c in groups:
            if c == memb[v]:
                continue
            sc = P[v, [u for u in range(N) if memb[u] == c]].mean()
            if sc > best_alt:
                best_alt, alt[v] = sc, c

    # --- relations inside a group: types vs communities ---------------------
    pos = {e: v for v, e in enumerate(ids)}
    rr = [(pos[a], pos[b]) for a, b, _ in rels if a in pos and b in pos]
    if rr:
        in_type = sum(1 for a, b in rr if types[a] == types[b]) / len(rr)
        in_comm = sum(1 for a, b in rr if memb[a] == memb[b] and memb[a] >= 0) / len(rr)
        print(f"ring relations   : {len(rr):,} LightRAG relations; inside one group: "
              f"types {in_type:.0%}, communities {in_comm:.0%}")

    # --- groups ------------------------------------------------------------
    print("\n=== groups (largest first): members by mentions, [LightRAG type] ===")
    for c in groups + ([-1] if (memb == -1).any() else []):
        mem = sorted([v for v in range(N) if memb[v] == c], key=lambda v: -ndocs[v])
        mix = Counter(types[v] for v in mem).most_common(3)
        print(f"\n[{c + 1 if c >= 0 else '-'}] {gname[c]}   "
              f"{len(mem)} entities, {int(ndocs[mem].sum()):,} mentions   "
              f"types: {', '.join(f'{t} {n}' for t, n in mix)}")
        shown = mem[:args.show]
        print("    " + "; ".join(f"{names[v]} [{types[v]}]" for v in shown)
              + (f"; … +{len(mem) - len(shown)}" if len(mem) > len(shown) else ""))

    # --- the in-between entities ----------------------------------------
    top_ix = [v for v in range(N) if memb[v] >= 0][:150]
    shaky = sorted([v for v in top_ix if conf[v] < 0.6], key=lambda v: -ndocs[v])[:20]
    print("\n=== between two groups (top 150 by mentions, sat with their group in < 60 % "
          "of the runs) ===")
    for v in shaky:
        print(f"  {names[v]:<32} [{memb[v] + 1}] {conf[v]:.0%}   else [{alt[v] + 1}] "
              f"{gname[alt[v]]}")
    if not shaky:
        print("  none")

    # --- watch list --------------------------------------------------------
    watch = [w.strip().lower() for w in args.watch.split(",") if w.strip()]
    lname = {n.lower(): v for v, n in enumerate(names)}
    print("\n=== where the ambiguous ones land, and their strongest co-mentions ===")
    for w in watch:
        v = lname.get(w)
        if v is None:
            print(f"  {w:<20} not on the candidate list")
            continue
        nb = np.argsort(-co[v])[:4]
        why = ", ".join(f"{names[u]} ({int(co[v, u])})" for u in nb if co[v, u] > 0)
        print(f"  {names[v]:<20} -> [{memb[v] + 1 if memb[v] >= 0 else '-'}] "
              f"{gname[memb[v]]}   was {types[v]}   with: {why}")

    if out_csv:
        out_csv.parent.mkdir(parents=True, exist_ok=True)
        with out_csv.open("w", newline="", encoding="utf-8") as f:
            wr = csv.writer(f)
            wr.writerow(["entity_id", "name", "lightrag_type", "n_docs",
                         "community", "community_name", "confidence", "inside_share"])
            for v in sorted(range(N), key=lambda v: (memb[v] < 0, memb[v], -ndocs[v])):
                wr.writerow([ids[v], names[v], types[v], int(ndocs[v]),
                             memb[v] + 1 if memb[v] >= 0 else "", gname[memb[v]],
                             round(float(conf[v]), 3), round(float(inside[v]), 3)])
        print(f"\nwrote {out_csv}  (local file)")
    return dict(ids=ids, memb=memb, gname=gname, conf=conf, stability=stab)


def main():
    ap = argparse.ArgumentParser(description="Fit co-mention communities for the Entity "
                                             "bundle ring; store them with --write.")
    ap.add_argument("--write", action="store_true", help="store the fit in entity_community")
    ap.add_argument("--force", action="store_true",
                    help=f"write even below stability {MIN_STABILITY}")
    ap.add_argument("--status", action="store_true", help="report the stored fit, no fit")
    ap.add_argument("--labels-only", action="store_true",
                    help="with --write: apply the labels file to the stored groups, no fit")
    ap.add_argument("--labels", default=str(LABELS), help="anchor = label file ('' = none)")
    ap.add_argument("--version", default=f"leiden-{date.today().isoformat()}")
    ap.add_argument("--target", type=int, default=9, help="groups wanted (default 9)")
    ap.add_argument("--resolution", type=float, help="fix the Leiden resolution, no scan")
    ap.add_argument("--min-co", type=int, default=3, help="shared articles for an edge")
    ap.add_argument("--knn", type=int, default=12, help="strongest neighbors kept per entity")
    ap.add_argument("--min-size", type=int, default=6, help="smallest group of its own")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--consensus", type=int, default=50, help="Leiden runs in the consensus")
    ap.add_argument("--stability", type=int, default=1, help="1 = compare two consensus batches")
    ap.add_argument("--show", type=int, default=20, help="members printed per group")
    ap.add_argument("--watch", default=DEFAULT_WATCH, help="comma-separated names to trace")
    ap.add_argument("--csv", default=str(HERE / "out" / "communities-preview.csv"))
    ap.add_argument("--dsn", help=argparse.SUPPRESS)  # tests: a local database
    args = ap.parse_args()

    if args.status:
        with connect(args, False) as conn, conn.cursor() as cur:
            status(cur)
        return
    if args.labels_only:
        if not args.write:
            sys.exit("--labels-only changes the stored names: add --write")
        with connect(args, True) as conn:
            relabel(conn, read_labels(Path(args.labels)))
        return
    try:
        import igraph  # noqa: F401
        import leidenalg  # noqa: F401
    except ImportError:
        sys.exit("needs igraph and leidenalg:  python3 -m pip install igraph leidenalg")
    if args.write and not SCHEMA_SQL.exists():
        sys.exit(f"schema file not found: {SCHEMA_SQL}")
    with connect(args, args.write) as conn:
        with conn.cursor() as cur:
            cands, pairs, rels = read(cur)
        conn.commit()                             # end the read transaction
        fit = run(cands, pairs, rels, args, Path(args.csv))
        if not args.write:
            print("\nread only: nothing stored (add --write to store this fit)")
            return
        if (fit["stability"] is None or fit["stability"] < MIN_STABILITY) and not args.force:
            sys.exit(f"\nNOT written: stability {fit['stability']} is below {MIN_STABILITY} "
                     "(--force overrides)")
        write(conn, fit["ids"], fit["memb"], fit["gname"], fit["conf"], args.version)


if __name__ == "__main__":
    main()
