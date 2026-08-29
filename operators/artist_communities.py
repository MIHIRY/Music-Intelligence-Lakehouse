"""Taste communities: Louvain over the artist similarity graph.

THE ONE PHASE 4 COMPONENT THAT IS NOT A dbt MODEL. Community detection is
iterative and global -- Louvain repeatedly moves nodes between communities and
re-aggregates the graph until modularity stops improving. That is not a SELECT.
Expressing it in SQL would mean a driver loop issuing a query per pass, which
is a worse version of what networkx already does in memory.

INPUT IS gold.rpt_similar_artists, whose columns are FROZEN in plan.md's
"STEP 0 -- FROZEN COLUMN CONTRACT": `artist_name`, `similar_artist`,
`similarity` (double, cosine, 0..1), `pair_count`, `neighbour_rank`. Only the
first three are read here -- neighbour_rank is redundant because the mart is
already capped at 20 neighbours, and pair_count is explainability for the
Copilot, not a Louvain input.

The mart may not exist yet while Phase 4 is still landing. That is handled, not
fatal: see `build_artist_communities`. Every decision this module makes lives
in `detect_communities`, which takes plain edge tuples and is covered by
tests/test_artist_communities.py on a synthetic graph, so none of it is blocked
on the mart arriving.

WHY THE GRAPH IS BOUNDED TO ~5k ARTISTS. Louvain is near-linear in edges, so
the cost is not the algorithm -- it is that the tail is noise. An artist with
six lifetime plays gets neighbours from a handful of co-listeners, and those
edges attach genuine communities to each other through people who happened to
play one obscure track. Bounding to the head by play count keeps every edge
backed by real co-listening. 5k artists x 20 neighbours is a ~100k-edge graph
that Louvain partitions in seconds.
"""

import os

import duckdb
import networkx as nx

# dbt-duckdb materialises the `gold` schema of this project as `main_gold`.
GOLD_SCHEMA = "main_gold"

DEFAULT_TOP_ARTISTS = 5000

# Undirected edges, already symmetrised and deduplicated.
#
# rpt_similar_artists SYMMETRISES fct_artist_pairs: the frozen contract states
# that A->B and B->A are separate rows, so filtering on artist_name returns a
# complete neighbour list. Louvain wants an undirected graph. Feeding it both
# rows of a pair would count that pair's weight twice, while a pair that fell
# outside one side's top 20 counts once -- silently rewarding mutual
# neighbours in the modularity score. least/greatest normalises the pair and
# max() collapses it to a single edge.
#
# Cosine is symmetric, so the two directions carry the SAME similarity value
# whenever both exist; max() is a tie-break, not a choice between two numbers.
EDGE_SQL = """
    with top_artists as (
        select artist_name
        from {schema}.fct_artist_daily
        group by artist_name
        order by sum(play_count) desc
        limit ?
    )
    select
        least(s.artist_name, s.similar_artist)    as artist_a,
        greatest(s.artist_name, s.similar_artist) as artist_b,
        max(s.similarity)                         as weight
    from {schema}.rpt_similar_artists s
    -- BOTH endpoints must be in the head. Joining only the source side would
    -- pull the entire tail back in as neighbours and undo the bound.
    join top_artists a on a.artist_name = s.artist_name
    join top_artists b on b.artist_name = s.similar_artist
    where s.artist_name != s.similar_artist
      and s.similarity > 0
    group by 1, 2
"""


def load_edges(con, top_artists=DEFAULT_TOP_ARTISTS, schema=GOLD_SCHEMA):
    """Undirected (artist_a, artist_b, weight) tuples for the top artists."""
    return [tuple(r) for r in
            con.execute(EDGE_SQL.format(schema=schema), [top_artists]).fetchall()]


def detect_communities(edges, seed=42, resolution=1.0):
    """Partition `edges` into communities. Returns rows ready for Parquet.

    Deterministic in two separate ways, both of which matter:

      * Louvain visits nodes in a random order, so it needs a fixed `seed` or
        the same graph partitions differently on every DAG run.
      * even with a fixed partition, networkx returns a LIST OF SETS, and set
        iteration order is not the assignment order. Sorting the communities
        (largest first, ties by first artist name) before numbering them is
        what makes community_id 3 mean the same group tomorrow as it does
        today. Without it every nightly build reshuffles the ids and any
        dashboard filtered on one follows a different community each day.
    """
    graph = nx.Graph()
    for artist_a, artist_b, weight in edges:
        graph.add_edge(artist_a, artist_b, weight=weight)

    if graph.number_of_nodes() == 0:
        return []

    communities = nx.community.louvain_communities(
        graph, weight="weight", seed=seed, resolution=resolution
    )
    communities.sort(key=lambda c: (-len(c), min(c)))

    rows = []
    for community_id, members in enumerate(communities):
        for artist in sorted(members):
            rows.append({
                "artist_name": artist,
                "community_id": community_id,
                "community_size": len(members),
            })
    return rows


def write_communities(rows, out_path):
    """Write `rows` to Parquet, replacing whatever was there."""
    con = duckdb.connect()
    try:
        con.execute("SET enable_progress_bar=false")
        # Exactly the three columns plan.md freezes for this artifact.
        con.execute(
            "CREATE TABLE dim (artist_name VARCHAR, community_id INTEGER, "
            "community_size INTEGER)"
        )
        if rows:
            con.executemany(
                "INSERT INTO dim VALUES (?, ?, ?)",
                [(r["artist_name"], r["community_id"], r["community_size"])
                 for r in rows],
            )
        con.execute("COPY dim TO ? (FORMAT parquet)", [str(out_path).replace("\\", "/")])
    finally:
        con.close()
    return len(rows)


def build_artist_communities(duckdb_path, silver_dir,
                             top_artists=DEFAULT_TOP_ARTISTS, seed=42,
                             schema=GOLD_SCHEMA, log=print):
    """Read the similarity graph, partition it, write artist_communities.parquet.

    WHAT read_only=True DOES AND DOES NOT BUY, measured 2026-08-28 with a
    second process holding the file:

      * it DOES forbid writes -- a CREATE on the connection raises
        "Cannot execute statement of type CREATE ... attached in read-only
        mode". So this can never become DuckDB's second writer, whatever the
        task ordering later becomes.
      * it does NOT make this a concurrent reader. Opening read-only while
        another process holds the file is REFUSED outright, with an
        os-specific lock error. It fails loudly; it never returns a stale or
        torn read.

    So read_only is the safety net, not the concurrency story. What actually
    makes this work is the DAG: the task sits between dbt_test and
    export_marts_to_postgres, both of which have exited by the time it runs,
    and max_active_runs=1 keeps a second DAG run out.

    A MISSING MART IS NOT FATAL. Phase 4's models land on their own schedule
    and this artifact is optional -- nothing reads it yet. Failing here would
    take export_marts_to_postgres down with it and cost the Copilot a day of
    data for the sake of a graph nobody has queried. Same "degrade, do not
    block" rule stg_personal_listens applies to a missing stg_songs.

    Output goes to Silver as Parquet rather than into DuckDB, so a dbt model
    can pick it up as a source on the NEXT run without this module having to
    write into the warehouse dbt owns.
    """
    out_path = os.path.join(silver_dir, "artist_communities.parquet")

    con = duckdb.connect(duckdb_path, read_only=True)
    try:
        edges = load_edges(con, top_artists=top_artists, schema=schema)
    except duckdb.CatalogException as exc:
        # Narrow on purpose: a missing relation is expected until Phase 4
        # lands. A lock error, a corrupt file or bad SQL must still fail the
        # task -- those are not "not built yet", they are broken.
        log(f"SKIPPING communities -- {exc.__class__.__name__}: {exc}")
        edges = []
    finally:
        con.close()

    log(f"{len(edges)} undirected edges over the top {top_artists} artists")
    rows = detect_communities(edges, seed=seed)
    written = write_communities(rows, out_path)
    n_communities = 1 + max((r["community_id"] for r in rows), default=-1)
    log(f"wrote {written} artists in {n_communities} communities to {out_path}")
    return {"artists": written, "communities": n_communities, "edges": len(edges)}
