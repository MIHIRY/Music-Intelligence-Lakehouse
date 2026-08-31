"""Tests for Louvain taste communities.

Everything here runs on a synthetic graph. The real input,
gold.rpt_similar_artists, is Chat A's and does not exist yet -- and even once
it does, a test that asserts "these 5,000 real artists split into these
communities" would be pinning the data, not the code. What is worth pinning is
the handful of decisions this module makes on top of networkx: symmetrisation,
determinism, and stable community ids.
"""
import duckdb
import pytest

from operators import artist_communities as ac


def clique(names, weight=1.0):
    """Every pair in `names`, as undirected edges."""
    return [(a, b, weight)
            for i, a in enumerate(names) for b in names[i + 1:]]


# Two dense groups joined by a single weak edge. This is the shape community
# detection exists to find, and the shape a naive connected-components pass
# would collapse into one blob.
BARBELL = (
    clique(["a1", "a2", "a3", "a4"])
    + clique(["b1", "b2", "b3", "b4"])
    + [("a1", "b1", 0.01)]
)


class TestDetectCommunities:
    def test_two_dense_groups_joined_by_one_weak_edge_stay_separate(self):
        rows = ac.detect_communities(BARBELL)
        by_artist = {r["artist_name"]: r["community_id"] for r in rows}
        assert len({by_artist[n] for n in ["a1", "a2", "a3", "a4"]}) == 1
        assert len({by_artist[n] for n in ["b1", "b2", "b3", "b4"]}) == 1
        assert by_artist["a1"] != by_artist["b1"]

    def test_every_node_lands_in_exactly_one_community(self):
        """Louvain partitions -- it does not cluster with overlap. An artist
        appearing twice would double-count them in every community rollup."""
        rows = ac.detect_communities(BARBELL)
        names = [r["artist_name"] for r in rows]
        assert sorted(names) == sorted({n for e in BARBELL for n in e[:2]})
        assert len(names) == len(set(names))

    def test_community_ids_are_stable_across_runs(self):
        """The failure this guards is invisible: networkx returns a list of
        SETS, and set iteration order is not assignment order, so numbering
        them as they arrive reshuffles every id on each nightly run. A
        dashboard pinned to 'community 3' would silently follow a different
        group of artists every day."""
        first = ac.detect_communities(BARBELL)
        second = ac.detect_communities(list(reversed(BARBELL)))
        assert sorted(map(tuple, (r.items() for r in first))) == \
               sorted(map(tuple, (r.items() for r in second)))

    def test_the_largest_community_is_numbered_first(self):
        edges = clique(["big1", "big2", "big3", "big4", "big5"]) \
            + clique(["sm1", "sm2"]) \
            + [("big1", "sm1", 0.001)]
        rows = ac.detect_communities(edges)
        sizes = {r["community_id"]: r["community_size"] for r in rows}
        assert sizes[0] >= sizes[max(sizes)]

    def test_community_size_matches_the_members_actually_emitted(self):
        rows = ac.detect_communities(BARBELL)
        counted = {}
        for r in rows:
            counted[r["community_id"]] = counted.get(r["community_id"], 0) + 1
        for r in rows:
            assert r["community_size"] == counted[r["community_id"]]

    def test_an_empty_graph_returns_no_rows_rather_than_raising(self):
        """The DAG runs this every night. Before Chat A's mart has any content
        -- or on a run where the top artists share no edges -- an exception
        here would fail the task; an empty dim is the honest result."""
        assert ac.detect_communities([]) == []

    def test_an_isolated_pair_is_its_own_community(self):
        rows = ac.detect_communities([("x", "y", 0.5)])
        assert {r["community_id"] for r in rows} == {0}
        assert all(r["community_size"] == 2 for r in rows)

    def test_weights_are_honoured_not_just_topology(self):
        """Same edges both times, only the weights differ. If `weight` were
        dropped on the way into networkx -- the default is to ignore it unless
        named -- these two graphs would partition identically."""
        nodes = ["p", "q", "r", "s"]
        strong_pq = [("p", "q", 100.0), ("r", "s", 100.0),
                     ("q", "r", 0.01), ("s", "p", 0.01)]
        strong_qr = [("p", "q", 0.01), ("r", "s", 0.01),
                     ("q", "r", 100.0), ("s", "p", 100.0)]
        first = {r["artist_name"]: r["community_id"]
                 for r in ac.detect_communities(strong_pq)}
        second = {r["artist_name"]: r["community_id"]
                  for r in ac.detect_communities(strong_qr)}
        assert (first["p"] == first["q"]) and (first["q"] != first["r"])
        assert (second["q"] == second["r"]) and (second["p"] != second["q"])
        assert first != second
        assert sorted(nodes) == sorted(first)


class TestEdgeLoading:
    """EDGE_SQL against a stand-in for Chat A's mart. It is the only part of
    this module that can be wrong in a way the synthetic graph cannot show:
    the top-N bound and the directed-to-undirected collapse."""

    @pytest.fixture
    def con(self):
        con = duckdb.connect()
        con.execute("CREATE SCHEMA gold")
        con.execute("""
            CREATE TABLE gold.fct_artist_daily AS
            SELECT * FROM (VALUES
                ('head1', 100), ('head2', 90), ('head3', 80), ('tail1', 1)
            ) t(artist_name, play_count)
        """)
        con.execute("""
            -- similarity as DOUBLE, matching the contract: a bare decimal
            -- literal here would type the column NUMERIC and hand networkx
            -- Decimal weights, which is not what the real mart does.
            CREATE TABLE gold.rpt_similar_artists AS
            SELECT artist_name, similar_artist, similarity::double AS similarity
            FROM (VALUES
                -- A reciprocal pair: present in both directions.
                ('head1', 'head2', 0.9),
                ('head2', 'head1', 0.9),
                -- One-directional: head3 is in head1's top 20, not vice versa.
                ('head1', 'head3', 0.4),
                -- Reaches outside the head. Must not survive the bound.
                ('head1', 'tail1', 0.8),
                ('tail1', 'head1', 0.8)
            ) t(artist_name, similar_artist, similarity)
        """)
        yield con
        con.close()

    def test_a_reciprocal_pair_becomes_one_undirected_edge(self, con):
        """Both directions surviving would count that pair's weight twice
        against a one-directional pair's once, quietly rewarding mutual
        neighbours in the modularity score."""
        edges = ac.load_edges(con, top_artists=3, schema="gold")
        pairs = [(a, b) for a, b, _ in edges]
        assert pairs.count(("head1", "head2")) == 1
        assert ("head2", "head1") not in pairs

    def test_a_one_directional_pair_still_becomes_an_edge(self, con):
        edges = ac.load_edges(con, top_artists=3, schema="gold")
        assert ("head1", "head3", 0.4) in edges

    def test_edges_reaching_outside_the_top_n_are_dropped(self, con):
        """Joining only the source side to the head would pull the whole tail
        back in as neighbours and undo the bound entirely."""
        edges = ac.load_edges(con, top_artists=3, schema="gold")
        assert not any("tail1" in (a, b) for a, b, _ in edges)

    def test_raising_the_bound_lets_the_tail_back_in(self, con):
        edges = ac.load_edges(con, top_artists=4, schema="gold")
        assert any("tail1" in (a, b) for a, b, _ in edges)

    def test_the_bound_ranks_by_plays_not_by_name(self, con):
        edges = ac.load_edges(con, top_artists=2, schema="gold")
        assert edges == [("head1", "head2", 0.9)]


class TestWriteCommunities:
    def test_rows_round_trip_through_parquet(self, tmp_path):
        out = tmp_path / "artist_communities.parquet"
        rows = ac.detect_communities(BARBELL)
        assert ac.write_communities(rows, out) == len(rows)

        con = duckdb.connect()
        try:
            got = con.execute(
                "SELECT artist_name, community_id FROM read_parquet(?) ORDER BY artist_name",
                [str(out).replace("\\", "/")],
            ).fetchall()
        finally:
            con.close()
        assert got == sorted((r["artist_name"], r["community_id"]) for r in rows)

    def test_an_empty_result_writes_a_readable_empty_file(self, tmp_path):
        """A missing file fails dbt at source resolution and takes the whole
        build down; an empty one is just a dim with no rows."""
        out = tmp_path / "artist_communities.parquet"
        assert ac.write_communities([], out) == 0

        con = duckdb.connect()
        try:
            assert con.execute(
                "SELECT count(*) FROM read_parquet(?)", [str(out).replace("\\", "/")]
            ).fetchone()[0] == 0
        finally:
            con.close()


class TestTheContractWithChatA:
    """The Phase 4 column contract freezes these names. Renaming one breaks work in
    another chat, which is exactly the failure a test can catch cheaply."""

    def test_the_output_columns_are_the_three_that_are_frozen(self):
        rows = ac.detect_communities(BARBELL)
        assert set(rows[0]) == {"artist_name", "community_id", "community_size"}

    def test_it_reads_only_the_similarity_columns_it_needs(self):
        """neighbour_rank is redundant -- the mart is already capped at 20 --
        and pair_count is Copilot explainability, not a Louvain input. Reading
        either would couple this module to columns it does not use."""
        assert "neighbour_rank" not in ac.EDGE_SQL
        assert "pair_count" not in ac.EDGE_SQL


class TestBuildOrchestration:
    def test_a_missing_mart_writes_an_empty_file_instead_of_failing(self, tmp_path):
        """Phase 4 lands on its own schedule and nothing reads this artifact
        yet. Raising here would take export_marts_to_postgres down with it and
        cost the Copilot a day of data for an unqueried graph."""
        db = tmp_path / "platform.duckdb"
        con = duckdb.connect(str(db))
        con.close()

        logged = []
        stats = ac.build_artist_communities(
            str(db), str(tmp_path), schema="main_gold", log=logged.append
        )
        assert stats == {"artists": 0, "communities": 0, "edges": 0}
        assert any("SKIPPING" in line for line in logged)
        assert (tmp_path / "artist_communities.parquet").exists()

    def test_the_connection_is_read_only(self, tmp_path):
        """Measured 2026-08-28: read_only does NOT let this run beside a
        writer -- that is refused with a lock error -- but it does guarantee
        this task can never become the second writer if the DAG is ever
        re-ordered. That guarantee is the only reason the flag is there, so
        pin that it is still passed."""
        db = tmp_path / "platform.duckdb"
        duckdb.connect(str(db)).close()

        opened = {}
        real_connect = duckdb.connect

        def spy(*a, **kw):
            # write_communities() also connects, to an in-memory database with
            # no path. Only the call that opens the warehouse file is the one
            # under test.
            if a:
                opened.update(kw)
            return real_connect(*a, **kw)

        ac.duckdb.connect = spy
        try:
            ac.build_artist_communities(str(db), str(tmp_path), log=lambda *_: None)
        finally:
            ac.duckdb.connect = real_connect
        assert opened.get("read_only") is True
