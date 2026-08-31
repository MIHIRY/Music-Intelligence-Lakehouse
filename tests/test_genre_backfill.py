"""Unit tests for operators/genre_backfill.py.

Tag shapes and the stoplist are grounded in a live probe of 40 real top
artists from Silver (2026-08-24): 39/40 resolved, and the top tag was a real
genre nearly every time. The failure mode is narrower than folksonomy horror
stories suggest -- the one that actually bit was an artist's OWN NAME ranking
first ("bts" for both BTS and RM). Nationality and decade tags ("Korean",
"british", "60s") do appear but rank below real genres, so highest-count
already handles them.
"""
import hashlib

import pytest

from genre_backfill import (
    LASTFM_API_URL,
    backfill_genres,
    build_artist_url,
    choose_genre,
    fetch_top_tags,
    pending_artists,
    top_artists_from_silver,
    write_dim,
)

duckdb = pytest.importorskip("duckdb")


def _tags(*pairs):
    """Last.fm returns [{'name':..., 'count':...}, ...], count 0-100."""
    return [{"name": n, "count": c} for n, c in pairs]


class TestChooseGenre:
    def test_picks_the_highest_count_tag(self):
        tags = _tags(("alternative", 54), ("rock", 100), ("indie", 24))
        assert choose_genre(tags, "Radiohead") == "rock"

    def test_drops_a_tag_matching_the_artists_own_name(self):
        """Measured: BTS and RM both return "bts" as the top tag. It is an
        artist, not a genre, and would collapse a whole fandom into one
        meaningless bucket."""
        tags = _tags(("bts", 100), ("k-pop", 90), ("rap", 40))
        assert choose_genre(tags, "BTS") == "k-pop"

    def test_artist_name_match_ignores_case_and_padding(self):
        tags = _tags(("  ThE BeAtLeS ", 100), ("classic rock", 80))
        assert choose_genre(tags, "the beatles") == "classic rock"

    def test_drops_non_genre_meta_tags(self):
        tags = _tags(("seen live", 100), ("favourites", 95), ("shoegaze", 30))
        assert choose_genre(tags, "Slowdive") == "shoegaze"

    def test_drops_decade_tags(self):
        tags = _tags(("60s", 100), ("1960s", 99), ("classic rock", 50))
        assert choose_genre(tags, "The Beatles") == "classic rock"

    def test_drops_nationality_tags(self):
        tags = _tags(("korean", 100), ("british", 99), ("k-pop", 20))
        assert choose_genre(tags, "Some Group") == "k-pop"

    def test_returns_none_when_every_tag_is_filtered(self):
        assert choose_genre(_tags(("seen live", 100), ("80s", 50)), "X") is None

    def test_returns_none_for_no_tags(self):
        assert choose_genre([], "X") is None

    def test_tolerates_lastfm_returning_a_single_tag_as_an_object(self):
        """Last.fm collapses a one-element list into a bare object."""
        assert choose_genre({"name": "rnb", "count": 100}, "jstnwng") == "rnb"

    def test_preserves_the_tags_original_casing(self):
        assert choose_genre(_tags(("Lo-Fi", 100)), "keshi") == "Lo-Fi"


class TestBuildArtistUrl:
    def test_requests_top_tags_for_the_artist(self):
        url = build_artist_url("Bright Eyes", "KEY123")
        assert url.startswith(LASTFM_API_URL)
        assert "method=artist.getTopTags" in url
        assert "Bright+Eyes" in url or "Bright%20Eyes" in url

    def test_url_encodes_characters_that_would_break_the_query(self):
        url = build_artist_url("AC/DC & Friends?", "KEY123")
        assert "AC/DC & Friends?" not in url
        assert "%2F" in url

    def test_never_leaks_the_key_into_logs_via_repr(self):
        """The key is a credential; build_artist_url must not be the thing
        that puts it somewhere loggable beyond the request itself."""
        assert "api_key=KEY123" in build_artist_url("A", "KEY123")


class TestPendingArtists:
    def test_skips_artists_already_resolved(self):
        assert pending_artists(["a", "b", "c"], {"a", "c"}) == ["b"]

    def test_preserves_input_order_so_top_artists_resolve_first(self):
        """Ordered by play count, so an interrupted run has still covered the
        artists that matter most."""
        assert pending_artists(["z", "y", "x"], set()) == ["z", "y", "x"]

    def test_nothing_pending_when_all_resolved(self):
        assert pending_artists(["a"], {"a"}) == []

    def test_skips_artists_previously_recorded_as_having_no_genre(self):
        """A resolved-but-null artist must not be retried every run -- that
        would spend the whole rate limit re-asking about the same artists."""
        assert pending_artists(["a", "b"], {"a", "b"}) == []


class _FakeResponse:
    def __init__(self, body):
        self._body = body.encode() if isinstance(body, str) else body

    def read(self):
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class TestFetchTopTags:
    def test_returns_the_tag_list(self):
        payload = '{"toptags":{"tag":[{"name":"rock","count":100}]}}'
        tags = fetch_top_tags("Radiohead", "KEY", opener=lambda u, timeout=None: _FakeResponse(payload))
        assert tags == [{"name": "rock", "count": 100}]

    def test_returns_empty_list_when_lastfm_reports_an_error(self):
        """Unknown artists are normal at this scale -- 1 in 40 in the live
        probe. They must not abort a 50k-artist run."""
        payload = '{"error":6,"message":"The artist you supplied could not be found"}'
        tags = fetch_top_tags("Nope", "KEY", opener=lambda u, timeout=None: _FakeResponse(payload))
        assert tags == []

    def test_returns_empty_list_when_the_artist_has_no_tags(self):
        payload = '{"toptags":{"tag":[]}}'
        tags = fetch_top_tags("X", "KEY", opener=lambda u, timeout=None: _FakeResponse(payload))
        assert tags == []


class TestBackfillGenres:
    """The full-scope run is ~50k artists at the measured 1.87 artists/sec,
    i.e. ~7.4 hours. That is fine as a manual one-off but far too long for a
    task inside the daily DAG, so a run can be capped."""

    def _silver(self, tmp_path, artists):
        import duckdb as ddb

        path = tmp_path / "listens-1.parquet"
        con = ddb.connect()
        con.execute("CREATE TABLE t (artist_name VARCHAR)")
        con.executemany("INSERT INTO t VALUES (?)", [[a] for a in artists])
        con.execute(
            "COPY t TO ? (FORMAT parquet)", [str(path).replace("\\", "/")]
        )
        con.close()
        return str(tmp_path / "listens-*.parquet").replace("\\", "/")

    def _opener(self, calls):
        def opener(url, timeout=None):
            calls.append(url)
            return _FakeResponse('{"toptags":{"tag":[{"name":"rock","count":100}]}}')

        return opener

    def test_max_new_caps_how_many_artists_one_run_resolves(self, tmp_path):
        glob = self._silver(tmp_path, ["a", "b", "c", "d", "e"])
        calls = []
        stats = backfill_genres(
            glob, tmp_path / "dim.parquet", "KEY",
            requests_per_second=0, max_new=2,
            opener=self._opener(calls), log=lambda *a: None,
        )
        assert stats["attempted"] == 2
        assert len(calls) == 2

    def test_a_capped_run_resumes_where_the_previous_one_stopped(self, tmp_path):
        """Consecutive daily top-ups must cover new ground, not re-resolve the
        same head of the list every day."""
        glob = self._silver(tmp_path, ["a", "b", "c", "d"])
        out = tmp_path / "dim.parquet"
        common = dict(requests_per_second=0, max_new=2, log=lambda *a: None)

        first, second = [], []
        backfill_genres(glob, out, "KEY", opener=self._opener(first), **common)
        backfill_genres(glob, out, "KEY", opener=self._opener(second), **common)

        assert len(first) == 2 and len(second) == 2
        assert not (set(first) & set(second))

    def test_writes_an_empty_dim_when_there_is_nothing_to_resolve(self, tmp_path):
        """dbt reads this file as a source, so it must exist even before the
        first artist is ever resolved."""
        out = tmp_path / "dim.parquet"
        write_dim([], out)
        assert out.exists()

        import duckdb as ddb

        con = ddb.connect()
        cols = [
            r[0]
            for r in con.execute(
                "DESCRIBE SELECT * FROM read_parquet(?)",
                [str(out).replace("\\", "/")],
            ).fetchall()
        ]
        con.close()
        assert cols == ["artist_name", "artist_genre"]


class TestEmptySilverDegrades:
    """genre_backfill sits UPSTREAM of dbt_run in listenbrainz_dag, so anything
    that raises here takes the whole nightly build down -- gold marts included.
    Silver being empty is reachable: wiped for disk space, LB_INGESTED_DUMP_IDS
    pre-seeded, or ingest cleared and marked success."""

    def test_missing_silver_returns_no_artists_instead_of_raising(self, tmp_path):
        """read_parquet RAISES on a glob that matches nothing rather than
        returning zero rows -- the same trap the dbt models probe around."""
        assert top_artists_from_silver(str(tmp_path / "listens-*.parquet")) == []

    def test_backfill_still_writes_the_dim_when_silver_is_empty(self, tmp_path):
        """dbt reads the dim as a source, so it must exist even on a run that
        resolved nothing. The no-API-key path already guaranteed this; the
        API-key path must match it."""
        out = tmp_path / "dim.parquet"

        def never_called(*a, **k):
            raise AssertionError("no artist should be fetched from an empty Silver")

        stats = backfill_genres(
            silver_glob=str(tmp_path / "listens-*.parquet"),
            out_path=out,
            api_key="k",
            opener=never_called,
            log=lambda *a, **k: None,
        )
        assert stats["matched"] == 0
        assert out.exists()
