"""
Tests for the Copilot's tool layer.

None of these open a database. They test the things that break the bot in ways
a human only notices in Slack, at which point the answer is already wrong:

  * a tool schema and its Python function drifting apart -- db.run_tool calls
    fn(**kwargs) straight from Claude's arguments, so a renamed parameter is a
    TypeError at question time, not at import time;
  * a personal tool quietly reading global tables or the reverse;
  * a query going back to raw spotify_songs and reintroducing the
    excluded-plays / timezone discrepancy the marts exist to fix;
  * the bot acquiring a DuckDB dependency, which would deadlock the nightly
    Airflow build.
"""
import inspect
import json
import re

import pytest

from slack_bot import claude, db


TOOL_NAMES = [t["name"] for t in claude.TOOLS]


class TestToolRegistry:
    def test_every_schema_has_a_function(self):
        missing = [n for n in TOOL_NAMES if n not in db.TOOL_FUNCS]
        assert missing == [], f"declared to Claude but not implemented: {missing}"

    def test_every_function_has_a_schema(self):
        # An implemented-but-undeclared tool is dead code: Claude can never
        # call it.
        orphans = [n for n in db.TOOL_FUNCS if n not in TOOL_NAMES]
        assert orphans == [], f"implemented but never offered to Claude: {orphans}"

    def test_tool_names_are_unique(self):
        assert len(TOOL_NAMES) == len(set(TOOL_NAMES))

    def test_every_tool_has_a_description(self):
        for t in claude.TOOLS:
            assert t.get("description", "").strip(), f"{t['name']} has no description"

    @pytest.mark.parametrize("tool", claude.TOOLS, ids=TOOL_NAMES)
    def test_schema_properties_are_real_function_parameters(self, tool):
        """The one that actually bites. run_tool does fn(**block.input), so any
        property Claude is told about must be a parameter the function accepts."""
        fn = db.TOOL_FUNCS[tool["name"]]
        params = inspect.signature(fn).parameters
        assert not any(p.kind is p.VAR_KEYWORD for p in params.values()), (
            f"{tool['name']} takes **kwargs, which would hide a schema mismatch"
        )
        for prop in tool["input_schema"].get("properties", {}):
            assert prop in params, (
                f"{tool['name']}: schema offers '{prop}' but the function does not accept it"
            )

    @pytest.mark.parametrize("tool", claude.TOOLS, ids=TOOL_NAMES)
    def test_required_parameters_have_no_default_and_optional_ones_do(self, tool):
        """A parameter Claude is not required to send must be safe to omit."""
        fn = db.TOOL_FUNCS[tool["name"]]
        params = inspect.signature(fn).parameters
        required = set(tool["input_schema"].get("required", []))
        for name, p in params.items():
            if name in required:
                continue
            assert p.default is not inspect.Parameter.empty, (
                f"{tool['name']}: '{name}' is optional in the schema but has no default"
            )

    @pytest.mark.parametrize("tool", claude.TOOLS, ids=TOOL_NAMES)
    def test_required_properties_are_declared_properties(self, tool):
        schema = tool["input_schema"]
        props = schema.get("properties", {})
        for r in schema.get("required", []):
            assert r in props, f"{tool['name']}: '{r}' is required but not declared"


class TestScopeRouting:
    """Scope lives in the tool name, so the name and the tables it touches must
    agree. A personal tool reaching into gold would answer a question about one
    person with numbers from 37,000 of them."""

    PERSONAL_TABLES = ("spotify_analytics.",)
    GLOBAL_TABLES = ("gold.",)

    def _sql_of(self, name):
        return inspect.getsource(db.TOOL_FUNCS[name])

    @pytest.mark.parametrize(
        "name", [n for n in TOOL_NAMES
                 if not n.startswith("global_") and n != "recommend_trending_for_me"]
    )
    def test_personal_tools_never_read_global_tables(self, name):
        src = self._sql_of(name)
        # Constants, not literal schema names, are what the functions actually
        # reference -- resolve them the same way the module does.
        for const in ("ARTIST_DAILY", "ARTIST_GROWTH", "ARTIST_LIFECYCLE",
                      "ARTIST_LOYALTY", "DISCOVERY", "RETENTION", "ARTIST_GENRE",
                      "COHORTS", "RECOMMENDATIONS"):
            assert f"{{{const}}}" not in src, f"{name} reads global {const}"

    @pytest.mark.parametrize("name", [n for n in TOOL_NAMES if n.startswith("global_")])
    def test_global_tools_never_read_personal_tables(self, name):
        src = self._sql_of(name)
        for const in ("PLAYS", "SESSIONS", "TRACK_QUALITY", "CONTEXT", "TIMELINE"):
            assert f"{{{const}}}" not in src, f"{name} reads personal {const}"

    def test_the_cross_scope_tool_reads_both(self):
        src = self._sql_of("recommend_trending_for_me")
        assert "{TIMELINE}" in src and "{PLAYS}" in src, "does not read the personal side"
        assert "{ARTIST_LIFECYCLE}" in src, "does not read the global side"

    def test_candidate_genres_come_from_the_global_dim_not_the_personal_fact(self):
        """The bug this replaced: sourcing candidate artist->genre pairs from
        {PLAYS} restricts candidates to artists already played, and the
        anti-join immediately below then removes every one of them. The query
        returned zero rows by construction and looked like 'no recommendations
        today'."""
        src = self._sql_of("recommend_trending_for_me")
        genre_of = src.split("genre_of AS (")[1].split(")")[0]
        assert "{ARTIST_GENRE}" in genre_of, "candidate genres must come from gold.dim_artist_genre"
        assert "{PLAYS}" not in genre_of, "candidate genres must not come from the personal fact"

    def test_the_global_genre_dim_is_in_the_gold_schema(self):
        assert db.ARTIST_GENRE.startswith("gold.")

    def test_personal_table_constants_point_at_the_personal_schema(self):
        for const in (db.PLAYS, db.SESSIONS, db.TRACK_QUALITY, db.CONTEXT, db.TIMELINE):
            assert const.startswith("spotify_analytics."), const

    def test_global_table_constants_point_at_the_gold_schema(self):
        for const in (db.ARTIST_DAILY, db.ARTIST_GROWTH, db.ARTIST_LIFECYCLE,
                      db.ARTIST_LOYALTY, db.DISCOVERY, db.RETENTION, db.ARTIST_GENRE,
                      db.COHORTS, db.RECOMMENDATIONS):
            assert const.startswith("gold."), const


class TestTheBugsThisReplaced:
    def test_no_query_reads_raw_spotify_songs_or_spotify_genres(self):
        """Reading the raw tables skips the spotify_excluded_plays anti-join and
        the timezone conversion -- the reason the bot and the dashboards used to
        disagree. Every path must go through the marts.

        Matched as SQL (FROM/JOIN) rather than as bare substrings: the comments
        in db.py legitimately name the old tables to explain why they are gone,
        and a substring check would forbid documenting the fix.
        """
        src = inspect.getsource(db)
        hits = re.findall(
            r"(?:FROM|JOIN)\s+(?:public\.)?"
            r"(spotify_songs|spotify_genres|spotify_saved_tracks)",
            src, re.IGNORECASE,
        )
        assert hits == [], f"db.py still queries raw {sorted(set(hits))}"

    def test_every_query_names_a_schema(self):
        """An unqualified table name resolves through search_path, which is how
        a mart query silently becomes a raw-table query."""
        src = inspect.getsource(db)
        # A qualified name (spotify_analytics.foo) has a dot before the next
        # space, so it never matches; a {CONSTANT} placeholder starts with a
        # brace and is skipped; a subquery starts with an open paren.
        unqualified = re.findall(
            r"(?:FROM|JOIN)\s+(?![({])([a-z_][a-z0-9_]*)\s", src
        )
        allowed = {"my_genres", "my_artists", "genre_of"}  # CTEs
        stray = sorted(set(unqualified) - allowed)
        assert stray == [], f"unqualified tables in db.py: {stray}"

    def test_personal_date_filters_use_local_time(self):
        """listened_at is naive UTC; grouping a day on it puts most of the
        Indian half of the history on the wrong date."""
        assert "listened_at_local" in db.LOCAL_DATE
        for name in ("total_listens", "top_artists", "listening_activity_by_date"):
            src = inspect.getsource(db.TOOL_FUNCS[name])
            assert "{LOCAL_DATE}" in src, f"{name} does not filter on local time"

    def test_no_query_contains_an_unescaped_percent(self):
        """psycopg2 %-formats every query it is given params for, so a literal
        `%` anywhere in the SQL -- including inside a `--` comment -- eats a
        placeholder and raises "not enough arguments for format string".

        run_tool catches that TypeError and reports it as bad arguments, so the
        tool looks like Claude's fault and is retried forever. smoke_queries
        cannot catch it either: its DuckDB path rewrites %s to ? and DuckDB does
        no %-formatting at all, so the smoke run passes on a query that can
        never execute against Postgres. A literal percent must be written %%.
        """
        import ast

        def text_of(node):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                return node.value
            if isinstance(node, ast.JoinedStr):
                return "".join(
                    v.value if isinstance(v, ast.Constant) else "{X}"
                    for v in node.values
                )
            return None

        tree = ast.parse(inspect.getsource(db))
        offenders = []
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or not node.args:
                continue
            sql = text_of(node.args[0])
            if not sql or "SELECT" not in sql.upper():
                continue
            for m in re.finditer(r"%(?!s)(?!%)", sql):
                line = sql[: m.start()].count(chr(10)) + node.args[0].lineno
                offenders.append((line, sql[max(0, m.start() - 40): m.start() + 15]))
        assert offenders == [], f"unescaped % in SQL: {offenders}"

    def test_the_bot_never_imports_duckdb(self):
        """DuckDB is single-writer and Airflow holds it during the nightly
        build; a reader here would deadlock it."""
        for module in (db, claude):
            assert "import duckdb" not in inspect.getsource(module)


class TestLimitClamping:
    """Claude picks these numbers and will ask for 1000 rows to be thorough;
    the reply then blows the 1024-token budget on raw data."""

    def test_a_huge_limit_is_capped(self):
        assert db._cap(100000) == db.MAX_LIMIT

    def test_a_sane_limit_survives(self):
        assert db._cap(25) == 25

    def test_zero_and_negative_become_one(self):
        assert db._cap(0) == 1
        assert db._cap(-5) == 1

    def test_garbage_falls_back_to_the_default(self):
        assert db._cap(None) == 20
        assert db._cap("lots") == 20

    def test_a_numeric_string_is_accepted(self):
        assert db._cap("30") == 30


class TestRunToolErrorHandling:
    """run_tool must always return a JSON string. A raised exception would kill
    the Slack thread instead of letting Claude recover or apologise."""

    def test_unknown_tool_returns_a_json_error(self):
        out = json.loads(db.run_tool("no_such_tool"))
        assert "error" in out and "no_such_tool" in out["error"]

    def test_unknown_tool_does_not_touch_the_database(self, monkeypatch):
        monkeypatch.setattr(db, "get_conn", _boom)
        db.run_tool("definitely_not_a_tool")

    def test_bad_arguments_return_a_json_error_before_connecting(self, monkeypatch):
        # fn(**kwargs) raises TypeError at call time, so no connection is made.
        monkeypatch.setattr(db, "get_conn", _boom)
        out = json.loads(db.run_tool("top_artists", nonsense_argument=1))
        assert "error" in out
        assert "top_artists" in out["error"]

    def test_a_query_failure_is_returned_not_raised(self, monkeypatch):
        monkeypatch.setattr(db, "_run_query", _boom)
        out = json.loads(db.run_tool("global_retention"))
        assert out["error"] == "boom"

    def test_a_successful_call_is_serialised_as_json(self, monkeypatch):
        monkeypatch.setattr(db, "_run_query", lambda sql, params=(): [{"artist_name": "A"}])
        out = json.loads(db.run_tool("global_top_artists",
                                     start_date="2024-01-01", end_date="2024-12-31"))
        assert out == [{"artist_name": "A"}]


class TestSystemPrompt:
    """The prompt is where the data's caveats live. Losing one of these does not
    break anything -- it just makes the bot confidently wrong."""

    def test_it_names_both_scopes(self):
        p = claude._system_prompt()
        assert "PERSONAL SCOPE" in p and "GLOBAL SCOPE" in p

    def test_it_warns_that_playback_detail_is_partial(self):
        assert "date_range_available" in claude._system_prompt()

    def test_it_states_the_completion_baseline(self):
        # Without this the bot reports a 30% completion rate as terrible.
        assert "17%" in claude._system_prompt()

    def test_it_forbids_global_minutes(self):
        p = claude._system_prompt().lower()
        assert "no minutes" in p or "never quote global listening time" in p

    def test_it_carries_todays_date(self):
        from datetime import datetime
        assert datetime.now().date().isoformat() in claude._system_prompt()


class TestPhase4RecommendationSwap:
    """recommend_trending_for_me kept its name, its parameters and their
    defaults while its body moved from the genre bridge to the co-occurrence
    graph. The interface is what the system prompt, the tool schema and every
    already-asked question depend on, so a swap that changed it would break
    them all silently -- the tool would still exist and still return rows."""

    SRC = staticmethod(lambda: inspect.getsource(db.recommend_trending_for_me))

    def test_candidates_come_from_the_graph_not_the_lifecycle_table(self):
        src = self.SRC()
        assert "{RECOMMENDATIONS}" in src, "does not read the recommendation graph"
        # The lifecycle table is still read, but only as annotation. If it is
        # ever back in the FROM clause, the genre-bridge body has returned and
        # the graph is being ignored.
        assert "FROM {ARTIST_LIFECYCLE}" not in src, (
            "lifecycle is driving selection again; it must only be joined for context"
        )

    def test_the_signature_did_not_change(self):
        """The schema in claude.py declares these three by name. A rename here
        is a TypeError in Slack, at question time, not at import time."""
        params = inspect.signature(db.recommend_trending_for_me).parameters
        assert list(params) == ["limit", "lookback_months", "min_listeners"]
        assert params["limit"].default == 15
        assert params["lookback_months"].default == 12
        assert params["min_listeners"].default == 50

    def test_it_still_excludes_artists_already_played(self):
        """The graph excludes everything 'me' has played in
        unified_listen_events -- but 'me' reaches that fact only through
        stg_personal_listens, which reads staging.stg_songs. The Extended
        Streaming History export lives in models/personal/ and never joins the
        union, so 2020-12-11 to 2024-10-19 is invisible to the graph's
        exclusion. fct_personal_plays covers both halves; this anti-join is
        what stops the bot recommending artists off the export as if they were
        new."""
        src = self.SRC()
        assert "{PLAYS}" in src
        assert "NOT IN (SELECT artist_name FROM my_artists)" in src

    def test_the_mart_is_read_at_its_own_grain_not_re_aggregated(self):
        """rpt_recommendations is grained (user_id, artist_name) -- plan.md's
        frozen contract. A rollup here would defend against a duplicate the
        grain forbids, and it would cost top_anchor and n_anchors, which cannot
        survive a GROUP BY that does not carry them.

        Comment lines are stripped first, the same way
        test_no_query_reads_raw_spotify_songs_or_spotify_genres does it: the
        docstring and the SQL comments legitimately name the aggregate to
        explain why it is gone, and a bare substring check would forbid
        documenting the fix."""
        sql = "\\n".join(
            line for line in self.SRC().splitlines()
            if not line.strip().startswith(("--", "#"))
        )
        assert "MAX(score)" not in sql, "re-aggregating a mart already unique on the grain"
        assert "GROUP BY artist_name" not in sql

    def test_it_surfaces_the_anchor_that_produced_each_pick(self):
        """'X, because you listen to Y' is the answer the genre bridge could
        never give. If top_anchor stops being selected the tool still returns
        rows and the answers quietly get worse."""
        src = self.SRC()
        assert "top_anchor" in src
        assert "n_anchors" in src

    def test_it_keeps_the_marts_own_ranking(self):
        """rec_rank is computed per user inside the mart. Re-deriving an order
        from score alone would disagree with it wherever the mart broke a tie
        differently, so the same question would rank differently in the bot
        than in the warehouse."""
        assert "ORDER BY r.rec_rank" in self.SRC()

    def test_the_annotation_joins_are_all_left_joins(self):
        """Genre is null for the 3% Last.fm cannot classify, and the loyalty
        mart drops artists under its own listener floor. An inner join onto
        either would delete valid recommendations for want of a caption."""
        src = self.SRC()
        inner = re.findall(r"(?<!LEFT )JOIN", src)
        assert inner == [], f"{len(inner)} inner join(s) in an annotation-only join list"


class TestCohortRetentionTool:
    def test_it_reads_the_cohort_mart(self):
        assert "{COHORTS}" in inspect.getsource(db.global_cohort_retention)

    def test_it_never_surfaces_the_post_export_bucket(self):
        """Those users are visible only BECAUSE they listened inside the
        window, so they survive at ~99% by construction. The row belongs in the
        mart, where the population reconciles; handing it to Claude would hand
        it a 99% retention headline with no way to know it is an artefact."""
        src = inspect.getsource(db.global_cohort_retention)
        assert "cohort_kind = 'census'" in src

    def test_the_schema_says_it_is_not_a_d30_curve(self):
        """Cohorts span 2002-2026 and the dense window is ~30 days at the end,
        so no cohort's first weeks are observable. Without this the bot will
        describe survival as 30-day retention, which is a different number."""
        tool = next(t for t in claude.TOOLS if t["name"] == "global_cohort_retention")
        assert "D1/D7/D30" in tool["description"]

    def test_the_system_prompt_carries_the_same_caveat(self):
        assert "still active today" in claude._system_prompt()


def _boom(*args, **kwargs):
    raise Exception("boom")
