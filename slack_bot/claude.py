"""
Call Claude with tools that query the Spotify/ListenBrainz marts in Postgres.
Runs tool calls in a loop until Claude responds with text.

ONE COPILOT, TWO SCOPES. Personal tools answer "what did I listen to"; global
tools answer "what is the world listening to"; recommend_trending_for_me is the
only one that reads both. See slack_bot/db.py for why the scope lives in the
tool name rather than in a parameter.
"""
from datetime import datetime
from typing import List, Dict, Any

import anthropic

from .config import ANTHROPIC_API_KEY, ANTHROPIC_MODEL
from . import db


def _system_prompt() -> str:
    today = datetime.now().date().isoformat()
    return (
        "You answer questions about music listening data, over two separate scopes.\n"
        "\n"
        "PERSONAL SCOPE -- one person (the user). Sourced from their Spotify Extended "
        "Streaming History export plus an hourly Spotify API pipeline. This is the default: "
        "if a question does not clearly ask about the wider world, it is about them.\n"
        "\n"
        "GLOBAL SCOPE -- roughly 37,000 ListenBrainz users. Tools prefixed `global_`. Use these "
        "only when the question is about the wider world, trends, or other listeners.\n"
        "\n"
        "THINGS THAT WILL MAKE YOU WRONG IF YOU FORGET THEM:\n"
        "- Playback detail (skips, completion, minutes listened, device, shuffle) exists ONLY "
        "for part of the personal history. Call date_range_available to find that window. "
        "Outside it, only the fact that a play happened was recorded -- say so rather than "
        "reporting a zero.\n"
        "- Only about 17% of this person's plays run to the end of the track. That is the "
        "baseline. A 30% completion rate is high here, not low. Never describe their listening "
        "as unusually skippy without saying what the baseline is.\n"
        "- The global scope has NO minutes, only play counts: track duration is missing for "
        "roughly three quarters of public listens. Never quote global listening time.\n"
        "- Personal timestamps are already converted to the local time the play happened in "
        "(the history spans India and the US). Global dates are UTC. Do not mix them in one "
        "comparison without saying so.\n"
        "- Genre is resolved by artist name and covers about 75% of personal plays. When genre "
        "totals do not add up to the play total, that gap is the reason.\n"
        "- Global retention can be null for recent weeks, meaning not yet observable. Report "
        "that as unknown, never as zero.\n"
        "- Cohort survival is measured against ONE observation window, not per-cohort D30. Say a "
        "cohort is 'still active today'; never call it 30-day or 90-day retention.\n"
        "\n"
        f"Today's local date is {today}. Interpret 'this month', 'last year', 'last 30 days' "
        "against it and pass explicit YYYY-MM-DD ranges to the tools.\n"
        "\n"
        "Be concise and friendly. Present lists as a plain text table inside a single code "
        "block with aligned columns, NOT markdown pipe tables. Include counts where relevant."
    )


TOOLS = [
    # --- Personal scope: one person, with playback detail -----------------
    {
        "name": "date_range_available",
        "description": (
            "What the personal history covers, and -- separately -- the narrower range where playback "
            "detail (skips, completion, minutes, device) exists. Call this first if you are unsure "
            "whether a question is answerable. "
        ),
        "input_schema": {"type": "object", "properties": {}},
    },
    {
        "name": "total_listens",
        "description": "Play count, distinct artists/tracks, days listened and genuine minutes for a date range.",
        "input_schema": {
            "type": "object",
            "properties": {
                "start_date": {"type": "string", "description": "YYYY-MM-DD"},
                "end_date": {"type": "string", "description": "YYYY-MM-DD"},
            },
            "required": ["start_date", "end_date"],
        },
    },
    {
        "name": "top_artists",
        "description": "Most played artists in a date range, with play counts and minutes.",
        "input_schema": {
            "type": "object",
            "properties": {
                "start_date": {"type": "string", "description": "YYYY-MM-DD"},
                "end_date": {"type": "string", "description": "YYYY-MM-DD"},
                "limit": {"type": "integer", "description": "Max artists to return (default 20, capped at 200)."},
            },
            "required": ["start_date", "end_date"],
        },
    },
    {
        "name": "top_songs",
        "description": "Most played tracks in a date range.",
        "input_schema": {
            "type": "object",
            "properties": {
                "start_date": {"type": "string", "description": "YYYY-MM-DD"},
                "end_date": {"type": "string", "description": "YYYY-MM-DD"},
                "limit": {"type": "integer", "description": "Max songs to return (default 20, capped at 200)."},
            },
            "required": ["start_date", "end_date"],
        },
    },
    {
        "name": "top_genres",
        "description": (
            "Most listened genres in a date range. Genre covers ~75% of plays; the remainder comes "
            "back as '(genre unknown)' rather than being dropped. "
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "start_date": {"type": "string", "description": "YYYY-MM-DD"},
                "end_date": {"type": "string", "description": "YYYY-MM-DD"},
                "limit": {"type": "integer", "description": "Max genres to return (default 20, capped at 200)."},
            },
            "required": ["start_date", "end_date"],
        },
    },
    {
        "name": "listening_activity_by_date",
        "description": "Plays and minutes per day. Use for 'listening over time'.",
        "input_schema": {
            "type": "object",
            "properties": {
                "start_date": {"type": "string", "description": "YYYY-MM-DD"},
                "end_date": {"type": "string", "description": "YYYY-MM-DD"},
            },
            "required": ["start_date", "end_date"],
        },
    },
    {
        "name": "recent_tracks",
        "description": "Individual recent plays with how each one ended. Optionally filtered to one artist.",
        "input_schema": {
            "type": "object",
            "properties": {
                "start_date": {"type": "string", "description": "YYYY-MM-DD"},
                "end_date": {"type": "string", "description": "YYYY-MM-DD"},
                "limit": {"type": "integer", "description": "Max tracks to return (default 20, capped at 200)."},
                "artist_filter": {"type": "string", "description": "Optional partial artist name."},
            },
            "required": ["start_date", "end_date"],
        },
    },
    {
        "name": "artist_genres",
        "description": "Look up the genre recorded for an artist, by partial name.",
        "input_schema": {
            "type": "object",
            "properties": {
                "artist_name_or_id": {"type": "string", "description": "Artist name, partial match."},
            },
            "required": ["artist_name_or_id"],
        },
    },
    {
        "name": "listening_time",
        "description": (
            "GENUINE minutes and hours listened per period -- actual playback time, not track length "
            "times plays. Use this for any 'how much did I listen' question. Also returns how many "
            "plays in the period were not measurable. "
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "start_date": {"type": "string", "description": "YYYY-MM-DD"},
                "end_date": {"type": "string", "description": "YYYY-MM-DD"},
                "granularity": {"type": "string", "description": "One of day, week, month, year. Default month."},
            },
            "required": ["start_date", "end_date"],
        },
    },
    {
        "name": "skip_and_completion",
        "description": (
            "Which artists or tracks get abandoned and which get finished. Returns abandon_rate "
            "(anything not reaching the end) and skip_rate (an explicit press of next). Baseline: "
            "only ~17% of all plays in this history reach the end, so judge rates against that, not "
            "against 100%. "
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "scope_by": {"type": "string", "description": "'artist' (default) or 'track'."},
                "min_plays": {"type": "integer", "description": "Floor on plays before an entry qualifies. Default 20."},
                "order": {"type": "string", "description": "'most_skipped' (default) or 'most_completed'."},
                "limit": {"type": "integer", "description": "Max entries to return (default 20, capped at 200)."},
            },
        },
    },
    {
        "name": "listening_context",
        "description": (
            "Completion broken down by how playback started (reason_start), device family and "
            "offline. reason_start is the meaningful axis. NOTE: shuffle and incognito are almost "
            "never used in this history and are returned as raw counts only -- do not draw "
            "conclusions from them. "
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "limit": {"type": "integer", "description": "Max rows to return (default 25, capped at 200)."},
            },
        },
    },
    {
        "name": "listening_sessions",
        "description": (
            "Session shape (count, average length in real minutes, longest) plus the busiest "
            "local-time hour/day slots. Use for 'when do I listen' and 'how long are my sessions'. "
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "start_date": {"type": "string", "description": "YYYY-MM-DD"},
                "end_date": {"type": "string", "description": "YYYY-MM-DD"},
                "limit": {"type": "integer", "description": "Max slots to return (default 25, capped at 200)."},
            },
            "required": ["start_date", "end_date"],
        },
    },
    {
        "name": "taste_timeline",
        "description": (
            "Share of listening per month by genre or artist. Share, not raw counts, so months with "
            "different total listening are comparable. Use for 'how has my taste changed'. "
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "start_date": {"type": "string", "description": "YYYY-MM-DD"},
                "end_date": {"type": "string", "description": "YYYY-MM-DD"},
                "by": {"type": "string", "description": "'genre' (default) or 'artist'."},
                "limit": {"type": "integer", "description": "Max rows to return (default 40, capped at 200)."},
            },
            "required": ["start_date", "end_date"],
        },
    },
    {
        "name": "discovery_timeline",
        "description": "How many new artists entered rotation each month, and the discovery rate.",
        "input_schema": {
            "type": "object",
            "properties": {
                "start_date": {"type": "string", "description": "YYYY-MM-DD"},
                "end_date": {"type": "string", "description": "YYYY-MM-DD"},
            },
            "required": ["start_date", "end_date"],
        },
    },
    {
        "name": "new_artists_discovered",
        "description": "The specific artists first heard in a date range.",
        "input_schema": {
            "type": "object",
            "properties": {
                "start_date": {"type": "string", "description": "YYYY-MM-DD"},
                "end_date": {"type": "string", "description": "YYYY-MM-DD"},
                "limit": {"type": "integer", "description": "Max artists to return (default 25, capped at 200)."},
            },
            "required": ["start_date", "end_date"],
        },
    },
    {
        "name": "playlist_quality",
        "description": (
            "Keep/drop recommendations for Liked Songs, based on completion rate. Defaults to saved "
            "tracks only -- abandoning a track that was never saved is taste, not a playlist problem. "
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "verdict": {"type": "string", "description": "Filter to one of: keep, review, drop, insufficient_data."},
                "saved_only": {"type": "boolean", "description": "Restrict to Liked Songs. Default true."},
                "limit": {"type": "integer", "description": "Max tracks to return (default 25, capped at 200)."},
            },
        },
    },
    {
        "name": "wrapped",
        "description": (
            "A whole year in one call: totals, top artists/songs/genres, artists discovered and "
            "month-by-month listening. Prefer this over six separate calls for a yearly recap. "
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "year": {"type": "integer", "description": "Four-digit year."},
            },
            "required": ["year"],
        },
    },
    # --- Global scope: ~37k ListenBrainz users, play counts only ----------
    {
        "name": "global_top_artists",
        "description": (
            "Most played artists across all ~37k ListenBrainz users in a date range. Play counts only "
            "-- there are no global minutes. "
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "start_date": {"type": "string", "description": "YYYY-MM-DD"},
                "end_date": {"type": "string", "description": "YYYY-MM-DD"},
                "limit": {"type": "integer", "description": "Max artists to return (default 20, capped at 200)."},
            },
            "required": ["start_date", "end_date"],
        },
    },
    {
        "name": "global_artist_growth",
        "description": (
            "Artists rising or falling fastest week-over-week across all users, on the most recent "
            "date available. Ordered by absolute change, not percent. "
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "direction": {"type": "string", "description": "'rising' (default) or 'falling'."},
                "artist_filter": {"type": "string", "description": "Optional partial artist name."},
                "limit": {"type": "integer", "description": "Max artists to return (default 20, capped at 200)."},
            },
        },
    },
    {
        "name": "global_artist_lifecycle",
        "description": (
            "Where an artist sits in its global lifecycle: emerging, peaking, declining or dormant, "
            "with first/last seen, peak date and total plays. "
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "status": {"type": "string", "description": "Filter to emerging, peaking, declining or dormant."},
                "artist_filter": {"type": "string", "description": "Optional partial artist name."},
                "limit": {"type": "integer", "description": "Max artists to return (default 20, capped at 200)."},
            },
        },
    },
    {
        "name": "global_artist_loyalty",
        "description": (
            "Which artists have the most loyal audiences: the share of their listeners who came back "
            "for a second play. Artists under 5 distinct listeners are excluded. "
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "artist_filter": {"type": "string", "description": "Optional partial artist name."},
                "limit": {"type": "integer", "description": "Max artists to return (default 20, capped at 200)."},
            },
        },
    },
    {
        "name": "global_discovery_trend",
        "description": "Platform-wide discoveries per day and the discovery rate.",
        "input_schema": {
            "type": "object",
            "properties": {
                "limit": {"type": "integer", "description": "Max days to return (default 30, capped at 200)."},
            },
        },
    },
    {
        "name": "global_retention",
        "description": (
            "Rolling week-to-week listener retention across the platform. retention_rate is null for "
            "weeks whose following week is only partly observed -- report that as unknown, never as "
            "zero. "
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "limit": {"type": "integer", "description": "Max weeks to return (default 20, capped at 200)."},
            },
        },
    },
    {
        "name": "global_cohort_retention",
        "description": (
            "Survival by signup cohort: of the users whose FIRST-EVER listen was in month M, the "
            "share still listening in the current observation window. months_since_cohort is how "
            "long ago that cohort started -- use it as the x-axis. "
            "This is NOT a D1/D7/D30 curve and cannot be turned into one: cohorts run from 2002 to "
            "now while the data only observes the last ~30 days densely, so no cohort's own first "
            "weeks are visible. Say 'still active today', not 'retained at 30 days'. "
            "Cohort months come from a full-export census of true first listens, so unlike every "
            "other first-seen date in this data they are real signup dates. "
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "min_cohort_size": {
                    "type": "integer",
                    "description": (
                        "Skip cohorts smaller than this (default 50). The 2002-2005 cohorts hold a "
                        "handful of users each, so their survival rate is 0% or 100% by accident."
                    ),
                },
                "limit": {"type": "integer", "description": "Max cohort months, newest first (default 24, capped at 200)."},
            },
        },
    },
    # --- Cross-scope ------------------------------------------------------
    {
        "name": "recommend_trending_for_me",
        "description": (
            "Artists to recommend to this person, from co-listening: who else plays the artists "
            "they play, and what those people play that they do not. Already-played artists are "
            "excluded. This is the tool for 'recommend me something' or 'artists like the ones I "
            "listen to' -- it is the only one that reads both scopes. "
            "The list arrives already ranked -- keep its order. because_you_listen_to names the "
            "artist of theirs that led to each pick, so say WHY: 'X, because you listen to Y'. "
            "artist_genre, my_share_of_that_genre and the global_* columns are further context, "
            "not what chose the artist -- a null genre or null global column is normal and is "
            "not a reason to drop an artist from the answer. "
        ),
        "input_schema": {
            "type": "object",
            "properties": {
                "lookback_months": {"type": "integer", "description": "How far back to read my genre mix. Default 12."},
                "min_listeners": {"type": "integer", "description": "Global listener floor, to skip noise. Default 50."},
                "limit": {"type": "integer", "description": "Max artists to return (default 15, capped at 200)."},
            },
        },
    },
]


def _run_tool_loop(client, api_messages, max_turns: int = 5) -> str:
    """Shared agent loop.

    Was duplicated verbatim between answer_question and
    answer_question_with_history; the two differed only in how they built the
    opening message list, and every tool added had to be added to a loop that
    existed twice.
    """
    for _ in range(max_turns):
        response = client.messages.create(
            model=ANTHROPIC_MODEL,
            max_tokens=1024,
            system=_system_prompt(),
            tools=TOOLS,
            messages=api_messages,
        )

        if response.stop_reason == "end_turn":
            for block in response.content:
                if block.type == "text":
                    return block.text
            return "I don't have a response for that."

        api_messages.append({"role": "assistant", "content": response.content})
        tool_results = []
        for block in response.content:
            if block.type != "tool_use":
                continue
            result = db.run_tool(block.name, **block.input)
            tool_results.append({
                "type": "tool_result",
                "tool_use_id": block.id,
                "content": result,
            })

        if not tool_results:
            return "I don't have a response for that."

        api_messages.append({"role": "user", "content": tool_results})

    return "I hit the limit on query steps. Try a simpler question."


def answer_question(question: str) -> str:
    client = anthropic.Anthropic(api_key=ANTHROPIC_API_KEY)
    return _run_tool_loop(client, [{"role": "user", "content": question}])


def answer_question_with_history(messages: List[Dict[str, Any]]) -> str:
    """Same as answer_question but with prior conversation context."""
    client = anthropic.Anthropic(api_key=ANTHROPIC_API_KEY)
    return _run_tool_loop(client, list(messages))
