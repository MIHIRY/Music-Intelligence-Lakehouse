# Spotify + ListenBrainz Listening Platform

Three pipelines answering three questions: what I played, *how* I actually
played it, and what 37,000 other people are listening to. Airflow + dbt, queried
in plain English from Slack.

## How it fits together

```mermaid
flowchart TD
    subgraph L1["Lane 1: Personal history (hourly)"]
        A[Spotify API] --> B[(Postgres<br/>staging)]
        B --> C[dbt-postgres] --> D[(analytical<br/>reporting)]
    end

    subgraph L2["Lane 2: Personal intelligence (daily)"]
        E[Extended Streaming<br/>History export] --> F[dbt-duckdb]
        F --> G[(spotify_analytics)]
    end

    subgraph L3["Lane 3: Platform (daily)"]
        H[ListenBrainz dumps] --> I[Bronze<br/>raw JSON]
        I --> J[Silver<br/>Parquet]
        J --> K[dbt-duckdb] --> L[(gold)]
    end

    B -.-> F
    D --> S[Superset dashboards]
    G --> S
    L --> S
    G --> Q["/spotify Slack bot"]
    L --> Q
```

| | Lane 1 | Lane 2 | Lane 3 |
|---|---|---|---|
| Source | Spotify API | History export | ListenBrainz dumps |
| Scale | ~10k rows | ~16k plays | **141M listens**, 37.5k users |

**Why three?** The hourly API records only *that* a play happened — no
`ms_played`, no skip, no device — so skip rate and real listening time aren't
derivable from it at any effort. The history export is the only source of those
(Lane 2). Lane 3 is a different question: population-scale trends, retention and
recommendations.

**What you get:** hours actually listened, skip/completion rates, sessions,
taste drift, which Liked Songs to drop · artist growth, lifecycle, loyalty,
retention, taste communities · and a recommendation graph built from shared
listeners that says *why* it suggested something.

## The Copilot

An on-demand `/spotify` Slack command answers questions in plain English across
both scopes. DM it or @mention it for multi-turn follow-ups.

```
/spotify How many hours did I actually listen to in 2024?
/spotify Which artists do I abandon most often?
/spotify Which artists have the most loyal audiences?
/spotify Recommend trending artists related to my taste
```

Real output from the warehouse. *"Which artists do I abandon most often?"* —
answerable only because the history export carries `reason_end`:

```json
{"artist_name": "Plan B",         "plays": 23, "completions": 0, "skip_rate": "0.826"}
{"artist_name": "Mamta Sharma",   "plays": 23, "completions": 0, "skip_rate": "0.739"}
{"artist_name": "Michael Jackson","plays": 22, "completions": 0, "skip_rate": "0.409"}
```

*"Recommend trending artists related to my taste"* — the recommendation graph
crosses both scopes and says **why** it picked each artist:

```json
{"artist_name": "Pink Floyd",  "because_you_listen_to": "Radiohead",
 "recommendation_score": "0.328", "global_listeners": 4799, "status": "peaking"}
{"artist_name": "David Bowie", "because_you_listen_to": "Radiohead",
 "recommendation_score": "0.305", "global_listeners": 4220, "status": "peaking"}
```

Setup: [`slack_bot/README.md`](slack_bot/README.md).

## Getting started

1. [Get Spotify API access](setup/spotify_api_access.md)
2. Run the shared `data-platform` Airflow stack — provisions Postgres, runs the
   DAGs (dbt included), starts Superset
3. [Enable Slack failure alerts](setup/slack_notifications.md)

Work on the dbt project without Airflow, Postgres or Docker:

```bash
python operators/dbt_platform/local_dev.py --silver .local/silver
```

## Tests

```bash
pytest                          # 236 tests, no infra needed
dbt build --no-partial-parse    # 231 models, data + unit tests
```

`--no-partial-parse` matters: partial parse silently skips new test files, so a
red test can read as a pass.

**Stack:** Airflow · dbt (Postgres + DuckDB) · PostgreSQL · DuckDB · Superset · Docker · Python

## Dashboards

Superset, reading the exported marts.

<img width="800" alt="Overview" src="images/superset_main.png">
<img width="800" alt="Top metrics" src="images/superset_top_metrics.png">
<img width="800" alt="Listening history" src="images/superset_listening_history.png">
<img width="800" alt="Listening heatmap" src="images/superset_heatmap.png">
<img width="800" alt="Quarterly trend" src="images/superset_quarterly_trend.png">
<img width="800" alt="All-time top songs" src="images/superset_all_time_top_songs.png">
