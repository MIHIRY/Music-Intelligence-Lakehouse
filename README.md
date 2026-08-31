# Spotify + ListenBrainz Listening Platform

Three pipelines answering three questions: what I played, *how* I actually
played it, and what 37,000 other people are listening to. Airflow + dbt, queried
in plain English from Slack.

## How it fits together

```mermaid
flowchart TD
    subgraph L1["Lane 1 · Personal history — hourly"]
        A[Spotify API] --> B[(Postgres<br/>staging)]
        B --> C[dbt-postgres] --> D[(analytical<br/>reporting)]
    end

    subgraph L2["Lane 2 · Personal intelligence — daily"]
        E[Extended Streaming<br/>History export] --> F[dbt-duckdb]
        F --> G[(spotify_analytics)]
    end

    subgraph L3["Lane 3 · Platform — daily"]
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

    style L1 fill:#e8f4ea,stroke:#2e7d32
    style L2 fill:#e7f0fb,stroke:#1565c0
    style L3 fill:#fdf0e3,stroke:#ef6c00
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

## Slack bot

```
/spotify How many hours did I actually listen to in 2024?
/spotify Which artists do I abandon most often?
/spotify Recommend trending artists related to my taste
```

DM or @mention it for follow-ups. Setup: [`slack_bot/README.md`](slack_bot/README.md).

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

<img width="900" alt="Superset dashboard" src="https://raw.githubusercontent.com/calbergs/spotify-api/refs/heads/master/images/superset_main.png">
