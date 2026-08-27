# Spotify Slack bot

Ask questions about music listening in Slack. The bot uses Claude tool-calling
over Postgres marts and answers in plain language.

**One bot, two scopes.** It answers questions about you *and* about the wider
ListenBrainz population, and one tool bridges them.

| Scope | Schema | Example |
|---|---|---|
| Personal (default) | `spotify_analytics` | `/spotify What do I skip most often?` |
| Global | `gold` | `/spotify Which artists have the most loyal audiences?` |
| Both | — | `/spotify Recommend trending artists related to my taste` |

Scope is decided by which tool Claude picks, not by a flag you pass: personal
tools keep plain names, global ones are prefixed `global_`. An unqualified
question is treated as personal.

**What the personal scope can now answer that it could not before:** genuine
minutes listened, skip and completion rates, which tracks to cut from Liked
Songs, how playback context changes behaviour, when you discover artists, and
how your taste has moved since 2020. All of that comes from the Spotify
Extended Streaming History export — the hourly API pipeline records only that
a play happened, never how much of it you listened to.

> Playback detail exists only for the export's span (2020-12-11 to
> 2024-10-19). Ask `What data do you have?` and the bot will tell you both
> ranges. Outside that window it will say a question is unanswerable rather
> than report a zero.

**Conversation history:** You can also DM the app or @mention it in a channel; the bot keeps the last 20 messages per conversation for follow-ups (e.g. "What about last year?"). See **Optional: Events API** below.

---

## 1. Prerequisites

- PostgreSQL with the `spotify_analytics` schema populated. That comes from
  `listenbrainz_dag`'s `export_personal_marts_to_postgres` task, not from the
  hourly Spotify DAG.
- For the `global_*` tools, the `gold` schema too, from the same DAG's
  `export_marts_to_postgres` task.
- Python 3.9+ with dependencies below.

The bot reads **only** those Postgres marts. It never opens the DuckDB
warehouse: that file is single-writer and Airflow holds it during the nightly
build, so a second reader would deadlock the run. It also no longer reads raw
`spotify_songs` — doing so skipped the `spotify_excluded_plays` anti-join and
the timezone conversion, which is why the bot's answers used to disagree with
the Superset dashboards.

---

## 2. Install dependencies

From the **Spotify repo root**, with your virtualenv activated:

```bash
pip install flask anthropic requests psycopg2-binary
```

---

## 3. Slack app setup

1. Go to [Slack API – Your Apps](https://api.slack.com/apps) → **Create New App** → **From scratch**.
2. Name it (e.g. "Spotify") and pick your workspace.
3. **Slash Commands** → **Create New Command**:
   - Command: `/spotify`
   - Request URL: your public URL (see step 5) + `/slack/spotify`, e.g. `https://your-domain.com/slack/spotify`
   - Short description: `Ask questions about your Spotify listening history`
   - Usage hint: `Who are my top artists this month?`
4. **Basic Information** → **App Credentials**: copy **Signing Secret**.
5. **OAuth & Permissions** → **Bot Token Scopes**: add **`chat:write`** if you use the **weekly summary** (Airflow posts to a channel) or DMs/@mentions. Without it, weekly summary fails with `missing_scope`, `needed: chat:write:bot`.
6. **Install App** → Install to workspace (or **Reinstall to Workspace** after adding scopes). Copy the **Bot User OAuth Token** (`xoxb-...`) for weekly summary or DMs.

---

## 4. Environment / config

The bot needs:

- **SLACK_SIGNING_SECRET** – From Slack app → Basic Information → App Credentials.
- **ANTHROPIC_API_KEY** – From [Anthropic Console](https://console.anthropic.com/).
- **SLACK_BOT_TOKEN** – Required for the **weekly summary** (Airflow → Slack channel) and optional for DMs/@mentions. Bot User OAuth Token; the app must have **chat:write** scope.
- **Postgres** – Same as your Spotify pipeline. Either:
  - Use `operators/app_secrets.py` (with `host`, `port`, `pg_user`, `pg_password`, `dbname`), or
  - Set env: `SPOTIFY_PG_HOST`, `SPOTIFY_PG_PORT`, `PG_USER`, `PG_PASSWORD`, `PG_DATABASE` (default `airflow`).

**Option A** – add to `operators/app_secrets.py` (gitignored):

```python
SLACK_SIGNING_SECRET = "your_signing_secret_here"
ANTHROPIC_API_KEY = "sk-ant-..."
SLACK_BOT_TOKEN = "xoxb-..."   # optional, for DMs / @mentions
# pg_* already there
```

**Option B** – export in the shell:

```bash
export SLACK_SIGNING_SECRET="..."
export ANTHROPIC_API_KEY="sk-ant-..."
export SPOTIFY_PG_HOST=localhost   # when running on your Mac
```

---

## 5. Expose your server to the internet

Slack must POST to your app. For local dev use [ngrok](https://ngrok.com/): `ngrok http 5050` and set the Slash Command Request URL to `https://xxxx.ngrok.io/slack/spotify`. For production, run on a server with HTTPS and set the URL to `https://your-domain.com/slack/spotify`.

---

## 6. Run the app

From the **Spotify repo root** (so `operators` and `slack_bot` are importable):

```bash
python -m slack_bot.app
```

Server listens on `http://0.0.0.0:5003` (port 5003; use the proxy + ngrok 5050 for one tunnel). In Slack:

```
# personal
/spotify Who are my top artists this month?
/spotify How many hours did I actually listen to in 2024?
/spotify Which artists do I abandon most often?
/spotify Which Liked Songs should I drop?
/spotify When do I listen? How long are my sessions?
/spotify How has my taste changed since 2020?

# global
/spotify Which artists are growing fastest right now?
/spotify Which artists have the most loyal audiences?

# both at once
/spotify Recommend globally trending artists related to my taste
```

You’ll get “Thinking…” then the answer when Claude and the DB respond.

---

## Checking the queries after a mart changes

`tests/test_slack_bot_db.py` proves the tool schemas and the Python functions
agree and that scopes never cross, but it never executes SQL -- so it cannot
tell you a query references a column that no longer exists. For that:

```bash
python -m slack_bot.smoke_queries              # against the local DuckDB stand-in
python -m slack_bot.smoke_queries --postgres   # against the real warehouse
```

It runs every tool's real SQL and reports rows returned. **It treats an empty
result as loudly as an error**, because that is how the one real bug in this
layer hid: the cross-scope recommendation took candidate genres from the
personal fact, so every candidate was an artist already played and the
anti-join removed all of them. Valid SQL, real columns, every unit test green,
zero rows forever.

Run it after any change to the `spotify_analytics` or `gold` marts.

## Weekly summary (Airflow)

The DAG task `weekly_summary_to_slack` runs on Monday and posts a summary to Slack (e.g. `#general`). It uses **SLACK_BOT_TOKEN** and the Slack API `chat.postMessage`. You need:

1. **Bot scope `chat:write`** (OAuth & Permissions → Bot Token Scopes). Add it, then **Reinstall to Workspace** and set the Bot User OAuth Token where the DAG runs.
2. **Bot in the channel** – The bot must be a member of the target channel. In Slack, go to the channel (e.g. `#general`) and run **`/invite @YourSpotifyAppName`** (or add the app via channel settings). Otherwise you get `"error":"not_in_channel"`.

---

## Summary checklist

- [ ] Postgres has the `spotify_analytics` schema (and `gold` for global tools),
      exported by `listenbrainz_dag`.
- [ ] Dependencies installed (`flask`, `anthropic`, `requests`, `psycopg2-binary`).
- [ ] Slack app created; Slash Command `/spotify` with Request URL = `https://<your-public-host>/slack/spotify`.
- [ ] For **weekly summary**: Bot scope **`chat:write`** added and app reinstalled; **SLACK_BOT_TOKEN** set where Airflow runs.
- [ ] Signing Secret and Anthropic API key set (in `operators/app_secrets.py` or env).
- [ ] App running and reachable (ngrok or production).
- [ ] Test with `/spotify top artists this month`.

---

## Optional: Events API (conversation history)

To have the bot remember context when you **DM it** or **@mention it**:

1. **OAuth & Permissions** → add scopes **`chat:write`** and **`app_mentions:read`**. Reinstall and set **SLACK_BOT_TOKEN**.
2. **Event Subscriptions** → On → Request URL = `https://<your-public-host>/slack/events`.
3. **Subscribe to bot events**: **`message.im`**, **`app_mention`**.
4. Restart the app. DM or @mention the app and ask follow-ups; history is kept per conversation (last 20 messages).
