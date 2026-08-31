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
