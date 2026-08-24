"""
Makes requests to the Spotify API to retrieve recently played songs and the corresponding genres
"""

import datetime as dt
import os.path
import sys
import time
from datetime import datetime
from pathlib import Path

import pandas as pd
import psycopg2
import requests
from postgres_connect import ConnectPostgres
from refresh import RefreshToken
from spotify_secrets import spotify_user_id
from yaml_load import yaml_loader


def request_with_retry(url, headers, max_retries=3, backoff_seconds=2, timeout=30):
    """GET with exponential-backoff retries for transient failures (5xx
    responses, connection errors, timeouts) -- e.g. the 503 Spotify's API
    occasionally returns mid-pagination on the saved-tracks endpoint.

    4xx responses (401/403 auth failures) are returned immediately without
    retrying: a bad/expired token or missing scope fails identically on every
    attempt, so retrying just delays the caller's existing fail-fast error
    handling for no benefit -- same reasoning as extract_spotify_data's
    retries=0 in the DAG.
    """
    attempt = 0
    while True:
        try:
            response = requests.get(url, headers=headers, timeout=timeout)
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
            attempt += 1
            if attempt > max_retries:
                raise
            wait = backoff_seconds * (2 ** (attempt - 1))
            print(
                f"WARNING: {e.__class__.__name__} on {url}, retrying in {wait}s "
                f"(attempt {attempt}/{max_retries})...",
                file=sys.stderr,
            )
            time.sleep(wait)
            continue

        if response.status_code >= 500 and attempt < max_retries:
            attempt += 1
            wait = backoff_seconds * (2 ** (attempt - 1))
            print(
                f"WARNING: {url} returned {response.status_code}, retrying in {wait}s "
                f"(attempt {attempt}/{max_retries})...",
                file=sys.stderr,
            )
            time.sleep(wait)
            continue

        return response


def spotify_cursor_ms(max_played_at_utc, now=None):
    """Milliseconds-since-epoch cursor for recently-played's `after` param.

    `spotify_songs.played_at_utc` is a Postgres `timestamp` (no time zone), so
    psycopg2 returns a NAIVE datetime that nonetheless holds a UTC value.
    Calling .timestamp() on it directly makes Python interpret it in the host's
    LOCAL zone: west of UTC that pushes the cursor hours into the future, the
    endpoint returns zero items, and the pipeline silently stops ingesting
    without raising. The tzinfo is stamped on explicitly to pin it to UTC.

    `max_played_at_utc` of None means the table is empty, so fall back to
    t - 90 days.
    """
    if max_played_at_utc is None:
        now = now or dt.datetime.now(dt.timezone.utc)
        return int((now - dt.timedelta(days=90)).timestamp()) * 1000

    if max_played_at_utc.tzinfo is None:
        max_played_at_utc = max_played_at_utc.replace(tzinfo=dt.timezone.utc)
    return int(max_played_at_utc.timestamp()) * 1000


def extract_song_rows(song_data):
    """Pluck the spotify_songs columns out of a recently-played page.

    `artist_name` and `artist_id` both come from `track.artists[0]`. They used
    to be read from different objects -- the name from `track.album.artists[0]`
    -- which disagree on compilations (album credited to "Various Artists") and
    on features, so a row could name one artist and key on another.
    """
    rows = {
        "played_at_utc": [],
        "played_date_utc": [],
        "song_name": [],
        "artist_name": [],
        "song_duration_ms": [],
        "song_link": [],
        "album_art_link": [],
        "album_name": [],
        "album_id": [],
        "artist_id": [],
        "track_id": [],
    }

    for song in song_data["items"]:
        track = song["track"]
        artist = track["artists"][0]
        images = track["album"]["images"]

        rows["played_at_utc"].append(song["played_at"])
        rows["played_date_utc"].append(song["played_at"][0:10])
        rows["song_name"].append(track["name"])
        rows["artist_name"].append(artist["name"])
        rows["song_duration_ms"].append(track["duration_ms"])
        rows["song_link"].append(track["external_urls"]["spotify"])
        # images are ordered widest-first; index 1 is the medium (300px) art.
        # Singles occasionally ship only one image, so fall back rather than
        # blowing up the whole run on an IndexError.
        rows["album_art_link"].append(images[1]["url"] if len(images) > 1 else (images[0]["url"] if images else None))
        rows["album_name"].append(track["album"]["name"])
        rows["album_id"].append(track["album"]["id"])
        rows["artist_id"].append(artist["id"])
        rows["track_id"].append(track["id"])

    return rows


def write_daily_archive(song_df, songs_root):
    """Append each played date's rows to
    `<songs_root>/<year>/<month>/<date>.csv`.

    Both branches filter `song_df` down to the date being written. The append
    branch previously concatenated the whole batch, so a run spanning N dates
    wrote every row into all N of that run's files.
    """
    for date in set(song_df["played_date_utc"]):
        played_dt = datetime.strptime(date, "%Y-%m-%d")
        output_song_dir = Path(f"{songs_root}/{played_dt.year}/{played_dt.month}")
        path_to_songs_file = f"{output_song_dir}/{date}.csv"

        day_df = song_df.loc[song_df["played_date_utc"] == date]
        if os.path.exists(path_to_songs_file):
            day_df = pd.concat(
                [pd.read_csv(path_to_songs_file), day_df], ignore_index=True
            )
        else:
            output_song_dir.mkdir(parents=True, exist_ok=True)
        day_df.to_csv(path_to_songs_file, index=False)


class RetrieveSongs:
    def __init__(self):
        self.user_id = spotify_user_id  # Spotify username
        self.spotify_token = ""  # Spotify access token

    # Query the postgres database to get the latest played timestamp
    def get_latest_listened_timestamp(self):
        conn = ConnectPostgres().postgres_connector()
        cur = conn.cursor()

        query = "SELECT MAX(played_at_utc) FROM public.spotify_songs"

        try:
            cur.execute(query)
            max_played_at_utc = cur.fetchall()[0][0]
        except psycopg2.errors.UndefinedTable:
            # Table does not exist, treat as no data
            max_played_at_utc = None

        # If the spotify_songs table is empty, this falls back to t - 90 days.
        return spotify_cursor_ms(max_played_at_utc)

    # Extract recently played songs from Spotify API
    def get_songs(self):
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "Authorization": "Bearer {}".format(self.spotify_token),
        }

        latest_timestamp = RetrieveSongs().get_latest_listened_timestamp()
        config = yaml_loader()
        songs = config["files"]["songs"]
        genres = config["files"]["genres"]
        genres_tmp = config["files"]["genres_tmp"]

        # Download all songs listened to since the last run or since the earliest listen date
        song_response = request_with_retry(
            "https://api.spotify.com/v1/me/player/recently-played?limit=50&after={time}".format(
                time=latest_timestamp
            ),
            headers=headers,
        )
        if song_response.status_code != 200:
            print(
                "ERROR: Spotify recently-played API returned "
                f"{song_response.status_code}: {song_response.text[:200]}",
                file=sys.stderr,
            )
            song_response.raise_for_status()
        try:
            song_data = song_response.json()
        except ValueError:
            print(
                "ERROR: Failed to parse Spotify recently-played response as JSON. "
                f"Status {song_response.status_code}, body starts with: {song_response.text[:200]}",
                file=sys.stderr,
            )
            raise

        # Extract only the necessary data from the json object
        song_dict = extract_song_rows(song_data)
        artist_ids = song_dict["artist_id"]

        song_df = pd.DataFrame(
            song_dict,
            columns=[
                "played_at_utc",
                "played_date_utc",
                "song_name",
                "artist_name",
                "song_duration_ms",
                "song_link",
                "album_art_link",
                "album_name",
                "album_id",
                "artist_id",
                "track_id",
            ],
        )

        last_updated_datetime_utc = dt.datetime.utcnow()
        song_df["last_updated_datetime_utc"] = last_updated_datetime_utc
        song_df = song_df.sort_values("played_at_utc", ascending=True)

        # Remove latest song since last run since this will be a duplicate then write to csv
        song_df = song_df.iloc[1:, :]
        song_df.to_csv(f"{songs}.csv", index=False)

        write_daily_archive(song_df, songs)

        # Retrieve the corresponding genres for the artists in the artist_ids list
        artist_ids_genres = []
        artist_names = []
        artist_genres = []

        artist_ids_dedup = set(artist_ids)

        for id in artist_ids_dedup:
            artist_response = request_with_retry(
                "https://api.spotify.com/v1/artists/{id}".format(id=id), headers=headers
            )
            if artist_response.status_code != 200:
                print(
                    "ERROR: Spotify artist API returned "
                    f"{artist_response.status_code} for id {id}: {artist_response.text[:200]}",
                    file=sys.stderr,
                )
                artist_response.raise_for_status()
            try:
                artist_data = artist_response.json()
            except ValueError:
                print(
                    "ERROR: Failed to parse Spotify artist response as JSON for id "
                    f"{id}. Status {artist_response.status_code}, body starts with: {artist_response.text[:200]}",
                    file=sys.stderr,
                )
                raise

            artist_ids_genres.append(artist_data["id"])
            artist_names.append(artist_data["name"])

            if len(artist_data["genres"]) == 0:
                artist_genres.append(None)
            else:
                artist_genres.append(artist_data["genres"][0])

        artist_dict = {
            "artist_id": artist_ids_genres,
            "artist_name": artist_names,
            "artist_genre": artist_genres,
        }

        artist_genre_df = pd.DataFrame(
            artist_dict, columns=["artist_id", "artist_name", "artist_genre"]
        )

        artist_genre_df.to_csv(f"{genres_tmp}.csv", index=False)
        artist_genre_df_nh = pd.read_csv(f"{genres_tmp}.csv", sep=",")
        try:
            curr_artist_genre_df = pd.read_csv(f"{genres}.csv", sep=",")
            curr_artist_genre_df = pd.concat([curr_artist_genre_df, artist_genre_df_nh], ignore_index=True)
            curr_artist_genre_df.drop_duplicates(
                subset="artist_id", keep="first", inplace=True
            )
            curr_artist_genre_df[
                "last_updated_datetime_utc"
            ] = last_updated_datetime_utc
            curr_artist_genre_df.to_csv(f"{genres}.csv", index=False)
        except:
            artist_genre_df_nh["last_updated_datetime_utc"] = last_updated_datetime_utc
            artist_genre_df_nh.to_csv(f"{genres}.csv", index=False)
        os.remove(f"{genres_tmp}.csv")

    # Extract the user's saved ("liked") tracks from Spotify API.
    # No incremental cursor exists for this endpoint (unlike recently-played),
    # so this always does a full paginated fetch; the loader does a full
    # table refresh to match (see create_spotify_saved_tracks.sql), which
    # also correctly drops tracks the user has since unliked.
    #
    # Requires the `user-library-read` scope, added after this endpoint was
    # introduced — an existing refresh token won't have it until re-auth
    # (see reauth.py). Until then this writes an empty (header-only) CSV
    # instead of raising, so the rest of the pipeline (songs, genres, dbt)
    # keeps working unaffected.
    SAVED_TRACKS_COLUMNS = ["track_id", "song_name", "artist_name", "album_name", "added_at_utc"]

    def get_saved_tracks(self):
        headers = {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "Authorization": "Bearer {}".format(self.spotify_token),
        }
        config = yaml_loader()
        saved_tracks = config["files"]["saved_tracks"]

        track_ids = []
        song_names = []
        artist_names = []
        album_names = []
        added_at_utc = []

        url = "https://api.spotify.com/v1/me/tracks?limit=50"
        while url:
            response = request_with_retry(url, headers=headers)
            if response.status_code == 403:
                print(
                    "WARNING: Spotify saved-tracks API returned 403 (missing "
                    "user-library-read scope). Run operators/reauth.py to "
                    "re-authorize with the expanded scope. Skipping saved-tracks "
                    "sync for this run.",
                    file=sys.stderr,
                )
                pd.DataFrame(columns=self.SAVED_TRACKS_COLUMNS + ["last_updated_datetime_utc"]).to_csv(
                    f"{saved_tracks}.csv", index=False
                )
                return
            if response.status_code != 200:
                print(
                    "ERROR: Spotify saved-tracks API returned "
                    f"{response.status_code}: {response.text[:200]}",
                    file=sys.stderr,
                )
                response.raise_for_status()
            try:
                data = response.json()
            except ValueError:
                print(
                    "ERROR: Failed to parse Spotify saved-tracks response as JSON. "
                    f"Status {response.status_code}, body starts with: {response.text[:200]}",
                    file=sys.stderr,
                )
                raise

            for item in data["items"]:
                track = item["track"]
                track_ids.append(track["id"])
                song_names.append(track["name"])
                artist_names.append(track["artists"][0]["name"])
                album_names.append(track["album"]["name"])
                added_at_utc.append(item["added_at"])

            url = data.get("next")

        saved_dict = {
            "track_id": track_ids,
            "song_name": song_names,
            "artist_name": artist_names,
            "album_name": album_names,
            "added_at_utc": added_at_utc,
        }
        saved_df = pd.DataFrame(saved_dict, columns=self.SAVED_TRACKS_COLUMNS)
        # Spotify's saved-tracks pagination has no stable cursor, so a like/unlike
        # or reorder happening mid-fetch can shift items across pages and cause
        # the same track to come back on two different pages. The loader does a
        # raw COPY into a table with track_id as primary key, so any duplicate
        # here fails the whole load -- drop them before writing.
        saved_df = saved_df.drop_duplicates(subset="track_id", keep="last")
        saved_df["last_updated_datetime_utc"] = dt.datetime.utcnow()
        saved_df.to_csv(f"{saved_tracks}.csv", index=False)

    def call_refresh(self):
        print("Refreshing token...")
        refresher = RefreshToken()
        self.spotify_token = refresher.refresh()
        print("Getting songs...")
        self.get_songs()
        print("Getting saved tracks...")
        self.get_saved_tracks()


if __name__ == "__main__":
    tracks = RetrieveSongs()
    tracks.call_refresh()
