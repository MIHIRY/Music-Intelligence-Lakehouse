"""Unit tests for operators/main.py's request_with_retry -- the retry/
backoff logic behind every Spotify API call this pipeline makes."""
import datetime as dt
from unittest.mock import MagicMock, patch

import pandas as pd

import requests

from main import (
    extract_song_rows,
    request_with_retry,
    spotify_cursor_ms,
    write_daily_archive,
)


def _response(status_code):
    resp = MagicMock()
    resp.status_code = status_code
    return resp


@patch("main.time.sleep")
@patch("main.requests.get")
def test_returns_immediately_on_success(mock_get, mock_sleep):
    mock_get.return_value = _response(200)

    response = request_with_retry("http://example.com", headers={})

    assert response.status_code == 200
    assert mock_get.call_count == 1
    mock_sleep.assert_not_called()


@patch("main.time.sleep")
@patch("main.requests.get")
def test_client_error_returns_immediately_without_retrying(mock_get, mock_sleep):
    """A 401/403 fails identically on every attempt -- retrying just delays
    the caller's existing fail-fast error handling for no benefit."""
    mock_get.return_value = _response(401)

    response = request_with_retry("http://example.com", headers={}, max_retries=3)

    assert response.status_code == 401
    assert mock_get.call_count == 1
    mock_sleep.assert_not_called()


@patch("main.time.sleep")
@patch("main.requests.get")
def test_retries_on_server_error_then_succeeds(mock_get, mock_sleep):
    mock_get.side_effect = [_response(503), _response(503), _response(200)]

    response = request_with_retry("http://example.com", headers={}, max_retries=3, backoff_seconds=0.01)

    assert response.status_code == 200
    assert mock_get.call_count == 3
    assert mock_sleep.call_count == 2


@patch("main.time.sleep")
@patch("main.requests.get")
def test_gives_up_after_max_retries_on_persistent_server_error(mock_get, mock_sleep):
    """Returns the last (failing) response rather than raising -- the
    caller (e.g. get_songs) is responsible for calling raise_for_status."""
    mock_get.return_value = _response(503)

    response = request_with_retry("http://example.com", headers={}, max_retries=2, backoff_seconds=0.01)

    assert response.status_code == 503
    assert mock_get.call_count == 3  # initial attempt + 2 retries


@patch("main.time.sleep")
@patch("main.requests.get")
def test_retries_on_connection_error_then_succeeds(mock_get, mock_sleep):
    mock_get.side_effect = [requests.exceptions.ConnectionError(), _response(200)]

    response = request_with_retry("http://example.com", headers={}, max_retries=3, backoff_seconds=0.01)

    assert response.status_code == 200
    assert mock_get.call_count == 2


@patch("main.time.sleep")
@patch("main.requests.get")
def test_raises_after_max_retries_on_persistent_connection_error(mock_get, mock_sleep):
    mock_get.side_effect = requests.exceptions.ConnectionError()

    try:
        request_with_retry("http://example.com", headers={}, max_retries=2, backoff_seconds=0.01)
        assert False, "expected ConnectionError to propagate"
    except requests.exceptions.ConnectionError:
        pass

    assert mock_get.call_count == 3  # initial attempt + 2 retries


class TestWriteDailyArchive:
    """The per-date CSV archive under spotify_data/spotify_songs/<year>/<month>/.

    The append branch historically wrote the *entire* multi-date batch into
    each date's file instead of filtering to that date, so a batch spanning N
    dates duplicated every row into all N files.
    """

    def _batch(self):
        return pd.DataFrame(
            {
                "played_at_utc": ["2024-01-01T11:00:00Z", "2024-01-02T09:00:00Z"],
                "played_date_utc": ["2024-01-01", "2024-01-02"],
                "song_name": ["jan1", "jan2"],
            }
        )

    def test_append_writes_only_that_dates_rows(self, tmp_path):
        songs_root = tmp_path / "spotify_songs"
        (songs_root / "2024" / "1").mkdir(parents=True)
        pd.DataFrame(
            {
                "played_at_utc": ["2024-01-01T10:00:00Z"],
                "played_date_utc": ["2024-01-01"],
                "song_name": ["already_there"],
            }
        ).to_csv(songs_root / "2024" / "1" / "2024-01-01.csv", index=False)

        write_daily_archive(self._batch(), str(songs_root))

        jan1 = pd.read_csv(songs_root / "2024" / "1" / "2024-01-01.csv")
        assert set(jan1["song_name"]) == {"already_there", "jan1"}
        assert set(jan1["played_date_utc"]) == {"2024-01-01"}


class TestExtractSongRows:
    """Plucking the columns spotify_songs needs out of a recently-played page."""

    def _item(self):
        """A compilation: the album is credited to Various Artists, the track
        to the real performer. Spotify's two artist lists disagree here, which
        is exactly when reading them from different objects goes wrong."""
        return {
            "played_at": "2024-01-01T10:00:00.000Z",
            "track": {
                "name": "Track",
                "id": "track1",
                "duration_ms": 210000,
                "external_urls": {"spotify": "https://open.spotify.com/track/track1"},
                "artists": [{"name": "Real Artist", "id": "real_artist_id"}],
                "album": {
                    "name": "Some Compilation",
                    "id": "album1",
                    "artists": [{"name": "Various Artists", "id": "various_id"}],
                    "images": [{"url": "img640"}, {"url": "img300"}],
                },
            },
        }

    def test_artist_name_and_id_come_from_the_same_artist(self):
        rows = extract_song_rows({"items": [self._item()]})

        assert rows["artist_name"] == ["Real Artist"]
        assert rows["artist_id"] == ["real_artist_id"]


class TestSpotifyCursorMs:
    """The `after` cursor for /me/player/recently-played.

    spotify_songs.played_at_utc is a Postgres `timestamp` (no time zone), so
    psycopg2 hands back a NAIVE datetime that holds a UTC value. Calling
    .timestamp() on it makes Python interpret it in the host's LOCAL zone.
    West of UTC that pushes the cursor hours into the FUTURE, the endpoint
    returns zero items, and the pipeline silently stops ingesting with no
    error at all.
    """

    def test_naive_value_is_read_as_utc_not_local_time(self):
        # 2024-01-01T12:00:00Z
        assert spotify_cursor_ms(dt.datetime(2024, 1, 1, 12, 0, 0)) == 1704110400000

    def test_naive_and_aware_inputs_agree(self):
        aware = dt.datetime(2024, 6, 15, 8, 30, 0, tzinfo=dt.timezone.utc)
        assert spotify_cursor_ms(aware.replace(tzinfo=None)) == spotify_cursor_ms(aware)

    def test_cursor_never_lands_in_the_future(self):
        """The failure mode: a cursor ahead of now means Spotify returns
        nothing and the pipeline stalls without raising."""
        now = dt.datetime.now(dt.timezone.utc)
        just_played = now.replace(tzinfo=None) - dt.timedelta(minutes=1)
        assert spotify_cursor_ms(just_played) < int(now.timestamp()) * 1000

    def test_empty_table_falls_back_to_ninety_days_before_now(self):
        now = dt.datetime(2024, 3, 1, 0, 0, 0, tzinfo=dt.timezone.utc)
        expected = int((now - dt.timedelta(days=90)).timestamp()) * 1000
        assert spotify_cursor_ms(None, now=now) == expected
