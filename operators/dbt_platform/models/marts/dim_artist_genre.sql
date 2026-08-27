-- Artist -> genre, one row per artist. Grain: artist_name.
--
-- A thin pass-through of the Last.fm backfill (operators/genre_backfill.py,
-- 49,999 artists, 78.8% resolved) that exists for ONE reason: to get genre
-- into Postgres.
--
-- Without it the Copilot cannot answer its flagship cross-scope question.
-- "Recommend globally trending artists related to my taste" needs the genre of
-- artists the user has NEVER played -- that is the whole point -- and genre
-- lived only in Silver Parquet, which the bot must never read. The first
-- version of that query derived genre from the personal fact instead, which
-- meant every candidate was an artist already in the play history, and the
-- anti-join that excludes those then removed all of them. It returned zero
-- rows by construction.
--
-- artist_name is the only key available: ListenBrainz MBID coverage is 0.02%
-- and the Spotify export carries no artist_id, so both sides of the platform
-- already join genre on free-text name.
--
-- ~40k rows once nulls are dropped, so exporting it costs a few MB.

select
    artist_name,
    artist_genre

from {{ source('silver', 'artists_genre') }}

where artist_genre is not null
  and artist_genre != ''
  and artist_name is not null

-- The backfill measured 0 duplicate artists, but this model is a join's build
-- side in Postgres: a duplicate here would silently fan out the
-- recommendation query rather than fail, so collapse defensively.
qualify row_number() over (partition by artist_name order by artist_genre) = 1
