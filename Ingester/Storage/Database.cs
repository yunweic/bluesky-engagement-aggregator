using Npgsql;

namespace Ingester.Storage;

public static class Database
{
    private const string Schema = """
        CREATE TABLE IF NOT EXISTS engagements (
            actor_did   text        NOT NULL,  -- who liked/reposted
            collection  smallint    NOT NULL,  -- 1 = like, 2 = repost
            rkey        text        NOT NULL,
            subject_uri text        NOT NULL,  -- the post
            author_did  text        NOT NULL,  -- the post's author (parsed from subject_uri)
            event_time  timestamptz NOT NULL,  -- Jetstream time_us
            PRIMARY KEY (actor_did, collection, rkey)
        );

        CREATE TABLE IF NOT EXISTS post_counts (
            subject_uri  text        PRIMARY KEY,
            author_did   text        NOT NULL,
            like_count   int         NOT NULL DEFAULT 0,
            repost_count int         NOT NULL DEFAULT 0,
            updated_at   timestamptz NOT NULL
        );
        -- One index per Query API sort order (likes / reposts / recent), so each page is one index scan.
        -- "recent" works because the post rkey (end of subject_uri) is a timestamp-based TID.
        DROP INDEX IF EXISTS post_counts_author_idx;
        CREATE INDEX IF NOT EXISTS post_counts_author_likes_idx   ON post_counts (author_did, like_count DESC, subject_uri DESC);
        CREATE INDEX IF NOT EXISTS post_counts_author_reposts_idx ON post_counts (author_did, repost_count DESC, subject_uri DESC);
        CREATE INDEX IF NOT EXISTS post_counts_author_recent_idx  ON post_counts (author_did, subject_uri DESC);
        -- GraphQL subscriptions read "rows changed since watermark" after each NOTIFY.
        CREATE INDEX IF NOT EXISTS post_counts_updated_at_idx     ON post_counts (updated_at);

        -- Cached Bluesky profile lookups for post authors (mostly non-influencers).
        CREATE TABLE IF NOT EXISTS profile_cache (
            did             text        PRIMARY KEY,
            handle          text,
            followers_count int         NOT NULL,
            is_influencer   bool        NOT NULL,
            refreshed_at    timestamptz NOT NULL
        );
        -- Query API looks authors up by handle (incl. ones that dropped below the threshold).
        DROP INDEX IF EXISTS profile_cache_handle_idx;
        CREATE INDEX IF NOT EXISTS profile_cache_handle_full_idx ON profile_cache (handle);

        CREATE TABLE IF NOT EXISTS ingest_cursor (
            id      int    PRIMARY KEY CHECK (id = 1),  -- single row
            time_us bigint NOT NULL
        );
        """;

    public static async Task EnsureSchemaAsync(NpgsqlDataSource db, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand(Schema);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public static async Task<long?> LoadCursorAsync(NpgsqlDataSource db, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand("SELECT time_us FROM ingest_cursor WHERE id = 1");
        return await cmd.ExecuteScalarAsync(ct) as long?;
    }
}
