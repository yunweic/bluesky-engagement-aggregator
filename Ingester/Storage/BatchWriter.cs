using System.Diagnostics;
using System.Threading.Channels;
using Ingester.Influencers;
using Ingester.Ingestion;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Ingester.Storage;

public sealed class WriterOptions
{
    public int MaxBatchSize { get; set; } = 1000;
    public int FlushIntervalMs { get; set; } = 1000;
    public int ChannelCapacity { get; set; } = 50_000;
}

/// <summary>
/// Drains the channel in batches (MaxBatchSize events or FlushIntervalMs, whichever first)
/// and applies each batch to Postgres in ONE transaction:
///   1. insert creates into engagements (ON CONFLICT DO NOTHING) → only new rows are returned
///   2. delete rows matching delete events                       → only rows we had are returned
///   3. sum the returned rows into per-post deltas and upsert post_counts
///   4. advance ingest_cursor to the batch's max time_us
/// Replays are therefore harmless: duplicates never reach step 3.
/// </summary>
public sealed class BatchWriter(
    ChannelReader<EngagementEvent> reader,
    NpgsqlDataSource db,
    ProfileCache profiles,
    IngestStats stats,
    IOptions<WriterOptions> options,
    ILogger<BatchWriter> logger) : BackgroundService
{
    private readonly WriterOptions _opt = options.Value;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var batch = new List<EngagementEvent>(_opt.MaxBatchSize);

        // Reads ignore stoppingToken on purpose: the reader completes the channel on shutdown,
        // and we drain whatever is left so nothing received is thrown away.
        while (await reader.WaitToReadAsync(CancellationToken.None))
        {
            await FillBatchAsync(batch);
            if (batch.Count == 0) continue;
            await WriteWithRetryAsync(batch, stoppingToken);
            batch.Clear();
        }
        logger.LogInformation("Writer drained channel and stopped");
    }

    private async Task FillBatchAsync(List<EngagementEvent> batch)
    {
        var deadline = Stopwatch.StartNew();
        var interval = TimeSpan.FromMilliseconds(_opt.FlushIntervalMs);

        while (batch.Count < _opt.MaxBatchSize)
        {
            while (batch.Count < _opt.MaxBatchSize && reader.TryRead(out var e))
                batch.Add(e);

            var remaining = interval - deadline.Elapsed;
            if (batch.Count >= _opt.MaxBatchSize || remaining <= TimeSpan.Zero)
                return;

            using var timeout = new CancellationTokenSource(remaining);
            try
            {
                if (!await reader.WaitToReadAsync(timeout.Token))
                    return; // channel completed
            }
            catch (OperationCanceledException)
            {
                return; // flush interval elapsed
            }
        }
    }

    private async Task WriteWithRetryAsync(List<EngagementEvent> batch, CancellationToken stoppingToken)
    {
        var delay = TimeSpan.FromSeconds(1);
        while (true)
        {
            try
            {
                // Not cancelled by shutdown: a batch is either fully committed or rolled back.
                await WriteBatchAsync(batch, CancellationToken.None);
                return;
            }
            catch (Exception ex) when (ex is NpgsqlException or TimeoutException or HttpRequestException)
            {
                // Keep retrying the same batch; meanwhile the bounded channel fills and
                // the reader blocks (backpressure). Give up only on shutdown — the cursor
                // was not advanced, so the batch will be replayed on the next start.
                logger.LogError(ex, "Batch write failed, retrying in {Delay}", delay);
                if (stoppingToken.IsCancellationRequested) return;
                await Task.Delay(delay, CancellationToken.None);
                delay = TimeSpan.FromTicks(Math.Min(delay.Ticks * 2, TimeSpan.FromSeconds(30).Ticks));
            }
        }
    }

    private async Task WriteBatchAsync(List<EngagementEvent> batch, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();

        // Split and de-duplicate within the batch (Postgres can't ON CONFLICT twice on one key in one statement anyway).
        var allCreates = batch.Where(e => e.Op == EngagementOp.Created)
            .DistinctBy(e => (e.ActorDid, e.Type, e.Rkey)).ToList();

        // Influencer filter: keep only creates on posts by 100k+ authors. Resolved for the whole
        // batch at once so events stay in order. Deletes are NOT filtered — they carry no subject,
        // and the DELETE below only matches rows we stored (i.e. influencer engagement) anyway.
        var influencers = await profiles.FilterInfluencersAsync(allCreates.Select(e => e.AuthorDid!), ct);
        var creates = allCreates.Where(e => influencers.Contains(e.AuthorDid!)).ToList();
        Interlocked.Add(ref stats.CreatesKept, creates.Count);
        Interlocked.Add(ref stats.CreatesDropped, allCreates.Count - creates.Count);
        var deletes = batch.Where(e => e.Op == EngagementOp.Deleted)
            .DistinctBy(e => (e.ActorDid, e.Type, e.Rkey)).ToList();
        var maxTimeUs = batch.Max(e => e.TimeUs);

        // uri -> (author, likeDelta, repostDelta)
        var deltas = new Dictionary<string, (string Author, int Likes, int Reposts)>();
        void Apply(string uri, string author, short type, int sign)
        {
            deltas.TryGetValue(uri, out var d);
            deltas[uri] = (author,
                d.Likes + (type == (short)EngagementType.Like ? sign : 0),
                d.Reposts + (type == (short)EngagementType.Repost ? sign : 0));
        }

        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        // 1. Inserts — RETURNING gives only rows that were actually new.
        int inserted = 0;
        if (creates.Count > 0)
        {
            await using var cmd = new NpgsqlCommand("""
                INSERT INTO engagements (actor_did, collection, rkey, subject_uri, author_did, event_time)
                SELECT * FROM unnest(@actors, @types, @rkeys, @subjects, @authors, @times)
                ON CONFLICT DO NOTHING
                RETURNING subject_uri, author_did, collection
                """, conn, tx);
            cmd.Parameters.AddWithValue("actors", creates.Select(e => e.ActorDid).ToArray());
            cmd.Parameters.AddWithValue("types", creates.Select(e => (short)e.Type).ToArray());
            cmd.Parameters.AddWithValue("rkeys", creates.Select(e => e.Rkey).ToArray());
            cmd.Parameters.AddWithValue("subjects", creates.Select(e => e.SubjectUri!).ToArray());
            cmd.Parameters.AddWithValue("authors", creates.Select(e => e.AuthorDid!).ToArray());
            cmd.Parameters.AddWithValue("times", creates.Select(e => FromUnixMicros(e.TimeUs)).ToArray());

            await using var r = await cmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                Apply(r.GetString(0), r.GetString(1), r.GetInt16(2), +1);
                inserted++;
            }
        }

        // 2. Deletes — RETURNING recovers the subject the delete event doesn't carry.
        int deletedMatched = 0;
        if (deletes.Count > 0)
        {
            await using var cmd = new NpgsqlCommand("""
                DELETE FROM engagements e
                USING unnest(@actors, @types, @rkeys) AS d(actor_did, collection, rkey)
                WHERE e.actor_did = d.actor_did AND e.collection = d.collection AND e.rkey = d.rkey
                RETURNING e.subject_uri, e.author_did, e.collection
                """, conn, tx);
            cmd.Parameters.AddWithValue("actors", deletes.Select(e => e.ActorDid).ToArray());
            cmd.Parameters.AddWithValue("types", deletes.Select(e => (short)e.Type).ToArray());
            cmd.Parameters.AddWithValue("rkeys", deletes.Select(e => e.Rkey).ToArray());

            await using var r = await cmd.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                Apply(r.GetString(0), r.GetString(1), r.GetInt16(2), -1);
                deletedMatched++;
            }
        }

        // 3. Apply net deltas per post (skip posts whose changes cancelled out).
        var changed = deltas.Where(kv => kv.Value.Likes != 0 || kv.Value.Reposts != 0).ToList();
        if (changed.Count > 0)
        {
            await using var cmd = new NpgsqlCommand("""
                INSERT INTO post_counts (subject_uri, author_did, like_count, repost_count, updated_at)
                SELECT uri, author, likes, reposts, now()
                FROM unnest(@uris, @authors, @likes, @reposts) AS d(uri, author, likes, reposts)
                ON CONFLICT (subject_uri) DO UPDATE SET
                    like_count   = post_counts.like_count   + EXCLUDED.like_count,
                    repost_count = post_counts.repost_count + EXCLUDED.repost_count,
                    updated_at   = now()
                """, conn, tx);
            cmd.Parameters.AddWithValue("uris", changed.Select(kv => kv.Key).ToArray());
            cmd.Parameters.AddWithValue("authors", changed.Select(kv => kv.Value.Author).ToArray());
            cmd.Parameters.AddWithValue("likes", changed.Select(kv => kv.Value.Likes).ToArray());
            cmd.Parameters.AddWithValue("reposts", changed.Select(kv => kv.Value.Reposts).ToArray());
            await cmd.ExecuteNonQueryAsync(ct);

            // Wake up the Query API's GraphQL subscriptions. Postgres delivers NOTIFY only on COMMIT
            // (and drops it on rollback), so listeners never see uncommitted counts.
            await using var notify = new NpgsqlCommand("NOTIFY post_counts_changed", conn, tx);
            await notify.ExecuteNonQueryAsync(ct);
        }

        // 4. Advance the cursor in the same transaction.
        await using (var cmd = new NpgsqlCommand("""
            INSERT INTO ingest_cursor (id, time_us) VALUES (1, @t)
            ON CONFLICT (id) DO UPDATE SET time_us = GREATEST(ingest_cursor.time_us, EXCLUDED.time_us)
            """, conn, tx))
        {
            cmd.Parameters.AddWithValue("t", maxTimeUs);
            await cmd.ExecuteNonQueryAsync(ct);
        }

        await tx.CommitAsync(ct);

        Interlocked.Increment(ref stats.Batches);
        Interlocked.Add(ref stats.Inserted, inserted);
        Interlocked.Add(ref stats.Duplicates, creates.Count - inserted);
        Interlocked.Add(ref stats.DeletesMatched, deletedMatched);
        Interlocked.Add(ref stats.DeletesUnmatched, deletes.Count - deletedMatched);
        Interlocked.Add(ref stats.PostsUpdated, changed.Count);
        Interlocked.Exchange(ref stats.LastCommittedTimeUs, maxTimeUs);
        Interlocked.Exchange(ref stats.LastBatchMs, sw.ElapsedMilliseconds);
    }

    private static DateTime FromUnixMicros(long us) =>
        DateTime.UnixEpoch.AddTicks(us * 10); // UTC, as Npgsql requires for timestamptz
}
