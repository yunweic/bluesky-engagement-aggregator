using HotChocolate.Subscriptions;
using Npgsql;

namespace Api.GraphQL;

/// <summary>
/// Bridges Postgres → GraphQL subscriptions.
///
/// The Ingester runs `NOTIFY post_counts_changed` inside each batch transaction that changed post_counts;
/// Postgres delivers it only after COMMIT. On each notification we read every row changed since our
/// watermark (max updated_at seen) and publish it to that author's topic.
///
/// The notification carries no data on purpose: payloads are capped at 8KB, and a watermark query
/// also catches up on anything missed while the LISTEN connection was down.
/// Relies on a single Ingester writer, so updated_at (= transaction start time) increases per commit.
/// </summary>
public sealed class PostCountsNotifier(
    NpgsqlDataSource db,
    ITopicEventSender sender,
    ILogger<PostCountsNotifier> logger) : BackgroundService
{
    public const string Channel = "post_counts_changed";

    private DateTime _watermark;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await using var conn = await db.OpenConnectionAsync(stoppingToken);
                await using (var listen = new NpgsqlCommand($"LISTEN {Channel}", conn))
                    await listen.ExecuteNonQueryAsync(stoppingToken);

                if (_watermark == default)
                    _watermark = await GetMaxUpdatedAtAsync(stoppingToken); // only stream changes from now on
                else
                    await PublishChangesAsync(stoppingToken);               // catch up after a reconnect

                logger.LogInformation("Listening for {Channel} (watermark {Watermark:O})", Channel, _watermark);

                while (!stoppingToken.IsCancellationRequested)
                {
                    // Returns once a notification arrives. If several commits landed meanwhile,
                    // the watermark query picks up all their rows in one go.
                    await conn.WaitAsync(stoppingToken);
                    await PublishChangesAsync(stoppingToken);
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex) when (ex is NpgsqlException or IOException)
            {
                logger.LogWarning("LISTEN connection lost ({Message}); reconnecting in 2s", ex.Message);
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken);
            }
        }
    }

    private async Task PublishChangesAsync(CancellationToken ct)
    {
        await using var cmd = db.CreateCommand("""
            SELECT subject_uri, like_count, repost_count, updated_at, author_did
            FROM post_counts
            WHERE updated_at > @w
            ORDER BY updated_at
            """);
        cmd.Parameters.AddWithValue("w", _watermark);

        var published = 0;
        await using var r = await cmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            var post = EngagementQueries.ReadPost(r);
            await sender.SendAsync(Subscription.Topic(r.GetString(4)), post, ct);
            if (post.UpdatedAt > _watermark) _watermark = post.UpdatedAt;
            published++;
        }
        logger.LogDebug("Published {Count} post count changes", published);
    }

    private async Task<DateTime> GetMaxUpdatedAtAsync(CancellationToken ct)
    {
        await using var cmd = db.CreateCommand("SELECT max(updated_at) FROM post_counts");
        return await cmd.ExecuteScalarAsync(ct) is DateTime value
            ? DateTime.SpecifyKind(value, DateTimeKind.Utc)
            : DateTime.UnixEpoch; // empty table
    }
}
