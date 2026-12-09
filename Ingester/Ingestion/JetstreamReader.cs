using System.Net.WebSockets;
using System.Text.Json;
using System.Threading.Channels;
using Ingester.Jetstream;
using Ingester.Storage;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Ingester.Ingestion;

public sealed class JetstreamOptions
{
    public string Url { get; set; } = "";
    public int ResumeOverlapSeconds { get; set; } = 5;
}

/// <summary>
/// Reads Jetstream, keeps only like/repost create/delete events and pushes them into the channel.
/// Resume position:
///   - on process start: the cursor committed in Postgres (everything up to it is already applied)
///   - on socket drop:   the last time_us we received (events in the channel are still in memory)
/// Both minus a small overlap; replayed duplicates are dropped by the engagements primary key.
/// </summary>
public sealed class JetstreamReader(
    ChannelWriter<EngagementEvent> writer,
    NpgsqlDataSource db,
    IngestStats stats,
    IOptions<JetstreamOptions> options,
    ILogger<JetstreamReader> logger) : BackgroundService
{
    private readonly JetstreamOptions _opt = options.Value;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            long? resumeFrom = await Database.LoadCursorAsync(db, stoppingToken);
            logger.LogInformation(resumeFrom is { } c
                ? $"Resuming from committed cursor {c} ({IngestStats.LagSeconds(c):F0}s ago)"
                : "No cursor stored, starting from live");

            var backoff = TimeSpan.FromSeconds(1);
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    await ReadUntilDisconnectedAsync(resumeFrom, () => backoff = TimeSpan.FromSeconds(1), stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex) when (ex is WebSocketException or JsonException or IOException)
                {
                    logger.LogWarning("Jetstream connection lost: {Message}", ex.Message);
                }

                var last = Interlocked.Read(ref stats.LastReceivedTimeUs);
                if (last != 0) resumeFrom = last;

                logger.LogInformation("Reconnecting in {Backoff}", backoff);
                await Task.Delay(backoff, stoppingToken);
                backoff = TimeSpan.FromTicks(Math.Min(backoff.Ticks * 2, TimeSpan.FromSeconds(60).Ticks));
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { }
        finally
        {
            // Lets the BatchWriter drain what's left and exit.
            writer.TryComplete();
        }
    }

    private async Task ReadUntilDisconnectedAsync(long? resumeFrom, Action onConnected, CancellationToken ct)
    {
        var url = _opt.Url;
        if (resumeFrom is { } cursor)
            url += $"&cursor={cursor - _opt.ResumeOverlapSeconds * 1_000_000L}";

        using var ws = new ClientWebSocket();
        await ws.ConnectAsync(new Uri(url), ct);
        logger.LogInformation("Connected to Jetstream{Resume}", resumeFrom is null ? "" : $" (cursor {resumeFrom})");
        onConnected();

        var buffer = new byte[64 * 1024];
        using var message = new MemoryStream();

        while (ws.State == WebSocketState.Open)
        {
            // A message may span several frames.
            message.SetLength(0);
            ValueWebSocketReceiveResult result;
            do
            {
                result = await ws.ReceiveAsync(buffer.AsMemory(), ct);
                if (result.MessageType == WebSocketMessageType.Close)
                {
                    logger.LogWarning("Jetstream closed the connection: {Status}", ws.CloseStatus);
                    return;
                }
                message.Write(buffer, 0, result.Count);
            } while (!result.EndOfMessage);

            var evt = JsonSerializer.Deserialize<JetstreamEvent>(message.GetBuffer().AsSpan(0, (int)message.Length));
            if (evt is null) continue;

            Interlocked.Increment(ref stats.Received);

            if (EngagementEvent.TryMap(evt, out var engagement))
            {
                // Blocks when the channel is full (writer behind) — backpressure, not unbounded memory.
                await writer.WriteAsync(engagement, ct);
                Interlocked.Increment(ref stats.Kept);
            }

            Interlocked.Exchange(ref stats.LastReceivedTimeUs, evt.TimeUs);
        }
    }
}
