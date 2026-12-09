using System.Threading.Channels;
using Microsoft.Extensions.Hosting;

namespace Ingester.Ingestion;

/// <summary>Prints one line of throughput stats every 5 seconds.</summary>
public sealed class StatsReporter(IngestStats stats, ChannelReader<EngagementEvent> channel) : BackgroundService
{
    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(5);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(Interval);
        var prev = Snapshot();
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                var now = Snapshot();
                double Rate(int i) => (now[i] - prev[i]) / Interval.TotalSeconds;

                var hits = now[9] - prev[9];
                var lookups = hits + (now[10] - prev[10]);
                var hitRate = lookups == 0 ? 0 : 100.0 * hits / lookups;
                var kept = now[7] - prev[7];
                var keptPct = kept + (now[8] - prev[8]) is var all and > 0 ? 100.0 * kept / all : 0;

                Console.WriteLine(
                    $"[stats] recv {Rate(0),6:F1}/s | creates kept {Rate(7),5:F1}/s ({keptPct,4:F1}%) dropped {Rate(8),6:F1}/s | " +
                    $"+new {Rate(2),5:F1}/s dup {Rate(3),5:F1}/s -unlike {Rate(4),4:F1}/s | " +
                    $"cache {hitRate,5:F1}% hit, api {Rate(11),4:F1}/s, 429s {now[12] - prev[12]} | " +
                    $"queue {channel.Count,6} | batch {Interlocked.Read(ref stats.LastBatchMs),5}ms | " +
                    $"commit lag {IngestStats.LagSeconds(Interlocked.Read(ref stats.LastCommittedTimeUs)),6:F1}s");
                prev = now;
            }
        }
        catch (OperationCanceledException) { }
    }

    private long[] Snapshot() =>
    [
        Interlocked.Read(ref stats.Received),
        Interlocked.Read(ref stats.Kept),
        Interlocked.Read(ref stats.Inserted),
        Interlocked.Read(ref stats.Duplicates),
        Interlocked.Read(ref stats.DeletesMatched),
        Interlocked.Read(ref stats.DeletesUnmatched),
        Interlocked.Read(ref stats.PostsUpdated),
        Interlocked.Read(ref stats.CreatesKept),     // 7
        Interlocked.Read(ref stats.CreatesDropped),  // 8
        Interlocked.Read(ref stats.CacheHits),       // 9
        Interlocked.Read(ref stats.CacheMisses),     // 10
        Interlocked.Read(ref stats.ApiCalls),        // 11
        Interlocked.Read(ref stats.Api429s),         // 12
    ];
}
