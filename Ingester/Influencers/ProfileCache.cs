using System.Collections.Concurrent;
using Ingester.Ingestion;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace Ingester.Influencers;

public sealed class InfluencerOptions
{
    public string AppViewUrl { get; set; } = "https://public.api.bsky.app";
    public int EnterThreshold { get; set; } = 100_000; // become an influencer at >= this
    public int ExitThreshold { get; set; } = 95_000;   // stop being one only below this
    public int TtlHours { get; set; } = 24;            // re-check follower count after this
    public int MaxParallelRequests { get; set; } = 4;
}

public sealed record ProfileEntry(string? Handle, int FollowersCount, bool IsInfluencer, DateTime RefreshedAt);

/// <summary>
/// "Is this DID a 100k+ account?" — answered from memory, backed by the profile_cache table,
/// filled from app.bsky.actor.getProfiles. Caches the "no" answers too (most authors).
/// </summary>
public sealed class ProfileCache(
    BskyApiClient api,
    NpgsqlDataSource db,
    IngestStats stats,
    IOptions<InfluencerOptions> options,
    ILogger<ProfileCache> logger)
{
    private readonly InfluencerOptions _opt = options.Value;
    private readonly ConcurrentDictionary<string, ProfileEntry> _entries = new();

    public int Count => _entries.Count;

    /// <summary>Warm the in-memory cache from Postgres so a restart doesn't re-query the API.</summary>
    public async Task LoadAsync(CancellationToken ct)
    {
        await using var cmd = db.CreateCommand(
            "SELECT did, handle, followers_count, is_influencer, refreshed_at FROM profile_cache");
        await using var r = await cmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            _entries[r.GetString(0)] = new ProfileEntry(
                r.IsDBNull(1) ? null : r.GetString(1), r.GetInt32(2), r.GetBoolean(3),
                DateTime.SpecifyKind(r.GetDateTime(4), DateTimeKind.Utc));
        }
        logger.LogInformation("Loaded {Count} cached profiles ({Influencers} influencers)",
            _entries.Count, _entries.Values.Count(e => e.IsInfluencer));
    }

    /// <summary>Returns the subset of the given author DIDs that are influencers.</summary>
    public async Task<HashSet<string>> FilterInfluencersAsync(IEnumerable<string> authorDids, CancellationToken ct)
    {
        var now = DateTime.UtcNow;
        var ttl = TimeSpan.FromHours(_opt.TtlHours);
        var result = new HashSet<string>();
        var toFetch = new List<string>();

        foreach (var did in authorDids.Distinct())
        {
            if (_entries.TryGetValue(did, out var e) && now - e.RefreshedAt < ttl)
            {
                Interlocked.Increment(ref stats.CacheHits);
                if (e.IsInfluencer) result.Add(did);
            }
            else
            {
                Interlocked.Increment(ref stats.CacheMisses);
                toFetch.Add(did);
            }
        }

        if (toFetch.Count > 0)
        {
            var fetched = await FetchAndStoreAsync(toFetch, ct);
            foreach (var (did, entry) in fetched)
                if (entry.IsInfluencer) result.Add(did);
        }
        return result;
    }

    private async Task<List<(string Did, ProfileEntry Entry)>> FetchAndStoreAsync(List<string> dids, CancellationToken ct)
    {
        var profiles = new ConcurrentDictionary<string, ProfileView>();
        await Parallel.ForEachAsync(
            dids.Chunk(BskyApiClient.MaxActorsPerCall),
            new ParallelOptions { MaxDegreeOfParallelism = _opt.MaxParallelRequests, CancellationToken = ct },
            async (chunk, token) =>
            {
                foreach (var p in await api.GetProfilesAsync(chunk, token))
                    profiles[p.Did] = p;
            });

        var now = DateTime.UtcNow;
        var updated = new List<(string Did, ProfileEntry Entry)>(dids.Count);
        foreach (var did in dids)
        {
            // Absent from the response = deleted/suspended/unknown → cache as a non-influencer.
            profiles.TryGetValue(did, out var p);
            var followers = p?.FollowersCount ?? 0;
            var wasInfluencer = _entries.TryGetValue(did, out var old) && old.IsInfluencer;
            // Hysteresis: enter at >= 100k, leave only below 95k.
            var isInfluencer = wasInfluencer ? followers >= _opt.ExitThreshold : followers >= _opt.EnterThreshold;

            var entry = new ProfileEntry(p?.Handle ?? old?.Handle, followers, isInfluencer, now);
            _entries[did] = entry;
            updated.Add((did, entry));
        }

        await using var cmd = db.CreateCommand("""
            INSERT INTO profile_cache (did, handle, followers_count, is_influencer, refreshed_at)
            SELECT * FROM unnest(@dids, @handles, @followers, @influencers, @refreshed)
            ON CONFLICT (did) DO UPDATE SET
                handle          = EXCLUDED.handle,
                followers_count = EXCLUDED.followers_count,
                is_influencer   = EXCLUDED.is_influencer,
                refreshed_at    = EXCLUDED.refreshed_at
            """);
        cmd.Parameters.AddWithValue("dids", updated.Select(u => u.Did).ToArray());
        cmd.Parameters.AddWithValue("handles", updated.Select(u => u.Entry.Handle).ToArray()); // nulls → NULL
        cmd.Parameters.AddWithValue("followers", updated.Select(u => u.Entry.FollowersCount).ToArray());
        cmd.Parameters.AddWithValue("influencers", updated.Select(u => u.Entry.IsInfluencer).ToArray());
        cmd.Parameters.AddWithValue("refreshed", updated.Select(u => u.Entry.RefreshedAt).ToArray());
        await cmd.ExecuteNonQueryAsync(ct);

        Interlocked.Add(ref stats.ProfilesFetched, dids.Count);
        return updated;
    }
}
