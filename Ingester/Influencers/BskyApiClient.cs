using System.Net;
using System.Net.Http.Json;
using System.Text.Json.Serialization;
using Ingester.Ingestion;
using Microsoft.Extensions.Logging;

namespace Ingester.Influencers;

public sealed record ProfileView(
    [property: JsonPropertyName("did")] string Did,
    [property: JsonPropertyName("handle")] string? Handle,
    [property: JsonPropertyName("followersCount")] int FollowersCount);

internal sealed record GetProfilesResponse(
    [property: JsonPropertyName("profiles")] List<ProfileView> Profiles);

/// <summary>Thin client for the public Bluesky AppView (no auth needed).</summary>
public sealed class BskyApiClient(HttpClient http, IngestStats stats, ILogger<BskyApiClient> logger)
{
    public const int MaxActorsPerCall = 25; // app.bsky.actor.getProfiles limit

    /// <summary>
    /// Fetches up to 25 profiles. Accounts that are deleted/suspended/unknown are simply absent
    /// from the result. Retries 429s and transient failures until it succeeds or ct is cancelled.
    /// </summary>
    public async Task<List<ProfileView>> GetProfilesAsync(IReadOnlyList<string> dids, CancellationToken ct)
    {
        if (dids.Count is 0 or > MaxActorsPerCall)
            throw new ArgumentOutOfRangeException(nameof(dids), $"1..{MaxActorsPerCall} DIDs per call");

        var url = "/xrpc/app.bsky.actor.getProfiles?" +
                  string.Join('&', dids.Select(d => "actors=" + Uri.EscapeDataString(d)));
        var delay = TimeSpan.FromSeconds(1);

        while (true)
        {
            Interlocked.Increment(ref stats.ApiCalls);
            try
            {
                using var resp = await http.GetAsync(url, ct);
                if (resp.StatusCode == HttpStatusCode.TooManyRequests)
                {
                    Interlocked.Increment(ref stats.Api429s);
                    var wait = RetryAfter(resp) ?? delay;
                    logger.LogWarning("getProfiles rate limited, waiting {Wait}", wait);
                    await Task.Delay(wait, ct);
                }
                else if ((int)resp.StatusCode >= 500)
                {
                    logger.LogWarning("getProfiles returned {Status}, retrying in {Delay}", (int)resp.StatusCode, delay);
                    await Task.Delay(delay, ct);
                }
                else
                {
                    resp.EnsureSuccessStatusCode();
                    var body = await resp.Content.ReadFromJsonAsync<GetProfilesResponse>(ct);
                    return body?.Profiles ?? [];
                }
            }
            catch (HttpRequestException ex)
            {
                logger.LogWarning("getProfiles failed: {Message}, retrying in {Delay}", ex.Message, delay);
                await Task.Delay(delay, ct);
            }
            delay = TimeSpan.FromTicks(Math.Min(delay.Ticks * 2, TimeSpan.FromSeconds(30).Ticks));
        }
    }

    private static TimeSpan? RetryAfter(HttpResponseMessage resp)
    {
        if (resp.Headers.RetryAfter?.Delta is { } delta) return delta;
        // Bluesky sends RateLimit-Reset as a unix timestamp (seconds).
        if (resp.Headers.TryGetValues("RateLimit-Reset", out var values) &&
            long.TryParse(values.FirstOrDefault(), out var reset))
        {
            var wait = DateTimeOffset.FromUnixTimeSeconds(reset) - DateTimeOffset.UtcNow;
            return wait > TimeSpan.Zero ? wait + TimeSpan.FromSeconds(1) : TimeSpan.FromSeconds(1);
        }
        return null;
    }
}
