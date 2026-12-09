using System.Net;
using System.Text.Json.Serialization;

namespace Api;

/// <summary>Resolves a handle to a DID via com.atproto.identity.resolveHandle.</summary>
public sealed class HandleResolver(HttpClient http, ILogger<HandleResolver> logger)
{
    private sealed record ResolveHandleResponse([property: JsonPropertyName("did")] string Did);

    /// <returns>The DID, or null if the handle doesn't exist / the lookup failed.</returns>
    public async Task<string?> ResolveAsync(string handle, CancellationToken ct)
    {
        try
        {
            using var resp = await http.GetAsync(
                $"/xrpc/com.atproto.identity.resolveHandle?handle={Uri.EscapeDataString(handle)}", ct);
            if (resp.StatusCode is HttpStatusCode.BadRequest or HttpStatusCode.NotFound)
                return null; // unknown handle
            resp.EnsureSuccessStatusCode();
            return (await resp.Content.ReadFromJsonAsync<ResolveHandleResponse>(ct))?.Did;
        }
        catch (HttpRequestException ex)
        {
            logger.LogWarning("resolveHandle({Handle}) failed: {Message}", handle, ex.Message);
            return null;
        }
    }
}
