namespace Ingester.Jetstream;

/// <summary>Parses AT-URIs of the form at://{did}/{collection}/{rkey}.</summary>
public static class AtUri
{
    private const string Prefix = "at://";

    public static bool TryParse(string? uri, out string did, out string collection, out string rkey)
    {
        did = collection = rkey = "";
        if (uri is null || !uri.StartsWith(Prefix, StringComparison.Ordinal))
            return false;

        var parts = uri.AsSpan(Prefix.Length).ToString().Split('/');
        if (parts.Length != 3 || parts.Any(string.IsNullOrEmpty))
            return false;

        (did, collection, rkey) = (parts[0], parts[1], parts[2]);
        return true;
    }
}
