using System.Text.Json.Serialization;

namespace Ingester.Jetstream;

/// <summary>Top-level Jetstream message. kind = "commit" | "identity" | "account".</summary>
public sealed record JetstreamEvent(
    [property: JsonPropertyName("did")] string Did,
    [property: JsonPropertyName("time_us")] long TimeUs,
    [property: JsonPropertyName("kind")] string Kind,
    [property: JsonPropertyName("commit")] JetstreamCommit? Commit);

/// <summary>operation = "create" | "update" | "delete". Record is absent on delete.</summary>
public sealed record JetstreamCommit(
    [property: JsonPropertyName("rev")] string? Rev,
    [property: JsonPropertyName("operation")] string Operation,
    [property: JsonPropertyName("collection")] string Collection,
    [property: JsonPropertyName("rkey")] string Rkey,
    [property: JsonPropertyName("record")] EngagementRecord? Record,
    [property: JsonPropertyName("cid")] string? Cid);

/// <summary>Shape shared by app.bsky.feed.like and app.bsky.feed.repost records.</summary>
public sealed record EngagementRecord(
    [property: JsonPropertyName("subject")] StrongRef? Subject,
    [property: JsonPropertyName("createdAt")] string? CreatedAt);

public sealed record StrongRef(
    [property: JsonPropertyName("uri")] string Uri,
    [property: JsonPropertyName("cid")] string? Cid);

public static class Collections
{
    public const string Like = "app.bsky.feed.like";
    public const string Repost = "app.bsky.feed.repost";
    public const string Post = "app.bsky.feed.post";
}
