using Ingester.Jetstream;

namespace Ingester.Ingestion;

/// <summary>Stored as smallint in Postgres.</summary>
public enum EngagementType : short
{
    Like = 1,
    Repost = 2,
}

public enum EngagementOp
{
    Created,
    Deleted,
}

/// <summary>
/// The only four events we care about: like/repost created/deleted.
/// SubjectUri/AuthorDid are set for creates only — Jetstream deletes carry no record.
/// </summary>
public readonly record struct EngagementEvent(
    EngagementOp Op,
    EngagementType Type,
    string ActorDid,
    string Rkey,
    string? SubjectUri,
    string? AuthorDid,
    long TimeUs)
{
    /// <summary>
    /// Maps a Jetstream message to an EngagementEvent. Returns false for everything we ignore:
    /// identity/account events, updates, other collections, and likes/reposts on non-posts.
    /// </summary>
    public static bool TryMap(JetstreamEvent evt, out EngagementEvent result)
    {
        result = default;
        if (evt.Kind != "commit" || evt.Commit is not { } c)
            return false;

        EngagementType type;
        switch (c.Collection)
        {
            case Collections.Like: type = EngagementType.Like; break;
            case Collections.Repost: type = EngagementType.Repost; break;
            default: return false;
        }

        switch (c.Operation)
        {
            case "create":
                if (!AtUri.TryParse(c.Record?.Subject?.Uri, out var authorDid, out var subjectCollection, out _)
                    || subjectCollection != Collections.Post)
                    return false;
                result = new(EngagementOp.Created, type, evt.Did, c.Rkey, c.Record!.Subject!.Uri, authorDid, evt.TimeUs);
                return true;

            case "delete":
                result = new(EngagementOp.Deleted, type, evt.Did, c.Rkey, null, null, evt.TimeUs);
                return true;

            default:
                return false; // "update" — not used for likes/reposts
        }
    }
}
