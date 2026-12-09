using System.Buffers.Text;
using System.Text;
using HotChocolate;
using Npgsql;

namespace Api;

[GraphQLName("Author")]
public sealed record AuthorDto(string Did, string? Handle, int FollowersCount, bool Tracked);

[GraphQLName("Post")]
public sealed record PostDto(string Uri, string Url, int LikeCount, int RepostCount, DateTime UpdatedAt);

[GraphQLName("PostPage")]
public sealed record PostPage(IReadOnlyList<PostDto> Posts, string? NextCursor);

public enum PostSort { Likes, Reposts, Recent }

/// <summary>Read-only queries shared by the REST endpoints and the GraphQL schema.</summary>
public sealed class EngagementQueries(NpgsqlDataSource db, HandleResolver resolver)
{
    public const int DefaultLimit = 50;
    public const int MaxLimit = 100;

    /// <summary>Looks up an author by DID, handle or @handle. Null if we have no profile for them.</summary>
    public async Task<AuthorDto?> FindAuthorAsync(string actor, CancellationToken ct)
    {
        actor = actor.Trim().TrimStart('@').ToLowerInvariant();

        if (actor.StartsWith("did:", StringComparison.Ordinal))
            return await QueryAuthorAsync("did = @v", actor, ct);

        // Handle: try our cache first, then ask Bluesky (handles can change).
        return await QueryAuthorAsync("handle = @v", actor, ct)
               ?? (await resolver.ResolveAsync(actor, ct) is { } did
                   ? await QueryAuthorAsync("did = @v", did, ct)
                   : null);
    }

    /// <summary>
    /// Like FindAuthorAsync, but only returns authors whose counts we serve: current influencers,
    /// or former ones we still hold counts for.
    /// </summary>
    public async Task<AuthorDto?> FindTrackedAuthorAsync(string actor, CancellationToken ct)
    {
        var author = await FindAuthorAsync(actor, ct);
        if (author is null || author.Tracked) return author;

        await using var cmd = db.CreateCommand("SELECT EXISTS (SELECT 1 FROM post_counts WHERE author_did = @d)");
        cmd.Parameters.AddWithValue("d", author.Did);
        return (bool)(await cmd.ExecuteScalarAsync(ct))! ? author : null;
    }

    private async Task<AuthorDto?> QueryAuthorAsync(string where, string value, CancellationToken ct)
    {
        // Handles aren't guaranteed unique in a cache (a handle can move between accounts) → newest wins.
        await using var cmd = db.CreateCommand($"""
            SELECT did, handle, followers_count, is_influencer
            FROM profile_cache WHERE {where}
            ORDER BY refreshed_at DESC LIMIT 1
            """);
        cmd.Parameters.AddWithValue("v", value);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        if (!await r.ReadAsync(ct)) return null;
        return new AuthorDto(r.GetString(0), r.IsDBNull(1) ? null : r.GetString(1), r.GetInt32(2), r.GetBoolean(3));
    }

    public async Task<PostPage> GetPostsPageAsync(
        string authorDid, PostSort sort, int pageSize, PageCursor? after, CancellationToken ct)
    {
        // Keyset ("seek") pagination: continue strictly after the last row of the previous page.
        // Column names come from a fixed whitelist, never from user input.
        var (orderBy, seek) = sort switch
        {
            PostSort.Likes => ("like_count DESC, subject_uri DESC", "(like_count, subject_uri) < (@c, @u)"),
            PostSort.Reposts => ("repost_count DESC, subject_uri DESC", "(repost_count, subject_uri) < (@c, @u)"),
            _ => ("subject_uri DESC", "subject_uri < @u"), // recent: rkey is a timestamp-based TID
        };

        await using var cmd = db.CreateCommand($"""
            SELECT subject_uri, like_count, repost_count, updated_at
            FROM post_counts
            WHERE author_did = @author {(after is null ? "" : "AND " + seek)}
            ORDER BY {orderBy}
            LIMIT @limit
            """);
        cmd.Parameters.AddWithValue("author", authorDid);
        cmd.Parameters.AddWithValue("limit", pageSize + 1); // one extra row tells us if there's a next page
        if (after is not null)
        {
            cmd.Parameters.AddWithValue("c", after.Count ?? 0);
            cmd.Parameters.AddWithValue("u", after.Uri);
        }

        var posts = new List<PostDto>(pageSize + 1);
        await using (var r = await cmd.ExecuteReaderAsync(ct))
        {
            while (await r.ReadAsync(ct))
                posts.Add(ReadPost(r));
        }

        if (posts.Count <= pageSize) return new PostPage(posts, null);

        posts.RemoveAt(posts.Count - 1);
        var last = posts[^1];
        int? count = sort switch { PostSort.Likes => last.LikeCount, PostSort.Reposts => last.RepostCount, _ => null };
        return new PostPage(posts, new PageCursor(sort, count, last.Uri).Encode());
    }

    /// <summary>Reads (subject_uri, like_count, repost_count, updated_at[, ...]) into a PostDto.</summary>
    public static PostDto ReadPost(NpgsqlDataReader r)
    {
        var uri = r.GetString(0);
        return new PostDto(uri, ToWebUrl(uri), r.GetInt32(1), r.GetInt32(2),
            DateTime.SpecifyKind(r.GetDateTime(3), DateTimeKind.Utc));
    }

    /// <summary>at://did/app.bsky.feed.post/rkey → https://bsky.app/profile/did/post/rkey</summary>
    public static string ToWebUrl(string atUri)
    {
        var parts = atUri["at://".Length..].Split('/');
        return parts.Length == 3 ? $"https://bsky.app/profile/{parts[0]}/post/{parts[2]}" : atUri;
    }
}

/// <summary>Opaque page cursor: base64url("sort|count|uri"). Bound to the sort it was issued for.</summary>
public sealed record PageCursor(PostSort Sort, int? Count, string Uri)
{
    public string Encode() => Base64Url.EncodeToString(Encoding.UTF8.GetBytes($"{Sort}|{Count}|{Uri}"));

    public static bool TryDecode(string value, PostSort expectedSort, out PageCursor? cursor)
    {
        cursor = null;
        try
        {
            var parts = Encoding.UTF8.GetString(Base64Url.DecodeFromChars(value)).Split('|', 3);
            if (parts.Length != 3 || parts[0] != expectedSort.ToString() || !parts[2].StartsWith("at://")) return false;

            int? count = null;
            if (expectedSort != PostSort.Recent)
            {
                if (!int.TryParse(parts[1], out var c)) return false;
                count = c;
            }
            cursor = new PageCursor(expectedSort, count, parts[2]);
            return true;
        }
        catch (FormatException)
        {
            return false;
        }
    }
}
