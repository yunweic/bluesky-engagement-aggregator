namespace Api;

public sealed record AuthorPostsResponse(AuthorDto Author, IReadOnlyList<PostDto> Posts, string? NextCursor);
public sealed record ErrorResponse(string Error);

public static class AuthorEndpoints
{
    public static void MapAuthorEndpoints(this IEndpointRouteBuilder app)
    {
        // GET /authors/{actor}/posts?sort=likes|reposts|recent&limit=50&cursor=...
        app.MapGet("/authors/{actor}/posts", GetAuthorPosts);
    }

    private static async Task<IResult> GetAuthorPosts(
        string actor, string? sort, int? limit, string? cursor,
        EngagementQueries queries, CancellationToken ct)
    {
        if (!Enum.TryParse<PostSort>(sort ?? "likes", ignoreCase: true, out var sortKey) || !Enum.IsDefined(sortKey))
            return Results.BadRequest(new ErrorResponse("sort must be one of: likes, reposts, recent"));

        var pageSize = limit ?? EngagementQueries.DefaultLimit;
        if (pageSize is < 1 or > EngagementQueries.MaxLimit)
            return Results.BadRequest(new ErrorResponse($"limit must be between 1 and {EngagementQueries.MaxLimit}"));

        PageCursor? after = null;
        if (cursor is not null && !PageCursor.TryDecode(cursor, sortKey, out after))
            return Results.BadRequest(new ErrorResponse("invalid cursor"));

        var author = await queries.FindTrackedAuthorAsync(actor, ct);
        if (author is null)
            return Results.NotFound(new ErrorResponse($"'{actor}' is not a tracked influencer (100k+ followers)"));

        var page = await queries.GetPostsPageAsync(author.Did, sortKey, pageSize, after, ct);
        return Results.Ok(new AuthorPostsResponse(author, page.Posts, page.NextCursor));
    }
}
