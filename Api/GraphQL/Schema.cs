using HotChocolate;
using HotChocolate.Execution;
using HotChocolate.Subscriptions;
using HotChocolate.Types;

namespace Api.GraphQL;

/*
  query {
    author(actor: "atrupar.com") {
      handle followersCount tracked
      posts(sort: LIKES, first: 10, after: null) { posts { url likeCount repostCount } nextCursor }
    }
  }

  subscription {
    postCountsChanged(actor: "atrupar.com") { uri likeCount repostCount updatedAt }
  }
*/

public sealed class Query
{
    /// <summary>A tracked influencer by DID, handle or @handle; null if we don't track them.</summary>
    public Task<AuthorDto?> GetAuthor(string actor, [Service] EngagementQueries queries, CancellationToken ct) =>
        queries.FindTrackedAuthorAsync(actor, ct);
}

[ExtendObjectType<AuthorDto>]
public sealed class AuthorExtensions
{
    /// <summary>The author's posts with like/repost counts, one page at a time.</summary>
    public async Task<PostPage> GetPosts(
        [Parent] AuthorDto author,
        [Service] EngagementQueries queries,
        CancellationToken ct,
        PostSort sort = PostSort.Likes,
        int first = EngagementQueries.DefaultLimit,
        string? after = null)
    {
        if (first is < 1 or > EngagementQueries.MaxLimit)
            throw Error($"first must be between 1 and {EngagementQueries.MaxLimit}", "INVALID_ARGUMENT");

        PageCursor? cursor = null;
        if (after is not null && !PageCursor.TryDecode(after, sort, out cursor))
            throw Error("invalid cursor (cursors only work with the sort they were issued for)", "INVALID_CURSOR");

        return await queries.GetPostsPageAsync(author.Did, sort, first, cursor, ct);
    }

    internal static GraphQLException Error(string message, string code) =>
        new(ErrorBuilder.New().SetMessage(message).SetCode(code).Build());
}

public sealed class Subscription
{
    public static string Topic(string authorDid) => $"postCounts:{authorDid}";

    /// <summary>
    /// Opens the event stream. Resolves the actor once (handle → DID) so clients can subscribe by handle,
    /// then listens on that author's topic, which PostCountsNotifier publishes to.
    /// </summary>
    public async ValueTask<ISourceStream<PostDto>> SubscribeToAuthor(
        string actor,
        [Service] EngagementQueries queries,
        [Service] ITopicEventReceiver receiver,
        CancellationToken ct)
    {
        var author = await queries.FindTrackedAuthorAsync(actor, ct)
            ?? throw AuthorExtensions.Error($"'{actor}' is not a tracked influencer (100k+ followers)", "NOT_FOUND");
        return await receiver.SubscribeAsync<PostDto>(Topic(author.Did), ct);
    }

    /// <summary>Emits a post's new counts every time the ingester commits a change to them.</summary>
    [Subscribe(With = nameof(SubscribeToAuthor))]
    public PostDto PostCountsChanged(string actor, [EventMessage] PostDto post) => post;
}
