using Api;
using Api.GraphQL;
using Npgsql;

// Query API: read-only access to the aggregates the Ingester writes to Postgres.
// Run:  dotnet run --project Api   → REST: http://localhost:5080/authors/{actor}/posts
//                                  → GraphQL (+ subscriptions): http://localhost:5080/graphql

var builder = WebApplication.CreateBuilder(args);

var connectionString = builder.Configuration.GetConnectionString("Postgres")
    ?? throw new InvalidOperationException("ConnectionStrings:Postgres is not configured");
builder.Services.AddSingleton(NpgsqlDataSource.Create(connectionString));

// Fallback for handles not in profile_cache (e.g. an author changed their handle).
builder.Services.AddHttpClient<HandleResolver>(http =>
{
    http.BaseAddress = new Uri(builder.Configuration["AppViewUrl"] ?? "https://public.api.bsky.app");
    http.Timeout = TimeSpan.FromSeconds(10);
    http.DefaultRequestHeaders.UserAgent.ParseAdd("bsky-engagement-exercise/0.1");
});

builder.Services.AddSingleton<EngagementQueries>();

// GraphQL at /graphql (queries + subscriptions over WebSocket). GET /graphql in a browser opens the Nitro IDE.
builder.Services
    .AddGraphQLServer()
    .AddQueryType<Query>()
    .AddTypeExtension<AuthorExtensions>()
    .AddSubscriptionType<Subscription>()
    .AddInMemorySubscriptions();
builder.Services.AddHostedService<PostCountsNotifier>(); // Postgres NOTIFY → subscription topics

var app = builder.Build();

app.UseWebSockets();
app.MapGraphQL();

app.MapGet("/health", async (NpgsqlDataSource db, CancellationToken ct) =>
{
    try
    {
        await using var cmd = db.CreateCommand("SELECT 1");
        await cmd.ExecuteScalarAsync(ct);
        return Results.Ok(new { status = "ok" });
    }
    catch (NpgsqlException ex)
    {
        return Results.Problem($"database unavailable: {ex.Message}", statusCode: 503);
    }
});

app.MapAuthorEndpoints();

app.Run();
