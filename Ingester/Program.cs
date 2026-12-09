using System.Threading.Channels;
using Ingester.Influencers;
using Ingester.Ingestion;
using Ingester.Storage;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

// Ingester: Jetstream (likes + reposts) → bounded channel → influencer filter + batched Postgres writes.
// Run:  docker compose up -d   then   dotnet run --project Ingester   (Ctrl+C to stop)

var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
{
    Args = args,
    ContentRootPath = AppContext.BaseDirectory, // find appsettings.json regardless of cwd
});

builder.Services.Configure<JetstreamOptions>(builder.Configuration.GetSection("Jetstream"));
builder.Services.Configure<WriterOptions>(builder.Configuration.GetSection("Writer"));

var writerOptions = builder.Configuration.GetSection("Writer").Get<WriterOptions>() ?? new WriterOptions();
var channel = Channel.CreateBounded<EngagementEvent>(new BoundedChannelOptions(writerOptions.ChannelCapacity)
{
    FullMode = BoundedChannelFullMode.Wait,
    SingleReader = true,
    SingleWriter = true,
});
builder.Services.AddSingleton(channel.Reader);
builder.Services.AddSingleton(channel.Writer);

var connectionString = builder.Configuration.GetConnectionString("Postgres")
    ?? throw new InvalidOperationException("ConnectionStrings:Postgres is not configured");
builder.Services.AddSingleton(NpgsqlDataSource.Create(connectionString));
builder.Services.AddSingleton<IngestStats>();

// Influencer filter: follower counts from the public AppView, cached in memory + profile_cache.
builder.Services.Configure<InfluencerOptions>(builder.Configuration.GetSection("Influencers"));
var influencerOptions = builder.Configuration.GetSection("Influencers").Get<InfluencerOptions>() ?? new InfluencerOptions();
builder.Services.AddSingleton(sp => new BskyApiClient(
    new HttpClient
    {
        BaseAddress = new Uri(influencerOptions.AppViewUrl),
        Timeout = TimeSpan.FromSeconds(15),
        DefaultRequestHeaders = { { "User-Agent", "bsky-engagement-exercise/0.1" } },
    },
    sp.GetRequiredService<IngestStats>(),
    sp.GetRequiredService<ILogger<BskyApiClient>>()));
builder.Services.AddSingleton<ProfileCache>();

// Hosted services stop in reverse order: the reader stops first and completes the channel,
// then the writer drains what's left.
builder.Services.AddHostedService<BatchWriter>();
builder.Services.AddHostedService<JetstreamReader>();
builder.Services.AddHostedService<StatsReporter>();

using var host = builder.Build();

await Database.EnsureSchemaAsync(host.Services.GetRequiredService<NpgsqlDataSource>(), CancellationToken.None);
await host.Services.GetRequiredService<ProfileCache>().LoadAsync(CancellationToken.None);

await host.RunAsync();
