namespace Ingester.Ingestion;

/// <summary>Thread-safe counters shared by the reader, writer and stats reporter.</summary>
public sealed class IngestStats
{
    // Reader side
    public long Received;          // every Jetstream message
    public long Kept;              // mapped to one of the 4 engagement events
    public long LastReceivedTimeUs;

    // Writer side
    public long Batches;
    public long Inserted;          // new engagement rows (counted +1)
    public long Duplicates;        // creates rejected by the PK (replays)
    public long DeletesMatched;    // unlike/un-repost of a row we had (counted -1)
    public long DeletesUnmatched;  // deletes for engagements we never stored
    public long PostsUpdated;      // post_counts rows touched
    public long LastCommittedTimeUs;
    public long LastBatchMs;

    // Influencer filter
    public long CreatesKept;       // creates on influencer posts
    public long CreatesDropped;    // creates on non-influencer posts
    public long CacheHits;         // author DIDs answered from memory
    public long CacheMisses;       // author DIDs that needed an API lookup
    public long ProfilesFetched;
    public long ApiCalls;
    public long Api429s;

    public static double LagSeconds(long timeUs) =>
        timeUs == 0 ? 0 : (DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() * 1000 - timeUs) / 1_000_000.0;
}
