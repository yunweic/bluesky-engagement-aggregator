# bluesky-engagement-aggregator

Ingests the [Bluesky](https://bsky.app) firehose (via [Jetstream](https://github.com/bluesky-social/jetstream)),
aggregates **likes and reposts per post** for **influencers (100k+ followers)**, and serves the counts through
**REST** and **GraphQL** (including live **subscriptions**).

Built in .NET 11 + PostgreSQL as a system-design exercise. The emphasis is on correctness under replays,
crashes and unlikes, and on measuring the system rather than guessing.

```
                     ┌──────────────────────── Ingester ─────────────────────────┐
Jetstream (WS) ────► │ Reader ─► bounded Channel ─► BatchWriter                  │
likes + reposts      │   ▲                            │ 1. resolve authors        │
                     │   │ resume from cursor         │    (ProfileCache → API)   │
                     │   │                            │ 2. drop non-influencers   │
                     │   │                            │ 3. one transaction:       │
                     │   │                            │    engagements, deltas,   │
                     │   │                            │    post_counts, cursor,   │
                     │   │                            │    NOTIFY                 │
                     └───┼────────────────────────────┼───────────────────────────┘
                         │                            ▼
                         └────────────────────── PostgreSQL ◄──── Query API ◄── REST / GraphQL / WS
                                                                  (LISTEN → subscriptions)
```

## Quick start

Requirements: .NET 11 SDK, Docker.

```bash
docker compose up -d                 # Postgres on localhost:5432 (bsky/bsky/bsky)
dotnet run --project Ingester        # terminal 1: starts streaming, prints stats every 5s
dotnet run --project Api             # terminal 2: http://localhost:5080
```

```bash
# REST
curl "localhost:5080/authors/atrupar.com/posts?sort=likes&limit=10"
curl "localhost:5080/authors/atrupar.com/posts?sort=likes&limit=10&cursor=<nextCursor>"
```

GraphQL: open <http://localhost:5080/graphql> in a browser (Nitro IDE).

```graphql
query {
  author(actor: "atrupar.com") {
    handle followersCount tracked
    posts(sort: LIKES, first: 10) { posts { url likeCount repostCount } nextCursor }
  }
}

subscription {
  postCountsChanged(actor: "atrupar.com") { uri likeCount repostCount updatedAt }
}
```

An author shows up once someone likes or reposts one of their posts while the Ingester is running.
Counts start from when ingestion began. They are not lifetime totals.

> The Postgres credentials in `docker-compose.yml` / `appsettings.json` are for a throwaway local container only.

## Project layout

| Path | What |
|---|---|
| `Ingester/Jetstream/` | Jetstream message models, AT-URI parsing |
| `Ingester/Ingestion/` | WebSocket reader (reconnect + cursor resume), event mapping, stats |
| `Ingester/Influencers/` | `ProfileCache` (memory → `profile_cache` table → `getProfiles` API), Bluesky API client |
| `Ingester/Storage/` | Schema, `BatchWriter` (the transactional core) |
| `Api/` | REST endpoint, shared SQL (`EngagementQueries`), handle resolution |
| `Api/GraphQL/` | Hot Chocolate schema, `PostCountsNotifier` (Postgres `LISTEN` → subscription topics) |

## Data model

```sql
engagements   (actor_did, collection, rkey) PK, subject_uri, author_did, event_time
                -- every like/repost we counted, keyed the way delete events identify them
post_counts   subject_uri PK, author_did, like_count, repost_count, updated_at
                -- the aggregate the API serves
profile_cache did PK, handle, followers_count, is_influencer, refreshed_at
                -- cached follower-count lookups (mostly non-influencers)
ingest_cursor id = 1, time_us
                -- high-water mark: everything up to here is applied
```

## Design decisions

### Ingest: Jetstream, filtered on the server
The raw firehose (`com.atproto.sync.subscribeRepos`) is CBOR/CAR and carries every record type.
Jetstream gives JSON and server-side `wantedCollections` filtering, so we only receive
`app.bsky.feed.like` and `app.bsky.feed.repost`. Only 4 event types matter: like/repost × create/delete.
`identity`/`account` events and `update` operations are dropped.

### Unlikes: deletes don't say which post they were on
A delete event carries only `did/collection/rkey`, not the subject. So every counted engagement is stored in
`engagements` keyed by `(actor_did, collection, rkey)`, and an unlike is applied with
`DELETE ... RETURNING subject_uri`. A delete for something we never stored (liked before we started, or on a
non-influencer post) matches nothing and is correctly ignored.

### Exactly-once effect from at-least-once delivery
Each batch is **one transaction**:
1. `INSERT INTO engagements ... ON CONFLICT DO NOTHING RETURNING` → only genuinely new rows come back
2. `DELETE ... RETURNING` → only rows we actually had come back
3. sum the returned rows into per-post deltas → one `post_counts` upsert per post
4. advance `ingest_cursor`
5. `NOTIFY post_counts_changed`

On restart the Ingester resumes from `cursor − 5s`. Replayed events hit the primary key and are not counted
twice, and counts and cursor can never disagree because they commit together.

### Batching and running counts
- ~1 commit/s instead of one per event, because commits (WAL flushes) are the expensive part.
- `unnest(...)` arrays send a whole batch as ~4 statements.
- Deltas are summed per post first, so a hot post gets `+50` once instead of 50 row updates.
- Counts are computed on write. Reads are an indexed lookup instead of `count(*)` over millions of rows, and
  the consistency invariant `post_counts == count(engagements)` can be checked (and rebuilt) at any time.

### Influencer filter (100k+ followers)
- The post's author DID comes from `subject.uri` (`at://{did}/app.bsky.feed.post/{rkey}`), so posts never
  need to be ingested.
- Authors are resolved **for the whole batch at once, inside the writer**. This keeps events in order: a
  like waiting on a lookup can never be overtaken by its own unlike.
- `ProfileCache`: in-memory → `profile_cache` table (warm after restarts) → `app.bsky.actor.getProfiles`
  (25 per call, parallel, 429-aware). Negative answers are cached too. Entries expire after 24h.
- Hysteresis: an account enters at ≥100k and leaves only below 95k. Accounts that leave keep their counts,
  which are no longer updated (`tracked: false`).

### Two services, one database
The Ingester is the single writer and owns the schema. The API only reads. They share nothing but
Postgres, so either can be restarted independently. Postgres MVCC means API reads never wait on the writer.

### REST and GraphQL
- REST: `GET /authors/{did|handle}/posts?sort=likes|reposts|recent&limit&cursor`, using keyset pagination
  with an opaque cursor. `recent` needs no timestamp column because post rkeys are time-ordered TIDs.
- GraphQL (Hot Chocolate) shares the same SQL. Its main benefit here is **subscriptions** for live counts.
- Subscriptions: the Ingester's `NOTIFY` (delivered only on commit) wakes the API, which reads
  `post_counts WHERE updated_at > watermark` and publishes each row to that author's topic. The
  notification carries no data, which sidesteps the 8KB payload limit and makes reconnects self-healing.

## Measurements (local, MacBook, Dec 2026)

| | |
|---|---|
| Like + repost stream | **~370 events/s** (likes ~295/s, reposts ~47/s, deletes ~1%) |
| Kept after influencer filter | **~11–12%** of creates |
| DB time per batch | ~10–30 ms (batch total ~250 ms, dominated by profile lookups) |
| Profile cache hit rate | 13% at cold start → ~66% after 2 min → ~90% after warm-up |
| End-to-end capacity (replaying a backlog) | **~4,200 events/s** (~10× live), with the writer as the bottleneck |
| Consistency check (`post_counts` vs `engagements`) | 0 mismatches, including across kill/restart |

## Limitations and how it would scale

- **Counts start at ingestion time.** Lifetime totals would need a seed from `app.bsky.feed.getPosts`.
- **Authors appear only once their posts get engagement** while the Ingester runs.
- **Single writer.** Next steps, in order of where the bottleneck would move:
  1. Profile lookups: prefetch ahead of the writer, and tune parallelism against API rate limits.
  2. Split writers by `hash(actor_did)`: a like and its unlike share that key, while the post URI isn't on deletes.
  3. Hot `post_counts` rows under several writers: move to two stages (writers emit deltas → aggregator
     partitioned by post URI), or an append-only delta table with periodic rollup.
  4. `engagements` growth (~3.5M rows/day after filtering): prune rows for old posts, or partition by time.
  5. At much larger scale: Kafka between reader and writers (partitioned by actor; offsets replace the cursor).
- The subscription watermark relies on a single writer (monotonic `updated_at`). Several writers would need a
  sequence-based version or a change stream.
- No automated tests yet. Planned: unit tests for parsing and mapping, Testcontainers tests for the
  `BatchWriter` transaction (replay, unlike, same-batch create+delete, hysteresis), API tests, and an accuracy
  check comparing count deltas against `getPosts`.
