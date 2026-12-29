# tern

tern is a single binary atproto account typeahead and identity resolution service.

[cove.town](https://cove.town) has a live production instance, try it out:

```bash
curl https://typeahead.cove.town/xrpc/town.cove.actor.searchActorsTypeahead?q=alice&limit=6
```

You can also play around with it live at [https://typeahead.cove.town](https://typeahead.cove.town) and see the latest statistics from the running service. It's hosted in Finland and it has bunny.net sitting in front of it. It already powers [shelf.cafe](https://shelf.cafe) and [annot.at](https://annot.at).

This is not the first atproto typeahead, and I used [waow.tech](https://typeahead.waow.tech/) and of course Bluesky's typeahead as inspiration. For identity resolution, it supports `resolveHandle` and Slingshot's `resolveMiniDoc`.

[Read the blog post for more background and information.](https://jola.dev/posts/tern-atproto-typeahead)

## Accuracy and moderation

You can find nightly accuracy measurements at [https://nightjar.cove.town](https://nightjar.cove.town), using randomly selected accounts and a set of different scenarios across typeahead actor search, identity resolution, and Slingshot-style mini docs. The measurements run against different services but should not be seen as a scoreboard, each service makes its own tradeoffs. Use one that works for you.

[typeahead.cove.town](https://typeahead.cove.town) strives to be a neutral service and will return any accounts considered active by the PDS they live on, with the exception of account handles that contain slurs as defined by [Bluesky's list](https://github.com/bluesky-social/atproto/blob/main/packages/pds/src/handle/explicit-slurs.ts). Typeahead search results include verification status and labels for each account, and clients should consider applying their own moderation rules.

## How it works

Tern is designed to build and maintain a full protocol-wide account data store and search index. It does this through initial backfill through Hubble, live data updates through Jetstream, and a weekly account refresh scan. For each account update it runs a set of data verification steps and enrichment through Slingshot for profile records and identity resolution, a Bluesky AppView for follower counts, and Relay for account status. Account changes are reflected prioritized for updates and reflected in results usually within a second.

Tern uses an embedded search engine called [tantivy](https://github.com/quickwit-oss/tantivy) to build an index of atproto accounts, with a basic scoring algorithm for ranking. It uses [fjall](https://github.com/fjall-rs/fjall) for the account storage, which allows for more efficient disk storage out of the box than something like sqlite.

Ranking uses a mix of account age and Bluesky follower count, with bonuses for prefix matches and exact handles. I've tried to aim for supporting display name search, but my assumption is that most people type their handle, not their name, so that's what I've optimized for.

Tern also supports an (experimental) replica mode, meaning you can run a replica that subscribes to a primary like [https://typeahead.cove.town](https://typeahead.cove.town). The primary maintains a week's window of data, which due to the primary's weekly refresh schedule means that it contains the entire set of active accounts on the protocol. A replica will automatically replay all available data when it connects and will be ready to serve the 43M+ accounts within about two hours of startup. After that it automatically follows changes live. This is light enough that it should be easy to run a lot of replicas, even collocating your own full actor search index with your atproto app, but it needs battle testing!

## API

Tern exposes a few different endpoints, each with CORS enabled.

### `GET /xrpc/town.cove.actor.searchActorsTypeahead`

Query params:
* `q` - the search query, eg `lewis` or `nel.pet`.
* `limit` - defaults to 10, max 100

Example response

```json
{
  "actors": [
    {
      "did": "did:plc:j67yqsbcjczp73i3b73ei2kj",
      "handle": "hayleigh.dev",
      "displayName": "hayleigh",
      "avatar": "https://cdn.bsky.app/img/avatar/plain/did:plc:j67yqsbcjczp73i3b73ei2kj/bafkreighzctmijy5hm5f7o6ghauu6cko5bbjzs75vm24islnz2qm7cwfnu",
      "labels": [],
      "createdAt": "2023-04-25T13:42:13.109Z",
      "verification": {
        ...
      }
    }
  ]
}
```

There's also an `app.bsky.actor.searchActorsTypeahead` alias.

### `GET /xrpc/town.cove.identity.resolveHandle`

Convert any atproto handle into a did, using tern's index.

Query params:
* `handle` - the handle you're resolving, eg `nel.pet`.

```json
{
  "did": "did:plc:h5wsnqetncv6lu2weom35lg2"
}
```

There's also a `com.atproto.identity.resolveHandle` alias.

### `GET /xrpc/town.cove.identity.resolveMiniDoc`

Convert any atproto handle or did into a `miniDoc`, containing the did, handle, PDS URL, and signing key, using tern's index and store.

Query params:
* `identifier` - the identifier you're resolving, eg `nel.pet` or `did:plc:bvraa6gajy4tfr3eh2sisdkr`.

```json
{
  "did": "did:plc:h5wsnqetncv6lu2weom35lg2",
  "handle": "nel.pet",
  "pds": "https://pds.nel.pet",
  "signing_key": "zQ3shTg26EL5eLGxhriRbz3KsZd6kDZQHkMw7BiR6e9zwyRyu"
}
```

There's also a `blue.microcosm.identity.resolveMiniDoc` alias.

## Design

The core concept in tern is an identity. An identity is represented by a did, and may have information such as a `createdAt` timestamp and a handle. Tern is designed to use multiple sources for account information. It would be easier to just use the Bluesky AppView, but the goal of Tern is for it to function even if Bluesky were to go away, and so all data has a redundant source to fall back on. Each identity is kept in the [fjall](https://github.com/fjall-rs/fjall) data store, together with any related account information that has been fetched and a timestamp for when it was last refreshed. The data is serialized with the minimal [postcard](https://github.com/jamesmunns/postcard) format.

Tern is built to be extensible with additional data sources. The data processing pipeline, described below, takes inputs from multiple sources and schedules them all in a job queue with different priority lanes: including a slow one for the weekly refresh, and a fast one for changes discovered through the jetstream. The reason for the split is that a user who changes their account handle should see it reflected in the service immediately, while a change in follower count overall will only have a minimal impact on scoring and can wait.

All data flows through the same processing pipeline, with each identity being inserted into the job queue for processing. The refresh worker takes batches of identities and fetches data from the available data sources. There is overlap in the data, so it's merged with some basic rules. As an example, an account that is missing in the Bluesky AppView, but can be resolved through Slingshot, is recorded.

```text
Jetstream ──────┐
backfill (once) ┼─ add jobs ─> work queue ─> refresh ── asks all at once ──> Slingshot identity
stale scan ─────┘              (in fjall)       │                           Slingshot profile record
                                                │                           Bluesky AppView + Relay
                                                ▼
                                             applier ──> fjall
                                                   └──> Tantivy ──> HTTP API
```

Every update to an identity also triggers a reindexing, so the updated data is surfaced within seconds. The scoring algorithm uses account age and followers, with a bonus for handle prefix matches. Since users often search for account handles, an exact handle match is prioritized over everything else.

```text
rank = 100 · log2(1 + followers) + 10 · log2(1 + age in days) + bonus

bonus = 650   if the first part of the handle equals the query
        150   if the handle starts with the query
        0     otherwise
```

Tern is also able to subscribe to labelers, defaulting to the Bluesky moderation labeler as it has the most complete records. More labelers can be configured. Adding a labeler is safe, tern will walk through the labeler's history and ingest every single label. Removing a labeler leaves the records in place, and since it's no longer subscribing to it, changes to labels will not be reflected. The labeler ingestion has its own job queue lane and labels are written directly into the store without triggering refresh. Backfilling all of Bluesky Moderation's labels took about 4h on [https://typeahead.cove.town](https://typeahead.cove.town).

## Data storage

Tern is designed to run light, and so rather than using something a bit more acessible like sqlite it uses fjall and the postcard encoding format. This means data can be stored in a disk layout that has minimal overhead. As an example, atproto signing keys are 35 bytes, normally represented as 49 base 58 encoded bytes in JSON data. In the Tern data store, thanks to postcard, it's stored as exactly 35 bytes.

The store is arranged into six keyspaces: 

* `accounts` is keyed by `DID` and stores the main account data, like handle, profile, PDS url, and much more.
* `enrichment` is an extension on the account with data that changes more frequently, like followers and the `refreshed_at` timestamp. It's kept separate to reduce churn on the larger account rows, since every edit is a full row copy in fjall.
* `labels` contain all the labels from the labelers the Tern instance is subscribing to, like Bluesky Moderation. The labels have `DID` or profile record reference subjects but exist standalone.
* `meta` is just cursors and other metadata.
* `queue` contains the persisted job queue, where Tern stores jobs before executing them. It exists to ensure that for example if we read an event off the jetstream, a restart right after won't lose the event.
* `replication_log` is a FIFO log of all changes that have been applied in the last seven days (by default). It is only ever read sequentially, to support replication, and it has heavy optimizations to reduce the disk space required, such as compression enabled at level 0, the max block size configured, and bloom filters disabled.

## Data versioning

Fjall and postcard don't come with any facilities for versioning or backwards compatibility, so all keyspaces use a custom versioning system inspired by [Tranquil PDS](https://tangled.org/tranquil.farm/tranquil-pds). This allows for structs to be updated without requiring rewriting the keyspace by automatically applying translations between versions. When changing a struct you create a new version of the struct, as well as any structs that depend on it, in the `store/codec/versions.rs` file and implement the version upgrade (old to new) logic in `store/codec.rs`. There are version snapshot tests that verify that the translation logic works, and so if you forget to do those steps it should fail loudly in `just test`.

This has ended up being an adjusted version of [Oxide RFD 619](https://rfd.shared.oxide.computer/rfd/0619), except mostly used for versioning the data stored rather than the API.

## Replication (experimental)

To facilitate replication Tern makes all changes to the data store and search index through a single write path: `Applier`, and each change is represented as a `Change` struct. When applying the `Change` to the store and index, it is also written to the `replication_log` keyspace with a sequence identifier that doubles as a cursor. Instances running in replica mode can connect to a primary, pull every single `Change` from its replication log, and apply them. Since the live instance at [https://typeahead.cove.town](https://typeahead.cove.town) does a full account refresh every 7 days and keeps a 7 day replication log, replaying it recreates the full store and index. The replay takes less than two hours, for 43M+ accounts, as of writing this. Each `Change` contains either a label record, or a struct containing a DID and a partial update of account data. When a Tern replica gets a `Change` for a DID it doesn't recognize, it records it as a new account, same as the primary does.

The goal of replication is to avoid repeating the intensive work of maintaining and refreshing the account store and index. Running a primary means continuously making a significant number of requests to a Slingshot instance, ideally using a fork that has been adjusted for this use case, which are proxied to actual PDSs, as well as requests to the configured AppView and Relay. In practice this means about 160 RPS on average across a week, on top of maintaining a Slingshot instance. Not incredibly demanding, but not trivial to run. But this scales poorly in a decentralized world where we could ideally have lots of these instances running.

With replication a single primary can do the work to power (ideally) a significant number of replicas, making it feasible to collocate a tern replica with an atproto app for low latency searches and lookups, as well as running instances across the world with users routed to their closest one.

## Independence from Bluesky

Bluesky provides great infrastructure and is the easiest to use source of data for a service like tern, but it is ultimately designed for the needs of Bluesky. One way in which this plays out is that an account banned by Bluesky, but that lives on an independent PDS, stops being returned by the Bluesky AppView. Relying on that data would be at odds with the goals of the decentralized protocol. A Bluesky ban should not be a global ban for that account.

Instead tern treats Bluesky's AppView and labels as just that, labels, and resolves identities and profiles through Slingshot, fetching the data directly from the user's PDS. tern returns the accounts and the labels, and it is up to each client to decide which labelers and labels to apply, and whether to hide any accounts.

## Development

Relevant commands:

* `just test`
* `just integration`
* `just lint`
* `just dev`

## Roadmap

- [x] Surface labels
- [x] Filter bad words
- [ ] Offer a getProfile endpoint
- [x] Subscribe to labelers
- [x] Replication
- [ ] Record reason why an account is inactive
- [ ] Retries with full jitter exponential backoff
- [ ] Paginating hubble as an alternative to looking for stale accounts
- [ ] Constellation backlinks as a fallback for counting followers

## License

Copyright 2026 Johanna Larsson. Licensed under the [Apache License 2.0](LICENSE).
