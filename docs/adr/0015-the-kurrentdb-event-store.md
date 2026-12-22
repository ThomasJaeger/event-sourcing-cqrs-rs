# 0015. The KurrentDB Event Store

## Status

Accepted (December 2026). Built in increment 12.

## Context

C# ships KurrentDB as its specialized event store. A stream there is a KurrentDB stream named by the
stream id, an append names the revision it expects, and the server numbers the events and orders
the whole log itself. KurrentDB holds events and nothing else. A C# host on it keeps its
idempotency keys, delay queue, read models, checkpoints, workflow lock and SKU registry in
PostgreSQL. There is no outbox: a catch-up subscription on the log delivers each event to the
handlers, and its place in the log is one more row among the projections' checkpoints (C#'s
ADR 0047).

The Rust client is `kurrentdb`, written by KurrentDB's makers. Version 1.2.0 speaks the protocol
well and handles configuration and lost connections poorly, so most of what this adapter decides
is about containing it.

## Decision

**C#'s records.** `event_data` writes what C#'s `BuildEventData` writes: the event's own id as
KurrentDB's id, its type name, the payload as the data, and `{event_version, occurred_utc, metadata}`
as the metadata, both in the text System.Text.Json writes (ADR 0001, amendment). The global
position is the commit position. An event's version is its revision plus one.

**The append's expected version is the server's to check.** Zero expects no stream and any other
version expects the revision one below it. A refusal is `AppendError::Concurrency`. KurrentDB
would store two events with one id in one append, so the adapter refuses that before sending, as
the relational stores' unique constraint does. It accepts an identical append sent twice, which is
how a client that never heard an answer may ask again.

**One client per host, replaced when it is lost.** The Rust client's connection does not always
recover. When its first connection fails it answers `Connection is closed` from then on, so a host
that started before KurrentDB would never reach it. On a cluster it keeps to a node that has gone.
`KurrentConnection` lends its client to each operation and drops it after either failure, so the
next operation makes a new one. The clients are counted, so a failure reported late cannot drop
the client that replaced it.

**C#'s connection string, read here.** The Rust client's own parser ignores an option it does not
know and a keep-alive under ten seconds, percent-encodes a password and never decodes it, repeats
the whole string in an error, and panics on a host outside a URI's characters. `KurrentSettings`
follows the C# client's grammar, refuses the rest by name without repeating a value, and hands the
client a string of its own with every default written out and no credentials in it. The
credentials travel with each request instead. It refuses every string C# refuses, and a few that
C# takes and this client cannot honor:

- a keep-alive between 0 and 9999 milliseconds, which the Rust client ignores;
- a connection name outside printable ASCII, on which it panics;
- a number C# reads and has no use for, such as a gossip timeout of 0;
- port 0, a host with a space or a character outside ASCII, and more than one name to discover
  a cluster through;
- `throwOnAppendFailure=false`. C#'s adapter learns of a conflict from the exception this turns
  off.

A certificate file is read before the client is made, because the client panics on one that is
not PEM.

**`-1` is a year.** C# reads `-1` as no limit. The Rust client turns it into the longest duration
there is, on which its HTTP layer panics, so the string it is given says a year.

**The append's deadline is kept here as well.** The server is told `defaultDeadline`, ten seconds
unless the string says otherwise, and ends the append itself. The adapter waits no longer than
that either, for a server that stopped answering. The outcome of such an append is unknown, and it
is reported as a failure, never as a conflict. The command's idempotency key makes a second attempt
safe.

**The subscription is the relay.** `KurrentSubscription` reads its checkpoint, subscribes after it
with C#'s filter, `^(?!\$)(?!pm-)`, offers each event to the host's bus and then records its
position. An event the bus refuses ends the subscription, and the worker starts it again after two
seconds, C#'s backoff, from the checkpoint. A refused event therefore holds back every later one
until it lands. There is no quarantine and no attempt count, in either edition. When the filter
drops a long stretch the server says how far it looked, and the checkpoint moves there without
counting as a delivery.

**The checkpoint is a port.** `kernel::DispatchCheckpoint` has three members: where the feed
stands, an event delivered, and a stretch passed. `PostgresDispatchCheckpoint` keeps it in
`read_models.projection_checkpoints` under C#'s name, `kurrent-subscription-dispatch`, with C#'s
statement, which never moves a checkpoint back. Either edition's worker goes on from where the
other stopped.

**Two workers both deliver every event.** Nothing makes one wait for the other, in either edition.
The read models skip what their checkpoints hold, and a workflow's command carries a key that is
carried out once, so the second delivery changes nothing. On the relational stores the relay's
lane lock lets one worker deliver at a time.

**Everything else is in PostgreSQL.** `SeparateLogAdapters` composes any store of events alone with
the PostgreSQL companions. None of them commits with an append on any store: a command's key is
recorded after its events, and a timeout is scheduled by a workflow after its own. So moving the
events out changes no rule. A worker migrates PostgreSQL alone. The SKU registry reads its history
through the store port, as it does on SQL Server.

**The status report.** The dispatch lane's source is `KurrentDB subscription`, and its head is the
first event past the checkpoint. It has no quarantine to count and says `null`, as C#'s does, so
`DispatchHealth::quarantined` is an `Option` (ADR 0013, amendment).

**The client's futures are boxed.** They run to about 7 KB, and every async function above would
hold a copy. A debug build overflowed a two-megabyte thread that way, as tiberius's sign-in did.
With the four calls boxed, a worker needs no more stack here than on PostgreSQL.

**Exchanges KurrentDB cannot hold.** Seven of the API's 348 checks rest on a stream that skips a
version or starts below 1. KurrentDB counts versions itself, so no such stream can be written, and
both editions' replays leave those seven out.

## Consequences

- A host may start before KurrentDB and outlive a restart of it.
- A deployment that switches provider starts an empty log. Nothing copies events between stores.
- The build gains gRPC and a second HTTP client (ADR 0005, amendment).
- Every append and read of a cluster goes to the node the string's `nodePreference` picks, the
  leader unless it says otherwise.
- A client that is replaced leaves its connection task behind until the process ends. One is lost
  per failed connection, at most one every two seconds while KurrentDB is away.
- The client's `next_subscription_event` never returns when the server ends a subscription without
  an error. It loops inside the client without yielding, so such a worker would deliver nothing
  more and might not answer SIGTERM, and nothing in the client's public interface prevents it. A
  server that stops, restarts or is killed ends the subscription with an error, which is what the
  tests cover, and no run on 26.0.2 has shown the other ending. The dispatch lane's age in
  `--status` is what would show it.
- C#'s ADR 0047 says the events of one append share a position. On KurrentDB 26.0.2 they do not:
  each has its own, through either edition's adapter, and each edition goes on correctly from any
  of them. Should a server ever give two events one position, this adapter reports
  `SharedPosition` and stops, because going on from there would skip the second.

## Verification

- `crates/platform/event-store-kurrent/tests/` runs the shared contract and this adapter's own
  checks on KurrentDB 26.0.2, C#'s test image: the records, the log, the subscription, sign-in,
  and a client replaced after a server that came up late, on nodes with and without TLS.
- `tools/csharp-kurrent-cross-check` runs C#'s adapter and this one against one node, in six
  checks. The 45 fixture events are the same records from either writer, and each edition reads the
  other's. Both append to one stream at once and lose nothing. Each subscription delivers what the
  other appended, with the same positions, and the two take turns along one log from each other's
  checkpoints. No connection string C# refuses is taken. The last was also run over 1,856 generated
  strings, which found that a host with an empty label, such as `h..x`, was taken here alone; it is
  refused now.
- `crates/hosts/api/tests/exchanges.rs` replays 341 of the API's checks on KurrentDB with the
  answers PostgreSQL gives. `tools/csharp-api-replay --kurrent` runs C#'s Api on its KurrentDB
  provider against the same file and finds 277 matched and 64 explained, one of them an answer C#
  changes with the store.
- `crates/hosts/workers/tests/` drives a worker on KurrentDB through an order's life, a timeout and
  a rebuild of the read models, and runs the binary against a node that is missing or restarted,
  and stops it while it waits for one.
- Both editions' built hosts ran on one node and one PostgreSQL. An order through C#'s Api
  completed under the Rust worker, and one through the Rust API under C#'s worker, with the same
  events in both streams. Forty more completed with both workers and both APIs running at once, with
  no event stored twice and nothing in quarantine. Both APIs answered seven queries with the same
  JSON, and both `--status` reports agreed.
- Of 82 mutations of the adapter and its wiring, 78 were caught. Three of the others belong to the guard
  against two events at one position, which this version never writes. One reads the prepare position
  for the commit position, and the two are equal. Mutation found that a read that broke off could have
  passed for a whole history with no test to say so. A proxy that cuts the connection now holds the
  adapter to it.
