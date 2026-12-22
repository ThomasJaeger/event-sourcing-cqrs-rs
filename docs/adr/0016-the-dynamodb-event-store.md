# 0016. The DynamoDB Event Store

## Status

Accepted (December 2026). Built in increment 13.

## Context

C# ships DynamoDB as its managed-cloud event store. One table holds everything an append touches,
because an append has to change all of it at once. For each event it writes a row in the stream, a
row in the global log and a row that keeps the event's id from being used twice, and it moves one
counter that gives out the global positions (C#'s ADR 0049). As on KurrentDB there is no outbox. The
table's change stream wakes a dispatch, which reads the log from its checkpoint. Everything that is
not an event is in PostgreSQL.

The Rust client is AWS's own SDK (ADR 0005, amendment). What this adapter had to decide is what the
service promises about reading while someone writes.

## Decision

**C#'s table.** The name, the key, the two attributes of the counter's row, the twelve of an event
and the partitions `$counter`, `$log` and `$eid#` are C#'s, and so is each value's text: a payload and
its metadata as System.Text.Json writes them (ADR 0001, amendment), an instant with the seven digits
of .NET's round-trip form, a tenant as 32 hex digits. Either edition makes the table, on demand
billing with a stream of keys alone, and finds the other's good.

**An append is one transaction.** It moves the counter if it still stands where it was read, and puts
each row on the condition that no row has its key. DynamoDB answers a cancelled transaction with one
reason per item and no names, so the order the items were written in is what gives a reason its
meaning:

| A failed condition on | means |
|---|---|
| the counter or a log row | another writer took the position: read the counter and try again |
| a stream row | the stream moved on: `AppendError::Concurrency` |
| an id row | the id is stored: `AppendError::DuplicateEventId` |

A conflict with another transaction is tried again wherever it is named. Any other reason, a throttled
item among them, ends the append and is named in the error. An append tries 256 times, C#'s limit, with
C#'s waits of up to 50 milliseconds. When a version and an id are both taken the version is reported,
because a stale writer is stale whatever ids it holds. The SDK signs a token into each transaction, so
one it sends again after a lost answer is stored once.

The conditions refuse a stream that has moved past the expected version. One that never reached it is
found by reading the row at that version first, as C# does.

**A gap is an append still settling.** DynamoDB isolates a transaction from another transaction and
from the read of a single item. A query is isolated from neither: one that runs while an append commits
may meet some of its rows and miss others, even when it asks for a consistent read. An append gives
out versions and positions without a gap, so a gap in an answer is the sign of one, and the read is
made again, 64 times over about a second and a half.

What happens after that depends on the reader. The log answers what stands before the gap and then
fails on it with `LogGap`, because a dispatch or a projection that read past it would move its
checkpoint over an event it never saw. A stream answers what it read, and what loads it refuses the
gap (below).

C#'s adapter does not look for gaps. A dispatch of C#'s that reads the log while an append of several
events commits could, by AWS's description, skip one of them for good. No run has shown it, and
LocalStack, which applies a transaction at once, cannot.

**A stream that misses a version decides nothing.** This holds on every store. A command, a reaction
and a workflow's own state are each rebuilt through `kernel::whole_stream`, which refuses a stream
whose versions do not run from one without a gap. Before it, the last row's version passed for the
head, so a command could be decided on a state that never saw an event and be appended after it. C#
counts the events it applied and finds its append's version taken, so its Api answers 409 to such a
command, however often it is sent. This edition answers 500, logs which version is missing, and the
exchange that specifies it records C#'s answer.

An order's history asks for a window of rows instead, and judges each one itself (ADR 0011). The window
starts at the first row the partition holds, not at version one, so a history that starts below one
reads as broken, as it does on the relational stores.

**The dispatch reads the log, never the stream's records.** A record says that something changed. A
stream orders its records within a shard, and one append writes under several keys, so an order pieced
together from them would mean nothing. Each wake reads the log from the checkpoint, in position order,
offers each event to the host's bus and records its position under C#'s name,
`dynamodb-stream-dispatch`. An event the bus refuses ends the run, and the worker starts it again after
two seconds, from the checkpoint. There is no quarantine, in either edition.

The iterators are taken before the log is first read, so nothing stored in between is missed. A shard
found later is read from its latest record, and the log is read once more then. The shards are listed
again every 30 seconds, and at once when one ends or its iterator runs out. A quiet stream is asked four
times a second, C#'s rate, and the table is left alone.

**A stream that is down does not stop delivery.** When the stream cannot be followed, the log is
delivered to its end before the run fails, so a worker whose stream is unavailable still delivers every
two seconds. C#'s worker waits for the stream on its first run and delivers on the later ones. The
stream of a table just made comes up a moment after the table, so the first run of a new deployment can
end this way.

**Thirty-three events are the most one append takes.** A transaction holds 100 items, and an append
needs one and three for each event. A larger one is refused before it is sent. No command here comes
near it.

**The two settings, read as C# reads them.** `EVENT_STORE_DYNAMODB_SERVICE_URL` is required, and
`EVENT_STORE_DYNAMODB_TABLE_NAME` is C#'s default when it is not set and refused when it is blank. An
error never repeats a value, because what lands in the wrong key is often a connection string with a
password in it. This edition also refuses, at startup:

- a service URL with a path, a query or a user name in it, none of which a request would use;
- a host that is not a DNS name or an IP address, such as `10.1`, which .NET reads as 10.0.0.1;
- a table name DynamoDB's own rule refuses.

The region is `us-east-1`, which C#'s hosts fix and give no setting for. LocalStack keeps the tables of
each region apart, so another here would find an empty store beside C#'s.

**Credentials come from where AWS's tools find them**: the environment, the shared files, a web identity,
or a container's or a machine's role. No setting of the host's holds a key.

**The status report.** The dispatch lane's source is `DynamoDB stream`. The counter's row also keeps the
position of the last aggregate event, so a check that finds only workflow events ahead says so without
reading them. Otherwise it looks through 256 log rows for the first aggregate event. When it finds none,
or finds a row that does not say when it was written, it could not tell how long the event has waited,
and the report is `Unknown` with exit code 3 (ADR 0013, amendment).

**The SDK's futures are boxed**, for the reason the KurrentDB client's are (ADR 0015).

## Consequences

- Every append in a deployment moves the same counter, so appends are serialized, and writers that meet
  pay in attempts. C#'s ADR 0049 measured about 19 appends a second with 12 writers. A deployment that
  needs more needs another store.
- A deployment that switches provider starts an empty log. Nothing copies events between stores.
- An append throttled past the SDK's four attempts fails as a storage error. The command's idempotency
  key makes a second attempt safe.
- A log with a position that never appears stops the dispatch and the projections at it, and each run
  says which. The event is lost, and only a person can decide what to do about it.
- Two workers both deliver every event, as on KurrentDB, and for the same reasons nothing changes twice.
- The change stream allows two readers of a shard before it throttles them. More than two workers slow
  each other's wakes down, and none loses an event.
- A migration to a table in another region needs a setting neither edition has.

## Verification

- `crates/platform/event-store-dynamodb/tests/dynamodb.rs` runs the shared contract and this adapter's
  own checks on LocalStack 4.14.0, C#'s pin, each on a table of its own. A row taken from the log or
  from a stream, and put back while a read waits, stands in for a transaction seen in part.
- `tests/answers.rs` gives the adapter what LocalStack cannot be made to answer: a lost answer, a
  throttled transaction, a history over several pages, a shard that ends, an iterator that ran out, and
  a service that never answers. It also reads what was asked, because LocalStack's reads see every write
  whether or not they ask to. The default of four attempts was found this way: this record said three.
- `tools/csharp-dynamodb-cross-check` runs C#'s adapter and this one against one LocalStack, in six
  checks. The fixture events are the same rows from either writer, and each edition reads the other's.
  Both append to one stream at once and lose nothing. Each dispatch delivers what the other appended,
  and the two take turns along one log from each other's checkpoints, down to a stop between two events
  of one append. No setting C# refuses is taken.
- `crates/hosts/api/tests/exchanges.rs` replays all 348 of the API's checks on DynamoDB with the answers
  PostgreSQL gives. `tools/csharp-api-replay --dynamodb` runs C#'s Api on its DynamoDB provider against
  the same file and finds 280 matched and 68 explained, four of them answers C# changes with the store.
- `crates/hosts/workers/tests/` drives a worker on DynamoDB through an order's life, a timeout and a
  rebuild of the read models, and runs the binary against a store that is missing or was away, and stops
  it while it waits for one.
- Both editions' built hosts ran on one LocalStack and one PostgreSQL. An order through C#'s Api
  completed under the Rust worker, and one through the Rust API under C#'s worker, with the same events
  in both streams. A key either API had carried out replayed from the other. Forty more orders completed
  with both workers and both APIs running at once, with no event stored twice and nothing in quarantine.
  Both APIs answered seven queries with the same bytes, and both `--status` reports agreed.
- An outside review found that every store let a command be decided on a stream that missed a version.
  `whole_stream` came from it, with an exchange that holds every store to it.
- Of 101 mutations of the adapter and its wiring, 100 were caught. The last keeps the names of ended
  shards for longer and changes no answer.
