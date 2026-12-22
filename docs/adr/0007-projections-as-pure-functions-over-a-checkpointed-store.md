# 0007. Projections as Pure Functions over a Checkpointed Store

## Status

Accepted (December 2026)

## Context

The C# read side is a set of projections, each a class of event handlers. Every handler repeats
the same four steps around one change: open a unit of work, lock the projection's checkpoint row,
return early when the event's global position is at or below it, and commit the change together
with the checkpoint's advance. Two drivers feed the handlers. At startup each projection catches
up from its checkpoint through `read_all`. After that the outbox relay delivers every event to
every projection and then to every process manager, in one ordered lane, so a lookup a workflow
reads already holds every event before the one the workflow reacts to.

A C# projection also tells live readers what it changed. Inside the same transaction it
publishes a `NotificationEnvelope` (projection, resource, causing event, widgets, tenant) with
`pg_notify` on the `projection_committed` channel, and the C# web host refreshes the pages
subscribed to that resource. Whether a change notifies depends on the rows: an order update that
matched no row tells nobody. Eight C# tests pin which order-list changes notify.

Three projections matter before anything runs live: the order list, which a host serves to
readers, and the two lookups the workflows read, `sku_to_inventory_id` and
`order_id_to_payment_id`. The Rust edition shares the C# schema (ADR 0001), so it shares their
tables, their keys and their checkpoint rows.

## Decision

**A projection is a pure function.** A projection implements `Projection` from the `projection`
platform crate: its checkpoint `NAME`, the events it handles (`ProjectedEvent`, read through the
codec of the aggregate that recorded each one, so an older stored shape arrives upcast), and
`project`, which turns one handled event and its delivery (position, tenant, occurred time) into
exactly one `Change`. One change per handled event is the C# rule: its units of work refuse a
second. A projection performs no I/O, so it is tested with values alone, as `decide` is.

**The checkpoint rule belongs to the store.** `ProjectionStore::apply` takes a delivery and its
change and, in one transaction, locks the checkpoint, skips a delivery at or below it, writes the
change and advances the checkpoint. No projection can forget a step, because no projection takes
any of them. The PostgreSQL store locks and advances the checkpoint with the C# statements, so a
C# handler and a Rust store applying the same projection serialize on the same row, and neither
applies an event the other already applied.

**An unhandled event never touches the checkpoint,** as on the C# PostgreSQL path. A restart
reads the unhandled tail again and skips it. Advancing past it would cost a write per event for
nothing a reader sees. Nor is it decoded: delivery checks the stored type against the
projection's list first. C# deserializes every event before it asks which handlers want it, so
an event no C# type reads stops a C# projection even when the projection ignores it. Here it
stops only a read model that handles it, as the relay treats it (ADR 0008).

**Two stores.** `InMemoryProjectionStore` holds a read model's tables in memory and runs its
specification. `PostgresProjectionStore`, in the `projection-postgres` platform crate, writes the
shared schema. Each read model provides both halves of the same rules: `Tables` writes a change
in memory exactly as `SqlTables` writes it in SQL, including what a PostgreSQL column does to a
value (`projection::columns`: a `NUMERIC(18,4)` rounds and overflows, a `TIMESTAMPTZ` keeps whole
microseconds and holds .NET's first and last instants as the infinities Npgsql writes). The SQL
binds and reads every instant through `Timestamptz`, the event store's encoding of them (ADR
0001). One specification runs against both, so the two cannot drift apart unseen.

**Notifications ride the write.** Because the rows decide whether a change notifies,
`Tables::write` and `SqlTables::write` return the `Notification` a change makes, if any: the
resource whose readers should look again, and the event that changed it. The store publishes it
only if the change commits, as the C# envelope on the C# channel, and `Applied::Written` carries
it back. The read-model runner compares the notification `apply` reports. That the PostgreSQL
store sends exactly that one, and only on commit, is pinned by `projection-postgres`'s tests,
which listen on the channel; a store of another kind would need the same test. The envelope's bytes are checked against the ones the C# publisher writes
(`fixtures/wire/csharp`), so a C# web host sharing the database refreshes its pages on a change
this edition made.

**Read-model crates.** Each read model is a crate under `crates/read-models/`, a fourth kind
beside platform, domain and workflow crates (ADR 0003, amendment). It holds the projection, its
rows, its in-memory tables, its SQL, and the queries the rest of the system makes of it. It
depends on `sqlx`, because a read model's SQL is its contract with every reader of its tables.

**Executable read-model specifications.** A read model's behavior is
`specs/read-models/{read-model}.scenarios.json`. A scenario delivers stored events at given
positions and lists the checkpoint and every row of every table afterwards, in the text form a
reader of the table sees, and the notification the last delivery published.
`scenarios::verify_read_model` runs a file against any `ProjectionStore`: the read-model crate
runs it in memory as a unit test and against PostgreSQL 16 as an integration test, and
`tools/csharp-scenario-replay` runs it against the C# projections and their PostgreSQL stores.

**Row order never rests on the database's collation.** A specification lists each table's rows in
key order, and a text key is ordered by its bytes: the SQL names `COLLATE "C"`, and the in-memory
tables order a `String` by its bytes. The PostgreSQL run uses a cluster whose default collation is
ICU's `en-US` (`postgres-testing`), which orders `sku-1001` before `SKU-2002`, so a query that
leaves the order to the database fails there. The image's own default, `en_US.utf8` under musl,
orders by byte and would hide it, as a first mutation run showed. Equality is unaffected: a
deterministic collation compares equal only what is byte for byte the same, so `SKU-1001` and
`sku-1001` stay two keys in either.

**Catch-up now, the live lane later.** `projection::catch_up` reads `read_all` from the
checkpoint in batches and delivers each event through `projection::deliver`. The outbox relay
will call the same `deliver` for each projection before the workflows react (`docs/PLAN.md`,
live workflows), and a host runs catch-up before it starts the relay, as C# does.

## Alternatives considered

**A projection as an async function over a tables port,** the C# shape and the workflows' one.
The logic would stay in the projection and the adapters would be primitive statements. Every
read model here makes one change per event, and each change is one statement in SQL, so the port
would only forward calls. A pure function says the same thing and needs no fake to test it.

**Each projection tailing the log on its own.** Simpler to run, but a workflow could then read a
lookup that has not yet seen the inventory or payment its reaction needs. C# rules that out with
one ordered lane, and so does this edition.

**Advancing the checkpoint past unhandled events.** C#'s KurrentDB path does, to show lag
honestly between handled events. It is a write per event, and the PostgreSQL path, which this
edition shares, does not.

## Consequences

- A read model is written the way an aggregate is: a pure function and a specification, plus the
  SQL that only the read model can know. The checkpoint, the transaction and the driver are the
  platform's.
- The in-memory tables restate the SQL's rules. The PostgreSQL run of the same specification is
  what keeps them honest, and the C# replay is what keeps both honest against the reference.
- Notifications are part of a read model's specified behavior, held to the C# projections by the
  replay like its rows.
- The order a page lists its rows in is a separate choice, made by the query that serves the page,
  not by the specification's key order.
- Nothing runs live yet. The relay that delivers to projections before workflows, and the
  production `WorkflowPort` that reads the lookups, come with the live workflows.

## Amendment: INTEGER and NUMERIC(28,4) columns, computed instants, a query's order (December 2026)

`projection::columns` gains `integer_sum`. An `INTEGER` column refuses a sum outside 32 bits, as
PostgreSQL refuses it with "integer out of range", so the in-memory tables refuse the same sums
and the delivery fails in both (ADR 0011).

It also gains `numeric_28_4`, for the customer summary's lifetime value, which C#'s migration
0030 widened to `NUMERIC(28,4)`: 24 digits before the point where an order's total has 14.
`ColumnError::NumericOverflow` now names the precision of the column that refused the value
(ADR 0011).

`ColumnError` also gains `Instant`, for an instant a write computes from the event's own, such
as where the order throughput meter's retention window starts. C# throws computing one before
the first instant a .NET `DateTime` holds, before PostgreSQL sees it, so the delivery fails. The
in-memory tables refuse the same instants, and the PostgreSQL store refuses them before it sends
a statement (ADR 0011).

The rule that row order never rests on the database's collation is about what a specification
lists, and it stands. The inventory dashboard's list is a query, and it keeps C#'s `ORDER BY sku`
under the database's collation. A test pins where the in-memory tables, which order by byte,
list otherwise (ADR 0011).

## Amendment: JSONB columns and a duplicate key (December 2026)

`projection::columns` gains `jsonb`, for the order detail's timeline, whose payloads PostgreSQL
keeps in a `JSONB` column. PostgreSQL keeps the value it parsed and forgets the text, so `jsonb`
prints the text PostgreSQL prints back, and `ColumnError::Jsonb` refuses what the column refuses.
`ColumnError` also gains `DuplicateKey`, for a plain `INSERT` whose key the table already holds,
named as PostgreSQL names its constraint. The order detail adds a line that way, so a line id the
order still holds fails the delivery in both stores (ADR 0011).
