# 0008. Live Workflows: Receipts, the Relay, the Delay Queue and the Order Lock

## Status

Accepted (December 2026)

## Context

The workflows (ADR 0006) and read models (ADR 0007) are specified and built, and nothing runs
them. C# runs them with five mechanisms, and a Rust host sharing the database has to run the same
five in a way C# can live beside.

- **The command pipeline.** Every command goes through logging, authorization, idempotency and
  validation before its handler. A keyed command is fingerprinted, claimed in
  `event_store.command_intents`, and decided. Every event it records carries the key and the
  fingerprint in its metadata: the receipt. A retry finds the receipt on the stream, or the
  completion row in `event_store.command_idempotency`, and does nothing twice. A retry under the
  same key with a different fingerprint is refused.
- **Rules above the aggregates.** Some rules need more than one aggregate. A system actor
  cancelling an order that is already cancelled succeeds quietly. An order whose shipment has
  left cannot be cancelled. A cancelled order refuses payment, shipment and dispatch commands.
  A SKU has one inventory per tenant. C# keeps these in command handlers and pipeline behaviors.
- **The order lock.** Every delivery to the order fulfillment workflow, both of its timeouts, and
  every command that names an order run under one transaction-scoped advisory lock per tenant and
  order (`specs/workflows/model.md`, hotspot 12). A command a reaction sends runs inside the lock
  the reaction holds.
- **The outbox relay.** One ordered lane drains `event_store.outbox` under advisory lock
  `4995148773029072719`, in batches claimed `FOR UPDATE`, and gives each event to every
  projection and then to every workflow. A failed event is retried with full-jitter exponential
  backoff (1 second doubling to a 300-second cap), and after ten attempts it moves to
  `event_store.outbox_quarantine`. Nothing after a waiting or quarantined event is delivered,
  because the projections keep one checkpoint each and the workflows read the projections.
- **The delay queue.** A workflow schedules a timeout as a row in `event_store.delayed_commands`
  with the causing event's metadata and an idempotency key. A processor claims due rows
  `FOR UPDATE SKIP LOCKED` and sends each through the pipeline under its key, with the same retry
  and quarantine rules.

## Decision

**Commands carry C# receipts.** `application::CommandContext` carries the dispatch's
`AuthorizationMode` and an optional `CommandKey`, validated by the C# key rules. A keyed command
runs the C# sequence: fingerprint, claim, refuse a key bound to another fingerprint, return a key
already completed, decide, stamp the key and fingerprint on every event, append, and record the
completion. The receipt check runs on the history the handler loads and again after a write
conflict, so a retry that raced the first attempt finds its receipt. C# also checks just before
the append, for creation handlers that skip the load; every Rust handler loads, so a receipt
committed after the load can only show up as a write conflict, which is checked. The SQL is the
C# SQL, so either edition honors the other's claims and receipts.

The port is `kernel::IdempotencyStore`, whose `claim` and `record_completion` are C#'s
`ClaimAsync` and `TryRecordAsync`. `event_store_postgres::PostgresIdempotencyStore` runs the C#
statements, the claim as two statements so its read sees a racing claim's row, and
`event_store_memory::InMemoryIdempotencyStore` gives the same answers for tests and demos. Both
pass `event_store_contract::verify_idempotency`. The check after a write conflict reads the
stream again through `EventStore::read_stream`, where C# runs a query for the first event under
the key. The answer is the same, so the event store port gained no method for it.

A key that is empty or only whitespace is no key. C#'s pipeline skips the claim for it and its
receipt check skips it too, but its metadata still copies the blank text onto the events.
`CommandKey` refuses blank text, so a Rust host treats it as no key and the events carry none.
Nothing reads a blank key back on either side.

**The fingerprint is the C# fingerprint, byte for byte.** C# hashes the actor, the authorization
mode, the command's .NET type name and a canonical JSON body, as `v1:` and upper-case hex. Rust
builds the body from the command's stored form: names in PascalCase, Money without its derived
members, decimals without trailing zeros, members sorted by name, strings escaped as
System.Text.Json's default encoder escapes them. The type name is the command's
`TYPE_NAMESPACE` and wire name. `fixtures/wire/csharp/CommandFingerprints.json` holds the C#
fingerprint of every C# command type, timeouts included, with the exact text C# hashed. The
`application` tests reproduce every entry, text and hash, and send C#'s `DraftOrder` through the
handler to show the key is bound to the fingerprint C# bound it to. Access
commands have no C# counterpart; their namespace follows the same pattern, and no C# pipeline
ever fingerprints one.

**Service crates hold what sits above the aggregates.** A vertical gets one crate under
`crates/services/` (ADR 0003, amendment). It holds the vertical's command catalog, which decodes
a command by wire name and sends it to its aggregate's handler, the rules above the aggregates,
the order lock around the commands that need it, and the list of projections and workflows a
host delivers events to. Hosts depend on it. No domain, workflow or read-model crate does.

**The order lock is the C# lock.** It is `pg_advisory_xact_lock` on the first eight bytes,
big-endian, of the SHA-256 of `order-workflow:{tenant:N}:{order:N}`, checked against keys C#
computed (`fixtures/wire/csharp/WorkflowLockKeys.json`). A reaction holds it for its whole
delivery, and the commands it sends carry the identity they run under, so the pipeline does not
take it a second time. C# tracks the owner in an `AsyncLocal`; Rust passes it explicitly:
`Commerce::dispatch_within` takes the `OrderLock` its caller holds, and a command for that order
skips taking it but still runs every check, while a command for another order takes that
order's lock.

**Rules run where C# runs them.** `application::Rules<A>` gives a service five hooks around the
generic handler, in C#'s pipeline order. `enter` runs after the key's claim and before the
stream is read: the order lock, C#'s `WorkflowCommandBehavior`. `before_load` runs inside it: the
refusal to continue a cancelled order, which C# makes before its handler loads. `before_decide`
sees the loaded state: the quiet repeat of a system cancellation and the refusal to cancel a
dispatched shipment, C#'s `CancelOrderHandler`. `after_decide` sees the decided events: the SKU
claim, which C#'s `CreateInventoryHandler` makes after the aggregate validates and before the
append. `leave` lets go of what `enter` took once the append is done or refused, before the
completion is recorded, and if `enter` fails nothing is held. A rule's refusal is a `Refusal`
with a stable code and C#'s message, and appends nothing.

**A service owns its adapters and lends them.** Every port has a blanket implementation for a
shared reference, so `Commerce<A>` owns one set of adapters (event store, clock, idempotency
store, workflow lock, SKU registry, delay queue and read models, behind the `Adapters` trait)
and builds a handler and a process manager repository over borrowed ones for each command.
`InMemoryAdapters` serves tests and demos. `PostgresAdapters` puts every adapter on one
PostgreSQL pool, the database a host shares with the C# hosts.

**A workflow's send enters by the API's door.** `WorkflowPort::send::<A>` is generic over the
aggregate and the rules are written per aggregate, so the service routes a sent command by its
stored form: it encodes the typed command and reads it back through `CommerceCommand::decode`,
the route the API and the delay queue take too. The context is the one C#'s `CausedCommandBus`
builds: the message's correlation and tenant, its event id as the cause, the process manager as
a system actor under `AuthorizationMode::SystemActor`, and the step's key. A business refusal
comes back as `Sent::Rejected` and a write conflict as `PortError::Conflict`, for the workflow
to judge. Anything else fails the delivery.

**A missing aggregate fails the delivery.** C# loads the aggregate before its handler runs and
throws `AggregateNotFoundException`, which `TrySendAsync` does not catch. The Rust aggregates
answer a command for a stream with no events with the code `not_created`, and the service turns
that into `DispatchError::NotFound` with C#'s text, "Aggregate {id} was not found." A workflow's
send fails the delivery on it, so the relay tries again. The API will answer it with 404.

**A registry keeps one inventory per SKU.** `SkuRegistry::claim` is C#'s
`IInventorySkuRegistry.ClaimAsync`: a SKU and an inventory id bind to each other once per
tenant, the same pair claims again, and any other pair is refused with C#'s message. The
in-memory registry ships with the service. The PostgreSQL registry runs C#'s statements on
`write_side.inventory_sku_claims`, with C#'s backfill from the log on first use (migration
0029). A history that already binds one SKU to two inventories stops the registry with
`ConflictingHistory`, C#'s initialization exception, and the backfill keeps nothing it claimed.

**The registry's backfill reads the log inside its own transaction.** C# holds the state row
`FOR UPDATE` on one connection and reads the log on another. When first claims hold every
connection of a pool, each waiting on that row, the backfill waits for a connection that never
comes until the pool gives up: eight first claims on a pool of eight fail that way. The Rust
registry reads through `PostgresEventStore::read_all_on`, the event store's `read_all` on the
caller's connection, so a first claim holds one connection however many arrive together.

**The delay queue has three ports and one contract.** A reaction schedules and cancels through
`kernel::DelayQueue`. A worker drains `kernel::DueCommands`: `run_due(now, runner)` claims up to
100 due commands, oldest instant first, and runs each through a `kernel::RunDue`. A command that
runs is done. One that fails counts the attempt, is due again by `kernel::RetryPolicy::CSHARP`,
and after its tenth failure moves to quarantine. A claimed command is invisible to other workers
and to cancellation until its run ends, as `FOR UPDATE SKIP LOCKED` makes it in C#, and a batch
cut short leaves what it had not finished due again. `event_store_contract::verify_delay_queue`
holds every queue to these promises, with the jitter pinned so the backoff instants are exact.

**Delivering a stored event.** `Commerce::deliver` takes a `kernel::RelayedEvent`, the content of
an outbox row: the event, its metadata and its global position, and no stream id, which the
outbox does not store. It gives the event to every read model, then to order fulfillment under
the order's lock, then to the return workflow, which takes no lock because nothing it sends
continues an order's workflow. A shipment event names only its shipment, so the service reads
the shipment's order first, as C# does. The workflows name the lookup tables they ask
(`order_fulfillment::SKU_TO_INVENTORY_ID`, `returns::ORDER_ID_TO_PAYMENT_ID`), and the service
answers them from its read models.

**The relay and the delay queue live in `event-store-postgres`,** as in C#, where each engine's
outbox mechanics belong to its adapter. Both use the C# statements, batch sizes, retry curve,
attempt limit and quarantine tables, and both wake on the C# `LISTEN` channels with a 500 ms
idle poll. They hand work to ports the host implements: the relay a stored event, the delay
queue a due row. Jitter comes from the random bits of a version 4 UUID, which the build already
generates, rather than from another crate.

**The relay hands events to a bus, in one lane.** `kernel::EventBus::publish` is the port the
relay calls and C#'s `IMessageDispatcher`; `Commerce` implements it by delivering. A batch of
`PostgresOutboxRelay::relay_pending` is one transaction that first takes C#'s transaction-scoped
advisory lock, so one batch runs at a time across every Rust and C# worker, and a worker that
finds the lane taken offers nothing. Rows are selected `FOR UPDATE`, never `SKIP LOCKED`, and the
batch stops at the first event the bus refuses: the read models keep one checkpoint over the
whole log, so no event may overtake another. The refused event holds back everything after it
until it is taken, and a quarantined event keeps holding them back until an operator acts. A
batch that ends early rolls back, so the events it had offered are offered again, which the
read models' checkpoints and the workflows' keys absorb. The delay queue's batch is also one
transaction, with `FOR UPDATE SKIP LOCKED` because its commands have no order between them.

**A row a host refuses fails in its place.** Both queues read their rows with Rust's own
checks: a stream id that parses, a key that passes C#'s rules, a tenant that is not nil,
metadata that reads, a schema version and an attempt count that are not negative. A C# host
writes only values that pass. A row that holds one anyway, written by hand or by a writer this
host does not know, is taken and fails with the reason, so it backs off and reaches quarantine
where an operator reads why. A negative attempt count fails once: the failure counts from zero
and writes one, so the row backs off as after a first failure and then runs. A column of the
wrong type fails the whole batch instead, because the schema itself is not the one this host was
built for.

**The error a row keeps is its chain of messages.** `last_error`, and `final_error` in
quarantine, hold the error and each of its sources joined by colons. C# writes `ex.ToString()`,
which adds the exception's type and its stack trace. An operator reads the same causes in both;
a Rust row carries no stack, because Rust errors carry none. A source its wrapper already printed
is said once, because sqlx's errors and `std::io::Error` print their source in their own message.

**A blank step or reason is refused at the call.** Both queues return `kernel::BlankArgument`
before they touch a row, as C#'s queue throws from `ThrowIfNullOrWhiteSpace`: a schedule must
name its step, and a cancellation must name what it cancels and why.

**Wakeups are a hint, the idle poll is the guarantee.** `event_store_postgres::Wakeups`
subscribes to a channel and returns from `next` at the first notification since the last return
or after the idle interval, 500 ms for both queues in C#. The first subscription must succeed,
so a worker never starts without one. The subscription runs in a task of its own and wakes the
worker through a `tokio::sync::Notify`: sqlx's receive is not safe to drop while it reconnects,
and a `Notify` keeps one permit for a notification that arrives while the worker runs a batch,
as C#'s `TaskCompletionSource` does. A lost subscription is renewed every second while the idle
interval keeps the worker going.

**What C#'s processors log, the adapter logs.** A refused event or a failed command is a warning
with the attempt, the error and the next instant; a quarantine is an error, because work then
waits for an operator; a lost subscription is a warning. The adapter emits `tracing` events and
never installs a subscriber. The host decides where they go.

**An event no consumer reads passes the relay undecoded.** C# decodes every event before it
dispatches, so an event no registry knows fails the batch and, after ten attempts, blocks the
lane in quarantine. Rust decodes an event only in the consumers that read it, as the catch-up
driver does (ADR 0007), so an unknown event that nothing reads is marked sent. An event a
consumer reads and cannot decode fails, retries and quarantines as in C#.

**Timeouts go through the same claim.** The delay queue delivers a due timeout to the workflow
that scheduled it, under the order lock, after claiming the row's key with the C# fingerprint of
the timeout command, taken over the timeout written again in its stored form so a normalized
copy from `jsonb` fingerprints the same. A redelivered timeout that already completed does
nothing, and one whose key is bound to another request fails until the queue gives up on it.
The reaction names the event that scheduled the timeout as its cause, and the delay queue's
instant of delivery as its time.

**Two traces of a timeout differ from C#.** Nothing reads either.

- C# stamps the first workflow event written during a timeout with the timeout command's key and
  fingerprint, because its handler builds that event's metadata from the command context. The
  Rust repository stamps no key on any workflow event (ADR 0006); the timeout's key lives in the
  claim and the completion row.
- C# names a fresh random id as the cause of each command a timeout sends: the id of an envelope
  it never stores. Rust names the event that scheduled the timeout, which the delay queue row
  holds, so the trace stays connected.

**Ownership waits for the API.** C#'s Sales handlers refuse a signed-in user acting on another
customer's order unless one of the user's roles grants `ViewCustomer`. The roles reach the
command context with authentication, so the rule arrives with the JSON API host. Until then
`Commerce::dispatch` trusts the actor it is given, as the handler trusts the authorization mode
it is given. The API host brought it (ADR 0010): a dispatch for a signed-in user carries the
user's roles, and the order rules refuse such a user another customer's order once the order is
read, which the dispatch answers as unauthorized.

**Run one relay per database.** The relay marks an event sent once its own consumers have it. A
C# host and a Rust host sharing a database exclude each other through the relay's advisory lock,
so either may deliver any batch. That is safe only when both deliver to the same projections and
workflows: an event a Rust relay delivers never reaches a projection only C# has, such as the
customer summary, until that projection's next catch-up.

## Alternatives considered

**A Rust fingerprint of its own.** Simpler to build, and a retry that crosses editions would then
be refused as another request. A shared database makes crossing editions normal: a C# relay can
redeliver an event a Rust relay first delivered, and its workflow resends the same command under
the same key.

**Rules above the aggregates in the platform handler.** The rules name orders, shipments and
SKUs. The platform knows no domain (ADR 0003).

**A task-local lock owner, as C#'s `AsyncLocal`.** It would keep the port's signature smaller and
hide which commands run inside the lock. The explicit identity shows it at every send.

## Consequences

- A workflow's sends are now safe to repeat against a live pipeline, which is what lets the
  workflows run live.
- The fingerprint couples each command's stored form to the C# type it mirrors. Renaming a field
  changes the stored form and the fingerprint together, and the fixtures fail.
- A vertical writes a service crate: its commands' routing, its rules above the aggregates, and
  its delivery list.
- `event_store_contract::verify_delay_queue` holds the in-memory and the PostgreSQL queues to
  the same fourteen cases. The PostgreSQL checks add the rows C# writes, the quarantine C# keeps,
  the relay's lane, its barrier and its batch size, and the triggers that wake a worker.
- `crates/services/commerce/tests/flow.rs` runs an order's whole life in memory under a tenant
  other than the default: placement to completion, a payment window that closes, a shipment
  that never leaves, a customer's cancellation, a return, a redelivery of every event, and the
  locks, traces, keys and fingerprints along the way.
- `crates/services/commerce/tests/postgres.rs` runs the same service on PostgreSQL 16 with the
  shared migrations: C#'s SKU registry facts one for one, an order to completion through the
  relay and the delay queue, a redelivery of every event that changes nothing, a payment window
  that closes, and a timeout read back from `jsonb` that binds its key to the fingerprint C#
  computes.

## Amendment: a registry whose log is elsewhere (December 2026)

`PostgresSkuRegistry` takes the log it fills itself from as a parameter, `HistoricLog`. The default,
`SameDatabase`, reads on the registry's own transaction as above. `AnotherStore` reads through the
`EventStore` port, for a deployment whose events are in SQL Server (ADR 0014).
