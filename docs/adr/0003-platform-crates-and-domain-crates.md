# 0003. Platform Crates and Domain Crates

## Status

Accepted (December 2026)

## Context

This repository is meant to be a target: once a domain is understood through event storming, its
model is implemented on these patterns by people and agents following `docs/recipe.md`. That only
works if the part that varies by industry is small, clearly fenced, and cannot weaken the part
that does not vary.

## Decision

The workspace has six kinds of crates. The third, workflow crates, arrived with the first
process managers, the fourth, read-model crates, with the first projections, the fifth, service
crates, with the live workflows, and the sixth, host crates, with the Workers host (amendments
below).

**Platform crates** live under `crates/platform/` and know no domain:

| Crate | Holds |
| --- | --- |
| `kernel` | ids, timestamps, metadata, stored records, the `Aggregate` and `EventCodec` contracts, the `EventStore` port and its append validation, the idempotency, workflow lock, delay queue and dispatch checkpoint ports, and the retry policy the outbox and the delay queue share (ADR 0008) |
| `scenarios` | the runner for executable specifications, of aggregates and of workflows |
| `process-manager` | the `ProcessManager` contract, the `WorkflowPort` its reactions run against, idempotency keys, and the repository for a process manager's own stream (ADR 0006) |
| `projection` | the `Projection` contract, the `ProjectionStore` that owns the checkpoint rule, the in-memory store, the catch-up driver, and the column rules in-memory tables share with PostgreSQL (ADR 0007) |
| `projection-postgres` | the PostgreSQL `ProjectionStore`: a read model's change and its checkpoint, in one transaction (ADR 0007), and the checkpoint of a feed that keeps no outbox (ADR 0015); it re-exports `Timestamptz` for the read models' SQL |
| `event-store-memory` | the in-memory event store, idempotency store, workflow lock and delay queue, for tests and demos |
| `event-store-contract` | the cases every adapter's event store, idempotency store, workflow lock and delay queue pass |
| `event-store-postgres` | the PostgreSQL adapter, the migration runner, and `Timestamptz`, the encoding of the shared schema's instant columns (ADR 0001) |
| `event-store-sqlserver` | the SQL Server adapter, its connection-string reader and session pool, and the migration runner over C#'s SQL Server ledger (ADR 0014) |
| `event-store-kurrent` | the KurrentDB adapter, its connection-string reader, the client it replaces when one is lost, and the subscription that delivers the log (ADR 0015) |
| `event-store-dynamodb` | the DynamoDB adapter, the maker of its table, and the dispatch the table's stream wakes (ADR 0016) |
| `postgres-testing` | a migrated PostgreSQL 16 in a container, for integration tests; only ever a dev-dependency |
| `sqlserver-testing` | a migrated SQL Server 2019 beside a migrated PostgreSQL 16, the two databases a host on SQL Server runs on; only ever a dev-dependency |
| `kurrent-testing` | a KurrentDB node alone or beside a migrated PostgreSQL 16; only ever a dev-dependency |
| `dynamodb-testing` | LocalStack's DynamoDB alone or beside a migrated PostgreSQL 16, and its tables' rows as they are; only ever a dev-dependency |
| `csharp-peer` | the calls every adapter's peer example answers for the C# cross-checks; only ever a dev-dependency |
| `application` | the generic command handler, the C# request fingerprint, and the hooks a service's rules run at (ADR 0008) |
| `hosting` | what every host does around its work: the database settings C#'s hosts read and their refusals, the check that a set value is Unicode, `EX_CONFIG`, the log a `main` starts, and the stop on SIGINT or SIGTERM (ADR 0010) |
| `process-testing` | a host's binary run as an operator runs it, its log read line by line, for process tests; only ever a dev-dependency |

**Domain crates** live under `crates/domain/` and are written per vertical: one crate per bounded
context (`sales`), plus a shared kernel for value objects two contexts agree on (`shared-kernel`).
A domain crate depends on `kernel` and its own shared kernel. It never depends on an adapter, on
`sqlx`, or on an async runtime.

**Workflow crates** live under `crates/workflows/`, one per process manager. A workflow crate
depends on `kernel`, `process-manager`, `shared-kernel`, the domain crates whose events it reacts
to and whose commands it sends, and the value crates. Like a domain crate, it performs no I/O of
its own: its reactions reach the world only through the port they are given.

**Read-model crates** live under `crates/read-models/`, one per projection. A read-model crate
depends on `kernel`, `projection`, `projection-postgres`, `sqlx`, and the domain crates whose
events it reads. It holds the projection, its rows, its tables in memory and in SQL, and the
queries other crates make of it (ADR 0007). Its projection performs no I/O. Its SQL does, and
that SQL is the read model's contract with every reader of its tables.

A change to a platform crate needs an ADR. A change to a domain, workflow or read-model crate
needs a passing specification.

## Consequences

- A new vertical adds domain crates and specifications. It reuses every platform crate unchanged.
  In this slice the platform is about 3,250 lines and the Order aggregate is 883.
- An agent working on a domain crate cannot break another context's guarantees by editing shared
  infrastructure. The instructions in `CLAUDE.md` put platform crates out of bounds for that work.
- The PostgreSQL migrations are still the C# implementation's full schema, read models included,
  because the database is shared with C# (ADR 0001). Separating platform tables from a vertical's
  read-model tables is open work, recorded in `docs/PLAN.md`.

## Amendment: workflow crates (December 2026)

A process manager depends on the domain crates whose events it reads and whose commands it sends,
so it cannot live in any one of them without that context importing the others. Order
fulfillment touches Sales, Billing and Fulfillment. Workflow crates sit above the domain crates
for that reason, and no domain crate depends on one. The `process-manager` platform crate joined
the table above with them (ADR 0006).

## Amendment: read-model crates (December 2026)

A read model is a projection and the tables it writes, and every reader depends on those tables'
shapes. The SQL therefore lives with the projection, not in an adapter crate shared by all read
models, where a change to one read model's columns would sit beside every other's. That makes a
read-model crate the first crate outside the platform to depend on `sqlx`, and it is why read
models are a kind of their own: a domain or workflow crate still never depends on `sqlx`, and
neither depends on a read-model crate. A workflow reads a lookup through its `WorkflowPort`,
which a host implements with the read-model crate's queries. The `projection`,
`projection-postgres` and `postgres-testing` platform crates joined the table above with them
(ADR 0007).

## Amendment: service crates (December 2026)

Some rules need more than one aggregate, and running the workflows needs every crate of a
vertical at once: the command catalog routes to every aggregate, the order lock wraps commands of
three contexts, and delivering a stored event reaches every read model and every workflow. None
of that fits a domain, workflow or read-model crate without one of them importing the others.
A vertical's **service crate** lives under `crates/services/` and is the one crate that depends
on all of them. `commerce` holds the command catalog, the rules above the aggregates, the order
lock, the bundle of adapters the service runs on, the `WorkflowPort` its workflows react
through, and the delivery of stored events and due timeouts (ADR 0008). Hosts depend on it, and
no other crate does. It depends on `event-store-memory` as a normal dependency, so the
in-memory set of adapters a test or a demo runs on ships with it.

## Amendment: host crates (December 2026)

A host is a process an operator runs. It reads its settings and refuses a bad one, owns its
sockets and its signals, and turns how it stopped into an exit code. None of that belongs in a
service crate, which tests drive in memory. A **host crate** lives under `crates/hosts/` and holds
a library with the whole host and a binary that runs it, so tests drive the library with a clock
and a stop of their own and run the binary for its exit codes and its signals. `workers` (ADR
0009) and `api` (ADR 0010) are the first two. A host depends on its vertical's service crate,
on the domain crates whose commands it names, and on the platform. No crate depends on a host.

What both hosts share moved into two platform crates, which joined the table above with them.
`hosting` reads the database keys, starts the log and hears the signal to stop, so one
deployment's settings mean the same to every host. `process-testing` runs a host's binary for the
process tests every host has.

A change to a host crate needs its tests: the library's and the binary's.

## Amendment: a bounded read of a stream (December 2026)

The kernel's `EventStore` port gains `read_stream_window`, which reads at most the first `n`
events of a stream in version order, and `StreamWindow`, which holds them and says whether more
follow. An order's history reads its stream through it, so a query never loads an unbounded
stream (ADR 0011). Every adapter implements it, the in-memory store and PostgreSQL's alike, and
`event-store-contract` gains two cases that hold each to it: windows of 0, 2, 3, 500 and
`u32::MAX` events over a stream of three, and windows over a stream that does not exist.

## Amendment: a Guid read from a string (December 2026)

`kernel::codec::parse_hyphenated` reads text as a Guid in its 36-character hyphenated form alone,
in either case. It is the rule `kernel::hyphenated` already read a command's Guids by, taken out
into a function so the subscription check reads an id that arrives inside a string by the same
rule (ADR 0012). The adapter's visitor calls it, so a command reads as it did, and
`kernel/tests/command_body.rs` holds both to the rule.

## Amendment: the dispatch checkpoint (December 2026)

The kernel gains `DispatchCheckpoint`, the port a subscription keeps its place in the log through
(ADR 0015). A relational store needs none, because its outbox rows say what was delivered. An event
store that holds events alone does, and its place lives in another database. The adapter that reads
the log therefore depends on the port and not on PostgreSQL. `projection-postgres` implements it,
because the row sits in the table it already keeps the projections' checkpoints in.

## Amendment: a whole stream (December 2026)

The kernel gains `whole_stream` and `ReadError::MissingVersion`. A stream read from its start is
refused when its versions do not run from one without a gap. The command handler, the process-manager
repository and the workflows' port read through it, so no state is rebuilt from a history that lost an
event (ADR 0016). The port's own reads do not refuse one, because an order's history has to say what is
wrong with a broken stream.
