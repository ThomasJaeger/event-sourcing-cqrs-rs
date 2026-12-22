# 0014. The SQL Server Event Store

## Status

Accepted (December 2026). Built in increment 11.

## Context

C# ships SQL Server as its second relational event store, beside PostgreSQL. Its adapter keeps the
event log, the outbox, the idempotency tables and the delay queue in SQL Server, under nine
migrations with a ledger of their own. SQL Server 2019 is the floor, because every text column
uses a UTF-8 collation, `Latin1_General_100_CI_AS_SC_UTF8`, which arrived in 2019. A C# host on
SQL Server keeps its read models, checkpoints, workflow lock and SKU registry in PostgreSQL, so it
runs on two databases. SQL Server has no LISTEN/NOTIFY, so C#'s workers poll.

Two things make this adapter more than a port of the PostgreSQL one. PostgreSQL's `jsonb` keeps a
value, so any JSON text that means the same thing reads back the same. SQL Server keeps the text
it is sent, so a row holds the bytes its writer sent, and the two editions agree on a row only
when they send the same bytes (ADR 0001). And the schema's text columns are `VARCHAR` in a UTF-8
collation while the database's own collation is not UTF-8, so the type a parameter travels as
decides whether a character survives and whether an index is sought.

## Decision

**tiberius 0.13 as the driver.** It speaks TDS from Rust without ODBC, runs on tokio through
`tokio-util`'s compat layer, does TLS through rustls and reads `DATETIMEOFFSET` through chrono.
Microsoft's `mssql-rs` 0.5 is not yet 1.0, links OpenSSL and turns on all of tokio. The `mssql`
fork of tiberius has churned through releases. tiberius's own `native-tls` feature links OpenSSL.
The adapter writes its T-SQL by hand, as the PostgreSQL adapter writes its SQL.

**C#'s statements and C#'s locks.** Each statement is C#'s `SqlServerEventStore`,
`SqlServerIdempotencyStore`, `SqlServerDelayQueue`, `SqlServerDelayQueueProcessor`,
`SqlServerOutboxProcessor` or health reader. An append takes the application lock
`esrcq_event_append` for its transaction and reads the stream's head in the same round trip,
inserts each event with `OUTPUT INSERTED.global_position`, and writes its outbox row in the same
transaction. A claim inserts under `UPDLOCK, HOLDLOCK`. The delay queue claims due rows under
`UPDLOCK, READPAST, ROWLOCK`. The relay takes the lane lock `event-store-outbox-dispatch` without
waiting, and both quarantines move a row with `DELETE ... OUTPUT ... INTO`. A Rust host and a C#
host can share one database because they take the same locks. The relay departs in two small
ways. It selects the row's `occurred_utc`, which the event it hands the bus carries. And it treats
an `sp_getapplock` answer other than a grant or a timeout as a failure, where C# reads every
negative answer as a busy lane and would stall without a word.

**Three rules for text.**

- Text binds as `NVARCHAR`, the type tiberius gives every Rust string. Into a UTF-8 `VARCHAR`
  column the server converts it without loss, which is why C# binds its JSON as `NVARCHAR`.
- A key column compared with a parameter is compared through
  `CONVERT(VARCHAR(8000), @P1 COLLATE Latin1_General_100_CI_AS_SC_UTF8)`. A bare `NVARCHAR`
  parameter makes the server convert the column, which turns the index seek into a scan. A bare
  `CONVERT` goes through the database's code page and loses what it cannot hold: a probe's
  `é 🚀 ж` came back as `� ?? ?`. With this form the plan seeks the index with no conversion of
  the column. The length is wider than any
  key column, so no value is cut short until it equals a stored one. C# binds identifiers as
  `VARCHAR(200)`, which SqlClient truncates and narrows to the code page before sending. Neither
  edition writes an identifier outside ASCII or longer than its column, so the two agree on every
  row either writes.
- A text column reads back exactly. tiberius does not announce UTF-8 support when it logs in, so
  the server sends a UTF-8 `VARCHAR` column as `NVARCHAR`, and `café 🚀 ж` reads back unchanged.

**The text C# writes.** Payloads, metadata and command payloads pass through
`kernel::as_system_text_json` before they are bound, so the stored bytes are the bytes
System.Text.Json writes under C#'s encoder. Every stored JSON document is ASCII, and a row reads
the same to both editions (ADR 0001, amendment).

**A pool that reuses a session only when told it ended cleanly.** tiberius leaves a session
mid-response when a command times out or the future driving it is dropped, and such a session
would answer the next command with the last one's tail. So a session that is dropped is closed,
and SQL Server rolls back its transaction and releases its locks when it ends. Only
`Session::release` returns a session to the pool, and the adapters call it after a commit or a
rollback they saw succeed. A session released after the pool closed is closed too, so a host that
stops leaves none behind. An idle session is pinged before reuse. Waiting for a free session and
opening a new one share the `Connect Timeout`, as they share it in SqlClient's `Open`. A cancelled
append therefore lands whole or not at all, as on PostgreSQL. Taking a session runs on the heap:
tiberius's sign-in is a future of about 19 KB, every async function above it would hold a copy,
and a debug build overflowed a two-megabyte thread that way.

**C#'s connection string.** A host takes the ADO.NET connection string C# takes. The reader
accepts SqlClient's keywords and synonyms for the server, database, sign-in, encryption,
certificate checks, timeouts and application name, with SqlClient's quoting. It refuses Windows
and Entra sign-in, a named instance, a protocol other than TCP and every other keyword SqlClient
knows, by name, because tiberius cannot honor them. It refuses an unknown keyword without
repeating it, so a password typed in the wrong place is never echoed, and no refusal carries a
value. Encryption is required unless the string turns it off, as SqlClient requires it.

**Migrations as C# runs them.** The nine files are copied byte for byte into `migrations/sqlserver`
and compiled into the binary. The runner keeps C#'s ledger: the same table, the name after
`NNNN_`, the lowercase hex SHA-256 of the file bytes, and C#'s session lock
`esrcq_migration_runner`. It splits each file on `GO` as C# does, applies each migration and its
ledger row in one transaction, and refuses an edited or back-filled migration in C#'s words. A
test compares the embedded list with the directory.

**ODBC's session options.** tiberius logs in as an ODBC client, so the server turns on
`ANSI_DEFAULTS`. An insert into the schema's persisted computed columns and filtered indexes needs
those options.

**Two databases and polling, as in C#.** On SQL Server a host keeps the event store, the outbox,
the idempotency tables and the delay queue in SQL Server, and its read models, checkpoints,
workflow lock and SKU registry in PostgreSQL. The schema has no trigger and the engine no
LISTEN/NOTIFY, so the workers poll the outbox and the delay queue every 500 ms, as C#'s do. A
worker migrates SQL Server first and PostgreSQL second, C#'s order. PostgreSQL's migrations are one
set, so they make an `event_store` schema there as well, and nothing writes to it.

**The provider is a setting.** `hosting` reads `EVENT_STORE_PROVIDER`, and `DatabaseConfig` holds
where the events are, PostgreSQL or SQL Server's settings, beside the read models' PostgreSQL. Each
host matches on it once and builds `PostgresAdapters` or `SqlServerAdapters`; everything after that
is the same code. `workers --status` reads its lanes the same way.

**The registry reads its history through the store port.** C#'s SKU registry fills itself from the
log on its first claim. On PostgreSQL this edition reads the log on the registry's own transaction
(ADR 0008), which it cannot do when the log is in another database. `PostgresSkuRegistry` is
generic over a `HistoricLog`: `SameDatabase` keeps that read, and `AnotherStore` reads through the
`EventStore` port, whose sessions nothing waiting on the registry holds.

**The status report on SQL Server.** `DispatchHealth` and `ScheduleHealth` move to the kernel,
where C# keeps them in `Domain.Abstractions`. `DispatchHealth` names its source, so the report
says `SQL Server outbox` on SQL Server, as C#'s does (ADR 0013, amendment).

**TLS on ring, installed as the process default.** tiberius builds its TLS on rustls's process
default provider and falls back to aws-lc-rs. Its `tokio-rustls` dependency turns on rustls's
`aws_lc_rs` feature, so aws-lc-rs is compiled beside the ring provider sqlx and the API's listener
name. With both compiled, rustls cannot choose a default by itself, and code that asks it for one
panics unless one is installed. sqlx asks when a URL says `sslmode=verify-ca`. The hosts install
ring as the process default before anything connects, so every connection runs on one provider
(ADR 0005, amendment).

## Consequences

- SQL authentication over TCP only: no Windows or Entra sign-in and no named instance. tiberius
  does not follow a redirect, so a deployment on Azure SQL uses the `Proxy` connection policy,
  not `Redirect`.
- A deployment that switches provider starts an empty log. Nothing copies events between stores.
- A session that fails or is cancelled is never reused. A command timeout costs a new session.
- Every host build that composes this adapter compiles aws-lc-rs from C sources.
- The edition has no snapshots, so the snapshots table of migration 0006 stays empty.
- Probes against SQL Server 2019 found what the rules above rest on. TLS sign-in worked, the nine
  migrations applied through the `GO` splitter, the lock-and-head batch and `OUTPUT INSERTED`
  answered, and `DATETIMEOFFSET` kept 100-nanosecond ticks. A duplicate key raised 2627 naming
  `uq_events_stream_version` or `uq_events_event_id`. An `NVARCHAR` comparison scanned where the
  converted one sought, and UTF-8 columns read back exactly.

## Verification

- `crates/platform/event-store-sqlserver/tests/` runs the shared contract and this adapter's own
  checks on SQL Server 2019, each on a fresh database. The contract crate boxes each case it runs,
  because a debug build kept every case's future on one stack.
- `tools/csharp-sqlserver-cross-check` runs C#'s adapter and this one against one SQL Server 2019,
  in seven checks. Either runner makes the schema and the ledger the other accepts, and two
  started at once apply each migration once. The 45 fixture events are the same rows from either
  writer, column for column, and each edition reads the other's. Both append to one stream at once
  and lose nothing. Each relay, delay queue and idempotency store works on what the other wrote.
  With the escaping of `as_system_text_json` taken out, the check of the rows failed.
- `crates/hosts/api/tests/exchanges.rs` replays the API's exchanges on SQL Server as on
  PostgreSQL, with the same answers. `tools/csharp-api-replay` with `--sqlserver` runs C#'s Api on
  its SQL Server provider against the same file and finds 280 matched and 68 explained. Four of the
  68 are answers C# changes with the store, over streams no append writes (ADR 0010, amendment).
- `crates/hosts/workers/tests/` drives a worker on SQL Server through an order's life, a timeout
  and a rebuild of the read models, and runs the binary from two empty databases to a clean stop.
- Both editions' built hosts ran on one SQL Server and one PostgreSQL. An order through C#'s Api
  completed under the Rust worker and one through the Rust API under C#'s worker, with the same
  events in both streams. A key either API had carried out replayed from the other. Forty orders
  completed with both workers and both APIs running at once, all with the same stream and none in
  quarantine. Both APIs answered seven queries with the same JSON, and both `--status` reports
  agreed.
