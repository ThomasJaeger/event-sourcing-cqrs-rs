# Plan

Each increment is a vertical slice that runs end to end and leaves every gate green. An
increment's section records what it set out to build; the code is where current state is read.

## Increment 1: the Order slice (built)

- **Kernel.** Ids and stream ids with tenancy, timestamps in the C# wire format, event metadata,
  stored records, the `Aggregate` and `EventCodec` contracts, the `EventStore` port and the append
  validation every adapter runs first.
- **Shared kernel.** `Money`, `Currency`, `Address`, and the shared input rules.
- **Sales.** The Order aggregate with eight commands, eight events, one upcaster, and eighteen
  named invariants.
- **Specification runner.** Executable Given-When-Then files with coverage checks (ADR 0004). The
  Order specification has 99 scenarios.
- **Event stores.** In-memory and PostgreSQL adapters, both passing the shared contract suite. The
  PostgreSQL adapter writes the outbox row in the append transaction.
- **Migrations.** A runner that keeps the C# ledger. Checked in both directions against the C#
  migration CLI.
- **Application.** The generic command handler: load, decide, stamp metadata with the causation
  chain, append.
- **Wire compatibility.** Fixtures generated from the C# types, decoded and re-encoded exactly.

## Increment 2: the rest of the domain model (built)

The recipe's first trial (`docs/recipe.md`): the four remaining aggregates of the C# domain,
specified from the C# code and tests, replayed against C#, then built by one agent per context
from the specifications alone.

- **Fulfillment.** Inventory, with four commands, four events and eleven invariants, and
  Shipment, with four commands, four events and ten.
- **Billing.** Payment, with four commands, four events and nine invariants.
- **Access.** UserRoles, with two commands, two events and four invariants. It has no creation
  event of its own: the first role assigned opens the record.
- **Specification replay.** `tools/csharp-scenario-replay` runs every specification against the
  C# aggregates. All 264 scenarios agree with C# or differ in a way ADR 0001 records.
- **Runner.** Recorded events compare by their stored text as well as their value, so a decision
  that changes a decimal's scale fails (ADR 0004).
- **Wire compatibility.** Each aggregate's fixtures, and its stream prefix checked against the
  stream ids C# builds.

## Increment 3: workflows (built)

The recipe's step 2 for policies: the two C# process managers, specified from the C# handlers and
their tests, replayed against C#, then built by one agent per workflow from the specifications.

- **Process-manager platform.** The `ProcessManager` trait and the `WorkflowPort` every reaction
  runs against, `Process<P>`, idempotency keys, and the repository over the event store's
  process-manager path, which writes no outbox row and never shows in `read_all` (ADR 0006).
- **Workflow specifications.** Given a world, one delivered event or timeout, and every effect in
  order: sends, schedules, cancels and saves (ADR 0004, amendment). The C# replay runs them
  against the C# handlers.
- **Order fulfillment.** 87 scenarios across 26 rules: the four compensation branches as two
  routines, recovery of reservations a crash left unsaved, and the payment and dispatch timeouts.
- **Returns.** 25 scenarios across 10 rules: restock every line, then void, or stop at Stuck.
- **Wire compatibility.** The 19 process-manager events and both stream prefixes, against fixtures
  generated from the C# types.
- **Verification.** All 376 scenarios across the seven files agree with C# or differ as ADR 0001
  records. Mutation testing caught 41 of 42 mutations of order fulfillment and 31 of 31 of
  returns; the survivor is an equivalence `specs/workflows/model.md` explains (hotspot 12).

## Increment 4: the read side (built)

The three projections the rest of the system needs first: the order list a host will serve, and
the two lookups the workflows read. Specified from the C# projections and their tests, replayed
against the C# projections in PostgreSQL, then built from the specifications.

- **Projection platform.** A projection is a pure function from one handled event to one change.
  The store locks the checkpoint, skips an event at or below it, writes the change and advances
  the checkpoint in one transaction, with the C# statements (ADR 0007). An in-memory store, a
  PostgreSQL store, the catch-up driver over `read_all`, and change notifications in the C#
  envelope on the C# channel, checked against a fixture from the C# publisher.
- **Read-model specifications.** Given stored events at positions, expect the checkpoint, every
  row of every table in PostgreSQL's text, and the notification (ADR 0004, amendment). Each crate
  runs its file in memory and against PostgreSQL 16, and the C# replay runs it against the C#
  projections.
- **Order list.** 46 scenarios across 13 rules: order rows and the shipment records a return
  finds its order through, what the columns do to a value (an amount rounded to four places or
  refused, an instant kept to the microsecond, .NET's first and last instants stored as the
  infinities Npgsql writes), tenancy, and which changes tell which customer.
- **Lookups.** `sku_to_inventory_id`, 10 scenarios across 6 rules, and `order_id_to_payment_id`,
  7 across 5. The first mapping wins, and each crate holds the query a workflow will make:
  `inventory_for` and `payment_for`. `inventory_for` refuses a blank SKU before it queries, as
  C# does.
- **Verification.** All 439 scenarios across the ten files agree with C# or differ as ADR 0001
  records, and the replay flagged each of 36 deliberately wrong read-model expectations. Mutation
  testing caught all 49 mutations of the three crates. Two were caught only after a change they
  forced: distinct payload and delivery times in the order list's scenarios, and a test cluster
  whose default collation does not sort by byte (ADR 0007). An independent review's fixes added
  23 more, all caught, among them the encoding of .NET's endpoint instants (ADR 0004,
  amendment).

## Increment 5: live workflows (built)

The five mechanisms C# runs its workflows and read models on, built so a Rust host can run beside
C#'s hosts on one database (ADR 0008).

- **The command pipeline.** A keyed command is fingerprinted with C#'s request fingerprint,
  claimed in `event_store.command_intents`, and decided; its events carry the key and the
  fingerprint as C#'s receipt. A retry finds the receipt or the completion row and does nothing
  twice, and another request under the same key is refused.
- **A service crate.** `commerce` routes every command to its aggregate and runs the rules C#
  keeps above the aggregates: a system actor's cancel of a cancelled order succeeds quietly, an
  order whose shipment has left cannot be cancelled, a cancelled order refuses payment and
  shipment commands, and a SKU has one inventory per tenant through C#'s registry. Commands that
  name an order run under C#'s per-order advisory lock, and a workflow's sends run inside the lock
  its reaction holds.
- **The relay and the delay queue.** In `event-store-postgres`, as in C#: one ordered lane under
  C#'s advisory lock, full-jitter backoff, quarantine after ten attempts, `LISTEN` wakeups with
  an idle poll. The delay queue passes one contract of fourteen cases in memory and on
  PostgreSQL.
- **Delivery.** A stored event reaches every projection and then every workflow, and a due
  timeout runs through the same claim as a command.
- **Verification.** An order's whole life in memory under a tenant other than the default, and
  on PostgreSQL through the relay and the delay queue, with a redelivery of every event that
  changes nothing.

## Increment 6: the Workers host (built)

The process that runs increment 5 against a real database for as long as the system is up (ADR
0009).

- **The worker.** `crates/hosts/workers`, a library and a binary. It reads C#'s keys, connection
  strings as URLs, migrates, catches the read models up, then relays the outbox and runs the delay
  queue until SIGINT or SIGTERM, with C#'s exit codes. TLS to the database whenever it offers it,
  as Npgsql's default does.
- **The bootstrap administrator.** Granted the Admin role through `AssignRole` before the
  catch-up, once across restarts and across workers that start together, and refused at startup
  when its key is not a Guid (ADR 0009, amendment).
- **Verification.** The worker drives an order to completion beside an API on PostgreSQL 16, and
  the binary's tests cover each refused setting, the exit codes, both signals and TLS to the
  database. Mutation testing caught all 17 mutations of the bootstrap grant and its setting. A
  review then found a URN in capital letters read as an id; the length check that now refuses it
  was mutated 6 ways, all caught.

## Increment 7: the API host (built)

The door through which a signed-in user's commands, and the order list's query, reach the
service (ADR 0010).

- **The host.** `crates/hosts/api`: C#'s `GET` and `POST` on `/commands` and `/queries`, the Web
  host's signed forwarded identity, C#'s checks in C#'s order, and C#'s answers. It serves the
  fourteen commands a user sends and the order list.
- **Authorization.** C#'s 25 permissions as data in `commerce::authorization`, checked against a
  fixture generated from C#'s policy. Roles come from a new read model, `current-roles`, 17
  scenarios replayed against C#'s projection. The ownership rule ADR 0008 left to this host is in.
- **The exchanges.** `specs/api/exchanges.json`, 28 scenarios under 12 rules and 146 checks, run
  through the router on PostgreSQL 16 and against C#'s Api by `tools/csharp-api-replay`: 117
  matched and 29 explained.
- **Its own server loop.** Kestrel's head checks and limits in front of the router, a header and
  a body deadline, a stop that drains, and TLS when the listen URL says https.
- **Verification.** Mutation testing caught all 7 mutations of the TLS listener.
  `tools/csharp-head-probe` sends 231 heads to C#'s Api on Kestrel and to this host, and fails
  on a head this host takes further than Kestrel that ADR 0010 does not record. It found heads
  the first head checks carried out and Kestrel refused. A review then found the probe counting
  only a 2xx as a head let through, and sending none of the heads hyper shortens before the
  checks see them; it now finds ten such heads, of three kinds, all recorded. The rewritten
  checks were mutated 25 ways, all caught, one only once its test sent the longest head Kestrel
  accepts in two pieces.

## Increment 8: the rest of the read side (built)

The four C# read models not yet ported and the six queries C#'s Api serves over them (ADR 0011).
Each read model is specified from C# and replayed against it, as increment 4's were, and each
query joins the exchanges.

- **Inventory dashboard (built).** 38 scenarios across 14 rules: C#'s statements, including what
  they do with events the Inventory aggregate never records, and an `INTEGER` column's refusal
  of a sum outside 32 bits, now a platform rule. `GetAllInventoryDashboard` lists a tenant's SKUs
  in the order of the database's collation, as C#'s does, and `GetInventoryDashboardBySku` finds
  one. Both require `ViewInventory`. The C# replay agrees on all 38; mutation testing caught all
  24 mutations of the crate and all 8 of its wiring.
- **Customer summary (built).** 35 scenarios across 12 rules: a placement counts its order and
  adds its total, a cancellation nets out the order's private record, and the lifetime value
  keeps 24 integer digits in a `NUMERIC(28,4)` column, now a platform rule beside
  `NUMERIC(18,4)`. Of one order placed for two customers, a cancellation nets out the lowest
  customer's record first, where C# takes whatever PostgreSQL returns. `GetCustomerSummary`
  requires `ViewCustomer`, so a customer cannot read even their own. The C# replay agrees on
  all 35; mutation testing caught all 29 mutations of the crate and all 14 of its wiring.
- **Order throughput (built).** 32 scenarios across 9 rules: each order event counts in the
  whole second it occurred in, prunes its tenant's buckets older than five minutes, and tells the
  metrics page. An event in the first five minutes of year one fails, as C#'s window arithmetic
  throws there, so the kernel's `Timestamp` gains `minus` and the column rules gain
  `ColumnError::Instant`. `GetOrderThroughput` requires `ViewOrderThroughput`, which only Admin
  holds. The C# replay agrees on all 32; mutation testing caught all 28 mutations of the crate
  and all 14 of its wiring.
- **Order detail (built).** 73 scenarios across 16 rules: the header, the lines, the timeline and
  the two private records through which a shipment's and a payment's events find their order,
  each change scoped to its tenant, and a timeline payload as the codec writes the event today,
  in a `JSONB` column with its own platform rule. `GetOrderDetail` requires `ViewOrder` and hides
  another customer's order. The C# replay agrees on all 73; mutation testing caught all 48
  mutations of the crate and its wiring, five only after six scenarios and two ordering tests
  were written for them, and the replay flagged all 32 wrong expectations written into the file.
- **Order history (built).** `GetOrderHistory` rebuilds the order from its own stream, one step
  per event, through a bounded window the kernel's `EventStore` port gains for it, as C#'s
  `OrderHistoryReader` does. It answers C#'s two refusals, a stream too long and one that cannot
  be rebuilt, and checks a customer's ownership on the first event alone. Mutation testing caught
  all 41 mutations of the history.
- **Verification.** All 634 scenarios across the fifteen files agree with C# or differ as ADR
  0001 records. The exchanges hold 56 scenarios under 18 rules and 276 checks: 226 matched by C#
  and 50 explained, among them the four answers an outside review found unrecorded, and the
  rows no projection writes (ADR 0011).

## Increment 9: live updates (built)

C#'s Web host asks its API whether a signed-in user may follow a page's changes before it joins
the user to them, at `POST /subscriptions/authorize` (ADR 0012). The projections already
published C#'s change notifications, so the route was all that was missing.

- **The route (built).** C#'s request and answer, its four kinds of resource, and its decisions:
  the permission a read of the resource requires, then, for a customer, ownership of the order or
  the customer's own orders. A denial looks the same whether the resource is not the asker's or
  does not exist, and an allowed answer carries the asker's tenant. The request is read under
  the stricter-reader rule, and an id in its hyphenated form alone, through a function the
  kernel gains for it.
- **The exchanges (built).** Ten scenarios under two rules, with the route's paths, methods and
  unreadable rows beside the other routes': 66 scenarios under 20 rules and 346 checks in all,
  283 matched by C# and 63 explained.
- **Verification.** C#'s Web host, driven by headless Chromium in front of this API and the Rust
  workers, kept the order page, My orders, the inventory page and the throughput page live: each
  showed a change made behind its back without a reload. With the check refused, the order page
  armed as not live and kept showing the draft. Mutation testing caught all 24 mutations of the
  decisions, the route, the answer and the kernel's Guid reading, three only after a service
  test in a second tenant and a scenario with an owner who may not view orders were written for
  them.

## Increment 10: the worker status report (built)

`workers --status`, the check C#'s operators run against a worker: what the outbox, the delay
queue and the read models have left to do, as one line of JSON and an exit code a monitor acts on
(ADR 0013).

- **The reads (built).** C#'s three statements, each beside its table: the outbox's head and
  quarantine, the overdue commands and the delay queue's quarantine, and every checkpoint. They
  run on one connection, tried once, so a refused connection fails at once, as Npgsql's does.
- **The report (built).** C#'s rules and C#'s text, down to `WorkerHealth`'s member order and
  .NET's formats for an instant and a span. Only the observation differs in form: this edition's
  clock counts microseconds, so the observation carries at most six fraction digits and an age
  measured to it ends in 0. The threshold is C#'s setting, refused at startup in both modes when
  it is not a positive whole number of seconds. Exit 0 for Idle or Processing, 2 for attention, 1
  for a failed check, 78 for a refused setting and 64 for another argument.
- **The specification (built).** `specs/workers/status.scenarios.json`, 16 scenarios under 8
  rules, which `tools/csharp-scenario-replay` replays through C#'s own readers in a report mode
  of its own.
- **Verification.** The replay agrees on all 16 and flagged each of eight wrong copies of the
  file. C#'s built `Workers --status` and this binary, run against one database, printed the same
  bytes on four states once each one's observation, and the age measured to it, were set aside.
  They differed only where ADR 0013 records it: a malformed threshold, the usage line's name, a
  signal mid-check and a report nobody reads. Mutation testing caught all 44 mutations, one
  only after a test on a paused clock let a check run out its thirty seconds.

## Increment 11: the SQL Server event store (built)

C#'s second relational event store, so a Rust host runs on SQL Server as C#'s hosts do and shares
the database with them (ADR 0014).

- **C#'s bytes.** `kernel::as_system_text_json` writes JSON as System.Text.Json does under C#'s
  encoder, pinned against a C#-generated fixture of every kind of character, and every domain and
  workflow wire test compares C#'s fixtures byte for byte (ADR 0001, amendment).
- **The adapter.** `event-store-sqlserver` holds C#'s nine SQL Server migrations byte for byte under
  C#'s ledger, the connection-string reader, a pool that reuses a session only after a clean end,
  the event store, the idempotency store, the delay queue, the outbox relay and both health reads.
  It passes the shared contract on SQL Server 2019.
- **Composition.** `EVENT_STORE_PROVIDER=SqlServer` runs both hosts on SQL Server with their read
  models in PostgreSQL, C#'s split. The worker migrates both databases, polls both lanes at C#'s
  interval and reports status from SQL Server.
- **Ring as the process default.** Every host installs it before anything connects, which also
  keeps sqlx's `sslmode=verify-ca` from failing in a workspace build (ADR 0005, amendment).
- **Verification.** `tools/csharp-sqlserver-cross-check` passes its seven checks, both editions'
  adapters on one server. The API's 348 checks pass on SQL Server, and
  `tools/csharp-api-replay --sqlserver` finds C#'s Api agreeing on 280 and explained on 68. Both
  editions' built hosts completed 42 orders on one SQL Server. An outside review found no defect to
  fix. Of 82 mutations, 73 were caught, three change nothing a caller can see, and six were caught
  only after tests were written for them: the claim's `READPAST` and the connect timeout's bound,
  the delay payload's text, the encryption and trust settings, and the constraint that stands
  behind the append lock.

## Increment 12: the KurrentDB event store (built)

C#'s specialized event store, where the log itself delivers the events (ADR 0015).

- **The adapter.** `event-store-kurrent` holds the connection-string reader, a client that is
  replaced when it is lost, the event store, the catch-up subscription and the dispatch lane's
  health read. It passes the shared contract on KurrentDB 26.0.2 and writes C#'s records.
- **The feed.** `kernel::DispatchCheckpoint` is the port for a feed that keeps no outbox, and
  `PostgresDispatchCheckpoint` keeps it in C#'s row, so either edition's worker goes on from where
  the other stopped.
- **Composition.** `SeparateLogAdapters` puts a store of events alone beside the PostgreSQL
  companions. `EVENT_STORE_PROVIDER=Kurrent` runs both hosts on it.
- **Verification.** `tools/csharp-kurrent-cross-check` passes its six checks. The API's 341 checks
  that KurrentDB can hold pass, and `tools/csharp-api-replay --kurrent` finds C#'s Api agreeing on
  277 and explained on 64. Both editions' built hosts completed 42 orders on one node and one
  PostgreSQL. Of 82 mutations, 78 were caught, some only after a test was written or sharpened for
  them. The worst of those let a read that broke off pass for a whole history. The other four change
  nothing a node of this version can show: three belong to the guard against two events at one
  position, and one reads the other of a record's two positions, which are equal.

## Increment 13: the DynamoDB event store (built)

C#'s managed-cloud event store, the last of its four (ADR 0016).

- **The adapter.** `event-store-dynamodb` holds the two settings, the maker of C#'s table, the event
  store, the dispatch the table's stream wakes and the dispatch lane's health read. It passes the shared
  contract on LocalStack 4.14.0, C#'s pin, and writes C#'s rows.
- **Reads beside a commit.** A query may see part of a transaction that is committing, so a read that
  meets a gap is made again, and the dispatch never records a position past one.
- **A stream that misses a version decides nothing**, on any store. An outside review of this increment
  found that a command could be decided on one, and `kernel::whole_stream` now refuses it.
- **Composition.** `EVENT_STORE_PROVIDER=DynamoDb` runs both hosts on it, over the same
  `SeparateLogAdapters` as KurrentDB. The status report gains C#'s `Unknown` and exit code 3.
- **Verification.** `tools/csharp-dynamodb-cross-check` passes its six checks. The API's 348 checks pass
  on DynamoDB, and `tools/csharp-api-replay --dynamodb` finds C#'s Api agreeing on 280 and explained on
  68. Both editions' built hosts completed 42 orders on one LocalStack and one PostgreSQL. Of 101
  mutations, 100 were caught, 14 of them only after a test was written for them, and the last only
  frees memory. All six of the check for a missing version were caught, one after its test was moved to
  a step where nothing else would have refused. A second outside review found nothing wrong in that check,
  and one exchange that promised more than it looked at, which it now looks at.

## Next, in order

1. **A second vertical through `docs/recipe.md`**, from a fresh event storming, to show the
   platform crates carry a domain they were not written for. The e-commerce port is the recipe's
   first trial; this one waits for a workshop's output.

## Known constraints

- **Migrations are the C# schema.** All 32 files are copied byte for byte, read models included,
  because the database is shared with C# (ADR 0001). A second vertical in the same database would
  need the platform tables separated from the Sales read models first.
- **DynamoDB is proven on LocalStack.** No suite in either edition runs against AWS, so the reads beside a
  commit rest on AWS's description of its isolation and on tests that take a row away and put it back
  (ADR 0016).
- **C#'s bounded history reader fails on three malformed streams.** On every store but PostgreSQL,
  C# answers 500 or a different refusal for a history no append could have written. This edition
  gives its PostgreSQL answers on every store (ADR 0010, amendment). The fix belongs in C#.
- **C#'s DynamoDB reads do not look for gaps.** By AWS's description a C# dispatch could skip an event of an
  append that was committing while it read. No run has shown it. The fix belongs in C# (ADR 0016).
- **The KurrentDB client.** A client that is replaced leaves a task behind until the process ends,
  and a subscription the server ended without an error would hold its worker for good
  (ADR 0015).
- **SQL Server sign-in.** SQL authentication over TCP only: no Windows or Entra sign-in, no named
  instance, and no Azure SQL redirect, so Azure SQL needs its `Proxy` connection policy
  (ADR 0014).
- **Chunked bodies are not compared with Kestrel.** The head probe stops at the head, and a
  signed request reaches the body only with a database behind both hosts. C#'s Web host sends
  well-formed bodies; a client that sends a malformed chunked one meets hyper's decoder, which
  no test compares with Kestrel's.
- **No admin console.** C#'s `AdminConsole` runs against the shared database, so a deployment
  that needs it runs C#'s beside the Rust hosts.
- **No post-quantum key exchange.** TLS runs on `ring`, which rustls deprecated for lacking it
  (ADR 0005, amendment for the API host).
