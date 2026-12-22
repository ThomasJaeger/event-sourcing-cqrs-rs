# Event Sourcing & CQRS: Rust Implementation

[![CI](https://github.com/ThomasJaeger/event-sourcing-cqrs-rs/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/ThomasJaeger/event-sourcing-cqrs-rs/actions/workflows/ci.yml)

A Rust implementation of the reference architecture from
[*Event Sourcing & CQRS: A Comprehensive and Practical Guide to Deeper Insights in Your Software
Solutions*](https://legacytomodern.com/event-sourcing-cqrs-book) by Thomas Jaeger. The
[C# reference implementation](https://github.com/ThomasJaeger/event-sourcing-cqrs) is the
original. This one follows the same patterns, writes the same event JSON, and runs on the same
PostgreSQL and SQL Server schemas, the same KurrentDB streams and the same DynamoDB table, so the
two can share a database.

It is also meant as a target. Once event storming has uncovered a domain's events, commands,
invariants and policies, [`docs/recipe.md`](docs/recipe.md) takes that model to running code on
these patterns, with agents doing most of the implementation inside automated gates.

## Status

Thirteen increments are built: the **Order vertical slice**, the **rest of the domain model**, the
**workflows**, the **read side**, **live workflows**, the **Workers host**, the **API host**, the
**rest of the read side**, **live updates**, the **worker status report**, and the **SQL Server**,
**KurrentDB** and **DynamoDB event stores**. The order vertical runs end to end: a user's command
enters through the API, the worker delivers what it stored, the workflows react, and the order list
and the order's detail show the result while the user watches.

- Five aggregates in four bounded contexts: Order (Sales), Inventory and Shipment (Fulfillment),
  Payment (Billing), and UserRoles (Access).
- Each specified by executable scenarios: 264 of them across 52 named invariants. Every scenario
  is replayed against the C# aggregates, and all of them agree with C# or differ in a way
  [ADR 0001](docs/adr/0001-shared-wire-contract-with-the-csharp-implementation.md) records.
- In-memory, PostgreSQL, SQL Server, KurrentDB and DynamoDB event stores passing one shared contract,
  with a setting to choose among the durable four. The two relational stores write the outbox row in the
  append transaction ([ADR 0014](docs/adr/0014-the-sql-server-event-store.md)). KurrentDB keeps the
  events alone, and a subscription delivers them
  ([ADR 0015](docs/adr/0015-the-kurrentdb-event-store.md)). DynamoDB keeps them in one table, whose
  change stream wakes the delivery ([ADR 0016](docs/adr/0016-the-dynamodb-event-store.md)).
- A migration runner for each relational store that keeps the C# ledger. Each implementation accepts a database the
  other migrated.
- A generic command handler that loads, decides, stamps metadata and appends.
- Wire-format tests against fixtures generated from the C# types, stream ids included.
- Two process managers: order fulfillment, with its four compensation branches and two timeouts,
  and returns. Each runs on its own event-sourced stream through a port that holds everything a
  reaction touches, and each is specified by scenarios that list every effect in order: 112 of
  them, all replayed against the C# handlers ([ADR 0006](docs/adr/0006-process-managers-as-reactions-over-a-port.md)).
- Eight read models: the order list, the order detail, the inventory dashboard, the customer
  summary, the order throughput meter, the two lookups the workflows read, and the roles each
  user holds, which the API authorizes by. Each is a pure projection over a checkpointed store
  that writes the shared C# tables and publishes the C# change notifications. Each is specified
  by scenarios that list every row afterwards: 258 of them, run in memory, against PostgreSQL,
  and against the C# projections
  ([ADR 0007](docs/adr/0007-projections-as-pure-functions-over-a-checkpointed-store.md),
  [ADR 0011](docs/adr/0011-the-rest-of-the-read-side.md)).
- The command pipeline C# runs, its idempotency receipts and request fingerprints included, the
  rules C# keeps above the aggregates, and the per-order lock, in one service crate. The outbox
  relay and the delay queue run under C#'s advisory locks and retry rules, so a Rust worker and
  a C# worker can share a database ([ADR 0008](docs/adr/0008-live-workflows.md)).
- A Workers host that migrates, grants the bootstrap administrator, catches the read models up,
  and relays the outbox and runs the delay queue until it is stopped
  ([ADR 0009](docs/adr/0009-the-workers-host.md)). Run with `--status`, it prints the report
  C#'s `Workers --status` prints, in C#'s text, and exits with C#'s codes, apart from the
  differences [ADR 0013](docs/adr/0013-the-worker-status-report.md) records.
- An API host that serves C#'s `/commands` and `/queries` to C#'s Web host, authorizes by C#'s
  permissions, and answers as C# answers. It serves all seven of C#'s queries, among them an
  order's history, which it rebuilds from the order's stream as C# does. It also tells C#'s Web
  host which pages a user may follow live, decided as C# decides
  ([ADR 0012](docs/adr/0012-live-updates.md)). Its 348 checks are replayed against C#'s Api as
  well ([ADR 0010](docs/adr/0010-the-api-host.md)).

The admin console is not built.
[`docs/PLAN.md`](docs/PLAN.md) lists what comes next, in order.

## Running it

You need [rustup](https://rustup.rs); `rust-toolchain.toml` pins the compiler and rustup installs
it on first use, and a C compiler, which the TLS libraries are built with. The
database tests need Docker. They pull `postgres:16.6-alpine`, `postgres:16.6` for the worker's TLS
checks, `mcr.microsoft.com/mssql/server:2019-latest`, whose license they accept,
`kurrentplatform/kurrentdb:26.0.2` and `localstack/localstack:4.14.0`.

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
```

[CI](.github/workflows/ci.yml) runs the same three on every push and pull request. It does not run
the programs under `tools/`, which compare this implementation with C#.

Each database suite starts its own containers and removes them when it finishes. The event store's
suite runs every check against a fresh database copied from a migrated template, and a read
model's clears its tables and checkpoint before each scenario.

### Running the hosts

Both hosts read their settings from the environment, under C#'s names. Start PostgreSQL 16 with
the C# repository's `docker/docker-compose.yml`, or any PostgreSQL 16 with a database and a user
named `esrcq`. Connection strings are URLs, where C#'s are Npgsql's `key=value` strings, and both
must name the same database.

```sh
export EVENT_STORE_CONNECTION_STRING='postgres://esrcq:esrcq@localhost:5432/esrcq'
export READ_MODEL_CONNECTION_STRING='postgres://esrcq:esrcq@localhost:5432/esrcq'
export BootstrapAdministrator__AdministratorUserId='11111111-1111-1111-1111-111111111111'
cargo run -p workers
```

The worker migrates the database, grants the bootstrap administrator the Admin role, and runs
until SIGINT or SIGTERM. Run with `--status`, it checks instead: it reads the same settings,
changes nothing, and prints what the worker has left to do as one line of JSON, so it can run
beside a worker at work:

```sh
cargo run -p workers -- --status
```

It exits 0 when the worker is Idle or Processing, and 2 when it needs attention: a row in either
quarantine, or work waiting at least a minute, or the seconds `WorkerHealth__AlertAfterSeconds`
names. On DynamoDB it can also exit 3, when it could not tell how long the next event has waited. A check that fails exits 1, a refused setting 78, and another argument beside the flag 64.

### On SQL Server

Both hosts keep their events in SQL Server 2019 or later instead when the provider says so, and
their read models stay in PostgreSQL. The event store's connection string is then the ADO.NET one
the C# hosts take:

```sh
export EVENT_STORE_PROVIDER='SqlServer'
export EVENT_STORE_CONNECTION_STRING='Server=localhost,1433;Database=esrcq;User Id=esrcq;Password=...;TrustServerCertificate=True'
export READ_MODEL_CONNECTION_STRING='postgres://esrcq:esrcq@localhost:5432/esrcq'
```

Create the database first; the worker migrates it but does not create it. Leave out
`TrustServerCertificate` outside a development machine, so the server's certificate is checked.
Sign-in is SQL Server authentication over TCP, and a keyword this edition does not read is refused
by name. Switching the provider starts an empty log: nothing copies events between stores.

### On KurrentDB

Or they keep their events in KurrentDB 26, and everything else in PostgreSQL. The event store's
connection string is the one C#'s client takes:

```sh
export EVENT_STORE_PROVIDER='Kurrent'
export EVENT_STORE_CONNECTION_STRING='esdb://admin:changeit@localhost:2113?tls=false'
export READ_MODEL_CONNECTION_STRING='postgres://esrcq:esrcq@localhost:5432/esrcq'
```

`tls=false` is for a development node started with `--insecure`. An option this edition does not
read is refused by name, and one KurrentDB's client does not know is refused without repeating it.

### On DynamoDB

Or they keep their events in one DynamoDB table, and everything else in PostgreSQL:

```sh
export EVENT_STORE_PROVIDER='DynamoDb'
export EVENT_STORE_DYNAMODB_SERVICE_URL='http://localhost:4566'
export READ_MODEL_CONNECTION_STRING='postgres://esrcq:esrcq@localhost:5432/esrcq'
export AWS_ACCESS_KEY_ID='test' AWS_SECRET_ACCESS_KEY='test'
```

That is LocalStack, which takes any key. For AWS, name `https://dynamodb.us-east-1.amazonaws.com`, the
one region C#'s hosts use, and give the hosts credentials the way any AWS tool takes them. The worker
makes the table, named `event_store_events` unless `EVENT_STORE_DYNAMODB_TABLE_NAME` says otherwise, so
start it before the API. `EVENT_STORE_CONNECTION_STRING` is not read.

### The API

The API takes the secret C#'s Web host signs the identity it forwards with, and a listen URL
whose scheme says whether it serves TLS:

```sh
export EVENT_STORE_CONNECTION_STRING='postgres://esrcq:esrcq@localhost:5432/esrcq'
export READ_MODEL_CONNECTION_STRING='postgres://esrcq:esrcq@localhost:5432/esrcq'
export FORWARDED_IDENTITY_SIGNING_SECRET='local-development-secret-not-for-any-other-environment'
export API_LISTEN_URL='http://127.0.0.1:5000'
cargo run -p api
```

That is the address C#'s Web host calls with its `API_BASE_URL` in the C# README's setup, so the
Web host can front this API in place of C#'s. Its commands work, and so does every page that
reads a query: the order list, an order's detail and its history, the inventory page, the
customer page and the throughput page. The pages are live as well: this API answers the Web
host's `/subscriptions/authorize`, and the worker's projections publish the notifications the
pages follow, so a change shows on every page that follows it without a reload. Outside a
development machine, serve TLS:
`API_LISTEN_URL='https://0.0.0.0:8443'` with `API_TLS_CERTIFICATE_FILE` and
`API_TLS_PRIVATE_KEY_FILE` naming a PEM certificate chain and its key. A refused setting exits
with 78, a host that fails with 1, and a stop that was asked for with 0.

## Layout

```
crates/
  platform/                 reused unchanged by every vertical (ADR 0003)
    kernel/                 ids, timestamps, metadata, records, aggregate and codec contracts, store port
    scenarios/              the executable specification runner (ADR 0004)
    event-store-memory/     in-memory adapter for tests and demos
    event-store-contract/   the cases every adapter passes
    event-store-postgres/   PostgreSQL adapter and migration runner
    event-store-sqlserver/  SQL Server adapter, its session pool and migration runner
    event-store-kurrent/    KurrentDB adapter and the subscription that delivers its log
    event-store-dynamodb/   DynamoDB adapter and the dispatch its table's stream wakes
    application/            the command handler, C#'s request fingerprint, the hooks rules run at
    hosting/                the database settings, log and stop signal every host shares
    process-testing/        a host's binary run as an operator runs it, for tests only
    process-manager/        the process-manager trait, the workflow port, idempotency keys
    projection/             the projection trait, the store port and in-memory store, catch-up, notifications
    projection-postgres/    the PostgreSQL projection store
    postgres-testing/       a migrated PostgreSQL 16 in a container, for tests only
    sqlserver-testing/      a migrated SQL Server 2019 beside a PostgreSQL 16, for tests only
    kurrent-testing/        a KurrentDB node, alone or beside a PostgreSQL 16, for tests only
    dynamodb-testing/       LocalStack's DynamoDB, alone or beside a PostgreSQL 16, for tests only
    csharp-peer/            what each adapter's side of a C# cross-check shares, for tests only
  domain/                   written per vertical
    shared-kernel/          Money, Currency, Address, shared input rules
    sales/                  the Order aggregate
    fulfillment/            the Inventory and Shipment aggregates
    billing/                the Payment aggregate
    access/                 the UserRoles aggregate
  workflows/                written per vertical, one crate per policy
    order-fulfillment/      the order fulfillment process manager
    returns/                the return process manager
  read-models/              written per vertical, one crate per read model
    order-list/             the order list and its shipments
    order-detail/           an order's header, lines and timeline
    inventory-dashboard/    each SKU's stock on hand and the stock its reservations hold
    customer-summary/       each customer's order count, lifetime value and last order
    order-throughput/       order events per second over the last five minutes
    sku-to-inventory-id/    the lookup from SKU to inventory
    order-id-to-payment-id/ the lookup from order to payment
    current-roles/          the roles each user holds, which the API authorizes by
  services/                 written per vertical, the one crate that depends on all of them
    commerce/               the command catalog, the rules above the aggregates, authorization, delivery
  hosts/                    the processes an operator runs
    workers/                migrates, grants the bootstrap administrator, relays, runs timeouts, reports with --status
    api/                    C#'s /commands and /queries, over TLS
specs/{context}/            each context's model and one specification per aggregate
specs/workflows/            the workflows' model and one specification per process manager
specs/read-models/          one specification per read model
specs/api/                  the API host's exchanges, request by request
specs/workers/              the worker's status report, state by state
fixtures/wire/csharp/       event JSON and stream ids generated from the C# types
migrations/                 the PostgreSQL schema, byte for byte the C# files
migrations/sqlserver/       the SQL Server schema, the same way
tools/
  csharp-wire-fixtures/     the C# program that regenerates the fixtures
  csharp-scenario-replay/   the C# program that replays every specification against C#
  csharp-api-replay/        the C# program that replays the API's exchanges against C#'s Api
  csharp-head-probe/        the C# program that compares request heads with C#'s Api on Kestrel
  csharp-sqlserver-cross-check/  the C# program that runs both SQL Server adapters on one server
  csharp-kurrent-cross-check/  the C# program that runs both KurrentDB adapters on one node
  csharp-dynamodb-cross-check/  the C# program that runs both DynamoDB adapters on one table
  csharp-cross-check/       the C# code the three cross-checks share
docs/                       recipe, specification format, plan, ADRs
```

## Regenerating the wire fixtures

The fixtures come from the C# implementation, never from hand edits. With the
[C# repository](https://github.com/ThomasJaeger/event-sourcing-cqrs) checked out next to this one,
and the .NET 10 SDK installed:

```sh
cd tools/csharp-wire-fixtures
dotnet run -- ../../fixtures/wire/csharp
```

Set the `CSharpReferenceRoot` MSBuild property when the C# checkout lives somewhere else.

## Checking the specifications against C#

The specifications were written from the C# code, and this program checks that they describe
what C# does. It reports each scenario as matched, explained by a difference ADR 0001 records, or
unexplained, and exits with 1 when any is unexplained. The read-model files run against the C#
projections in PostgreSQL, and the worker's report against C#'s health readers, so this program
needs Docker too:

```sh
cd tools/csharp-scenario-replay
dotnet run -- ../../specs
```

Run it after a change to a specification, and after a change to the C# domain.

The API's exchanges have a replay of their own. It hosts C#'s Api in process on the same
migrations and reports each check the same three ways:

```sh
cd tools/csharp-api-replay
dotnet run -- ../../specs/api/exchanges.json
```

With `--sqlserver`, `--kurrent` or `--dynamodb` it runs C#'s Api on that provider, and the same file must hold.

Whether the two SQL Server adapters can share a database has a program of its own. It runs C#'s
adapter and this one against one SQL Server 2019, and checks that each reads, relays and runs what
the other wrote, with the stored rows the same:

```sh
cargo build -p event-store-sqlserver --example sqlserver_peer
cd tools/csharp-sqlserver-cross-check
dotnet run
```

KurrentDB's does the same on one node, and DynamoDB's on one table. Each has either edition's
dispatch go on from the other's checkpoint:

```sh
cargo build -p event-store-kurrent --example kurrent_peer
cd tools/csharp-kurrent-cross-check
dotnet run
```

```sh
cargo build -p event-store-dynamodb --example dynamodb_peer
cd tools/csharp-dynamodb-cross-check
dotnet run
```

The API's replay runs the Api with no Kestrel in front of it. What Kestrel decides about a request's
head, before the Api's code runs, has a probe of its own. It sends 231 heads to C#'s Api on a real
Kestrel listener and to the API binary, and notes how far each host takes each head: refused,
answered by the app without being carried out, or carried out. It reports where the two differ
(every head with `--all`), and exits with 1 when the Rust host takes a head further than Kestrel
and ADR 0010 does not record it. It needs no Docker:

```sh
cargo build -p api
cd tools/csharp-head-probe
dotnet run -- ../../target/debug/api
```

If restore reports `NETSDK1226`, the SDK lacks the pruning data its ASP.NET Core targeting pack
expects; the C# README says where to look, and `-p:AllowMissingPrunePackageData=true` lets the
build go on without it.

## Documentation

- [`docs/recipe.md`](docs/recipe.md): from event storming to a running service.
- [`docs/spec-format.md`](docs/spec-format.md): the executable specification format.
- [`specs/sales/model.md`](specs/sales/model.md): the Order model as a worked example, with
  [Fulfillment](specs/fulfillment/model.md), [Billing](specs/billing/model.md) and
  [Access](specs/access/model.md) beside it, and [the workflows](specs/workflows/model.md).
- [`specs/api/exchanges.json`](specs/api/exchanges.json): the API host's answers, request by
  request, with the C# divergences each records.
- [`docs/PLAN.md`](docs/PLAN.md): what is built and what comes next.
- [`docs/adr/`](docs/adr/): the decisions, starting with the wire contract shared with C#.

## License

MIT. See [LICENSE](LICENSE).
