# Event Sourcing & CQRS: Rust Implementation

A Rust implementation of the reference architecture from *Event Sourcing & CQRS: A Comprehensive
and Practical Guide to Deeper Insights in Your Software Solutions* by Thomas Jaeger. The C#
reference implementation is the original. This one follows the same patterns, writes the same
event JSON, and runs on the same PostgreSQL schema, so the two can share a database.

It is also meant as a target. Once event storming has uncovered a domain's events, commands,
invariants and policies, [`docs/recipe.md`](docs/recipe.md) takes that model to running code on
these patterns, with agents doing most of the implementation inside automated gates.

## Status

Two increments are built: the **Order vertical slice**, then the **rest of the domain model**.

- Five aggregates in four bounded contexts: Order (Sales), Inventory and Shipment (Fulfillment),
  Payment (Billing), and UserRoles (Access).
- Each specified by executable scenarios: 264 of them across 52 named invariants. Every scenario
  is replayed against the C# aggregates, and all of them agree with C# or differ in a way
  [ADR 0001](docs/adr/0001-shared-wire-contract-with-the-csharp-implementation.md) records.
- In-memory and PostgreSQL event stores passing one shared contract. The PostgreSQL store writes
  the outbox row in the append transaction.
- A migration runner that keeps the C# ledger. Each implementation accepts a database the other
  migrated.
- A generic command handler that loads, decides, stamps metadata and appends.
- Wire-format tests against fixtures generated from the C# types, stream ids included.

Process managers, projections, the outbox relay, the delay queue, hosts, idempotency enforcement
and the other event stores are not built yet. [`docs/PLAN.md`](docs/PLAN.md) lists them in order.

## Running it

You need [rustup](https://rustup.rs); `rust-toolchain.toml` pins the compiler and rustup installs
it on first use. The PostgreSQL tests need Docker and pull `postgres:16.6-alpine`.

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
```

The PostgreSQL suite starts one container, runs every check against fresh databases copied from
a migrated template, and removes the container when it finishes.

## Layout

```
crates/
  platform/                 reused unchanged by every vertical (ADR 0003)
    kernel/                 ids, timestamps, metadata, records, aggregate and codec contracts, store port
    scenarios/              the executable specification runner (ADR 0004)
    event-store-memory/     in-memory adapter for tests and demos
    event-store-contract/   the cases every adapter passes
    event-store-postgres/   PostgreSQL adapter and migration runner
    application/            the generic command handler
  domain/                   written per vertical
    shared-kernel/          Money, Currency, Address, shared input rules
    sales/                  the Order aggregate
    fulfillment/            the Inventory and Shipment aggregates
    billing/                the Payment aggregate
    access/                 the UserRoles aggregate
specs/{context}/            each context's model and one specification per aggregate
fixtures/wire/csharp/       event JSON and stream ids generated from the C# types
migrations/                 the PostgreSQL schema, byte for byte the C# files
tools/
  csharp-wire-fixtures/     the C# program that regenerates the fixtures
  csharp-scenario-replay/   the C# program that replays every specification against C#
docs/                       recipe, specification format, plan, ADRs
```

## Regenerating the wire fixtures

The fixtures come from the C# implementation, never from hand edits. With the C# repository
checked out next to this one, and the .NET 10 SDK installed:

```sh
cd tools/csharp-wire-fixtures
dotnet run -- ../../fixtures/wire/csharp
```

Set the `CSharpReferenceRoot` MSBuild property when the C# checkout lives somewhere else.

## Checking the specifications against C#

The specifications were written from the C# code, and this program checks that they describe
what C# does. It reports each scenario as matched, explained by a difference ADR 0001 records, or
unexplained, and exits with 1 when any is unexplained:

```sh
cd tools/csharp-scenario-replay
dotnet run -- ../../specs
```

Run it after a change to a specification, and after a change to the C# domain.

## Documentation

- [`docs/recipe.md`](docs/recipe.md): from event storming to a running service.
- [`docs/spec-format.md`](docs/spec-format.md): the executable specification format.
- [`specs/sales/model.md`](specs/sales/model.md): the Order model as a worked example, with
  [Fulfillment](specs/fulfillment/model.md), [Billing](specs/billing/model.md) and
  [Access](specs/access/model.md) beside it.
- [`docs/PLAN.md`](docs/PLAN.md): what is built and what comes next.
- [`docs/adr/`](docs/adr/): the decisions, starting with the wire contract shared with C#.

## License

MIT. See [LICENSE](LICENSE).
