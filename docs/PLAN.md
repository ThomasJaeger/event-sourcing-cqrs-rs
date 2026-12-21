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

## Next, in order

1. **Workflows.** A specification format for process managers, the recipe's step 2 for policies:
   given the events a process has seen, expect the commands it sends, the timeouts it sets and
   its own events. Then the order fulfillment process manager with its four compensation
   branches, and the return process manager. Each runs on its own event-sourced stream through a
   process-manager append path. Routing a line to its inventory needs the SKU-to-inventory
   lookup, so that projection comes with them.
2. **Read side.** The order list projection into the existing `read_models.order_list` table,
   with its own checkpoint, idempotent on re-read, catching up through `read_all`. Polling first,
   then the `pg_notify` trigger migration 0005 already installs.
3. **Outbox relay and delay queue.** Drain `event_store.outbox` in order with retries, backoff and
   quarantine, delivering to in-process handlers at least once. Send each scheduled command from
   the delay queue when it falls due.
4. **A JSON API host** for the commands and the order list. It brings command idempotency (the C#
   idempotency and intent tables, with request fingerprints), authorization, and structured
   logging. The web framework and `tracing` are new dependencies and amend ADR 0005 first.
5. **A second vertical through `docs/recipe.md`**, from a fresh event storming, to show the
   platform crates carry a domain they were not written for.

## Known constraints

- **Migrations are the C# schema.** All 32 files are copied byte for byte, read models included,
  because the database is shared with C# (ADR 0001). A second vertical in the same database would
  need the platform tables separated from the Sales read models first.
- **One durable adapter.** SQL Server, KurrentDB and DynamoDB exist in C# only. A Rust SQL Server
  adapter would also need byte-level JSON parity with the C# escaping (ADR 0001).
- **No process-manager streams.** The append path refuses `pm-` streams, as the C# aggregate path
  does. The separate process-manager path arrives with the first process manager.
- **No idempotency enforcement.** The handler writes no idempotency key or command fingerprint
  into metadata until the code that honors them exists.
- **No rules above the aggregate.** A rule one aggregate cannot see belongs to its command
  handler, and the generic handler runs none yet. The first one waiting is one inventory per SKU,
  which C# enforces by claiming the SKU in a registry before the append
  (`specs/fulfillment/model.md`, hotspot 1). Until then a second inventory for a SKU is accepted.
