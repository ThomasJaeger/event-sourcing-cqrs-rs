# Specification Format

An aggregate's behavior is written down in `specs/{context}/{aggregate}.scenarios.json`. The file is
the aggregate's acceptance test (ADR 0004): `crates/domain/{context}/tests/specification.rs` runs it
through `scenarios::verify`, and the aggregate is done when every scenario passes and the runner
finds nothing missing.

The file is written in the stored wire format (ADR 0001), so it reads the same in any
implementation of the model. `specs/sales/order.scenarios.json` is the worked example.

## Shape

```json
{
  "aggregate": "Order",
  "defaults": { "now": "2026-03-14T10:00:00Z", "source": "Api" },
  "invariants": [
    { "id": "place_requires_lines", "rule": "An order must have at least one line to be placed." }
  ],
  "scenarios": [
    {
      "name": "Placing an order with no lines is rejected",
      "invariant": "place_requires_lines",
      "given": [
        {
          "type": "OrderDrafted",
          "data": {
            "order_id": "6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10",
            "customer_id": "a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55",
            "drafted_utc": "2026-03-14T09:00:00Z",
            "channel": "Api"
          }
        }
      ],
      "when": { "command": "PlaceOrder", "data": { "order_id": "6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10" } },
      "then": {
        "rejected": {
          "code": "no_lines",
          "message": "Cannot place order 6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10: no lines."
        }
      }
    }
  ]
}
```

| Field | Meaning |
| --- | --- |
| `aggregate` | The aggregate's `NAME`. A file run against the wrong aggregate fails. |
| `defaults.now` | The instant a decision sees when the scenario does not set one. |
| `defaults.source` | The entry channel a decision sees when the scenario does not set one. |
| `invariants[].id` | A snake_case name for one rule. Rejecting scenarios refer to it. |
| `invariants[].rule` | The rule as one sentence the domain expert agreed to. |
| `scenarios[].name` | A sentence describing the behavior, read aloud like a test name. Unique in the file. |
| `scenarios[].invariant` | Required on a rejection, absent on an acceptance. |
| `given[]` | Stored events, oldest first: `type`, `data`, and `version` only for a historical schema version. |
| `when` | The command: `command` (wire name), `data`, and optionally `now` and `source`. |
| `then.events[]` | The events the command records, in order, at their current versions. |
| `then.rejected` | The rule violation: `code`, and `message` when the exact text matters. |

Unknown keys are refused, so a misspelled field fails the run instead of dropping an expectation.

## Values

- **Ids** are lowercase hyphenated UUIDs. Reuse a small fixed set so scenarios read alike.
- **Field names** are snake_case in commands and events alike: the stored form. C# stores a
  scheduled command this way too, though its HTTP API reads commands in camelCase.
- **Timestamps** are ISO 8601 UTC with `Z` and no trailing zeros in the fraction.
- **Money** is `{ "amount": 12.50, "currency": { "code": "USD" } }`. The amount is a JSON number,
  never a string, and it is read as text, so `12.50` keeps two places. The scale is part of what
  the store keeps, so an expected amount is written at the scale the decision records it with.
  The computed members the store writes (`decimal_places`, `is_negative`, `is_zero`) may be left
  out.
- **Event timestamps** in `then` equal the effective `now`. Decisions stamp what the context gives
  them and never read a clock.

## What the runner checks

1. The file parses, and every key is known.
2. Scenario names are unique; invariant ids are unique.
3. Every rejection names a declared invariant, every invariant is named by at least one rejection,
   and no acceptance names one.
4. Each scenario: the `given` events decode and replay through `evolve`, the command decodes, and
   the outcome matches `then`. Events compare as typed values and then as the JSON they encode
   to. Money counts `12.5` and `12.50` as one amount, but the store keeps the text, so a recorded
   `12.5` fails an expected `12.50`.
5. Every recorded event encodes and decodes back to itself under the name and version it claims,
   and applies through `evolve` to the state that decided it.
6. Every command in the aggregate's `COMMAND_TYPES` succeeds in at least one scenario.
7. Every event in its codec's `EVENT_TYPES` is recorded by at least one scenario.

The runner reports every problem it finds in one pass, so one run shows the whole gap between the
specification and the code.

## Workflows

A process manager's behavior is written down in `specs/workflows/{workflow}.scenarios.json`, and
`crates/workflows/{workflow}/tests/specification.rs` runs it through
`scenarios::verify_process_manager` (ADR 0006). A scenario sets up a world, delivers one message,
and lists every effect the reaction makes, in order. Order is behavior here: a step that saves a
minted id before it sends the command carrying it survives a crash between the two, and the same
steps the other way round send a second command after one.
`specs/workflows/order-fulfillment.scenarios.json` is the worked example.

```json
{
  "process_manager": "Return",
  "defaults": { "occurred_utc": "2026-03-25T10:00:00Z" },
  "rules": [
    { "id": "shipment_must_exist", "rule": "A return for a shipment that does not exist fails." }
  ],
  "scenarios": [
    {
      "name": "A return for a shipment that does not exist fails",
      "rule": "shipment_must_exist",
      "when": {
        "event": "ShipmentReturned",
        "data": {
          "shipment_id": "8c3f5a19-7b2e-4d64-a0f1-6e9d3c2b7a58",
          "reason": "Arrived damaged",
          "returned_utc": "2026-03-25T10:00:00Z"
        }
      },
      "then": {
        "effects": [],
        "error": { "message": "Shipment 8c3f5a19-7b2e-4d64-a0f1-6e9d3c2b7a58 not found handling ShipmentReturned." }
      }
    }
  ]
}
```

| Field | Meaning |
| --- | --- |
| `process_manager` | The workflow's `NAME`. A file run against the wrong workflow fails. |
| `defaults.occurred_utc` | When the delivered message occurred, unless the scenario says. |
| `rules[]` | `id` and `rule`, as an aggregate's invariants. Every scenario names one rule, and every rule needs a scenario. |
| `given.streams[]` | Stored streams, each a `stream` id and its `events` (`type`, `data`, and `version` only for a historical schema). Aggregate streams and the workflow's own stream alike. |
| `given.lookups` | Lookup tables by name, each an object from key to id: `{ "sku_to_inventory_id": { "SKU-1001": "4e1c..." } }`. |
| `when` | The delivery: `event` or `timeout` (its command type), `data`, and optionally `version`, `occurred_utc` and `tenant`. |
| `outcomes[]` | How the command pipeline answers the command sent under one `key`: `rejected` with the message, `conflict` with the `stream` and `expected_version`, or `failed` with the text of a pipeline that never answered, such as one whose database is down. A key with no outcome is accepted. A `failed` send reaches the reaction as `PortError::Failed`, whose text is the one given. |
| `minted[]` | The ids the reaction mints, in the order it asks for them. |
| `then.effects[]` | Every effect, in order: `send` (`command`, `key`, `data`), `schedule` (`command`, `stream`, `step`, `fire_at`, `data`), `cancel` (`stream`, `step`, `reason`), and `save` (the events of one append). |
| `then.error` | The `message` the reaction fails with, when it fails. Effects before the failure are still listed. |

Every stream in `given` belongs to the delivery's tenant. The delivered message's ids never appear
in a file, because nothing a reaction decides may depend on them.

The runner checks, besides the shapes and names:

1. Each scenario's effects equal the recorded ones, line by line. Payloads compare as the text
   their codec writes, so a decimal's scale counts.
2. Every saved event decodes back to itself, under a name its codec lists.
3. Every outcome and every minted id is used, and the reaction mints no more than the scenario
   lists.
4. The reaction never waits on anything outside its port. One poll runs it to its end.
5. Every event and timeout the workflow reacts to is delivered by a passing scenario, every
   timeout it reacts to is also scheduled, every event it records is saved, and every command
   type in `SENDS` is sent.
6. The workflow's own lists agree with its codecs. Every name in `Message::TIMEOUT_TYPES` is one
   `Message::from_timeout` knows: the runner calls it with `{}`, and only
   `CodecError::UnknownCommandType` counts as not knowing it, so a timeout whose body needs fields
   passes. Every name in the event codec's `EVENT_TYPES` has a current version.

## Read models

A read model's behavior is written down in `specs/read-models/{read-model}.scenarios.json`
(ADR 0007). `crates/read-models/{read-model}/tests/specification.rs` runs it through
`scenarios::verify_read_model` against the tables in memory, and `tests/postgres.rs` runs the
same file against PostgreSQL 16 with the shared migrations. A scenario delivers stored events to
the projection and says what the read model holds afterwards: every row of every table, the
checkpoint, and the notification a live reader is sent.
`specs/read-models/order-list.scenarios.json` is the worked example.

```json
{
  "read_model": "order-list",
  "defaults": { "occurred_utc": "2026-03-14T10:00:00Z" },
  "rules": [
    { "id": "a_lifecycle_event_sets_the_status", "rule": "OrderShipped, OrderCancelled and OrderCompleted set the status ..." }
  ],
  "scenarios": [
    {
      "name": "Shipping an order lists it as Shipped",
      "rule": "a_lifecycle_event_sets_the_status",
      "given": [
        {
          "position": 1,
          "event": "OrderPlaced",
          "occurred_utc": "2026-03-14T09:15:00.5Z",
          "data": {
            "order_id": "6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10",
            "customer_id": "a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55",
            "total": { "amount": 37.50, "currency": { "code": "USD" } },
            "placed_utc": "2026-03-14T09:15:00Z"
          }
        }
      ],
      "when": {
        "position": 2,
        "event": "OrderShipped",
        "occurred_utc": "2026-03-15T08:00:00.25Z",
        "data": {
          "order_id": "6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10",
          "carrier": "UPS",
          "tracking_number": "1Z999AA10123456784",
          "shipped_utc": "2026-03-15T08:00:00Z"
        }
      },
      "then": {
        "checkpoint": 2,
        "rows": {
          "read_models.order_list": [
            {
              "tenant_id": "00000000-0000-0000-0000-000000000001",
              "order_id": "6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10",
              "customer_id": "a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55",
              "status": "Shipped",
              "total_amount": "37.5000",
              "total_currency": "USD",
              "placed_utc": "2026-03-14T09:15:00Z",
              "last_updated_utc": "2026-03-15T08:00:00.25Z",
              "is_returned": false,
              "returned_utc": null
            }
          ]
        },
        "notification": {
          "projection_name": "order-list",
          "resource_id": "a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55",
          "event_name": "OrderShipped",
          "widgets": [],
          "tenant": "00000000-0000-0000-0000-000000000001"
        }
      }
    }
  ]
}
```

| Field | Meaning |
| --- | --- |
| `read_model` | The projection's `NAME`, which is also its checkpoint's name. A file run against the wrong projection fails. |
| `defaults.occurred_utc` | When a delivered event occurred, unless the delivery says. |
| `rules[]` | `id` and `rule`, as a workflow's. Every scenario names one rule, and every rule needs a scenario. |
| `given[]`, `when` | Deliveries, in the order they arrive: `position` in the log (from 1), `event` (its stored name), `data`, and optionally `version`, `occurred_utc` and `tenant`. |
| `then.checkpoint` | The checkpoint after the `when`, or `null` when no handled event was ever applied. Required. |
| `then.rows` | Every row of every table, by schema-qualified table name, each table in key order. A table left out must be empty. |
| `then.notification` | The envelope a live reader is sent, as the C# web host reads it. Left out, the delivery sends none. |
| `then.fails` | `true` when the delivery must fail, such as a value its column cannot hold. A failed delivery writes nothing and leaves the checkpoint where it was. |

Rows hold what a reader of the table sees: a UUID as lowercase text, a `NUMERIC(18,4)` amount as
PostgreSQL prints it (`"37.5000"`), and an instant as an ISO 8601 UTC string in whole
microseconds. The in-memory tables apply the same column rules (`projection::columns`), so one
file holds for both stores.

The runner checks, besides the shapes and names:

1. Each scenario starts from an empty store. Every `given` delivery must succeed.
2. The `when` delivery's notification, failure, checkpoint and rows equal `then`. Rows compare as
   one line per row, table by table, so an extra row, a missing one and one out of key order all
   fail. The notification compared is the one the store's `apply` reports; the PostgreSQL store's
   own tests listen on the channel to pin that it sends exactly that one.
3. Every event the projection handles is delivered by a passing scenario that writes its change.
4. Every name in `ProjectedEvent::EVENT_TYPES` has a current version.

## Checking a specification against an existing implementation

When the model already runs somewhere, that implementation reviews the specification before any
new code is written. `tools/csharp-scenario-replay` does this against the C# aggregates:

```sh
cd tools/csharp-scenario-replay
dotnet run -- ../../specs
```

It replays each `given` through the C# upcasters and aggregates, sends the `when` to the
aggregate method the C# handler calls, and compares the outcome with `then`. A workflow file runs
against the C# process-manager handlers, with the world the scenario describes standing in for the
event store, the lookups, the command bus and the delay queue. A read-model file runs against the
C# projection and its PostgreSQL store, in a PostgreSQL 16 container with the C# migrations
applied: each delivery goes to the projection's handler under the delivery's tenant, and the tool
reads back the rows, the checkpoint and the notifications sent on `projection_committed`. Events
compare as JSON, decimals by value and scale. Each scenario comes out matched, explained or
unexplained. Explained is a difference ADR 0001 records, and the tool names the reason. Any
unexplained scenario fails the run. The tool expects the C# repository beside this one; set
`CSharpReferenceRoot` to point elsewhere. A read-model file needs Docker.

## Writing a good specification

- Write one rejecting scenario per branch of a rule, not one per rule. The Order refuses to cancel
  from three different states, and the specification has a rejection for each of them.
- When a command can break several rules at once, add a scenario for the precedence. The first
  check in the code wins, and the business usually cares which one the user sees.
- Put boundary values in their own scenarios: the largest amount, a value that rounds half to
  even, whitespace-only text, the nil id.
- Carry an unusual scale through every step that copies an amount. The payment specification
  authorizes 12.500000 and expects that text back from the capture and the refund; at 37.50, a
  capture that rounded to the currency's two places would still pass.
- Include at least one historical event in `given` for every upcaster, so old history keeps
  replaying.
- Give a delivery an `occurred_utc` that differs from every instant in its payload. A row column
  takes one or the other, business time or system time, and when the two are equal a projection
  that reads the wrong one still passes.
- Keep names free of implementation words. A domain expert should be able to read the list of
  names and say which ones are wrong.
