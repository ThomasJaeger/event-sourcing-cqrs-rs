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

## Checking a specification against an existing implementation

When the model already runs somewhere, that implementation reviews the specification before any
new code is written. `tools/csharp-scenario-replay` does this against the C# aggregates:

```sh
cd tools/csharp-scenario-replay
dotnet run -- ../../specs
```

It replays each `given` through the C# upcasters and aggregates, sends the `when` to the
aggregate method the C# handler calls, and compares the outcome with `then`. Events compare as
JSON, decimals by value and scale. Each scenario comes out matched, explained or unexplained.
Explained is a difference ADR 0001 records, and the tool names the reason. Any unexplained
scenario fails the run. The tool expects the C# repository beside this one; set
`CSharpReferenceRoot` to point elsewhere.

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
- Keep names free of implementation words. A domain expert should be able to read the list of
  names and say which ones are wrong.
