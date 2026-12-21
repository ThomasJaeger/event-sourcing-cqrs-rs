# The Recipe: From Event Storming to a Running Service

The hard part of an event-sourced system is understanding the domain. Once the rules are known
and written down precisely, turning them into code is mostly mechanical, and this repository is
built so that machines check the mechanical part. That is what makes it safe to let agents do
most of the typing.

The recipe has six steps. People do the first two, with domain experts in the room. Step three
is a lookup table from the wall to the code. Agents do most of steps four and five, inside gates
that catch the mistakes agents make: a skipped edge case, two rules checked in the wrong order, a
test that proves nothing, a payload that drifted from the stored format. Step six is how the
system changes after it ships.

The Sales context's Order aggregate went through steps two to five to build this repository's
first slice. It is the worked example throughout. The rest of the domain followed as the
recipe's first trial, and what it taught is folded into the steps and summed up at the end.

## Step 1. Run the workshops

Event storming at three levels, each narrowing the one before.

**Big picture.** The whole business on one long wall: domain events in time order, the hotspots
where people disagree or nobody knows, and the pivotal events where the business changes hands.
The output is the event timeline, a first context map, and the list of hotspots.

**Process level.** One process at a time. Add the commands that cause each event, the actors who
issue them, the policies that react ("whenever an order is placed, reserve its stock"), the read
models people decide from, and the external systems involved. The output is one flow per
process. For every policy it records the trigger, the command it sends, what happens when that
command fails, and how long the policy may wait before giving up.

**Design level.** One aggregate at a time. Group the commands and events around the aggregate
that decides them, and collect its rules. The output is, for each aggregate, its commands, its
events, and every rule as one sentence with a short name.

While the experts are in the room, collect examples. They are worth more than any diagram:

- a concrete case that breaks each rule, and the words the business uses to refuse it;
- what the user hears when one request breaks two rules at once;
- the boundaries: rounding, the largest amount, empty text, time zones, a second attempt.

## Step 2. Write the specification

Each context gets its files under `specs/{context}/`:

- One `model.md`, the wall as text: the process, the actors, the commands and events with their
  fields, the invariants, the order the checks run in, the policies and read models around the
  aggregates, and every hotspot with the decision that resolved it. `specs/sales/model.md` is the
  example for one aggregate, `specs/fulfillment/model.md` for two.
- One `{aggregate}.scenarios.json` per aggregate, the rules as executable Given-When-Then
  scenarios in the stored wire format. `docs/spec-format.md` defines it;
  `specs/sales/order.scenarios.json` is the example.

An agent makes a good scribe here. Turning photos of the wall and workshop notes into a first
draft of both files is fast, and the domain expert's job becomes reviewing. Scenario names are
plain sentences so the expert can read the list and say which behaviors are wrong.

**When the model already runs somewhere, it reviews first.** A legacy system, or another
edition of this one, knows the answer to every scenario. Replaying the specification against it
turns what the authors believe it does into what it does, before any new code exists.
`tools/csharp-scenario-replay` replays every file against the C# aggregates and sorts each
scenario into matched, explained by a difference already recorded, or unexplained. An
unexplained one is a mistake in the file or a decision to behave differently, and a decision is
recorded where the expert can see it.

**Done when** every rule on the wall has an invariant id and at least one rejecting scenario,
every command has a scenario where it succeeds, every event appears in some scenario's outcome,
every hotspot is resolved or recorded in `model.md` with the behavior chosen for now, the domain
expert has read the scenario names and agreed with them, and, where the model already runs, the
replay reports nothing unexplained.

The Order specification started from 27 existing test cases and grew to 99 scenarios across 18
invariants. Most of the growth came from boundaries and precedence: which error wins when a line
is both a duplicate and has a zero quantity, what 1.005 rounds to, whether a removed line's id
can be used again.

## Step 3. Map the wall onto the patterns

Every kind of sticky note has one place in the code and one gate that checks it.

| On the wall | What gets built | What checks it | In Rust today |
| --- | --- | --- | --- |
| Domain event | A payload struct, a variant of the context's event enum, its codec arms | Round trip in the specification runner; C# fixtures when another implementation shares the store | Built |
| Command | A command struct, an enum variant, one arm of `decide` | Every command succeeds in at least one scenario | Built |
| Rule | An error variant with a stable code and the business's own message | At least one rejecting scenario per invariant | Built |
| Aggregate | A type implementing `Aggregate`: `decide` and `evolve`, holding only what decisions read | The specification | Built |
| Rule one aggregate cannot see ("one inventory per SKU") | A check in the command handler, against a registry the handler owns | Handler tests | Not yet |
| Policy | A process manager: its own event-sourced stream, commands sent with idempotency keys, an explicit compensation per failing step, timeouts through a delay queue | Process-manager tests that feed events and assert commands and state | Not yet |
| Read model | A projection with its own checkpoint into a PostgreSQL table, idempotent on re-read | Projection tests that feed a known stream and assert the rows | Not yet |
| External system | A port in the domain's terms and an adapter for it; outbound work leaves through the outbox | The adapter contract suite; the outbox row is written in the append transaction | Outbox rows built, relay not yet |
| Actor | The actor id on every event's metadata, and a permission per command | Authorization tests | Not yet |
| Hotspot | A decision recorded in `model.md`, usually with a scenario | Human review | |

The rows marked "not yet" are built in the C# implementation and planned for Rust in
`docs/PLAN.md`. Until then, those rows of the recipe describe the C# shape.

## Step 4. Build with agents, test first

**One agent per context.** A context's aggregates share a crate, so one agent builds them. Contexts
share nothing, so several agents work at once without stepping on each other. Each agent reads
`CLAUDE.md`, its context's `model.md` and specifications, and the Sales crate as the worked
example. It does not read another implementation of the same model: the specification has to be
enough, and an agent that reads the original copies its accidents. It works in this order:

1. The events and their codec, with fixtures if another implementation reads the same store. The
   first red here is a compile error, because the test names types that do not exist yet.
2. The commands.
3. The error type: a stable code for each rule, and the message the business uses for each way
   to break it.
4. The state and `evolve`.
5. Run the specification and report the red: how many problems, and that none of them is a
   decode or replay failure. A replay failure means the codec or the file is wrong, and that gets
   fixed first.
6. `decide`, until the specification passes.

**The gates.** Work is done when all three pass:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

The test run includes the specification runner, the event store contract on every adapter, and
the PostgreSQL integration suite in a container, so it needs Docker. Clippy denies `unwrap`,
`expect` and `panic` outside tests, which keeps every failure a named value. Agents working at
the same time run the gates for their own crate, each with its own target directory
(`CLAUDE.md`), and the workspace gates run once when all of them are done.

**The boundaries.** An agent does not edit the specification to make it pass. If it believes a
scenario is wrong, it stops and says which one and why, and the domain expert decides. It does
not change platform crates, migrations or the dependency set without an ADR. It does not leave a
stub and call the work finished.

For the Order, a `decide` that recorded nothing produced 115 problems: 99 failing scenarios, 8
commands never shown succeeding, 8 events never recorded. The first real implementation passed
all of them. In the trial, all four aggregates behaved the same way: an empty `decide` failed
every scenario, and each agent's first real one passed.

## Step 5. Review what the compiler cannot

Formatting, lints and passing tests are settled by the gates. Human review goes where they cannot
reach:

- **The specification itself.** Read the scenario names with the domain expert one more time. A
  passing test of the wrong rule is still the wrong rule.
- **The language.** Commands in the imperative, events in the past tense, names the business uses.
- **The state.** It holds only what some decision reads.
- **The check order.** The first failing check is the error the user sees.
- **The boundaries.** Money rounding and scale, timestamp precision, tenancy, text the database
  cannot store.
- **What two implementations derive differently.** C# builds a stream id from the aggregate's
  type name; Rust spells it by hand. Anything one side derives and the other writes out needs a
  fixture that compares them.

**Check that the specification has teeth.** Break the code on purpose and watch it fail: swap two
checks, change the rounding mode, delete a rule, drop a state change. A mutation that still
passes points at a missing scenario. All four of these mutations failed the Order specification.
In the trial, 4 of Fulfillment's 27 survived, each swapping two Inventory checks no scenario
ordered. Three became precedence scenarios. The fourth swapped two checks that never fail on the
same request, so it changes nothing.

## Step 6. Evolve

- **A new rule** starts as a new invariant and its rejecting scenario, then the code.
- **A changed event** gets a new schema version and an upcaster from the old one. The old version
  stays readable forever, and the specification keeps a scenario whose `given` uses it, as
  `OrderDrafted` version 1 does.
- **A schema change** is a new numbered migration. Applied migrations never change; the runner
  refuses a database whose ledger checksum no longer matches the file.
- **A retired rule** leaves with its invariant and its scenarios in the same change.

## What the first trial showed

The four remaining aggregates of the C# domain went through steps two to five: Inventory and
Shipment in Fulfillment, Payment in Billing, UserRoles in Access.

- **The specifications** came to 165 scenarios across 34 invariants, written from the C# code and
  tests. The first replay against C# matched every scenario or explained it.
- **The build** ran three agents at once, one per context, from the specifications alone. Every
  first real `decide` passed, and no agent disputed a scenario.
- **The friction** the agents reported, about twenty points, was nearly all documentation:
  conventions only the Sales code showed, a doc that contradicted itself, a plan that put their
  work out of scope. None of it was a wrong scenario. The fixes are in `CLAUDE.md`, the ADRs and
  this file.
- **Review** found two gaps that had passed every gate, and both are gates now, for every
  vertical. Money compares by value, so a decision that changed an amount's scale passed while
  storing different bytes; the runner now compares the stored text as well. Nothing tied the
  hand-spelled stream prefixes to the ones C# derives; a fixture now does. Review also found two
  check orders in Payment that no mutation had tried, and two UserRoles histories no scenario
  replayed. Each became a scenario.

## What a new vertical writes

| Writes | Reuses unchanged |
| --- | --- |
| `specs/{context}/model.md` and one scenarios file per aggregate | `kernel`: ids, timestamps, metadata, the aggregate and codec contracts, the store port |
| `crates/domain/{context}`: events, commands, errors, one module per aggregate | `scenarios`: the specification runner |
| A five-line `tests/specification.rs` per aggregate | `event-store-memory`, `event-store-postgres`, `event-store-contract` |
| A wire test per crate, when another implementation shares the store | `application`: the command handler |
| Later: projections, process managers, adapters to its external systems | |

For the Order, that split came to 884 lines of domain Rust and a 1,075-line specification. The
trial's four aggregates added 2,299 lines of domain Rust and 1,627 lines of specification. The
platform they reuse is about 3,300 lines, and the trial changed its code in one place: the
runner's comparison of stored text.
