# 0002. Aggregates as Decide and Evolve

## Status

Accepted (December 2026)

## Context

The C# aggregates are classes deriving from `AggregateRoot`. A command method checks invariants,
raises an event, and the raised event mutates the instance through `Apply`. State and behavior
live together, and the uncommitted events sit in a list on the instance until the repository
saves them.

Rust can express the same pattern more directly. Commands and events can be closed enums, so a
`match` that forgets one fails to compile. A function that cannot mutate its input cannot
half-apply a decision.

## Decision

An aggregate implements `kernel::Aggregate` as two functions over its own state:

- `decide(&self, command, context) -> Result<Vec<Event>, Error>` enforces the invariants and
  answers with new events or a rule violation. It takes `&self` and cannot mutate.
- `evolve(&mut self, event) -> Result<(), UnexpectedEvent>` is the only way state changes. It runs
  for events just decided and for events replayed from the store alike.

`decide` returns errors as values. Each error variant is one rule and carries a stable code
through `DomainError::code()`, such as `not_draft`. Specifications and API responses match on the
code; the message can change.

`evolve` never re-checks business rules. History written under an older rule must still replay.
It refuses only what makes the state meaningless: a change to an aggregate that was never created,
or a second creation event. The handler reports that as a corrupt stream instead of guessing. An
aggregate whose first event also serves later, as UserRoles' first `RoleAssigned` opens the
record and every later one adds to it, has no second creation to refuse.

The state holds only what some decision reads. The Order keeps line ids, quantities and prices,
and whether an address is set. The SKU and the address text live in the events and the read
models.

`DecisionContext` carries the instant and the entry channel, so a decision never reads a clock.

## Consequences

- An aggregate is testable with values alone. The Order's 99 scenarios run in about ten
  milliseconds.
- Adding a command or an event breaks every `match` that does not handle it, encoding included.
  The one wildcard is deliberate: before the order exists, `evolve` refuses every event but the
  draft, and a new event belongs in that refusal.
- The handler's load, decide and append path is one generic function for every aggregate.
- A reader coming from the C# code finds the same rules in the same order. The check order inside
  each C# method decides which error wins, and the Rust `decide` arms follow it line for line.

## Amendment: a stream that misses a version (December 2026)

The handler takes the head from the stored versions and refuses a stream that skips one, with
`ReadError::MissingVersion`, before `evolve` sees an event. It used to take the last row's version for
the head whatever came before it, so it could decide on a state that never saw the missing event and
append after it. An outside review of the DynamoDB store found this, and it held on every store
(ADR 0016).
