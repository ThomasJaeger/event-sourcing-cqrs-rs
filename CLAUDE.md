# CLAUDE.md

This file instructs Claude Code and other agents working in this repository. Read it before
writing any code.

## What this repository is

The Rust implementation of the reference architecture from *Event Sourcing & CQRS: A
Comprehensive and Practical Guide to Deeper Insights in Your Software Solutions* by Thomas
Jaeger. The C# reference implementation is the original. This one follows the same patterns,
writes the same event JSON, and runs on the same PostgreSQL schema (ADR 0001).

It is also a target. A domain modeled through event storming is implemented here by following
`docs/recipe.md`, with agents doing most of the typing inside gates that machines enforce. Every
line is written as if it were already running in a production service the reader operates.

## Reading order

1. `docs/writing-style.md` for the style of everything you write: chat, comments, docs, commit
   messages. It is a transcript and the only source; there is no bullet summary of it.
2. This file.
3. `docs/recipe.md` for the process, from workshop to running code.
4. `docs/spec-format.md` for the executable specification format.
5. `docs/PLAN.md` for what is built and what comes next. Work outside the next increment is out
   of scope until the plan says otherwise.
6. `docs/adr/` for the decisions. An ADR is the authority on its subject.
7. The `specs/{context}/model.md` of the context you are working on, and its scenarios files.
8. `crates/domain/sales`, the worked example. Where a convention below leaves a choice open, do
   what Sales does.

## Authorship and confidentiality

Thomas Jaeger is the sole author. Never add a co-author trailer, a tool signature or an AI credit
anywhere: commits, pull requests, docs, comments, generated files. Commit with the configured Git
identity, and only when asked.

Never name a consulting client, employer or engagement anywhere in this repository or in chat.
When a decision draws on one, generalize it ("a production adopter"). Product and library names
(PostgreSQL, KurrentDB, sqlx) are fine.

## Two kinds of crates

ADR 0003 splits the workspace.

- **Platform crates** (`crates/platform/`): `kernel`, `scenarios`, `event-store-memory`,
  `event-store-contract`, `event-store-postgres`, `application`. They know no domain. A change to
  one needs an ADR, or an amendment to the ADR that owns it.
- **Domain crates** (`crates/domain/`): one per bounded context, plus `shared-kernel`. A domain
  crate depends on `kernel`, `shared-kernel` and the value crates in ADR 0005 (`serde`,
  `serde_json`, `rust_decimal`, `thiserror`, `uuid`). It never depends on an adapter, `sqlx`,
  `tokio` or anything else that performs I/O.

When your task is a domain crate, platform crates are out of bounds. If the platform does not fit
the domain, stop and say what does not fit. Do not work around it in the domain crate.

## The specification is the authority

Each aggregate has `specs/{context}/{aggregate}.scenarios.json`, written with the domain expert
before the code. The aggregate is done when the specification passes.

Never edit a specification to make code pass. If you believe a scenario is wrong, stop, name the
scenario and say why. The domain expert decides. A new rule starts as a new invariant and its
rejecting scenario, then the code.

## The gates

Work is finished when all three pass, run from the repository root:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

The test run needs Docker; without it the PostgreSQL suite fails to start its container. If that
happens, say so and do not report the work as verified.

When several agents build different crates at once, each runs the gates for its own package with
a target directory of its own, so no build waits on another's lock:

```sh
cargo fmt -p {crate} --check
CARGO_TARGET_DIR=target/agents/{crate} cargo clippy -p {crate} --all-targets -- -D warnings
CARGO_TARGET_DIR=target/agents/{crate} cargo test -p {crate}
```

Whoever brings the work together runs the three workspace gates once at the end.

## Test first

Write the failing test before the production code, run it, and record how it failed. For an
aggregate, the red run is the specification against a `decide` that returns `Ok(Vec::new())`. The
problems it reports must all be outcomes; a decode or replay failure means the codec or the file
is wrong, and that gets fixed before `decide`.

The codec comes first, and its first red is a compile error: the wire test names types that do
not exist yet. After that it fails on the fixtures until every shape matches.

Tests assert on behavior a caller depends on. A test that passes against a stub proves nothing.
After green, break the code on purpose (swap two checks, change a rounding mode, drop a state
change) and confirm a test fails. Restore the code and say what you tried.

Test names are sentences with underscores: `a_stale_expected_version_is_a_concurrency_conflict`.

## Aggregates

ADR 0002 defines the shape.

- `decide(&self, command, context)` enforces invariants and returns events or a domain error. It
  never mutates and never reads a clock; the instant comes from `DecisionContext`.
- `evolve(&mut self, event)` is the only way state changes. It never re-checks a business rule,
  because history written under an older rule must still replay. It refuses only a change before
  creation or a second creation event.
- The state holds only what some decision reads. Everything else stays in the events.
- Commands and events are closed enums matched exhaustively, so a new variant breaks every match
  that forgets it. A wildcard arm over one is allowed only where every other variant has the same
  answer by definition, such as any event arriving before the creation event.
- The check order inside a command decides which error the user sees. Follow the order the
  specification pins.
- A second creation command for an existing id is refused before any other check:
  `already_drafted`, `already_created`. C# leaves it to the event store (ADR 0001).
- An aggregate without a creation event of its own opens on its first event. The first
  `RoleAssigned` creates a user's roles; `evolve` refuses only a change that comes before it.
- After creation, the ids an event records come from the state. The command's id only addressed
  the stream.
- An aggregate never calls another aggregate. Work across aggregates belongs to a process manager.

## Events and the wire contract

Events are facts. Never change a stored event, delete one or rewrite a stream. A correction is a
new, compensating event.

The stored JSON is shared with the C# implementation (ADR 0001): snake_case names, Money with its
computed members, seven-digit timestamps, lowercase hyphenated GUIDs, the C# stream id forms.
Storage names and schema versions equal the C# registrations.

- A changed event gets a new schema version and an upcaster from the old one. The old version
  stays readable forever, and the specification keeps a scenario whose `given` uses it.
- `fixtures/wire/csharp/` is generated from the C# types by `tools/csharp-wire-fixtures`. Never
  edit a fixture by hand.
- A payload is decoded strictly: a missing field is a malformed payload, an unknown field is
  ignored.
- An aggregate's `STREAM_PREFIX` is its C# class name in lowercase with nothing between the
  words: `order`, `userroles`. The wire test checks it against
  `fixtures/wire/csharp/StreamIds.json`.
- Commands have a stored form too, the snake_case JSON C# writes into its delay queue, so they
  derive `Serialize` as well as `Deserialize`. A command refuses unknown fields at its top level,
  so a misspelled field fails instead of defaulting. A value type a command shares with an event,
  such as a shipment line, follows the event rule and ignores them.

## Migrations

`migrations/` holds the C# schema files byte for byte, applied by a runner that keeps the C#
ledger and checksums. An applied migration never changes; the runner refuses a database whose
ledger no longer matches. While the database is shared with C#, a schema change is a new
numbered file made in the C# repository first and copied here, and the embedded file list in
`event-store-postgres` gains its entry.

## Error handling

- No `unwrap`, `expect` or `panic!` outside tests. The workspace lints deny them. A failure is a
  named error value, defined with `thiserror`.
- Every rule has a stable code from `DomainError::code()`, and every rejection carries the
  message the business uses. A variant is one way to break a rule and holds what its message
  needs. Variants may share a code: `empty_id` covers every nil id, each message naming its
  field. Specifications match the code and the message; API responses match the code.
- Never discard a `Result`. `let _ =` on a fallible call is a defect.
- No defensive fallbacks that hide bad input. Bad input produces a clear error at the boundary
  that owns it.
- Errors and logs never carry secrets or connection strings.

## Async

- Adapters and hosts are async; domain crates are synchronous and pure.
- No fire-and-forget. A spawned task is awaited or owned by something that awaits it.
- Never hold a lock across an `.await`. The lint denies it for `std` locks; apply the same rule
  everywhere.
- Long-running loops stop at every iteration boundary when asked to shut down.
- SQL in production code is a string literal with bound parameters. Never format input into a
  statement.

## Event store

- Every adapter runs `validate_append` first and passes `event-store-contract`. A new adapter is
  done when the contract passes against it unchanged.
- Appends are atomic per stream. A stale expected version is `AppendError::Concurrency`, and
  nothing is written.
- The outbox row is written in the same transaction as the event.
- Streams prefixed `pm-` belong to process managers. The aggregate append path refuses them and
  `read_all` never returns them.
- Integration tests run against real stores in containers. Never mock a store.

## Naming

- Commands are imperative: `PlaceOrder`. Events are past tense: `OrderPlaced`. Aggregates are
  nouns: `Order`.
- Error codes are snake_case rule names: `no_lines`, `not_draft`.
- An aggregate's enums carry its name: `OrderCommand`, `OrderEvent`, `OrderError`.
- A crate with one aggregate keeps `commands.rs`, `events.rs`, `error.rs` and the aggregate's
  module side by side in `src/`. A crate with several gives each aggregate `src/{aggregate}.rs`
  and puts its three files under `src/{aggregate}/`.
- Use the words the business uses. A name the domain expert would not recognize is a defect.

## What not to do

- **No new dependencies without asking.** Adding a crate means asking first and amending ADR 0005
  in the same change, with the reason.
- **No CRUD with extra steps.** A command that sets fields and records a `FieldsUpdated` event is
  not a command. Commands carry business intent.
- **No abstractions ahead of need.** A trait or type parameter earns its place when two concrete
  cases already need it.
- **No placeholders.** No `todo!()`, no stub that returns a default, no "TODO" left in finished
  work. If something is incomplete, say so plainly.
- **No features outside the plan.** `docs/PLAN.md` defines the next increment. Do not pull later
  work forward.
- **No comments that restate the code.** Comments explain why. Name the book chapter a pattern
  comes from when it helps a reader find it: `// Pattern from Chapter 11: upcasting`.
