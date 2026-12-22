# 0004. Executable Specifications

## Status

Accepted (December 2026)

## Context

Event storming produces a model on a wall: commands, events, invariants, policies. Between that
wall and working code, rules get lost. Someone drops an edge case, two rules are checked in the
wrong order, or a rejection message drifts from the one the business wrote down. Unit tests
written after the code catch what the author thought of. When an agent writes the code, the tests
it writes for itself prove even less.

## Decision

Each aggregate is specified in `specs/{context}/{aggregate}.scenarios.json` as Given-When-Then
scenarios in the stored wire format. `docs/spec-format.md` defines the file. The `scenarios` crate
runs it against the aggregate, and the domain crate's test suite runs the runner.

The runner checks the behavior and the specification:

- every scenario's outcome: recorded events compared as typed values and then as the text they
  would be stored as, a rejection by its code and message;
- every rejecting scenario names a declared invariant, and every invariant has at least one;
- every command succeeds in at least one scenario, and every event is recorded by at least one;
- every recorded event survives its own encoding and applies back onto the state that decided it.

The specification is written before the code and changed only with the domain expert. An agent
that thinks a scenario is wrong stops and says so. It does not edit the file to make it pass.

## Consequences

- The Order specification was ported from the 27 C# `OrderTests` cases and widened to 99
  scenarios. The other four aggregates were specified from the C# code and its tests.
- Every specification is replayed against the compiled C# aggregates by
  `tools/csharp-scenario-replay`, which sorts each scenario into matched, explained or
  unexplained. Explained means a difference ADR 0001 records, such as a second creation refused by
  the C# store instead of the aggregate. All five files: 264 scenarios, 255 matched, 9 explained,
  none unexplained. The replay compares decimals with their scale, so the text of every amount in
  a specification is what C# writes.
- Typed comparison alone was too loose. Money compares by value, so a `decide` that dropped an
  amount's trailing zeros passed while storing different bytes than C#. The stored-text
  comparison closes that, and with the replay it makes a chain: C# writes what the specification
  says, and Rust writes what the specification says.
- The red run is honest. Against a `decide` that records nothing, the Order specification reported
  115 problems: 99 failing scenarios, 8 commands never shown succeeding, 8 events never recorded.
  Every aggregate built since failed every one of its scenarios the same way, so no scenario
  passes by accident.
- A passing specification can be checked for teeth. Four deliberate mutations of the Order code
  (check order, rounding mode, a missing rule, a dropped state change) each failed it.
- The runner is tested the same way. Each of its tests breaks a passing specification in one
  place, or wires one defect into a small aggregate, and expects the problem named. Ten
  deliberate mutations of the runner each failed at least one of those tests.
- The file is language-neutral. Commands and events are addressed by wire name, so another
  implementation of the same model can run the same file.

## Amendment: workflows (December 2026)

Process managers are specified the same way, in `specs/workflows/{workflow}.scenarios.json`, and
`scenarios::verify_process_manager` runs the file (ADR 0006; `docs/spec-format.md`, "Workflows").
A workflow scenario lists effects where an aggregate scenario lists events: every send, schedule,
cancel and save, in the order the reaction makes them, because the order is behavior. Sends
compare by the command's stored text, so every command now has one (`Command::encode`).

- The replay runs both workflow files against the C# handlers, in a world built from each
  scenario, and requires the same effects in the same order. With the aggregates, the seven files
  hold 376 scenarios: 367 matched, 9 explained, none unexplained.
- Mutation testing keeps the files honest here too. A mutation a specification cannot see is
  either a scenario to add or an equivalence to explain. The first pass over the two workflow
  crates left ten survivors. Scenarios added since catch nine of them, and each was replayed
  against C# before a crate ran it. The tenth is explained in `specs/workflows/model.md`,
  hotspot 12.

## Amendment: read models (December 2026)

Read models are specified the same way, in `specs/read-models/{read-model}.scenarios.json`, and
`scenarios::verify_read_model` runs the file (ADR 0007; `docs/spec-format.md`, "Read models").
A read-model scenario delivers stored events at given positions and lists what a reader of the
tables sees afterwards: the checkpoint, every row of every table in PostgreSQL's text, and the
notification the last delivery published. Rows compare as text because the text is what a
reader gets: a total of `37.50` reads back as `37.5000`.

- Each read-model crate runs its file twice, in memory and against PostgreSQL 16, so the
  in-memory tables cannot drift from the SQL unseen.
- The replay runs the three read-model files against the C# projections and their PostgreSQL
  stores, in PostgreSQL 16 in a container. This is the replay's first package,
  `Testcontainers.PostgreSql` at 4.14.0, the version the C# tests pin. With the earlier files,
  the ten files hold 439 scenarios: 430 matched, 9 explained, none unexplained. A run over 36
  deliberately wrong read-model expectations flagged every one of them and nothing else.
- Mutation testing caught all 49 mutations of the three read-model crates. The first pass left
  two survivors, and each exposed a weakness in what the run could see. A projection that took a
  shipment's scheduled time from its delivery instead of its payload passed, because the
  scenarios gave the event and its delivery the same instant. Every lifecycle event now carries a
  delivery time of its own, and three mutations of the same kind were added and caught. A row
  query that left its order to the database passed, because the test image's default collation
  sorts by byte. The test cluster now uses one that does not (ADR 0007).
- An independent review then found what neither run could reach, because no scenario held the
  value: Npgsql stores `DateTime.MinValue` and `MaxValue` as the infinities, and sqlx could
  not read those back. Its fixes added six order-list scenarios and 23 mutations across the
  read-model and platform crates, all caught. Two were caught only after their tests were
  tightened. A read of an instant beyond .NET's range passed because PostgreSQL refused the
  untyped statement before the decode ran. A write of `DateTime.MinValue` that skipped the
  encoding passed because `-infinity` and the finite first instant read back alike. Every
  instant column now has a scenario that writes `DateTime.MaxValue` last, which reads back whole
  only from `infinity`.
