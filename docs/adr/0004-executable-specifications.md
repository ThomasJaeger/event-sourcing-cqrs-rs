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
