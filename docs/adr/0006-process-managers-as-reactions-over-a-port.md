# 0006. Process Managers as Reactions over a Port

## Status

Accepted (December 2026)

## Context

A policy on the event storming wall ("whenever an order is placed, authorize its payment") runs
as a process manager (Chapter 10). It reacts to events other aggregates record, and to timeouts it
set for itself, by sending commands, and it keeps its progress on its own event-sourced stream.
The C# reference has two: order fulfillment, with four compensation branches, and returns.

A process manager does more than decide. Between two of its own events it reads other aggregates,
looks up which inventory holds a SKU, sends a command and acts on the answer, and schedules or
cancels a timeout. The order of those effects is part of the behavior. A workflow that mints a
payment id must save it before sending the command that carries it; the other order sends a second
authorization after a crash between the two. A test that checks only the final state cannot see
that difference, and neither can an agent reading such a test.

The C# handlers take each collaborator as its own injected service: two repositories per
aggregate type, a command bus, a delay queue, two lookup stores, a workflow lock.

## Decision

**One port.** A process manager implements `ProcessManager` from the `process-manager` platform
crate. `evolve` applies its own events, as an aggregate's does. `react` answers one delivered
event or timeout, given the cause (the delivered message's ids, tenant and instant) and a
`WorkflowPort`. Everything a reaction touches is a method of the port: another aggregate's
history, its own stream's load and save, a lookup table, a command send, a timeout's schedule and
cancel, and a fresh id. Every method takes `&mut self`, so a reaction's effects happen one at a
time, in the order the code makes them.

**Histories, not states.** A reaction reads another aggregate as its decoded history and folds the
facts it needs. It never sees the other aggregate's state type, so an aggregate's state stays
what its own decisions read, and the workflow names exactly which facts it depends on. The port
answers with a `History<A>`, which only `History::replay` builds: it runs the events through the
aggregate's own `evolve`, and a history the aggregate refuses fails with `PortError::Corrupt`. A
fold therefore never sees a history the aggregate could not load for a command, no fold repeats
the aggregate's refusals, and no port can hand over a history it skipped, as `Process<P>` already
guarantees for the workflow's own stream. An independent review found the order fulfillment crate folding a
shipment that was dispatched before it was scheduled, and compensating on it. Moving the refusal
into the port closed that class of defect for every fold, where fixing the one fold would have
left the next one open.

**Its own stream and append path.** A process manager's stream carries the `pm-` prefix, and its
events go through `append_process_manager_events` and `read_process_manager_stream` on the
`EventStore` port. The aggregate path refuses `pm-` streams and this path refuses anything else.
A process manager's events write no outbox row and never appear in `read_all`, as in C#, where
the two event hierarchies are kept apart by type. `ProcessManagerRepository` stamps metadata the
way C# does: the first event of a save names the delivered message as its cause, each later one
names the event before it, and the actor is the workflow's system actor.

**Idempotency keys.** A command carries `{stream}:{step}`, or `{stream}:{step}:{item:N}` when one
step sends a command per item. The text equals the key C# derives, so either implementation's
receipts deduplicate the other's sends. A key is refused if it is longer than 200 bytes, the
narrowest key column, or contains NUL.

**Commands have a stored form.** `Command::encode` writes the snake_case JSON C# writes into its
delay queue. The specification runner compares sends by that text, and the delay queue will store
it. `Timestamp::plus` computes a timeout's instant and refuses one past the year 9999, the last
instant a .NET `DateTime` holds.

**Executable workflow specifications.** A workflow's behavior is
`specs/workflows/{workflow}.scenarios.json`. A scenario sets up a world (streams, lookup tables,
how the command pipeline answers each key, the ids the reaction will mint), delivers one message,
and lists every effect in order. `scenarios::verify_process_manager` runs it. The world answers
every call at once, so the runner polls the reaction once with a no-op waker; a reaction still
pending after that waited on something outside its port, and the scenario fails. A send's answer
is accepted, rejected, a write conflict, or a failure to answer at all. Only the first three are
business answers. A failure to answer reaches the reaction as `PortError::Failed`, which shows the
failure's own text and must escape unrecorded, because C# lets that exception propagate and the
outbox redelivers the event. `tools/csharp-scenario-replay` runs the same files against the C#
handlers.

**Workflow crates.** Each process manager is a crate under `crates/workflows/`, a third kind
beside platform and domain crates (ADR 0003).

## Alternatives considered

**Effects as return values.** A pure function from state and message to a list of effects would
be easier to test than a port. A workflow needs the answer to a send before it decides the next
step, though: a refused authorization cancels, an accepted one waits. A pure function would need
a protocol of rounds, effects out and answers in, which is the port with more ceremony.

**One trait per collaborator.** Separate traits for the repositories, the bus and the delay queue
mirror the C# services. They spread what a reaction may touch across several signatures, and a
test needs a fake for each, all agreeing on one world. One port keeps one fake and one list.

**A runtime in tests.** Running reactions on tokio would let one wait on a timer or a socket. One
poll with a no-op waker proves it waits on neither, and keeps the specification runner free of a
runtime.

## Consequences

- The two specifications hold 112 scenarios across 36 rules: order fulfillment 87 across 26,
  returns 25 across 10. The replay matches every one against the C# handlers, and it caught each
  of nine kinds of planted error: an instant off by one tick, two effects swapped, a missing
  minted id, a changed key, a decimal's scale, an extra effect, a missing error, a wrong error
  message, and a send moved. Twelve scenarios pin the line dispatch (batches, SKU groups, which
  error escapes, and when) and five pin a pipeline that never answers.
- Mutation testing measured the specifications. All 31 mutations of the returns crate fail its
  tests; seven did only once the dispatch and pipeline-failure scenarios were added. Of 42
  mutations of the order fulfillment crate, 41 fail its tests. The survivor sends a cancelling
  workflow's authorization through the cancelling routine instead of straight to compensation 2,
  and no history reachable under the per-order lock tells the two apart
  (`specs/workflows/model.md`, hotspot 12).
- The effect order of the C# handlers is now written down. It was implicit in the code before,
  and tests that assert on final state never pinned it.
- A batch's SKU groups run one after another in Rust, where C# runs them at once. Behavior on
  errors is kept: an error stops only its own group (`specs/workflows/model.md`, hotspot 3).
- The workflows do not yet run live. Delivery needs the outbox relay and the delay queue, a
  production port over the event store and the command pipeline, the two lookup projections,
  command idempotency, the rules C# keeps above the aggregates (`specs/workflows/model.md`,
  hotspot 1), and the per-order workflow lock (hotspot 12). `docs/PLAN.md` orders them.
