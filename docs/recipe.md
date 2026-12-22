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

Policies and read models get files of their own. A policy's scenarios, under `specs/workflows/`,
list every effect a reaction makes, in order. A read model's, under `specs/read-models/`, list
every row a reader of its tables sees afterwards, and what a live page is told.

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
| Rule one aggregate cannot see ("one inventory per SKU") | A rule in the vertical's service crate, at the hook where C# runs it, against a registry the service owns | Service tests, in memory and on PostgreSQL | Built (ADR 0008) |
| Policy | A process manager: its own event-sourced stream, commands sent with idempotency keys, an explicit compensation per failing step, timeouts through a delay queue | A workflow specification: one delivered event or timeout, and every effect it makes, in order | Built; runs live in the Workers host |
| Read model | A pure projection from each event to one change, its tables in memory and in SQL, the queries others make of it; the platform keeps the checkpoint | A read-model specification: given events, every row and notification afterwards, run in memory and against PostgreSQL | Built; runs live in the Workers host |
| External system | A port in the domain's terms and an adapter for it; outbound work leaves through the outbox | The adapter contract suite; the outbox row is written in the append transaction | The outbox and its relay built (ADR 0008); no external system in this domain yet |
| Actor | The actor id on every event's metadata, a permission per command and query, and a read model of who holds which role | The service's authorization tests against the C# policy, and the API's exchanges | Built (ADR 0010) |
| Hotspot | A decision recorded in `model.md`, usually with a scenario | Human review | |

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

**A policy** is built the same way, one agent per workflow, in its own crate under
`crates/workflows/`. Its order is the events and their codec, the messages it reacts to, the
error type, the state and `evolve`, and then the red run against a `react` that does nothing,
before the reaction itself. For order fulfillment that red run reported 118 problems, every one
of them an outcome and none a decode or replay failure.

**A read model** gets its own crate under `crates/read-models/`. Its order is the events it reads
and the change each makes, the projection, the rows, then the red run against tables that store
nothing, and then the in-memory tables and the SQL, until the specification passes in memory and
against PostgreSQL. The order list's red run reported 59 problems and the two lookups' 10 and 7.
Every scenario that expects a row failed. The seven that passed expect none.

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

Break the specification too, where another implementation replays it: write a wrong expectation
into a copy of the file and replay the copy against the original. The replay should flag that
scenario and no other. Replay an unmutated copy, written by the same code, first; until it
replays clean, a flagged mutant proves nothing.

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

## What the second trial showed

The C# domain's two policies went through the same steps: order fulfillment, with its four
compensation branches and two timeouts, and returns.

- **The specifications** came to 112 scenarios across 36 rules, written from the C# handlers and
  their tests. A workflow scenario lists every effect in order, so writing them down made the
  handlers' effect order explicit for the first time. The replay matches every one against the
  C# handlers.
- **The build** ran two agents at once, one per workflow, from the specifications alone. Both
  passed every scenario, and neither disputed one.
- **The friction** was documentation again, about twenty points: how an event with no fields
  encodes, how a C# enum is written, the layout of a workflow crate, a state the model left
  undescribed. The fixes are in `CLAUDE.md`, `docs/spec-format.md` and the model.
- **Mutation testing did the most work.** Ten mutations survived the first pass. Nine pointed at
  gaps: the order of sends within a batch, which error escapes and when, and a pipeline that
  never answers, which the format could not yet express and now can (`failed`). Each gap became
  a scenario, replayed against C# before a crate ran it. The tenth survivor could not be killed,
  and working out why found a requirement no test had stated: C# serializes every decision about
  one order under a lock, and the reactions are only correct under it. The Rust host takes the
  same lock (`specs/workflows/model.md`, hotspot 12).
- **An independent review** by a second model read each crate against its model and C#, and
  probed the inputs no scenario covers. It found nothing in returns and two defects in order
  fulfillment, both on histories no C# command handler writes. An order history listing one line id
  twice shipped in Rust and compensated in C#, which compares its outcomes, one per line id, with
  the order's line count; a scenario pins it now. A dispatch timeout read a shipment dispatched before it was scheduled
  and compensated, where C# does nothing. That one was fixed in the platform rather than the
  fold: the port replays every history it hands a workflow through the aggregate's own
  `evolve`, so a history the aggregate refuses fails the delivery whichever workflow reads it. A second
  review of the fixes found where such histories can come from after all: the C# Chapter 18
  migration writers can write an order placed with no draft, or drafted twice. Rust keeps
  refusing them, and the model now says what a migration into a Rust-served store must write.

## What the third trial showed

The read side went through steps two to five: the order list, and the two lookups the workflows
read.

- **The specifications** came to 63 scenarios across 24 rules, written from the C# projections
  and their tests. A read-model scenario lists rows in the text PostgreSQL returns, so the column
  rules had to be written down: an amount rounded to four places or refused, an instant cut to
  whole microseconds. Two rules came from asking PostgreSQL rather than reading C#. A total too
  large for its column fails even for an order already listed, because PostgreSQL converts the
  value before it looks for the existing row. An instant before 2000 drops its extra ticks toward
  2000, so it moves later rather than earlier. The replay runs every scenario against the C# projections in PostgreSQL
  and matches all 63.
- **The build** did not test step four's handoff. The agent that wrote the specifications also
  built the platform and the three crates, so nothing here shows yet that a fresh agent can build
  a read model from its file alone. The second vertical is where that gets tested.
- **Mutation testing found the blind spots again,** and both were in what the run could see, not
  in the code. A shipment's scheduled time taken from the delivery instead of the payload passed,
  because every scenario gave the event and its delivery the same instant; each lifecycle event
  now has a delivery time of its own. A row query that left its order to the database passed,
  because the test image's default collation sorts by byte, as `COLLATE "C"` does; the test
  cluster now uses ICU's `en-US`, which does not, and neither do the glibc and ICU locales
  production databases usually run. Two lessons for any vertical: when two inputs can differ in
  production, make them differ in the specification, and test against the settings production
  runs, not the image's defaults.
- **An independent review found what neither could reach,** because no scenario held the value.
  Npgsql writes `DateTime.MinValue` and `MaxValue` as PostgreSQL's `-infinity` and `infinity` and
  reads them back as the same two instants. sqlx wrote finite instants and could not read the
  infinities, so a row C# wrote at either endpoint would have stopped a Rust reader. Every
  instant column now goes through one encoding of Npgsql's rules, and each has a scenario that
  writes the last instant .NET holds. The review also found two notifications whose customer no
  scenario pinned, and a lookup that answered a blank SKU where C# refuses it. The lesson: the
  original platform's extreme values are values to specify, as a column's limits are.

## What the hosts showed

Live workflows and the two hosts went through steps two to five as well. The API's exchanges are
its specification: requests in order, each answer exact, and the events each run stored.

- **A host's answers are a specification like any other.** 28 scenarios under 12 rules came to
  146 checks, and a C# program replays them against C#'s Api, hosted in process on the same
  migrations: 117 match and 29 differ as ADR 0010 records. The replay showed what reading C#'s
  code had not: a quoted charset answered with 500, paths matched without regard to case or a
  trailing slash, and every event C#'s Api stores naming `Workers` as its source. Where C# reads
  a request leniently, the Rust host refuses it, and the replay keeps each difference named.
- **Some of the contract runs before the code.** The in-process host runs no Kestrel, so the
  replay cannot see what Kestrel refuses before C#'s code runs: a head too long, a Host missing,
  a client too slow. Those checks were first written from Kestrel's documented defaults. A probe
  that then sent heads to C#'s Api on a real Kestrel listener found the Rust host carrying out
  heads Kestrel refused: two Hosts over HTTP/1.0, Host values such as `[::]` that Kestrel's
  parser refuses, and absolute targets Kestrel reads only with a lowercase scheme. The rules were
  rewritten from Kestrel's source, and the probe now runs beside the replays. A review of the
  probe then found it blind twice over. It counted a head as let through only when the head was
  carried out, so a missed check on a path no route matches hid behind the router's 404. And it
  sent none of the heads hyper shortens before the checks see them, such as a length beside a
  Transfer-Encoding, which hyper drops unread. It now scores how far each host takes a head, and
  sends those. A vertical's hosts need such a probe from the start, because the documented
  defaults are not the whole contract.
- **Mutation testing found tests that could not fail.** Removing the bound on a request head's
  buffer passed, because every oversized head in the tests was refused by another check first;
  the test now sends a head that never ends. A bound too small for the longest head Kestrel
  accepts passed too, because hyper checks the bound only while a head is incomplete, and the
  test sent the head in one write; it now sends the head in two pieces. The bootstrap
  administrator's retry and its place before the catch-up changed nothing a test could see until
  one test raced two writers and another read the read model the moment the worker said it was
  ready. A behavior whose only effect is timing needs a test that observes the moment.

## What the rest of the read side showed

The other four read models C# keeps went through steps two to five, and so did the order's
history, which C# rebuilds from the order's stream instead of a read model.

- **The specifications** came to 178 scenarios across 51 rules, and the replay matches all 178
  against C#'s projections. PostgreSQL decided more of them than C# did: an `INTEGER` column
  refuses a sum outside 32 bits, a `JSONB` column prints a payload in its own key order, and a
  total its column cannot hold fails the placement even for an order whose header the tenant
  does not hold. That last one comes from how C#'s driver talks to the database. Npgsql sends
  each statement unprepared, so PostgreSQL fits the bound total while it plans, before it looks
  for the row. sqlx prepares the statement once, and after five runs PostgreSQL may plan it
  generically and fit the total only to a row it updates. The specification passed both ways,
  and only a test that ran nine placements on one connection told them apart. When the original
  leans on how its driver talks to the database, write the behavior down and carry it out on
  purpose.
- **Mutation testing found the third trial's two blind spots again, in new places.** Two reads
  passed with their `ORDER BY` removed: the planner walked the primary key, and the projection
  writes the timeline in position order, so the database's order agreed with the query's. Each
  test now analyzes its table, writes its rows out of order, and asserts first that PostgreSQL
  alone returns them so. A removal and an address change that ignored the tenant passed, because
  no scenario held the same order in two tenants when such an event arrived. Every column a
  statement filters on needs a scenario whose rows differ in that column alone.
- **The specification's own mutations need a control.** Wrong expectations written into a copy
  of the detail's file came back with 33 scenarios flagged in every run, because the runner read
  the file's decimals as floating point and wrote 12.50 back as 12.5. The runner now keeps each
  decimal as written, replays the unmutated copy first, and counts nothing until that copy
  replays clean. Then each of the 32 was flagged, and nothing else in its run.
- **An independent review found answers nobody had written down.** C# reads a status stored as a
  number, answers a currency that is not a code as a broken rule, and judges a customer's
  ownership from a first event this edition refuses to read. The Rust code writes none of those
  rows or streams, so no scenario held them; each is now an exchange. A query's specification
  includes the rows its read model never writes, as the original reads them, because a mistake
  made by hand reaches the page through them.

## What live updates showed

The last piece C#'s Web host needed was the API's answer to whether a user may follow a page.
It went through steps four and five as a route, a service method and the exchanges, and then
through a run of C#'s Web host itself.

- **A value the host fixes is one its exchanges cannot vary.** The route always asks in the
  default tenant, so two mutations that ignored the tenant passed every exchange: one read the
  order's header in the default tenant and one allowed in it, whatever tenant the service was
  asked in. A service test in a second tenant catches both. Test a value at the layer that takes
  it as input as well as at the layer that fixes it.
- **Two checks in a row need a case where they disagree.** The permission is decided before
  ownership. Every owner in the exchanges held the permission, and no user without it owned an
  order, so a mutation that dropped the permission check passed them all. A scenario now gives
  an order to an owner whose roles do not grant `ViewOrder`.
- **An end-to-end run needs its negative.** A page showing itself live proves little until the
  same page, with the route refused, shows itself not live and misses the change. Run that way,
  the order page kept its draft while the order moved on, so the live run's updates could only
  have come through the route and the notifications.

## What the status report showed

The worker's `--status` went through steps two to five: 16 scenarios replayed against C#'s own
readers, then the reads, the report and the binary.

- **The replay checks the logic, and only the real binaries check the process.** The replay ran
  C#'s readers and rules in process, and all 16 scenarios matched. Running C#'s built
  `Workers --status` beside the Rust binary against one database showed what no replay in process
  can. A malformed threshold makes C#'s check call itself unavailable. Ctrl-C does not interrupt
  C#'s check while its connection waits on a database that never answers, and SIGTERM ends it
  with nothing written. A report written to a pipe nobody reads still exits 0. Mask what depends
  on each process's clock and compare the rest byte for byte.
- **A driver's default is part of the contract.** The first check took thirty seconds to report a
  refused connection, because sqlx's pool tries again until its acquire timeout runs out, where
  Npgsql reports the refusal at once. A process test with a time bound found it, and one
  connection, tried once, fixed it.
- **A test that reads the constant it guards cannot catch a change to it.** No test let a check
  run out its thirty seconds, so a mutation that reported a timeout as an interruption survived.
  A unit test on a paused clock now waits out the deadline in no time. Its first version compared
  the wait with `STATUS_TIMEOUT` and passed when a mutation cut that constant to ten seconds; it
  now writes out the thirty seconds C# promises.
- **A filler must not pass for the value a rule reads.** Both runners filled each outbox row's
  event time with its enqueue time, a column no rule reads, so a reader that aged the head from
  the event would have matched every scenario. An outside review caught it, and the seeds now put
  the event decades before its enqueuing. The same review found the binary's tests parsing the
  report before checking it, which would let the binary rewrite the report unseen; they now
  compare its bytes.

## What the SQL Server event store showed

A second relational store behind the ports, shared row for row with C#'s adapter.

- **Replay the original on every store it offers.** The API's scenarios had only been replayed
  against C# on PostgreSQL. On SQL Server four of C#'s answers changed, each to a malformed
  history, because C# reads a bounded history with a different reader there. An exchange now
  records what C# answers per store.
- **Run both editions' binaries with data outside ASCII.** `jsonb` keeps a value and SQL Server
  keeps the text it is sent, so two editions that agree on every PostgreSQL row can still write
  different bytes. C# escapes every character outside ASCII and this edition did not, a
  difference no row on PostgreSQL shows.
- **A constraint behind a lock needs a writer that skips the lock.** Every append takes the append
  lock and reads the head first, so no concurrent test ever reaches the unique constraint, and a
  mutation that misnamed it survived. A test that inserts the rival row by hand reaches it.
- **A security setting needs a test that asks the server.** Turning encryption off, or trusting
  every certificate, broke no test, because each connection still worked. The tests now read the
  session's `encrypt_option` from the server and offer a certificate no authority signed.
- **A driver's future can be too large for the stack.** Signing in through `tiberius` builds a
  future large enough that a debug build overflowed a two-megabyte thread, and an async function
  carries it into every caller's. Boxing that one call fixed them all.
- **A contract case belongs to every adapter.** A mutation let one long command hold up every
  other worker on SQL Server. The case written for it went into the shared contract, where the
  PostgreSQL and in-memory queues now keep it too.

## What the KurrentDB event store showed

A store with a log of its own and nothing else, reached through a client that is less finished than
its server.

- **Read the client's source before trusting it.** The documentation says the client reconnects.
  The source shows it gives up for good when its first connection fails, ignores options it does
  not know, and panics on some it does. Each became a decision in the adapter and a test against
  a server that is late, paused or silent.
- **Test every operation that can meet a failure, one at a time.** A read that met a dead client
  replaced it, and the test passed. A mutation that let an append keep the dead client survived,
  because in every test a read had met it first. A host in the outage test now only ever writes.
- **Generate the inputs of a grammar two editions share.** Forty connection strings written by hand
  agreed. Of 1,856 generated ones, the first run found one kind that this edition alone took.
- **Measure what an ADR claims about a server.** C#'s record says the events of one append share a
  position. On the version both editions test against, each has its own, so a check that C#'s
  reasoning rules out was needed after all.
- **A field that means nothing on one store is null there.** The status report wrote 0 quarantined
  events on a store that has no quarantine, which reads as good news. C# writes null.

## What the DynamoDB event store showed

A store whose reads and writes keep different promises, tested against an imitation that keeps
better ones.

- **Read what a store promises about a read beside a write.** DynamoDB's transactions are atomic
  and its queries may still see half of one. Its documentation says so and LocalStack never shows
  it, so the tests take a row away while a read waits and put it back.
- **Check the request when the test server is kinder than the service.** Dropping the flag that
  asks for a consistent read broke no test on LocalStack, whose reads are always consistent. A test
  now reads what each request asks for.
- **Say who refuses a broken history, and test that they do.** The adapter's comment left a gap for
  the loader to judge, and no loader judged it. An outside review followed the comment and found a
  command decided on a state that had missed an event, on every store.
- **Follow a new table's first minute.** Its stream comes up after the table does, so the first
  run of its dispatch can fail where the next one works. A worker that took the first for fatal would
  not start.

## What a new vertical writes

| Writes | Reuses unchanged |
| --- | --- |
| `specs/{context}/model.md` and one scenarios file per aggregate | `kernel`: ids, timestamps, metadata, the aggregate and codec contracts, the store port |
| `crates/domain/{context}`: events, commands, errors, one module per aggregate | `scenarios`: the specification runner |
| A five-line `tests/specification.rs` per aggregate | `event-store-memory`, `event-store-postgres`, `event-store-sqlserver`, `event-store-kurrent`, `event-store-dynamodb`, `event-store-contract` |
| A wire test per crate, when another implementation shares the store | `application`: the command handler |
| `specs/workflows/model.md` and one scenarios file per policy | `process-manager`: the trait, the port, idempotency keys, the repository |
| `crates/workflows/{workflow}`: events, messages, errors, the reactions | `scenarios`: the workflow runner |
| One `specs/read-models/{read-model}.scenarios.json` per read model | `projection`: the trait, the store port, the in-memory store, catch-up, notifications |
| `crates/read-models/{read-model}`: the projection, its rows, its tables in memory and in SQL, its queries | `projection-postgres`, `postgres-testing`, and the read-model runner in `scenarios` |
| `crates/services/{vertical}`: the command catalog, the rules above the aggregates, the authorization policy, the delivery of events and timeouts | `application`: the command handler, C#'s request fingerprint, the hooks rules run at |
| `crates/hosts/{host}`: a worker and an API for the vertical, each a library and a binary, and `specs/api/exchanges.json` | `hosting`, `process-testing` |
| Later: adapters to its external systems | |

For the Order, that split came to 884 lines of domain Rust and a 1,075-line specification. The
trial's four aggregates added 2,299 lines of domain Rust and 1,627 lines of specification. The
platform they reuse was about 3,300 lines, and the trial changed its code in one place: the
runner's comparison of stored text. The two policies added 2,797 lines of workflow Rust and
4,470 lines of specification, against a platform that grew to about 5,500 lines with the
process-manager crate and the workflow runner. The three read models added 1,205 lines of
read-model Rust and 1,033 lines of specification, and the platform grew to about 7,000 lines with
the projection crates and the read-model runner. The live workflows and the two hosts added a
2,448-line service crate and 4,526 lines of hosts, counting every file under `src/` with the unit
tests in it, and by that count the platform reached about 11,200 lines. The other four read
models added 3,718 lines of read-model Rust and 3,501 lines of specification. With them and the
order's history, which is 428 lines, the service crate came to 3,444 lines and the hosts to 5,151,
and the platform grew to about 11,900 lines with its new column rules and the stream window.
Live updates added 144 lines to the service crate and 92 to the hosts, and moved the kernel's
Guid rule into a function of its own. The status report added 625 lines to the hosts and a
245-line specification, and its three reads took the platform to about 12,000 lines.
