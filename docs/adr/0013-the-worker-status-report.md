# 0013. The Worker Status Report

## Status

Accepted (December 2026)

## Context

C#'s operators check a worker with `Workers --status`. The mode reads the shared database and
exits without migrating it, starting a consumer or writing anything. It prints one line of JSON
that says what the worker has left to do, and exits with a code a monitor can act on. C#'s README
gives the codes: 0 for Idle or Processing, 2 for a quarantine or for work waiting at least the
threshold, 3 when the feed could not establish an age, 1 for a failed check and 78 for a missing
connection setting.

On the PostgreSQL provider the report rests on three reads, each in the adapter that owns its
table:

- the outbox: the first unsent row in the order rows were enqueued, with its position, enqueue
  time, attempts and retry time; the latest time any row was sent; and the rows in quarantine;
- the delay queue: the commands due by the database's clock and neither dispatched nor
  cancelled, the earliest due time among them, and the rows in quarantine;
- the checkpoints: every projection's position and the last time it applied an event.

`WorkerHealthReader` reads the checkpoints first, then the outbox, then the delay queue, and
stamps the observation last. `WorkerHealth` decides from what they found. The worker needs
attention when either quarantine holds a row, or when the head's age or the oldest overdue
command's age reaches the threshold. An age runs from the head's enqueue time, or from the
earliest due time, to the observation, and is zero for a time after it. A worker that does not
need attention is Processing while a row is unsent or a command is overdue, and Idle otherwise,
however old its checkpoints. The threshold is `WorkerHealth:AlertAfterSeconds`, a minute unless
it is set.

ADR 0009 deferred the mode. Until now a deployment checked a Rust worker by running C#'s
`Workers --status` beside it, which works because both editions write the same tables.

## Decision

**A flag on the worker's binary, checked in C#'s order.** `workers --status` reads the settings
first and exits 78 on a refused one. It then exits 64 (`EX_USAGE`) with `Usage: workers --status`
when any other argument comes with the flag. The line names this binary, where C#'s names
`Workers`. Only then does it check, within thirty seconds. The flag is matched as C# matches it,
exactly and in any position, so `--STATUS` takes the worker's path.

**A signal ends the check at once and says so.** SIGINT or SIGTERM cuts the check short with exit
code 1, and the reason says the check was interrupted rather than that it failed. C#'s Ctrl-C
cancels its check's token, but a connection to a database that never answers does not heed it:
the check waits out Npgsql's fifteen-second connection timeout and exits 1 naming
`NpgsqlException`. SIGTERM ends C#'s check by the signal itself, with nothing written, which a
shell reports as 143.

**Each read lives with its table and runs C#'s statement.** `event_store_postgres::dispatch_health`
reads the outbox and `schedule_health` the delay queue. `projection_postgres::consumer_progress`
reads the checkpoints. Each takes any executor and answers C#'s record, its members as nullable as
they are there. None claims a row or takes a lock, so a check runs beside a worker at work. This
is the platform change (ADR 0003): three functions and the three types they answer.

**The head is the oldest unsent row, waiting or not.** The outbox's head is the first unsent row
by `outbox_id`, the order of enqueueing. A row waiting out a retry stays the head, because the
relay delivers in that order and no row passes an earlier one that waits. The head's age runs
from `enqueued_utc`, the database's time of the insert (migration 0032), and never from the
event's `occurred_utc`, which can record a business fact far older than the append.

**The report and its rules live in the host.** `workers::status` holds `WorkerHealth` with C#'s
rules, the threshold and `check`, which connects, reads and stamps the observation last. Only the
worker reads the report. C# keeps its report in a shared library because its admin console shows
it too. Nothing in the report belongs to the order vertical, so it moves to a platform crate when
a second reader arrives: this edition's console, or a second vertical's worker.

**C#'s third state does not arise here.** (It does on DynamoDB; see the amendment below.) C#'s `Unknown`, with exit code 3, is for a feed that
cannot establish an age, and only its DynamoDB reader reports one. PostgreSQL's outbox always can,
so this edition has no such state. Its report writes `"incomplete":false`, as C# writes it on this
provider.

**C#'s text, byte for byte.** The report is one line, its members in the order and case
System.Text.Json writes `WorkerHealth` with `JsonSerializerOptions.Web`. An instant is written
with `+00:00` and its fraction trimmed, as .NET writes a `DateTimeOffset` read from a UTC column.
A span is written in .NET's constant format, `[d.]hh:mm:ss[.fffffff]`. Nulls are written out. The
observation is the one difference. It comes from this edition's clock, which counts microseconds
where .NET counts 100-nanosecond ticks, so it has at most six fraction digits, and an age measured
to it ends in 0.

**One connection, tried once.** The check opens a single connection and no pool. sqlx's pool
tries a refused connection again until its acquire timeout runs out, which would leave a monitor
waiting thirty seconds to hear what Npgsql reports at once. The connection is closed once the
reads are done, and a close the server misses changes nothing that was read.

**The threshold is read as C# reads it and refused at startup.** `WorkerHealth__AlertAfterSeconds`
is read as `int.TryParse` with `NumberStyles.None` reads it: ASCII digits alone, with no sign,
space or separator, naming 1 to 2147483647 seconds, leading zeros allowed. The name is read as
written, where .NET's configuration also takes it in other letter cases. Both modes read the value
and refuse a bad one with 78 before anything connects, naming the key and the value. C# refuses it
later: its worker migrates the database and then fails to build its host, exiting 1, and its
`--status` exits 1 with `Worker status unavailable (InvalidOperationException)`.

**Every reason goes to standard error, in words.** The mode starts no log, so standard output
carries the report alone. A failed check writes C#'s sentence, `Worker status unavailable (...).
Check configuration, migrations and connectivity.`, with the error chain in the parentheses where
C# writes the exception's type name: `could not connect to PostgreSQL: error communicating with
database: Connection refused (os error 111)`, say. Neither repeats a connection string. A report
that cannot be written, to a pipe nobody reads say, exits 1 and says why, because a code that
claims a report was delivered when none was misleads the monitor. C#'s console drops such a
write without a word and exits with the report's code.

## Alternatives considered

**Use a pool, as the worker does.** The check would share the worker's connection code, and a
monitor would wait half a minute for every refused connection.

**Refuse the threshold where C# does.** The exit codes would then match C#'s, and an operator
would learn of a typo from a check that calls itself unavailable, or from a worker that migrates
and then stops. Refusing it first names the key.

**Read the threshold in the check alone.** The worker itself never uses it. A value the worker
accepted would then fail the first time a monitor ran the check, and C# refuses it in both modes.

**Write C#'s type names.** Matching C#'s text would take a made-up mapping from sqlx's errors to
.NET's exception types, which would say less than the chain does.

**Keep an `Unknown` state for parity.** No code path would reach it until an event store that
cannot establish an age arrives, and that store can bring it.

## Consequences

- `specs/workers/status.scenarios.json` holds 16 scenarios under 8 rules: an idle worker, work
  younger than the threshold, work at the threshold and a microsecond short of it, a threshold
  from the setting and one longer than a day, both quarantines, the head waiting out a retry
  while a later row carries a lower position, commands dispatched, cancelled or due later, the
  earliest of those overdue, ages that would be negative, and the checkpoints in name order. Each
  names its rows, its exit code and the whole report.
- `tools/csharp-scenario-replay` replays the file through C#'s own readers and `WorkerHealth`,
  with the observation fixed, seeding the rows with the statements the Rust runner uses. In both,
  every outbox row's event occurred decades before the row was enqueued, so a reader that aged
  the head from the event would misreport every scenario with a head. All 16 match. Across
  sixteen files, 641 of 650 scenarios match C# and nine differ as ADR 0001 records.
  Eight deliberately wrong copies of the file each failed the replay, one for each of: a span's
  form, the exit code, member order, the offset, checkpoint order, a member left out, the head
  and the overdue count.
- `crates/hosts/workers/tests/status.rs` runs the same file against PostgreSQL and compares each
  report, byte for byte, with the expected one written without spaces, and its exit code.
  `tests/status_process.rs` runs the binary: 78 before 64, 64 for another argument in any
  position, `--STATUS` taking the worker's path, a refused connection failing at once, a database
  no one migrated naming the table it could not read, SIGINT and SIGTERM, a report nobody reads,
  the threshold taken from the environment, and the report's bytes as the one line on standard
  output, with only the observation set aside once its form is checked.
  A unit test runs a check against a listener that never answers, on a paused clock, and finds it
  gives up at thirty seconds.
- C#'s built `Workers --status` and this edition's binary read one container in turn. On four
  states, they printed the same bytes once the observation, and the overdue age measured to it,
  were masked, and exited alike: an empty database; quarantines, a head waiting out a retry and
  three checkpoints; the same with a command overdue since March; and a lone future head. They
  agreed on 2 for a row older than a threshold of one second, on 64, though C#'s usage line names
  `Workers`, on 78 for an unset connection string, and on 1 for a database no one migrated and
  for a refused connection. They differed on a threshold of `5m` as recorded above, C# exiting 1
  and this edition 78.
- A second run compared the two when interrupted and when nobody reads the report. Against a
  listener that never answers, this edition exited 1 the moment SIGINT or SIGTERM arrived, a
  second and a half in. C# exited 1 with `NpgsqlException` fifteen seconds in on SIGINT, and died
  by SIGTERM with nothing written. With standard output a pipe whose reading end was closed, C#
  exited 0 on an idle database and said nothing, and this edition exited 1 naming the broken
  pipe.
- Mutation testing caught all 44 mutations of the rules, the text, the three reads, the setting
  and the binary's arguments, streams and exit codes. Of the first 39, one survived: a check that
  timed out reported itself interrupted, because no test let a check run for thirty seconds. A
  unit test on a paused clock now does. It caught that mutation, and a second that cut the
  deadline to ten seconds once the test wrote out the thirty seconds rather than reading the
  constant it pins. A third mutation, a report that cannot be written exiting with what it found,
  is caught by the run whose report nobody reads.
- An outside review then found two gaps no mutation had probed. The seeds wrote each row's event
  time and enqueue time alike, so nothing told the two columns apart; they now lie decades apart,
  and a head aged from its event is caught. The binary's tests parsed its report and checked a
  few members; they now compare its bytes, and a binary that wrote the observation with `Z`, or
  rewrote the report through a JSON value that sorts its members, is caught. Those three
  mutations are among the 44.
- The worker depends on `projection-postgres`, `serde` and `serde_json`, all workspace crates or
  crates its build already compiled, and its tests use tokio's `test-util` feature, as the API's
  do (ADR 0005, amendment).
- ADR 0009's deferral of `--status` ends. A deployment still runs C#'s admin console for what it
  shows.

## Amendment: the report on SQL Server (December 2026)

`DispatchHealth` and `ScheduleHealth` move from the PostgreSQL adapter to the kernel, where C#
keeps them in `Domain.Abstractions`, so the SQL Server adapter's reads return the same types
(ADR 0014). `DispatchHealth` gains `source`, the first member of C#'s, and the report writes it
where it wrote a fixed `PostgreSQL outbox`. The PostgreSQL read names itself `PostgreSQL outbox`
and the SQL Server read `SQL Server outbox`, as C#'s readers do, so the report's bytes on
PostgreSQL do not change. `workers --status` reads both lanes from SQL Server when
the provider is SQL Server, and the checkpoints from PostgreSQL. Every scenario of the
specification passes there with `SQL Server outbox` as its source.

## Amendment: the report on KurrentDB (December 2026)

On KurrentDB the dispatch lane is a subscription (ADR 0015). Its source is `KurrentDB
subscription`, its head is the first event past the subscription's checkpoint, waiting since
KurrentDB recorded it, and its last success is the checkpoint's own. A subscription counts no
attempts and has no quarantine, so `quarantined` is `null` there, as in C#.
`DispatchHealth::quarantined` becomes an `Option`, and the relational stores' reads always fill it.
The first build wrote `0`, which said a quarantine was looked at and found empty. Comparing the two
editions' reports on one node found it.

## Amendment: the report on DynamoDB, and `Unknown` (December 2026)

On DynamoDB the dispatch lane's source is `DynamoDB stream` and its head is the first aggregate event
past the checkpoint, waiting since the time its log row was written (ADR 0016). A check looks through at
most 256 log rows for it, in case workflow events fill the log ahead. When it finds no aggregate event
among them, or finds one whose row does not say when it was written, it cannot say how long the event has
waited. `DispatchHealth::incomplete` says so, the report's status is `Unknown` and the exit code 3, all as
in C#. Work that is known to need attention outranks it, so a quarantined timeout still reports
`Attention` and exits 2. The other three stores never set it, and their reports do not change.
