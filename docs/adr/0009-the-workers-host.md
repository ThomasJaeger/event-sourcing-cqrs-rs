# 0009. The Workers Host

## Status

Accepted (December 2026)

## Context

The commerce service (ADR 0008) runs every workflow and read model this edition has, and until
now only tests drove it. Something has to relay the outbox and run the delay queue against a real
database for as long as the system is up. C# does that in `Hosts/Workers`. On the PostgreSQL
provider it:

- reads `EVENT_STORE_PROVIDER`, `EVENT_STORE_CONNECTION_STRING` and
  `READ_MODEL_CONNECTION_STRING`, and exits 78 (sysexits' `EX_CONFIG`) when one is missing or
  names a provider it does not know;
- migrates the event store's database and then the read models', and exits 1 if either fails;
- seeds the bootstrap administrator, catches every projection up, and runs the outbox dispatcher
  and the delay-queue processor until it is stopped, exiting 1 if the host fails;
- answers `--status` with the worker's health as JSON and an exit code.

## Decision

**A crate with a library and a binary.** `crates/hosts/workers` holds
`workers::run(config, clock, shutdown)`, which is the whole worker, and a `main` that reads the
environment, installs the log subscriber, waits for a signal and turns the outcome into an exit
code. Tests drive `run` with a clock they move and a stop they choose, and run the binary to check
its exit codes and its signals.

**C#'s keys, in URL form.** The worker reads the three keys C# reads. A blank provider or
`Postgres` in any case selects PostgreSQL. `SqlServer`, `Kurrent` and `DynamoDb` are refused as
providers only the C# hosts compose, and anything else as no provider at all. As in C#, the value
is compared as it stands, so a value one edition refuses the other refuses too. A connection
string must be a `postgres://` or `postgresql://` URL. sqlx reads no Npgsql `key=value` string,
and the worker refuses one by its key rather than guess at it. No refusal repeats a connection
string, and the configuration's `Debug` leaves out the password, because both get logged.

**One database.** Both keys must name the same host, port and database. `PostgresAdapters`
builds the event store, its companions and the read models over one pool, and the C# README's
setup names one database for both keys, so that deployment runs either edition unchanged. A split
configuration is refused rather than half-honored: a worker that wrote read models into the event
store's database while the C# hosts read them from another would diverge with no sign of it.

**Connect, migrate, catch up, then the lanes.** The worker opens its first connection, so a
database that refuses it is reported as a connection that failed and not as a migration that
failed. It then migrates, first as in C#, because migration 0005's notify triggers must exist
before a lane subscribes. Then it brings each read model it keeps to the end of the log, at first
the order list, the SKU lookup and the payment lookup, and since the API host (ADR 0010) the
current roles too, and only then starts relaying, so a live delivery never lands on a read model
that is still catching up. A failure in any of these steps stops the worker with exit code 1.

**Two lanes, each woken by its channel.** The outbox lane relays a batch and the delay lane runs
what has fallen due, each at the clock's current instant. A lane that found work runs again at
once. A lane that found none waits for a notification on its channel or for 500 ms, whichever
comes first, as C#'s processors poll. A batch that fails is logged as an error, and its lane
waits five seconds before the next, as C#'s notification listener does. Neither lane ends on its
own: once they run, the worker stops only when asked.

**Stop at once.** SIGINT or SIGTERM completes the shutdown future, and the worker drops whatever
it was doing, startup included. A migration, a catch-up batch or a lane's batch in flight rolls
back with its transaction, and the next start runs it again: a read model skips what its
checkpoint holds, and a workflow's keys absorb a command sent twice (ADR 0008). Waiting for a
batch to finish would buy nothing a rollback does not, and a container runtime kills a process
that outlives its grace period anyway. The signal handlers are installed before the first
connection, so a signal during migration ends in a clean stop with exit code 0 rather than the
default disposition's abrupt end. A batch's effects can show before the batch marks its rows
done, so a worker stopped between the two leaves those rows to the next start, which finds the
work already recorded and only marks them.

**C#'s exit codes.** 78 when a setting is refused, `RUST_LOG` included. 1 when the worker stops
on a failure. 0 when it stops because it was asked to.

**Logs as text on standard output.** `main` installs the one subscriber, filtered by `RUST_LOG`
and at `info` when it is unset. A `RUST_LOG` that does not parse is refused with 78 rather than
replaced in silence. C# writes its console log to standard output and its startup refusals to
standard error. This edition writes every line, refusals included, through the subscriber to
standard output, so the lines keep their order.

**TLS when the database offers it.** sqlx is built with rustls on `ring` and the operating
system's trust store. With no `sslmode` in the URL the worker negotiates TLS whenever the server
offers it, as Npgsql's default `Prefer` does for the C# hosts. `require`, `verify-ca` and
`verify-full` mean what they mean to libpq, and `sslrootcert` names a private certificate
authority. Before this, sqlx had no TLS in the build, so the default fell back to plaintext
without a word and a database that requires TLS refused the worker.

**A pool of sixteen.** A relay batch and the delivery inside it, a delay batch and the timeout
inside it, and a subscription per lane, with room for a connection slow to come back.

**Deferred.**

- `--status`. C#'s mode reads the outbox, the delay queue, their quarantines and the projection
  checkpoints, all tables both editions write, so the C# edition's `Workers --status` already
  reports on a Rust worker. It has since arrived (ADR 0013, amendment below).
- The bootstrap administrator. It grants the Admin role through the UserRoles aggregate, and
  nothing in this edition reads roles yet. It arrives with the current-roles read model and the
  API's authorization. Until then a deployment that needs an administrator runs C#'s seed. It has
  since arrived with the API host (amendment below).
- Structured logs. `tracing-subscriber`'s `json` feature, when a deployment ships its logs to a
  collector that wants them.

## Alternatives considered

**Accept Npgsql's `key=value` strings.** One deployment could then hand both editions the same
string. It would take a parser of Npgsql's grammar, with its quoting, its aliases and the keys
sqlx has no notion of, and a key it misread would connect somewhere unintended. The keys stay
shared, and each edition reads the value in its own driver's form.

**Finish the batch in flight before stopping.** The next start would redeliver one batch less,
at the cost of a stop that waits on the database. Every delivery is already safe to repeat.

**Keep TLS out of the build.** Fewer crates in a production build. Managed PostgreSQL commonly
refuses plaintext, and a TLS-less `prefer` falls back to plaintext without saying so. The crates
were already in the lockfile, under the test containers' Docker client.

## Consequences

- `crates/hosts/workers/tests/worker.rs` runs the worker beside an API on PostgreSQL 16: an
  order driven to completion, read models built from a log another relay had delivered with no
  workflow run a second time, and a payment timeout run by the idle poll once the clock passes it.
  Each check waits for the marks a batch commits as well as the effects it shows, because a stop
  between the two is legal.
- `crates/hosts/workers/tests/process.rs` runs the binary: each refused setting exits 78 and
  names itself, a database that refuses the worker exits 1, and SIGINT and SIGTERM each stop a
  running worker with exit code 0.
- `crates/hosts/workers/tests/tls.rs` runs the worker against the Debian build of PostgreSQL
  16.6, whose self-signed certificate lets the server offer TLS with no private key in this
  repository. Every connection the worker opens is encrypted, `verify-full` refuses the
  certificate, and a trust store the worker cannot read is named in its log, which sqlx reaches
  only through the `log` bridge. The suite pulls a second image, `postgres:16.6`.
- A deployment that runs this worker in place of C#'s leaves the read models only C# has to the
  C# catch-up, as ADR 0008's last decision says.

## Amendment: the bootstrap administrator (December 2026)

The API host (ADR 0010) authorizes every request by the roles the current-roles read model
holds, so a system whose log has never assigned a role has no one who may assign one. C#'s
Workers breaks that circle with a seed. Before its projections catch up, it reads
`BootstrapAdministrator:AdministratorUserId`, loads that user's roles, and creates the record
with Admin, assigns Admin beside the roles the user holds, or leaves a user who holds it alone,
logging which. It saves through the repository with no command context, so the event names the
nil actor, `Workers` as its source and the default tenant, with nil correlation and causation
ids. It reads the value with `Guid.TryParse`, so an unset value, one that is not a Guid and the
nil Guid all mean no administrator: the worker logs that none is configured and starts without
one.

**C#'s key, read more strictly.** The worker reads `BootstrapAdministrator__AdministratorUserId`,
the name .NET reads the key by from the environment. Unset, blank or the nil Guid grants no one,
as in C#. A value that is not a Guid is refused with 78 and named: an operator who mistyped the
administrator learns it at startup, not when no one can sign in to fix it. The forms are the ones
both editions read: hyphenated, 32 hex digits, or hyphenated in braces, with whitespace around
the value ignored, as .NET ignores it. Those forms are 36, 32 and 38 characters long. A URN,
which the `uuid` crate reads in any letter case and .NET does not read, is longer than all three
and is refused by its length. .NET's parenthesized and hexadecimal forms are refused too, because
`uuid` does not read them.

**The grant is a command.** The worker sends `AssignRole` for the Admin role through
`Commerce::dispatch`, unenforced and with no key, as an operator's tool sends it. The Access
rules decide it, its event reaches the outbox like any other, and the `role_already_held`
refusal is the case where the user holds the role already. Its metadata names the nil actor,
`Workers` and the default tenant, as C#'s does. It carries a correlation id and a command id of
its own where C# writes nil, so the grant can be found in a trace.

**After the migrations, before the catch-up.** As in C#. The catch-up then carries the grant
into the current-roles read model before the lanes start, so the administrator can act through
the API from the moment the worker says it relays.

**A grant that loses a race is sent again.** Two workers that start together can both find no
record, and one append wins. The other fails on its expected version and sends the grant again,
up to three times in all; the second send reads the winner's event and finds the role held. A
conflict on every send is a fault, and the worker stops rather than loop. Any failure of the
grant stops the worker with exit code 1, named as the administrator's, as a failed migration
stops it. C# fails its start on the first conflict and leaves the restart to whatever runs it.

**Consequences.**

- The unit tests of `bootstrap.rs` grant in memory: a user with no roles, a user with another
  role, and a user who holds Admin, then a grant that loses its race to another worker's grant,
  one that loses to another role and lands on its second send, and one that loses every race
  and stops after three sends.
- `crates/hosts/workers/tests/worker.rs` grants on PostgreSQL across two starts and finds one
  `RoleAssigned` for the administrator, with the nil actor and `Workers` as its source.
- `crates/hosts/workers/tests/process.rs` finds the grant in the read model the moment the
  binary says it relays, and a value that is not a Guid exits 78 and names itself.
- The unit tests of `config.rs` read each form and refuse a URN in three letter cases. Mutation
  testing caught all 6 changes made to the forms the value is read in, the length check and the
  nil Guid's meaning included.
- The worker depends on `access`, `application` and `uuid` as normal dependencies, all workspace
  crates or crates its build already compiled.

## Amendment: the status report (December 2026)

ADR 0013 builds `--status`, so a Rust worker is checked with its own binary. `workers --status`
reads the tables C#'s mode reads and prints the report C#'s prints, in C#'s text but for the
precision of the observation and of the ages measured to it, and changes nothing. It adds two
exit codes to the three above: 2 when the worker needs attention, and 64 when another argument
comes with the flag. A check that fails exits 1 and a refused setting 78, as the worker does.

The worker now reads `WorkerHealth__AlertAfterSeconds` as well, the threshold the report alerts
at. Both modes refuse a value that is not a whole number of seconds from 1 to 2147483647 with 78
before they connect, so a worker never runs with a setting its own check would refuse.

## Amendment: the worker on SQL Server (December 2026)

`EVENT_STORE_PROVIDER=SqlServer` selects C#'s second relational store (ADR 0014).
`EVENT_STORE_CONNECTION_STRING` is then the ADO.NET string C# reads, and
`READ_MODEL_CONNECTION_STRING` stays a PostgreSQL URL, so "one database" above holds for the
PostgreSQL provider alone. `Kurrent` and `DynamoDb` are still refused.

The worker signs in to SQL Server and migrates it, then does the same with PostgreSQL. Nothing in
SQL Server can wake a lane, so both lanes poll every 500 ms. A SQL Server that refuses the worker
stops it with 1 and `could not connect to SQL Server`. A stop asked for while either database is
silent is heard at once and exits 0.

## Amendment: the worker on KurrentDB (December 2026)

`EVENT_STORE_PROVIDER=Kurrent` keeps the events in KurrentDB (ADR 0015).
`EVENT_STORE_CONNECTION_STRING` is then the `esdb://` or `kurrentdb://` string C# reads. The worker
migrates PostgreSQL, which holds everything else, and a subscription takes the outbox relay's
place. One that ends is started again after two seconds, from its checkpoint, and each end is
logged with its cause.

KurrentDB is not asked for at startup, as C#'s worker does not ask. The first thing to need it is
the bootstrap administrator's grant or the read models' catch-up. A worker that cannot reach it
there stops with 1 and says which failed. One that loses it later keeps running. A stop is heard at
once either way and exits 0.

The line a worker logs when its lanes start now reads `delivering stored events and running the
delay queue` on every provider, since not every provider has an outbox.

## Amendment: the worker on DynamoDB (December 2026)

`EVENT_STORE_PROVIDER=DynamoDb` keeps the events in one DynamoDB table (ADR 0016), so no provider C#
offers is refused any more. The worker reads `EVENT_STORE_DYNAMODB_SERVICE_URL` and
`EVENT_STORE_DYNAMODB_TABLE_NAME` and leaves `EVENT_STORE_CONNECTION_STRING` alone, as C#'s does. It
makes the table and its counter unless they are there, then migrates PostgreSQL, which holds everything
else. A service that does not answer stops it with 1 and `the DynamoDB table could not be made ready`.

The dispatch takes the outbox relay's place and is restarted as KurrentDB's subscription is. The first
line of a new deployment's log can be one that says the table has no enabled stream: the stream comes up
a moment after the table, and the next run two seconds later finds it.
