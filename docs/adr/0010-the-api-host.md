# 0010. The API Host

## Status

Accepted (December 2026)

## Context

The commerce service (ADR 0008) carries out commands, and the Workers host (ADR 0009) relays
what they store, but no user could send one. C# takes users' commands through `Hosts/Api`,
behind its Blazor Web host. On the PostgreSQL provider the Api:

- lists the type names its two POST routes serve, at `GET /commands` and `GET /queries`, to
  anyone who asks;
- carries out `POST /commands`, an envelope of a type name and a payload, under the key in its
  `Idempotency-Key` header, and answers `POST /queries` from the read models;
- authenticates each POST by the identity the Web host forwards in `X-Forwarded-Identity`,
  signed with HMAC-SHA256 under a secret the two hosts share (C# ADR 0028), and authorizes it by
  the roles the current-roles read model holds for that actor, never by the roles the header
  names;
- authorizes a command before it claims the key, so a refused attempt costs no idempotency
  storage, and refuses a signed-in customer who touches another customer's order;
- authorizes the Web host's live-update subscriptions at `POST /subscriptions/authorize`.

C# ADR 0025 names TLS as the default for this hop, the first transport between two hosts. This
edition had no authorization, no read model of roles, and no form of a command but its stored
one. ADR 0008 left the ownership rule to this host.

## Decision

**A crate with a library and a binary, as the worker.** `crates/hosts/api` holds `api::router`,
which answers requests in memory, and `api::run(config, clock, shutdown)`, which serves them on
a socket until it is told to stop. Its `main` reads the environment, starts the log, waits for a
signal and turns the outcome into the worker's exit codes: 78 for a refused setting, 1 for a
host that failed, 0 for a stop it was asked for. Both hosts now read their database keys, start
their logs and hear their signals through one platform crate, `hosting`, so a deployment's
settings mean the same to each. The API adds `FORWARDED_IDENTITY_SIGNING_SECRET`, refused as C#
refuses it when blank or shorter than 32 characters, and the keys of its listener (below). No
refusal and no log line repeats the secret or a connection string.

**The exchanges are the specification.** `specs/api/exchanges.json` holds 28 scenarios under 12
rules. A scenario seeds a fresh database, sends its requests in order, and gives the exact answer
to each: the status, the Content-Type, and the body member by member in C#'s order. It then lists
the events the scenario stored, each with its actor, its source and its key.
`crates/hosts/api/tests/exchanges.rs` runs the file through this host's router on PostgreSQL 16.
`tools/csharp-api-replay` runs it against C#'s Api, hosted in process by `WebApplicationFactory`
in the Production environment on the same migrations, and reports each of its 146 checks as
matched, explained by a `csharp` entry, or unexplained. An entry that no longer describes C#
fails the run as surely as a wrong expectation does. That replay runs the Api on
`WebApplicationFactory`'s in-memory server, with no Kestrel in front of it, so what Kestrel decides
before the Api's code runs is compared by a probe of its own (below).

**C#'s answers, read more strictly.** Every answer is C#'s except where the file records a
divergence and its reason. Where the two differ, this host is the stricter reader: it carries
out no request C# refuses, apart from four kinds it records, one here and three among the checks
of the head below. It refuses these, which C# reads one way or another:

- a payload member left out, which C# binds as its type's default, or a string set to null,
  which C# binds as null;
- a number written as a string, which ASP.NET Core's web defaults read;
- a member of the envelope or of the payload named twice, of which C# reads the last;
- a currency code in lowercase, which C#'s `Currency` refuses as a rule violation while the
  payload binds.

Each answers 400 `MALFORMED_PAYLOAD`, or 400 with no body for an envelope that names a member
twice. Both editions refuse a Guid set to null, and a Guid in any form but its 36-character
hyphenated one, the only form System.Text.Json reads. One request this host carries out that C# does not is a JSON body whose charset
parameter is quoted. C# looks the encoding up with the quotes still on and answers 500, while RFC
9110 makes a quoted value the same value as the bare one. A charset other than UTF-8 is refused
with 415, where C# answers 400 for UTF-16 and 500 for a charset .NET does not know.

The host also serves less than C#. The query catalog and `POST /queries` know the order list
alone, the one query ported. No `/subscriptions/authorize` exists until live updates are ported.
A path matches its route byte for byte, where ASP.NET Core also matches `/COMMANDS`, `/commands/`,
`/comm%61nds`, `/./commands` and `/x/../commands`. The events a command stores name `Api` as their source, where C#'s carry `Workers`
because its Api never sets its service name.

None of these is a request C#'s Web host sends. Its `ApiClient` posts `JsonContent`, written with
System.Text.Json's web options, to `/commands` and `/queries`: every member present, numbers as
numbers, Guids hyphenated, and `application/json; charset=utf-8`. It gets the same answers from
either edition.

**Kestrel's checks of the head, before the router.** Kestrel refuses some heads before C#'s code
runs, and hyper, which parses the head here, is more lenient. A layer in front of the router
refuses what Kestrel refuses, each refusal with no body:

- a Host that does not read as Kestrel reads one, two Hosts, or none over HTTP/1.1 (400).
  Kestrel's `HttpUtilities.IsHostHeaderValid` reads an empty value; a name of letters, digits and
  ``!$&'()-._~`` with an optional port of any number of digits; or brackets around at least three
  hex digits, colons and dots, with the same port. The rule holds over HTTP/1.0 too, which alone
  may leave the Host out;
- any target but a path or `*` (400). Kestrel also reads an absolute target, when its scheme is
  `http` or `https` in lowercase and its Host names the authority as .NET's `Uri` writes it. hyper
  folds the scheme's case before this host sees it, so this host cannot tell which absolute
  targets Kestrel would read, and refuses them all;
- any header that is not UTF-8 (400);
- a request line over 8 KiB with its line end (414), and headers over 32 KiB, counted as
  `name: value` lines with their line ends (431).

hyper refuses more than 100 headers with 431, and two `Content-Length` values that differ with
400, as Kestrel does. It holds at most 64 KiB of head: room for the longest request line and
headers Kestrel accepts, even when they arrive in pieces. A longer head is refused with 431 once
that buffer fills.

hyper hands the layer less than it read, in three ways, and some heads Kestrel refuses get past
the layer because of them:

- of several `Content-Length` lines that read as the same number, `0` and `00` among them, hyper
  hands over the first, as RFC 9110 section 8.6 lets a recipient do. Kestrel refuses a second
  length whatever it says (400);
- beside a `Transfer-Encoding`, hyper hands over no `Content-Length` and frames the body by the
  transfer coding, as RFC 9112 section 6.3 has it. It reads no length that follows the
  `Transfer-Encoding`, so even one that is not a number gets through, where Kestrel refuses a
  second length or one it cannot read (400). hyper closes the connection after any request that
  carried both headers, as section 6.1 requires;
- hyper hands each value over without the whitespace around it.

The bytes hyper leaves out count toward no limit here, so headers past 32 KiB only by them are
carried out, where Kestrel answers 431. None of the three changes how hyper frames the request
or what the request asks, and the layer would need the head's raw bytes to see any of them.

The parsers differ in the other direction too. This host refuses heads Kestrel reads: a control
byte, `"`, `<` or `>` in the target; a header name with a character RFC 9110 keeps out of a token;
a control byte in a header value; `Content-Length: +0`; `Transfer-Encoding: chunked` over
HTTP/1.0; an absolute target with no path, which C#'s app answers with 404; a method in
lowercase (405); headers of exactly 32 KiB whose colons have no space after them, which the
layer counts as if each had one; and a request line of exactly 8 KiB that ends in a bare LF,
which the layer counts as if it ended in a CRLF. Some heads both refuse with different answers:
an HTTP version other than 1.0 or 1.1 (505 and 400), and bare CRs for line ends (Kestrel waits
for a line end; here 400). The HTTP/2 connection preface gets a GOAWAY from Kestrel and a closed
connection here.

**A probe of the head.** `tools/csharp-head-probe` sends 231 heads to C#'s Api and to this host's
binary, and compares how far each host takes each head: it refuses the head, or lets it through
to an app that answers without carrying it out, or carries it out. The Api runs under
`WebApplicationFactory` on a real Kestrel listener with Kestrel's defaults, which the Api keeps:
it sets no limits of its own and allows any host. The probe fails when this host takes a head
further than Kestrel does and its list of recorded heads does not name it, and when a recorded
head no longer gets further, so the list and this record stay true together. A 404 here where
Kestrel refuses the head counts as further, because the head got past a check Kestrel makes. Its
run on .NET 10.0.14 found 158 heads answered alike, 55 stopped sooner here, 8 stopped at the same
stage with different answers, and 10 taken further here, each one of the three kinds above.
Each head asks for `GET /commands` unless its point is the method or the target, and no app
reads the body of any, so the probe compares heads and nothing after them. How hyper decodes a
chunked body is not compared with how Kestrel decodes one: a signed request reaches the body
only with a database behind both hosts. The routes tests hold what this host does with a body
once hyper hands it over: its limit, a stall and a break.

**Checks in C#'s order.** A POST is authenticated first, then its Content-Type is checked, then
its body is read and parsed as an envelope: 401, 415, 413, 408 or 400, each with no body, before
anything in the envelope is looked at. A command's key is checked before its type and its type
before its payload: `MISSING_IDEMPOTENCY_KEY`, `MISSING_TYPE`, `UNKNOWN_TYPE`,
`MALFORMED_PAYLOAD`. Then `Commerce::dispatch_keyed` authorizes the principal, holds the key to
C#'s rules, claims it and carries out the command. Refusals answer as C#'s exception handler
answers them: 422 `RULE_VIOLATED`, 404 `NOT_FOUND`, 409 for a key reused for another request or
a version gone stale, 403 `FORBIDDEN`, a 400 validation problem for a key over 200 UTF-8 bytes,
and 500 `INTERNAL` with a trace id for anything else, logged under the same id. The API serves
the fourteen commands a user sends. A workflow's, a timeout's and an operator's commands enter by
other doors, and the catalog does not list them, as C#'s does not.

**Authorization in the service, roles from a read model.** `commerce::authorization` holds C#'s
policy as data: its 25 permissions, what each role grants, and what each command and query
requires. A test compares it with `fixtures/wire/csharp/Authorization.json`, which the fixture
tool generates from C#'s policy. A signed-in user's roles are read for each request from a new
read model, `current-roles`, which keeps C#'s `read_models.current_user_roles` from role
assignments and revocations. Its 17 scenarios pass in memory and on PostgreSQL, and the C#
replay runs them against C#'s projection. A workflow acts under the System role, and an
unenforced dispatch, from an operator's tool or a test seeding state, checks nothing. A user
whose roles cannot view customers touches their own orders alone: a command for another
customer's order is refused with 403 once the order is read, and the order list shows such a
user their own orders only. A role change is a command here, where C# changes roles outside its
pipeline, so it requires the permission to use the admin console.

**The web form of a command.** C#'s Api binds a payload with System.Text.Json's web defaults:
names in camelCase, matched without regard to case. The command records keep their stored
snake_case names, the ones the wire fixtures pin, and `web_json` reads the web form into them: a
member matches a field whose name, with its underscores taken out, is equal to it in ASCII case
alone, as .NET's ordinal comparison matches. `kernel::CommandBody` lets a catalog read a command
from either form, so one table of wire names still routes every command. Every Guid in a command
record reads through `kernel::hyphenated`, because the `uuid` crate also reads the simple,
braced and URN forms C# refuses.

**TLS or plain HTTP, written in the listen URL.** `API_LISTEN_URL` names the address and the
port with a scheme, and the scheme has no default. `https://0.0.0.0:8443` serves TLS 1.2 and 1.3
with the chain in `API_TLS_CERTIFICATE_FILE` and the key in `API_TLS_PRIVATE_KEY_FILE`, both PEM,
read and matched to each other at startup, so a host whose TLS cannot start exits 78 before it
listens. `http://0.0.0.0:8080` serves plain HTTP, for a host whose TLS ends at a proxy in front
of it, and refuses either file, so a certificate an operator configured is never dropped by a
slip in the scheme. ALPN offers `http/1.1` alone. A handshake has ten seconds, Kestrel's default,
in its connection's own task. rustls runs on the `ring` provider, which the database connections
already use. rustls 0.23.48 deprecated that provider because it has no post-quantum key
exchange, so a handshake agrees an X25519 or P-256 key, where a server on OpenSSL 3.5 offers a
hybrid ML-KEM group by default. The provider that has one, aws-lc-rs, is a C library built from
source, which ADR 0009 keeps out of the build.

**A server loop of its own.** `axum::serve` sets no header timeout and waits without end for
every connection when the host stops. The host runs hyper's HTTP/1.1 connections in a loop of
its own:

- a client has 30 seconds, Kestrel's `RequestHeadersTimeout`, to send its headers, and is then
  disconnected without an answer;
- a body has 30 seconds to arrive once the headers are in, and answers 408 after them. Kestrel
  instead requires 240 bytes a second after a five-second grace. The commands this host serves
  are a few hundred bytes, and a deadline on the whole body is simpler to reason about;
- a body over 30,000,000 bytes, Kestrel's `MaxRequestBodySize`, answers 413, refused by its
  declared length before a byte of it is read when it declares one;
- when the host is asked to stop, it stops accepting, gives the requests in flight 30 seconds,
  the .NET host's default shutdown timeout, and then cuts what is left;
- an accept that failed for one connection is ignored, and any other failure waits a second
  before the next accept, so a process out of file descriptors does not spin.

**Eight requests at a time, on a pool of 32.** A command for an order holds a connection for the
order's lock, a transaction-scoped advisory lock, while its load, its checks and its append take
another, and each request queued behind that lock holds a connection while it waits. With no
limit, those waiters could take every connection, the holder would wait out the pool's timeout
and fail, and so would the next to take the lock. A semaphore admits eight requests to the
service at once, and a request waits there for a place, holding nothing. Eight requests hold at
most sixteen connections. The pool is lazy: the host connects when the first request needs the
database, as C#'s Api does, and runs no migrations, because the Workers host owns the schema.

## Alternatives considered

**Plain HTTP only, with TLS always ending at a proxy.** Less code, and common where an ingress
holds the certificates. A deployment that runs this host in place of C#'s, whose Kestrel serves
HTTPS from configuration alone, would need a proxy it did not need before, and the hop would
fall back to plain text wherever one was forgotten.

**A minimum data rate for the body, as Kestrel keeps.** A large body on a slow link would then
be read where a 30-second deadline cuts it. This host reads no body larger than a command, and
the rate would need a timer per chunk.

**Copy C#'s leniencies.** A client that sends a number as a string, leaves a member out or names
one twice would then work against both editions. Each is a request whose meaning depends on how
the reader settles what JSON or the type leaves open, and C#'s own Web host sends none of them.

**`axum::serve`.** It owns its connections and drains them, but sets no header timeout, gives no
way to stop waiting for a connection that never finishes, and has no TLS.

**Read the absolute targets Kestrel reads.** RFC 9112 asks a server to accept a target in absolute
form, and Kestrel accepts one whose scheme is lowercase `http` or `https`. hyper hands this host
the scheme already folded to lowercase, so reading absolute targets would carry out `HTTP://`
ones Kestrel refuses, against the rule above. C#'s Web host sends a path.

**Read the head's raw bytes, to close the recorded gaps.** A reader in front of hyper could count
the bytes Kestrel counts and see every length a client sent. It would be a second parser of
HTTP/1.1 beside hyper's, which must find the same end to every head and every body that hyper
finds, or it would hold one request to another request's head. None of the heads it would
refuse is framed in a way either parser doubts.

## Consequences

- `crates/hosts/api/tests/exchanges.rs` replays all 146 checks of the specification on
  PostgreSQL 16, and `tools/csharp-api-replay` finds 117 of them matched by C# and 29 explained.
- `crates/hosts/api/tests/routes.rs` holds in memory what the specification cannot: a header on
  two lines read as one, a header that is not UTF-8, the body limit by declared length and by
  growth, a body of exactly 30,000,000 bytes accepted, a stalled body, a broken one, and the
  methods each route refuses.
- `crates/hosts/api/tests/process.rs` runs the binary: each refused setting exits 78 and names
  itself without the secret, SIGINT and SIGTERM each stop it with exit code 0, it serves over
  TLS with the certificate it was given and answers nothing in plain text on that port, the body
  limit holds over a socket, an address already taken exits 1, and 64 commands for one order
  sent at once against PostgreSQL are all carried out. Without the gate of eight, that last
  test fails.
- The unit tests of `serve.rs` run the loop on loopback sockets under Tokio's paused clock: the
  header and handshake deadlines, the grace period at a stop, a request over TLS, the head checks
  in front of the router, the longest head Kestrel accepts arriving in two pieces, and the three
  things hyper leaves out of a head. Each of those three tests sends headers that fill 32 KiB
  only without what hyper leaves out, so it fails when a hyper upgrade hands that over, and the
  one beside a transfer coding fails when hyper keeps the connection open. The unit tests of
  `head.rs` hold Kestrel's Host rule value by value, as the probe found it.
- `tools/csharp-head-probe` runs without Docker and exits 1 on a head this host takes further
  than Kestrel that it does not record. Mutation testing caught all 25 changes made to the head
  checks and the head buffer. The probe failed, as it should, on a host that read any Host,
  among them a head whose target no route matches; on a recorded head left out of its list; on
  a listed head that no longer gets further; and on a listed name that no head has.
- `crates/services/commerce/tests/authorization.rs` checks the policy against C#'s fixture and
  each principal's reach, the key's rules after the principal and before the claim included.
- The API's production build gains axum, hyper, hyper-util and tokio-rustls, and the crates they
  bring. All were already in the lockfile under the test containers' Docker client (ADR 0005).
- The bootstrap administrator ADR 0009 deferred can now be granted and used: it arrives in the
  worker with this host's authorization.

## Amendment: the inventory dashboard's and the customer summary's queries (December 2026)

The host serves `GetAllInventoryDashboard`, `GetInventoryDashboardBySku` and
`GetCustomerSummary` beside the order list, and its catalog lists all four (ADR 0011). A `sku`
left out, null or named twice answers 400 `MALFORMED_PAYLOAD` under the stricter-reader rule
above. C# answers 500 to the first two, and of the third it reads the last. A `customerId` left
out or named twice answers the same. C# binds the first as the empty Guid and answers 404, and of
the second it reads the last. A `customerId` that is null, or not in the hyphenated form, both
editions refuse. The exchanges now hold 35 scenarios under 14 rules and 179 checks.
`tools/csharp-api-replay` finds 145 matched and 34 explained, on a cluster whose default
collation is ICU's `en-US`, so an order that rests on the collation is compared where it differs
from byte order.

The list of what C# reads and this host refuses named a Guid in a form other than the
36-character hyphenated one. That was wrong: the exchanges already showed C# refusing the
simple, braced and URN forms with the same 400, and the list now says so. It also said C# binds
any member set to null as its type's default. It binds a string set to null as null and refuses
a Guid set to null, which the customer summary's exchanges were the first to send.

## Amendment: the order throughput's query (December 2026)

The host serves `GetOrderThroughput`, and its catalog lists all five queries (ADR 0011). Its
payload is any object, whose members are ignored, because C#'s query has none to bind. An array,
null, a string or no payload at all answers 400 `MALFORMED_PAYLOAD`, as C#'s Api answers each of
them. Only Admin holds `ViewOrderThroughput`, so Support, a customer and the system actor are
refused with 403. The exchanges now hold 38 scenarios under 15 rules and 189 checks.
`tools/csharp-api-replay` finds 155 matched and 34 explained.

## Amendment: an order's detail and history (December 2026)

The host serves `GetOrderDetail` and `GetOrderHistory`, and its catalog lists all seven queries
C#'s Api answers, so the catalog's exchanges no longer record a difference (ADR 0011). Both
queries take `{"orderId": "..."}` under the stricter-reader rule above: an order left out or
named twice answers 400 `MALFORMED_PAYLOAD`, where C# binds the first as the empty Guid and
answers 404, and of the second reads the last. A history that cannot be rebuilt answers 422 under
one of the two codes C#'s middleware maps, `HISTORY_TOO_LONG` and `HISTORY_INCOMPLETE`, with C#'s
message, and an incomplete history logs its stream and error chain at `warn`. C# answers 500 for
a history whose total overflows a decimal, and 422 `RULE_VIOLATED` for a currency stored in lower
case, with the stored code in its message. This host answers both `HISTORY_INCOMPLETE`.

A scenario's `given` can now hold `events`: rows written straight into the event log, past every
check an append makes, so the exchanges can hold a stream no append would have written. Both
runners write each with one statement. The payload and the metadata are JSON cast to `JSONB`, a
row takes the version after the last one seeded for its stream unless it names its own, and
`times` writes that many copies at successive versions, each under an event id of its own.

A read-model row that no projection writes, a status no order has or a currency that is not an
ISO 4217 code, answers 500 `INTERNAL` from the order list, a customer's summary and an order's
detail. C# reads a numbered status and answers the row, and answers the currency as a broken
rule, 422 `RULE_VIOLATED`; ADR 0011 says why this host does neither. The rows both editions fail
are there too. The exchanges now hold 56 scenarios under 18 rules and 276 checks.
`tools/csharp-api-replay` finds 226 matched and 50 explained.

## Amendment: the subscription check (December 2026)

The host serves `POST /subscriptions/authorize`, the third gated route, which the decision above
said did not exist yet (ADR 0012). Its body is read under the stricter-reader rule above: a member
left out, null or named twice answers 400 with no body. C# answers a null resource type the same
way, binds a resource type left out as the first one and an id left out or null as null, and of
two members with one name reads the last. An order's or a customer's id reads in its hyphenated
form alone, where C# also reads the simple, braced, parenthesized and hexadecimal forms and
whitespace around them. Its path matches byte for byte, as the other routes' paths do. The
exchanges now hold 66 scenarios under 20 rules and 346 checks. `tools/csharp-api-replay` finds
283 matched and 63 explained.

## Amendment: the API on SQL Server (December 2026)

With `EVENT_STORE_PROVIDER=SqlServer` the host keeps its events, keys and outbox in SQL Server and
its read models, order lock and SKU registry in PostgreSQL, as C#'s Api does (ADR 0014). It holds at
most 16 SQL Server sessions. A request takes one at a time there, so the eight requests carried out
at once take half.

The exchanges are the specification on both stores, and this host gives one answer to each on
either. C#'s Api changes four of its own, and each has a `csharp_sqlserver` entry that
`tools/csharp-api-replay --sqlserver` checks. All four read an order's history from a stream no
append writes. C#'s PostgreSQL adapter has a bounded reader of its own; its other three read
through the shared `BoundedHistoryReader`. That one answers 500 to a null payload and to a last
version below 1, where the first answers 422, or 404 to a customer. It answers `HISTORY_INCOMPLETE`
for a stream both missing a version and longer than 500 events, where the first answers
`HISTORY_TOO_LONG`.

The two editions spell a character beyond the Basic Multilingual Plane differently in an answer.
ASP.NET Core's encoder writes it as an escaped surrogate pair, `\uD83D\uDE80`, and this host writes
the character in UTF-8. Every JSON reader takes both for the same string, C#'s Web host among them.

## Amendment: the API on KurrentDB (December 2026)

With `EVENT_STORE_PROVIDER=Kurrent` the host keeps its events in KurrentDB and everything else in
PostgreSQL, as C#'s Api does (ADR 0015). It connects when the first request needs an event. The
certificate files its connection string names are read at startup, and one that does not read
stops the host.

This host gives the same answers there. Five of the 346 checks seed a stream whose versions skip
one or start below 1, which KurrentDB cannot hold, so 341 are replayed. C#'s Api changes one
answer: a null payload in an order's history, which its PostgreSQL reader takes and its KurrentDB
reader does not, gets 500. The `csharp_kurrent` entry records it, and
`tools/csharp-api-replay --kurrent` checks it.

## Amendment: the API on DynamoDB, and a stream that misses a version (December 2026)

With `EVENT_STORE_PROVIDER=DynamoDb` the host keeps its events in DynamoDB and everything else in
PostgreSQL, as C#'s Api does (ADR 0016). It does not make the table; the worker does. A request that
comes first answers 500, and the log says the worker makes it.

The host gives the same answer to every exchange there. C#'s Api changes four, the four it changes on
SQL Server and for the same reason: both read an order's history through the shared
`BoundedHistoryReader`. Each has a `csharp_dynamodb` entry that `tools/csharp-api-replay --dynamodb`
checks.

One exchange is new on every store. A command on an order whose stream misses a version answers 500 and
stores nothing, where C#'s Api answers 409, a conflict no retry gets past (ADR 0016). The exchanges now
hold 67 scenarios under 21 rules and 348 checks. KurrentDB can hold the streams of 341 of them.
