# 0005. Dependency Set

## Status

Accepted (December 2026)

## Context

Every third-party crate is code this repository ships and a reader inherits. The C# reference
asks before adding a package. This repository does the same, and records the answer here.

## Decision

The workspace depends on these crates and no others. Versions are pinned in the root
`Cargo.toml`, and `Cargo.lock` belongs in version control.

| Crate | Version | Why |
| --- | --- | --- |
| `serde` | 1.0.230 | Derive-based (de)serialization for events, commands and specifications. |
| `serde_json` | 1.0.157 | JSON, with the `raw_value` feature so decimal amounts pass through as text. `arbitrary_precision` is deliberately off: it changes number handling for every crate in the build and breaks `flatten` and untagged enums. |
| `rust_decimal` | 1.43.0 | `Money` amounts. Exact decimal arithmetic with banker's rounding, matching C# `decimal` for the values the monetary contract admits. |
| `uuid` | 1.29.3 | Identifiers, v4 generation. |
| `chrono` | 0.4.46 | The instant inside `Timestamp`. Default features off. |
| `thiserror` | 2.0.21 | Named error types without hand-written `Display` impls. |
| `tokio` | 1.55.0 | The async runtime for adapters and tests. Domain crates do not depend on it. |
| `sqlx` | 0.9.1 | PostgreSQL access, default features off: `runtime-tokio`, `tls-rustls-ring-native-roots`, `postgres`, `uuid`, `chrono`, `rust_decimal`. No ORM, no compile-time query macros, no `json` feature. |
| `sha2` | 0.11.3 | Migration checksums, the same SHA-256 the C# runner stores. |
| `testcontainers-modules` | 0.16.0 | PostgreSQL 16 in integration tests (`postgres:16.6-alpine`, the C# tests' image, and `postgres:16.6` where a test needs the server to offer TLS). Never in a production build: a dev-dependency, or a dependency of `postgres-testing`, which is only ever a dev-dependency itself. |
| `tracing` | 0.1.45 | Events the relay, the delay queue and the hosts log. A library emits them and never installs a subscriber. |
| `tracing-subscriber` | 0.3.24 | The subscriber a host's `main` installs, default features off: `fmt`, `env-filter`, `tracing-log`. |
| `axum` | 0.8.9 | The API host's routes and body extraction, default features off: `http1`, `tokio`. |
| `hyper` | 1.13.1 | The HTTP/1.1 server under axum, which the API host drives itself to bound a request's head: `http1`, `server`. |
| `hyper-util` | 0.1.22 | tokio's sockets and axum's service joined to hyper, and a stop that waits for open requests: `http1`, `server`, `server-graceful`, `service`, `tokio`. |
| `base64` | 0.22.1 | The signature on C#'s forwarded identity, which is base64url. |
| `hmac` | 0.13.0 | The HMAC-SHA256 C#'s Web host signs the forwarded identity with. |
| `tokio-rustls` | 0.26.6 | TLS on the API host's listener, on the `ring` provider sqlx's TLS uses, default features off: `ring`, `tls12`. |
| `tower` | 0.5.3 | `ServiceExt::oneshot` in the API host's tests, default features off: `util`. A dev-dependency, though axum builds it into production anyway. |
| `rcgen` | 0.14.12 | The certificate and key a TLS test issues for itself, so no private key is committed, default features off: `crypto`, `pem`, `ring`. Never in a production build. |
| `tiberius` | 0.13.0 | The SQL Server adapter's driver (ADR 0014), default features off: `tds80`, `rustls`, `chrono`. |
| `kurrentdb` | 1.2.0 | The KurrentDB adapter's client (ADR 0015), by KurrentDB's makers. It has no features to turn off. |
| `aws-config` | 1.15.0 | The DynamoDB adapter's credentials and client settings (ADR 0016), default features off: `rt-tokio`, `behavior-version-latest`. |
| `aws-sdk-dynamodb` | 1.144.0 | The DynamoDB adapter's client, by AWS, default features off: `rt-tokio`, `behavior-version-latest`. |
| `aws-sdk-dynamodbstreams` | 1.130.0 | The same for the table's change stream, with the same features. |
| `aws-smithy-http-client` | 1.6.1 | The HTTP client both SDKs run on, default features off: `rustls-ring`. |
| `tokio-util` | 0.7.20 | tokio's TCP stream behind the I/O traits tiberius reads through, default features off: `compat`. |

## Consequences

- Adding a crate means amending this ADR in the same change, with the reason.
- Logging and tracing joined the set with the relay and the Workers host (amendments below).
- `sqlx` 0.9 requires SQL text to be `&'static str` or wrapped in `AssertSqlSafe`. Every
  statement in the adapter is a literal. The one formatted statement, `CREATE DATABASE` in the
  integration test, builds its names from fixed text and UUID hex.

## Amendment: the read side (December 2026)

Two changes came with the projections (ADR 0007). Neither adds a crate to the lockfile.

`sqlx` gains its `rust_decimal` feature, so a read model binds an amount to a `NUMERIC(18,4)`
column as the decimal the domain computed, not as text it formatted. `rust_decimal` was already
in the build. One behavior of the feature matters to every reader: sqlx decodes a zero `NUMERIC`
as a zero without scale, so a stored `0.0000` reads back as `0`. A read model selects its
`NUMERIC` columns as PostgreSQL's text wherever the text reaches a reader or a specification.

`postgres-testing` gives every crate's integration tests the same migrated PostgreSQL 16, so it
depends on `testcontainers-modules` as a normal dependency. It is only ever a dev-dependency
itself, and `cargo tree -e normal` finds no `testcontainers` under any crate that is not a test
helper.

## Amendment: live workflows (December 2026)

The command pipeline, the order lock and the delay queue (ADR 0008) add no crate to the
lockfile.

`tokio` is built with four features, and each has a reader. `macros` and `rt-multi-thread` run
the tests. `sync` gives the in-memory workflow lock its owned mutex guards, which a holder keeps
across awaits. `time` lets the contract cases prove a waiter is still waiting and cut a batch
short, and it is what the relay's and the delay queue's idle polls will wait on.

`sha2` gains two readers: the request fingerprint C# binds a key to, and the order lock's key,
the first eight bytes of a SHA-256. Both are the C# computations, checked against values C#
produced.

The retry policy's jitter is drawn from the random bits of a version 4 UUID rather than from a
random number crate, because `uuid` already generates them.

## Amendment: the relay and its wakeups (December 2026)

`tracing` 0.1.45 joins the set. It was already in the lockfile, under `sqlx`, so the build gains
no crate. The PostgreSQL adapter's relay and delay queue log what C#'s processors log: a refused
event or a failed command as a warning with the attempt, the error and the next instant, and a
quarantine as an error, because work then waits for an operator. A lost `LISTEN` subscription is
a warning. A library emits events and never installs a subscriber; the host that runs the relay
decides where they go.

`tokio` becomes a normal dependency of `event-store-postgres`, with the workspace's features.
Its wakeups keep the `LISTEN` subscription in a task of their own (`rt`), hand notifications to
the worker through a `Notify` (`sync`), and race it against the idle interval (`macros`,
`time`).

## Amendment: the Workers host (December 2026)

The Workers host (ADR 0009) adds one crate and two features.

`tracing-subscriber` 0.3.24 joins the set, for the one place that installs a subscriber: a
host's `main`. Default features are off and three are on. `fmt` writes each event as a line of
text, `env-filter` reads `RUST_LOG`, and `tracing-log` forwards records from crates that log
through `log` rather than `tracing`. sqlx is one: it warns through `log` when it cannot load the
operating system's certificates, and without the bridge that warning would be dropped. ANSI colors
and JSON output stay off. The crate brings six others into the lockfile: `matchers`,
`sharded-slab`, `thread_local`, `lazy_static`, `tracing-log`, and `valuable`, which only a build
with `--cfg tracing_unstable` compiles. The regular-expression crates `env-filter` needs were
already in it.

`tokio` gains `signal` in the Workers host only, to wait for SIGINT and SIGTERM. Its one
dependency, `signal-hook-registry`, was already in the lockfile under `bollard`, the Docker
client the test containers use.

`sqlx` gains `tls-rustls-ring-native-roots`: TLS through rustls on the `ring` provider,
trusting the operating system's certificate store, as Npgsql trusts it for the C# hosts. Every
crate it needs (`rustls`, `ring`, `rustls-webpki`, `rustls-pki-types`, `rustls-native-certs`,
`untrusted` and `openssl-probe`) was already in the lockfile under `bollard`, so the build gains no
crate, and those crates now ship in a production build. The `aws-lc-rs` provider would add a C
library built from source. `webpki` roots would compile a certificate list into the binary that
only a crate update refreshes, and would ignore a deployment's own store.

`testcontainers-modules` becomes a dev-dependency of the Workers host, whose TLS check starts a
PostgreSQL with a command of its own.

## Amendment: the API host (December 2026)

The API host (ADR 0010) adds the last eight crates in the table and three `tokio` features. Its
production build compiles no crate the lockfile did not already hold. axum was there under
`tonic`, hyper and hyper-util under `bollard`, and `tokio-rustls` under `hyper-rustls`, all
beneath `testcontainers-modules`. `hmac` and `base64` 0.22 were already in the production build,
under the SCRAM authentication in `sqlx-postgres`.

**axum, hyper and hyper-util.** axum routes `/commands` and `/queries` and extracts their bodies.
The host does not call `axum::serve`. It drives each connection through hyper's HTTP/1.1 server,
because only there can it bound how long a client takes to send its head and how many bytes the
head may hold, as Kestrel bounds them (ADR 0010). hyper-util's `server-graceful` lets a stop
wait for the requests in flight. No HTTP/2 feature is on: C#'s Web host speaks HTTP/1.1 to the
API, and the TLS listener offers nothing else.

**base64 and hmac.** C#'s Web host signs the identity it forwards with HMAC-SHA256 under a shared
secret and sends the signature as base64url (C# ADR 0028). The host recomputes it with `hmac`
over `sha2`'s SHA-256 and compares in constant time.

**tokio-rustls.** The listener serves TLS when its URL says https, on the `ring` provider sqlx's
TLS already runs on, so the build carries one TLS stack with one provider. rustls 0.23.48
deprecated `ring`'s default provider because it offers no post-quantum key exchange. The host
names the provider in one function that allows the deprecation and says why. Post-quantum key
exchange means `aws-lc-rs`, a C library built from source, for sqlx and the listener together,
and that is a decision for when a deployment asks for it.

**tower.** A dev-dependency with `util`, so a test sends one request to the router without a
socket. axum builds tower into production regardless.

**rcgen.** A dev-dependency that issues a self-signed certificate and its key when a TLS test
runs, so no private key lives in this repository, the choice ADR 0009's TLS check made for the
database. It compiles two crates new to the lockfile, `pem` and `yasna`. Twelve more appear in
the lockfile that no build compiles. rcgen's `ring` feature names `x509-parser?/verify` and
yasna's `std` names `bit-vec?/std`, and Cargo writes an optional dependency named that way into
the lockfile without building it: `x509-parser` and the parsers beneath it (`asn1-rs`,
`asn1-rs-derive`, `asn1-rs-impl`, `der-parser`, `oid-registry`, `rusticata-macros`, `nom`,
`minimal-lexical`, `data-encoding` and `synstructure` 0.13), and `bit-vec`.
`cargo tree --target all -e all -i x509-parser` prints nothing.

**tokio.** The API host adds `net` for its listener, and its tests add `io-util`, to write a raw
request a client would never send, and `test-util`, to pause the clock while a timeout runs.
`signal` moves from the Workers host to `hosting`, which now waits for SIGINT and SIGTERM for
both hosts. Only the host crates depend on `hosting`, so only they ask for the feature.

## Amendment: the worker status report (December 2026)

The worker's `--status` (ADR 0013) adds no crate. The Workers host now depends on
`projection-postgres`, for the checkpoints' read, and on `serde` and `serde_json`, to write the
report. All three were already in its build. Its tests add tokio's `test-util`, as the API host's
do, to pause the clock while a check waits out its thirty seconds.

## Amendment: the SQL Server event store (December 2026)

The SQL Server adapter (ADR 0014) adds two crates and changes two entries.

**tiberius.** The driver: TDS without ODBC, TLS through rustls, `DATETIMEOFFSET` through chrono,
and `tds80` so a connection string may ask for TDS 8.0's strict encryption. Microsoft's
`mssql-rs` 0.5 is not yet 1.0, links OpenSSL and turns on all of tokio; the `mssql` fork has
churned through releases; tiberius's `native-tls` feature links OpenSSL. tiberius brings
`asynchronous-codec`, `connection-string`, `encoding_rs`, `enumflags2`, `futures-timer`,
`pretty-hex`, `secrecy`, `tiberius-macros` and two crates of its SIMD dispatch, `core_detect` and
`multiversion_no_op`. Its `tokio-rustls` dependency keeps that crate's default features, which
turn on rustls's `aws_lc_rs` feature, so `aws-lc-rs` and `aws-lc-sys` join the build. aws-lc-sys
compiles the AWS-LC C library from source, with `cmake`, `dunce`, `jobserver` and `pkg-config`
in its build script, so a build host needs a C compiler.

**Two providers, one installed.** With ring and aws-lc-rs both compiled, rustls cannot pick a
process default provider by itself, and code that asks for one without a provider installed
panics. sqlx asks when a URL says `sslmode=verify-ca`, through `WebPkiServerVerifier::builder`;
its other paths, and the API's listener, name ring themselves. tiberius uses the process default
when one is installed. The hosts therefore install ring as the process default before anything
connects, and every connection runs on ring. Cargo unifies features across a workspace build, so
a binary built with the rest of the workspace carries both providers whether or not it composes
this adapter.

**tokio-util.** `compat` adapts tokio's `TcpStream` to the futures crate's I/O traits, which
tiberius reads and writes through. It was already in the lockfile.

**tokio.** The adapter asks for `net`, for its TCP connection.

**testcontainers-modules.** Adds `mssql_server`, for SQL Server 2019 in the adapter's integration
tests (`mcr.microsoft.com/mssql/server:2019-latest`), the version C#'s CI proves. The adapter's
tests also depend on `tokio-rustls`, to install ring as the process default as the hosts do.

**The hosts and the tests.** No crate joins the lockfile for the composition. `hosting` depends on
`event-store-sqlserver`, to read its connection string, and on `tokio-rustls`, to install ring.
`sqlserver-testing` depends on `testcontainers-modules` as `postgres-testing` does, and is only
ever a dev-dependency. The adapter's `sqlserver_peer` example reads its calls with `serde`, and the
hosts' tests read SQL Server's rows with `tiberius`, both dev-dependencies there.

## Amendment: the KurrentDB event store (December 2026)

The KurrentDB adapter (ADR 0015) adds one crate.

**kurrentdb.** The client KurrentDB's makers publish. Writing
the gRPC calls here instead would mean keeping the protocol, the node discovery and the
subscription's flow in this repository. It brings gRPC (`tonic`, `prost`, their build crates and
`h2`), `reqwest` for a cluster's gossip, `hyper-rustls`, `eyre`, `futures`, `nom` and `webpki-roots`.
None of them is optional.

**aws-lc-rs again.** The client turns on rustls's `aws_lc_rs` feature through its own dependencies,
as tiberius does. It installs that provider only when the process has none, and the hosts install
ring before anything connects, so a connection to KurrentDB runs on ring as well.

**The adapter and the tests.** The adapter depends on `tokio-rustls` for rustls's PEM reader, which
checks a certificate file before the client reads it. Its tests add `rcgen`, for a certificate file
of their own. `kurrent-testing` starts KurrentDB from `testcontainers-modules`' generic image, on
C#'s test image `kurrentplatform/kurrentdb:26.0.2`. `csharp-peer` depends on `kernel`, `serde`,
`serde_json` and `uuid`. The API host's tests write records with `kurrentdb`, a dev-dependency there.

## Amendment: the DynamoDB event store (December 2026)

The DynamoDB adapter (ADR 0016) adds four crates, all AWS's own.

**aws-sdk-dynamodb and aws-sdk-dynamodbstreams.** Every request to DynamoDB is signed, a failed one
is retried under a token that keeps a transaction from running twice, and a cancelled transaction
answers one reason per item. Writing that here would mean keeping a request signer and a wire
protocol in this repository. The change stream has a client of its own.

**aws-config.** It reads credentials where every AWS tool reads them: the environment, the shared
files, a web identity, a container's or a machine's role. Its `sso` and `credentials-process`
features stay off, since a server signs in through neither.

**aws-smithy-http-client.** The SDKs' default HTTPS client brings aws-lc-rs. This crate builds the
same client on ring, which the workspace runs on.

**The adapter and the tests.** The adapter depends on `chrono` for the milliseconds a log row keeps.
Its tests answer requests as DynamoDB would from a local server written with `axum`, for what
LocalStack cannot be made to do. `dynamodb-testing` starts LocalStack 4.14.0, C#'s pin, from
`testcontainers-modules`' generic image.
