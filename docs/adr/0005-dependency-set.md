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
| `sqlx` | 0.9.1 | PostgreSQL access, default features off: `runtime-tokio`, `postgres`, `uuid`, `chrono`. No ORM, no compile-time query macros, no `json` feature. |
| `sha2` | 0.11.3 | Migration checksums, the same SHA-256 the C# runner stores. |
| `testcontainers-modules` | 0.16.0 | PostgreSQL 16 in integration tests (`postgres:16.6-alpine`, the C# tests' image). Dev-dependency only. |

## Consequences

- Adding a crate means amending this ADR in the same change, with the reason.
- Logging and tracing are not in the set yet. The first host that needs them adds `tracing` here.
- `sqlx` 0.9 requires SQL text to be `&'static str` or wrapped in `AssertSqlSafe`. Every
  statement in the adapter is a literal. The one formatted statement, `CREATE DATABASE` in the
  integration test, builds its names from fixed text and UUID hex.
