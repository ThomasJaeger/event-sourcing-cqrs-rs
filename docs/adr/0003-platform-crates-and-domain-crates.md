# 0003. Platform Crates and Domain Crates

## Status

Accepted (December 2026)

## Context

This repository is meant to be a target: once a domain is understood through event storming, its
model is implemented on these patterns by people and agents following `docs/recipe.md`. That only
works if the part that varies by industry is small, clearly fenced, and cannot weaken the part
that does not vary.

## Decision

The workspace has two kinds of crates.

**Platform crates** live under `crates/platform/` and know no domain:

| Crate | Holds |
| --- | --- |
| `kernel` | ids, timestamps, metadata, stored records, the `Aggregate` and `EventCodec` contracts, the `EventStore` port and its append validation |
| `scenarios` | the runner for executable specifications |
| `event-store-memory` | the in-memory adapter, for tests and demos |
| `event-store-contract` | the cases every adapter passes |
| `event-store-postgres` | the PostgreSQL adapter and the migration runner |
| `application` | the generic command handler |

**Domain crates** live under `crates/domain/` and are written per vertical: one crate per bounded
context (`sales`), plus a shared kernel for value objects two contexts agree on (`shared-kernel`).
A domain crate depends on `kernel` and its own shared kernel. It never depends on an adapter, on
`sqlx`, or on an async runtime.

A change to a platform crate needs an ADR. A change to a domain crate needs a passing
specification.

## Consequences

- A new vertical adds domain crates and specifications. It reuses every platform crate unchanged.
  In this slice the platform is about 3,250 lines and the Order aggregate is 883.
- An agent working on a domain crate cannot break another context's guarantees by editing shared
  infrastructure. The instructions in `CLAUDE.md` put platform crates out of bounds for that work.
- The PostgreSQL migrations are still the C# implementation's full schema, read models included,
  because the database is shared with C# (ADR 0001). Separating platform tables from a vertical's
  read-model tables is open work, recorded in `docs/PLAN.md`.
