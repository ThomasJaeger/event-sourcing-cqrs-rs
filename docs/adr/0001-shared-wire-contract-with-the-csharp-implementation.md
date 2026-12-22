# 0001. Shared Wire Contract with the C# Implementation

## Status

Accepted (December 2026)

## Context

The C# reference implementation and this Rust implementation model the same domain. An event is a
fact stored as JSON, and nothing about a fact depends on the language that recorded it. If both
implementations agree on the bytes, a Rust service can read a stream a C# service wrote, either
one can migrate the shared database, and the C# history becomes a test corpus for the Rust code.

Agreement has to be exact. System.Text.Json, configured by the C# `EventStoreJsonOptions`, decides
details a Rust serializer would decide differently by default: the scale of a decimal, how many
fractional digits a timestamp keeps, whether a computed property is written.

## Decision

The Rust implementation writes and reads the C# wire format exactly.

- **Names.** Property names are snake_case. Storage names and schema versions equal the C#
  `[EventType]` registrations, including history: `OrderDrafted` version 1 upcasts to version 2.
- **Money.** `{"amount":12.50,"currency":{"code":"USD","decimal_places":2},"is_negative":false,"is_zero":false}`.
  The computed members are part of the shape. The amount is a JSON number written from the
  decimal's own text, so its scale survives (12.50 stays 12.50) and so do 18 significant digits.
  Readers use `amount` and `currency.code` and ignore the rest.
- **Timestamps.** ISO 8601 UTC with `Z`, up to seven fractional digits (100 ns ticks), trailing
  zeros trimmed, no fraction when it is zero. The range is a .NET `DateTime`'s, years 1 to 9999
  in UTC: text outside it is refused, as System.Text.Json refuses it.
- **Identifiers.** GUIDs lowercase and hyphenated in JSON. Stream ids `{prefix}:{id:N}` for the
  default tenant and `{prefix}:{tenant:N}:{id:N}` otherwise. An aggregate's prefix is its C#
  class name in lowercase, with nothing between the words: `userroles` for UserRoles.
- **Metadata.** `idempotency_key` always written, `null` when absent. `command_fingerprint` left
  out when absent. A row without `tenant_id`, or with `null`, reads as the default tenant.
- **Schema.** The PostgreSQL migrations are the C# files, byte for byte, applied by a runner that
  keeps the C# ledger: same table, same rows, same SHA-256 checksums, same advisory lock key.
  Appends take the same transaction-scoped lock key, so global positions rise in commit order no
  matter which implementation writes.
- **Instants in columns.** A `TIMESTAMPTZ` holds whole microseconds from 2000-01-01, the finer
  ticks dropped toward that instant, and `DateTime.MinValue` and `DateTime.MaxValue` as
  `-infinity` and `infinity`, which is what Npgsql writes and how it reads them back.
  `event_store_postgres::Timestamptz` carries every instant column that way, the event store's
  and every read model's, so a row at either endpoint reads the same on both sides. It reads the
  text form too, in any session time zone: a zone's local mean time shows early instants with
  offsets to the second, such as `0001-12-31 16:07:02-07:52:58 BC`, and the codec parses those
  rather than leaving them to sqlx, whose text parser expects a UTC session.

`tools/csharp-wire-fixtures` generates `fixtures/wire/csharp` from the C# types themselves. Those
files are the test oracle: the Rust codec must decode each one and re-encode it to the same JSON,
decimal text included. `StreamIds.json` holds the stream ids C# builds for each aggregate in both
tenant forms. C# derives a prefix from a type name and Rust spells it by hand, so each domain
crate checks its prefixes against that file.

## Consequences

- Either implementation reads the other's history. A test in `event-store-postgres` stores C#
  fixture rows, reads them back through the Rust adapter, upcasts the version-1 draft, and has
  the rebuilt order decide its next command.
- A database migrated by either runner is current for the other. This was checked by running the
  C# migration CLI and the Rust runner against the same PostgreSQL 16 server in both orders: each
  found nothing pending, and the two ledgers were identical.
- A change to the wire format is a change to both implementations. The fixtures are regenerated
  from C#, never edited by hand.
- **Recorded differences.** Each one leaves the stored history readable by both sides.
  - C# escapes non-ASCII and HTML-sensitive characters as `\uXXXX`. serde_json writes UTF-8.
    PostgreSQL's `jsonb` stores both as the same value, so nothing observable changes there. A
    store that keeps JSON as text, such as the C# SQL Server adapter, would need byte-level parity.
    The amendment below gives such a store C#'s bytes.
  - C# fills a missing payload field with its default value. Rust refuses the payload as
    malformed. Both skip unknown fields.
  - C# fills a missing metadata member with its default too, so it reads `{}` as an event of the
    default tenant with empty ids and no source. Rust refuses metadata that lacks any member but
    `tenant_id`, `idempotency_key` and `command_fingerprint`, as it refuses such a payload. An
    order's history shows the difference: C# replays the event, and Rust answers that the history
    cannot be rebuilt (ADR 0011).
  - Rust refuses to append an event whose timestamp is finer than a microsecond, where Npgsql
    would truncate it without a word. The Rust clock already truncates to microseconds. The rule
    covers `DateTime.MaxValue`, which Npgsql would store whole as `infinity`: Rust reads such a
    row, as `Timestamp::MAX`, but never writes one.
  - Near PostgreSQL's last representable instant, in year 294276, Npgsql 9.0.3's tick
    arithmetic overflows and reads the value as an instant in December 1999. Rust refuses it as
    outside the instants a `DateTime` holds, as both sides refuse any finite value past year
    9999 that does not overflow. Neither side writes such an instant.
  - A second creation command for an existing id is a domain rejection in Rust, checked before
    anything else: `already_drafted`, `already_created`, `already_scheduled`,
    `already_authorized`. C# leaves it to the event store's concurrency check, which runs after
    the C# factory has validated the command's fields. A second creation that also carries a bad
    field is therefore refused for the field in C# and as a duplicate in Rust. Neither writes a
    second creation event.
  - A role number C# does not define (anything outside 0 to 3) fails to decode in Rust, in a
    command or an event. C# refuses it on assignment, as "Cannot assign an undefined role.", and
    on revocation as a role the user does not hold, so no history C# writes contains one. C#'s
    replay does not check the number; Rust's refuses the stream.
  - Two Inventory replays differ on history neither implementation can write. A second active
    reservation for one line replaces the first in Rust, where C# keeps both. An adjusted total
    past the 32-bit range saturates in Rust, where C# wraps around. The aggregate refuses both
    before they are recorded (`one_reservation_per_line`, `total_within_range`).

## Amendment: C#'s bytes for a store that keeps text (December 2026)

The SQL Server event store (ADR 0014) keeps JSON as text, so the first recorded difference
matters there. `kernel::as_system_text_json` rewrites the text serde_json writes into the text
System.Text.Json writes under the C# event store's encoder: compact, every character outside
ASCII and each of `"&'+<>` and the backtick escaped as an uppercase `\uXXXX`, a character beyond
the Basic Multilingual Plane as its surrogate pair, and the short escapes C# keeps for a
backspace, tab, line feed, form feed and carriage return. Member order and the text of a number
are already C#'s, and it changes neither. A store that keeps text runs every payload, metadata
document and command payload through it before writing, so every stored document is ASCII.

`tools/csharp-wire-fixtures` now writes `JsonEscaping.json`, a string holding every kind of
character, and the kernel's wire test compares the rewrite with it byte for byte. Every domain and
workflow wire test also compares the rewrite of each Rust encoding with C#'s fixture, byte for
byte, beside the comparison as JSON values it already made. PostgreSQL still receives serde_json's
text, because `jsonb` keeps the value.
