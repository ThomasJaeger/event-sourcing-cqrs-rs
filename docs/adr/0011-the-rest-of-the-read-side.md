# 0011. The Rest of the Read Side

## Status

Accepted (December 2026)

## Context

Increment 4 ported the three projections the rest of the system needed first (ADR 0007), and the
API host serves one query over them, the order list (ADR 0010). C# keeps four more read models,
and its Api answers six more queries, five of them from those read models:

- the inventory dashboard: a row per SKU with its stock on hand and reserved, and a
  projection-private record of each reserved line. `GetAllInventoryDashboard` lists a tenant's
  rows and `GetInventoryDashboardBySku` finds one;
- the customer summary: each customer's order count, lifetime value and last order, read by
  `GetCustomerSummary`;
- the order throughput meter: a count of order events per second, read by `GetOrderThroughput`;
- the order detail: an order's header, lines and timeline, read by `GetOrderDetail`.

The sixth, `GetOrderHistory`, reads no read model. It rebuilds an order from its own stream, one
step per event, for the order page's history. A C# Web host in front of this edition's API finds
none of those six queries, so its pages over them fail while its commands and its order list
work.

## Decision

**Each read model as increment 4's were.** A read model is specified from the C# projection,
its unit of work and its tests, and its specification is replayed against C#'s projection on
PostgreSQL by `tools/csharp-scenario-replay`. Its crate is built from the specification and runs
it in memory and on PostgreSQL 16. Its queries then join the service's port, the API's catalog
and the exchanges, which `tools/csharp-api-replay` replays against C#'s Api.

**An INTEGER column refuses a sum outside 32 bits.** The dashboard keeps its quantities in
`INTEGER` columns and changes them by adding to the stored value, and PostgreSQL refuses a sum
outside 32 bits with "integer out of range" rather than wrap it. The delivery fails, and the
projection stops at that event, in either edition. `projection::columns` gains `integer_sum` and
`ColumnError::IntegerOverflow`, so the in-memory tables refuse the same sums the column refuses.
The rule sits beside `numeric_18_4` in the platform crate because every read model that counts
needs it; the customer summary's order count uses it too.

**The inventory dashboard.** `crates/read-models/inventory-dashboard`, 38 scenarios under 14
rules, keeps C#'s statements, and with them what they do with events the Inventory aggregate
never records:

- creating inventory inserts its row and tells the readers. It inserts nothing over an inventory
  already listed or a SKU another inventory holds in the tenant, because C#'s untargeted
  `ON CONFLICT DO NOTHING` yields to either key, and it tells the readers all the same;
- an adjustment, a reservation and a release change the row of a listed inventory and tell the
  readers. For an inventory never listed they change no row and tell nobody, though a
  reservation still records its line and a release still deletes it;
- a reservation adds its quantity and then records its line, unless the line is recorded
  already. A line reserved twice counts twice and keeps its first quantity, and its release
  gives back only that;
- a release with no record changes nothing and tells nobody, and the checkpoint advances past
  it;
- a release adds the negation of the recorded quantity, which C# computes unchecked: the least
  integer negates to itself. `wrapping_neg` does the same, so the release of such a record fails
  against reserved stock below zero and stores the least integer against none, as C#'s does. A
  checked negation would fail the second case too, and the specification has a scenario that
  tells the two apart.

**A query's order is C#'s, collation included.** C#'s `GetAllAsync` orders the dashboard by
`sku` under the database's default collation, and `inventory_dashboard::all` sends the same
`ORDER BY sku`. A deployment's collation decides where `sku-1001` falls against `SKU-2002`, for
both editions alike. The in-memory tables have no collation to follow and order by byte. A test
on the ICU `en-US` cluster pins the difference: PostgreSQL lists `sku-1001` first, memory lists
`SKU-2002` first. ADR 0007 keeps a specification's rows in key order by byte, and that rule
stands: it is about what a scenario lists, and the order a page lists is the query's to choose
(ADR 0007, Consequences). This query chooses C#'s.

**The API serves the dashboard's two queries.** Both require `ViewInventory`, which Support and
Admin hold. `GetAllInventoryDashboard` takes a payload object and answers the tenant's rows.
`GetInventoryDashboardBySku` takes `{"sku": "..."}` and answers the row, or 404 with no body
when the tenant has no such SKU. A row is written with C#'s members in C#'s order:
`inventoryId`, `sku`, `onHandQuantity`, `reservedQuantity`, `lastUpdatedUtc`. The SKU is
required, as a string, under ADR 0010's stricter-reader rule: a `sku` left out or null answers
400 `MALFORMED_PAYLOAD`, and so does one named twice. C# binds a missing or null SKU as null,
Npgsql refuses the null parameter, and the Api answers 500. Of a SKU named twice, C# reads the
last.

**The C# Api's replay runs on an ICU cluster.** Its PostgreSQL container is initialized with
`--locale-provider=icu --icu-locale=en-US`, as `postgres-testing` initializes this edition's.
The list's order is then compared under a collation that does not order by byte, so an API that
sorted by byte fails the replay as it fails the exchanges.

**A NUMERIC(28,4) column for a lifetime value.** C#'s migration 0030 widened the summary's
lifetime value to `NUMERIC(28,4)`: 24 digits before the point, where an order's total keeps 14.
`projection::columns` gains `numeric_28_4` beside `numeric_18_4`, and
`ColumnError::NumericOverflow` names the precision of the column that refused the value. A
lifetime value grows past any one order's ceiling, which a scenario shows. Its own ceiling lies
ten billion of the largest orders away, beyond what a scenario can reach, so a unit test of
`numeric_28_4` holds that boundary instead.

**The customer summary.** `crates/read-models/customer-summary`, 35 scenarios under 12 rules,
keeps C#'s statements and what they do at their edges:

- a placement adds one order and its total to the customer's summary, opening the summary if
  the tenant has none, and records the order's total privately, because a cancellation names
  the order alone. The last order time keeps the later of the two, so an older placement
  arriving late never moves it back;
- the lifetime value keeps the currency of the placement that opened it. A later placement in
  another currency adds its amount all the same, as C# trusts an order's single currency and
  checks nothing;
- an order placed twice counts twice, and its record keeps the first total, so its
  cancellation takes off only that;
- a cancellation takes its record's order and total off the summary, stamps the update, leaves
  the last order time where it was (C# ADR 0019) and deletes the record. With no record it
  changes nothing, and the checkpoint advances;
- a total that needs more than 14 digits before the point fails the delivery, because the
  order's record cannot hold it, even where the lifetime value could;
- nobody is told. C# publishes no notification for the summary, and no page subscribes to it.

**A cancellation nets out the lowest customer's record.** C# looks the record up by order and
tenant, names no order for the rows it finds, and nets out whichever PostgreSQL returns first.
Only a log that placed one order for two customers holds two such records. The Order aggregate
never writes one, so it takes a log written by hand, or a defect, to reach this. PostgreSQL's
choice moves even then: on a table without statistics the planner walks the primary key and
finds the lowest customer's record, and once the table is analyzed it scans the table and finds
the one written first. This edition sends `ORDER BY customer_id`, and the in-memory tables find
the same record. A specification cannot hold C# to a choice it does not make, so a test in the
crate holds the two stores to this one. It runs on an analyzed table, where PostgreSQL's own
order would pick the other record, and asserts that it would.

**The API serves `GetCustomerSummary`.** It requires `ViewCustomer`, which Support and Admin
hold. The permission is the whole check, as in C#, so a customer cannot read even their own
summary. The payload is `{"customerId": "..."}`, required, and read as a command's Guids are, in
the hyphenated form alone. Left out, it answers 400 `MALFORMED_PAYLOAD`, where C# binds the
empty Guid and answers 404; named twice, it answers the same, where C# reads the last. The answer
is C#'s `CustomerSummaryRow`: `customerId`, `orderCount`, `lifetimeValue` as C#'s Money at the
column's scale, `lastOrderUtc` and `lastUpdatedUtc`. A customer the tenant has not seen answers
404 with no body.

**A timestamp subtracts as .NET's `DateTime` does.** `kernel::Timestamp` gains `minus`, which
refuses an instant before the first one a .NET `DateTime` holds, 0001-01-01T00:00:00Z, with
`TimestampError::BeforeYearOne`, as `plus` refuses one past the year 9999. That refusal, once
`TimestampError::OutOfRange`, is now `PastYear9999`, since the error has two ends to name. It
also gains `truncated_to_seconds`, which drops every tick below the second, as C#'s
`occurredUtc.AddTicks(-(occurredUtc.Ticks % TimeSpan.TicksPerSecond))` does. A projection that
computes an instant can now fail on it, so `projection::ColumnError` gains `Instant`, which
carries the `TimestampError`: the in-memory tables refuse such an event, and the delivery fails,
as it fails in C#.

**The order throughput meter.** `crates/read-models/order-throughput`, 32 scenarios under 9
rules, counts the Sales events per tenant and second:

- each of the eight order events counts in the whole second it occurred in, by its metadata's
  time, so an event at 12:00:00.9999995 counts in 12:00:00. Every other event passes by;
- each counted event tells the metrics page, `order-throughput-metrics`, with the event's type
  name, as C# publishes on every event it handles;
- an event prunes its tenant's buckets older than five minutes before its own second. The bucket
  exactly five minutes back stays, because C# deletes with a strict `<`. Nothing ever prunes
  another tenant's buckets;
- an event in the first five minutes of year one fails, because C# computes where the window
  starts as `second - RetentionWindow`, a `DateTime` less a `TimeSpan`, which throws before year
  one. C# has sent the count by then, and its transaction rolls back with it, so nothing is
  written and the checkpoint stays before the event. This edition computes the window's start
  before it writes anything: the in-memory tables refuse with `ColumnError::Instant`, and
  PostgreSQL's store returns `sqlx::Error::Encode` before it sends a statement. An event at
  00:05:00 of year one counts;
- the last instant .NET holds, 9999-12-31T23:59:59.9999999, counts in 23:59:59 like any other.

Only a log written by hand, or a clock gone wrong, reaches the year-one events. The meter keeps
C#'s failure for them all the same: an event both editions read must leave both read models in
the same state, and a meter that counted it here would disagree with C#'s by a bucket.

**The API serves `GetOrderThroughput`.** It requires `ViewOrderThroughput`, which only Admin
holds. Its payload is any object, whose members are ignored, as C#'s `GetOrderThroughput` has
none to bind; anything else answers 400 `MALFORMED_PAYLOAD`. It answers the tenant's buckets in
second order, each written as C#'s `OrderThroughputRow`, `secondUtc` and `count`. A bucket the
schema holds at `-infinity` or `infinity` reads as C# reads it through Npgsql, the first and the
last instant .NET holds, so it answers 0001-01-01T00:00:00Z and 9999-12-31T23:59:59.9999999Z. The
meter never writes one; an exchange seeds both to pin the reading.

**A JSONB column keeps the value it parsed.** The order detail's timeline holds each event's
payload in a `JSONB` column. PostgreSQL parses the text it is given and forgets it: what it prints
back puts each object's members shorter name first, then in byte order, keeps the last of two
members with one name, and writes a number as `NUMERIC` writes it, without an exponent.
`projection::columns` gains `jsonb`, which prints the text PostgreSQL prints, so the in-memory
tables hold what a reader of the column gets. `ColumnError::Jsonb` refuses what the column
refuses: text that is not one JSON value, a string holding `\u0000`, and a number `NUMERIC`
cannot hold. A PostgreSQL test casts eleven documents to `JSONB` and compares the text with
`jsonb`'s, and nine documents PostgreSQL refuses are refused by `jsonb` too.

**A line held twice fails as its INSERT fails.** C# adds a line with a plain `INSERT` on the
line's key, so a line id the order still holds fails the delivery with PostgreSQL's unique
violation, and the checkpoint stays before the event. `ColumnError::DuplicateKey` names the
constraint as PostgreSQL names it, and the in-memory tables refuse the same line. The Order
aggregate never adds a line it holds, so only a log written by hand reaches this.

**The order detail.** `crates/read-models/order-detail`, 73 scenarios under 16 rules, keeps C#'s
statements over five tables: the header, the lines, the timeline, and two private records, of
the order each shipment serves and the order each payment pays for.

- a draft opens the header as `Draft`, stamped with the instant its metadata records. A second
  draft for the order keeps the first header;
- lines land whether or not the tenant holds the order's header, and never touch it, not even
  its last update. Removing a line the order does not hold removes nothing;
- the address, the placement and each milestone change a header the tenant holds and do nothing
  to one it does not. The status is the last one delivered, whatever their order;
- a shipment's dispatch, delivery and return, and a payment's capture, refund and void, name no
  order. Each finds its order through the record its shipment's scheduling or its payment's
  authorization wrote. One whose record is missing changes nothing, and the checkpoint advances
  past it. A return stamps its own column and the last update, and leaves the status as it was;
- an event changes only its own tenant's rows. The same order in another tenant keeps its
  lines, its address, its milestones and its return, and a shipment or payment recorded in one
  tenant is not found from another;
- every event whose order is known enters that order's timeline once, at its position, with its
  payload as the codec writes the event today: a version-1 draft is entered upcast, and a member
  the event does not declare is dropped. Every such event also tells the order's page, even when
  no header row changed.

**A total the column cannot hold fails before the header is looked for.** C#'s Npgsql sends each
statement unprepared, so PostgreSQL plans the placement's `UPDATE` with the bound total and fits
it to `NUMERIC(18,4)` while planning, before it looks for the header. A total the column cannot
hold therefore fails the delivery even for an order whose header the tenant does not hold, and
the C# replay confirms that it does. sqlx prepares the statement once and reuses it, and after
five executions PostgreSQL may plan it generically, which fits the total only to a row it
updates. The PostgreSQL store fits the total itself before it sends the `UPDATE`, on every
execution, and the in-memory tables fit it before they look for the header. A test runs eight
placements on one connection and then a ninth whose total has fifteen digits before the point,
and it fails if the check is removed. The specification alone did not catch that mutation.

**The API serves `GetOrderDetail`.** It requires `ViewOrder`, which Customer, Support and Admin
hold. The payload is `{"orderId": "..."}`, required and read in the hyphenated form alone. Left
out, it answers 400 `MALFORMED_PAYLOAD` where C# binds the empty Guid and answers 404; named
twice, it answers the same where C# reads the last. The answer is C#'s: the `header`, the `lines`
by line id and the `timeline` by position, each row in C#'s member order, the status by its
number, the total and each price as C#'s Money at the column's scale, and each timeline payload a
string holding the JSON as PostgreSQL prints it. An order the tenant holds no header for answers
404 with no body, and so does another customer's order when the asker cannot view customers.

**A row no projection writes answers 500.** The order list, the customer summary and the order
detail read their rows with this edition's own checks: a status that names one, a currency that
is an ISO 4217 code, an amount that is a number, an address with all four parts or none. Only the
projections write these tables, so a row that fails was written by hand or by a writer this
edition does not know. The read names the column and the value, and the query answers 500,
because the request was sound and the host could not answer it. C# reads the rows through its
domain types, and two of them answer otherwise. `Enum.Parse` takes a number for a status's name
and does not ask whether the enum defines it, so a status stored as `3` reads as `Shipped` and one
stored as `7` is answered as status 7. C#'s `Currency` throws its domain rule for `usd`, and the
Api answers 422 `RULE_VIOLATED` with the stored code in its message, as if the request had broken
a rule. Everything else this edition refuses, C# fails too, with 500: a status that is neither a
name nor a number, and a total's amount without its currency or a street without the rest of its
address, whose missing half C# reads as text and cannot. C# reads a total only when its amount is
there and an address only when its street is, and so does this edition, so a currency alone or
an address without its street reads as no total and no address. Both editions read a page of the
order list before they keep a customer's own orders, so such a row fails every page it lands on,
whoever asks. The exchanges record each difference in every query it reaches, and the rows on
which the two editions agree.

**The order history rebuilds the order from its stream.** `Commerce::get_order_history` is C#'s
`OrderHistoryReader`. It reads one bounded window of the order's stream and replays it as Chapter
9's rehydration does, stopping after each event to take a step: the event's version, the instant
the events table records, a description in C#'s words, the order as it stood after the event,
and its total. The fold is the history's own, `HistoricOrder`, which keeps what C#'s `Order`
keeps, the SKUs and the address included. The Order aggregate here keeps neither, because no
decision reads them. Each subtotal rounds half to even to its currency's places and the total
sums the subtotals onto zero dollars, as C#'s `Order.Total` does, so a line in another currency
cannot be totalled.

**A bounded window of a stream.** The kernel's `EventStore` port gains `read_stream_window`, which
reads at most the first `n` events of a stream in version order and says whether more follow, as
C#'s `IBoundedEventStreamReader` does. The event past the window is counted and never read, so a
malformed row there cannot fail the window: PostgreSQL's adapter asks for `n + 1` rows and maps
the first `n`, and the in-memory store takes `n`. Two contract cases hold every adapter to it, and
a PostgreSQL test writes a row the adapter cannot map at version 3: a window of two succeeds and
says more follow, and a window of three fails. A history reads 500, C#'s
`StreamVersionRange.MaxCount`, and leaves a longer stream to the event tools, so a query never
loads an unbounded stream.

**Failures in C#'s order.** Every event in the window is decoded before any is interpreted, with
every context's codec, as C#'s reader resolves a stored type through its registry of aggregate
events. The checks therefore fail in C#'s order: an event that does not read, then a stream that
does not open with this order's draft at version 1 in the asker's tenant, then a stream of more
than 500 events, then an event out of place. An event is out of place when its metadata names
another tenant, its version does not follow the one before, it belongs to another aggregate even
though it names the order, it names another order, it drafts the order again, or it adds a line
while a line with its id is held. Removing a line releases its id. Today's command rules are not
run again over stored events.

**Ownership is read first.** A user who cannot view customers reads only their own orders. For
them the first event is read alone, before the rest, and it must be this order's draft for them.
A first event that does not read, or does not prove the order theirs, answers as a missing order
does, so another customer learns nothing of a stream's length or condition.

**The API serves `GetOrderHistory`.** It requires `ViewOrder` and takes the order as
`GetOrderDetail` does. It answers C#'s `OrderHistoryView`: the `orderId` and the `steps`, each
with its `version`, `occurredUtc`, `description`, `snapshot` and `total`, the snapshot holding
the order's ids, its status by number, its `lines` with each `subtotal`, and its
`shippingAddress`. A signed-in user who may open the admin console also gets
`inspectionStreamId`, the stream's id for the console's event tools. The system actor and an
unenforced caller get none. A stream the tenant holds no events for answers 404 with no body. A
stream of more than 500 events answers 422 `HISTORY_TOO_LONG`, and one that cannot be rebuilt
answers 422 `HISTORY_INCOMPLETE`, each with C#'s message, which sends the client to the event
tools. The log says what the tools will find there: the stream and the whole error chain, at
`warn`, because the stream needs an operator and the host does not.

**Where the history answers otherwise.** Three kinds of stream are answered otherwise than C#
answers them, on purpose, and the exchanges record each answer:

- a subtotal or a total no decimal can hold. C# lets the `OverflowException` escape the rebuild
  and answers 500. This edition refuses the step, as it refuses a line in a currency the total
  cannot add, and answers 422 `HISTORY_INCOMPLETE`: the stream is what is wrong, not the host;
- a currency stored in lower case. C#'s `Currency` throws its domain rule while the reader
  deserializes the payload. The rule escapes the reader's own failures, and the Api answers it as
  a broken command rule, 422 `RULE_VIOLATED`, with the stored code in its message. This edition
  counts an event that does not read as one, whatever the reason. When that event comes first,
  C# throws the rule while it reads the event for a customer's ownership check, which tells any
  customer the stream exists and is broken. Here the event proves nothing, and the customer
  finds no such order;
- metadata with no members. C# reads it as an event of the default tenant and replays it. This
  edition refuses it, as ADR 0001 records, so the history is incomplete for every asker who may
  read it. When the draft is the event, it cannot prove the order the customer's, and the
  order's own customer finds no such order where C# answers the history.

**The service's port grows by one read model at a time.** `commerce::ReadModels` answers the
dashboard's rows, a customer's summary, a tenant's throughput buckets and an order's detail,
catch-up runs eight projections, and delivery hands each stored event to each of them with the
other read models, before any workflow reacts. The history needs no read model: it reads the
event store the service already holds.

## Alternatives considered

**`ORDER BY sku COLLATE "C"`.** Memory and PostgreSQL would then list the same order on any
cluster, and the in-memory tables would need no test of their own difference. A page served by
this edition would list SKUs in another order than C#'s page over the same database, and only
where the cluster's collation is not byte order, which is where nobody would look for it.

**Read a missing or null SKU as C# does.** C# answers 500 to it, and an answer of 500 says the
host failed. The request is malformed, and the stricter reader says so.

**Leave the record a cancellation nets out to PostgreSQL, as C# does.** The in-memory tables
could not follow it, and PostgreSQL's own answer changes once autovacuum analyzes the table. A
choice that turns on a table's statistics is one nobody reading the code can predict.

**Start a year-one window at the first instant instead of failing.** The meter would then count
an event that C#'s meter refuses, and the two read models over one log would differ by a bucket.
Failing keeps them equal. The event still has to be written by hand to get there.

**Leave the total to PostgreSQL's planning, with an unprepared statement.** sqlx can send a
statement unprepared, as Npgsql does, and PostgreSQL would then fail an overflowing total as it
fails C#'s. The rule would rest on how PostgreSQL plans a statement, which nobody reading the
store can see, and the in-memory tables need the rule written out anyway.

**Rebuild a history from the order detail's timeline.** The timeline already holds every event's
payload, and reading it would keep the query off the event store. It holds what the projection
made of each event, not the event as stored, and it lags the log by whatever has not been
delivered yet. C# reads the stream, and so does this edition.

**Rebuild a history with the Order aggregate.** One fold instead of two. The aggregate would then
keep the SKUs and the address that only a page shows, where its state is what its decisions read.

**Answer an overflowing total with 500, as C# does.** A 500 says the host failed. The host did
not: the stream holds a line no total can hold, and the event tools are where to look.

**Read a numbered status as C# does.** `3` would read as `Shipped`, as it does in C#, and the
page would show the order. `7` would then have to be answered as a status the domain does not
define, which no client can show. No projection writes a number into the column, so whatever
wrote one is a writer this edition cannot vouch for, and reading its rows by C#'s accident would
make that writer's mistakes part of the contract.

**Answer a currency that is not a code with 422, as C# does.** A 422 tells the client its
request broke a rule, so the client looks for something to change, and nothing it sends can
pass. The host's own row is what is wrong. The 422 also carries the stored code in its message,
which puts a row's contents in front of whoever asked.

## Consequences

- C#'s Web host gets every page it reads from this API: the inventory page, the customer page,
  the throughput page, and an order's detail with its history. No page of C#'s asks for one SKU;
  the lookup is served to any client of the API, as C#'s Api serves it. Each page loads once and
  shows itself not live, because this API has no `/subscriptions/authorize` yet.
- `tools/csharp-scenario-replay` runs 634 scenarios across fifteen files: 625 match C# and nine
  differ as ADR 0001 records. The dashboard's 38, the summary's 35, the meter's 32 and the
  detail's 73 all match. Each of eight deliberately wrong expectations in the dashboard's file,
  eight in the summary's, sixteen in the meter's and 32 in the detail's was flagged by the replay,
  each as the only scenario its run flagged. An earlier draft of this record counted twelve files
  for 529 scenarios; there were thirteen.
- The detail's wrong expectations were first written by a runner that read the file's decimals
  as floating point and wrote 12.50 back as 12.5, and every run flagged 33 scenarios, the mutated
  one among them. The runner now keeps each decimal as written and replays the file unmutated
  first, and counts a mutant only once that control replays clean.
- The exchanges hold 56 scenarios under 18 rules, 276 checks. `tools/csharp-api-replay` finds
  226 matched by C# and 50 explained.
- Mutation testing caught all 24 mutations of the dashboard's crate and all 8 of its wiring in
  the service and the API. Two of them, a release whose negation fails, were caught only by the
  scenario that tells the two negations apart, which was written for them. One API mutation was
  first written wrong, leaving out a catalog entry from a fixed-size array; the compiler refused
  it, and the corrected mutation shrinks the array and is caught by the exchanges.
- It caught all 29 mutations of the summary's crate and all 14 of its wiring. One, a lookup that
  names no order, first survived. Its test placed Bob's record before Anne's, but the planner
  walked the primary key, which lists Anne's first, so the database's order agreed with the
  query's. The test now analyzes the table first, which turns the planner to a scan in the order
  the records were written, and it asserts that PostgreSQL alone would find Bob's.
- It caught all 28 mutations of the meter's crate and all 14 of its wiring. Computing the
  window's start after the count, as C# orders it, was caught by the three scenarios where a
  year-one event fails: the in-memory tables kept the count, while a failed write has to change
  nothing.
  The buckets' read was mutated to leave the order to PostgreSQL, and its test asserts first
  that PostgreSQL alone returns the buckets out of second order, so the mutation cannot pass by
  luck.
- It caught all 48 mutations of the detail's crate and its wiring, five of them only after the
  specification and the tests grew. A return that completed the order survived, because the one
  return scenario began from a completed order; "A return leaves a shipped order Shipped" now
  catches it. A removal and an address that ignored the tenant survived, because no scenario
  held the same order in two tenants when such an event arrived. Five scenarios now do, one each
  for a removal, an address, a shipment with its completion, a cancellation and a return, beside
  the one a placement already had. The lines' and the timeline's reads were mutated to leave the
  order to PostgreSQL, and both survived: the planner walked the primary key, and the projection
  writes the timeline in position order. Each test now analyzes its table and writes its rows out
  of order, and asserts first that PostgreSQL alone returns them so. One mutation, a payload sent
  as JSON instead of a string, did not compile as first written; it was rewritten and the
  exchanges catch it.
- It caught all 41 mutations of the history: the service's rebuild, the query, the API's answers
  and both stores' windows. A window read in no order was caught only by the exchanges, and a
  window that held the whole stream in memory only by the in-memory store's own tests.
- The header read was mutated four more ways, strict where C# reads a half alone as nothing and
  lenient where C# fails, and the exchanges caught all four.
- An outside review of the detail and the history found four answers that differ from C#'s and
  were recorded nowhere: a status stored as a number, a currency that is not a code, and two
  first events a customer's ownership check reads otherwise than C# does. It found no row read
  across tenants, no order left to the database, no error swallowed and no secret logged. Each of
  the four is now an exchange, and this record says why this edition answers as it does.
- Every query C#'s Api answers is served. The live updates C#'s Web host subscribes to are not;
  ADR 0012 adds them.

## Amendment: live updates (December 2026)

ADR 0012 adds `POST /subscriptions/authorize`, so the pages the first consequence lists now show
themselves live, and C#'s Web host gets an answer to every subscription check it makes. The
exchange counts above are the file as this change left it. ADR 0012's change took out the
exchange that found no such route and put ten subscription requests into the scenarios above,
four among the rows no projection writes and six among the other routes, so those 56 scenarios
now hold 285 checks. Ten scenarios under two rules of its own bring the file to 66 scenarios, 20
rules and 346 checks, of which `tools/csharp-api-replay` finds 283 matched and 63 explained.
