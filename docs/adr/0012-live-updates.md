# 0012. Live Updates

## Status

Accepted (December 2026)

## Context

C#'s Web host renders its pages on the server and keeps them live. A page that shows a resource
registers with an in-process dispatcher under a key of tenant, resource type and resource id. The
Web host listens on PostgreSQL's `projection_committed` channel and routes each notification by
the projection that published it: the order detail's to an order, the inventory dashboard's to
the inventory, the order list's to a customer's orders, the throughput meter's to the meter. A
page registered under the notification's key reads its resource again through the API.

The projections here already publish C#'s notifications with C#'s statement (ADR 0007). What the
Web host still lacks is the API's answer to one question it asks before a page registers: may
this user follow this resource? It posts `{"resourceType": 0, "resourceId": "..."}` to
`POST /subscriptions/authorize`, signed for the user with no roles, and registers the page only
when the answer is 200 with `allowed` true and a tenant. It keys the registration by that tenant.
Every other answer is a denial, a 404 included, so in front of this API every page has loaded
once and stayed as it loaded.

C#'s `SubscriptionsEndpoint` reads the user's roles from the current-roles read model and decides
on one of four resources, which C# numbers in the order it declares them and System.Text.Json
writes as numbers:

- an order, named by its id: `ViewOrder`, and then a user who may view customers follows any
  order. Any other user follows an order whose header, read in the user's tenant, names them as
  its customer;
- the inventory dashboard: `ViewInventory`;
- a customer's orders, named by the customer's id: `ViewOrder`, and then a user who may view
  customers follows anyone's. Any other user follows their own;
- the order throughput meter: `ViewOrderThroughput`.

Any other number is denied. The answer is `{"allowed":true,"tenant":"..."}` or
`{"allowed":false}`, with no reason, so a customer cannot tell another customer's order from one
that does not exist.

## Decision

**The check is a decision, run as the reads run.** `Commerce::authorize_subscription` in
`crates/services/commerce/src/subscriptions.rs` takes the resource and its id and answers
`SubscriptionDecision::Allowed { tenant }` or `Denied`. It reads the user's roles as a query
does and decides with the same `Principal` the queries authorize with, so a page never follows a
change its user could not read. The only errors it returns are reads that fail. It is not a
query: a refused query answers 403 and names the permission it lacked, and a denial here is an
answer that names nothing. C# runs its check outside its query bus for the same reason.

**An order: the permission, then ownership.** A user without `ViewOrder` is denied. A user who
may view customers follows any order, one the tenant holds or not. Any other user follows an
order whose header names them as its customer. The header comes from `ReadModels::order_header`,
the read `GetOrderDetail` answers from, so a row the detail refuses fails the check with 500 too
(ADR 0011). An order the tenant holds no header for is denied as another customer's order is.

**A customer's orders: the same split, on the ids alone.** A customer's id is the id they sign in
with, C#'s `ActorIsCustomerOwnershipResolver`, so the check reads nothing. The inventory and the
meter are decided by their permission alone, and their ids are not read.

**A number C# does not name is denied before the roles are read.** C# reads the roles first and
denies through its switch's discard arm. The two answer alike unless that read fails, where C#
answers 500.

**A denial is the same bytes whatever its reason.** A denial leaves the tenant out rather than
writing it null, and an allowed answer names the tenant the decision was made in. The Web host
keys a page's registration by that tenant alone, so the tenant comes from the decision and never
from the page. The route decides in the default tenant, the one C#'s
`CurrentRolesPrincipalFactory` gives every principal. The service decides in whatever tenant its
context names, so the route is the one place that changes when principals carry tenants of their
own.

**The request is read under ADR 0010's stricter-reader rule.** Both members are required, neither
may be null and neither may be named twice. The resource type is a whole number that fits in 32
bits and the id is a string. Names match without regard to ASCII case and other members are
ignored, as C# matches them. A body that breaks any of these answers 400 with no body, the answer
C# gives a body it cannot bind, one with a null resource type among them. C# binds a resource
type left out as the first one and an id left out or null as null, decides on that, and reads the
last of two members with one name. Before the body, the route checks what the other two gated
routes check: 401 without a verified identity, then 415, 413 and 408 (ADR 0010).

**An id in its hyphenated form alone.** An order's or a customer's id reads only in the
36-character hyphenated form, in either case. C# reads it with `Guid.TryParse`, which also takes
the simple, braced, parenthesized and hexadecimal forms and whitespace around them. Here another
form names no order and no customer, so the user is denied. The Web host writes every id it asks
about with `Guid.ToString()`, which is always the hyphenated form.

**The kernel reads a Guid inside a string by the command rule.** This is the platform change
(ADR 0003). `kernel::codec::parse_hyphenated` is the rule `kernel::hyphenated` reads a command's
Guids by (ADR 0010), taken out into a function, so the check reads an id that arrives inside a
string by the same rule. The adapter's visitor calls it, so a command reads exactly as it did.

**The path and its methods.** The route is `POST /subscriptions/authorize`, matched byte for byte
as the other routes are. Any other method on the path answers 405 with `Allow: POST`, HEAD
included. C# also matches the path with a trailing slash and in any case.

## Alternatives considered

**Run the check as a query.** It would pass through the query pipeline's logging and
authorization like any read. A refused query answers 403 with the permission it lacked, though,
so a customer would learn why they were denied, and the answer would no longer be C#'s. The Web
host reads a 403 as a denial, so nothing would break, but the bytes the check exists to keep
uniform would split by reason.

**Read an id as `Guid.TryParse` does.** This edition would then read a Guid one way in a command
and another in a subscription, and the forms it would add are ones the Web host never writes. The
exchanges record the four requests where C# allows what this edition denies.

**Bind a member left out as C# does.** A request without a resource type would ask to follow an
order, and a request without an id would follow any order for a user who may view customers.
The Web host sends neither, and the command and query bodies refuse the same input.

**Read the roles before deciding a number C# does not name.** The answers would then match C#'s
when the read fails too, at the cost of a read whose answer cannot change the decision.

## Consequences

- C#'s Web host keeps its pages live in front of this API. An end-to-end run put C#'s Web host,
  driven by headless Chromium, in front of this edition's API and workers on a fresh database.
  The order page, My orders, the inventory page and the throughput page each armed as live, and
  each showed a change made through the API behind its back without reloading. The order page
  followed its order from Draft to Placed to Cancelled as the workflow, finding no stock,
  cancelled it. With the check answered 404 by a proxy, as this API answered it before, the
  order page armed as not live and still showed the draft after the order was placed.
- The exchanges hold 66 scenarios under 20 rules and 346 checks, and all pass. Written before the
  route, 66 of the first 344 failed against this host. `tools/csharp-api-replay` finds 283
  matched and 63 explained. The subscription check adds 14 explained checks and retires the one
  that recorded C# answering a path this host did not serve.
- The 14 are: six requests that leave a member out, set one to null or name one twice, which C#
  decides on; four ids in another form than the hyphenated one, which C# reads; a trailing slash
  and a path in another case, which C# matches; and two rows no projection writes, a numbered
  status, which C# reads and allows, and a lowercase currency, which C# answers with 422
  `RULE_VIOLATED`.
- Mutation testing caught all 24 mutations of the decisions, the route, the answer and the
  kernel's Guid reading. Two survived the first run: one read the order's header in the default
  tenant and one allowed in it, whatever tenant the context named. The exchanges cannot tell,
  because the route always asks in the default tenant, so a service test now asks in a second
  one. A third mutation dropped the `ViewOrder` check before ownership, and only a service test
  of the system role caught it, until a scenario gave an order to an owner whose roles do not
  grant `ViewOrder`.
- The service has three tests of its own beside the exchanges: a customer, a stranger and Support
  following an order and a customer's orders; an unenforced principal following everything while
  the system role follows nothing; and a decision made, and an allowance granted, in a tenant
  other than the default.
