# Workflows: the Order Fulfillment and Return Process Managers

This is the process-level event storming result for the two policies that coordinate the
aggregates, written down as text. The behavior itself is specified in
`order-fulfillment.scenarios.json` and `return.scenarios.json`, which are authoritative: where this
file and a specification disagree, the specification wins and this file gets corrected.

A process manager is a policy from the wall run as an event-sourced workflow (Chapter 10). It
reacts to events other aggregates record, and to timeouts it scheduled for itself, by sending
commands. It keeps its own progress as events on its own stream, so a crash between two steps
resumes from what was stored, and a redelivered message sends the same commands under the same
idempotency keys. It never changes another aggregate's state except by sending it a command, and
it never holds another aggregate's state: it reads the other aggregate's history when it needs a
fact and keeps only what it decided.

## The process

**Order fulfillment.** When an order is placed, the workflow asks Billing to authorize the order
total and gives Billing an hour. Once the payment is authorized, it reserves every order line at
the inventory that holds the line's SKU. Once every line is reserved, it asks Fulfillment to
schedule one shipment for the whole order and gives the carrier two days to dispatch it. When the
shipment is delivered, it completes the order. Anything that goes wrong on the way compensates:
the order is cancelled, every reservation the workflow made is released, and an authorized
payment is voided.

**Return.** When a delivered shipment is returned, the workflow restocks every returned line at
its inventory and then voids the order's payment. It has no compensation. A step that fails halts
the return at Stuck for a person to resolve.

## Actors

Each workflow writes its events and sends its commands as a system actor. The actor id is the
`actor_id` in the metadata of everything it writes, and the service name is the `source`.

| Workflow | Actor id | Service name |
| --- | --- | --- |
| OrderFulfillment | `0a3f0514-d51a-4699-9e3b-d311e5c57036` | `pm:order-fulfillment` |
| Return | `f37643fd-25b9-42f2-95dd-b4334630fbc5` | `pm:return` |

The order fulfillment workflow also names its actor id as the `issued_by_user_id` of every
`CancelOrder` it sends.

## Streams and keys

Each workflow instance lives on one stream, keyed by the order it serves:
`pm-order-fulfillment:{order_id:N}` and `pm-return:{order_id:N}` for the default tenant, with the
tenant segment between them for any other (`pm-order-fulfillment:{tenant:N}:{order_id:N}`). The
tenant is the one in the delivered message's metadata, and every stream the reaction reads
belongs to it.

Every command a workflow sends carries an idempotency key derived from its stream and the step
that sends it: `{stream}:{step}`, or `{stream}:{step}:{line_id:N}` when one step sends a command
per order line. A timeout is scheduled under its stream and step, and cancelled by the same pair.

| Workflow | Step | Sends or schedules | Per line |
| --- | --- | --- | --- |
| OrderFulfillment | `authorize-payment` | `AuthorizePayment` | no |
| OrderFulfillment | `reserve` | `ReserveInventory` | yes |
| OrderFulfillment | `schedule-shipment` | `ScheduleShipment` | no |
| OrderFulfillment | `cancel-order` | `CancelOrder` | no |
| OrderFulfillment | `release` | `ReleaseInventory` | yes |
| OrderFulfillment | `void-payment` | `VoidPayment` | no |
| OrderFulfillment | `mark-completed` | `MarkOrderCompleted` | no |
| OrderFulfillment | `await-payment-timeout` | `TimeoutAwaitingPaymentForOrder` | no |
| OrderFulfillment | `await-dispatch-timeout` | `TimeoutAwaitingDispatchForOrder` | no |
| Return | `restock` | `AdjustInventory` | yes |
| Return | `void-payment` | `VoidPayment` | no |

## Messages

| Workflow | Reacts to | From |
| --- | --- | --- |
| OrderFulfillment | `OrderPlaced` v1, `OrderCancelled` v1 | Order |
| OrderFulfillment | `PaymentAuthorized` v1 | Payment |
| OrderFulfillment | `ShipmentDispatched` v1, `ShipmentDelivered` v1 | Shipment |
| OrderFulfillment | `TimeoutAwaitingPaymentForOrder`, `TimeoutAwaitingDispatchForOrder` | its own delay queue entries |
| Return | `ShipmentReturned` v1 | Shipment |

A delivered event arrives through the codec of the aggregate that recorded it, so an older stored
shape arrives upcast. Both timeouts store one field, `order_id`, in the snake_case JSON C# writes
into the same delay queue.

## What the workflows read

A reaction reads other aggregates' histories and folds the facts it needs from them. A stream
with no events is an aggregate that does not exist. A history the aggregate's own replay refuses,
an event before its creation or a second creation, fails the delivery.

- **Order:** whether it exists; its lines in the order they were added, each with its line id,
  SKU and quantity, a removed line leaving the list; its shipping address; and whether it has
  been cancelled.
- **Payment:** whether it exists, and whether it is authorized now. A captured, voided or refunded
  payment is no longer authorized.
- **Shipment:** whether it exists; its order id; its lines as scheduled, each with order id, line
  id, SKU and quantity; and its status: scheduled, dispatched, delivered or returned.
- **Inventory:** its active reservations in the order they were made, each with order id, line
  id, SKU and quantity. A release removes the reservation of its line.

Two lookup tables, kept by projections, route a workflow to the aggregate it needs.

| Table | Key | Value |
| --- | --- | --- |
| `sku_to_inventory_id` | the SKU, as written on the order line | the inventory that holds it |
| `order_id_to_payment_id` | the order id, lowercase and hyphenated | the payment authorized for it |

## Sending a command

The command pipeline answers a command in one of three ways: accepted (now, or before under the
same key), rejected with the business's own message, or a write conflict on the target's stream.
It can also fail to answer at all, when its database or its connection fails. A workflow sends a
command in one of two ways.

- **A step that can fail** (authorizing the payment, scheduling the shipment, the return's void)
  treats a rejection and a write conflict alike: the step failed, and the workflow compensates or
  gets stuck. The reason it records is the rejection's message, or for a conflict
  `Concurrency conflict on stream {stream} at expected version {version}.`
- **Every other send** (reservations, restocks, compensating and completing commands) fails the
  delivery on a write conflict, so the message is delivered again. A rejection fails the delivery
  too, with the rejection's message as the error, except for a reservation or a restock, where it
  is the line's outcome.

A pipeline that fails to answer fails the delivery from every send, steps that can fail included.
Nothing is recorded for it, because the business never decided anything, and the redelivery
sends the same command under the same key.

A failed delivery leaves every effect before the failure in place: the commands sent stay sent,
and the events saved stay saved. Events recorded but not yet saved are lost, and the redelivery
records them again.

## Order fulfillment

### States

| State | Entered by |
| --- | --- |
| NotStarted | a stream with no events |
| AwaitingPayment | `OrderFulfillmentStarted` |
| AwaitingInventory | `PaymentAuthorizationRecorded` |
| AwaitingShipment | `InventoryReservationsCompleted` |
| AwaitingDispatch | `ShipmentSchedulingRequested` |
| AwaitingDelivery | `ShipmentDispatchRecorded` |
| ReleasingInventory | `ReservationReleased` |
| VoidingPayment | `PaymentVoidRequested` |
| Completed | `OrderFulfillmentCompleted` with outcome Completed |
| Cancelled | `OrderFulfillmentCompleted` with outcome Cancelled |

A workflow is **finished** in Completed or Cancelled. It is **cancelling** once it has saved a
cancellation reason, whatever its state: `OrderFulfillmentCancellationStarted` sets the reason and
leaves the state alone. `ReservationSucceeded` and `ReservationFailed` record one line's outcome,
and `ShipmentDeliveryRecorded` records the delivery; none of the three changes the state.

AwaitingShipment never lasts past one save: the workflow records
`InventoryReservationsCompleted` and `ShipmentSchedulingRequested` together. A stream that stops
there was written by something else. Only an order cancellation moves it on, as in C#; a payment
authorization only cancels the payment timeout.

The workflow keeps the outcome of every line it has tried, in the order it recorded them: reserved
at an inventory, failed with a reason, or released. A released line keeps its place.

### Events

Every event is at version 1. Field names are the wire names; `order_total` is Money.

| Event | Fields |
| --- | --- |
| `OrderFulfillmentStarted` | `order_id`, `order_total`, `payment_id` |
| `PaymentAuthorizationRecorded` | none |
| `ReservationSucceeded` | `line_id`, `sku`, `quantity`, `inventory_id` |
| `ReservationFailed` | `line_id`, `sku`, `quantity`, `reason` |
| `InventoryReservationsCompleted` | none |
| `ShipmentSchedulingRequested` | `shipment_id` |
| `ShipmentDispatchRecorded` | none |
| `ShipmentDeliveryRecorded` | none |
| `OrderFulfillmentCancellationStarted` | `reason` |
| `ReservationReleased` | `line_id` |
| `PaymentVoidRequested` | `reason` |
| `OrderFulfillmentCompleted` | `outcome`: 0 for Completed, 1 for Cancelled, written as a number |

### Commands it sends

| Command | Fields as the workflow fills them |
| --- | --- |
| `AuthorizePayment` | the minted `payment_id`, `order_id`, the started `order_total` as `amount`, and `payment_method_reference` `system-orchestrated` |
| `ReserveInventory` | the line's mapped `inventory_id`, `order_id`, `line_id`, `quantity` |
| `ScheduleShipment` | the minted `shipment_id`, `order_id`, the order's shipping address as `destination`, and every order line as a shipment line |
| `CancelOrder` | `order_id`, the saved cancellation reason, and the workflow's actor id as `issued_by_user_id` |
| `ReleaseInventory` | the line's `inventory_id`, `line_id`, and the reason `Order fulfillment released the reservation during compensation.` |
| `VoidPayment` | `payment_id` and the reason `Order fulfillment voided the authorized payment during compensation.` |
| `MarkOrderCompleted` | `order_id` |

### Reactions

**OrderPlaced.**

1. A workflow that has not started mints a payment id, records `OrderFulfillmentStarted` with the
   placed total, schedules the payment timeout for one hour after the placement occurred, and
   saves. The timeout is scheduled before the save.
2. A workflow that is cancelling and not finished resumes the cancellation with its saved reason
   (below), and stops.
3. A workflow still awaiting payment whose order has been cancelled cancels with the reason
   `Order cancelled by customer.`, and stops. A missing order stream is not cancelled.
4. A workflow still awaiting payment asks Billing to authorize the payment. When the authorization
   fails, it cancels the order without a void (compensation 1).

A redelivered placement therefore records nothing twice and asks for the authorization again
under the same key.

**PaymentAuthorized.**

1. A workflow that never started fails the delivery:
   `OrderFulfillment PM {stream} not found handling PaymentAuthorized for order {order_id}.`
2. An authorization for another payment id, or for another amount, fails the delivery and changes
   nothing: `Payment authorization {payment_id} does not match the payment requested by {stream}.`
   Amounts compare by value and currency, so `30.00` matches `30.0`.
3. Every other delivery cancels the payment timeout with the reason `Payment authorized.`
4. A cancelled workflow voids the payment if Billing still shows it authorized, and stops.
5. A cancelling workflow resumes compensation 2 with its saved reason, and stops.
6. A workflow awaiting payment records `PaymentAuthorizationRecorded` and saves.
7. A workflow awaiting inventory or dispatch needs its order. A missing order fails the delivery:
   `Order {order_id} not found handling PaymentAuthorized.` A cancelled one cancels the workflow
   with the reason `Order cancelled by customer.`, and stops.
8. A workflow awaiting inventory reserves the lines that have no recorded outcome (below). When
   every order line is then reserved, it mints a shipment id, records
   `InventoryReservationsCompleted` and `ShipmentSchedulingRequested`, schedules the dispatch
   timeout for two days after the authorization occurred, and saves; the timeout is scheduled
   before the save. When any line failed, it compensates with the reason
   `Inventory reservations could not be completed for order {order_id}.` (compensation 2).
9. A workflow awaiting dispatch, including one that just got there, asks Fulfillment to schedule
   the shipment. When that fails, it compensates with the failure's message (compensation 2).

**Reserving the lines.** The pending lines go out in batches of eight, in order line order. Within
a batch the lines are grouped by SKU, in the order each SKU first appears, and each group looks up
its SKU once. A group sends its lines one after another, because one inventory holds the SKU.

- A SKU with no inventory fails its lines without a send: `No inventory mapping for SKU {sku}.`
- A rejected reservation fails its line with Inventory's message.
- A write conflict, or a lookup or send that fails to answer, stops the rest of its own group.
  The batch's other groups still send, and once they have, the delivery fails with the first such
  error, in the order the groups ran. Nothing from that batch is recorded.

After a batch, each line's outcome is recorded in line order, saving whenever 32 events are
waiting. When every batch has run, the workflow saves what is left. An outcome once saved is
final: no redelivery reserves that line again, even after stock arrives.

**ShipmentDispatched and ShipmentDelivered.** Shipment events carry no order id, so the workflow
reads the shipment to find its order. A missing shipment fails the delivery with
`Aggregate {shipment_id} was not found.` A missing workflow fails it with
`OrderFulfillment PM {stream} not found for shipment {shipment_id}.`, and a workflow that tracks
another shipment with `OrderFulfillment PM {stream} tracks shipment {tracked}, not {shipment_id}.`
A workflow that has not requested a shipment tracks the nil id,
`00000000-0000-0000-0000-000000000000`.

- **Dispatched:** every delivery cancels the dispatch timeout with the reason
  `Shipment dispatched.` A workflow awaiting dispatch that is not cancelling records
  `ShipmentDispatchRecorded` and saves.
- **Delivered:** a workflow awaiting delivery that is not cancelling records
  `ShipmentDeliveryRecorded`, completes the order, records `OrderFulfillmentCompleted` with
  outcome Completed, and saves both events at once. Anything else does nothing.

**OrderCancelled.** A workflow that never started, or has finished, does nothing. Any other
cancels with the cancelled event's reason.

**TimeoutAwaitingPaymentForOrder.** Nothing happens unless the workflow is awaiting payment and
Billing has no record of the payment, which covers an authorization still on its way. Otherwise
the workflow cancels the order without a void, with the reason
`Payment authorization timed out for order {order_id}.` (compensation 1).

**TimeoutAwaitingDispatchForOrder.** Nothing happens for a workflow that never started or has
finished, or for one that is neither awaiting dispatch nor cancelling. Nothing happens either for
a workflow that is not cancelling whose shipment exists and has left the scheduled state, which
covers a dispatch event still on its way. Otherwise the workflow compensates with its saved reason,
or with `Shipment dispatch timed out for order {order_id}.` (compensation 2).

### Cancelling

Cancelling with a reason first takes the saved reason, if there is one, over the reason given.
A workflow still awaiting inventory then recovers the reservations it never saved: for each order
line with no recorded outcome, in order line order, it looks up the SKU's inventory and records
`ReservationSucceeded` for a reservation that inventory holds for the order and line, with the
reservation's SKU and quantity. A SKU with no inventory, or a line with no reservation, is
skipped. It saves whenever 32 events are waiting, and once more after the last line, before it
releases anything. A missing order fails the delivery with `Aggregate {order_id} was not found.`

Then a workflow whose payment Billing has no record of compensates without a void
(compensation 1), and any other compensates with releases (compensation 2).

### The compensations

The four branches of Chapter 10 come down to two routines. A failed authorization or payment
timeout is branch 1. A failed reservation, a failed shipment, and a dispatch timeout are branches
2, 3 and 4, which differ only in which lines are reserved.

**Compensation 1, nothing to void.**

1. Cancel the payment timeout, with the reason given.
2. Save `OrderFulfillmentCancellationStarted` with the reason given, unless a reason is saved
   already. From here on, the saved reason is the reason.
3. Send `CancelOrder`.
4. Record `OrderFulfillmentCompleted` with outcome Cancelled, and save.

**Compensation 2, release and void.**

1. Cancel the dispatch timeout, with the reason given.
2. Save the cancellation reason as in compensation 1.
3. Send `CancelOrder`.
4. For each line still reserved, in the order the outcomes were recorded: send
   `ReleaseInventory`, record `ReservationReleased`, and save whenever 32 events are waiting. Save
   what is left after the last line.
5. Send `VoidPayment`.
6. Record `PaymentVoidRequested` with the saved reason and `OrderFulfillmentCompleted` with
   outcome Cancelled, and save them together.

Saving the reason before any compensating send means a redelivery after a crash compensates for
the same reason, and every later step sends the first reason saved.

## Return

### States

| State | Entered by |
| --- | --- |
| NotStarted | a stream with no events |
| RestockingInventory | `ReturnProcessingStarted` |
| VoidingPayment | `InventoryRestockRecorded` |
| Completed | `ReturnProcessingCompleted` |
| Stuck | `ReturnProcessingStuck` |

`PaymentVoidRecorded` records the void and leaves the state at VoidingPayment until the
completion beside it. Completed and Stuck are terminal: no reaction records anything for a return
in either state. Replay still applies any event stored after them, as hotspot 11 describes.

### Events

| Event | Fields |
| --- | --- |
| `ReturnProcessingStarted` | `order_id` |
| `InventoryRestockRecorded` | none |
| `PaymentVoidRecorded` | none |
| `ReturnProcessingCompleted` | none |
| `ReturnProcessingStuck` | `reason` |

Every event is at version 1.

### Commands it sends

| Command | Fields as the workflow fills them |
| --- | --- |
| `AdjustInventory` | the line's mapped `inventory_id`, the returned quantity as `quantity_delta`, and the reason `Restock for returned order {order_id}.` |
| `VoidPayment` | the mapped `payment_id` and the reason `Void for returned order {order_id}.` |

### Reaction to ShipmentReturned

1. Read the shipment. A missing one fails the delivery:
   `Shipment {shipment_id} not found handling ShipmentReturned.`
2. Load the workflow for the shipment's order. A completed or stuck one does nothing.
3. A workflow that has not started records `ReturnProcessingStarted` and saves.
4. A workflow restocking sends `AdjustInventory` for every shipment line, through the same
   batches of eight and SKU groups as reservations. A write conflict fails the delivery after the
   batch's other groups have sent. When any line failed, the workflow records
   `ReturnProcessingStuck` and saves, and stops. Otherwise it records `InventoryRestockRecorded`
   and saves.
5. A workflow voiding looks up the order's payment. With no mapping it records
   `ReturnProcessingStuck` with `No payment mapping for order {order_id}.` and saves. Otherwise it
   sends `VoidPayment`, a step that can fail. A failure records `ReturnProcessingStuck` with
   `Void payment failed for order {order_id}: {message}` and saves. Success records
   `PaymentVoidRecorded` and `ReturnProcessingCompleted` and saves them together.

A failed line is described as `line {line_id:N}: no inventory mapping for SKU {sku}` or
`line {line_id:N}: {message}`, and the stuck reason lists them in line order:
`Restock for order {order_id} could not complete: {failures joined by "; "}. {count} line(s) were restocked and are not reversed.`
The count is the lines that did not fail. When the last failure's message ends with a period,
the reason carries two before the count, as C# writes it.

A retried return restocks every line again under the same keys, because the restock records no
per-line outcome; the command pipeline answers the repeats from its receipts.

## Hotspots, resolved

1. **Rules above the aggregate.** C# guards `CancelOrder` in its handler with two rules no Order
   decision can see: a system actor cancelling an order that is already cancelled is a quiet
   success rather than a refusal, and an order whose shipment has dispatched cannot be cancelled
   (`Cannot cancel an order whose shipment has already dispatched.`). It also refuses
   `AuthorizePayment`, `ScheduleShipment` and `DispatchShipment` for a cancelled order
   (`Cannot continue fulfillment of a cancelled order.`). The specifications send commands to a
   world that answers as the scenario says, so they hold for either pipeline. The Rust command
   pipeline needs these rules before it delivers to these workflows.
2. **Which failures a step absorbs.** A write conflict on an authorization, a shipment request or
   a return's void is a failed step, recorded with the conflict's text. A write conflict on a
   reservation or restock escapes for redelivery, because the line's receipt makes the retry
   safe and a stored failure would be final. A pipeline that fails to answer escapes from every
   send. All three follow C#, which absorbs only a domain refusal and a concurrency conflict and
   lets any other exception propagate so the outbox redelivers the event.
3. **Concurrency inside a batch.** C# runs a batch's SKU groups at the same time. A Rust reaction
   runs one step at a time through its port, so it runs the groups one after another, in the
   order their SKUs first appear. That is the order C# produces when every send answers at once,
   as in its tests and the replay, and the order the specifications pin. To keep C#'s failure
   behavior, an error stops only its own group, and the reaction returns the first error once
   the batch is done.
4. **Bounded appends.** Per-line progress is saved at 32 waiting events, below the 33 events
   DynamoDB takes in one transaction, so one append never carries more than the narrowest event
   store accepts.
5. **Shipment events name no order.** The workflow reads the shipment to find its order, and
   checks the shipment is the one it requested, failing loudly on any other.
6. **The payment method.** The workflow authorizes with the placeholder `system-orchestrated`
   until a checkout carries the customer's real payment method.
7. **Timeouts read no clock.** A timeout falls due a fixed time after the event that started the
   wait occurred, so a redelivery schedules the same instant.
8. **Void, never refund.** Neither workflow captures a payment, so a compensation or a return
   voids the authorization. A void Billing refuses, such as for a captured payment, fails the
   delivery in order fulfillment and leaves a return stuck.
9. **Returns do not compensate.** A stuck return reverses nothing it already restocked. The
   stuck reason says how many lines were restocked, for the person who resolves it.
10. **Lookups.** `sku_to_inventory_id` and `order_id_to_payment_id` are projections in C#. Rust
    builds them with the read side. Until then, a specification's `given.lookups` supplies them.
11. **Stricter replay.** C# applies any stored event. The Rust workflows refuse a history that
    makes their state meaningless: an event before the start, a second start, and a release of a
    line with no recorded outcome. They read another aggregate's history through that
    aggregate's own replay, so a dispatch timeout that finds a shipment dispatched before it was
    scheduled fails the delivery, where C# reads the dispatch as on its way and does nothing. No
    command handler in either edition writes these histories. The C# Chapter 18 migration
    writers can write two of them for an order: a placement with no draft, when the shadow write
    of the draft was lost, and a draft written twice by the at-least-once CDC reader. They write
    into the migration demo's own store, which no workflow reads. A migration into a store a Rust
    host serves must write the draft first and write it once, or the Rust host refuses that
    order: its commands fail to load it, and a workflow delivery that reads it fails and is
    retried, where C# would go on.
12. **One decision at a time per order.** C# runs every delivery to the order fulfillment
    workflow, both its timeouts, and every order command under one lock per tenant and order. The
    order commands are the ones that name an order, plus `DispatchShipment`, which locks its
    shipment's order. The lock is a transaction-scoped PostgreSQL advisory lock whose key is the
    first eight bytes, big-endian, of the SHA-256 of `order-workflow:{tenant:N}:{order_id:N}`. A
    command a reaction sends runs inside the lock the reaction holds. The reactions depend on it.
    Without it, one delivery could reserve a line while another saves the cancellation reason,
    and the redelivered authorization would then compensate without releasing that line. With
    it, a saved reason always follows a full recovery, so a cancelling workflow's authorization
    goes straight to compensation 2. The Rust host takes the same lock under the same key, so C#
    and Rust hosts sharing a database exclude each other. The return workflow takes no lock,
    as in C#: its restocks are keyed per line, and a conflicting save fails the delivery for
    redelivery.
