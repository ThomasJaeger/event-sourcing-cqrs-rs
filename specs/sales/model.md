# Sales: the Order Model

This is the design-level event storming result for the Sales context, written down as text. The
behavior itself is specified in `order.scenarios.json`, which is authoritative: where this file
and the specification disagree, the specification wins and this file gets corrected.

## The process

A customer drafts an order, adds and removes lines, sets a shipping address, and places it.
Fulfillment ships the order and, once the shipment is delivered, completes it. The order can be
cancelled until it ships.

| From | Command | To | Records |
| --- | --- | --- | --- |
| nothing | `DraftOrder` | Draft | `OrderDrafted` |
| Draft | `AddOrderLine` | Draft | `OrderLineAdded` |
| Draft | `RemoveOrderLine` | Draft | `OrderLineRemoved` |
| Draft | `SetOrderShippingAddress` | Draft | `ShippingAddressSet` |
| Draft | `PlaceOrder` | Placed | `OrderPlaced` |
| Draft or Placed | `CancelOrder` | Cancelled | `OrderCancelled` |
| Placed | `ShipOrder` | Shipped | `OrderShipped` |
| Placed or Shipped | `MarkOrderCompleted` | Completed | `OrderCompleted` |

## Actors

- **Customer**, through the API or the web host: drafts, changes, places and cancels an order.
- **Fulfillment worker**: ships a placed order.
- **Order fulfillment process manager**: cancels an order as compensation when payment or
  inventory fails, and completes an order when its shipment is delivered. It sends commands like
  any other actor and never reads the aggregate.

## Commands and events

Field names are the wire names. The code is in `crates/domain/sales/src/commands.rs` and
`events.rs`.

| Command | Fields |
| --- | --- |
| `DraftOrder` | `order_id`, `customer_id` |
| `AddOrderLine` | `order_id`, `line_id`, `sku`, `quantity`, `unit_price` |
| `RemoveOrderLine` | `order_id`, `line_id` |
| `SetOrderShippingAddress` | `order_id`, `shipping_address` (`street`, `city`, `postal_code`, `country`) |
| `PlaceOrder` | `order_id` |
| `CancelOrder` | `order_id`, `reason`, `issued_by_user_id` |
| `ShipOrder` | `order_id`, `carrier`, `tracking_number` |
| `MarkOrderCompleted` | `order_id` |

| Event | Version | Fields |
| --- | --- | --- |
| `OrderDrafted` | 2 | `order_id`, `customer_id`, `drafted_utc`, `channel` |
| `OrderLineAdded` | 1 | `order_id`, `line_id`, `sku`, `quantity`, `unit_price`, `added_utc` |
| `OrderLineRemoved` | 1 | `order_id`, `line_id`, `removed_utc` |
| `ShippingAddressSet` | 1 | `order_id`, `shipping_address`, `set_utc` |
| `OrderPlaced` | 1 | `order_id`, `customer_id`, `total`, `placed_utc` |
| `OrderCancelled` | 1 | `order_id`, `reason`, `issued_by_user_id`, `cancelled_utc` |
| `OrderShipped` | 1 | `order_id`, `carrier`, `tracking_number`, `shipped_utc` |
| `OrderCompleted` | 1 | `order_id`, `completed_utc` |

`OrderDrafted` version 1 had no channel. It is read as version 2 with the channel `unknown`, or
with the channel it carries when an early migration writer stamped one.

## Invariants

| Id | Rule | Codes |
| --- | --- | --- |
| `order_created_once` | An order id can be drafted only once. | `already_drafted` |
| `order_must_exist` | Every command except DraftOrder needs an order that has already been drafted. | `not_created` |
| `lines_change_only_in_draft` | Lines can be added or removed only while the order is a draft. | `not_draft` |
| `address_changes_only_in_draft` | The shipping address can be set only while the order is a draft. | `not_draft` |
| `place_only_from_draft` | Only a draft order can be placed. | `not_draft` |
| `place_requires_lines` | An order must have at least one line to be placed. | `no_lines` |
| `place_requires_shipping_address` | An order must have a shipping address to be placed. | `shipping_address_missing` |
| `line_quantity_positive` | A line quantity must be greater than zero. | `quantity_not_positive` |
| `line_ids_unique` | A line id must be unique among the lines currently on the order. | `duplicate_line` |
| `line_must_exist_to_remove` | Only a line currently on the order can be removed. | `line_not_found` |
| `unit_price_not_negative` | A unit price must not be negative. | `negative_unit_price` |
| `order_currency_is_usd` | Every order line is priced in USD. | `currency_not_usd` |
| `amounts_within_contract` | A unit price and the order total stay within plus or minus 99999999999999.9999, and a unit price has at most four fractional digits. | `amount_out_of_range`, `too_many_fractional_digits` |
| `cancel_only_before_shipping` | An order can be cancelled only while it is a draft or placed. | `already_cancelled`, `already_shipped`, `already_completed` |
| `ship_only_when_placed` | Only a placed order can be shipped. | `not_placed` |
| `complete_only_when_placed_or_shipped` | Only a placed or shipped order can be completed. | `cannot_complete` |
| `required_text_present` | Required text must contain a character other than whitespace and must not contain a NUL character. | `blank_text`, `contains_nul` |
| `ids_not_empty` | Order, customer, and new line ids must not be the nil UUID. | `empty_id` |

## Policies outside this aggregate

These belong to the order fulfillment process manager, which the Rust implementation does not
have yet (`docs/PLAN.md`).

- When an order is placed, reserve its inventory, authorize its payment, and schedule its
  shipment. When a step fails, compensate the steps that succeeded, which can cancel the order.
- When the shipment is delivered, complete the order.

## Read models

The C# implementation projects orders into an order list, an order detail view, and a customer
summary. None of them exist in Rust yet.

## Hotspots, resolved

1. **A second draft of the same id.** Rejected as `already_drafted`, before any other check. The
   C# order leaves this to the event store's concurrency check; the outcome is the same, and the
   rule now has a name and a scenario.
2. **The channel.** A draft records the service it entered through, taken from the command's
   context, never from the request body.
3. **Money.** Lines are priced in USD only. Each line subtotal rounds half to even to two places
   before the subtotals are summed, so 1.005 and 2.005 total 3.00. Amounts stay inside
   `NUMERIC(18, 4)` because that is what the read models store.
4. **Removing a line the order does not have**, the nil id included, is `line_not_found`. There
   is no separate id check, matching C#.
5. **A removed line's id can be added again.** Uniqueness is among the lines on the order now,
   not among every line the order ever had.
6. **Two ways to finish.** Fulfillment may complete an order whether or not Sales recorded the
   shipment first, so both Placed and Shipped lead to Completed.
7. **Text.** Whitespace-only text is blank. A NUL character is refused because PostgreSQL cannot
   store it in `text` or `jsonb`, and PostgreSQL holds every read model.
