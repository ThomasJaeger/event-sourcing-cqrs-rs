# Fulfillment: the Inventory and Shipment Models

This is the design-level event storming result for the Fulfillment context, written down as text.
The behavior itself is specified in `inventory.scenarios.json` and `shipment.scenarios.json`,
which are authoritative: where this file and a specification disagree, the specification wins and
this file gets corrected.

Fulfillment owns two aggregates. An **Inventory** is the stock of one SKU and the reservations
held against it. A **Shipment** carries the reserved lines of one order to the customer. Neither
imports a Sales type: order and line ids arrive as plain UUIDs, and pricing stays in Sales.

## The process

Stock is received and counted through adjustments. When an order is placed, each of its lines
reserves stock from the inventory of its SKU. A cancelled or failed order releases its
reservations. Once every line is reserved and the payment is authorized, the order's lines are
scheduled as one shipment, which a carrier dispatches and delivers. A delivered shipment can be
returned.

### Inventory

| From | Command | To | Records |
| --- | --- | --- | --- |
| nothing | `CreateInventory` | Created | `InventoryCreated` |
| Created | `AdjustInventory` | Created | `InventoryAdjusted` |
| Created | `ReserveInventory` | Created | `InventoryReserved` |
| Created | `ReleaseInventory` | Created | `InventoryReleased` |

An inventory has no lifecycle beyond existing. Its state is the adjusted total and the active
reservations; the available stock is the total less every active reservation.

### Shipment

| From | Command | To | Records |
| --- | --- | --- | --- |
| nothing | `ScheduleShipment` | Scheduled | `ShipmentScheduled` |
| Scheduled | `DispatchShipment` | Dispatched | `ShipmentDispatched` |
| Dispatched | `DeliverShipment` | Delivered | `ShipmentDelivered` |
| Delivered | `ReturnShipment` | Returned | `ShipmentReturned` |

## Actors

- **Warehouse staff**, through the API: create an inventory for a SKU and adjust its stock.
- **Carrier integration**, through the API: dispatch, deliver, and return a shipment.
- **Order fulfillment process manager**: reserves and releases stock for order lines and
  schedules the shipment. These three commands are never sent by a person.
- **Return process manager**: restocks the lines of a returned shipment.

## Commands and events

Field names are the wire names. An `Address` is `street`, `city`, `postal_code`, `country`. A
shipment line is `order_id`, `line_id`, `sku`, `quantity`.

| Command | Fields |
| --- | --- |
| `CreateInventory` | `inventory_id`, `sku` |
| `AdjustInventory` | `inventory_id`, `quantity_delta`, `reason` |
| `ReserveInventory` | `inventory_id`, `order_id`, `line_id`, `quantity` |
| `ReleaseInventory` | `inventory_id`, `line_id`, `reason` |
| `ScheduleShipment` | `shipment_id`, `order_id`, `destination`, `lines` |
| `DispatchShipment` | `shipment_id`, `carrier_reference` |
| `DeliverShipment` | `shipment_id` |
| `ReturnShipment` | `shipment_id`, `reason` |

| Event | Version | Fields |
| --- | --- | --- |
| `InventoryCreated` | 1 | `inventory_id`, `sku`, `created_utc` |
| `InventoryAdjusted` | 1 | `inventory_id`, `sku`, `quantity_delta`, `reason`, `adjusted_utc` |
| `InventoryReserved` | 1 | `inventory_id`, `order_id`, `line_id`, `sku`, `quantity`, `reserved_utc` |
| `InventoryReleased` | 1 | `inventory_id`, `order_id`, `line_id`, `reason`, `released_utc` |
| `ShipmentScheduled` | 1 | `shipment_id`, `order_id`, `destination`, `lines`, `scheduled_utc` |
| `ShipmentDispatched` | 1 | `shipment_id`, `carrier_reference`, `dispatched_utc` |
| `ShipmentDelivered` | 1 | `shipment_id`, `delivered_utc` |
| `ShipmentReturned` | 1 | `shipment_id`, `reason`, `returned_utc` |

Quantities and deltas are 32-bit signed integers on the wire, as C# stores them.

## Invariants

### Inventory

| Id | Rule | Codes |
| --- | --- | --- |
| `inventory_created_once` | An inventory id can be created only once. | `already_created` |
| `inventory_must_exist` | Every command except CreateInventory needs an inventory that has already been created. | `not_created` |
| `ids_not_empty` | Inventory, order, and reservation line ids must not be the nil UUID. | `empty_id` |
| `required_text_present` | Required text must contain a character other than whitespace and must not contain a NUL character. | `blank_text`, `contains_nul` |
| `adjustment_not_zero` | An adjustment must change the stock, so its delta cannot be zero. | `zero_adjustment` |
| `total_within_range` | The total adjusted stock cannot exceed 2147483647 units. | `quantity_out_of_range` |
| `available_never_negative` | An adjustment cannot take the available stock, the adjusted total less every active reservation, below zero. | `adjustment_exceeds_available` |
| `reservation_quantity_positive` | A reservation quantity must be greater than zero. | `quantity_not_positive` |
| `one_reservation_per_line` | A line can hold only one active reservation at a time. | `line_already_reserved` |
| `reserve_within_available` | A reservation cannot take more than the available stock. | `insufficient_stock` |
| `release_requires_reservation` | Only a line with an active reservation can be released. | `no_active_reservation` |

### Shipment

| Id | Rule | Codes |
| --- | --- | --- |
| `shipment_scheduled_once` | A shipment id can be scheduled only once. | `already_scheduled` |
| `shipment_must_exist` | Every command except ScheduleShipment needs a shipment that has already been scheduled. | `not_created` |
| `ids_not_empty` | Shipment, order, and shipment line ids must not be the nil UUID. | `empty_id` |
| `required_text_present` | Required text must contain a character other than whitespace and must not contain a NUL character. | `blank_text`, `contains_nul` |
| `shipment_has_lines` | A shipment must carry at least one line. | `no_lines` |
| `line_quantity_positive` | Every shipment line must have a quantity greater than zero. | `quantity_not_positive` |
| `lines_distinct_of_one_order` | Every shipment line must belong to the shipment's order, and no line can appear twice. | `foreign_or_duplicate_line` |
| `dispatch_only_when_scheduled` | Only a scheduled shipment can be dispatched. | `cannot_dispatch` |
| `deliver_only_when_dispatched` | Only a dispatched shipment can be delivered. | `cannot_deliver` |
| `return_only_when_delivered` | Only a delivered shipment can be returned. | `cannot_return` |

## The order checks run in

The first failing check is the error the caller sees, so the order is part of the behavior.
Precedence scenarios pin it. One pair needs none: in AdjustInventory, the range check and the
available-stock check never fail on the same request, because only an upward delta can pass the
range and only a downward one can take the stock below zero.

- **CreateInventory:** already created, inventory id, blank SKU, NUL in the SKU.
- **AdjustInventory:** not created, zero delta, blank reason, NUL in the reason, total past the
  range, available stock below zero.
- **ReserveInventory:** not created, order id, line id, quantity, line already reserved,
  available stock.
- **ReleaseInventory:** not created, blank reason, NUL in the reason, active reservation.
- **ScheduleShipment:** already scheduled, shipment id, order id, the destination's street, city,
  postal code and country, at least one line, then each line in turn: its quantity, its id,
  its order and distinctness, its SKU. The first bad line is the one reported.
- **DispatchShipment and ReturnShipment:** not created, the shipment's state, the blank text,
  the NUL character.
- **DeliverShipment:** not created, the shipment's state.

## Policies around these aggregates

These belong to the order fulfillment and return process managers, which the Rust implementation
does not have yet (`docs/PLAN.md`).

- When an order is placed, reserve each of its lines from the inventory of the line's SKU.
- When an order fails or is cancelled, release every reservation it holds.
- When every line is reserved and the payment is authorized, schedule the shipment.
- When the shipment is delivered, complete the order in Sales.
- When a shipment is returned, restock each of its lines with an upward adjustment.

## Read models

The C# implementation projects inventories into an inventory dashboard and keeps a SKU-to-
inventory lookup that the process manager uses to route a line to its inventory. Neither exists
in Rust yet.

## Hotspots, resolved

1. **One inventory per SKU.** Two inventories for the same SKU in one tenant would split its
   stock. The aggregate cannot see other inventories, so the rule lives outside it: in C#, the
   create handler claims the SKU in a registry before it appends. Rust has no registry yet, and
   until it does, nothing stops a second inventory for a SKU.
2. **A second create or schedule of the same id.** Rejected as `already_created` or
   `already_scheduled`, before any other check. C# leaves this to the event store's concurrency
   check; the outcome is the same, and the rule now has a name and a scenario.
3. **Strict adjustments.** An adjustment that would make the available stock negative is
   refused. Overselling and compensating later is the known alternative, deferred.
4. **A reservation is per line, whatever the order.** A line id with an active reservation cannot
   be reserved again, even for a different order id. Releasing frees the line id for a new
   reservation.
5. **A release names no order.** `ReleaseInventory` carries only the line; the event records the
   order the reservation was made for. The nil line id is not checked separately, because no
   reservation can hold it: it is refused as a line with no active reservation, matching C#.
6. **Text is stored as given.** A SKU with surrounding spaces is recorded with them. Only blank
   text and the NUL character are refused, because PostgreSQL cannot store NUL in `text` or
   `jsonb`, and PostgreSQL holds every read model.
7. **Returns are strict.** Only a delivered shipment can be returned. A return in transit is
   operational realism, deferred.
8. **The largest stock.** The adjusted total is a 32-bit count. Adjusting past 2147483647 is
   refused, and the most negative delta is refused as stock that would go below zero.
9. **One wording for a change before creation.** A command for a shipment that was never
   scheduled is refused with "Shipment must be created before it can be changed.", the sentence
   C# gives every aggregate. The business would say "scheduled"; the shared sentence is kept so
   both implementations answer alike.
