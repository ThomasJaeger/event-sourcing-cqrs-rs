# Billing: the Payment Model

This is the design-level event storming result for the Billing context, written down as text. The
behavior itself is specified in `payment.scenarios.json`, which is authoritative: where this file
and the specification disagree, the specification wins and this file gets corrected.

A **Payment** is one authorization against a payment method for one order, and what happened to
the money after it. Billing does not import a Sales type: the order id arrives as a plain UUID,
and the amount is the shared kernel's `Money`.

## The process

When an order is placed, the process manager authorizes a payment for the order total. Capturing
the payment moves the money. A captured payment can be refunded, in full, when the order comes
back. An authorization that should not go ahead is voided, which is possible only before the
capture.

| From | Command | To | Records |
| --- | --- | --- | --- |
| nothing | `AuthorizePayment` | Authorized | `PaymentAuthorized` |
| Authorized | `CapturePayment` | Captured | `PaymentCaptured` |
| Captured | `RefundPayment` | Refunded | `PaymentRefunded` |
| Authorized | `VoidPayment` | Voided | `PaymentVoided` |

## Actors

- **Order fulfillment process manager**: authorizes a payment for a placed order, and voids it as
  compensation when the order cannot be fulfilled.
- **Support staff**, through the API: refund a captured payment.
- Capture has no actor yet. C# defines the command and does not dispatch it in its first
  version; the process manager records an authorization and stops there.

## Commands and events

Field names are the wire names. `Money` is `amount` and `currency` (`code`); the stored form also
carries `decimal_places`, `is_negative`, and `is_zero`.

| Command | Fields |
| --- | --- |
| `AuthorizePayment` | `payment_id`, `order_id`, `amount`, `payment_method_reference` |
| `CapturePayment` | `payment_id` |
| `RefundPayment` | `payment_id`, `reason` |
| `VoidPayment` | `payment_id`, `reason` |

| Event | Version | Fields |
| --- | --- | --- |
| `PaymentAuthorized` | 1 | `payment_id`, `order_id`, `amount`, `payment_method_reference`, `authorized_utc` |
| `PaymentCaptured` | 1 | `payment_id`, `amount`, `captured_utc` |
| `PaymentRefunded` | 1 | `payment_id`, `amount`, `reason`, `refunded_utc` |
| `PaymentVoided` | 1 | `payment_id`, `reason`, `voided_utc` |

## Invariants

| Id | Rule | Codes |
| --- | --- | --- |
| `payment_authorized_once` | A payment id can be authorized only once. | `already_authorized` |
| `payment_must_exist` | Every command except AuthorizePayment needs a payment that has already been authorized. | `not_created` |
| `ids_not_empty` | Payment and order ids must not be the nil UUID. | `empty_id` |
| `required_text_present` | Required text must contain a character other than whitespace and must not contain a NUL character. | `blank_text`, `contains_nul` |
| `amounts_within_contract` | A payment amount stays within plus or minus 99999999999999.9999 and has at most four fractional digits. | `amount_out_of_range`, `too_many_fractional_digits` |
| `amount_strictly_positive` | A payment can be authorized only for an amount greater than zero. | `amount_not_positive` |
| `capture_only_when_authorized` | Only an authorized payment can be captured. | `cannot_capture` |
| `refund_only_when_captured` | Only a captured payment can be refunded. | `cannot_refund` |
| `void_only_when_authorized` | Only an authorized payment can be voided, because once money has moved the way back is a refund. | `cannot_void` |

## The order checks run in

- **AuthorizePayment:** already authorized, payment id, order id, the amount's range, its
  precision, its sign, blank payment method reference, NUL in it.
- **RefundPayment and VoidPayment:** not created, the payment's state, blank reason, NUL in it.
- **CapturePayment:** not created, the payment's state.

## Policies around this aggregate

These belong to the order fulfillment and return process managers, which the Rust implementation
does not have yet (`docs/PLAN.md`).

- When an order is placed, authorize a payment for its total.
- When reserving the order's stock fails, or the order is cancelled, void the authorization.
- When a delivered shipment is returned, the return process manager voids the payment. Nothing
  captures a payment yet, so it is still only authorized at that point.

## Read models

The C# implementation keeps an order-to-payment lookup so a process manager can find the payment
of an order. It does not exist in Rust yet.

## Hotspots, resolved

1. **A second authorization of the same id.** Rejected as `already_authorized` in any state, a
   voided payment included. A retry after a void needs a new payment id. C# leaves this to the
   event store's concurrency check; the outcome is the same.
2. **Full amounts only.** A capture takes the whole authorized amount and a refund returns the
   whole captured amount, both read from the payment's history, so neither command carries an
   amount. Partial captures and refunds are deferred. The refund reads the captured amount, not
   the authorized one, so a partial capture added later refunds what was taken.
3. **Any currency.** Unlike an order line, a payment is not limited to USD. Its amount follows the
   shared monetary contract, the same range and precision as every amount the read models store.
4. **Range before sign.** An amount past the supported range is reported as out of range even
   when it is negative, and five fractional digits are reported before the sign, because the
   contract checks run first.
5. **Void versus refund.** Voiding releases an authorization before money moves. After a capture
   the only way back is a refund, which is what processors do.
