//! Why a delivery failed. The texts are the ones the specification pins, so a host logs the same
//! words C# does and the delay queue retries the same message.

use kernel::{StreamId, TimestampError, UnexpectedEvent};
use process_manager::{InvalidKey, PortError};
use uuid::Uuid;

/// A failed delivery. Every effect before it stays in place, and the message is delivered again.
#[derive(Debug, thiserror::Error)]
pub enum OrderFulfillmentError {
    /// A payment was authorized for an order the workflow never took on.
    #[error(
        "OrderFulfillment PM {stream} not found handling PaymentAuthorized for order {order_id}."
    )]
    NotStartedForPayment { stream: StreamId, order_id: Uuid },

    /// The authorization names another payment id, or another amount, than the one requested.
    #[error("Payment authorization {payment_id} does not match the payment requested by {stream}.")]
    PaymentMismatch { payment_id: Uuid, stream: StreamId },

    /// The order of an authorized payment has no history to reserve or ship from.
    #[error("Order {order_id} not found handling PaymentAuthorized.")]
    OrderNotFound { order_id: Uuid },

    /// A shipment, or the order a cancellation recovers reservations for, has no history.
    #[error("Aggregate {id} was not found.")]
    AggregateNotFound { id: Uuid },

    /// A shipment event arrived for an order the workflow never took on.
    #[error("OrderFulfillment PM {stream} not found for shipment {shipment_id}.")]
    NotStartedForShipment { stream: StreamId, shipment_id: Uuid },

    /// A shipment event arrived for a shipment the workflow did not request. A workflow that has
    /// requested none tracks the nil id.
    #[error("OrderFulfillment PM {stream} tracks shipment {tracked}, not {shipment_id}.")]
    TracksAnotherShipment {
        stream: StreamId,
        tracked: Uuid,
        shipment_id: Uuid,
    },

    /// A placed order always has an address, so this is a history the Order aggregate would never
    /// have written. Failing the delivery beats scheduling a shipment to nowhere.
    #[error("Order {order_id} has no shipping address to ship to.")]
    ShippingAddressMissing { order_id: Uuid },

    /// An aggregate refused a compensating or completing command, in its own words.
    #[error("{message}")]
    Refused { message: String },

    #[error(transparent)]
    Port(#[from] PortError),

    #[error(transparent)]
    Key(#[from] InvalidKey),

    #[error(transparent)]
    Unapplied(#[from] UnexpectedEvent),

    #[error(transparent)]
    Time(#[from] TimestampError),
}
