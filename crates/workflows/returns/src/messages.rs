//! What the return workflow reacts to. It waits on nothing, so it schedules no timeouts and reacts
//! to none.

use fulfillment::{ShipmentEvent, ShipmentReturned};
use kernel::{CodecError, EventCodec, EventPayload};
use process_manager::Message;

/// A delivered shipment came back.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReturnMessage {
    ShipmentReturned(ShipmentReturned),
}

impl Message for ReturnMessage {
    const EVENT_TYPES: &'static [&'static str] = &[ShipmentReturned::EVENT_TYPE];
    const TIMEOUT_TYPES: &'static [&'static str] = &[];

    fn current_version(event_type: &str) -> Option<u16> {
        match event_type {
            ShipmentReturned::EVENT_TYPE => Some(ShipmentReturned::VERSION),
            _ => None,
        }
    }

    // Read through the Shipment's own codec, so an older stored shape arrives upcast and the
    // workflow keeps no copy of the shape to drift from it.
    fn from_event(event_type: &str, version: u16, payload: &str) -> Result<Self, CodecError> {
        match ShipmentEvent::decode(event_type, version, payload)? {
            ShipmentEvent::ShipmentReturned(returned) => Ok(Self::ShipmentReturned(returned)),
            // Nothing else a shipment records concerns the return.
            other => Err(CodecError::UnknownEventType {
                event_type: other.event_type().to_owned(),
            }),
        }
    }

    fn from_timeout(command_type: &str, _payload: &str) -> Result<Self, CodecError> {
        Err(CodecError::UnknownCommandType {
            command_type: command_type.to_owned(),
        })
    }

    fn message_type(&self) -> &'static str {
        match self {
            Self::ShipmentReturned(_) => ShipmentReturned::EVENT_TYPE,
        }
    }
}
