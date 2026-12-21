//! The Payment aggregate. Patterns from Chapters 7 and 9.

use std::fmt;

use kernel::{Aggregate, DecisionContext, EventCodec, StreamPrefix, Timestamp, UnexpectedEvent};
use shared_kernel::{Money, is_blank, require_amount, require_id, require_supported_text};
use uuid::Uuid;

use crate::commands::{AuthorizePayment, PaymentCommand, RefundPayment, VoidPayment};
use crate::error::{PaymentAction, PaymentError};
use crate::events::{
    PaymentAuthorized, PaymentCaptured, PaymentEvent, PaymentRefunded, PaymentVoided,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PaymentStatus {
    Authorized,
    Captured,
    Refunded,
    Voided,
}

impl fmt::Display for PaymentStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Authorized => "Authorized",
            Self::Captured => "Captured",
            Self::Refunded => "Refunded",
            Self::Voided => "Voided",
        })
    }
}

/// A payment, as far as its decisions need to know it.
///
/// The state holds only what some rule reads: the id the rejections name, the stage the payment
/// has reached, and the amount its next movement of money takes. The order id and the payment
/// method reference live in the events and the read models; no decision here depends on them, so
/// they are not kept.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Payment {
    authorized: Option<AuthorizedPayment>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct AuthorizedPayment {
    id: Uuid,
    stage: Stage,
}

// A stage keeps only the amount its next step moves. A capture takes the authorized amount and a
// refund returns the captured one, so a partial capture added later refunds what was taken
// (model.md, hotspot 2). After a refund or a void no amount is read again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Authorized { amount: Money },
    Captured { amount: Money },
    Refunded,
    Voided,
}

impl Stage {
    fn status(self) -> PaymentStatus {
        match self {
            Self::Authorized { .. } => PaymentStatus::Authorized,
            Self::Captured { .. } => PaymentStatus::Captured,
            Self::Refunded => PaymentStatus::Refunded,
            Self::Voided => PaymentStatus::Voided,
        }
    }
}

impl Aggregate for Payment {
    const NAME: &'static str = "Payment";
    const STREAM_PREFIX: StreamPrefix = StreamPrefix::aggregate("payment");

    type Command = PaymentCommand;
    type Event = PaymentEvent;
    type Error = PaymentError;

    fn decide(
        &self,
        command: &PaymentCommand,
        context: &DecisionContext,
    ) -> Result<Vec<PaymentEvent>, PaymentError> {
        let now = context.now;
        let event = match command {
            PaymentCommand::AuthorizePayment(authorize) => self.authorize(authorize, now)?,
            PaymentCommand::CapturePayment(_) => self.authorized()?.capture(now)?,
            PaymentCommand::RefundPayment(refund) => self.authorized()?.refund(refund, now)?,
            PaymentCommand::VoidPayment(void) => self.authorized()?.void(void, now)?,
        };
        Ok(vec![event])
    }

    fn evolve(&mut self, event: &PaymentEvent) -> Result<(), UnexpectedEvent> {
        match &mut self.authorized {
            Some(payment) => payment.apply(event),
            None => match event {
                PaymentEvent::PaymentAuthorized(authorized) => {
                    self.authorized = Some(AuthorizedPayment::from(authorized));
                    Ok(())
                }
                _ => Err(unexpected(event, "the payment has not been authorized")),
            },
        }
    }
}

impl Payment {
    // The C# payment leaves a second authorization of the same id to the event store's
    // concurrency check. Here it is a rule of its own, checked before anything about the request
    // and in every stage, so a retry after a void needs a new payment id (model.md, hotspot 1).
    fn authorize(
        &self,
        command: &AuthorizePayment,
        now: Timestamp,
    ) -> Result<PaymentEvent, PaymentError> {
        if let Some(payment) = &self.authorized {
            return Err(PaymentError::AlreadyAuthorized {
                payment_id: payment.id,
            });
        }
        require_id(command.payment_id, "Payment id")?;
        require_id(command.order_id, "Order id")?;
        // The shared monetary contract runs before the sign, so an amount past the range is out
        // of range even when it is negative (model.md, hotspot 4).
        require_amount(&command.amount, "Payment amount")?;
        if command.amount.is_negative() || command.amount.is_zero() {
            return Err(PaymentError::AmountNotPositive {
                payment_id: command.payment_id,
            });
        }
        require_text_present(
            &command.payment_method_reference,
            PaymentAction::Authorize,
            command.payment_id,
        )?;
        Ok(PaymentEvent::PaymentAuthorized(PaymentAuthorized {
            payment_id: command.payment_id,
            order_id: command.order_id,
            amount: command.amount,
            payment_method_reference: command.payment_method_reference.clone(),
            authorized_utc: now,
        }))
    }

    fn authorized(&self) -> Result<&AuthorizedPayment, PaymentError> {
        self.authorized.as_ref().ok_or(PaymentError::NotCreated)
    }
}

impl AuthorizedPayment {
    fn capture(&self, now: Timestamp) -> Result<PaymentEvent, PaymentError> {
        let Stage::Authorized { amount } = self.stage else {
            return Err(PaymentError::CannotCapture {
                payment_id: self.id,
                status: self.stage.status(),
            });
        };
        Ok(PaymentEvent::PaymentCaptured(PaymentCaptured {
            payment_id: self.id,
            amount,
            captured_utc: now,
        }))
    }

    fn refund(
        &self,
        command: &RefundPayment,
        now: Timestamp,
    ) -> Result<PaymentEvent, PaymentError> {
        let Stage::Captured { amount } = self.stage else {
            return Err(PaymentError::CannotRefund {
                payment_id: self.id,
                status: self.stage.status(),
            });
        };
        require_text_present(&command.reason, PaymentAction::Refund, self.id)?;
        Ok(PaymentEvent::PaymentRefunded(PaymentRefunded {
            payment_id: self.id,
            amount,
            reason: command.reason.clone(),
            refunded_utc: now,
        }))
    }

    // Once money has moved, the way back is a refund, so only an authorization can be voided.
    fn void(&self, command: &VoidPayment, now: Timestamp) -> Result<PaymentEvent, PaymentError> {
        if !matches!(self.stage, Stage::Authorized { .. }) {
            return Err(PaymentError::CannotVoid {
                payment_id: self.id,
                status: self.stage.status(),
            });
        }
        require_text_present(&command.reason, PaymentAction::Void, self.id)?;
        Ok(PaymentEvent::PaymentVoided(PaymentVoided {
            payment_id: self.id,
            reason: command.reason.clone(),
            voided_utc: now,
        }))
    }
}

// A payment words its own blank rejection, which names the command and the payment. The NUL
// rejection is the shared rule, worded the same in every context.
fn require_text_present(
    value: &str,
    action: PaymentAction,
    payment_id: Uuid,
) -> Result<(), PaymentError> {
    if is_blank(value) {
        return Err(PaymentError::BlankText { action, payment_id });
    }
    require_supported_text(value, action.text_field())?;
    Ok(())
}

impl From<&PaymentAuthorized> for AuthorizedPayment {
    fn from(event: &PaymentAuthorized) -> Self {
        Self {
            id: event.payment_id,
            stage: Stage::Authorized {
                amount: event.amount,
            },
        }
    }
}

impl AuthorizedPayment {
    // No transition is checked here. History written under an older rule must still replay, so a
    // stored event moves the payment to its stage whatever stage came before (Chapter 11).
    fn apply(&mut self, event: &PaymentEvent) -> Result<(), UnexpectedEvent> {
        self.stage = match event {
            PaymentEvent::PaymentAuthorized(_) => {
                return Err(unexpected(event, "the payment is already authorized"));
            }
            PaymentEvent::PaymentCaptured(captured) => Stage::Captured {
                amount: captured.amount,
            },
            PaymentEvent::PaymentRefunded(_) => Stage::Refunded,
            PaymentEvent::PaymentVoided(_) => Stage::Voided,
        };
        Ok(())
    }
}

fn unexpected(event: &PaymentEvent, reason: &'static str) -> UnexpectedEvent {
    UnexpectedEvent {
        aggregate: Payment::NAME,
        event_type: event.event_type(),
        reason,
    }
}
