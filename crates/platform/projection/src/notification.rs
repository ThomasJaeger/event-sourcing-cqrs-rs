//! What a projection tells live readers once a change commits. Pattern from Chapter 13: the push
//! carries no row data, only which resource changed, so a page re-reads the rows it shows.

use kernel::TenantId;
use serde::Serialize;

/// The PostgreSQL channel projections notify on and the C# web host listens on.
pub const CHANNEL: &str = "projection_committed";

/// A change the readers of one resource should see: which resource, and which event changed it.
///
/// A store publishes it only when the change commits, and adds the projection's name and the
/// delivery's tenant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notification {
    /// The resource whose readers are told, such as the customer whose order list changed.
    pub resource_id: String,
    /// The event that made the change.
    pub event_name: &'static str,
}

// The C# `NotificationEnvelope` under its snake_case contract, field for field and in its order,
// so a C# host routes a notification this edition published. No read model here names widgets.
#[derive(Serialize)]
struct Envelope<'a> {
    projection_name: &'a str,
    resource_id: &'a str,
    event_name: &'a str,
    widgets: [&'a str; 0],
    tenant: TenantId,
}

impl Notification {
    /// The payload published on [`CHANNEL`]: the JSON C# writes for the same envelope.
    pub fn envelope(
        &self,
        projection: &str,
        tenant: TenantId,
    ) -> Result<String, serde_json::Error> {
        serde_json::to_string(&Envelope {
            projection_name: projection,
            resource_id: &self.resource_id,
            event_name: self.event_name,
            widgets: [],
            tenant,
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(
        clippy::unwrap_used,
        reason = "test code: a broken assumption should fail the test at the line that made it"
    )]

    use super::*;

    #[test]
    fn the_envelope_is_the_csharp_one_with_no_widgets() {
        let notification = Notification {
            resource_id: "a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55".to_owned(),
            event_name: "OrderShipped",
        };
        assert_eq!(
            notification
                .envelope("order-list", TenantId::DEFAULT)
                .unwrap(),
            r#"{"projection_name":"order-list","resource_id":"a1d4f7c2-93e5-4b0a-8c7d-2e6f1b9a3c55","event_name":"OrderShipped","widgets":[],"tenant":"00000000-0000-0000-0000-000000000001"}"#
        );
    }
}
