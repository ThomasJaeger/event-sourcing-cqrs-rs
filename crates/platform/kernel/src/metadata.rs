//! Event metadata: who caused an event, why, when, and for which tenant. Pattern from Chapter 8.

use serde::{Deserialize, Deserializer, Serialize};
use uuid::Uuid;

use crate::ids::TenantId;
use crate::time::Timestamp;

/// The metadata stored beside every event payload, a separate document from the payload itself.
///
/// The JSON field names and the null handling match the C# `EventMetadata` exactly (ADR 0001):
/// `idempotency_key` is always written, `null` when absent; `command_fingerprint` is left out
/// when absent. The events table projects `correlation_id`, `causation_id` and `tenant_id` out of
/// this document into generated columns, so those three names are part of the schema too.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventMetadata {
    pub event_id: Uuid,
    pub correlation_id: Uuid,
    pub causation_id: Uuid,
    pub actor_id: Uuid,
    pub source: String,
    pub occurred_utc: Timestamp,
    #[serde(
        rename = "tenant_id",
        default = "default_tenant",
        deserialize_with = "tenant_or_default"
    )]
    pub tenant: TenantId,
    pub idempotency_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command_fingerprint: Option<String>,
}

impl EventMetadata {
    /// Metadata for an event caused by this one within the same append: the causation chain
    /// points at this event, and correlation, actor, source, tenant and the command receipt
    /// carry forward. The caller supplies the new event id so the chain stays deterministic
    /// under test.
    pub fn caused(&self, event_id: Uuid, occurred_utc: Timestamp) -> Self {
        Self {
            event_id,
            correlation_id: self.correlation_id,
            causation_id: self.event_id,
            actor_id: self.actor_id,
            source: self.source.clone(),
            occurred_utc,
            tenant: self.tenant,
            idempotency_key: self.idempotency_key.clone(),
            command_fingerprint: self.command_fingerprint.clone(),
        }
    }
}

const fn default_tenant() -> TenantId {
    TenantId::DEFAULT
}

// A row written before tenancy has no tenant_id key, or an explicit null. Both mean the default
// tenant, mirroring the COALESCE on the generated tenant_id column (migration 0016).
fn tenant_or_default<'de, D: Deserializer<'de>>(deserializer: D) -> Result<TenantId, D::Error> {
    Ok(Option::<TenantId>::deserialize(deserializer)?.unwrap_or(TenantId::DEFAULT))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metadata() -> EventMetadata {
        EventMetadata {
            event_id: Uuid::from_u128(10),
            correlation_id: Uuid::from_u128(11),
            causation_id: Uuid::from_u128(12),
            actor_id: Uuid::from_u128(13),
            source: "Api".to_owned(),
            occurred_utc: Timestamp::parse("2026-03-14T09:30:05Z").unwrap(),
            tenant: TenantId::DEFAULT,
            idempotency_key: None,
            command_fingerprint: None,
        }
    }

    #[test]
    fn an_absent_idempotency_key_is_written_as_null_and_the_fingerprint_is_left_out() {
        let json: serde_json::Value = serde_json::to_value(metadata()).unwrap();
        assert_eq!(json["idempotency_key"], serde_json::Value::Null);
        assert!(json.get("command_fingerprint").is_none());
        assert_eq!(json["tenant_id"], "00000000-0000-0000-0000-000000000001");
    }

    #[test]
    fn a_pre_tenancy_row_reads_as_the_default_tenant() {
        let mut json = serde_json::to_value(metadata()).unwrap();
        json.as_object_mut().unwrap().remove("tenant_id");
        let absent: EventMetadata = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(absent.tenant, TenantId::DEFAULT);

        json["tenant_id"] = serde_json::Value::Null;
        let null: EventMetadata = serde_json::from_value(json).unwrap();
        assert_eq!(null.tenant, TenantId::DEFAULT);
    }

    #[test]
    fn a_caused_event_chains_causation_and_carries_the_rest_forward() {
        let first = EventMetadata {
            idempotency_key: Some("key".to_owned()),
            ..metadata()
        };
        let at = Timestamp::parse("2026-03-14T09:30:06Z").unwrap();
        let second = first.caused(Uuid::from_u128(20), at);
        assert_eq!(second.event_id, Uuid::from_u128(20));
        assert_eq!(second.causation_id, first.event_id);
        assert_eq!(second.correlation_id, first.correlation_id);
        assert_eq!(second.idempotency_key, first.idempotency_key);
        assert_eq!(second.occurred_utc, at);
    }
}
