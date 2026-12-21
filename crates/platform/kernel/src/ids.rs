//! Tenant and stream identifiers, in the exact text forms the C# reference implementation
//! stores (its ADRs 0011 and 0029).

use std::fmt;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use uuid::Uuid;

/// Why an identifier was rejected.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum IdError {
    #[error("tenant id must not be empty")]
    NilTenant,
    #[error(
        "'{value}' is not a valid stream id; expected '{{prefix}}:{{guid:N}}' or '{{prefix}}:{{tenant:N}}:{{guid:N}}'"
    )]
    MalformedStreamId { value: String },
}

/// The tenant a stream, an event and a read-model row belong to.
///
/// Tenancy is a security boundary, so the tenant travels as its own type rather than a bare
/// `Uuid`: confusing it with any other identifier is a cross-tenant leak, and the compiler now
/// refuses the confusion. A `TenantId` never wraps the nil UUID.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TenantId(Uuid);

impl TenantId {
    /// The tenant every stream belongs to until a second tenant exists. A frozen constant: the
    /// pre-tenancy corpus resolves to it permanently, and migrations 0016 and 0017 pin the same
    /// literal in SQL.
    pub const DEFAULT: TenantId = TenantId(Uuid::from_u128(1));

    pub fn new(value: Uuid) -> Result<Self, IdError> {
        if value.is_nil() {
            return Err(IdError::NilTenant);
        }
        Ok(Self(value))
    }

    pub const fn as_uuid(&self) -> Uuid {
        self.0
    }
}

impl fmt::Display for TenantId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.hyphenated().fmt(f)
    }
}

// A flat UUID string, never a nested object: the events table's generated tenant_id column
// reads metadata->>'tenant_id' and casts it to uuid.
impl Serialize for TenantId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for TenantId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Uuid::deserialize(deserializer)?;
        TenantId::new(value).map_err(serde::de::Error::custom)
    }
}

const PROCESS_MANAGER_PREFIX: &str = "pm-";

/// The leading segment of a stream id: the aggregate type or process-manager category.
///
/// Built only in `const` items, where an invalid prefix is a compile error rather than a
/// runtime one:
///
/// ```
/// use kernel::StreamPrefix;
/// const ORDER: StreamPrefix = StreamPrefix::aggregate("order");
/// assert_eq!(ORDER.as_str(), "order");
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct StreamPrefix(&'static str);

impl StreamPrefix {
    /// An aggregate stream prefix, by convention the aggregate type in lowercase. It must be
    /// non-empty, contain no colon, and stay clear of the process-manager family.
    pub const fn aggregate(prefix: &'static str) -> Self {
        assert!(
            is_valid_prefix(prefix),
            "a stream prefix is non-empty and has no colon"
        );
        assert!(
            !starts_with(prefix, PROCESS_MANAGER_PREFIX),
            "the pm- prefix family is reserved for process managers"
        );
        Self(prefix)
    }

    /// A process-manager stream prefix, which must carry the `pm-` family prefix so read paths
    /// can tell coordination state from aggregate history.
    pub const fn process_manager(prefix: &'static str) -> Self {
        assert!(
            is_valid_prefix(prefix),
            "a stream prefix is non-empty and has no colon"
        );
        assert!(
            starts_with(prefix, PROCESS_MANAGER_PREFIX),
            "a process-manager prefix starts with pm-"
        );
        Self(prefix)
    }

    pub const fn as_str(&self) -> &'static str {
        self.0
    }
}

const fn is_valid_prefix(prefix: &str) -> bool {
    let bytes = prefix.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b':' {
            return false;
        }
        index += 1;
    }
    true
}

const fn starts_with(value: &str, prefix: &str) -> bool {
    let (value, prefix) = (value.as_bytes(), prefix.as_bytes());
    if value.len() < prefix.len() {
        return false;
    }
    let mut index = 0;
    while index < prefix.len() {
        if value[index] != prefix[index] {
            return false;
        }
        index += 1;
    }
    true
}

/// A stream identifier: `{prefix}:{id:N}` for the default tenant, `{prefix}:{tenant:N}:{id:N}`
/// for any other.
///
/// `N` is the 32-digit hexadecimal UUID form with no hyphens. The colon appears in neither a
/// prefix nor that form, so parsing is unambiguous even for hyphenated process-manager prefixes.
/// The default tenant is the absence of a tenant segment, which keeps pre-tenancy streams and new
/// default-tenant streams in one shape.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct StreamId {
    value: String,
    tenant: TenantId,
}

impl StreamId {
    pub fn new(prefix: StreamPrefix, tenant: TenantId, id: Uuid) -> Self {
        let value = if tenant == TenantId::DEFAULT {
            format!("{}:{}", prefix.as_str(), id.simple())
        } else {
            format!(
                "{}:{}:{}",
                prefix.as_str(),
                tenant.as_uuid().simple(),
                id.simple()
            )
        };
        Self { value, tenant }
    }

    /// Parses a stored stream id. Validates structure only; whether the prefix names a known
    /// aggregate is a routing question for the reader, not for this type.
    pub fn parse(value: &str) -> Result<Self, IdError> {
        let malformed = || IdError::MalformedStreamId {
            value: value.to_owned(),
        };
        let segments: Vec<&str> = value.split(':').collect();
        let tenant = match segments.as_slice() {
            [prefix, id] if !prefix.is_empty() && is_compact_uuid(id) => TenantId::DEFAULT,
            [prefix, tenant, id]
                if !prefix.is_empty() && is_compact_uuid(tenant) && is_compact_uuid(id) =>
            {
                let tenant = Uuid::try_parse(tenant).map_err(|_| malformed())?;
                TenantId::new(tenant).map_err(|_| malformed())?
            }
            _ => return Err(malformed()),
        };
        Ok(Self {
            value: value.to_owned(),
            tenant,
        })
    }

    pub fn as_str(&self) -> &str {
        &self.value
    }

    pub const fn tenant(&self) -> TenantId {
        self.tenant
    }

    /// True for the `pm-` family. Projections and the global read skip these streams: they hold
    /// process-manager coordination state, never an integration contract.
    pub fn is_process_manager(&self) -> bool {
        self.value.starts_with(PROCESS_MANAGER_PREFIX)
    }
}

impl fmt::Display for StreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.value)
    }
}

fn is_compact_uuid(segment: &str) -> bool {
    segment.len() == 32 && segment.bytes().all(|byte| byte.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests {
    use super::*;

    const ORDER: StreamPrefix = StreamPrefix::aggregate("order");
    const FULFILLMENT: StreamPrefix = StreamPrefix::process_manager("pm-order-fulfillment");

    fn id() -> Uuid {
        Uuid::parse_str("6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10").unwrap()
    }

    fn tenant() -> TenantId {
        TenantId::new(Uuid::parse_str("3c9e5a71-0d2f-4b86-9e13-a7c4f2d8b650").unwrap()).unwrap()
    }

    #[test]
    fn the_default_tenant_is_the_frozen_constant() {
        assert_eq!(
            TenantId::DEFAULT.to_string(),
            "00000000-0000-0000-0000-000000000001"
        );
    }

    #[test]
    fn a_nil_tenant_is_rejected() {
        assert_eq!(TenantId::new(Uuid::nil()), Err(IdError::NilTenant));
        assert!(
            serde_json::from_str::<TenantId>("\"00000000-0000-0000-0000-000000000000\"").is_err()
        );
    }

    #[test]
    fn a_default_tenant_stream_has_two_segments() {
        let stream = StreamId::new(ORDER, TenantId::DEFAULT, id());
        assert_eq!(stream.as_str(), "order:6f2b1c1e4b8a4d6e9a510c3f7d2e8a10");
    }

    #[test]
    fn another_tenant_adds_a_middle_segment() {
        let stream = StreamId::new(ORDER, tenant(), id());
        assert_eq!(
            stream.as_str(),
            "order:3c9e5a710d2f4b869e13a7c4f2d8b650:6f2b1c1e4b8a4d6e9a510c3f7d2e8a10"
        );
        assert_eq!(stream.tenant(), tenant());
    }

    #[test]
    fn parse_recovers_the_tenant_from_either_form() {
        let default = StreamId::parse("order:6f2b1c1e4b8a4d6e9a510c3f7d2e8a10").unwrap();
        assert_eq!(default.tenant(), TenantId::DEFAULT);
        let scoped = StreamId::new(ORDER, tenant(), id());
        assert_eq!(StreamId::parse(scoped.as_str()).unwrap(), scoped);
    }

    #[test]
    fn parse_accepts_a_hyphenated_process_manager_prefix() {
        let stream = StreamId::new(FULFILLMENT, TenantId::DEFAULT, id());
        let parsed = StreamId::parse(stream.as_str()).unwrap();
        assert!(parsed.is_process_manager());
    }

    #[test]
    fn parse_rejects_malformed_ids() {
        for value in [
            "",
            "order",
            ":6f2b1c1e4b8a4d6e9a510c3f7d2e8a10",
            "order:6f2b1c1e-4b8a-4d6e-9a51-0c3f7d2e8a10",
            "order:6f2b1c1e4b8a4d6e9a510c3f7d2e8a1",
            "order:a:b:c",
            "order:00000000000000000000000000000000:6f2b1c1e4b8a4d6e9a510c3f7d2e8a10",
        ] {
            assert!(StreamId::parse(value).is_err(), "accepted '{value}'");
        }
    }
}
