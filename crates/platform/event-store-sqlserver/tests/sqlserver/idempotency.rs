//! The idempotency store's rows, as C#'s `SqlServerIdempotencyStore` writes them. The shared
//! contract proves what the store promises.

use event_store_sqlserver::SqlServerIdempotencyStore;
use kernel::{CommandClaim, CommandKey, IdempotencyStore, TenantId};
use serde_json::json;
use uuid::Uuid;

use super::{Server, json_rows, run_with};

pub(super) async fn a_claim_and_a_completion_are_the_rows_csharp_writes(server: Server) {
    let pool = server.fresh_database().await;
    let store = SqlServerIdempotencyStore::new(pool.clone());
    let tenant = TenantId::new(Uuid::new_v4()).unwrap();
    // Every character a key may hold survives, in the readable column and in the bytes.
    let key = CommandKey::new("order-1/plåce 🔑").unwrap();
    let fingerprint = format!("v1:{}", "AB".repeat(32));

    store.claim(tenant, &key, &fingerprint).await.unwrap();
    assert!(
        store
            .record_completion(tenant, &key, "PlaceOrder")
            .await
            .unwrap()
    );

    let bytes: String = key
        .as_str()
        .bytes()
        .map(|byte| format!("{byte:02X}"))
        .collect();
    assert_eq!(
        json_rows(
            &pool,
            "SELECT tenant_id, CONVERT(VARCHAR(400), idempotency_key_bytes, 2) AS key_bytes, \
                    request_fingerprint \
             FROM event_store.command_intents",
        )
        .await,
        [json!({
            "tenant_id": tenant.as_uuid(),
            "key_bytes": bytes,
            "request_fingerprint": fingerprint,
        })]
    );
    // C# records the command's short type name, as its delay queue names commands.
    assert_eq!(
        json_rows(
            &pool,
            "SELECT tenant_id, idempotency_key, command_type, \
                    CONVERT(VARCHAR(400), idempotency_key_bytes, 2) AS key_bytes \
             FROM event_store.command_idempotency",
        )
        .await,
        [json!({
            "tenant_id": tenant.as_uuid(),
            "idempotency_key": key.as_str(),
            "command_type": "PlaceOrder",
            "key_bytes": bytes,
        })]
    );
}

pub(super) async fn a_key_completed_before_claims_kept_fingerprints_cannot_be_verified(
    server: Server,
) {
    // Migration 0008 gave every completion recorded before it an intent with no fingerprint. A
    // completion an older host records after it has none at all until the first claim binds one.
    let pool = server.fresh_database().await;
    let tenant = TenantId::DEFAULT.as_uuid();
    run_with(
        &pool,
        "INSERT INTO event_store.command_idempotency (tenant_id, idempotency_key, command_type) \
         VALUES (@P1, 'backfilled', 'PlaceOrder'), (@P1, 'unbound', 'PlaceOrder'); \
         INSERT INTO event_store.command_intents (tenant_id, idempotency_key_bytes) \
         VALUES (@P1, CONVERT(VARBINARY(200), 'backfilled'))",
        &[&tenant],
    )
    .await;
    let store = SqlServerIdempotencyStore::new(pool);

    for key in ["backfilled", "unbound"] {
        let claim = store
            .claim(
                TenantId::DEFAULT,
                &CommandKey::new(key).unwrap(),
                &format!("v1:{}", "C".repeat(64)),
            )
            .await
            .unwrap();

        assert_eq!(
            claim,
            CommandClaim {
                fingerprint: None,
                completed: true
            },
            "{key}"
        );
    }
}
