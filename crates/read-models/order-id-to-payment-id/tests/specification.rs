//! The payment lookup specification is the read model's acceptance test. Every scenario in it
//! must pass against the table in memory, every rule must be demonstrated, and PaymentAuthorized
//! must be written by a passing scenario.

use std::path::PathBuf;

use order_id_to_payment_id::{OrderIdToPaymentIdProjection, OrderIdToPaymentIdTables};
use projection::InMemoryProjectionStore;

#[tokio::test]
async fn the_payment_lookup_satisfies_its_specification() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/read-models/order-id-to-payment-id.scenarios.json");
    let fresh = || async {
        Ok(InMemoryProjectionStore::<
            OrderIdToPaymentIdProjection,
            OrderIdToPaymentIdTables,
        >::new())
    };
    if let Err(report) =
        scenarios::verify_read_model::<OrderIdToPaymentIdProjection, _, _, _>(&path, fresh).await
    {
        panic!("{report}");
    }
}
