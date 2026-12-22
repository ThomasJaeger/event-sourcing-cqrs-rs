//! The SKU lookup specification is the read model's acceptance test. Every scenario in it must
//! pass against the table in memory, every rule must be demonstrated, and InventoryCreated must
//! be written by a passing scenario.

use std::path::PathBuf;

use projection::InMemoryProjectionStore;
use sku_to_inventory_id::{SkuToInventoryIdProjection, SkuToInventoryIdTables};

#[tokio::test]
async fn the_sku_lookup_satisfies_its_specification() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/read-models/sku-to-inventory-id.scenarios.json");
    let fresh = || async {
        Ok(InMemoryProjectionStore::<
            SkuToInventoryIdProjection,
            SkuToInventoryIdTables,
        >::new())
    };
    if let Err(report) =
        scenarios::verify_read_model::<SkuToInventoryIdProjection, _, _, _>(&path, fresh).await
    {
        panic!("{report}");
    }
}
