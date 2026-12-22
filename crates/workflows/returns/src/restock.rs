//! Putting the returned lines back on the shelf. The lines go out the way order fulfillment's
//! reservations do (model.md, "Reserving the lines"): eight to a batch in line order, and within
//! a batch grouped by SKU in the order each SKU first appears.

use fulfillment::{AdjustInventory, Inventory, InventoryCommand, ShipmentLine};
use kernel::StreamId;
use process_manager::{IdempotencyKey, Sent, WorkflowPort};
use uuid::Uuid;

use crate::SKU_TO_INVENTORY_ID;
use crate::error::ReturnError;

const RESTOCK: &str = "restock";
const BATCH_SIZE: usize = 8;

/// Sends one restock per returned line and answers with every line that failed, described for the
/// stuck reason, in line order. A write conflict, or any other failure of the port, fails the
/// delivery instead, once the batch it happened in has sent everything else it can.
pub(crate) async fn restock_lines<W: WorkflowPort>(
    stream: &StreamId,
    order_id: Uuid,
    lines: &[ShipmentLine],
    port: &mut W,
) -> Result<Vec<String>, ReturnError> {
    let reason = format!("Restock for returned order {order_id}.");
    let mut failures = Vec::new();
    for batch in lines.chunks(BATCH_SIZE) {
        failures.extend(restock_batch(stream, batch, &reason, port).await?);
    }
    Ok(failures)
}

// C# sends a batch's SKU groups at once. A reaction makes one effect at a time, so the groups run
// one after another, in the order C# produces when every send answers at once. To keep C#'s
// failure behavior, an error stops only its own group, and the first one fails the delivery once
// the batch is done (model.md, hotspot 3). A later group's error is dropped; the redelivery sends
// that group again.
async fn restock_batch<W: WorkflowPort>(
    stream: &StreamId,
    batch: &[ShipmentLine],
    reason: &str,
    port: &mut W,
) -> Result<Vec<String>, ReturnError> {
    let mut failed = Vec::new();
    let mut first_error = None;
    for group in sku_groups(batch) {
        match restock_group(stream, &group, reason, port).await {
            Ok(group_failed) => failed.extend(group_failed),
            Err(error) => {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
    }
    if let Some(error) = first_error {
        return Err(error);
    }
    failed.sort_by_key(|&(position, _)| position);
    Ok(failed.into_iter().map(|(_, failure)| failure).collect())
}

/// One SKU's lines within a batch, each with its place in the batch, so the failures can be put
/// back in line order after the groups have run.
struct SkuGroup<'a> {
    sku: &'a str,
    lines: Vec<(usize, &'a ShipmentLine)>,
}

fn sku_groups(batch: &[ShipmentLine]) -> Vec<SkuGroup<'_>> {
    let mut groups: Vec<SkuGroup<'_>> = Vec::new();
    for (position, line) in batch.iter().enumerate() {
        match groups.iter_mut().find(|group| group.sku == line.sku) {
            Some(group) => group.lines.push((position, line)),
            None => groups.push(SkuGroup {
                sku: &line.sku,
                lines: vec![(position, line)],
            }),
        }
    }
    groups
}

// One inventory holds the SKU, so the group looks it up once and sends its lines there one after
// another. A refusal is its line's failure and the group goes on; an error stops the group.
async fn restock_group<W: WorkflowPort>(
    stream: &StreamId,
    group: &SkuGroup<'_>,
    reason: &str,
    port: &mut W,
) -> Result<Vec<(usize, String)>, ReturnError> {
    let Some(inventory_id) = port.look_up(SKU_TO_INVENTORY_ID, group.sku).await? else {
        return Ok(group
            .lines
            .iter()
            .map(|&(position, line)| {
                let failure = format!(
                    "line {}: no inventory mapping for SKU {}",
                    line.line_id.simple(),
                    line.sku
                );
                (position, failure)
            })
            .collect());
    };
    let mut failed = Vec::new();
    for &(position, line) in &group.lines {
        let key = IdempotencyKey::for_item(stream, RESTOCK, line.line_id)?;
        let restock = InventoryCommand::AdjustInventory(AdjustInventory {
            inventory_id,
            quantity_delta: line.quantity,
            reason: reason.to_owned(),
        });
        match port.send::<Inventory>(restock, &key).await? {
            Sent::Accepted => {}
            Sent::Rejected { message } => {
                failed.push((
                    position,
                    format!("line {}: {message}", line.line_id.simple()),
                ));
            }
        }
    }
    Ok(failed)
}
