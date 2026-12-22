//! Reserving the order lines that have no recorded outcome (model.md, "Reserving the lines").
//!
//! C# sends a batch's SKU groups at the same time. A reaction runs one step at a time through its
//! port, so here they run one after another, in the order each SKU first appears, which is the
//! order the specification pins. A failure still stops only its own group, as it does in C#
//! (model.md, hotspot 3).

use fulfillment::{Inventory, InventoryCommand, ReserveInventory};
use process_manager::{Sent, WorkflowPort};
use uuid::Uuid;

use super::facts::{OrderFacts, OrderLine, SKU_TO_INVENTORY_ID};
use super::step;
use super::workflow::Workflow;
use crate::error::OrderFulfillmentError;
use crate::events::{OrderFulfillmentEvent, ReservationFailed, ReservationSucceeded};

const LINES_PER_BATCH: usize = 8;

/// Reserves every pending line, batch by batch, recording each batch's outcomes in line order
/// once all of its groups have sent. An outcome once recorded is final: a redelivery never
/// reserves that line again, even after stock arrives.
pub(super) async fn reserve_pending_lines(
    workflow: &mut Workflow,
    order: &OrderFacts,
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    let pending: Vec<&OrderLine> = order
        .lines
        .iter()
        .filter(|line| workflow.outcome_of(line.line_id).is_none())
        .collect();
    for batch in pending.chunks(LINES_PER_BATCH) {
        for outcome in reserve_batch(workflow, batch, port).await? {
            workflow.record_in_run(outcome, port).await?;
        }
    }
    workflow.save(port).await?;
    Ok(())
}

/// One SKU's lines within a batch, with each line's position in the batch.
struct SkuGroup<'a> {
    sku: &'a str,
    lines: Vec<(usize, &'a OrderLine)>,
}

fn sku_groups<'a>(batch: &[&'a OrderLine]) -> Vec<SkuGroup<'a>> {
    let mut groups: Vec<SkuGroup<'a>> = Vec::new();
    for (position, &line) in batch.iter().enumerate() {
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

/// Sends one batch and returns its outcomes in line order. A failure stops the rest of its own
/// group; the other groups still send, and then the first failure fails the delivery with nothing
/// from the batch recorded.
async fn reserve_batch(
    workflow: &Workflow,
    batch: &[&OrderLine],
    port: &mut impl WorkflowPort,
) -> Result<Vec<OrderFulfillmentEvent>, OrderFulfillmentError> {
    let mut outcomes: Vec<Option<OrderFulfillmentEvent>> = vec![None; batch.len()];
    let mut first_failure = None;
    for group in sku_groups(batch) {
        if let Err(failure) = reserve_group(workflow, &group, &mut outcomes, port).await {
            first_failure.get_or_insert(failure);
        }
    }
    match first_failure {
        Some(failure) => Err(failure),
        None => Ok(outcomes.into_iter().flatten().collect()),
    }
}

/// Looks the SKU up once and sends the group's lines one after another, because one inventory
/// holds them all.
async fn reserve_group(
    workflow: &Workflow,
    group: &SkuGroup<'_>,
    outcomes: &mut [Option<OrderFulfillmentEvent>],
    port: &mut impl WorkflowPort,
) -> Result<(), OrderFulfillmentError> {
    let Some(inventory_id) = port.look_up(SKU_TO_INVENTORY_ID, group.sku).await? else {
        let reason = format!("No inventory mapping for SKU {}.", group.sku);
        for &(position, line) in &group.lines {
            outcomes[position] = Some(failed(line, reason.clone()));
        }
        return Ok(());
    };
    for &(position, line) in &group.lines {
        let command = InventoryCommand::ReserveInventory(ReserveInventory {
            inventory_id,
            order_id: workflow.order_id(),
            line_id: line.line_id,
            quantity: line.quantity,
        });
        let key = workflow.line_key(step::RESERVE, line.line_id)?;
        outcomes[position] = Some(match port.send::<Inventory>(command, &key).await? {
            Sent::Accepted => succeeded(line, inventory_id),
            Sent::Rejected { message } => failed(line, message),
        });
    }
    Ok(())
}

fn succeeded(line: &OrderLine, inventory_id: Uuid) -> OrderFulfillmentEvent {
    OrderFulfillmentEvent::ReservationSucceeded(ReservationSucceeded {
        line_id: line.line_id,
        sku: line.sku.clone(),
        quantity: line.quantity,
        inventory_id,
    })
}

fn failed(line: &OrderLine, reason: String) -> OrderFulfillmentEvent {
    OrderFulfillmentEvent::ReservationFailed(ReservationFailed {
        line_id: line.line_id,
        sku: line.sku.clone(),
        quantity: line.quantity,
        reason,
    })
}
