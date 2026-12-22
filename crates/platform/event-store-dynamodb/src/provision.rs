//! Makes the table: C#'s `DynamoDbTableProvisioner`, the counterpart of a relational store's
//! migrations.

use std::time::Duration;

use aws_sdk_dynamodb::error::SdkError;
use aws_sdk_dynamodb::types::{
    AttributeDefinition, BillingMode, KeySchemaElement, KeyType, ScalarAttributeType,
    StreamSpecification, StreamViewType, TableStatus,
};

use crate::connection::{DynamoDbConnection, DynamoDbError, failed};
use crate::schema::{COUNTER, COUNTER_VALUE, PARTITION_KEY, SORT_KEY, key, number};
use crate::store::incomplete;

/// How often a new table is asked whether it is ready, and how long between: fifteen seconds, as
/// C# waits.
const READY_CHECKS: u32 = 60;
const READY_POLL: Duration = Duration::from_millis(250);

/// Makes the table unless it is there, waits until it serves, and seeds its position counter
/// unless it has one. Any number of hosts may do so at once.
pub async fn provision(connection: &DynamoDbConnection) -> Result<(), DynamoDbError> {
    if !is_active(connection).await? {
        create(connection).await?;
        let mut checks = 0;
        while !is_active(connection).await? {
            checks += 1;
            if checks == READY_CHECKS {
                return Err(DynamoDbError::TableNotActive {
                    table: connection.table_name().to_owned(),
                });
            }
            tokio::time::sleep(READY_POLL).await;
        }
    }
    seed_counter(connection).await
}

async fn is_active(connection: &DynamoDbConnection) -> Result<bool, DynamoDbError> {
    let describing = connection
        .table
        .describe_table()
        .table_name(connection.table_name())
        .send();
    match Box::pin(describing).await {
        Ok(described) => Ok(described
            .table()
            .and_then(|table| table.table_status())
            .is_some_and(|status| *status == TableStatus::Active)),
        Err(SdkError::ServiceError(refusal)) if refusal.err().is_resource_not_found_exception() => {
            Ok(false)
        }
        Err(error) => Err(failed("describe the table")(error)),
    }
}

async fn create(connection: &DynamoDbConnection) -> Result<(), DynamoDbError> {
    let attribute = |name, of| {
        AttributeDefinition::builder()
            .attribute_name(name)
            .attribute_type(of)
            .build()
            .map_err(incomplete)
    };
    let in_the_key = |name, of| {
        KeySchemaElement::builder()
            .attribute_name(name)
            .key_type(of)
            .build()
            .map_err(incomplete)
    };
    // The dispatch reads that something changed and never what, so the stream carries keys alone.
    let stream = StreamSpecification::builder()
        .stream_enabled(true)
        .stream_view_type(StreamViewType::KeysOnly)
        .build()
        .map_err(incomplete)?;
    let creating = connection
        .table
        .create_table()
        .table_name(connection.table_name())
        .attribute_definitions(attribute(PARTITION_KEY, ScalarAttributeType::S)?)
        .attribute_definitions(attribute(SORT_KEY, ScalarAttributeType::N)?)
        .key_schema(in_the_key(PARTITION_KEY, KeyType::Hash)?)
        .key_schema(in_the_key(SORT_KEY, KeyType::Range)?)
        .billing_mode(BillingMode::PayPerRequest)
        .stream_specification(stream)
        .send();
    match Box::pin(creating).await {
        Ok(_) => Ok(()),
        // Another host made it first, or it is still being made.
        Err(SdkError::ServiceError(refusal)) if refusal.err().is_resource_in_use_exception() => {
            Ok(())
        }
        Err(error) => Err(failed("create the table")(error)),
    }
}

/// The counter starts at zero here, once, so an append only ever moves one that exists.
async fn seed_counter(connection: &DynamoDbConnection) -> Result<(), DynamoDbError> {
    let mut row = key(COUNTER, 0);
    row.insert(COUNTER_VALUE.to_owned(), number(0));
    let seeding = connection
        .table
        .put_item()
        .table_name(connection.table_name())
        .set_item(Some(row))
        .condition_expression(format!("attribute_not_exists({PARTITION_KEY})"))
        .send();
    match Box::pin(seeding).await {
        Ok(_) => Ok(()),
        Err(SdkError::ServiceError(refusal))
            if refusal.err().is_conditional_check_failed_exception() =>
        {
            Ok(())
        }
        Err(error) => Err(failed("seed the position counter")(error)),
    }
}
