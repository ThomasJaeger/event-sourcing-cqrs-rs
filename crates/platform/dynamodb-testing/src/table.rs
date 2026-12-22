//! The table's rows as they are, past the adapter that keeps them.

#![allow(
    clippy::unwrap_used,
    reason = "test support: a broken assumption fails the test that relied on it, at its step"
)]

use std::collections::HashMap;
use std::fmt;

use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_dynamodb::types::{
    AttributeDefinition, AttributeValue, BillingMode, KeySchemaElement, KeyType, PutRequest,
    ReturnValue, ScalarAttributeType, TableDescription, WriteRequest,
};

use tokio::task::JoinSet;

use crate::CREDENTIAL;

/// The region both editions sign for, whose tables LocalStack keeps apart from the others'.
const REGION: &str = "us-east-1";

/// A row.
pub type Item = HashMap<String, AttributeValue>;

/// The table itself, to see and write rows as they are.
pub struct Table {
    client: Client,
    name: String,
}

impl Table {
    pub fn at(service_url: &str, name: &str) -> Self {
        let http = aws_smithy_http_client::Builder::new().build_http();
        let config = aws_sdk_dynamodb::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::from_static(REGION))
            .credentials_provider(Credentials::new(CREDENTIAL, CREDENTIAL, None, None, "test"))
            .http_client(http)
            .endpoint_url(service_url)
            .build();
        Self {
            client: Client::from_conf(config),
            name: name.to_owned(),
        }
    }

    /// The table's key and nothing else.
    pub async fn make_without_a_stream(&self) {
        let mut making = self
            .client
            .create_table()
            .table_name(&self.name)
            .billing_mode(BillingMode::PayPerRequest);
        for (name, of, key) in [
            ("pk", ScalarAttributeType::S, KeyType::Hash),
            ("sk", ScalarAttributeType::N, KeyType::Range),
        ] {
            let attribute = AttributeDefinition::builder().attribute_name(name);
            let element = KeySchemaElement::builder().attribute_name(name);
            making = making
                .attribute_definitions(attribute.attribute_type(of).build().unwrap())
                .key_schema(element.key_type(key).build().unwrap());
        }
        making.send().await.unwrap();
    }

    pub async fn describe(&self) -> TableDescription {
        let described = self.client.describe_table().table_name(&self.name).send();
        described.await.unwrap().table.unwrap()
    }

    /// Every row, in no order.
    pub async fn rows(&self) -> Vec<Item> {
        let mut rows = Vec::new();
        let mut from = None;
        loop {
            let scan = self.client.scan().table_name(&self.name);
            let scanned = scan
                .consistent_read(true)
                .set_exclusive_start_key(from)
                .send()
                .await
                .unwrap();
            rows.extend(scanned.items.unwrap_or_default());
            from = scanned.last_evaluated_key;
            if from.is_none() {
                return rows;
            }
        }
    }

    /// Takes a row out and answers it.
    pub async fn take(&self, partition: &str, sort: i64) -> Item {
        let taking = self.client.delete_item().table_name(&self.name);
        let taken = taking
            .key("pk", AttributeValue::S(partition.to_owned()))
            .key("sk", AttributeValue::N(sort.to_string()))
            .return_values(ReturnValue::AllOld)
            .send()
            .await
            .unwrap();
        taken.attributes.unwrap()
    }

    /// Writes a row over whatever has its key.
    pub async fn put(&self, row: Item) {
        let putting = self.client.put_item().table_name(&self.name);
        putting.set_item(Some(row)).send().await.unwrap();
    }
    /// Writes any number of rows, twenty-five to a request, which is the most one takes, and eight
    /// requests at once.
    pub async fn put_all(&self, rows: Vec<Item>) {
        let mut writes = rows.into_iter().map(|row| {
            let put = PutRequest::builder().set_item(Some(row)).build().unwrap();
            WriteRequest::builder().put_request(put).build()
        });
        let mut writing = JoinSet::new();
        loop {
            let batch: Vec<_> = writes.by_ref().take(25).collect();
            if batch.is_empty() {
                break;
            }
            if writing.len() == 8 {
                writing.join_next().await.unwrap().unwrap();
            }
            writing.spawn(write(
                self.client.clone(),
                HashMap::from([(self.name.clone(), batch)]),
            ));
        }
        writing.join_all().await;
    }
}

/// Sends one batch until the service has taken all of it.
async fn write(client: Client, mut left: HashMap<String, Vec<WriteRequest>>) {
    while !left.is_empty() {
        let writing = client.batch_write_item().set_request_items(Some(left));
        let written = writing.send().await.unwrap();
        left = written.unprocessed_items.unwrap_or_default();
    }
}

impl fmt::Debug for Table {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Table")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}
