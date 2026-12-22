//! Executable specifications for read models (ADR 0007).
//!
//! A read-model scenario starts from an empty store, delivers stored events at their positions in
//! the log (`given`, then `when`), and lists what a reader finds afterwards: the checkpoint,
//! every row of every table in the text a reader of each column sees, and the notification the
//! `when` delivery published to live readers. The same file runs against
//! the read model's tables in memory, against PostgreSQL, and against the C# projections, so none
//! of the three can drift from the others unseen.

mod model;

use std::collections::BTreeSet;
use std::future::Future;
use std::path::Path;

use kernel::TenantId;
use projection::{
    Applied, Delivered, Delivery, DeliveryError, ProjectedEvent, Projection, ProjectionStore, Rows,
    StoreError, StoredEvent, deliver,
};
use serde_json::Value;

use crate::checks::{check_rule_coverage, check_scenario_names};
use crate::describe;
use crate::model::UniqueMap;
use crate::report::{Report, numbered};
use model::{Scenario, Specification, StoredDelivery};

/// What a passing read-model specification covered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadModelSummary {
    pub scenarios: usize,
    pub rules: usize,
}

/// Loads the read-model specification at `path` and runs every scenario against `P`, each in
/// the store `fresh` hands it.
///
/// `fresh` returns a store holding no rows and no checkpoint: a new one in memory, or the read
/// model's tables emptied and its checkpoint forgotten in PostgreSQL. The run returns a summary
/// when every scenario passes and the specification is complete, or a report listing every
/// problem found. All scenarios run even after one fails.
pub async fn verify_read_model<P, S, F, Fut>(
    path: impl AsRef<Path>,
    mut fresh: F,
) -> Result<ReadModelSummary, Report>
where
    P: Projection,
    S: ProjectionStore<P>,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<S, StoreError>>,
{
    let path = path.as_ref();
    let text = std::fs::read_to_string(path)
        .map_err(|error| Report::unreadable(path, format!("cannot read the file: {error}")))?;
    let specification: Specification = serde_json::from_str(&text)
        .map_err(|error| Report::unreadable(path, format!("not a valid specification: {error}")))?;

    let mut report = Report::new(path);
    if specification.read_model != P::NAME {
        report.specification_problem(format!(
            "the file specifies '{}' but is being run against '{}'",
            specification.read_model,
            P::NAME
        ));
    }
    check_scenario_names(
        specification
            .scenarios
            .iter()
            .map(|scenario| scenario.name.as_str()),
        &mut report,
    );
    check_rule_coverage(
        specification.rules.iter().map(|rule| rule.id.as_str()),
        specification
            .scenarios
            .iter()
            .map(|scenario| (scenario.name.as_str(), scenario.rule.as_str())),
        &mut report,
    );
    check_event_list::<P>(&mut report);

    let mut written = BTreeSet::new();
    for scenario in &specification.scenarios {
        let store = match fresh().await {
            Ok(store) => store,
            Err(error) => {
                report.scenario_failed(
                    &scenario.name,
                    format!("could not start from an empty store: {}", describe(&error)),
                );
                continue;
            }
        };
        match run_scenario::<P, S>(&specification, scenario, &store).await {
            Ok(Some(event_type)) => {
                written.insert(event_type);
            }
            Ok(None) => {}
            Err(problems) => {
                for problem in problems {
                    report.scenario_failed(&scenario.name, problem);
                }
            }
        }
    }
    for event_type in P::Event::EVENT_TYPES {
        if !written.contains(event_type) {
            report.specification_problem(format!(
                "no passing scenario delivers '{event_type}' and writes its change"
            ));
        }
    }

    report.into_result(ReadModelSummary {
        scenarios: specification.scenarios.len(),
        rules: specification.rules.len(),
    })
}

// The list is written by hand beside the match that uses it, as an aggregate's is.
fn check_event_list<P: Projection>(report: &mut Report) {
    for event_type in P::Event::EVENT_TYPES {
        if P::Event::current_version(event_type).is_none() {
            report.specification_problem(format!(
                "ProjectedEvent::EVENT_TYPES lists '{event_type}' but \
                 ProjectedEvent::current_version does not know it"
            ));
        }
    }
}

/// Runs one scenario in an empty store. On success, returns the `when` event's name if the
/// store wrote its change.
async fn run_scenario<P: Projection, S: ProjectionStore<P>>(
    specification: &Specification,
    scenario: &Scenario,
    store: &S,
) -> Result<Option<&'static str>, Vec<String>> {
    for (index, given) in scenario.given.iter().enumerate() {
        let event = stored_event::<P>(specification, given)
            .map_err(|problem| vec![format!("given[{index}]: {problem}")])?;
        deliver::<P, S>(store, event)
            .await
            .map_err(|error| vec![format!("given[{index}] failed: {}", describe(&error))])?;
    }
    let event = stored_event::<P>(specification, &scenario.when)
        .map_err(|problem| vec![format!("when: {problem}")])?;
    let tenant = event.delivery.tenant;
    let outcome = deliver::<P, S>(store, event).await;

    let mut problems = Vec::new();
    if let Err(problem) = compare_notification::<P>(&outcome, tenant, &scenario.then.notification) {
        problems.push(problem);
    }
    match (&outcome, scenario.then.fails) {
        (Ok(_), false) | (Err(_), true) => {}
        (Ok(_), true) => {
            problems.push("expected the delivery to fail, but it succeeded".to_owned());
        }
        (Err(error), false) => problems.push(format!("the delivery failed: {}", describe(error))),
    }
    match store.checkpoint().await {
        Ok(checkpoint) if checkpoint == scenario.then.checkpoint => {}
        Ok(checkpoint) => problems.push(format!(
            "the checkpoint is {} but the specification says {}",
            position_text(checkpoint),
            position_text(scenario.then.checkpoint)
        )),
        Err(error) => problems.push(format!(
            "could not read the checkpoint: {}",
            describe(&error)
        )),
    }
    match store.rows().await {
        Ok(rows) => {
            if let Err(problem) = compare_rows(&scenario.then.rows, &rows) {
                problems.push(problem);
            }
        }
        Err(error) => problems.push(format!("could not read the rows: {}", describe(&error))),
    }

    if !problems.is_empty() {
        return Err(problems);
    }
    Ok(match outcome {
        Ok(Delivered::Handled(Applied::Written { .. })) => P::Event::EVENT_TYPES
            .iter()
            .copied()
            .find(|handled| *handled == scenario.when.event),
        _ => None,
    })
}

fn stored_event<'a, P: Projection>(
    specification: &Specification,
    delivery: &'a StoredDelivery,
) -> Result<StoredEvent<'a>, String> {
    if delivery.position < 1 {
        return Err(format!(
            "position {} is before the log's first, 1",
            delivery.position
        ));
    }
    // An event the projection does not handle is never read, so its version never matters.
    let event_version = match delivery.version {
        Some(version) => version,
        None => P::Event::current_version(&delivery.event).unwrap_or(1),
    };
    Ok(StoredEvent {
        delivery: Delivery {
            global_position: delivery.position,
            tenant: delivery.tenant.unwrap_or(TenantId::DEFAULT),
            occurred_utc: delivery
                .occurred_utc
                .unwrap_or(specification.defaults.occurred_utc),
        },
        event_type: &delivery.event,
        event_version,
        payload: delivery.data.get(),
    })
}

// The notification compares as the envelope a C# host receives, built from what the write
// published, the projection's name and the delivery's tenant.
fn compare_notification<P: Projection>(
    outcome: &Result<Delivered, DeliveryError>,
    tenant: TenantId,
    expected: &Option<Value>,
) -> Result<(), String> {
    let published = match outcome {
        Ok(Delivered::Handled(Applied::Written {
            notification: Some(notification),
        })) => {
            let envelope = notification
                .envelope(P::NAME, tenant)
                .map_err(|error| format!("could not write the notification: {error}"))?;
            Some(
                serde_json::from_str::<Value>(&envelope)
                    .map_err(|error| format!("could not read the notification back: {error}"))?,
            )
        }
        _ => None,
    };
    if published == *expected {
        return Ok(());
    }
    let show = |value: &Option<Value>| {
        value
            .as_ref()
            .map_or_else(|| "nothing".to_owned(), canonical)
    };
    Err(format!(
        "the delivery published\n      {}\n    but the specification says\n      {}",
        show(&published),
        show(expected)
    ))
}

fn position_text(position: Option<i64>) -> String {
    position.map_or_else(|| "null".to_owned(), |position| position.to_string())
}

// Rows compare as one line each: the table, then the row with its columns in name order. Tables
// come in name order and each table's rows in the store's key order, so equal lines mean equal
// tables. A table the scenario does not list must be empty.
fn compare_rows(expected: &UniqueMap<Vec<UniqueMap<Value>>>, found: &Rows) -> Result<(), String> {
    let unknown: Vec<&str> = expected
        .0
        .keys()
        .filter(|table| !found.contains_key(*table))
        .map(String::as_str)
        .collect();
    if !unknown.is_empty() {
        let tables: Vec<&str> = found.keys().map(String::as_str).collect();
        return Err(format!(
            "then.rows names {}, which the read model does not have; its tables are {}",
            unknown.join(", "),
            tables.join(", ")
        ));
    }
    let wanted: Vec<String> = expected
        .0
        .iter()
        .flat_map(|(table, rows)| {
            rows.iter().map(move |row| {
                let columns = row.0.iter().map(|(name, value)| (name.as_str(), value));
                row_line(table, columns)
            })
        })
        .collect();
    let held: Vec<String> = found
        .iter()
        .flat_map(|(table, rows)| {
            rows.iter().map(move |row| {
                let columns = row.iter().map(|(name, value)| (name.as_str(), value));
                row_line(table, columns)
            })
        })
        .collect();
    let Some(first) =
        (0..wanted.len().max(held.len())).find(|&index| wanted.get(index) != held.get(index))
    else {
        return Ok(());
    };
    Err(format!(
        "rows differ from [{first}]\n    expected\n{}\n    but the store holds\n{}",
        numbered(&wanted),
        numbered(&held)
    ))
}

fn row_line<'a>(table: &str, columns: impl Iterator<Item = (&'a str, &'a Value)>) -> String {
    format!("{table} {}", object_text(columns))
}

// JSON text with every object's keys in name order, whatever order the map kept them in.
fn object_text<'a>(columns: impl Iterator<Item = (&'a str, &'a Value)>) -> String {
    let mut columns: Vec<(&str, &Value)> = columns.collect();
    columns.sort_by(|left, right| left.0.cmp(right.0));
    let columns: Vec<String> = columns
        .into_iter()
        .map(|(name, value)| format!("{}:{}", Value::from(name), canonical(value)))
        .collect();
    format!("{{{}}}", columns.join(","))
}

fn canonical(value: &Value) -> String {
    match value {
        Value::Object(map) => object_text(map.iter().map(|(name, value)| (name.as_str(), value))),
        Value::Array(items) => {
            let items: Vec<String> = items.iter().map(canonical).collect();
            format!("[{}]", items.join(","))
        }
        scalar => scalar.to_string(),
    }
}
