//! The Workers host on each provider it composes, beside an API that stores commands the way the
//! API host does: PostgreSQL 16 with the shared migrations, SQL Server 2019 with the read models in
//! PostgreSQL, and KurrentDB and DynamoDB with everything but the events in PostgreSQL. The worker
//! drives an order to the end of its life, builds read models from the log before it relays, runs a
//! timeout once the clock passes it with nothing to wake it, grants its bootstrap administrator the
//! Admin role once, and stops when asked. Needs Docker.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use access::{AssignRole, Role, UserRolesCommand};
use application::{AuthorizationMode, CommandContext};
use commerce::{
    Adapters, Commerce, CommerceCommand, PostgresAdapters, ReadModels, SeparateLogAdapters,
    SqlServerAdapters,
};
use dynamodb_testing::CREDENTIAL;
use event_store_dynamodb::{DynamoDbConnection, DynamoDbEventStore, DynamoDbSettings, provision};
use event_store_kurrent::{KurrentConnection, KurrentEventStore, KurrentSettings};
use event_store_sqlserver::SqlServerPool;
use fulfillment::{
    AdjustInventory, CreateInventory, DeliverShipment, DispatchShipment, InventoryCommand,
    Shipment, ShipmentCommand,
};
use kernel::{
    Aggregate, Clock, CommandKey, DispatchCheckpoint, EventStore, IdempotencyStore, RecordedEvent,
    StreamId, TenantId, Timestamp,
};
use order_fulfillment::OrderFulfillment;
use postgres_testing::TestDatabase;
use process_manager::{ProcessManager, ProcessManagerRepository};
use projection::ProjectionStore;
use projection_postgres::PostgresDispatchCheckpoint;
use sales::{AddOrderLine, DraftOrder, Order, OrderCommand, PlaceOrder, SetOrderShippingAddress};
use shared_kernel::{Address, Currency, Decimal, Money};
use sqlserver_testing::TestDatabases;
use sqlx::postgres::PgPool;
use tiberius::Row;
use tokio::sync::oneshot;
use tokio::task::{JoinError, JoinHandle};
use uuid::Uuid;
use workers::{
    BOOTSTRAP_ADMINISTRATOR, Config, EVENT_STORE_CONNECTION_STRING,
    EVENT_STORE_DYNAMODB_SERVICE_URL, EVENT_STORE_PROVIDER, READ_MODEL_CONNECTION_STRING,
    WorkerError,
};

const AN_HOUR: Duration = Duration::from_secs(60 * 60);
const A_MINUTE: Duration = Duration::from_secs(60);

/// Three of the worker's idle polls: long enough for each lane to look at least once.
const THREE_IDLE_POLLS: Duration = Duration::from_millis(1_500);

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_drives_what_an_api_stores_to_the_end_of_an_order() {
    on_postgres(|pool, url| drives_an_order_to_its_end(Provider::postgres(pool, &url))).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_on_sql_server_drives_what_an_api_stores_to_the_end_of_an_order() {
    on_sqlserver(drives_an_order_to_its_end).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_on_kurrentdb_drives_what_an_api_stores_to_the_end_of_an_order() {
    on_kurrent(drives_an_order_to_its_end).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_on_dynamodb_drives_what_an_api_stores_to_the_end_of_an_order() {
    on_dynamodb(
        "a_worker_on_dynamodb_drives_what_an_api_stores_to_the_end_of_an_order",
        drives_an_order_to_its_end,
    )
    .await;
}

async fn drives_an_order_to_its_end<A: Adapters>(on: Provider<A>) {
    let wall = Wall::at("2026-03-14T10:00:00Z");
    let api = Api::open(&on, &wall).await;
    let worker = Worker::start(&on.settings, &wall);
    let order_id = Uuid::new_v4();

    api.place_order(order_id).await;
    let shipment_id = eventually("the workflow schedules a shipment", || {
        api.scheduled_shipment(order_id)
    })
    .await;
    api.ship(shipment_id).await;

    eventually("the order is listed as completed", || {
        api.listed(order_id, "Completed")
    })
    .await;
    let workflow = eventually("the workflow completes", || {
        api.completed_workflow(order_id)
    })
    .await;
    let timeouts = eventually("the delay queue settles", || api.settled_timeouts()).await;
    eventually("the relay sends everything", || api.all_sent()).await;
    worker.stop().await;
    // The wall never moves in this test, so every send happened at its one instant.
    assert_eq!(
        api.rows.sent_other_than(wall.now()).await,
        0,
        "the relay stamps what it sends with the worker's clock"
    );
    assert_eq!(
        workflow,
        [
            "OrderFulfillmentStarted",
            "PaymentAuthorizationRecorded",
            "ReservationSucceeded",
            "InventoryReservationsCompleted",
            "ShipmentSchedulingRequested",
            "ShipmentDispatchRecorded",
            "ShipmentDeliveryRecorded",
            "OrderFulfillmentCompleted"
        ]
    );
    assert_eq!(
        timeouts,
        [
            (
                "await-payment-timeout".to_owned(),
                Some("Payment authorized.".to_owned()),
                false
            ),
            (
                "await-dispatch-timeout".to_owned(),
                Some("Shipment dispatched.".to_owned()),
                false
            ),
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_builds_its_read_models_from_the_log_and_never_its_workflows() {
    on_postgres(|pool, url| builds_read_models_from_the_log(Provider::postgres(pool, &url))).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_on_sql_server_builds_its_read_models_from_the_log_and_never_its_workflows() {
    on_sqlserver(builds_read_models_from_the_log).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_on_kurrentdb_builds_its_read_models_from_the_log_and_never_its_workflows() {
    on_kurrent(builds_read_models_from_the_log).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_on_dynamodb_builds_its_read_models_from_the_log_and_never_its_workflows() {
    on_dynamodb(
        "a_worker_on_dynamodb_builds_its_read_models_from_the_log_and_never_its_workflows",
        builds_read_models_from_the_log,
    )
    .await;
}

async fn builds_read_models_from_the_log<A: Adapters>(on: Provider<A>) {
    let wall = Wall::at("2026-03-14T10:00:00Z");
    let api = Api::open(&on, &wall).await;
    let order_id = Uuid::new_v4();
    let inventory_id = api.place_order(order_id).await;
    // Another relay delivered all of it, to read models of its own.
    api.rows.mark_all_sent().await;

    let worker = Worker::start(&on.settings, &wall);

    eventually("the order is listed as placed", || {
        api.listed(order_id, "Placed")
    })
    .await;
    // One more event, relayed only once the relay has passed everything before it.
    api.restock(inventory_id).await;
    eventually("the relay sends the new event", || api.all_sent()).await;
    worker.stop().await;
    assert!(
        api.workflow_events(order_id).await.is_empty(),
        "a workflow ran on an event another relay had delivered"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_grants_its_bootstrap_administrator_admin_once() {
    on_postgres(|pool, url| async move {
        let wall = Wall::at("2026-03-14T10:00:00Z");
        let administrator = Uuid::new_v4();
        let settings = on_one_database(&url);

        let worker = Worker::start_granting(&settings, &wall, administrator);
        eventually("the current-roles read model holds the grant", || async {
            let roles: Vec<String> = sqlx::query_scalar(
                "SELECT role FROM read_models.current_user_roles WHERE user_id = $1",
            )
            .bind(administrator)
            .fetch_all(&pool)
            .await
            .unwrap();
            (roles == ["Admin"]).then_some(())
        })
        .await;
        worker.stop().await;

        // A second start finds the role held. An event the relay sends after it shows the
        // second worker went past its grant.
        let worker = Worker::start_granting(&settings, &wall, administrator);
        let commerce = Commerce::new(PostgresAdapters::new(pool.clone(), wall.clone()));
        let operator = CommandContext {
            command_id: Uuid::new_v4(),
            correlation_id: Uuid::new_v4(),
            actor_id: administrator,
            source: "AdminConsole".to_owned(),
            tenant: TenantId::DEFAULT,
            authorization: AuthorizationMode::Unenforced,
            key: None,
        };
        commerce
            .dispatch(
                CommerceCommand::UserRoles(UserRolesCommand::AssignRole(AssignRole {
                    user_id: Uuid::new_v4(),
                    role: Role::Support,
                })),
                &operator,
            )
            .await
            .unwrap();
        eventually("the relay sends the new event", || async {
            let unsent: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM event_store.outbox WHERE sent_utc IS NULL",
            )
            .fetch_one(&pool)
            .await
            .unwrap();
            (unsent == 0).then_some(())
        })
        .await;
        worker.stop().await;

        let grants: Vec<(i32, Uuid, String)> = sqlx::query_as(
            "SELECT (payload->>'role')::int, (metadata->>'actor_id')::uuid, metadata->>'source' \
             FROM event_store.events \
             WHERE event_type = 'RoleAssigned' AND payload->>'user_id' = $1::text",
        )
        .bind(administrator)
        .fetch_all(&pool)
        .await
        .unwrap();
        // Admin is stored as its number, 2.
        assert_eq!(grants, [(2, Uuid::nil(), "Workers".to_owned())]);
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_runs_a_timeout_once_the_clock_passes_it() {
    on_postgres(|pool, url| runs_a_timeout_once_due(Provider::postgres(pool, &url))).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_on_sql_server_runs_a_timeout_once_the_clock_passes_it() {
    on_sqlserver(runs_a_timeout_once_due).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_on_kurrentdb_runs_a_timeout_once_the_clock_passes_it() {
    on_kurrent(runs_a_timeout_once_due).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_worker_on_dynamodb_runs_a_timeout_once_the_clock_passes_it() {
    on_dynamodb(
        "a_worker_on_dynamodb_runs_a_timeout_once_the_clock_passes_it",
        runs_a_timeout_once_due,
    )
    .await;
}

async fn runs_a_timeout_once_due<A: Adapters>(on: Provider<A>) {
    let wall = Wall::at("2026-03-14T10:00:00Z");
    let api = Api::open(&on, &wall).await;
    let worker = Worker::start(&on.settings, &wall);
    let order_id = Uuid::new_v4();
    // Another request holds the workflow's authorization key, so the payment never comes.
    api.bind_elsewhere(order_id, "authorize-payment").await;

    api.place_order(order_id).await;
    eventually("the workflow is refused its payment", || {
        api.refused("OrderPlaced")
    })
    .await;
    eventually("the workflow schedules its payment timeout", || {
        api.any_timeout()
    })
    .await;
    tokio::time::sleep(THREE_IDLE_POLLS).await;
    assert_eq!(
        api.rows.timeouts().await,
        [("await-payment-timeout".to_owned(), None, false)],
        "the timeout ran before its hour"
    );

    // Nothing notifies the worker that the clock moved: its idle poll finds the timeout due.
    // The clock keeps moving after that, as a real one does, so the relay's backoff passes too.
    wall.advance(AN_HOUR);
    eventually("the order is listed as cancelled", || {
        wall.advance(A_MINUTE);
        api.listed(order_id, "Cancelled")
    })
    .await;
    let workflow = eventually("the workflow completes", || {
        api.completed_workflow(order_id)
    })
    .await;
    // A batch marks its work done when it commits, after that work's effects show, so the
    // test waits for the marks too. A worker stopped sooner leaves them to its next start.
    let timeouts = eventually("the delay queue settles", || api.settled_timeouts()).await;
    eventually("the relay sends everything", || api.all_sent()).await;
    worker.stop().await;
    assert_eq!(
        api.events::<Order>(order_id)
            .await
            .last()
            .map(String::as_str),
        Some("OrderCancelled")
    );
    assert_eq!(
        workflow.first().map(String::as_str),
        Some("OrderFulfillmentStarted")
    );
    assert_eq!(
        timeouts,
        [("await-payment-timeout".to_owned(), None, true)],
        "{}",
        api.rows.delay_queue().await
    );
    assert_eq!(api.rows.quarantined().await, 0);
}

// ---------------------------------------------------------------------------------------------
// Support
// ---------------------------------------------------------------------------------------------

/// Runs a check against a migrated PostgreSQL of its own, given its pool and its URL, and
/// removes the container whether or not the check passed.
async fn on_postgres<Fut>(check: impl FnOnce(PgPool, String) -> Fut)
where
    Fut: Future<Output = ()> + Send + 'static,
{
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let outcome = tokio::spawn(check(database.pool().clone(), database.url().to_owned())).await;
    database.stop().await.expect("PostgreSQL should stop");
    pass_on(outcome);
}

/// Runs a check against a pair of databases of its own, and removes both containers whether or
/// not the check passed.
async fn on_sqlserver<Fut>(check: impl FnOnce(Provider<SqlServerAdapters<Wall>>) -> Fut)
where
    Fut: Future<Output = ()> + Send + 'static,
{
    let databases = TestDatabases::start()
        .await
        .expect("the databases should start");
    let outcome = tokio::spawn(check(Provider::sqlserver(&databases))).await;
    databases.stop().await.expect("the databases should stop");
    pass_on(outcome);
}

/// [`on_sqlserver`], on a KurrentDB node and a PostgreSQL.
async fn on_kurrent<Fut>(check: impl FnOnce(Provider<Separate<KurrentEventStore>>) -> Fut)
where
    Fut: Future<Output = ()> + Send + 'static,
{
    let databases = kurrent_testing::TestDatabases::start()
        .await
        .expect("the databases should start");
    let outcome = tokio::spawn(check(Provider::kurrent(&databases))).await;
    databases.stop().await.expect("the databases should stop");
    pass_on(outcome);
}

/// [`on_sqlserver`], on a DynamoDB table and a PostgreSQL. The worker under test finds the store's
/// credentials in its environment, so `test` runs in a process that has them.
async fn on_dynamodb<Fut>(
    test: &str,
    check: impl FnOnce(Provider<Separate<DynamoDbEventStore>>) -> Fut,
) where
    Fut: Future<Output = ()> + Send + 'static,
{
    if !dynamodb_testing::signed_in(test) {
        return;
    }
    let databases = dynamodb_testing::TestDatabases::start()
        .await
        .expect("the databases should start");
    let outcome = tokio::spawn(check(Provider::dynamodb(&databases).await)).await;
    databases.stop().await.expect("the databases should stop");
    pass_on(outcome);
}

/// Fails the test when its check failed.
fn pass_on(outcome: Result<(), JoinError>) {
    if let Err(failure) = outcome {
        if failure.is_panic() {
            std::panic::resume_unwind(failure.into_panic());
        }
        panic!("{failure}");
    }
}

/// Polls `probe` every 50 ms until it answers, for up to twenty seconds.
async fn eventually<T, Fut>(what: &str, mut probe: impl FnMut() -> Fut) -> T
where
    Fut: Future<Output = Option<T>>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(found) = probe().await {
            return found;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{what} did not happen within twenty seconds"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A clock the test moves forward, read by the API and the worker alike.
#[derive(Clone, Debug)]
struct Wall(Arc<Mutex<Timestamp>>);

impl Wall {
    fn at(text: &str) -> Self {
        Self(Arc::new(Mutex::new(Timestamp::parse(text).unwrap())))
    }

    fn advance(&self, span: Duration) {
        let mut now = self.0.lock().unwrap();
        *now = now.plus(span).unwrap();
    }
}

impl Clock for Wall {
    fn now(&self) -> Timestamp {
        *self.0.lock().unwrap()
    }
}

/// A worker running in a task of its own, configured as an operator configures one.
struct Worker {
    stop: oneshot::Sender<()>,
    running: JoinHandle<Result<(), WorkerError>>,
}

impl Worker {
    fn start(settings: &Settings, wall: &Wall) -> Self {
        Self::configured(settings, wall, None)
    }

    fn start_granting(settings: &Settings, wall: &Wall, administrator: Uuid) -> Self {
        Self::configured(settings, wall, Some(administrator))
    }

    fn configured(settings: &Settings, wall: &Wall, administrator: Option<Uuid>) -> Self {
        let config = Config::read(|key| match key {
            BOOTSTRAP_ADMINISTRATOR => administrator.map(|id| id.to_string()),
            _ => settings
                .iter()
                .find(|(name, _)| *name == key)
                .map(|(_, value)| value.clone()),
        })
        .unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let wall = wall.clone();
        let running = tokio::spawn(async move {
            workers::run(&config, wall, async move {
                // A dropped sender stops the worker too, so a failed test leaves nothing running.
                stopped.await.unwrap_or_default();
            })
            .await
        });
        Self { stop, running }
    }

    /// Asks the worker to stop, and fails unless it stops cleanly within five seconds.
    async fn stop(self) {
        // A worker that already stopped on a failure has dropped the receiver; its outcome below
        // says why.
        self.stop.send(()).unwrap_or_default();
        let stopped = tokio::time::timeout(Duration::from_secs(5), self.running)
            .await
            .expect("the worker did not stop within five seconds");
        match stopped {
            Ok(Ok(())) => {}
            Ok(Err(error)) => panic!("the worker failed: {}", kernel::error_chain(&error)),
            Err(failure) => std::panic::resume_unwind(failure.into_panic()),
        }
    }
}

/// What the API host does for one tenant's customer: send commands and read what they produced.
/// The customer is an administrator, seeded into the current-roles table as the C# API fixture
/// seeds its default actor, so every command the test sends is authorized.
struct Api<A: Adapters> {
    commerce: Commerce<A>,
    rows: Arc<dyn Rows>,
    tenant: TenantId,
    customer: Uuid,
}

impl<A: Adapters> Api<A> {
    async fn open(on: &Provider<A>, wall: &Wall) -> Self {
        let customer = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO read_models.current_user_roles (user_id, role) VALUES ($1, 'Admin') \
             ON CONFLICT (user_id, role) DO NOTHING",
        )
        .bind(customer)
        .execute(&on.read_models)
        .await
        .unwrap();
        Self {
            commerce: Commerce::new((on.adapters)(wall.clone())),
            rows: Arc::clone(&on.rows),
            // Never the default tenant, so nothing that drops the tenant along the way passes.
            tenant: TenantId::new(Uuid::new_v4()).unwrap(),
            customer,
        }
    }

    async fn send(&self, command: CommerceCommand) {
        let context = CommandContext {
            command_id: Uuid::new_v4(),
            correlation_id: Uuid::new_v4(),
            actor_id: self.customer,
            source: "Api".to_owned(),
            tenant: self.tenant,
            authorization: AuthorizationMode::AuthenticatedUser,
            key: None,
        };
        self.commerce.dispatch(command, &context).await.unwrap();
    }

    /// Stocks ten of a SKU and places an order for two of it. Answers the inventory's id.
    async fn place_order(&self, order_id: Uuid) -> Uuid {
        let inventory_id = Uuid::new_v4();
        self.send(CommerceCommand::Inventory(
            InventoryCommand::CreateInventory(CreateInventory {
                inventory_id,
                sku: "SKU-1".to_owned(),
            }),
        ))
        .await;
        self.restock(inventory_id).await;
        for command in [
            OrderCommand::DraftOrder(DraftOrder {
                order_id,
                customer_id: self.customer,
            }),
            OrderCommand::AddOrderLine(AddOrderLine {
                order_id,
                line_id: Uuid::new_v4(),
                sku: "SKU-1".to_owned(),
                quantity: 2,
                unit_price: Money::new(Decimal::new(1250, 2), Currency::USD),
            }),
            OrderCommand::SetOrderShippingAddress(SetOrderShippingAddress {
                order_id,
                shipping_address: Address {
                    street: "1 Main St".to_owned(),
                    city: "Springfield".to_owned(),
                    postal_code: "12345".to_owned(),
                    country: "US".to_owned(),
                },
            }),
            OrderCommand::PlaceOrder(PlaceOrder { order_id }),
        ] {
            self.send(CommerceCommand::Order(command)).await;
        }
        inventory_id
    }

    async fn restock(&self, inventory_id: Uuid) {
        self.send(CommerceCommand::Inventory(
            InventoryCommand::AdjustInventory(AdjustInventory {
                inventory_id,
                quantity_delta: 10,
                reason: "Received stock.".to_owned(),
            }),
        ))
        .await;
    }

    async fn ship(&self, shipment_id: Uuid) {
        self.send(CommerceCommand::Shipment(
            ShipmentCommand::DispatchShipment(DispatchShipment {
                shipment_id,
                carrier_reference: "1Z999".to_owned(),
            }),
        ))
        .await;
        self.send(CommerceCommand::Shipment(ShipmentCommand::DeliverShipment(
            DeliverShipment { shipment_id },
        )))
        .await;
    }

    /// Binds a workflow step's key to another request, so every send under it fails as a fault.
    async fn bind_elsewhere(&self, order_id: Uuid, step: &str) {
        let workflow = StreamId::new(OrderFulfillment::STREAM_PREFIX, self.tenant, order_id);
        let key = CommandKey::new(format!("{workflow}:{step}")).unwrap();
        self.commerce
            .adapters()
            .keys()
            .claim(self.tenant, &key, "v1:ANOTHER-REQUEST")
            .await
            .unwrap();
    }

    /// The shipment the order's workflow scheduled, once the shipment exists. The workflow
    /// records its request before it sends it, so the request alone is not yet a shipment.
    async fn scheduled_shipment(&self, order_id: Uuid) -> Option<Uuid> {
        let adapters = self.commerce.adapters();
        let processes = ProcessManagerRepository::new(adapters.store(), adapters.clock());
        let process = processes
            .load::<OrderFulfillment>(self.tenant, order_id)
            .await
            .unwrap();
        let shipment_id = process.state().shipment_id()?;
        let created = !self.events::<Shipment>(shipment_id).await.is_empty();
        created.then_some(shipment_id)
    }

    /// The event types an aggregate's stream holds, oldest first.
    async fn events<G: Aggregate>(&self, id: Uuid) -> Vec<String> {
        let stream = StreamId::new(G::STREAM_PREFIX, self.tenant, id);
        let recorded = self
            .commerce
            .adapters()
            .store()
            .read_stream(&stream, 0)
            .await
            .unwrap();
        recorded.into_iter().map(|event| event.event_type).collect()
    }

    /// The event types the order's fulfillment workflow holds, oldest first.
    async fn workflow_events(&self, order_id: Uuid) -> Vec<String> {
        let stream = StreamId::new(OrderFulfillment::STREAM_PREFIX, self.tenant, order_id);
        let recorded = self
            .commerce
            .adapters()
            .store()
            .read_process_manager_stream(&stream, 0)
            .await
            .unwrap();
        recorded.into_iter().map(|event| event.event_type).collect()
    }

    /// The workflow's events, once the last of them completes it.
    async fn completed_workflow(&self, order_id: Uuid) -> Option<Vec<String>> {
        let events = self.workflow_events(order_id).await;
        let completed = events.last().map(String::as_str) == Some("OrderFulfillmentCompleted");
        completed.then_some(events)
    }

    /// `Some` once the order list shows the order with this status.
    async fn listed(&self, order_id: Uuid, status: &str) -> Option<()> {
        let rows = self
            .commerce
            .adapters()
            .read_models()
            .order_list()
            .rows()
            .await
            .unwrap();
        rows.get(order_list::ORDER_LIST)?
            .iter()
            .any(|row| row["order_id"] == order_id.to_string() && row["status"] == status)
            .then_some(())
    }

    /// `Some` once an offer of an event of this type has failed and waits for its next attempt.
    async fn refused(&self, event_type: &str) -> Option<()> {
        self.rows.refused(event_type).await.then_some(())
    }

    /// `Some` once the relay has sent every event.
    async fn all_sent(&self) -> Option<()> {
        (self.rows.unsent().await == 0).then_some(())
    }

    /// What the delay queue holds, once every row has run or been cancelled.
    async fn settled_timeouts(&self) -> Option<Vec<Timeout>> {
        let timeouts = self.rows.timeouts().await;
        timeouts
            .iter()
            .all(|(_, cancelled, ran)| cancelled.is_some() || *ran)
            .then_some(timeouts)
    }

    /// `Some` once the delay queue holds anything.
    async fn any_timeout(&self) -> Option<()> {
        (!self.rows.timeouts().await.is_empty()).then_some(())
    }
}

/// One provider's databases, as a host is given them and as a test reads them.
struct Provider<A> {
    settings: Settings,
    read_models: PgPool,
    rows: Arc<dyn Rows>,
    adapters: Box<dyn Fn(Wall) -> A + Send + Sync>,
}

/// The settings that name a provider's databases to a host.
type Settings = Vec<(&'static str, String)>;

impl Provider<PostgresAdapters<Wall>> {
    fn postgres(pool: PgPool, url: &str) -> Self {
        Self {
            settings: on_one_database(url),
            read_models: pool.clone(),
            rows: Arc::new(pool.clone()),
            adapters: Box::new(move |wall| PostgresAdapters::new(pool.clone(), wall)),
        }
    }
}

impl Provider<SqlServerAdapters<Wall>> {
    fn sqlserver(databases: &TestDatabases) -> Self {
        let sqlserver = databases.sqlserver().clone();
        let postgres = databases.postgres().pool().clone();
        Self {
            settings: vec![
                (EVENT_STORE_PROVIDER, "SqlServer".to_owned()),
                (
                    EVENT_STORE_CONNECTION_STRING,
                    databases.connection_string().to_owned(),
                ),
                (
                    READ_MODEL_CONNECTION_STRING,
                    databases.postgres().url().to_owned(),
                ),
            ],
            read_models: postgres.clone(),
            rows: Arc::new(sqlserver.clone()),
            adapters: Box::new(move |wall| {
                SqlServerAdapters::new(sqlserver.clone(), postgres.clone(), wall)
            }),
        }
    }
}

/// The adapters of a host whose events alone are elsewhere.
type Separate<S> = SeparateLogAdapters<S, Wall>;

impl Provider<Separate<KurrentEventStore>> {
    fn kurrent(databases: &kurrent_testing::TestDatabases) -> Self {
        let connection_string = databases.kurrent().connection_string();
        let settings = KurrentSettings::parse(connection_string).unwrap();
        let store = KurrentEventStore::new(KurrentConnection::new(settings).unwrap());
        let postgres = databases.postgres().pool().clone();
        Self {
            settings: vec![
                (EVENT_STORE_PROVIDER, "Kurrent".to_owned()),
                (EVENT_STORE_CONNECTION_STRING, connection_string.to_owned()),
                (
                    READ_MODEL_CONNECTION_STRING,
                    databases.postgres().url().to_owned(),
                ),
            ],
            read_models: postgres.clone(),
            rows: Arc::new(LogRows {
                store: store.clone(),
                checkpoint: event_store_kurrent::DISPATCH_CHECKPOINT,
                postgres: postgres.clone(),
            }),
            adapters: Box::new(move |wall| {
                SeparateLogAdapters::new(store.clone(), postgres.clone(), wall)
            }),
        }
    }
}

impl Provider<Separate<DynamoDbEventStore>> {
    async fn dynamodb(databases: &dynamodb_testing::TestDatabases) -> Self {
        let service_url = databases.dynamodb().service_url();
        let settings = DynamoDbSettings::new(service_url, None).unwrap();
        let connection = DynamoDbConnection::with_key(settings, CREDENTIAL, CREDENTIAL).await;
        // The API may store a command before the worker makes the table.
        provision(&connection).await.unwrap();
        let store = DynamoDbEventStore::new(connection);
        let postgres = databases.postgres().pool().clone();
        Self {
            settings: vec![
                (EVENT_STORE_PROVIDER, "DynamoDb".to_owned()),
                (EVENT_STORE_DYNAMODB_SERVICE_URL, service_url.to_owned()),
                (
                    READ_MODEL_CONNECTION_STRING,
                    databases.postgres().url().to_owned(),
                ),
            ],
            read_models: postgres.clone(),
            rows: Arc::new(LogRows {
                store: store.clone(),
                checkpoint: event_store_dynamodb::DISPATCH_CHECKPOINT,
                postgres: postgres.clone(),
            }),
            adapters: Box::new(move |wall| {
                SeparateLogAdapters::new(store.clone(), postgres.clone(), wall)
            }),
        }
    }
}

fn on_one_database(url: &str) -> Settings {
    vec![
        (EVENT_STORE_CONNECTION_STRING, url.to_owned()),
        (READ_MODEL_CONNECTION_STRING, url.to_owned()),
    ]
}

/// A step's timeout: its name, why it was cancelled, and whether it ran.
type Timeout = (String, Option<String>, bool);

type Reading<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The rows a worker leaves beside the events, read with each engine's own SQL.
trait Rows: Send + Sync {
    /// Whether an offer of an event of this type has failed and waits for its next attempt.
    fn refused<'a>(&'a self, event_type: &'a str) -> Reading<'a, bool>;
    /// How many events the relay has yet to send.
    fn unsent(&self) -> Reading<'_, i64>;
    /// How many outbox rows carry a sent time other than `at`, unsent rows included.
    fn sent_other_than(&self, at: Timestamp) -> Reading<'_, i64>;
    /// How many events the relay gave up on.
    fn quarantined(&self) -> Reading<'_, i64>;
    /// Marks every event sent, as another relay would have.
    fn mark_all_sent(&self) -> Reading<'_, ()>;
    /// What the delay queue holds, in the order it was scheduled.
    fn timeouts(&self) -> Reading<'_, Vec<Timeout>>;
    /// Every row the delay queue holds, as text, to say why an assertion on it failed.
    fn delay_queue(&self) -> Reading<'_, String>;
}

impl Rows for PgPool {
    fn refused<'a>(&'a self, event_type: &'a str) -> Reading<'a, bool> {
        Box::pin(async move {
            sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM event_store.outbox \
                 WHERE event_type = $1 AND sent_utc IS NULL AND attempt_count > 0)",
            )
            .bind(event_type)
            .fetch_one(self)
            .await
            .unwrap()
        })
    }

    fn unsent(&self) -> Reading<'_, i64> {
        Box::pin(async move {
            sqlx::query_scalar("SELECT count(*) FROM event_store.outbox WHERE sent_utc IS NULL")
                .fetch_one(self)
                .await
                .unwrap()
        })
    }

    fn sent_other_than(&self, at: Timestamp) -> Reading<'_, i64> {
        Box::pin(async move {
            sqlx::query_scalar(
                "SELECT count(*) FROM event_store.outbox \
                 WHERE sent_utc IS DISTINCT FROM $1::timestamptz",
            )
            .bind(at.to_string())
            .fetch_one(self)
            .await
            .unwrap()
        })
    }

    fn quarantined(&self) -> Reading<'_, i64> {
        Box::pin(async move {
            sqlx::query_scalar("SELECT count(*) FROM event_store.outbox_quarantine")
                .fetch_one(self)
                .await
                .unwrap()
        })
    }

    fn mark_all_sent(&self) -> Reading<'_, ()> {
        Box::pin(async move {
            sqlx::query("UPDATE event_store.outbox SET sent_utc = now()")
                .execute(self)
                .await
                .unwrap();
        })
    }

    fn timeouts(&self) -> Reading<'_, Vec<Timeout>> {
        Box::pin(async move {
            sqlx::query_as(
                "SELECT scheduled_by_step, cancellation_reason, dispatched_at_utc IS NOT NULL \
                 FROM event_store.delayed_commands ORDER BY delayed_command_id",
            )
            .fetch_all(self)
            .await
            .unwrap()
        })
    }

    fn delay_queue(&self) -> Reading<'_, String> {
        Box::pin(async move {
            sqlx::query_scalar(
                "SELECT coalesce(jsonb_pretty(jsonb_agg(to_jsonb(d) - 'command_payload' \
                 ORDER BY delayed_command_id)), '[]') FROM event_store.delayed_commands d",
            )
            .fetch_one(self)
            .await
            .unwrap()
        })
    }
}

impl Rows for SqlServerPool {
    fn refused<'a>(&'a self, event_type: &'a str) -> Reading<'a, bool> {
        Box::pin(async move {
            let rows = sqlserver_rows(
                self,
                "SELECT COUNT_BIG(*) FROM event_store.outbox \
                 WHERE event_type = @P1 AND sent_utc IS NULL AND attempt_count > 0",
                event_type,
            )
            .await;
            rows[0].get::<i64, _>(0) > Some(0)
        })
    }

    fn unsent(&self) -> Reading<'_, i64> {
        Box::pin(sqlserver_count(
            self,
            "SELECT COUNT_BIG(*) FROM event_store.outbox WHERE sent_utc IS NULL",
            "",
        ))
    }

    fn sent_other_than(&self, at: Timestamp) -> Reading<'_, i64> {
        Box::pin(async move {
            sqlserver_count(
                self,
                "SELECT COUNT_BIG(*) FROM event_store.outbox \
                 WHERE sent_utc IS NULL OR sent_utc <> CONVERT(DATETIMEOFFSET, @P1)",
                &at.to_string(),
            )
            .await
        })
    }

    fn quarantined(&self) -> Reading<'_, i64> {
        Box::pin(sqlserver_count(
            self,
            "SELECT COUNT_BIG(*) FROM event_store.outbox_quarantine",
            "",
        ))
    }

    fn mark_all_sent(&self) -> Reading<'_, ()> {
        Box::pin(async move {
            sqlserver_rows(
                self,
                "UPDATE event_store.outbox SET sent_utc = SYSDATETIMEOFFSET()",
                "",
            )
            .await;
        })
    }

    fn timeouts(&self) -> Reading<'_, Vec<Timeout>> {
        Box::pin(async move {
            sqlserver_rows(
                self,
                "SELECT scheduled_by_step, cancellation_reason, \
                     CAST(IIF(dispatched_at_utc IS NULL, 0, 1) AS BIT) \
                 FROM event_store.delayed_commands ORDER BY delayed_command_id",
                "",
            )
            .await
            .iter()
            .map(|row| {
                (
                    row.get::<&str, _>(0).unwrap().to_owned(),
                    row.get::<&str, _>(1).map(str::to_owned),
                    row.get(2).unwrap(),
                )
            })
            .collect()
        })
    }

    fn delay_queue(&self) -> Reading<'_, String> {
        Box::pin(async move {
            let rows = sqlserver_rows(
                self,
                "SELECT (SELECT scheduled_by_step, fire_at_utc, attempt_count, last_error, \
                     next_attempt_at, dispatched_at_utc, cancelled_at_utc \
                 FROM event_store.delayed_commands ORDER BY delayed_command_id FOR JSON PATH)",
                "",
            )
            .await;
            rows[0].get::<&str, _>(0).unwrap_or("[]").to_owned()
        })
    }
}

/// A worker whose events alone are elsewhere leaves no row for one. What it has sent is everything
/// up to its dispatch's checkpoint, and its delay queue is PostgreSQL's.
struct LogRows<S> {
    store: S,
    checkpoint: &'static str,
    postgres: PgPool,
}

impl<S: EventStore> LogRows<S> {
    fn checkpoint(&self) -> PostgresDispatchCheckpoint {
        PostgresDispatchCheckpoint::new(self.postgres.clone(), self.checkpoint)
    }

    /// The events past the checkpoint, up to more than any test here stores.
    async fn pending(&self) -> Vec<RecordedEvent> {
        let position = self.checkpoint().position().await.unwrap();
        self.store.read_all(position, 1_000).await.unwrap()
    }

    async fn first_pending(&self) -> Option<(i64, String)> {
        let first = self.pending().await.into_iter().next()?;
        Some((first.global_position, first.event_type))
    }
}

impl<S: EventStore + 'static> Rows for LogRows<S> {
    // Such a dispatch counts no attempts. An event it is refused is the one it stays in front of.
    fn refused<'a>(&'a self, event_type: &'a str) -> Reading<'a, bool> {
        Box::pin(async move {
            let before = self.first_pending().await;
            tokio::time::sleep(Duration::from_secs(1)).await;
            before == self.first_pending().await
                && before.is_some_and(|(_, pending)| pending == event_type)
        })
    }

    fn unsent(&self) -> Reading<'_, i64> {
        Box::pin(async move { i64::try_from(self.pending().await.len()).unwrap() })
    }

    // The database's clock stamps the checkpoint, so only an event not sent counts.
    fn sent_other_than(&self, _at: Timestamp) -> Reading<'_, i64> {
        self.unsent()
    }

    fn quarantined(&self) -> Reading<'_, i64> {
        Box::pin(async { 0 })
    }

    fn mark_all_sent(&self) -> Reading<'_, ()> {
        Box::pin(async move {
            let last = self.pending().await.last().unwrap().global_position;
            self.checkpoint().delivered(last).await.unwrap();
        })
    }

    fn timeouts(&self) -> Reading<'_, Vec<Timeout>> {
        self.postgres.timeouts()
    }

    fn delay_queue(&self) -> Reading<'_, String> {
        self.postgres.delay_queue()
    }
}

/// The rows a statement answers. `argument` is its `@P1`, for a statement that has one.
async fn sqlserver_rows(pool: &SqlServerPool, sql: &'static str, argument: &str) -> Vec<Row> {
    let mut session = pool.acquire().await.unwrap();
    let rows = session
        .client()
        .query(sql, &[&argument])
        .await
        .unwrap()
        .into_first_result()
        .await
        .unwrap();
    session.release();
    rows
}

async fn sqlserver_count(pool: &SqlServerPool, sql: &'static str, argument: &str) -> i64 {
    sqlserver_rows(pool, sql, argument).await[0].get(0).unwrap()
}
