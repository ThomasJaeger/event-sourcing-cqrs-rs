//! The current roles against PostgreSQL 16 with the shared migrations: their specification, and
//! the query the API asks them. Needs Docker.

#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::collections::BTreeSet;
use std::path::PathBuf;

use access::Role;
use current_roles::{
    CurrentRolesProjection, CurrentRolesSql, RoleChange, RolesLookupError, roles_for,
};
use kernel::{TenantId, Timestamp};
use postgres_testing::TestDatabase;
use projection::{Delivery, ProjectionStore};
use projection_postgres::PostgresProjectionStore;
use uuid::Uuid;

type Store = PostgresProjectionStore<CurrentRolesProjection, CurrentRolesSql>;

#[tokio::test]
async fn the_current_roles_satisfy_their_specification_in_postgresql() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let store = Store::new(database.pool().clone());
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/read-models/current-roles.scenarios.json");
    let outcome = scenarios::verify_read_model::<CurrentRolesProjection, _, _, _>(&path, || {
        let store = store.clone();
        async move {
            store.clear().await?;
            Ok(store)
        }
    })
    .await;
    database.stop().await.expect("PostgreSQL should stop");
    if let Err(report) = outcome {
        panic!("{report}");
    }
}

#[tokio::test]
async fn the_api_reads_the_roles_a_user_holds_now() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let pool = database.pool().clone();
    let store = Store::new(pool.clone());
    let user = Uuid::from_u128(0x7d3f_2a91);
    let other = Uuid::from_u128(0x2b8e_6c14);
    let changes = [
        RoleChange::Assign {
            user_id: user,
            role: Role::Admin,
        },
        RoleChange::Assign {
            user_id: user,
            role: Role::Support,
        },
        RoleChange::Assign {
            user_id: other,
            role: Role::Customer,
        },
        RoleChange::Revoke {
            user_id: user,
            role: Role::Admin,
        },
    ];
    for (position, change) in (1..).zip(changes) {
        let delivery = Delivery {
            global_position: position,
            tenant: TenantId::DEFAULT,
            occurred_utc: Timestamp::parse("2026-03-14T10:00:00Z").unwrap(),
        };
        store.apply(&delivery, &change).await.unwrap();
    }

    let held = roles_for(&pool, user).await;
    let others = roles_for(&pool, other).await;
    let nobody = roles_for(&pool, Uuid::from_u128(0x9)).await;
    database.stop().await.expect("PostgreSQL should stop");

    assert_eq!(held.unwrap(), BTreeSet::from([Role::Support]));
    assert_eq!(others.unwrap(), BTreeSet::from([Role::Customer]));
    assert_eq!(nobody.unwrap(), BTreeSet::new());
}

// C# parses a stored name leniently: "admin" fails there too, but "2" would read as Admin. Only
// the projection writes the table, and it writes names, so the edition reads names alone and
// refuses anything else rather than guess.
#[tokio::test]
async fn a_row_that_names_no_role_is_refused() {
    let database = TestDatabase::start()
        .await
        .expect("PostgreSQL should start");
    let pool = database.pool().clone();
    let user = Uuid::from_u128(0x7d3f_2a91);
    for role in ["Admin", "admin"] {
        sqlx::query("INSERT INTO read_models.current_user_roles (user_id, role) VALUES ($1, $2)")
            .bind(user)
            .bind(role)
            .execute(&pool)
            .await
            .unwrap();
    }

    let answer = roles_for(&pool, user).await;
    database.stop().await.expect("PostgreSQL should stop");

    match answer {
        Err(RolesLookupError::UnknownRole { user_id, role }) => {
            assert_eq!((user_id, role.as_str()), (user, "admin"));
        }
        other => panic!("answered {other:?}"),
    }
}
