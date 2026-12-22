//! The current-roles specification is the read model's acceptance test. Every scenario in it must
//! pass against the table in memory, every rule must be demonstrated, and both events must be
//! written by a passing scenario.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test code: a broken assumption should fail the test at the line that made it"
)]

use std::collections::BTreeSet;
use std::path::PathBuf;

use access::Role;
use current_roles::{CurrentRolesProjection, CurrentRolesTables, RoleChange};
use kernel::TenantId;
use projection::{InMemoryProjectionStore, Tables};
use uuid::Uuid;

#[tokio::test]
async fn the_current_roles_satisfy_their_specification() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/read-models/current-roles.scenarios.json");
    let fresh = || async {
        Ok(InMemoryProjectionStore::<
            CurrentRolesProjection,
            CurrentRolesTables,
        >::new())
    };
    if let Err(report) =
        scenarios::verify_read_model::<CurrentRolesProjection, _, _, _>(&path, fresh).await
    {
        panic!("{report}");
    }
}

#[test]
fn a_user_holds_the_roles_assigned_and_not_since_revoked() {
    let user = Uuid::from_u128(0x7d3f_2a91);
    let other = Uuid::from_u128(0x2b8e_6c14);
    let mut tables = CurrentRolesTables::default();
    for change in [
        RoleChange::Assign {
            user_id: user,
            role: Role::System,
        },
        RoleChange::Assign {
            user_id: user,
            role: Role::Customer,
        },
        RoleChange::Assign {
            user_id: other,
            role: Role::Admin,
        },
        RoleChange::Revoke {
            user_id: user,
            role: Role::System,
        },
    ] {
        tables.write(TenantId::DEFAULT, &change).unwrap();
    }

    assert_eq!(tables.roles_for(user), BTreeSet::from([Role::Customer]));
    assert_eq!(tables.roles_for(other), BTreeSet::from([Role::Admin]));
    assert_eq!(tables.roles_for(Uuid::from_u128(0x9)), BTreeSet::new());
}
