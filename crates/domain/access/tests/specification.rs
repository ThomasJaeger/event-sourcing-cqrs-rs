//! The UserRoles specification is the aggregate's acceptance test. Every scenario in it must pass,
//! every invariant must be pinned by a rejection, and every command and event must be exercised.

use std::path::PathBuf;

use access::UserRoles;

#[test]
fn the_user_roles_aggregate_satisfies_its_specification() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../specs/access/user-roles.scenarios.json");
    if let Err(report) = scenarios::verify::<UserRoles>(&path) {
        panic!("{report}");
    }
}
