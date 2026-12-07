//! `CORE-ACC-06` / `CORE-INV-01`: `core/src/` non-test source stays under the 2,500 LOC budget.
//!
//! Sources are embedded at compile time (`include_str!`), so the audit performs no runtime I/O
//! and touches no shared state (CTR-INV-07).

const NON_TEST_SOURCES: &[(&str, &str)] = &[
    ("src/lib.rs", include_str!("../src/lib.rs")),
    ("src/error.rs", include_str!("../src/error.rs")),
    ("src/util.rs", include_str!("../src/util.rs")),
    ("src/keys.rs", include_str!("../src/keys.rs")),
    ("src/scope.rs", include_str!("../src/scope.rs")),
    ("src/hooks.rs", include_str!("../src/hooks.rs")),
    ("src/events.rs", include_str!("../src/events.rs")),
    ("src/config.rs", include_str!("../src/config.rs")),
    ("src/config_value.rs", include_str!("../src/config_value.rs")),
    ("src/checkpoint.rs", include_str!("../src/checkpoint.rs")),
    ("src/engine.rs", include_str!("../src/engine.rs")),
];

#[test]
fn non_test_source_stays_within_loc_budget() {
    let mut total = 0usize;
    for (name, source) in NON_TEST_SOURCES {
        assert!(
            !source.contains("cfg(test)"),
            "{name} must keep test code out of src/ (CORE-INV-01)"
        );
        total += source.lines().count();
    }
    assert!(
        total < 2_500,
        "rcode-core non-test source is {total} LOC (CORE-INV-01 ceiling < 2500)"
    );
}
