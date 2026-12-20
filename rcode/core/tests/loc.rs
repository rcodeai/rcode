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
    ("src/sources.rs", include_str!("../src/sources.rs")),
    ("src/engine.rs", include_str!("../src/engine.rs")),
];

#[test]
fn non_test_source_stays_within_loc_budget() {
    let mut total = 0usize;
    for (name, source) in NON_TEST_SOURCES {
        assert_no_inline_tests(name, source);
        total += source.lines().count();
    }
    assert!(
        total < 2_500,
        "rcode-core non-test source is {total} LOC (CORE-INV-01 ceiling < 2500)"
    );
}

/// Inline `#[cfg(test)] mod ... { ... }` blocks are forbidden in `src/`. An external test module
/// declaration (`#[cfg(test)]` followed by `#[path = "..."] mod ...;`) is permitted, and its
/// declaration lines remain part of the counted source.
fn assert_no_inline_tests(name: &str, source: &str) {
    const CFG_TEST: &str = "#[cfg(test)]";
    let mut remaining = source;
    while let Some(index) = remaining.find(CFG_TEST) {
        let after = remaining[index + CFG_TEST.len()..].trim_start();
        let declaration = after.split_once(';').map_or(after, |(before, _)| before);
        assert!(
            after.starts_with("#[path = \"../tests/")
                && declaration.contains("mod ")
                && !declaration.contains('{'),
            "{name} must keep inline tests out of src/; only external #[path = \"../tests/...\"] test modules are allowed (CORE-INV-01)"
        );
        remaining = after;
    }
    assert!(
        !source.contains("#[test]"),
        "{name} must keep inline test functions out of src/ (CORE-INV-01)"
    );
}
