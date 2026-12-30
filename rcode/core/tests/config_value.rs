//! `CORE-API-11` / `CTR-API-05`: pure path, duration, and byte-size resolution plus the
//! value-free error model and object-safe custom resolver contract.

use rcode_core::{
    ByteSizeResolver, ConfigResolutionContext, ConfigResolver, ConfigResolverFn, ConfigValueError,
    ConfigValueErrorKind, CoreError, CountResolver, DurationResolver, DurationUnit, PathExpansion,
    PathResolver,
};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

fn context(home: Option<&str>) -> ConfigResolutionContext {
    ConfigResolutionContext::new(home.map(PathBuf::from))
}

fn path(resolver: &PathResolver, raw: Value, context: &ConfigResolutionContext) -> PathBuf {
    resolver.resolve(&raw, "test.path", context).expect("path should resolve")
}

fn error(resolver: &PathResolver, raw: Value, context: &ConfigResolutionContext) -> ConfigValueError {
    resolver.resolve(&raw, "test.path", context).expect_err("path should be rejected")
}

#[test]
fn context_debug_never_renders_the_injected_home() {
    let ctx = context(Some("/home/very-secret-account"));
    let rendered = format!("{ctx:?}");
    assert!(!rendered.contains("very-secret-account"));
    assert!(!rendered.contains("/home/"));
    assert_eq!(ctx.home_dir(), Some(Path::new("/home/very-secret-account")));
    assert_eq!(context(Some("/tmp/home")).home_dir(), Some(Path::new("/tmp/home")));
    assert_eq!(context(None).home_dir(), None);
}

#[test]
fn literal_paths_are_returned_unchanged_without_a_home() {
    let resolver = PathResolver::new(PathExpansion::Literal);
    let context = context(None);
    assert_eq!(path(&resolver, json!("~/logs/../run"), &context), PathBuf::from("~/logs/../run"));
    assert_eq!(path(&resolver, json!("~user/data"), &context), PathBuf::from("~user/data"));
    assert_eq!(path(&resolver, json!(""), &context), PathBuf::new());
    assert_eq!(path(&resolver, json!("relative/path"), &context), PathBuf::from("relative/path"));
}

#[test]
fn expand_home_handles_only_a_leading_home_reference() {
    let resolver = PathResolver::new(PathExpansion::ExpandHome);
    let home = PathBuf::from("/home/tester");
    let ctx = context(Some("/home/tester"));
    assert_eq!(path(&resolver, json!("~"), &ctx), PathBuf::from("/home/tester"));
    assert_eq!(
        path(&resolver, json!("~/logs/../run"), &ctx),
        PathBuf::from("/home/tester/logs/../run")
    );
    assert_eq!(path(&resolver, json!("~user/data"), &ctx), PathBuf::from("~user/data"));
    assert_eq!(path(&resolver, json!("relative/path"), &ctx), PathBuf::from("relative/path"));
    assert_eq!(path(&resolver, json!(""), &ctx), PathBuf::new());
    assert_eq!(path(&resolver, json!("a/~/b"), &ctx), PathBuf::from("a/~/b"));
    assert_eq!(path(&resolver, json!("~//logs"), &ctx), PathBuf::from("/home/tester/logs"));
    assert_eq!(path(&resolver, json!("~///logs"), &ctx), PathBuf::from("/home/tester/logs"));
    assert_eq!(path(&resolver, json!("~//logs//run"), &ctx), home.join("logs//run"));
}

#[test]
fn expand_home_requires_a_home_only_for_a_home_reference() {
    let resolver = PathResolver::new(PathExpansion::ExpandHome);
    let absent = context(None);
    assert_eq!(error(&resolver, json!("~"), &absent).kind(), ConfigValueErrorKind::MissingHome);
    assert_eq!(
        error(&resolver, json!("~/logs"), &absent).kind(),
        ConfigValueErrorKind::MissingHome
    );
    assert_eq!(path(&resolver, json!("~user"), &absent), PathBuf::from("~user"));
    assert_eq!(path(&resolver, json!("relative"), &absent), PathBuf::from("relative"));
}

#[cfg(windows)]
#[test]
fn expand_home_handles_native_windows_separator() {
    let resolver = PathResolver::new(PathExpansion::ExpandHome);
    let home = context(Some(r"C:\Users\tester"));
    assert_eq!(path(&resolver, json!(r"~\logs"), &home), PathBuf::from(r"C:\Users\tester\logs"));
    assert_eq!(path(&resolver, json!(r"~\\logs"), &home), PathBuf::from(r"C:\Users\tester\logs"));
    assert_eq!(path(&resolver, json!(r"~/\logs"), &home), PathBuf::from(r"C:\Users\tester\logs"));
    assert_eq!(path(&resolver, json!(r"~user\logs"), &home), PathBuf::from(r"~user\logs"));
}

#[cfg(not(windows))]
#[test]
fn expand_home_leaves_non_native_backslash_forms_literal() {
    let resolver = PathResolver::new(PathExpansion::ExpandHome);
    let home = context(Some("/home/tester"));
    assert_eq!(path(&resolver, json!(r"~\logs"), &home), PathBuf::from(r"~\logs"));
}

#[cfg(unix)]
#[test]
fn expand_home_preserves_non_utf8_home_components() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;

    let home = PathBuf::from(OsString::from_vec(b"/home/non\xffutf8".to_vec()));
    let context = ConfigResolutionContext::new(Some(home.clone()));
    let resolver = PathResolver::new(PathExpansion::ExpandHome);
    let resolved = path(&resolver, json!("~/logs"), &context);
    assert_eq!(resolved, home.join("logs"));
    assert!(resolved.to_str().is_none());
}

#[test]
fn path_resolution_rejects_non_string_values_type_safely() {
    let resolver = PathResolver::new(PathExpansion::ExpandHome);
    let sentinel = "sk-config-value-sentinel-71c9f4";
    let failure = error(&resolver, json!({ "token": sentinel }), &context(Some("/home/tester")));
    assert_eq!(failure.field(), "test.path");
    assert_eq!(failure.kind(), ConfigValueErrorKind::InvalidType);
    assert!(!failure.to_string().contains(sentinel));
    assert!(!format!("{failure:?}").contains(sentinel));
}

#[test]
fn duration_resolver_accepts_native_integers_and_strict_units() {
    let milliseconds = DurationResolver::new(DurationUnit::Milliseconds);
    assert_eq!(milliseconds.resolve(&json!(1500), "timeout").unwrap(), 1500);
    assert_eq!(milliseconds.resolve(&json!("1500ms"), "timeout").unwrap(), 1500);
    assert_eq!(milliseconds.resolve(&json!("2s"), "timeout").unwrap(), 2_000);
    assert_eq!(milliseconds.resolve(&json!("1m"), "timeout").unwrap(), 60_000);
    assert_eq!(milliseconds.resolve(&json!("1h"), "timeout").unwrap(), 3_600_000);
    assert_eq!(milliseconds.resolve(&json!("1d"), "timeout").unwrap(), 86_400_000);
    assert_eq!(milliseconds.resolve(&json!("0001ms"), "timeout").unwrap(), 1);

    let seconds = DurationResolver::new(DurationUnit::Seconds);
    assert_eq!(seconds.resolve(&json!(3), "interval").unwrap(), 3);
    assert_eq!(seconds.resolve(&json!("2m"), "interval").unwrap(), 120);
    assert_eq!(seconds.resolve(&json!("48h"), "interval").unwrap(), 172_800);

    let days = DurationResolver::new(DurationUnit::Days);
    assert_eq!(days.resolve(&json!("48h"), "retention").unwrap(), 2);
    assert_eq!(days.resolve(&json!("1d"), "retention").unwrap(), 1);
}

#[test]
fn duration_resolver_rejects_inexact_and_overflowing_conversions() {
    let seconds = DurationResolver::new(DurationUnit::Seconds);
    assert_eq!(
        seconds.resolve(&json!("1500ms"), "timeout").unwrap_err().kind(),
        ConfigValueErrorKind::InexactConversion
    );
    let days = DurationResolver::new(DurationUnit::Days);
    assert_eq!(
        days.resolve(&json!("36h"), "retention").unwrap_err().kind(),
        ConfigValueErrorKind::InexactConversion
    );
    assert_eq!(
        DurationResolver::new(DurationUnit::Milliseconds)
            .resolve(&json!("18446744073709551615d"), "timeout")
            .unwrap_err()
            .kind(),
        ConfigValueErrorKind::Overflow
    );
    assert_eq!(
        DurationResolver::new(DurationUnit::Milliseconds)
            .resolve(&json!("18446744073709551616ms"), "timeout")
            .unwrap_err()
            .kind(),
        ConfigValueErrorKind::Overflow
    );
}

#[test]
fn duration_resolver_rejects_invalid_types_syntax_and_units() {
    let resolver = DurationResolver::new(DurationUnit::Milliseconds);
    for invalid in [json!(1.5), json!(-1), json!(1e20)] {
        assert_eq!(
            resolver.resolve(&invalid, "timeout").unwrap_err().kind(),
            ConfigValueErrorKind::InvalidValue
        );
    }
    assert_eq!(
        resolver.resolve(&json!(true), "timeout").unwrap_err().kind(),
        ConfigValueErrorKind::InvalidType
    );
    for invalid in [
        json!(" 1s"),
        json!("1s "),
        json!("1 s"),
        json!("+1s"),
        json!("-1s"),
        json!("1.5s"),
        json!("1e3ms"),
        json!("1000"),
        json!(""),
        json!("s"),
        json!("1ms2"),
    ] {
        assert_eq!(
            resolver.resolve(&invalid, "timeout").unwrap_err().kind(),
            ConfigValueErrorKind::InvalidSyntax,
            "expected invalid syntax for {invalid}"
        );
    }
    for invalid in [json!("1us"), json!("1S"), json!("1MS"), json!("1msx")] {
        assert_eq!(
            resolver.resolve(&invalid, "timeout").unwrap_err().kind(),
            ConfigValueErrorKind::UnsupportedUnit,
            "expected unsupported unit for {invalid}"
        );
    }
}

#[test]
fn byte_size_resolver_handles_decimal_and_binary_units() {
    let resolver = ByteSizeResolver::new();
    assert_eq!(resolver.resolve(&json!(1024), "max_output_bytes").unwrap(), 1024);
    assert_eq!(resolver.resolve(&json!("10B"), "max_output_bytes").unwrap(), 10);
    assert_eq!(resolver.resolve(&json!("2KB"), "max_output_bytes").unwrap(), 2_000);
    assert_eq!(resolver.resolve(&json!("3MB"), "max_output_bytes").unwrap(), 3_000_000);
    assert_eq!(resolver.resolve(&json!("1GB"), "max_output_bytes").unwrap(), 1_000_000_000);
    assert_eq!(resolver.resolve(&json!("1TB"), "max_output_bytes").unwrap(), 1_000_000_000_000);
    assert_eq!(resolver.resolve(&json!("1KiB"), "max_output_bytes").unwrap(), 1 << 10);
    assert_eq!(resolver.resolve(&json!("1MiB"), "max_output_bytes").unwrap(), 1 << 20);
    assert_eq!(resolver.resolve(&json!("1GiB"), "max_output_bytes").unwrap(), 1 << 30);
    assert_eq!(resolver.resolve(&json!("1TiB"), "max_output_bytes").unwrap(), 1 << 40);
    assert_eq!(resolver.resolve_usize(&json!("1KiB"), "max_output_bytes").unwrap(), 1024);
}

#[test]
fn byte_size_resolver_rejects_invalid_types_syntax_units_and_overflow() {
    let resolver = ByteSizeResolver::new();
    for invalid in [json!(1.5), json!(-1), json!(1e20)] {
        assert_eq!(
            resolver.resolve(&invalid, "max_output_bytes").unwrap_err().kind(),
            ConfigValueErrorKind::InvalidValue
        );
    }
    assert_eq!(
        resolver.resolve(&json!([]), "max_output_bytes").unwrap_err().kind(),
        ConfigValueErrorKind::InvalidType
    );
    for invalid in [
        json!(" 1KB"),
        json!("1KB "),
        json!("1 KB"),
        json!("+1KB"),
        json!("-1KB"),
        json!("1.5KB"),
        json!("1e3KB"),
        json!("1000"),
        json!(""),
        json!("KB"),
        json!("1KB2"),
    ] {
        assert_eq!(
            resolver.resolve(&invalid, "max_output_bytes").unwrap_err().kind(),
            ConfigValueErrorKind::InvalidSyntax,
            "expected invalid syntax for {invalid}"
        );
    }
    for invalid in [json!("1kb"), json!("1K"), json!("1bytes"), json!("1Kb")] {
        assert_eq!(
            resolver.resolve(&invalid, "max_output_bytes").unwrap_err().kind(),
            ConfigValueErrorKind::UnsupportedUnit,
            "expected unsupported unit for {invalid}"
        );
    }
    assert_eq!(
        resolver
            .resolve(&json!("18446744073709551615TiB"), "max_output_bytes")
            .unwrap_err()
            .kind(),
        ConfigValueErrorKind::Overflow
    );
    assert_eq!(
        resolver
            .resolve(&json!("18446744073709551616B"), "max_output_bytes")
            .unwrap_err()
            .kind(),
        ConfigValueErrorKind::Overflow
    );
}

#[test]
fn count_resolver_handles_base_1000_decimal_units() {
    let resolver = CountResolver::new();
    assert_eq!(resolver.resolve(&json!(0), "tokens").unwrap(), 0);
    assert_eq!(resolver.resolve(&json!(1024), "tokens").unwrap(), 1024);
    assert_eq!(resolver.resolve(&json!(120_000), "tokens").unwrap(), 120_000);
    assert_eq!(resolver.resolve(&json!("120k"), "tokens").unwrap(), 120_000);
    assert_eq!(resolver.resolve(&json!("120K"), "tokens").unwrap(), 120_000);
    assert_eq!(resolver.resolve(&json!("2m"), "tokens").unwrap(), 2_000_000);
    assert_eq!(resolver.resolve(&json!("2M"), "tokens").unwrap(), 2_000_000);
    assert_eq!(resolver.resolve(&json!("3g"), "tokens").unwrap(), 3_000_000_000);
    assert_eq!(resolver.resolve(&json!("3G"), "tokens").unwrap(), 3_000_000_000);
    assert_eq!(resolver.resolve(&json!("1t"), "tokens").unwrap(), 1_000_000_000_000);
    assert_eq!(resolver.resolve(&json!("1T"), "tokens").unwrap(), 1_000_000_000_000);
    assert_eq!(resolver.resolve(&json!("1.5k"), "tokens").unwrap(), 1_500);
    assert_eq!(resolver.resolve(&json!("0.25k"), "tokens").unwrap(), 250);
    assert_eq!(resolver.resolve(&json!("1.5000k"), "tokens").unwrap(), 1_500);
    assert_eq!(resolver.resolve(&json!("0.001k"), "tokens").unwrap(), 1);
    assert_eq!(resolver.resolve(&json!("1.25m"), "tokens").unwrap(), 1_250_000);
    assert_eq!(resolver.resolve(&json!("1.5M"), "tokens").unwrap(), 1_500_000);
    assert_eq!(resolver.resolve(&json!("0.5g"), "tokens").unwrap(), 500_000_000);
    assert_eq!(resolver.resolve(&json!("0.0k"), "tokens").unwrap(), 0);
    assert_eq!(resolver.resolve(&json!("0001.5k"), "tokens").unwrap(), 1_500);
    assert_eq!(resolver.resolve(&json!("1.000000000001t"), "tokens").unwrap(), 1_000_000_000_001);
    assert_eq!(resolver.resolve(&json!("18446744073709551.615k"), "tokens").unwrap(), u64::MAX);
    assert_eq!(resolver.resolve_usize(&json!("1.5k"), "tokens").unwrap(), 1_500);
}

#[test]
fn count_resolver_rejects_invalid_types_syntax_units_inexact_and_overflow() {
    let resolver = CountResolver::new();
    for invalid in [json!(1.5), json!(-1), json!(1e20)] {
        assert_eq!(
            resolver.resolve(&invalid, "tokens").unwrap_err().kind(),
            ConfigValueErrorKind::InvalidValue
        );
    }
    for invalid in [json!(true), json!(null), json!([]), json!({})] {
        assert_eq!(
            resolver.resolve(&invalid, "tokens").unwrap_err().kind(),
            ConfigValueErrorKind::InvalidType
        );
    }
    for invalid in [
        json!(" 1k"),
        json!("1k "),
        json!("1 k"),
        json!("+1k"),
        json!("-1k"),
        json!(".5k"),
        json!("1.k"),
        json!("1..5k"),
        json!("1.2.3k"),
        json!("1e3k"),
        json!("1000"),
        json!("1.5"),
        json!(""),
        json!("k"),
        json!("1k2"),
    ] {
        assert_eq!(
            resolver.resolve(&invalid, "tokens").unwrap_err().kind(),
            ConfigValueErrorKind::InvalidSyntax,
            "expected invalid syntax for {invalid}"
        );
    }
    for invalid in [json!("1kb"), json!("1Ki"), json!("1ms"), json!("1b"), json!("1x")] {
        assert_eq!(
            resolver.resolve(&invalid, "tokens").unwrap_err().kind(),
            ConfigValueErrorKind::UnsupportedUnit,
            "expected unsupported unit for {invalid}"
        );
    }
    for invalid in [json!("1.2345k"), json!("0.0001k"), json!("1.0000001m"), json!("0.0000000001g")] {
        assert_eq!(
            resolver.resolve(&invalid, "tokens").unwrap_err().kind(),
            ConfigValueErrorKind::InexactConversion,
            "expected inexact conversion for {invalid}"
        );
    }
    for invalid in [
        json!("18446744073709551615t"),
        json!("18446744073709551616k"),
        json!("18446744073709551.616k"),
    ] {
        assert_eq!(
            resolver.resolve(&invalid, "tokens").unwrap_err().kind(),
            ConfigValueErrorKind::Overflow,
            "expected overflow for {invalid}"
        );
    }
}

#[test]
fn value_free_errors_expose_only_field_and_stable_kind() {
    let error = ConfigValueError::new("checkpoint.directory", ConfigValueErrorKind::MissingHome);
    assert_eq!(error.field(), "checkpoint.directory");
    assert_eq!(error.kind(), ConfigValueErrorKind::MissingHome);
    assert_eq!(error.kind().code(), "missing_home");
    assert!(std::error::Error::source(&error).is_none());
    let display = error.to_string();
    assert!(display.contains("checkpoint.directory"));
    assert!(display.contains("missing_home"));

    match CoreError::from(error) {
        CoreError::Config(reason) => {
            assert_eq!(reason, display);
            assert!(!reason.contains('/'));
        }
        other => panic!("expected CoreError::Config, got {other:?}"),
    }

    let codes = [
        (ConfigValueErrorKind::InvalidType, "invalid_type"),
        (ConfigValueErrorKind::InvalidSyntax, "invalid_syntax"),
        (ConfigValueErrorKind::UnsupportedUnit, "unsupported_unit"),
        (ConfigValueErrorKind::InvalidValue, "invalid_value"),
        (ConfigValueErrorKind::MissingHome, "missing_home"),
        (ConfigValueErrorKind::Overflow, "overflow"),
        (ConfigValueErrorKind::InexactConversion, "inexact_conversion"),
    ];
    for (kind, code) in codes {
        assert_eq!(kind.code(), code);
    }
}

struct RejectingResolver;

impl ConfigResolver<u64> for RejectingResolver {
    fn resolve(
        &self,
        _raw: &Value,
        field: &'static str,
        _context: &ConfigResolutionContext,
    ) -> Result<u64, ConfigValueError> {
        Err(ConfigValueError::new(field, ConfigValueErrorKind::InvalidValue))
    }
}

static REJECTING_RESOLVER: RejectingResolver = RejectingResolver;

fn unit_function(
    _raw: &Value,
    _field: &'static str,
    _context: &ConfigResolutionContext,
) -> Result<u64, ConfigValueError> {
    Ok(7)
}

#[test]
fn custom_resolvers_are_object_safe_and_retain_the_static_field_label() {
    let resolvers: [&dyn ConfigResolver<u64>; 1] = [&REJECTING_RESOLVER];
    let failure = resolvers[0]
        .resolve(&json!(1), "custom.value", &context(None))
        .expect_err("custom resolver rejects");
    assert_eq!(failure.field(), "custom.value");
    assert_eq!(failure.kind(), ConfigValueErrorKind::InvalidValue);

    let function: ConfigResolverFn<u64> = unit_function;
    assert_eq!(function(&json!(null), "custom.unit", &context(None)).unwrap(), 7);
}
