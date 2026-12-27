//! `CTR-ERR-01`: `CoreError` `Display` presents the underlying reason without framework
//! wrappers, while structured identities and error chains remain in variants and `Debug`.

use rcode_core::{ConfigDiagnostic, CoreError};
use std::error::Error;
use std::io;

#[test]
fn display_renders_underlying_reason_without_framework_wrappers() {
    let external = CoreError::External {
        extension: "rcode-tool-runtime".to_string(),
        message: "tool failed".to_string(),
    };
    assert_eq!(external.to_string(), "tool failed");

    assert_eq!(
        CoreError::Config("configuration value is invalid".to_string()).to_string(),
        "configuration value is invalid"
    );
    assert_eq!(
        CoreError::Checkpoint("checkpoint staging failed".to_string()).to_string(),
        "checkpoint staging failed"
    );

    let publish = CoreError::EventPublishFailed {
        topic: "test.topic".to_string(),
        reason: "event bus closed".to_string(),
    };
    assert_eq!(publish.to_string(), "event bus closed");

    let io = CoreError::from(io::Error::new(io::ErrorKind::PermissionDenied, "disk denied"));
    assert_eq!(io.to_string(), "disk denied");

    let diagnostic = ConfigDiagnostic::new("test_owner", "test.field", "code", "fix it");
    let rejected = CoreError::ConfigReloadRejected { reason: diagnostic.clone() };
    assert_eq!(rejected.to_string(), diagnostic.to_string());
    assert!(!rejected.to_string().contains("configuration reload rejected"));
}

#[test]
fn display_presents_nested_hook_source_without_outer_context() {
    let nested = CoreError::HookExecutionFailed {
        hook: "test.hook".to_string(),
        source: Box::new(CoreError::EventPublishFailed {
            topic: "test.topic".to_string(),
            reason: "handler panicked".to_string(),
        }),
    };
    assert_eq!(nested.to_string(), "handler panicked");

    let deeply_nested = CoreError::HookExecutionFailed {
        hook: "outer.hook".to_string(),
        source: Box::new(CoreError::HookExecutionFailed {
            hook: "inner.hook".to_string(),
            source: Box::new(CoreError::External {
                extension: "inner-extension".to_string(),
                message: "inner failure".to_string(),
            }),
        }),
    };
    assert_eq!(deeply_nested.to_string(), "inner failure");
}

#[test]
fn display_preserves_literal_text_that_resembles_a_wrapper() {
    for literal in [
        "configuration error: literal text",
        "extension 'other' error: literal text",
        "I/O error: literal text",
        "hook 'literal' execution failed: literal text",
    ] {
        let external = CoreError::External {
            extension: "rcode-tool-runtime".to_string(),
            message: literal.to_string(),
        };
        assert_eq!(external.to_string(), literal);

        let config = CoreError::Config(literal.to_string());
        assert_eq!(config.to_string(), literal);
    }
}

#[test]
fn debug_retains_variant_identity_structured_fields_and_error_chains() {
    let source_message = "hook source failure";
    let hook = CoreError::HookExecutionFailed {
        hook: "test.hook".to_string(),
        source: Box::new(CoreError::External {
            extension: "inner-extension".to_string(),
            message: source_message.to_string(),
        }),
    };
    assert_eq!(hook.to_string(), source_message);
    assert_eq!(hook.source().expect("hook source retained").to_string(), source_message);

    let hook_debug = format!("{hook:?}");
    assert!(hook_debug.contains("HookExecutionFailed"), "{hook_debug}");
    assert!(hook_debug.contains("test.hook"), "{hook_debug}");
    assert!(hook_debug.contains("External"), "{hook_debug}");
    assert!(hook_debug.contains("inner-extension"), "{hook_debug}");
    assert!(hook_debug.contains(source_message), "{hook_debug}");

    let external = CoreError::External {
        extension: "rcode-tool-runtime".to_string(),
        message: "tool failed".to_string(),
    };
    let external_debug = format!("{external:?}");
    assert!(external_debug.contains("External"), "{external_debug}");
    assert!(external_debug.contains("rcode-tool-runtime"), "{external_debug}");
    assert!(external_debug.contains("tool failed"), "{external_debug}");

    let io_error = CoreError::from(io::Error::new(io::ErrorKind::Other, "io failure"));
    assert_eq!(io_error.source().expect("io source retained").to_string(), "io failure");
    let io_debug = format!("{io_error:?}");
    assert!(io_debug.contains("Io"), "{io_debug}");
    assert!(io_debug.contains("io failure"), "{io_debug}");

    let publish = CoreError::EventPublishFailed {
        topic: "test.topic".to_string(),
        reason: "event bus closed".to_string(),
    };
    let publish_debug = format!("{publish:?}");
    assert!(publish_debug.contains("EventPublishFailed"), "{publish_debug}");
    assert!(publish_debug.contains("test.topic"), "{publish_debug}");
    assert!(publish_debug.contains("event bus closed"), "{publish_debug}");

    let rejected = CoreError::ConfigReloadRejected {
        reason: ConfigDiagnostic::new("test_owner", "test.field", "code", "fix it"),
    };
    let rejected_debug = format!("{rejected:?}");
    assert!(rejected_debug.contains("ConfigReloadRejected"), "{rejected_debug}");
    assert!(rejected_debug.contains("test_owner"), "{rejected_debug}");

    assert!(format!("{:?}", CoreError::Config("config failure".to_string())).contains("Config"));
    assert!(
        format!("{:?}", CoreError::Checkpoint("checkpoint failure".to_string()))
            .contains("Checkpoint")
    );
}

#[test]
fn diagnostic_preserves_previous_wrapper_formats_exactly() {
    let external = CoreError::External {
        extension: "rcode-tool-runtime".to_string(),
        message: "tool failed".to_string(),
    };
    assert_eq!(
        external.diagnostic().to_string(),
        "extension 'rcode-tool-runtime' error: tool failed"
    );

    let config = CoreError::Config("configuration value is invalid".to_string());
    assert_eq!(
        config.diagnostic().to_string(),
        "configuration error: configuration value is invalid"
    );

    let checkpoint = CoreError::Checkpoint("checkpoint staging failed".to_string());
    assert_eq!(
        checkpoint.diagnostic().to_string(),
        "checkpoint error: checkpoint staging failed"
    );

    let publish = CoreError::EventPublishFailed {
        topic: "test.topic".to_string(),
        reason: "event bus closed".to_string(),
    };
    assert_eq!(
        publish.diagnostic().to_string(),
        "event publish failed on topic 'test.topic': event bus closed"
    );

    let diagnostic = ConfigDiagnostic::new("test_owner", "test.field", "code", "fix it");
    let rejected = CoreError::ConfigReloadRejected { reason: diagnostic };
    assert_eq!(
        rejected.diagnostic().to_string(),
        "configuration reload rejected: test_owner.test.field: fix it"
    );

    let io = CoreError::from(io::Error::new(io::ErrorKind::PermissionDenied, "disk denied"));
    assert_eq!(io.diagnostic().to_string(), "I/O error: disk denied");

    let hook = CoreError::HookExecutionFailed {
        hook: "test.hook".to_string(),
        source: Box::new(io::Error::new(io::ErrorKind::Other, "hook boom")),
    };
    assert_eq!(
        hook.diagnostic().to_string(),
        "hook 'test.hook' execution failed: hook boom"
    );

    let hook_plain = CoreError::HookExecutionFailed {
        hook: "plain.hook".to_string(),
        source: Box::new(PlainSource),
    };
    assert_eq!(
        hook_plain.diagnostic().to_string(),
        "hook 'plain.hook' execution failed: plain source"
    );

    let literal = CoreError::External {
        extension: "literal-extension".to_string(),
        message: "configuration error: literal text".to_string(),
    };
    assert_eq!(
        literal.diagnostic().to_string(),
        "extension 'literal-extension' error: configuration error: literal text"
    );

    let unwrapped = CoreError::ExtensionNotFound("missing".to_string());
    assert_eq!(unwrapped.diagnostic().to_string(), unwrapped.to_string());
}

#[derive(Debug)]
struct PlainSource;

impl std::fmt::Display for PlainSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "plain source")
    }
}

impl Error for PlainSource {}

#[test]
fn diagnostic_recursively_renders_nested_core_errors_without_duplicating_prefixes() {
    let nested = CoreError::HookExecutionFailed {
        hook: "outer.hook".to_string(),
        source: Box::new(CoreError::HookExecutionFailed {
            hook: "inner.hook".to_string(),
            source: Box::new(CoreError::Config("boom".to_string())),
        }),
    };
    assert_eq!(
        nested.diagnostic().to_string(),
        "hook 'outer.hook' execution failed: hook 'inner.hook' execution failed: configuration error: boom"
    );
    assert_eq!(
        nested
            .diagnostic()
            .to_string()
            .matches("hook 'outer.hook' execution failed:")
            .count(),
        1
    );
    assert_eq!(
        nested.diagnostic().to_string().matches("configuration error:").count(),
        1
    );

    let nested_external = CoreError::HookExecutionFailed {
        hook: "test.hook".to_string(),
        source: Box::new(CoreError::External {
            extension: "inner-extension".to_string(),
            message: "inner failure".to_string(),
        }),
    };
    let nested_external_diagnostic = nested_external.diagnostic().to_string();
    assert_eq!(
        nested_external_diagnostic,
        "hook 'test.hook' execution failed: extension 'inner-extension' error: inner failure"
    );
    assert_eq!(
        nested_external_diagnostic
            .matches("hook 'test.hook' execution failed:")
            .count(),
        1
    );
    assert_eq!(
        nested_external_diagnostic
            .matches("extension 'inner-extension' error:")
            .count(),
        1
    );

    let io_nested = CoreError::Io(io::Error::new(
        io::ErrorKind::Other,
        CoreError::Checkpoint("inner io failure".to_string()),
    ));
    assert_eq!(io_nested.to_string(), "inner io failure");
    assert_eq!(
        io_nested.diagnostic().to_string(),
        "I/O error: checkpoint error: inner io failure"
    );
    let hook_over_io_nested = CoreError::HookExecutionFailed {
        hook: "io.hook".to_string(),
        source: Box::new(CoreError::Io(io::Error::new(
            io::ErrorKind::Other,
            CoreError::External {
                extension: "inner-extension".to_string(),
                message: "inner io external".to_string(),
            },
        ))),
    };
    assert_eq!(
        hook_over_io_nested.diagnostic().to_string(),
        "hook 'io.hook' execution failed: I/O error: extension 'inner-extension' error: inner io external"
    );
}
