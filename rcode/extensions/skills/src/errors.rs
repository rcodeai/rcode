//! Fixed value-free two-line diagnostics for skill VFS/provider failures (`SKL-API-04`).

use rcode_core::CoreError;

pub(crate) const UNKNOWN_ROUTE_REASON: &str = "skill virtual file route is not supported";
pub(crate) const UNKNOWN_ROUTE_REMEDIATION: &str =
    "Use skill://index, skill://skills/<id>/meta.json, skill://skills/<id>/SKILL.md, or skill://skills/<id>/files/<rel>.";
pub(crate) const MALFORMED_REASON: &str =
    "skill virtual file path is invalid or escapes containment";
pub(crate) const MALFORMED_REMEDIATION: &str =
    "Use a lowercase skill id and relative slash-separated segments without .., backslashes, percent escapes, or control characters.";
pub(crate) const READ_ONLY_REASON: &str = "skill virtual file routes are read-only";
pub(crate) const READ_ONLY_REMEDIATION: &str =
    "Use Read with skill://index or skill://skills/<id>/...; writes, edits, deletes, and moves are not supported.";
pub(crate) const UNAVAILABLE_REASON: &str = "skill resource is unavailable";
pub(crate) const UNAVAILABLE_REMEDIATION: &str =
    "Check skill://index for trusted, enabled, in-scope skills; ensure ambiguous IDs, resources_dir, and trusted_roots rules are resolved.";
pub(crate) const LIMIT_REASON: &str = "skill content exceeds configured size limit";
pub(crate) const LIMIT_REMEDIATION: &str =
    "Increase skills.max_body_chars or skills.max_description_chars, or reduce the content size.";

pub(crate) fn two_line(reason: &'static str, remediation: &'static str) -> CoreError {
    CoreError::External {
        extension: "skills".to_string(),
        message: format!("{reason}\n{remediation}"),
    }
}

pub(crate) fn unknown_route_error() -> CoreError {
    two_line(UNKNOWN_ROUTE_REASON, UNKNOWN_ROUTE_REMEDIATION)
}

pub(crate) fn malformed_path_error() -> CoreError {
    two_line(MALFORMED_REASON, MALFORMED_REMEDIATION)
}

pub(crate) fn read_only_error() -> CoreError {
    two_line(READ_ONLY_REASON, READ_ONLY_REMEDIATION)
}

pub(crate) fn unavailable_error() -> CoreError {
    two_line(UNAVAILABLE_REASON, UNAVAILABLE_REMEDIATION)
}

pub(crate) fn limit_error() -> CoreError {
    two_line(LIMIT_REASON, LIMIT_REMEDIATION)
}

pub(crate) fn activation_denied_error() -> CoreError {
    CoreError::External {
        extension: "skills".to_string(),
        message: "skill activation is unavailable or denied".to_string(),
    }
}
