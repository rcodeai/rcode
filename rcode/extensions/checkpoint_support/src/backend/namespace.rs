//! Validated single-segment checkpoint namespace.
//!
//! Spec: CSP-API-03

use rcode_core::{CoreError, CoreResult};

/// Validated single path segment identifying one checkpoint namespace.
///
/// Spec: CSP-API-03
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointNamespace(String);

impl CheckpointNamespace {
    /// Rejects empty, `.`/`..`, separators, NUL, unsafe characters, and Windows-reserved names.
    pub fn new(value: impl Into<String>) -> CoreResult<Self> {
        let value = value.into();
        if !is_valid_segment(&value) {
            return Err(CoreError::Config(
                "checkpoint namespace must be a single path-safe segment".to_string(),
            ));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn is_valid_segment(value: &str) -> bool {
    if value.is_empty() || value == "." || value == ".." {
        return false;
    }
    if !value
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
    {
        return false;
    }
    !is_windows_reserved(value)
}

fn is_windows_reserved(value: &str) -> bool {
    let upper = value.to_ascii_uppercase();
    let stem = upper.split('.').next().unwrap_or_default();
    if matches!(stem, "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$") {
        return true;
    }
    let bytes = stem.as_bytes();
    bytes.len() == 4
        && (stem.starts_with("COM") || stem.starts_with("LPT"))
        && matches!(bytes[3], b'1'..=b'9')
}
