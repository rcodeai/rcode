//! Validation of Rust identifiers and `[package.metadata.rcode]` entry paths.
//!
//! Spec: `BLD-API-01`, `BLD-INV-04`.

const KEYWORDS: &[&str] = &[
    "as", "break", "const", "continue", "crate", "else", "enum", "extern", "false", "fn", "for",
    "if", "impl", "in", "let", "loop", "match", "mod", "move", "mut", "pub", "ref", "return",
    "self", "Self", "static", "struct", "super", "trait", "true", "type", "unsafe", "use",
    "where", "while", "async", "await", "dyn", "abstract", "become", "box", "do", "final", "macro",
    "override", "priv", "typeof", "unsized", "virtual", "yield", "try",
];

/// Validates a `::`-separated Rust path made only of identifiers, as expected
/// for `[package.metadata.rcode] entry` (`BLD-API-01`, `BLD-INV-04`).
pub(crate) fn entry_path_error(path: &str) -> Option<String> {
    if path.is_empty() {
        return Some("the entry path must not be empty".to_owned());
    }

    for segment in path.split("::") {
        if let Some(reason) = identifier_error(segment) {
            return Some(format!("path segment '{segment}' {reason}"));
        }
    }

    None
}

/// Validates a single Rust identifier (raw identifiers are accepted), returning
/// a human-readable reason when it is invalid.
pub(crate) fn identifier_error(identifier: &str) -> Option<String> {
    if identifier.is_empty() {
        return Some("must not be empty".to_owned());
    }

    let is_raw = identifier.starts_with("r#");
    let bare = identifier.strip_prefix("r#").unwrap_or(identifier);
    if bare.is_empty() {
        return Some("is missing an identifier after 'r#'".to_owned());
    }
    if bare == "_" {
        return Some("cannot use '_' as an identifier".to_owned());
    }

    let mut characters = bare.chars();
    let first = characters.next().expect("`bare` is non-empty");
    if first != '_' && !first.is_alphabetic() {
        return Some("must start with a letter or underscore".to_owned());
    }
    if !characters.all(|character| character == '_' || character.is_alphanumeric()) {
        return Some("contains characters that are not valid in a Rust identifier".to_owned());
    }
    if is_raw {
        if matches!(bare, "crate" | "self" | "super" | "Self") {
            return Some(format!("'{identifier}' cannot be a raw identifier"));
        }
    } else if KEYWORDS.contains(&bare) {
        return Some(format!("'{identifier}' is a reserved Rust keyword"));
    }

    None
}

#[cfg(test)]
mod tests {
    use super::{entry_path_error, identifier_error};

    #[test]
    fn accepts_plain_and_nested_entry_paths() {
        assert_eq!(entry_path_error("create_extension"), None);
        assert_eq!(entry_path_error("factories::create"), None);
        assert_eq!(entry_path_error("r#type::create"), None);
    }

    #[test]
    fn rejects_malformed_entry_paths() {
        for invalid in [
            "",
            "not a path",
            "factories::",
            "::create",
            "3create",
            "create()",
            "a::b::c-d",
            "fn",
            "factory::self",
            "_",
        ] {
            assert!(
                entry_path_error(invalid).is_some(),
                "expected '{invalid}' to be rejected"
            );
        }
    }

    #[test]
    fn rejects_raw_reserved_identifiers() {
        assert!(identifier_error("r#self").is_some());
        assert!(identifier_error("r#crate").is_some());
        assert!(identifier_error("r#type").is_none());
    }
}
