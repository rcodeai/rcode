//! UTF-8-safe output truncation applied by the batch executor.
//!
//! Spec: TOOL-API-03

/// Largest UTF-8 boundary at or below `max_bytes`.
pub(crate) fn floor_char_boundary(text: &str, max_bytes: usize) -> usize {
    if max_bytes >= text.len() {
        return text.len();
    }
    let mut boundary = max_bytes;
    while boundary > 0 && !text.is_char_boundary(boundary) {
        boundary -= 1;
    }
    boundary
}

/// Truncates output to at most `max_chars` Unicode scalar values.
///
/// Spec: TOOL-API-03
pub(crate) fn truncate(mut output: String, max_chars: usize) -> (String, bool) {
    let boundary = crate::char_prefix(&output, max_chars).len();
    let truncated = boundary < output.len();
    output.truncate(boundary);
    (output, truncated)
}

/// Prepends a reference line within the scalar output budget.
///
/// Spec: PROTO-API-16, TOOL-API-03
pub(crate) fn prefix_within_budget(
    output: &mut String,
    prefix: &str,
    max_chars: usize,
) -> bool {
    let header_len = prefix.chars().count().saturating_add(1);
    if header_len > max_chars {
        let bounded = crate::char_prefix(prefix, max_chars);
        output.clear();
        output.push_str(bounded);
        return true;
    }
    let boundary = crate::char_prefix(output, max_chars - header_len).len();
    let clipped = boundary < output.len();
    output.truncate(boundary);
    output.reserve(prefix.len() + 1);
    output.insert_str(0, "\n");
    output.insert_str(0, prefix);
    clipped
}

/// Applies the effective output cap to a tool result and preserves an earlier `truncated` flag.
///
/// Spec: TOOL-API-03
pub(crate) fn cap_result(
    mut result: rcode_protocol::ToolCallResult,
    max_chars: usize,
) -> rcode_protocol::ToolCallResult {
    let output = std::mem::take(&mut result.output);
    let (output, truncated) = truncate(output, max_chars);
    result.output = output;
    result.truncated |= truncated;
    result
}

#[cfg(test)]
mod tests {
    use super::{prefix_within_budget, truncate};

    #[test]
    fn scalar_limit_preserves_unicode_and_exact_boundary() {
        let text = "é😀e\u{301}";
        assert_eq!(truncate(text.to_string(), 4), (text.to_string(), false));
        assert_eq!(truncate(text.to_string(), 3), ("é😀e".to_string(), true));
        assert_eq!(truncate(text.to_string(), 0), (String::new(), true));
    }

    #[test]
    fn prefix_and_body_share_scalar_budget() {
        let mut body = "😀éx".to_string();
        assert!(prefix_within_budget(&mut body, "é", 4));
        assert_eq!(body, "é\n😀é");
        let mut body = "x".to_string();
        assert!(prefix_within_budget(&mut body, "😀é", 1));
        assert_eq!(body, "😀");
    }
}
