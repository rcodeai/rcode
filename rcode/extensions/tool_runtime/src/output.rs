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

/// Truncates `output` to at most `max_bytes` without splitting a UTF-8 code point.
///
/// Returns the (possibly truncated) text and whether any bytes were removed. The string is
/// mutated in place so a large tool output is not copied.
///
/// Spec: TOOL-API-03
pub(crate) fn truncate(mut output: String, max_bytes: usize) -> (String, bool) {
    if output.len() <= max_bytes {
        return (output, false);
    }
    let boundary = floor_char_boundary(&output, max_bytes);
    output.truncate(boundary);
    (output, true)
}

/// Prepends `prefix` as a leading line inside `max_bytes`, trimming the body tail if needed.
///
/// Returns whether the body was clipped. A prefix that cannot fit is itself bounded so the
/// reference never exceeds the output ceiling.
///
/// Spec: PROTO-API-16, TOOL-API-03
pub(crate) fn prefix_within_budget(
    output: &mut String,
    prefix: &str,
    max_bytes: usize,
) -> bool {
    let header_len = prefix.len().saturating_add(1);
    if header_len > max_bytes {
        let boundary = floor_char_boundary(prefix, max_bytes);
        output.clear();
        output.push_str(&prefix[..boundary]);
        return true;
    }
    let body_budget = max_bytes - header_len;
    let clipped = if output.len() > body_budget {
        let boundary = floor_char_boundary(output, body_budget);
        output.truncate(boundary);
        true
    } else {
        false
    };
    output.reserve(header_len);
    output.insert_str(0, "\n");
    output.insert_str(0, prefix);
    clipped
}

/// Applies the effective output cap to a tool result and preserves an earlier `truncated` flag.
///
/// Spec: TOOL-API-03
pub(crate) fn cap_result(
    mut result: rcode_protocol::ToolCallResult,
    max_bytes: usize,
) -> rcode_protocol::ToolCallResult {
    let output = std::mem::take(&mut result.output);
    let (output, truncated) = truncate(output, max_bytes);
    result.output = output;
    result.truncated |= truncated;
    result
}
