//! UTF-8-safe output truncation applied by the batch executor.
//!
//! Spec: TOOL-API-03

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
    let mut boundary = max_bytes;
    while boundary > 0 && !output.is_char_boundary(boundary) {
        boundary -= 1;
    }
    output.truncate(boundary);
    (output, true)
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
