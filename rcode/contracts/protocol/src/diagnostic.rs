//! Pure upstream credential diagnostic projection (`PROTO-API-05`).

use std::collections::BTreeSet;
use std::fmt::Write as _;

const MAX_MESSAGE_BYTES: usize = 65_536;
const MAX_SECRETS: usize = 64;
const MAX_SECRETS_TOTAL_BYTES: usize = 32_768;
const MAX_PATTERNS: usize = 512;
const MAX_WORK: u64 = 64 * 1024 * 1024;
const REDACTED: &str = "[REDACTED]";

const SENSITIVE_KEYS: &[&str] = &[
    "api_key",
    "api-key",
    "apikey",
    "x-api-key",
    "authorization",
    "access_token",
    "access-token",
    "refresh_token",
    "refresh-token",
    "client_secret",
    "client-secret",
    "password",
    "secret",
    "credential",
    "credentials",
    "token",
];

/// Redact credentials and their reversible encodings from an upstream error message.
///
/// Returns `None` when an input or work budget is exceeded, a quoted credential is
/// unterminated, or the fully rendered inert output exceeds `max_bytes`. Never returns
/// a truncated prefix.
pub fn redact_upstream_diagnostic(
    message: &str,
    secrets: &[&str],
    max_bytes: usize,
) -> Option<String> {
    if message.trim().is_empty() || message.len() > MAX_MESSAGE_BYTES || secrets.len() > MAX_SECRETS {
        return None;
    }
    if secrets.iter().map(|s| s.len()).sum::<usize>() > MAX_SECRETS_TOTAL_BYTES {
        return None;
    }

    let mut pattern_set = BTreeSet::new();
    for secret in secrets {
        if secret.is_empty() {
            continue;
        }
        for pattern in secret_patterns(secret.as_bytes()) {
            pattern_set.insert(pattern);
        }
    }
    if pattern_set.len() > MAX_PATTERNS {
        return None;
    }
    let patterns: Vec<Vec<u8>> = pattern_set.into_iter().collect();

    let input = message.as_bytes();
    let mut spans: Vec<(usize, usize)> = Vec::new();
    let mut work: u64 = 0;
    for i in 0..input.len() {
        for pattern in &patterns {
            if i + pattern.len() > input.len() {
                continue;
            }
            let mut matched = true;
            for (offset, &expected) in pattern.iter().enumerate() {
                work += 1;
                if work > MAX_WORK {
                    return None;
                }
                if input[i + offset] != expected {
                    matched = false;
                    break;
                }
            }
            if matched {
                spans.push((i, i + pattern.len()));
            }
        }
    }

    // Percent escapes may encode even unreserved bytes, and hex digits may use
    // either case independently. Match those forms without enumerating the
    // exponentially many possible spellings of each secret.
    for secret in secrets.iter().filter(|secret| !secret.is_empty()) {
        for start in 0..input.len() {
            let first = secret.as_bytes()[0];
            if input[start] != first && input[start] != b'%' && !(first == b' ' && input[start] == b'+') {
                continue;
            }
            let mut positions = vec![start];
            for &expected in secret.as_bytes() {
                let mut next = Vec::new();
                for pos in positions {
                    if pos >= input.len() {
                        continue;
                    }
                    work += 1;
                    if work > MAX_WORK {
                        return None;
                    }
                    if input[pos] == expected || (expected == b' ' && input[pos] == b'+') {
                        next.push(pos + 1);
                    }
                    if input[pos] == b'%' && pos + 2 < input.len() {
                        work += 2;
                        if work > MAX_WORK {
                            return None;
                        }
                        if hex_value(input[pos + 1]).zip(hex_value(input[pos + 2]))
                            == Some((expected >> 4, expected & 0x0f))
                        {
                            next.push(pos + 3);
                        }
                    }
                }
                if next.is_empty() {
                    positions = next;
                    break;
                }
                next.sort_unstable();
                next.dedup();
                positions = next;
            }
            spans.extend(positions.into_iter().map(|end| (start, end)));
        }
    }

    spans.extend(inline_spans(input)?);
    if spans.is_empty() {
        // Still run inert escaping below even when nothing was redacted.
    }
    spans.sort_unstable_by_key(|&(start, end)| (start, end));
    let mut merged: Vec<(usize, usize)> = Vec::with_capacity(spans.len());
    for (start, end) in spans {
        if start >= end {
            continue;
        }
        if let Some(last) = merged.last_mut() {
            if start <= last.1 {
                last.1 = last.1.max(end);
                continue;
            }
        }
        merged.push((start, end));
    }

    let mut output = String::with_capacity(message.len().min(max_bytes));
    let mut cursor = 0;
    for (start, end) in merged {
        push_inert(&mut output, &message[cursor..start]);
        output.push_str(REDACTED);
        cursor = end;
    }
    push_inert(&mut output, &message[cursor..]);
    if output.len() > max_bytes {
        return None;
    }
    Some(output)
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn secret_patterns(secret: &[u8]) -> Vec<Vec<u8>> {
    let mut out = vec![secret.to_vec()];
    for table in [STD_B64, URL_B64] {
        out.push(base64_encode(secret, &table, true).into_bytes());
        out.push(base64_encode(secret, &table, false).into_bytes());
    }
    out.push(percent_encode(secret, false, false).into_bytes());
    out.push(percent_encode(secret, true, false).into_bytes());
    out.push(percent_encode(secret, false, true).into_bytes());
    out.push(percent_encode(secret, true, true).into_bytes());
    out.push(hex_encode(secret, false).into_bytes());
    out.push(hex_encode(secret, true).into_bytes());
    out
}

const STD_B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
const URL_B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

fn base64_encode(bytes: &[u8], table: &[u8; 64], padded: bool) -> String {
    let mut out = String::with_capacity((bytes.len() + 2) / 3 * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = chunk.get(1).copied().unwrap_or(0) as u32;
        let b2 = chunk.get(2).copied().unwrap_or(0) as u32;
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(table[((triple >> 18) & 0x3f) as usize] as char);
        out.push(table[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() >= 2 {
            out.push(table[((triple >> 6) & 0x3f) as usize] as char);
        } else if padded {
            out.push('=');
        }
        if chunk.len() == 3 {
            out.push(table[(triple & 0x3f) as usize] as char);
        } else if padded {
            out.push('=');
        }
    }
    out
}

fn percent_encode(bytes: &[u8], lower_hex: bool, form: bool) -> String {
    let hex = if lower_hex { b"0123456789abcdef" } else { b"0123456789ABCDEF" };
    let mut out = String::with_capacity(bytes.len() * 3);
    for &b in bytes {
        let unreserved = b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~');
        if unreserved {
            out.push(b as char);
        } else if form && b == b' ' {
            out.push('+');
        } else {
            out.push('%');
            out.push(hex[(b >> 4) as usize] as char);
            out.push(hex[(b & 0x0f) as usize] as char);
        }
    }
    out
}

fn hex_encode(bytes: &[u8], upper: bool) -> String {
    let hex = if upper { b"0123456789ABCDEF" } else { b"0123456789abcdef" };
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(hex[(b >> 4) as usize] as char);
        out.push(hex[(b & 0x0f) as usize] as char);
    }
    out
}

fn inline_spans(input: &[u8]) -> Option<Vec<(usize, usize)>> {
    let mut spans = Vec::new();

    // (a) URL userinfo between an ASCII scheme's `://` and the first authority `@`.
    let mut pos = 0;
    while pos + 3 <= input.len() {
        if input[pos] != b':' || input[pos + 1] != b'/' || input[pos + 2] != b'/' {
            pos += 1;
            continue;
        }
        let mut scheme_start = pos;
        while scheme_start > 0 && is_scheme_byte(input[scheme_start - 1]) {
            scheme_start -= 1;
        }
        let authority_start = pos + 3;
        if scheme_start < pos
            && input[scheme_start].is_ascii_alphabetic()
            && (scheme_start == 0 || !is_scheme_byte(input[scheme_start - 1]))
        {
            let mut cursor = authority_start;
            while cursor < input.len() {
                let b = input[cursor];
                if b == b'@' {
                    if cursor > authority_start {
                        spans.push((authority_start, cursor));
                    }
                    break;
                }
                if matches!(b, b'/' | b'?' | b'#') || b.is_ascii_whitespace() {
                    break;
                }
                cursor += 1;
            }
        }
        pos += 3;
    }

    // (b) Sensitive inline assignments and Authorization Bearer values.
    for start in 0..input.len() {
        if start > 0 {
            let prev = input[start - 1];
            if prev.is_ascii_alphanumeric() || prev == b'_' || prev == b'-' {
                continue;
            }
        }
        for &key in SENSITIVE_KEYS {
            let key_bytes = key.as_bytes();
            let key_end = start + key_bytes.len();
            if key_end > input.len() || !input[start..key_end].eq_ignore_ascii_case(key_bytes) {
                continue;
            }
            let mut cursor = key_end;
            if cursor < input.len() && matches!(input[cursor], b'"' | b'\'') {
                cursor += 1;
            }
            while cursor < input.len() && matches!(input[cursor], b' ' | b'\t') {
                cursor += 1;
            }
            if cursor >= input.len() || !matches!(input[cursor], b'=' | b':') {
                continue;
            }
            cursor += 1;
            while cursor < input.len() && matches!(input[cursor], b' ' | b'\t') {
                cursor += 1;
            }
            if cursor < input.len() && matches!(input[cursor], b'"' | b'\'') {
                let quote = input[cursor];
                let value_start = cursor + 1;
                let mut scan = value_start;
                let close = loop {
                    if scan >= input.len() {
                        return None;
                    }
                    if input[scan] == b'\\' {
                        scan += 2;
                        continue;
                    }
                    if input[scan] == quote {
                        break scan;
                    }
                    scan += 1;
                };
                spans.push((value_start, close));
            } else {
                let value_start = cursor;
                let mut scan = cursor;
                while scan < input.len() && !is_unquoted_delim(input[scan]) {
                    scan += 1;
                }
                if key == "authorization"
                    && input[value_start..scan].eq_ignore_ascii_case(b"Bearer")
                    && scan < input.len()
                    && matches!(input[scan], b' ' | b'\t')
                {
                    while scan < input.len() && matches!(input[scan], b' ' | b'\t') {
                        scan += 1;
                    }
                    while scan < input.len() && !is_unquoted_delim(input[scan]) {
                        scan += 1;
                    }
                }
                if scan > value_start {
                    spans.push((value_start, scan));
                }
            }
        }
    }
    Some(spans)
}

fn is_scheme_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.')
}

fn is_unquoted_delim(b: u8) -> bool {
    b.is_ascii_whitespace() || matches!(b, b',' | b';' | b'}' | b']' | b'&')
}

fn push_inert(out: &mut String, text: &str) {
    for ch in text.chars() {
        match ch {
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            _ if ch.is_control() || is_invisible_format(ch) => {
                let _ = write!(out, "\\u{{{:04x}}}", ch as u32);
            }
            _ => out.push(ch),
        }
    }
}

fn is_invisible_format(ch: char) -> bool {
    matches!(
        ch as u32,
        0x00AD
            | 0x034F
            | 0x061C
            | 0x06DD
            | 0x070F
            | 0x0890..=0x0891
            | 0x08E2
            | 0x115F..=0x1160
            | 0x17B4..=0x17B5
            | 0x180B..=0x180F
            | 0x200B..=0x200F
            | 0x2028..=0x202E
            | 0x2060..=0x206F
            | 0xFEFF
            | 0xFFF9..=0xFFFB
            | 0x110BD
            | 0x110CD
            | 0x13430..=0x1343F
            | 0x1BCA0..=0x1BCA3
            | 0x1D173..=0x1D17A
            | 0xE0001
            | 0xE0020..=0xE007F
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_verbatim_short_and_encoded_secrets() {
        let secret = "k9 s+cret";
        let bytes = secret.as_bytes();
        let std_pad = base64_encode(bytes, &STD_B64, true);
        let std_raw = base64_encode(bytes, &STD_B64, false);
        let url_pad = base64_encode(bytes, &URL_B64, true);
        let url_raw = base64_encode(bytes, &URL_B64, false);
        let pct_upper = percent_encode(bytes, false, false);
        let pct_lower = percent_encode(bytes, true, false);
        let pct_form = percent_encode(bytes, false, true);
        let hex_low = hex_encode(bytes, false);
        let hex_up = hex_encode(bytes, true);

        let message = format!(
            "{secret} | {std_pad} | {std_raw} | {url_pad} | {url_raw} | {pct_upper} | {pct_lower} | {pct_form} | {hex_low} | {hex_up}"
        );
        let out = redact_upstream_diagnostic(&message, &[secret], 8192).unwrap();
        assert!(!out.contains("s+cret"));
        assert!(!out.contains(&hex_low));
        assert!(out.split(" | ").all(|part| part == REDACTED), "{out}");

        // Short credentials have no minimum-length exemption.
        let short = redact_upstream_diagnostic("echo xy and xy", &["xy"], 8192).unwrap();
        assert_eq!(short, "echo [REDACTED] and [REDACTED]");
        // Empty secrets are ignored; adjacent spans merge into one marker.
        let merged = redact_upstream_diagnostic("secret=k9", &["", "k9"], 8192).unwrap();
        assert_eq!(merged, "secret=[REDACTED]");
    }

    #[test]
    fn redacts_fully_and_partially_percent_encoded_secrets() {
        let message = "model=m request=req-1 https://example.test/v1?q=ok \
            full=%73%6B%2d%6C%6f%6F%70%62%61%63%6B \
            partial=sk%2Dlo%6fp%62ack unchanged=%73%6B%2dother";
        assert_eq!(
            redact_upstream_diagnostic(message, &["sk-loopback"], 8192),
            Some("model=m request=req-1 https://example.test/v1?q=ok \
                full=[REDACTED] partial=[REDACTED] unchanged=%73%6B%2dother".into())
        );
        assert_eq!(
            redact_upstream_diagnostic("value=%25%7A", &["%25z"], 8192),
            Some("value=[REDACTED]".into())
        );
    }

    #[test]
    fn redacts_inline_userinfo_assignments_and_bearer_without_secrets() {
        let msg = "GET https://user:pw@example.com/v1/models?token=abc123&ok=1 \
                   api_key = \"sk-live-1\" Authorization: Bearer tok-xyz password:'pw2'";
        let out = redact_upstream_diagnostic(msg, &[], 8192).unwrap();
        assert_eq!(
            out,
            "GET https://[REDACTED]@example.com/v1/models?token=[REDACTED]&ok=1 \
             api_key = \"[REDACTED]\" Authorization: [REDACTED] password:'[REDACTED]'"
        );

        // Escaped quote stays inside the quoted value; non-sensitive keys are untouched.
        let quoted = redact_upstream_diagnostic(r#"secret="a\"b" model=gpt-5"#, &[], 8192).unwrap();
        assert_eq!(quoted, r#"secret="[REDACTED]" model=gpt-5"#);
        let spaced = "Authorization:\tBearer  \tsecret-value request_id=req-1";
        assert_eq!(
            redact_upstream_diagnostic(spaced, &[], 8192),
            Some("Authorization:\\t[REDACTED] request_id=req-1".into())
        );
    }

    #[test]
    fn fails_closed_on_unterminated_quote_budgets_and_output_cap() {
        assert_eq!(
            redact_upstream_diagnostic(r#"token="unterminated"#, &[], 8192),
            None
        );
        assert_eq!(redact_upstream_diagnostic(" \t\n", &[], 8192), None);
        assert_eq!(redact_upstream_diagnostic("abc", &[], 2), None);
        assert_eq!(redact_upstream_diagnostic("abc", &[], 3), Some("abc".into()));
        let big = "x".repeat(MAX_MESSAGE_BYTES + 1);
        assert_eq!(redact_upstream_diagnostic(&big, &[], 8192), None);
        let many = vec!["s"; MAX_SECRETS + 1];
        assert_eq!(redact_upstream_diagnostic("x", &many, 8192), None);
        let wide_secret = "z".repeat(MAX_SECRETS_TOTAL_BYTES + 1);
        assert_eq!(redact_upstream_diagnostic("x", &[&wide_secret], 8192), None);

        // Over 512 deduplicated patterns triggers the pattern-count budget.
        let secrets: Vec<String> = (0..60).map(|i| format!("\u{ffff} +{i:02}")).collect();
        let refs: Vec<&str> = secrets.iter().map(String::as_str).collect();
        assert_eq!(redact_upstream_diagnostic("x", &refs, 8192), None);
    }

    #[test]
    fn escapes_controls_and_preserves_ordinary_diagnostics() {
        let input = "model=kimi-k3 request_id=req-123 trace=tr-9 path=/tmp/a \n\r\t\x1b\u{200b}\u{00ad}";
        let out = redact_upstream_diagnostic(input, &[], 8192).unwrap();
        assert_eq!(
            out,
            "model=kimi-k3 request_id=req-123 trace=tr-9 path=/tmp/a \\n\\r\\t\\u{001b}\\u{200b}\\u{00ad}"
        );
        assert!(!out.chars().any(|c| c.is_control()));
    }
}
