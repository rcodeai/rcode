use super::AuthStyle;
use reqwest::{header::HeaderMap, Url};
use rcode_core::Scope;
use rcode_protocol::LlmRequest;
use secrecy::{ExposeSecret, SecretString};
use serde_json::Value;
use std::collections::HashSet;
use std::fmt::Write as _;
use tokio::time::Instant;

const ERROR_BODY_LIMIT: usize = 8 * 1024;
const MAX_DIAGNOSTIC_INPUT_BYTES: usize = 128 * 1024;
const MAX_REDACTION_PATTERN_BYTES: usize = 256 * 1024;
const MAX_REDACTION_SOURCES: usize = 512;
const MAX_REDACTION_PATTERNS: usize = 2_048;
const MAX_REDACTION_NODES: usize = 4_096;
const MAX_REDACTION_DEPTH: usize = 64;
const MAX_REDACTION_MATCHES: usize = 4_096;
const MAX_REDACTION_WORK: usize = 32 * 1024 * 1024;
const MAX_HEADER_VALUES: usize = 128;
const MAX_REDACTION_HEX_PATTERNS: usize = 512;
const MIN_REQUEST_LITERAL_BYTES: usize = 8;
const REDACTED: &str = "[REDACTED]";

#[derive(Debug)]
pub(super) enum RedactionFailure {
    Cancelled,
    Incomplete,
}

struct DiagnosticWork<'a> {
    scope: &'a Scope,
    deadline: Instant,
    work: usize,
    input_bytes: usize,
    nodes: usize,
}

impl<'a> DiagnosticWork<'a> {
    fn new(scope: &'a Scope, deadline: Instant) -> Self {
        Self {
            scope,
            deadline,
            work: 0,
            input_bytes: 0,
            nodes: 0,
        }
    }

    fn checkpoint(&mut self, units: usize) -> Result<(), RedactionFailure> {
        if self.scope.cancellation().is_cancelled() {
            return Err(RedactionFailure::Cancelled);
        }
        if Instant::now() >= self.deadline {
            return Err(RedactionFailure::Incomplete);
        }
        self.work = self.work.saturating_add(units);
        if self.work > MAX_REDACTION_WORK {
            return Err(RedactionFailure::Incomplete);
        }
        Ok(())
    }

    fn inspect_input(&mut self, bytes: usize) -> Result<(), RedactionFailure> {
        self.input_bytes = self.input_bytes.saturating_add(bytes);
        if self.input_bytes > MAX_DIAGNOSTIC_INPUT_BYTES {
            return Err(RedactionFailure::Incomplete);
        }
        self.checkpoint(bytes)
    }

    fn visit_node(&mut self, depth: usize) -> Result<(), RedactionFailure> {
        self.nodes = self.nodes.saturating_add(1);
        if self.nodes > MAX_REDACTION_NODES || depth > MAX_REDACTION_DEPTH {
            return Err(RedactionFailure::Incomplete);
        }
        self.checkpoint(1)
    }
}

#[derive(Default)]
struct RedactionPatterns {
    patterns: HashSet<String>,
    hex_patterns: HashSet<String>,
    sources: HashSet<String>,
    pattern_bytes: usize,
    source_bytes: usize,
}

impl RedactionPatterns {
    fn add_source(
        &mut self,
        value: &str,
        work: &mut DiagnosticWork<'_>,
    ) -> Result<(), RedactionFailure> {
        if value.is_empty() {
            return Ok(());
        }
        work.checkpoint(1)?;
        if value.len() > ERROR_BODY_LIMIT {
            return Err(RedactionFailure::Incomplete);
        }
        if self.sources.contains(value) {
            return Ok(());
        }
        if self.sources.len() >= MAX_REDACTION_SOURCES {
            return Err(RedactionFailure::Incomplete);
        }
        self.source_bytes = self.source_bytes.saturating_add(value.len());
        if self.source_bytes > MAX_DIAGNOSTIC_INPUT_BYTES {
            return Err(RedactionFailure::Incomplete);
        }
        self.sources.insert(value.to_owned());

        self.add_pattern(value, work)?;
        let normalized = remove_format_chars(value, work)?;
        self.add_encoding_family(value, work)?;
        if let Some(normalized) = normalized {
            self.add_pattern(&normalized, work)?;
            self.add_encoding_family(&normalized, work)?;
        }
        Ok(())
    }

    fn add_pattern(
        &mut self,
        value: &str,
        work: &mut DiagnosticWork<'_>,
    ) -> Result<(), RedactionFailure> {
        if value.is_empty() || value.len() > ERROR_BODY_LIMIT {
            return Ok(());
        }
        work.checkpoint(1)?;
        if self.patterns.contains(value) {
            return Ok(());
        }
        if self.patterns.len() >= MAX_REDACTION_PATTERNS {
            return Err(RedactionFailure::Incomplete);
        }
        self.pattern_bytes = self.pattern_bytes.saturating_add(value.len());
        if self.pattern_bytes > MAX_REDACTION_PATTERN_BYTES {
            return Err(RedactionFailure::Incomplete);
        }
        self.patterns.insert(value.to_owned());
        Ok(())
    }
    fn add_hex_pattern(
        &mut self,
        value: &str,
        work: &mut DiagnosticWork<'_>,
    ) -> Result<(), RedactionFailure> {
        self.add_pattern(value, work)?;
        if value.len() >= 8 && !self.hex_patterns.contains(value) {
            if self.hex_patterns.len() >= MAX_REDACTION_HEX_PATTERNS {
                return Err(RedactionFailure::Incomplete);
            }
            self.hex_patterns.insert(value.to_owned());
        }
        Ok(())
    }

    fn add_encoding_family(
        &mut self,
        value: &str,
        work: &mut DiagnosticWork<'_>,
    ) -> Result<(), RedactionFailure> {
        let bytes = value.as_bytes();
        if bytes.is_empty() || value.len() > ERROR_BODY_LIMIT {
            return Ok(());
        }

        let unpadded_base64_len = (bytes.len() / 3) * 4
            + match bytes.len() % 3 {
                0 => 0,
                1 => 2,
                _ => 3,
            };
        if unpadded_base64_len <= ERROR_BODY_LIMIT {
            let standard = encode_base64(bytes, false, work)?;
            let url_safe = encode_base64(bytes, true, work)?;
            self.add_pattern(&standard, work)?;
            self.add_pattern(standard.trim_end_matches('='), work)?;
            self.add_pattern(&url_safe, work)?;
            self.add_pattern(url_safe.trim_end_matches('='), work)?;
        }

        if bytes.len() <= ERROR_BODY_LIMIT / 2 {
            let mut lowercase_hex = String::with_capacity(bytes.len() * 2);
            for (index, byte) in bytes.iter().enumerate() {
                if index % 64 == 0 {
                    work.checkpoint(64)?;
                }
                write!(&mut lowercase_hex, "{byte:02x}").expect("writing to String");
            }
            self.add_hex_pattern(&lowercase_hex, work)?;
            self.add_pattern(&lowercase_hex.to_ascii_uppercase(), work)?;
        }

        let mut percent_len = 0usize;
        let mut form_len = 0usize;
        for (index, byte) in bytes.iter().enumerate() {
            if index % 64 == 0 {
                work.checkpoint(64)?;
            }
            percent_len = percent_len.saturating_add(3);
            form_len = form_len.saturating_add(if *byte == b' ' {
                1
            } else if is_form_safe(*byte) {
                1
            } else {
                3
            });
        }
        if percent_len <= ERROR_BODY_LIMIT {
            let uppercase = percent_encode(bytes, PercentMode::All, false, work)?;
            let lowercase = percent_encode(bytes, PercentMode::All, true, work)?;
            self.add_pattern(&uppercase, work)?;
            self.add_pattern(&lowercase, work)?;
        }
        if form_len <= ERROR_BODY_LIMIT {
            let uppercase = percent_encode(bytes, PercentMode::Form, false, work)?;
            let lowercase = percent_encode(bytes, PercentMode::Form, true, work)?;
            self.add_pattern(&uppercase, work)?;
            self.add_pattern(&lowercase, work)?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum PercentMode {
    All,
    Form,
}

pub(super) fn redact_openai_error_message(
    message: &str,
    request: &LlmRequest,
    request_body: &Value,
    upstream_body: &Value,
    credential: Option<&SecretString>,
    env_name: Option<&str>,
    request_headers: &HeaderMap,
    response_header_values: Option<&[String]>,
    auth: AuthStyle,
    endpoint: &Url,
    scope: &Scope,
    deadline: Instant,
) -> Result<Option<String>, RedactionFailure> {
    let mut work = DiagnosticWork::new(scope, deadline);
    work.checkpoint(0)?;
    if message.trim().is_empty() || response_header_values.is_none() {
        return Ok(None);
    }

    let mut candidates = RedactionPatterns::default();
    if let Some(credential) = credential {
        let key = credential.expose_secret();
        candidates.add_source(key, &mut work)?;
        let trimmed_key = key.trim_matches(|ch| ch == ' ' || ch == '\t');
        if trimmed_key != key {
            candidates.add_source(trimmed_key, &mut work)?;
        }
        match auth {
            AuthStyle::Bearer => {
                let mut authorization = String::with_capacity("Bearer ".len() + key.len());
                authorization.push_str("Bearer ");
                authorization.push_str(key);
                candidates.add_source(&authorization, &mut work)?;
            }
            AuthStyle::XApiKey => {}
        }
    }
    if let Some(env_name) = env_name {
        candidates.add_source(env_name, &mut work)?;
    }
    add_header_sources(request_headers, &mut candidates, &mut work)?;
    for value in response_header_values.expect("checked above") {
        add_header_text(value, &mut candidates, &mut work)?;
    }
    add_endpoint_sources(endpoint, &mut candidates, &mut work)?;
    add_json_sources(request_body, true, None, 0, &mut candidates, &mut work)?;
    for dialog in &request.messages {
        for value in dialog.extra.values() {
            add_json_sources(value, true, None, 0, &mut candidates, &mut work)?;
        }
    }
    add_json_sources(upstream_body, false, None, 0, &mut candidates, &mut work)?;

    let normalized = normalize_message(message, &mut work)?;
    let percent_decoded = decode_percent_message(&normalized, &mut work)?;
    let lowercase_hex = lowercase_hex_text(&normalized.text, &mut work)?;
    let percent_lowercase_hex = match &percent_decoded {
        Some(decoded) => lowercase_hex_text(&decoded.text, &mut work)?,
        None => None,
    };
    let mut spans = Vec::new();
    add_url_spans(&normalized, &mut spans, &mut work)?;
    if let Some(decoded) = &percent_decoded {
        add_url_spans(decoded, &mut spans, &mut work)?;
    }
    add_assignment_spans(&normalized, &mut spans, &mut work)?;
    if let Some(decoded) = &percent_decoded {
        add_assignment_spans(decoded, &mut spans, &mut work)?;
    }
    add_matches(
        &normalized.text,
        &normalized.offsets,
        &candidates.patterns,
        &mut spans,
        &mut work,
    )?;
    if let Some(decoded) = &percent_decoded {
        add_matches(
            &decoded.text,
            &decoded.offsets,
            &candidates.patterns,
            &mut spans,
            &mut work,
        )?;
    }
    if let Some(lowercase_hex) = &lowercase_hex {
        add_matches(
            lowercase_hex,
            &normalized.offsets,
            &candidates.hex_patterns,
            &mut spans,
            &mut work,
        )?;
    }
    if let (Some(decoded), Some(lowercase_hex)) = (&percent_decoded, &percent_lowercase_hex) {
        add_matches(
            lowercase_hex,
            &decoded.offsets,
            &candidates.hex_patterns,
            &mut spans,
            &mut work,
        )?;
    }

    if work.scope.cancellation().is_cancelled() {
        return Err(RedactionFailure::Cancelled);
    }
    if Instant::now() >= deadline {
        return Err(RedactionFailure::Incomplete);
    }
    let redacted = render_redacted(message, &mut spans, &mut work)?;
    if work.scope.cancellation().is_cancelled() {
        return Err(RedactionFailure::Cancelled);
    }
    if Instant::now() >= deadline {
        return Err(RedactionFailure::Incomplete);
    }
    Ok(Some(redacted))
}

fn add_header_sources(
    headers: &HeaderMap,
    candidates: &mut RedactionPatterns,
    work: &mut DiagnosticWork<'_>,
) -> Result<(), RedactionFailure> {
    let mut count = 0usize;
    let mut bytes = 0usize;
    for (name, value) in headers.iter() {
        count += 1;
        if count > MAX_HEADER_VALUES {
            return Err(RedactionFailure::Incomplete);
        }
        bytes = bytes.saturating_add(value.as_bytes().len());
        if bytes > MAX_DIAGNOSTIC_INPUT_BYTES {
            return Err(RedactionFailure::Incomplete);
        }
        let value = value
            .to_str()
            .map_err(|_| RedactionFailure::Incomplete)?;
        add_header_text(value, candidates, work)?;
        if name.as_str().eq_ignore_ascii_case("authorization") {
            add_authorization_credential(value, candidates, work)?;
        }
    }
    Ok(())
}

fn add_header_text(
    value: &str,
    candidates: &mut RedactionPatterns,
    work: &mut DiagnosticWork<'_>,
) -> Result<(), RedactionFailure> {
    work.inspect_input(value.len())?;
    candidates.add_source(value, work)?;
    let trimmed = value.trim_matches(|ch| ch == ' ' || ch == '\t');
    if trimmed != value {
        candidates.add_source(trimmed, work)?;
    }
    Ok(())
}

fn add_authorization_credential(
    value: &str,
    candidates: &mut RedactionPatterns,
    work: &mut DiagnosticWork<'_>,
) -> Result<(), RedactionFailure> {
    let value = value.trim_matches(|ch| ch == ' ' || ch == '\t');
    if let Some(separator) = value.find(|ch| ch == ' ' || ch == '\t') {
        let credential = value[separator..].trim_matches(|ch| ch == ' ' || ch == '\t');
        if !credential.is_empty() {
            candidates.add_source(credential, work)?;
        }
    }
    Ok(())
}

fn add_endpoint_sources(
    endpoint: &Url,
    candidates: &mut RedactionPatterns,
    work: &mut DiagnosticWork<'_>,
) -> Result<(), RedactionFailure> {
    add_endpoint_component(endpoint.as_str(), false, candidates, work)?;
    add_endpoint_component(endpoint.username(), false, candidates, work)?;
    if let Some(password) = endpoint.password() {
        add_endpoint_component(password, false, candidates, work)?;
    }
    if let Some(host) = endpoint.host_str() {
        add_endpoint_component(host, false, candidates, work)?;
    }
    if let Some(port) = endpoint.port() {
        candidates.add_source(&port.to_string(), work)?;
    }
    add_endpoint_component(endpoint.path(), false, candidates, work)?;
    if let Some(segments) = endpoint.path_segments() {
        for segment in segments {
            add_endpoint_component(segment, false, candidates, work)?;
        }
    }
    if let Some(query) = endpoint.query() {
        add_endpoint_component(query, true, candidates, work)?;
    }
    for (name, value) in endpoint.query_pairs() {
        add_endpoint_component(name.as_ref(), false, candidates, work)?;
        add_endpoint_component(value.as_ref(), false, candidates, work)?;
    }
    if let Some(fragment) = endpoint.fragment() {
        add_endpoint_component(fragment, false, candidates, work)?;
    }
    Ok(())
}

fn add_endpoint_component(
    value: &str,
    decode_plus: bool,
    candidates: &mut RedactionPatterns,
    work: &mut DiagnosticWork<'_>,
) -> Result<(), RedactionFailure> {
    work.inspect_input(value.len())?;
    candidates.add_source(value, work)?;
    if let Some(decoded) = percent_decode(value, decode_plus, work)? {
        if decoded != value {
            candidates.add_source(&decoded, work)?;
        }
    }
    Ok(())
}

fn percent_decode(
    value: &str,
    decode_plus: bool,
    work: &mut DiagnosticWork<'_>,
) -> Result<Option<String>, RedactionFailure> {
    if !value.as_bytes().contains(&b'%') && !(decode_plus && value.contains('+')) {
        return Ok(None);
    }
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0usize;
    while index < bytes.len() {
        if index % 64 == 0 {
            work.checkpoint(64)?;
        }
        if bytes[index] == b'%' && index + 2 < bytes.len() {
            if let (Some(high), Some(low)) = (hex_value(bytes[index + 1]), hex_value(bytes[index + 2])) {
                decoded.push((high << 4) | low);
                index += 3;
                continue;
            }
        }
        decoded.push(if decode_plus && bytes[index] == b'+' {
            b' '
        } else {
            bytes[index]
        });
        index += 1;
    }
    match String::from_utf8(decoded) {
        Ok(decoded) => Ok(Some(decoded)),
        Err(_) => Ok(None),
    }
}
fn add_json_sources(
    value: &Value,
    include_request_content: bool,
    parent_key: Option<&str>,
    depth: usize,
    candidates: &mut RedactionPatterns,
    work: &mut DiagnosticWork<'_>,
) -> Result<(), RedactionFailure> {
    work.visit_node(depth)?;
    let sensitive_key = parent_key.is_some_and(is_identifier_key);
    match value {
        Value::String(value) => {
            work.inspect_input(value.len())?;
            if sensitive_key {
                candidates.add_source(value, work)?;
            } else if include_request_content {
                add_request_text(value, candidates, work)?;
            }
        }
        Value::Number(value) if sensitive_key => {
            candidates.add_source(&value.to_string(), work)?;
        }
        Value::Array(values) => {
            for value in values {
                add_json_sources(
                    value,
                    include_request_content,
                    parent_key,
                    depth + 1,
                    candidates,
                    work,
                )?;
            }
        }
        Value::Object(values) => {
            for (key, value) in values {
                work.inspect_input(key.len())?;
                if include_request_content && parent_key == Some("properties") {
                    add_request_text(key, candidates, work)?;
                }
                add_json_sources(
                    value,
                    include_request_content,
                    Some(key),
                    depth + 1,
                    candidates,
                    work,
                )?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn is_identifier_key(key: &str) -> bool {
    if key.len() > 256 {
        return false;
    }
    let key = key.to_ascii_lowercase();
    key == "id"
        || key.ends_with("_id")
        || key.ends_with("-id")
        || key.contains("requestid")
        || key.contains("request_id")
        || key.contains("traceid")
        || key.contains("trace_id")
        || key.contains("correlationid")
        || key.contains("correlation_id")
        || key.ends_with("fingerprint")
        || key == "proof"
        || key.ends_with("_proof")
        || key == "hash"
        || key.ends_with("_hash")
}

fn add_request_text(
    value: &str,
    candidates: &mut RedactionPatterns,
    work: &mut DiagnosticWork<'_>,
) -> Result<(), RedactionFailure> {
    if value.len() >= MIN_REQUEST_LITERAL_BYTES {
        candidates.add_source(value, work)?;
        let escaped = serde_json::to_string(value).map_err(|_| RedactionFailure::Incomplete)?;
        candidates.add_source(&escaped, work)?;
        candidates.add_source(&escaped[1..escaped.len() - 1], work)?;
    }

    let bytes = value.as_bytes();
    let mut index = 0usize;
    while index < bytes.len() {
        if index % 64 == 0 {
            work.checkpoint(64)?;
        }
        if !is_identifier_byte(bytes[index]) {
            index += 1;
            continue;
        }
        let start = index;
        while index < bytes.len() && is_identifier_byte(bytes[index]) {
            index += 1;
        }
        let token = &value[start..index];
        if is_identifiable_token(token) {
            candidates.add_source(token, work)?;
        }
    }
    Ok(())
}

fn is_identifier_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.')
}

fn is_identifiable_token(token: &str) -> bool {
    if token.len() < MIN_REQUEST_LITERAL_BYTES {
        return false;
    }
    let bytes = token.as_bytes();
    let has_digit = bytes.iter().any(u8::is_ascii_digit);
    let has_letter = bytes.iter().any(u8::is_ascii_alphabetic);
    let has_underscore = bytes.contains(&b'_');
    let has_dash = bytes.contains(&b'-');
    let has_lowercase = bytes.iter().any(u8::is_ascii_lowercase);
    let has_uppercase = bytes.iter().any(u8::is_ascii_uppercase);
    let hexadecimal = bytes.iter().all(u8::is_ascii_hexdigit);
    let known_prefix = [
        "call-", "call_", "req-", "req_", "resp-", "resp_", "trace-", "trace_", "msg-",
        "msg_", "tool-", "tool_", "request-", "request_", "response-", "response_",
    ]
    .iter()
    .any(|prefix| token.starts_with(prefix));
    (has_digit && has_letter)
        || (has_underscore && has_letter)
        || (has_dash && (has_digit && has_letter || token.len() >= 12))
        || (token.len() >= 12 && has_lowercase && has_uppercase)
        || (token.len() >= 16 && hexadecimal)
        || (known_prefix && token.len() >= 8)
}

fn remove_format_chars(
    value: &str,
    work: &mut DiagnosticWork<'_>,
) -> Result<Option<String>, RedactionFailure> {
    let mut processed = 0usize;
    let mut has_format_char = false;
    for ch in value.chars() {
        processed += ch.len_utf8();
        if processed >= 64 {
            work.checkpoint(processed)?;
            processed = 0;
        }
        has_format_char |= is_invisible_format_char(ch);
    }
    if processed > 0 {
        work.checkpoint(processed)?;
    }
    if !has_format_char {
        return Ok(None);
    }

    let mut output = String::with_capacity(value.len());
    let mut processed = 0usize;
    for ch in value.chars() {
        processed += ch.len_utf8();
        if processed >= 64 {
            work.checkpoint(processed)?;
            processed = 0;
        }
        if !is_invisible_format_char(ch) {
            output.push(ch);
        }
    }
    if processed > 0 {
        work.checkpoint(processed)?;
    }
    Ok(Some(output))
}

struct MappedMessage {
    text: String,
    offsets: Vec<(usize, usize)>,
}

fn normalize_message(
    message: &str,
    work: &mut DiagnosticWork<'_>,
) -> Result<MappedMessage, RedactionFailure> {
    let mut text = String::with_capacity(message.len());
    let mut offsets = Vec::with_capacity(message.len());
    let mut processed = 0usize;
    for (start, ch) in message.char_indices() {
        let end = start + ch.len_utf8();
        processed += ch.len_utf8();
        if processed >= 64 {
            work.checkpoint(processed)?;
            processed = 0;
        }
        if !is_invisible_format_char(ch) {
            text.push(ch);
            for _ in 0..ch.len_utf8() {
                offsets.push((start, end));
            }
        }
    }
    if processed > 0 {
        work.checkpoint(processed)?;
    }
    Ok(MappedMessage { text, offsets })
}

fn decode_percent_message(
    message: &MappedMessage,
    work: &mut DiagnosticWork<'_>,
) -> Result<Option<MappedMessage>, RedactionFailure> {
    let bytes = message.text.as_bytes();
    if !bytes.contains(&b'%') && !bytes.contains(&b'+') {
        return Ok(None);
    }
    let mut text = String::with_capacity(message.text.len());
    let mut offsets = Vec::with_capacity(message.offsets.len());
    let mut index = 0usize;
    let mut changed = false;
    while index < bytes.len() {
        if index % 64 == 0 {
            work.checkpoint(64)?;
        }
        if bytes[index] == b'%'
            && index + 2 < bytes.len()
            && hex_value(bytes[index + 1]).is_some()
            && hex_value(bytes[index + 2]).is_some()
        {
            let run_start = index;
            let mut decoded_bytes = Vec::new();
            let mut decoded_offsets = Vec::new();
            while index + 2 < bytes.len()
                && bytes[index] == b'%'
                && hex_value(bytes[index + 1]).is_some()
                && hex_value(bytes[index + 2]).is_some()
            {
                work.checkpoint(3)?;
                let byte = (hex_value(bytes[index + 1]).unwrap() << 4)
                    | hex_value(bytes[index + 2]).unwrap();
                decoded_bytes.push(byte);
                decoded_offsets.push((message.offsets[index].0, message.offsets[index + 2].1));
                index += 3;
            }
            match String::from_utf8(decoded_bytes) {
                Ok(decoded) => {
                    text.push_str(&decoded);
                    offsets.extend(decoded_offsets);
                    changed = true;
                }
                Err(_) => {
                    text.push_str(&message.text[run_start..index]);
                    offsets.extend_from_slice(&message.offsets[run_start..index]);
                }
            }
        } else {
            let ch = message.text[index..]
                .chars()
                .next()
                .expect("index is in bounds");
            if ch == '+' {
                text.push(' ');
                changed = true;
            } else {
                text.push(ch);
            }
            offsets.extend_from_slice(&message.offsets[index..index + ch.len_utf8()]);
            index += ch.len_utf8();
        }
    }
    if changed {
        Ok(Some(MappedMessage { text, offsets }))
    } else {
        Ok(None)
    }
}
fn add_url_spans(
    message: &MappedMessage,
    spans: &mut Vec<(usize, usize)>,
    work: &mut DiagnosticWork<'_>,
) -> Result<(), RedactionFailure> {
    let bytes = message.text.as_bytes();
    let mut index = 0usize;
    while index < bytes.len() {
        if index % 64 == 0 {
            work.checkpoint(64)?;
        }
        let scheme_length = if bytes
            .get(index..index + 8)
            .is_some_and(|scheme| scheme.eq_ignore_ascii_case(b"https://"))
        {
            8
        } else if bytes
            .get(index..index + 7)
            .is_some_and(|scheme| scheme.eq_ignore_ascii_case(b"http://"))
        {
            7
        } else {
            index += 1;
            continue;
        };
        let end = message.text[index..]
            .char_indices()
            .find(|(_, ch)| {
                ch.is_whitespace() || ch.is_control() || matches!(*ch, '"' | '\'' | '<' | '>')
            })
            .map_or(message.text.len(), |(offset, _)| index + offset);
        if end <= index + scheme_length {
            return Err(RedactionFailure::Incomplete);
        }
        work.checkpoint(end - index)?;
        if Url::parse(&message.text[index..end]).is_err() {
            return Err(RedactionFailure::Incomplete);
        }
        work.checkpoint(0)?;
        if spans.len() >= MAX_REDACTION_MATCHES {
            return Err(RedactionFailure::Incomplete);
        }
        let Some((original_start, _)) = message.offsets.get(index) else {
            return Err(RedactionFailure::Incomplete);
        };
        let Some((_, original_end)) = message.offsets.get(end - 1) else {
            return Err(RedactionFailure::Incomplete);
        };
        spans.push((*original_start, *original_end));
        index = end;
    }
    Ok(())
}
fn add_assignment_spans(
    message: &MappedMessage,
    spans: &mut Vec<(usize, usize)>,
    work: &mut DiagnosticWork<'_>,
) -> Result<(), RedactionFailure> {
    const SENSITIVE_KEYS: &[&[u8]] = &[
        b"api_key",
        b"api-key",
        b"apikey",
        b"x-api-key",
        b"authorization",
        b"access_token",
        b"access-token",
        b"refresh_token",
        b"refresh-token",
        b"client_secret",
        b"client-secret",
        b"password",
        b"secret",
        b"credential",
        b"credentials",
        b"token",
    ];
    let bytes = message.text.as_bytes();
    let mut index = 0usize;
    while index < bytes.len() {
        if index % 64 == 0 {
            work.checkpoint(64 * SENSITIVE_KEYS.len())?;
        }
        let mut key_len = None;
        for key in SENSITIVE_KEYS {
            if bytes
                .get(index..index + key.len())
                .is_some_and(|candidate| candidate.eq_ignore_ascii_case(*key))
            {
                key_len = Some(key.len());
                break;
            }
        }
        let Some(key_len) = key_len else {
            index += 1;
            continue;
        };

        let mut delimiter = index + key_len;
        if bytes
            .get(delimiter)
            .is_some_and(|byte| *byte == b'"' || *byte == b'\'')
        {
            delimiter += 1;
        }
        while bytes
            .get(delimiter)
            .is_some_and(|byte| byte.is_ascii_whitespace())
        {
            delimiter += 1;
            work.checkpoint(1)?;
        }
        if !bytes
            .get(delimiter)
            .is_some_and(|byte| *byte == b'=' || *byte == b':')
        {
            index += 1;
            continue;
        }
        let mut value_start = delimiter + 1;
        while bytes
            .get(value_start)
            .is_some_and(|byte| byte.is_ascii_whitespace())
        {
            value_start += 1;
            work.checkpoint(1)?;
        }

        let quote = bytes
            .get(value_start)
            .copied()
            .filter(|byte| *byte == b'"' || *byte == b'\'');
        let (value_start, value_end, next_index) = if let Some(quote) = quote {
            let start = value_start + 1;
            let mut end = start;
            while end < bytes.len() && bytes[end] != quote {
                if bytes[end] == b'\\' {
                    end += if end + 1 < bytes.len() { 2 } else { 1 };
                } else {
                    end += 1;
                }
                if (end - start) % 64 == 0 {
                    work.checkpoint(64)?;
                }
            }
            if end == bytes.len() {
                return Err(RedactionFailure::Incomplete);
            }
            (start, end, end + 1)
        } else {
            let start = value_start;
            let mut end = start;
            while end < bytes.len() && !bytes[end].is_ascii_whitespace() {
                if (end - start) % 64 == 0 {
                    work.checkpoint(64)?;
                }
                end += 1;
            }
            if end < bytes.len() && bytes[end].is_ascii_whitespace() {
                let mut suffix = end;
                let mut line_break = false;
                while suffix < bytes.len() && bytes[suffix].is_ascii_whitespace() {
                    line_break |= matches!(bytes[suffix], b'\r' | b'\n');
                    suffix += 1;
                    work.checkpoint(1)?;
                }
                if !line_break && suffix < bytes.len() {
                    // An unquoted multiword credential has no safe end boundary.
                    return Err(RedactionFailure::Incomplete);
                }
            }
            (start, end, end)
        };
        if value_end > value_start {
            if spans.len() >= MAX_REDACTION_MATCHES {
                return Err(RedactionFailure::Incomplete);
            }
            let Some((original_start, _)) = message.offsets.get(value_start) else {
                return Err(RedactionFailure::Incomplete);
            };
            let Some((_, original_end)) = message.offsets.get(value_end - 1) else {
                return Err(RedactionFailure::Incomplete);
            };
            spans.push((*original_start, *original_end));
        }
        index = next_index;
    }
    Ok(())
}

fn lowercase_hex_text(
    value: &str,
    work: &mut DiagnosticWork<'_>,
) -> Result<Option<String>, RedactionFailure> {
    let bytes = value.as_bytes();
    if !bytes
        .iter()
        .any(|byte| *byte >= b'A' && *byte <= b'F')
    {
        return Ok(None);
    }
    let mut bytes = bytes.to_vec();
    for (index, byte) in bytes.iter_mut().enumerate() {
        if index % 64 == 0 {
            work.checkpoint(64)?;
        }
        *byte = byte.to_ascii_lowercase();
    }
    let lowercase =
        String::from_utf8(bytes).map_err(|_| RedactionFailure::Incomplete)?;
    Ok(Some(lowercase))
}

fn add_matches(
    text: &str,
    offsets: &[(usize, usize)],
    patterns: &HashSet<String>,
    spans: &mut Vec<(usize, usize)>,
    work: &mut DiagnosticWork<'_>,
) -> Result<(), RedactionFailure> {
    for pattern in patterns {
        if pattern.len() > text.len() {
            continue;
        }
        work.checkpoint(text.len())?;
        for (start, _) in text.match_indices(pattern) {
            work.checkpoint(1)?;
            if spans.len() >= MAX_REDACTION_MATCHES {
                return Err(RedactionFailure::Incomplete);
            }
            let end = start + pattern.len();
            let Some((original_start, _)) = offsets.get(start) else {
                return Err(RedactionFailure::Incomplete);
            };
            let Some((_, original_end)) = offsets.get(end - 1) else {
                return Err(RedactionFailure::Incomplete);
            };
            spans.push((*original_start, *original_end));
        }
    }
    Ok(())
}

fn render_redacted(
    message: &str,
    spans: &mut Vec<(usize, usize)>,
    work: &mut DiagnosticWork<'_>,
) -> Result<String, RedactionFailure> {
    spans.sort_unstable();
    let mut merged = Vec::with_capacity(spans.len());
    for &(start, end) in spans.iter() {
        work.checkpoint(1)?;
        if let Some((_, previous_end)) = merged.last_mut() {
            if start <= *previous_end {
                *previous_end = (*previous_end).max(end);
                continue;
            }
        }
        merged.push((start, end));
    }

    let mut output = String::with_capacity(message.len());
    let mut position = 0usize;
    for (start, end) in merged {
        append_inert(&mut output, &message[position..start], work)?;
        output.push_str(REDACTED);
        position = end;
        if output.len() > ERROR_BODY_LIMIT {
            return Err(RedactionFailure::Incomplete);
        }
    }
    append_inert(&mut output, &message[position..], work)?;
    if output.len() > ERROR_BODY_LIMIT {
        return Err(RedactionFailure::Incomplete);
    }
    Ok(output)
}

fn append_inert(
    output: &mut String,
    text: &str,
    work: &mut DiagnosticWork<'_>,
) -> Result<(), RedactionFailure> {
    let mut processed = 0usize;
    for ch in text.chars() {
        processed += ch.len_utf8();
        if processed >= 64 {
            work.checkpoint(processed)?;
            processed = 0;
        }
        match ch {
            '\n' => output.push_str("\\n"),
            '\r' => output.push_str("\\r"),
            '\t' => output.push_str("\\t"),
            _ if ch.is_control() || is_invisible_format_char(ch) => {
                write!(output, "\\u{{{:04x}}}", ch as u32).expect("writing to String");
            }
            _ => output.push(ch),
        }
        if output.len() > ERROR_BODY_LIMIT {
            return Err(RedactionFailure::Incomplete);
        }
    }
    if processed > 0 {
        work.checkpoint(processed)?;
    }
    Ok(())
}

fn is_invisible_format_char(ch: char) -> bool {
    matches!(
        ch,
        '\u{00ad}'
            | '\u{034f}'
            | '\u{061c}'
            | '\u{06dd}'
            | '\u{070f}'
            | '\u{0890}'..='\u{0891}'
            | '\u{08e2}'
            | '\u{115f}'..='\u{1160}'
            | '\u{17b4}'..='\u{17b5}'
            | '\u{180b}'..='\u{180f}'
            | '\u{200b}'..='\u{200f}'
            | '\u{2028}'..='\u{2029}'
            | '\u{202a}'..='\u{202e}'
            | '\u{2060}'..='\u{206f}'
            | '\u{feff}'
            | '\u{fff9}'..='\u{fffb}'
            | '\u{110bd}'
            | '\u{110cd}'
            | '\u{13430}'..='\u{1343f}'
            | '\u{1bca0}'..='\u{1bca3}'
            | '\u{1d173}'..='\u{1d17a}'
            | '\u{e0001}'
            | '\u{e0020}'..='\u{e007f}'
    )
}

fn is_form_safe(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'*' | b'-' | b'.' | b'_')
}

fn percent_encode(
    bytes: &[u8],
    mode: PercentMode,
    lowercase: bool,
    work: &mut DiagnosticWork<'_>,
) -> Result<String, RedactionFailure> {
    let mut output = String::new();
    let mut processed = 0usize;
    for byte in bytes {
        processed += 1;
        if processed >= 64 {
            work.checkpoint(processed)?;
            processed = 0;
        }
        match mode {
            PercentMode::All => push_percent_byte(&mut output, *byte, lowercase),
            PercentMode::Form if *byte == b' ' => output.push('+'),
            PercentMode::Form if is_form_safe(*byte) => output.push(*byte as char),
            PercentMode::Form => push_percent_byte(&mut output, *byte, lowercase),
        }
    }
    if processed > 0 {
        work.checkpoint(processed)?;
    }
    Ok(output)
}

fn push_percent_byte(output: &mut String, byte: u8, lowercase: bool) {
    const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";
    const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";
    let hex = if lowercase { HEX_LOWER } else { HEX_UPPER };
    output.push('%');
    output.push(hex[(byte >> 4) as usize] as char);
    output.push(hex[(byte & 0x0f) as usize] as char);
}

fn encode_base64(
    bytes: &[u8],
    url_safe: bool,
    work: &mut DiagnosticWork<'_>,
) -> Result<String, RedactionFailure> {
    const STANDARD: &[u8; 64] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    const URL_SAFE: &[u8; 64] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let alphabet = if url_safe { URL_SAFE } else { STANDARD };
    let mut output = String::with_capacity((bytes.len() + 2) / 3 * 4);
    for (chunk_index, chunk) in bytes.chunks(3).enumerate() {
        if chunk_index % 64 == 0 {
            work.checkpoint(64)?;
        }
        let first = chunk[0];
        let second = chunk.get(1).copied();
        let third = chunk.get(2).copied();
        output.push(alphabet[(first >> 2) as usize] as char);
        output.push(alphabet[(((first & 0x03) << 4) | (second.unwrap_or(0) >> 4)) as usize] as char);
        if let Some(second) = second {
            output.push(alphabet[(((second & 0x0f) << 2) | (third.unwrap_or(0) >> 6)) as usize] as char);
        } else {
            output.push('=');
        }
        if let Some(third) = third {
            output.push(alphabet[(third & 0x3f) as usize] as char);
        } else {
            output.push('=');
        }
    }
    Ok(output)
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}
