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
const MIN_PARTIAL_OPAQUE_BYTES: usize = 8;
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

    fn visit_request_node(&mut self, depth: usize) -> Result<(), RedactionFailure> {
        if depth > MAX_REDACTION_DEPTH {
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

    fn add_bounded_source(
        &mut self,
        value: &str,
        content: &MessageContentIndex,
        work: &mut DiagnosticWork<'_>,
    ) -> Result<(), RedactionFailure> {
        if value.is_empty() {
            return Ok(());
        }
        work.checkpoint(1)?;
        let limit = content.pattern_limit();
        if limit == 0 {
            return Ok(());
        }
        if value.len() <= limit {
            if content.contains_raw(value, work)? {
                self.add_pattern(value, work)?;
            }
            self.add_bounded_encoding_family(value, content, work)?;
        }
        let normalized = if value.is_ascii() {
            None
        } else {
            normalized_if_bounded(value, limit, work)?
        };
        if let Some(normalized) = normalized {
            if content.contains_raw(&normalized, work)? {
                self.add_pattern(&normalized, work)?;
            }
            self.add_bounded_encoding_family(&normalized, content, work)?;
        }
        Ok(())
    }

    fn add_bounded_encoding_family(
        &mut self,
        value: &str,
        content: &MessageContentIndex,
        work: &mut DiagnosticWork<'_>,
    ) -> Result<(), RedactionFailure> {
        let bytes = value.as_bytes();
        let limit = content.pattern_limit();
        if bytes.is_empty() || limit == 0 || value.len() > limit {
            return Ok(());
        }

        let unpadded_base64_len = (bytes.len() / 3) * 4
            + match bytes.len() % 3 {
                0 => 0,
                1 => 2,
                _ => 3,
            };
        if unpadded_base64_len <= ERROR_BODY_LIMIT && unpadded_base64_len <= limit {
            let standard = encode_base64(bytes, false, work)?;
            if content.contains_raw(&standard, work)? {
                self.add_pattern(&standard, work)?;
            }
            self.add_bounded_pattern(
                standard.trim_end_matches('='),
                content,
                work,
            )?;
            let url_safe = encode_base64(bytes, true, work)?;
            if content.contains_raw(&url_safe, work)? {
                self.add_pattern(&url_safe, work)?;
            }
            self.add_bounded_pattern(url_safe.trim_end_matches('='), content, work)?;
        }

        if bytes.len().saturating_mul(2) <= limit {
            let mut lowercase_hex = String::with_capacity(bytes.len().saturating_mul(2));
            for (index, byte) in bytes.iter().enumerate() {
                if index % 64 == 0 {
                    work.checkpoint(64)?;
                }
                write!(&mut lowercase_hex, "{byte:02x}").expect("writing to String");
            }
            if content.contains_hex(&lowercase_hex, work)? {
                self.add_hex_pattern(&lowercase_hex, work)?;
            }
            let uppercase_hex = lowercase_hex.to_ascii_uppercase();
            if content.contains_raw(&uppercase_hex, work)? {
                self.add_pattern(&uppercase_hex, work)?;
            }
        }

        if content.has_percent {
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
            if percent_len <= limit {
                let uppercase = percent_encode(bytes, PercentMode::All, false, work)?;
                self.add_bounded_pattern(&uppercase, content, work)?;
                let lowercase = percent_encode(bytes, PercentMode::All, true, work)?;
                self.add_bounded_pattern(&lowercase, content, work)?;
            }
            if form_len <= limit {
                let uppercase = percent_encode(bytes, PercentMode::Form, false, work)?;
                self.add_bounded_pattern(&uppercase, content, work)?;
                let lowercase = percent_encode(bytes, PercentMode::Form, true, work)?;
                self.add_bounded_pattern(&lowercase, content, work)?;
            }
        }
        Ok(())
    }

    fn add_opaque_source(
        &mut self,
        value: &str,
        content: &MessageContentIndex,
        work: &mut DiagnosticWork<'_>,
    ) -> Result<(), RedactionFailure> {
        self.add_bounded_source(value, content, work)?;
        if value.len() >= MIN_PARTIAL_OPAQUE_BYTES {
            if !value.is_ascii() {
                if let Some(normalized) =
                    normalized_if_bounded(value, content.pattern_limit(), work)?
                {
                    add_request_escaped_candidates(&normalized, content, self, work)?;
                }
            }
            self.add_opaque_partial_matches(value, content, work)?;
        }
        Ok(())
    }

    fn add_opaque_partial_matches(
        &mut self,
        value: &str,
        content: &MessageContentIndex,
        work: &mut DiagnosticWork<'_>,
    ) -> Result<(), RedactionFailure> {
        let bytes = value.as_bytes();
        if bytes.len() < MIN_PARTIAL_OPAQUE_BYTES
            || content.raw.max_len < MIN_PARTIAL_OPAQUE_BYTES
        {
            return Ok(());
        }
        work.checkpoint(1)?;
        let mut state = 0usize;
        let mut matched = 0usize;
        let mut peak_len = 0usize;
        let mut peak_end = 0usize;
        let mut processed = 0usize;
        for (index, &byte) in bytes.iter().enumerate() {
            processed += 1;
            if processed >= 64 {
                work.checkpoint(processed)?;
                processed = 0;
            }
            while state != 0 && content.raw.transition(state, byte).is_none() {
                state = content.raw.link[state];
                matched = content.raw.length[state];
            }
            if let Some(next) = content.raw.transition(state, byte) {
                state = next;
                matched += 1;
            } else {
                state = 0;
                matched = 0;
            }
            if matched >= MIN_PARTIAL_OPAQUE_BYTES {
                if matched > peak_len {
                    if peak_len >= MIN_PARTIAL_OPAQUE_BYTES {
                        let new_start = index + 1 - matched;
                        let old_start = peak_end - peak_len;
                        if new_start > old_start {
                            self.record_opaque_partial(
                                value,
                                old_start,
                                peak_end,
                                content,
                                work,
                            )?;
                        }
                    }
                    peak_len = matched;
                    peak_end = index + 1;
                }
            } else if peak_len >= MIN_PARTIAL_OPAQUE_BYTES {
                self.record_opaque_partial(
                    value,
                    peak_end - peak_len,
                    peak_end,
                    content,
                    work,
                )?;
                peak_len = 0;
                peak_end = 0;
            }
        }
        if peak_len >= MIN_PARTIAL_OPAQUE_BYTES {
            self.record_opaque_partial(
                value,
                peak_end - peak_len,
                peak_end,
                content,
                work,
            )?;
        }
        if processed > 0 {
            work.checkpoint(processed)?;
        }
        Ok(())
    }

    fn record_opaque_partial(
        &mut self,
        value: &str,
        start: usize,
        end: usize,
        content: &MessageContentIndex,
        work: &mut DiagnosticWork<'_>,
    ) -> Result<(), RedactionFailure> {
        if start >= end || end - start < MIN_PARTIAL_OPAQUE_BYTES {
            return Ok(());
        }
        if !value.is_char_boundary(start) || !value.is_char_boundary(end) {
            return Err(RedactionFailure::Incomplete);
        }
        if end - start > content.pattern_limit() {
            return Err(RedactionFailure::Incomplete);
        }
        let slice = &value[start..end];
        if content.contains_raw(slice, work)? {
            self.add_pattern(slice, work)?;
            self.add_bounded_encoding_family(slice, content, work)?;
        }
        Ok(())
    }

    fn add_bounded_pattern(
        &mut self,
        value: &str,
        content: &MessageContentIndex,
        work: &mut DiagnosticWork<'_>,
    ) -> Result<(), RedactionFailure> {
        if !value.is_empty() && content.contains_raw(value, work)? {
            self.add_pattern(value, work)?;
        }
        Ok(())
    }
}

struct SubstringIndex {
    transitions: Vec<Vec<(u8, usize)>>,
    link: Vec<usize>,
    length: Vec<usize>,
    last: usize,
    max_len: usize,
}

impl SubstringIndex {
    fn from_parts(parts: &[&str], work: &mut DiagnosticWork<'_>) -> Result<Self, RedactionFailure> {
        let max_len = parts.iter().map(|part| part.len()).max().unwrap_or(0);
        let total_bytes = parts
            .iter()
            .map(|part| part.len())
            .sum::<usize>()
            .saturating_add(parts.len().saturating_sub(1));
        let capacity = total_bytes.saturating_mul(2).saturating_add(1);
        let mut index = Self {
            transitions: Vec::with_capacity(capacity),
            link: Vec::with_capacity(capacity),
            length: Vec::with_capacity(capacity),
            last: 0,
            max_len,
        };
        index.transitions.push(Vec::new());
        index.link.push(usize::MAX);
        index.length.push(0);
        let mut processed = 0usize;
        for (part_index, part) in parts.iter().enumerate() {
            if part_index > 0 {
                index.extend(0xff);
                processed += 1;
                if processed >= 64 {
                    work.checkpoint(processed)?;
                    processed = 0;
                }
            }
            for &byte in part.as_bytes() {
                index.extend(byte);
                processed += 1;
                if processed >= 64 {
                    work.checkpoint(processed)?;
                    processed = 0;
                }
            }
        }
        if processed > 0 {
            work.checkpoint(processed)?;
        }
        for transitions in &mut index.transitions {
            transitions.sort_unstable_by_key(|&(byte, _)| byte);
        }
        Ok(index)
    }

    fn find_transition(&self, state: usize, byte: u8) -> Option<usize> {
        self.transitions[state]
            .iter()
            .find(|(candidate, _)| *candidate == byte)
            .map(|(_, target)| *target)
    }

    fn set_transition(&mut self, state: usize, byte: u8, target: usize) {
        if let Some((_, existing)) = self.transitions[state]
            .iter_mut()
            .find(|(candidate, _)| *candidate == byte)
        {
            *existing = target;
        }
    }

    fn new_state(&mut self, length: usize, link: usize, transitions: Vec<(u8, usize)>) -> usize {
        let id = self.length.len();
        self.length.push(length);
        self.link.push(link);
        self.transitions.push(transitions);
        id
    }

    fn extend(&mut self, byte: u8) {
        let cur = self.new_state(self.length[self.last] + 1, 0, Vec::new());
        let mut state = self.last;
        while state != usize::MAX && self.find_transition(state, byte).is_none() {
            self.transitions[state].push((byte, cur));
            state = self.link[state];
        }
        if state == usize::MAX {
            self.link[cur] = 0;
        } else {
            let next = self
                .find_transition(state, byte)
                .expect("transition exists after loop");
            if self.length[state] + 1 == self.length[next] {
                self.link[cur] = next;
            } else {
                let clone = self.new_state(
                    self.length[state] + 1,
                    self.link[next],
                    self.transitions[next].clone(),
                );
                while state != usize::MAX && self.find_transition(state, byte) == Some(next) {
                    self.set_transition(state, byte, clone);
                    state = self.link[state];
                }
                self.link[next] = clone;
                self.link[cur] = clone;
            }
        }
        self.last = cur;
    }

    fn transition(&self, state: usize, byte: u8) -> Option<usize> {
        let position = self.transitions[state]
            .binary_search_by_key(&byte, |&(b, _)| b)
            .ok()?;
        Some(self.transitions[state][position].1)
    }

    fn contains(
        &self,
        value: &str,
        work: &mut DiagnosticWork<'_>,
    ) -> Result<bool, RedactionFailure> {
        if value.is_empty() || value.len() > self.max_len {
            return Ok(false);
        }
        let mut state = 0usize;
        let mut processed = 0usize;
        for &byte in value.as_bytes() {
            processed += 1;
            if processed >= 64 {
                work.checkpoint(processed)?;
                processed = 0;
            }
            let Some(next) = self.transition(state, byte) else {
                return Ok(false);
            };
            state = next;
        }
        if processed > 0 {
            work.checkpoint(processed)?;
        }
        Ok(true)
    }
}

struct MessageContentIndex {
    raw: SubstringIndex,
    hex: Option<SubstringIndex>,
    has_percent: bool,
}

impl MessageContentIndex {
    fn new(
        normalized: &MappedMessage,
        decoded: Option<&MappedMessage>,
        lowercase_hex: Option<&str>,
        decoded_lowercase_hex: Option<&str>,
        work: &mut DiagnosticWork<'_>,
    ) -> Result<Self, RedactionFailure> {
        let has_percent = normalized.text.contains('%')
            || decoded.is_some_and(|decoded| decoded.text.contains('%'));
        let mut raw_parts = vec![normalized.text.as_str()];
        if let Some(decoded) = decoded {
            raw_parts.push(decoded.text.as_str());
        }
        let raw = SubstringIndex::from_parts(&raw_parts, work)?;
        let mut hex_parts = Vec::new();
        if let Some(value) = lowercase_hex {
            hex_parts.push(value);
        }
        if let Some(value) = decoded_lowercase_hex {
            hex_parts.push(value);
        }
        let hex = if hex_parts.is_empty() {
            None
        } else {
            Some(SubstringIndex::from_parts(&hex_parts, work)?)
        };
        Ok(Self {
            raw,
            hex,
            has_percent,
        })
    }

    fn pattern_limit(&self) -> usize {
        self.raw.max_len.min(ERROR_BODY_LIMIT)
    }

    fn contains_raw(
        &self,
        value: &str,
        work: &mut DiagnosticWork<'_>,
    ) -> Result<bool, RedactionFailure> {
        self.raw.contains(value, work)
    }

    fn contains_hex(
        &self,
        value: &str,
        work: &mut DiagnosticWork<'_>,
    ) -> Result<bool, RedactionFailure> {
        if self.raw.contains(value, work)? {
            return Ok(true);
        }
        match &self.hex {
            Some(hex) => hex.contains(value, work),
            None => Ok(false),
        }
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

    let normalized = normalize_message(message, &mut work)?;
    let percent_decoded = decode_percent_message(&normalized, &mut work)?;
    let lowercase_hex = lowercase_hex_text(&normalized.text, &mut work)?;
    let percent_lowercase_hex = match &percent_decoded {
        Some(decoded) => lowercase_hex_text(&decoded.text, &mut work)?,
        None => None,
    };
    let content = MessageContentIndex::new(
        &normalized,
        percent_decoded.as_ref(),
        lowercase_hex.as_deref(),
        percent_lowercase_hex.as_deref(),
        &mut work,
    )?;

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
    add_json_sources(
        request_body,
        true,
        None,
        0,
        &mut candidates,
        Some(&content),
        &mut work,
    )?;
    for dialog in &request.messages {
        for value in dialog.extra.values() {
            add_json_sources(
                value,
                true,
                None,
                0,
                &mut candidates,
                Some(&content),
                &mut work,
            )?;
        }
    }
    add_json_sources(
        upstream_body,
        false,
        None,
        0,
        &mut candidates,
        None,
        &mut work,
    )?;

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
    content: Option<&MessageContentIndex>,
    work: &mut DiagnosticWork<'_>,
) -> Result<(), RedactionFailure> {
    if include_request_content {
        work.visit_request_node(depth)?;
    } else {
        work.visit_node(depth)?;
    }
    let sensitive_key = parent_key.is_some_and(is_identifier_key);
    match value {
        Value::String(value) => {
            if sensitive_key {
                if include_request_content {
                    let content = content.ok_or(RedactionFailure::Incomplete)?;
                    candidates.add_opaque_source(value, content, work)?;
                } else {
                    work.inspect_input(value.len())?;
                    candidates.add_source(value, work)?;
                }
            } else if include_request_content {
                let content = content.ok_or(RedactionFailure::Incomplete)?;
                add_request_text(value, content, candidates, work)?;
            } else {
                work.inspect_input(value.len())?;
            }
        }
        Value::Number(value) if sensitive_key => {
            if include_request_content {
                let content = content.ok_or(RedactionFailure::Incomplete)?;
                candidates.add_opaque_source(&value.to_string(), content, work)?;
            } else {
                candidates.add_source(&value.to_string(), work)?;
            }
        }
        Value::Array(values) => {
            for value in values {
                add_json_sources(
                    value,
                    include_request_content,
                    parent_key,
                    depth + 1,
                    candidates,
                    content,
                    work,
                )?;
            }
        }
        Value::Object(values) => {
            for (key, value) in values {
                if include_request_content {
                    work.checkpoint(key.len())?;
                    if parent_key == Some("properties") {
                        let content = content.ok_or(RedactionFailure::Incomplete)?;
                        add_request_text(key, content, candidates, work)?;
                    }
                } else {
                    work.inspect_input(key.len())?;
                }
                add_json_sources(
                    value,
                    include_request_content,
                    Some(key),
                    depth + 1,
                    candidates,
                    content,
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
    content: &MessageContentIndex,
    candidates: &mut RedactionPatterns,
    work: &mut DiagnosticWork<'_>,
) -> Result<(), RedactionFailure> {
    let limit = content.pattern_limit();
    let normalized = if value.len() >= MIN_REQUEST_LITERAL_BYTES && !value.is_ascii() {
        normalized_if_bounded(value, limit, work)?
    } else {
        None
    };
    if value.len() >= MIN_REQUEST_LITERAL_BYTES {
        candidates.add_bounded_source(value, content, work)?;
        add_request_escaped_candidates(value, content, candidates, work)?;
        if let Some(normalized) = &normalized {
            add_request_escaped_candidates(normalized, content, candidates, work)?;
        }
    }

    let bytes = value.as_bytes();
    let mut index = 0usize;
    let mut processed = 0usize;
    while index < bytes.len() {
        if !is_identifier_byte(bytes[index]) {
            index += 1;
            processed += 1;
            if processed >= 64 {
                work.checkpoint(processed)?;
                processed = 0;
            }
            continue;
        }
        let start = index;
        while index < bytes.len() && is_identifier_byte(bytes[index]) {
            index += 1;
            processed += 1;
            if processed >= 64 {
                work.checkpoint(processed)?;
                processed = 0;
            }
        }
        let token = &value[start..index];
        if token.len() >= MIN_REQUEST_LITERAL_BYTES
            && token.len() <= limit
            && is_identifiable_token(token)
        {
            candidates.add_bounded_source(token, content, work)?;
        } else if token.len() > limit && is_opaque_identifier(token, work)? {
            candidates.add_opaque_partial_matches(token, content, work)?;
        }
    }
    if processed > 0 {
        work.checkpoint(processed)?;
    }
    Ok(())
}

fn add_request_escaped_candidates(
    value: &str,
    content: &MessageContentIndex,
    candidates: &mut RedactionPatterns,
    work: &mut DiagnosticWork<'_>,
) -> Result<(), RedactionFailure> {
    if value.len() < MIN_REQUEST_LITERAL_BYTES || value.len() > content.pattern_limit() {
        return Ok(());
    }
    work.checkpoint(1)?;
    let escaped = serde_json::to_string(value).map_err(|_| RedactionFailure::Incomplete)?;
    candidates.add_bounded_source(&escaped, content, work)?;
    let interior = &escaped[1..escaped.len() - 1];
    candidates.add_bounded_source(interior, content, work)?;
    Ok(())
}

fn is_opaque_identifier(
    value: &str,
    work: &mut DiagnosticWork<'_>,
) -> Result<bool, RedactionFailure> {
    let bytes = value.as_bytes();
    if bytes.len() < MIN_PARTIAL_OPAQUE_BYTES {
        return Ok(false);
    }
    let mut has_digit = false;
    let mut has_lowercase = false;
    let mut has_uppercase = false;
    let mut has_separator = false;
    let mut all_hexadecimal = true;
    let mut processed = 0usize;
    for &byte in bytes {
        processed += 1;
        if processed >= 64 {
            work.checkpoint(processed)?;
            processed = 0;
        }
        has_digit |= byte.is_ascii_digit();
        has_lowercase |= byte.is_ascii_lowercase();
        has_uppercase |= byte.is_ascii_uppercase();
        has_separator |= matches!(byte, b'_' | b'-' | b'.');
        all_hexadecimal &= byte.is_ascii_hexdigit();
    }
    if processed > 0 {
        work.checkpoint(processed)?;
    }
    Ok(has_digit
        || has_separator
        || (has_lowercase && has_uppercase)
        || (all_hexadecimal && bytes.len() >= 16))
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

fn normalized_if_bounded(
    value: &str,
    max_len: usize,
    work: &mut DiagnosticWork<'_>,
) -> Result<Option<String>, RedactionFailure> {
    let mut visible = 0usize;
    let mut has_format_char = false;
    let mut processed = 0usize;
    for ch in value.chars() {
        processed += ch.len_utf8();
        if processed >= 64 {
            work.checkpoint(processed)?;
            processed = 0;
        }
        if is_invisible_format_char(ch) {
            has_format_char = true;
            continue;
        }
        visible = visible.saturating_add(ch.len_utf8());
        if visible > max_len {
            return Ok(None);
        }
    }
    if processed > 0 {
        work.checkpoint(processed)?;
    }
    if !has_format_char {
        return Ok(None);
    }
    let mut output = String::with_capacity(visible);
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
            let mut decoded_bytes = Vec::new();
            let mut triplets = Vec::new();
            while index + 2 < bytes.len()
                && bytes[index] == b'%'
                && hex_value(bytes[index + 1]).is_some()
                && hex_value(bytes[index + 2]).is_some()
            {
                work.checkpoint(3)?;
                let start = index;
                let byte = (hex_value(bytes[index + 1]).unwrap() << 4)
                    | hex_value(bytes[index + 2]).unwrap();
                index += 3;
                decoded_bytes.push(byte);
                triplets.push((start, index));
            }
            let mut position = 0usize;
            let mut processed = 0usize;
            while position < decoded_bytes.len() {
                processed += 1;
                if processed >= 64 {
                    work.checkpoint(processed)?;
                    processed = 0;
                }
                let byte = decoded_bytes[position];
                let expected_length = match byte {
                    0x00..=0x7f => Some(1usize),
                    0xc2..=0xdf => Some(2),
                    0xe0..=0xef => Some(3),
                    0xf0..=0xf4 => Some(4),
                    _ => None,
                };
                let decoded = expected_length.and_then(|length| {
                    if position + length > decoded_bytes.len() {
                        return None;
                    }
                    let slice = &decoded_bytes[position..position + length];
                    std::str::from_utf8(slice)
                        .ok()
                        .filter(|text| text.chars().count() == 1)
                });
                if let Some(decoded) = decoded {
                    let length = decoded.len();
                    text.push_str(decoded);
                    for triplet_index in position..position + length {
                        let (start, end) = triplets[triplet_index];
                        offsets.push((
                            message.offsets[start].0,
                            message.offsets[end - 1].1,
                        ));
                    }
                    changed = true;
                    position += length;
                } else {
                    let (start, end) = triplets[position];
                    text.push_str(&message.text[start..end]);
                    offsets.extend_from_slice(&message.offsets[start..end]);
                    position += 1;
                }
            }
            if processed > 0 {
                work.checkpoint(processed)?;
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

#[cfg(test)]
mod long_context_tests {
    use super::*;
    use rcode_core::ConfigDocument;
    use rcode_protocol::{DialogMessage, ToolDefinition};
    use serde_json::{json, Map};

    fn base_request(
        provider: &str,
        messages: Vec<DialogMessage>,
        tools: Vec<ToolDefinition>,
    ) -> LlmRequest {
        LlmRequest {
            provider: provider.to_string(),
            model: "gpt-test".to_string(),
            system_prompt: Some("Follow the instructions.".to_string()),
            messages,
            tools,
            temperature: Some(0.2),
            max_tokens: Some(64),
            timeout_ms: Some(5_000),
            streaming_timeout_ms: None,
            max_retries: Some(0),
            thinking_level: None,
            extra: Map::new(),
            native_tool_appends: Vec::new(),
        }
    }

    fn redact(
        message: &str,
        request: &LlmRequest,
        request_body: &Value,
    ) -> Result<Option<String>, RedactionFailure> {
        let credential = SecretString::from("secret-key".to_string());
        let headers = HeaderMap::new();
        let response_headers: Vec<String> = Vec::new();
        let endpoint =
            Url::parse("https://api.example.test/v1/responses").expect("parse test endpoint");
        let scope = Scope::new_root(ConfigDocument::new());
        let deadline = Instant::now() + std::time::Duration::from_secs(5);
        let upstream_body = json!({"error": {"message": message}});
        redact_openai_error_message(
            message,
            request,
            request_body,
            &upstream_body,
            Some(&credential),
            Some("TEST_API_KEY_ENV"),
            &headers,
            Some(&response_headers),
            AuthStyle::Bearer,
            &endpoint,
            &scope,
            deadline,
        )
    }

    #[test]
    fn long_prompt_echo_is_redacted_without_failing() {
        let prompt = format!(
            "{} prompt-echo-canary {}",
            "context filler segment ".repeat(4_000),
            "more context filler text ".repeat(4_000)
        );
        assert!(prompt.len() > MAX_DIAGNOSTIC_INPUT_BYTES);
        let request = base_request(
            "openai-test",
            vec![DialogMessage::user(prompt.clone(), 1)],
            Vec::new(),
        );
        let request_body = json!({
            "model": "gpt-test",
            "messages": [{"role": "user", "content": prompt}],
        });
        let message = "The request failed near prompt-echo-canary while processing.";
        let redacted = redact(message, &request, &request_body)
            .expect("long context must not be inconclusive")
            .expect("redacted detail");
        assert_eq!(
            redacted,
            "The request failed near [REDACTED] while processing."
        );
        assert!(!redacted.contains("prompt-echo-canary"));
    }

    #[test]
    fn long_tool_and_continuation_echoes_are_redacted() {
        let long_description = format!(
            "{} tool-schema-echo-canary-77 {}",
            "Tool description filler text. ".repeat(600),
            "More filler for the tool description. ".repeat(600)
        );
        assert!(long_description.len() > ERROR_BODY_LIMIT);
        let long_payload = format!(
            "{} continuation-echo-canary-42 {}",
            "native payload filler text ".repeat(600),
            "more native payload filler text ".repeat(600)
        );
        assert!(long_payload.len() > ERROR_BODY_LIMIT);
        let prefix = "0123456789abcdef".repeat(4);
        let continuation = json!({
            "version": 1,
            "provider": "openai-test",
            "model": "gpt-test",
            "dialect": "openai_responses",
            "scope": "scope",
            "payload": {"items": [{"text": long_payload}]},
            "prefix": prefix.clone(),
        });
        let mut assistant = DialogMessage::assistant(String::new(), Vec::new(), 2);
        assistant.extra.insert(
            rcode_protocol::PROVIDER_CONTINUATION_KEY.to_string(),
            continuation.clone(),
        );
        let tool = ToolDefinition {
            name: "read_file".to_string(),
            description: long_description.clone(),
            parameters: Vec::new(),
            raw_json_schema: Some(
                json!({"type": "object", "properties": {"path": {"type": "string"}}}),
            ),
        };
        let request = base_request(
            "openai-test",
            vec![DialogMessage::user("Read", 1), assistant],
            vec![tool],
        );
        let request_body = json!({
            "model": "gpt-test",
            "tools": [{
                "name": "read_file",
                "description": long_description,
                "parameters": {"type": "object", "properties": {"path": {"type": "string"}}},
            }],
            "messages": [
                {"role": "user", "content": "Read"},
                {
                    "role": "assistant",
                    "content": "",
                    "extra": {"provider_continuation": continuation},
                }
            ],
        });
        let message = format!(
            "Rejected tool-schema-echo-canary-77 and continuation-echo-canary-42 and {prefix}."
        );
        let redacted = redact(&message, &request, &request_body)
            .expect("long tool and continuation context must not be inconclusive")
            .expect("redacted detail");
        assert_eq!(
            redacted,
            "Rejected [REDACTED] and [REDACTED] and [REDACTED]."
        );
    }

    #[test]
    fn long_prompt_encoded_echoes_are_redacted() {
        let token = "responses-test-key";
        let prompt = format!(
            "{} {token} {}",
            "context filler text ".repeat(700),
            "more context filler text ".repeat(700)
        );
        assert!(prompt.len() > ERROR_BODY_LIMIT);
        let request = base_request(
            "openai-test",
            vec![DialogMessage::user(prompt.clone(), 1)],
            Vec::new(),
        );
        let request_body = json!({
            "model": "gpt-test",
            "messages": [{"role": "user", "content": prompt}],
        });
        let message = "Literal responses-test-key percent %72esponses%2Dtest%2Dkey \
            hex 726573706f6e7365732d746573742d6b6579 base64 \
            cmVzcG9uc2VzLXRlc3Qta2V5 retained";
        let redacted = redact(message, &request, &request_body)
            .expect("encoded request echoes must not be inconclusive")
            .expect("redacted detail");
        assert_eq!(
            redacted,
            "Literal [REDACTED] percent [REDACTED] hex [REDACTED] base64 [REDACTED] retained"
        );
    }

    #[test]
    fn long_context_with_many_identifiers_is_bounded_and_finds_echo() {
        let mut context = String::new();
        for index in 0..1_500 {
            context.push_str(&format!("item{index:05}alpha context filler line. "));
        }
        context.push_str(" final-echo-canary-9");
        assert!(context.len() > ERROR_BODY_LIMIT);
        let request = base_request(
            "openai-test",
            vec![DialogMessage::user(context.clone(), 1)],
            Vec::new(),
        );
        let request_body = json!({
            "model": "gpt-test",
            "messages": [{"role": "user", "content": context}],
        });
        let message =
            "Rejected item00000alpha and final-echo-canary-9 while continuing.";
        let redacted = redact(message, &request, &request_body)
            .expect("many request identifiers must not make redaction inconclusive")
            .expect("redacted detail");
        assert_eq!(
            redacted,
            "Rejected [REDACTED] and [REDACTED] while continuing."
        );
    }

    #[test]
    fn invalid_utf8_percent_run_keeps_adjacent_encoded_echo_redacted() {
        let token = "responses-test-key";
        let prompt = format!(
            "{} {token} {}",
            "context filler text ".repeat(700),
            "more context filler text ".repeat(700)
        );
        assert!(prompt.len() > ERROR_BODY_LIMIT);
        let request = base_request(
            "openai-test",
            vec![DialogMessage::user(prompt.clone(), 1)],
            Vec::new(),
        );
        let request_body = json!({
            "model": "gpt-test",
            "messages": [{"role": "user", "content": prompt}],
        });
        let message = "percent %FF%72esponses%2Dtest%2Dkey retained";
        let redacted = redact(message, &request, &request_body)
            .expect("invalid UTF-8 percent run must not bypass adjacent echo coverage")
            .expect("redacted detail");
        assert_eq!(redacted, "percent %FF[REDACTED] retained");
        assert!(!redacted.contains("responses-test-key"));
    }

    #[test]
    fn long_call_id_clipped_echo_is_redacted() {
        let long_call_id = format!(
            "call_{}{}",
            "a1b2c3d4e5f60718".repeat(600),
            "-clip-tail-9f3a"
        );
        assert!(long_call_id.len() > ERROR_BODY_LIMIT);
        let clipped = long_call_id[long_call_id.len() - 64..].to_string();
        let request = base_request(
            "openai-test",
            vec![DialogMessage::user("Read", 1)],
            Vec::new(),
        );
        let request_body = json!({
            "model": "gpt-test",
            "messages": [
                {
                    "role": "assistant",
                    "tool_calls": [{
                        "id": long_call_id.clone(),
                        "name": "read_file",
                        "arguments": {},
                    }],
                },
                {
                    "role": "tool",
                    "tool_call_id": long_call_id,
                    "content": "ok",
                }
            ],
        });
        let message = format!("Rejected call near {clipped} safely.");
        let redacted = redact(&message, &request, &request_body)
            .expect("clipped opaque call id must not make redaction inconclusive")
            .expect("redacted detail");
        assert_eq!(redacted, "Rejected call near [REDACTED] safely.");
        assert!(!redacted.contains(&clipped));
    }

    #[test]
    fn zero_width_normalized_escaped_echo_is_redacted() {
        let visible = "alpha \"quoted\" beta\nline";
        let escaped = serde_json::to_string(visible).expect("escape normalized string");
        let escaped_interior = &escaped[1..escaped.len() - 1];
        let original = format!(
            "{}{}{}",
            "\u{200b}".repeat(1_500),
            visible,
            "\u{200b}".repeat(1_500)
        );
        assert!(original.len() > ERROR_BODY_LIMIT);
        let request = base_request(
            "openai-test",
            vec![DialogMessage::user(original.clone(), 1)],
            Vec::new(),
        );
        let request_body = json!({
            "model": "gpt-test",
            "messages": [{"role": "user", "content": original}],
        });
        let message = format!("prefix {escaped_interior} suffix");
        let redacted = redact(&message, &request, &request_body)
            .expect("normalized escaped echo must not make redaction inconclusive")
            .expect("redacted detail");
        assert_eq!(redacted, "prefix [REDACTED] suffix");
    }
}
