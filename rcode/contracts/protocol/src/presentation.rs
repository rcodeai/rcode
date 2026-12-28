//! Formatted, frontend-directed presentation data.
//!
//! Spec: PROTO-API-08, PROTO-API-09

use crate::{scan_status_template, StatusTemplateToken};
use serde::{Deserialize, Serialize};
use std::fmt::Write as _;

/// Destination for a formatted frontend presentation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PresentationTarget {
    Message,
    Popup,
}

/// Formatted frontend content without a variable environment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Presentation {
    pub target: PresentationTarget,
    pub template: String,
    #[serde(default, skip_serializing_if = "is_false")]
    pub quote_blocks: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Parsed inline `{ts:<unix_ms>[|<pattern>[|<zone>]]}` presentation timestamp directive.
///
/// Spec: PROTO-API-09
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PresentationTimestamp<'a> {
    pub unix_ms: u64,
    pub pattern: Option<&'a str>,
    pub zone: Option<&'a str>,
}

/// Parses an inline presentation timestamp directive from a scanned placeholder body.
///
/// Spec: PROTO-API-09
pub fn parse_presentation_timestamp(expression: &str) -> Option<PresentationTimestamp<'_>> {
    let body = expression.strip_prefix("ts:")?;
    let mut parts = body.split('|');
    let ms_str = parts.next()?;
    if ms_str.is_empty() || !ms_str.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let unix_ms = ms_str.parse::<u64>().ok()?;
    let pattern = parts.next();
    if pattern.is_some_and(str::is_empty) {
        return None;
    }
    let zone = parts.next();
    if zone.is_some_and(str::is_empty) || parts.next().is_some() {
        return None;
    }
    Some(PresentationTimestamp {
        unix_ms,
        pattern,
        zone,
    })
}

impl Presentation {
    /// Creates a presentation in the main message stream.
    pub fn message(template: impl Into<String>) -> Self {
        Self {
            target: PresentationTarget::Message,
            template: template.into(),
            quote_blocks: false,
        }
    }

    /// Creates a presentation in a popup.
    pub fn popup(template: impl Into<String>) -> Self {
        Self {
            target: PresentationTarget::Popup,
            template: template.into(),
            quote_blocks: false,
        }
    }

    /// Appends literal text that cannot add formatting, line breaks, or terminal controls.
    pub fn push_literal(&mut self, text: &str) {
        self.close_unmatched_open_braces();
        self.template.reserve(text.len());
        for character in text.chars() {
            match character {
                '{' => self.template.push_str("{{"),
                '}' => self.template.push_str("}}"),
                '\n' => push_escaped_control(&mut self.template, character),
                '\u{2028}' | '\u{2029}' => push_unicode_escape(&mut self.template, character),
                character if character.is_control() => {
                    push_escaped_control(&mut self.template, character);
                }
                character => self.template.push(character),
            }
        }
    }

    /// Appends an inline timestamp directive formatted in the client's timezone.
    ///
    /// Spec: PROTO-API-08, PROTO-API-09
    pub fn push_timestamp(&mut self, unix_ms: u64, pattern: Option<&str>) {
        self.close_unmatched_open_braces();
        let valid_pattern = pattern.filter(|pat| {
            !pat.is_empty()
                && !pat.chars().any(|character| {
                    matches!(character, '{' | '}' | '|' | '\u{2028}' | '\u{2029}')
                        || character.is_control()
                })
        });
        match valid_pattern {
            Some(pat) => {
                let _ = write!(self.template, "{{ts:{unix_ms}|{pat}}}");
            }
            None => {
                let _ = write!(self.template, "{{ts:{unix_ms}}}");
            }
        }
    }

    /// Returns the presentation with styling removed and unsafe controls made visible.
    pub fn plain_text(&self) -> String {
        let mut text = String::with_capacity(self.template.len());
        for token in scan_status_template(&self.template) {
            match token {
                StatusTemplateToken::Literal(literal) => {
                    push_safe_text(&mut text, literal, true);
                }
                StatusTemplateToken::EscapedBrace(brace) => text.push(brace),
                StatusTemplateToken::Placeholder(name) => {
                    if let Some(timestamp) = parse_presentation_timestamp(name) {
                        let formatted = format_plain_timestamp(timestamp);
                        push_safe_text(&mut text, &formatted, false);
                    } else {
                        text.push('{');
                        push_safe_text(&mut text, name, true);
                        text.push('}');
                    }
                }
                StatusTemplateToken::Style(_) => {}
            }
        }
        text
    }

    fn close_unmatched_open_braces(&mut self) {
        let unmatched_open = {
            let template = self.template.as_str();
            let mut offset = 0;
            let mut unmatched_open = None;
            for token in scan_status_template(template) {
                if matches!(token, StatusTemplateToken::Literal("{")) {
                    unmatched_open = Some(offset);
                    break;
                }
                offset += match token {
                    StatusTemplateToken::Literal(literal) => literal.len(),
                    StatusTemplateToken::EscapedBrace(_) => 2,
                    StatusTemplateToken::Placeholder(name) => name.len() + 2,
                    StatusTemplateToken::Style(_) => template[offset..]
                        .find('}')
                        .map_or(0, |closing| closing + 1),
                };
            }
            unmatched_open
        };

        let Some(offset) = unmatched_open else {
            return;
        };
        let suffix = &self.template[offset..];
        let mut escaped = String::with_capacity(suffix.len() + 1);
        let bytes = suffix.as_bytes();
        let mut cursor = 0;
        while cursor < bytes.len() {
            if bytes[cursor] != b'{' {
                let next_open = bytes[cursor..]
                    .iter()
                    .position(|byte| *byte == b'{')
                    .map_or(bytes.len(), |index| cursor + index);
                escaped.push_str(&suffix[cursor..next_open]);
                cursor = next_open;
                continue;
            }

            let run_start = cursor;
            while bytes.get(cursor) == Some(&b'{') {
                cursor += 1;
            }
            escaped.push_str(&suffix[run_start..cursor]);
            if (cursor - run_start) % 2 != 0 {
                escaped.push('{');
            }
        }
        self.template.replace_range(offset.., &escaped);
    }
}

enum TimestampToken<'a> {
    Literal(&'a str),
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
    Millisecond,
}

fn tokenize_timestamp_pattern(pattern: &str) -> Option<Vec<TimestampToken<'_>>> {
    if pattern.is_empty() {
        return None;
    }
    let mut tokens = Vec::new();
    let mut literal_start = 0usize;
    let mut index = 0usize;
    let mut has_field = false;
    while index < pattern.len() {
        let remaining = &pattern[index..];
        let (token, length) = if remaining.starts_with("yyyy") {
            (Some(TimestampToken::Year), 4)
        } else if remaining.starts_with("SSS") {
            (Some(TimestampToken::Millisecond), 3)
        } else if remaining.starts_with("MM") {
            (Some(TimestampToken::Month), 2)
        } else if remaining.starts_with("dd") {
            (Some(TimestampToken::Day), 2)
        } else if remaining.starts_with("HH") {
            (Some(TimestampToken::Hour), 2)
        } else if remaining.starts_with("mm") {
            (Some(TimestampToken::Minute), 2)
        } else if remaining.starts_with("ss") {
            (Some(TimestampToken::Second), 2)
        } else {
            (None, 0)
        };
        if let Some(token) = token {
            if literal_start < index {
                tokens.push(TimestampToken::Literal(&pattern[literal_start..index]));
            }
            tokens.push(token);
            has_field = true;
            index += length;
            literal_start = index;
            continue;
        }
        let character = remaining.chars().next()?;
        if character.is_ascii_alphabetic() && character != 'T' {
            return None;
        }
        index += character.len_utf8();
    }
    if !has_field {
        return None;
    }
    if literal_start < pattern.len() {
        tokens.push(TimestampToken::Literal(&pattern[literal_start..]));
    }
    Some(tokens)
}

fn parse_fixed_offset_seconds(zone: &str) -> Option<i64> {
    let bytes = zone.as_bytes();
    if bytes.len() != 6
        || !matches!(bytes[0], b'+' | b'-')
        || bytes[3] != b':'
        || !bytes[1..3].iter().all(u8::is_ascii_digit)
        || !bytes[4..6].iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    let hours = i64::from(bytes[1] - b'0') * 10 + i64::from(bytes[2] - b'0');
    let minutes = i64::from(bytes[4] - b'0') * 10 + i64::from(bytes[5] - b'0');
    if hours > 23 || minutes > 59 {
        return None;
    }
    let seconds = hours * 3_600 + minutes * 60;
    Some(if bytes[0] == b'-' { -seconds } else { seconds })
}

fn format_plain_timestamp(ts: PresentationTimestamp<'_>) -> String {
    if ts.pattern == Some("raw") {
        return ts.unix_ms.to_string();
    }
    let (offset_secs, append_z) = match ts.zone {
        None | Some("local") => (0, true),
        Some("UTC") => (0, false),
        Some(zone) => match parse_fixed_offset_seconds(zone) {
            Some(secs) => (secs, false),
            None => return ts.unix_ms.to_string(),
        },
    };
    let pattern = match ts.pattern {
        None => "yyyy-MM-dd HH:mm:ss",
        Some("short") => "yyyy-MM-dd HH:mm",
        Some(custom) => custom,
    };
    let Some(tokens) = tokenize_timestamp_pattern(pattern) else {
        return ts.unix_ms.to_string();
    };
    let total_ms = i128::from(ts.unix_ms) + i128::from(offset_secs) * 1_000;
    let total_secs = total_ms.div_euclid(1_000);
    let millis = total_ms.rem_euclid(1_000) as u32;
    let days = total_secs.div_euclid(86_400);
    let secs_of_day = total_secs.rem_euclid(86_400);
    let hour = secs_of_day / 3_600;
    let minute = (secs_of_day % 3_600) / 60;
    let second = secs_of_day % 60;

    // Howard Hinnant's civil_from_days algorithm.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    let year = y + i128::from(month <= 2);
    if !(0..=9_999).contains(&year) {
        return ts.unix_ms.to_string();
    }

    let mut rendered = String::with_capacity(pattern.len() + 1);
    for token in tokens {
        match token {
            TimestampToken::Literal(text) => rendered.push_str(text),
            TimestampToken::Year => {
                let _ = write!(rendered, "{year:04}");
            }
            TimestampToken::Month => {
                let _ = write!(rendered, "{month:02}");
            }
            TimestampToken::Day => {
                let _ = write!(rendered, "{day:02}");
            }
            TimestampToken::Hour => {
                let _ = write!(rendered, "{hour:02}");
            }
            TimestampToken::Minute => {
                let _ = write!(rendered, "{minute:02}");
            }
            TimestampToken::Second => {
                let _ = write!(rendered, "{second:02}");
            }
            TimestampToken::Millisecond => {
                let _ = write!(rendered, "{millis:03}");
            }
        }
    }
    if append_z {
        rendered.push('Z');
    }
    rendered
}

fn push_escaped_control(output: &mut String, character: char) {
    output.extend(character.escape_default());
}

fn push_unicode_escape(output: &mut String, character: char) {
    let _ = write!(output, "\\u{{{:x}}}", character as u32);
}

fn push_safe_text(output: &mut String, text: &str, preserve_newlines: bool) {
    for character in text.chars() {
        if preserve_newlines && character == '\n' {
            output.push('\n');
        } else if matches!(character, '\u{2028}' | '\u{2029}') {
            push_unicode_escape(output, character);
        } else if character.is_control() {
            push_escaped_control(output, character);
        } else {
            output.push(character);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_text_strips_styles_but_preserves_placeholders_braces_and_newlines() {
        let presentation = Presentation::message(
            "a{bold}b{unknown_雪}{{x}}{#0fAf99}\n{reset}{incomplete",
        );
        assert_eq!(presentation.plain_text(), "ab{unknown_雪}{x}\n{incomplete");
    }

    #[test]
    fn push_literal_cannot_complete_an_unmatched_style_prefix() {
        let mut presentation = Presentation::message("{bo");
        presentation.push_literal("ld}");

        assert_eq!(presentation.plain_text(), "{bold}");
        assert!(!scan_status_template(&presentation.template)
            .any(|token| matches!(token, StatusTemplateToken::Style(_))));
    }

    #[test]
    fn push_literal_escapes_markup_controls_and_unicode_line_separators() {
        let mut presentation = Presentation::message("prefix:");
        presentation.push_literal("{bold}\n\u{1b}\u{2028}\u{2029}");

        assert_eq!(presentation.plain_text(), "prefix:{bold}\\n\\u{1b}\\u{2028}\\u{2029}");
        assert!(!presentation.template.contains('\n'));
        assert!(!presentation.template.contains('\u{1b}'));
        assert!(!presentation.template.contains('\u{2028}'));
        assert!(!presentation.template.contains('\u{2029}'));
    }

    #[test]
    fn plain_text_neutralizes_template_controls_and_preserves_logical_newlines() {
        let presentation = Presentation::message("first\n\u{1b}[31msecond\r");
        assert_eq!(presentation.plain_text(), "first\n\\u{1b}[31msecond\\r");
    }
    #[test]
    fn presentation_targets_use_snake_case_serde_names() {
        assert_eq!(
            serde_json::to_value(PresentationTarget::Message).expect("serialize target"),
            serde_json::json!("message")
        );
        assert_eq!(
            serde_json::to_value(PresentationTarget::Popup).expect("serialize target"),
            serde_json::json!("popup")
        );
    }

    #[test]
    fn quote_blocks_defaults_false_and_is_omitted_unless_enabled() {
        let message = Presentation::message("plain");
        let popup = Presentation::popup("> quoted");
        assert!(!message.quote_blocks);
        assert!(!popup.quote_blocks);
        assert_eq!(
            serde_json::to_value(&popup).expect("serialize popup"),
            serde_json::json!({"target": "popup", "template": "> quoted"})
        );
        let encoded = serde_json::to_value(Presentation {
            quote_blocks: true,
            ..Presentation::popup("> quoted")
        })
        .expect("serialize opted-in popup");
        assert_eq!(encoded["quote_blocks"], serde_json::json!(true));
        let decoded: Presentation =
            serde_json::from_value(serde_json::json!({"target": "popup", "template": "> quoted"}))
                .expect("decode legacy popup");
        assert!(!decoded.quote_blocks);
        assert_eq!(decoded.plain_text(), "> quoted");
    }

    #[test]
    fn parse_presentation_timestamp_handles_valid_and_invalid_forms() {
        assert_eq!(
            parse_presentation_timestamp("ts:1798435941000"),
            Some(PresentationTimestamp {
                unix_ms: 1798435941000,
                pattern: None,
                zone: None,
            })
        );
        assert_eq!(
            parse_presentation_timestamp("ts:1798435941000|short"),
            Some(PresentationTimestamp {
                unix_ms: 1798435941000,
                pattern: Some("short"),
                zone: None,
            })
        );
        assert_eq!(
            parse_presentation_timestamp("ts:1798435941000|HH:mm|+08:00"),
            Some(PresentationTimestamp {
                unix_ms: 1798435941000,
                pattern: Some("HH:mm"),
                zone: Some("+08:00"),
            })
        );
        for invalid in [
            "1798435941000",
            "ts:",
            "ts:-1",
            "ts:+1",
            "ts:12a",
            "ts:99999999999999999999999999",
            "ts:100|",
            "ts:100|short|",
            "ts:100|short|UTC|extra",
        ] {
            assert_eq!(parse_presentation_timestamp(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn plain_text_formats_inline_timestamps_purely_and_blocks_injection() {
        let mut presentation = Presentation::popup("");
        presentation.push_timestamp(1798435941000, None);
        assert_eq!(presentation.plain_text(), "2026-12-28 05:32:21Z");

        assert_eq!(
            Presentation::popup("{ts:1798435941000|short}").plain_text(),
            "2026-12-28 05:32Z"
        );
        assert_eq!(
            Presentation::popup("{ts:1799022741000|short}").plain_text(),
            "2027-01-04 00:32Z"
        );
        assert_eq!(
            Presentation::popup("{ts:1798435941000|short|UTC}").plain_text(),
            "2026-12-28 05:32"
        );
        assert_eq!(
            Presentation::popup("{ts:1798435941000|HH:mm|+08:00}").plain_text(),
            "13:32"
        );
        assert_eq!(
            Presentation::popup("{ts:1798435941000|HH:mm|-05:00}").plain_text(),
            "00:32"
        );
        assert_eq!(
            Presentation::popup("{ts:1798435941000|raw}").plain_text(),
            "1798435941000"
        );
        assert_eq!(
            Presentation::popup("{ts:1798435941000|short|Asia/Shanghai}").plain_text(),
            "1798435941000"
        );
        assert_eq!(
            Presentation::popup("{ts:1798435941000|bogus}").plain_text(),
            "1798435941000"
        );
        assert_eq!(
            Presentation::popup(&format!("{{ts:{}|short}}", u64::MAX)).plain_text(),
            u64::MAX.to_string()
        );

        let mut closed = Presentation::popup("{");
        closed.push_timestamp(1798435941000, Some("short"));
        assert_eq!(closed.plain_text(), "{2026-12-28 05:32Z");

        let mut literal = Presentation::popup("");
        literal.push_literal("{ts:1798435941000|short}");
        assert_eq!(literal.plain_text(), "{ts:1798435941000|short}");
    }
}
