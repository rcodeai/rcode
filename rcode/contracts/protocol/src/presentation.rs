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
                    text.push('{');
                    push_safe_text(&mut text, name, true);
                    text.push('}');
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
}
