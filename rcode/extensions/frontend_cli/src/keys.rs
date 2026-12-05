//! TUI key-chord parsing and action mapping (`CLI-API-02`, `CLI-ACC-04`).
//!
//! Compiled only with the opt-in `tui` feature (`CLI-EXC-03`).

use crate::config::TuiKeybindings;
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

/// Semantic action selected by a TUI key chord.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyAction {
    Submit,
    Newline,
    CancelTurn,
    NextSession,
    ScrollUp,
    ScrollDown,
    Quit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct KeySpec {
    code: KeyCode,
    modifiers: KeyModifiers,
}

impl KeySpec {
    fn matches(self, key: &KeyEvent) -> bool {
        self.code == key.code && self.modifiers == key.modifiers
    }
}

/// Parses one chord such as `"enter"`, `"ctrl+c"`, `"alt+left"`, `"f5"`, or `"space"`.
pub(crate) fn parse_binding(text: &str) -> Option<KeySpec> {
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    let mut parts: Vec<&str> = text.split('+').collect();
    let key_token = parts.pop()?;
    if key_token.is_empty() {
        return None;
    }
    let mut modifiers = KeyModifiers::NONE;
    for modifier in parts {
        match modifier.to_ascii_lowercase().as_str() {
            "ctrl" | "control" => modifiers |= KeyModifiers::CONTROL,
            "alt" | "option" | "opt" => modifiers |= KeyModifiers::ALT,
            "shift" => modifiers |= KeyModifiers::SHIFT,
            _ => return None,
        }
    }

    let lowered = key_token.to_ascii_lowercase();
    let code = match lowered.as_str() {
        "enter" | "return" => KeyCode::Enter,
        "esc" | "escape" => KeyCode::Esc,
        "tab" => KeyCode::Tab,
        "backspace" => KeyCode::Backspace,
        "delete" | "del" => KeyCode::Delete,
        "insert" | "ins" => KeyCode::Insert,
        "up" => KeyCode::Up,
        "down" => KeyCode::Down,
        "left" => KeyCode::Left,
        "right" => KeyCode::Right,
        "home" => KeyCode::Home,
        "end" => KeyCode::End,
        "pageup" | "page-up" => KeyCode::PageUp,
        "pagedown" | "page-down" => KeyCode::PageDown,
        "space" => KeyCode::Char(' '),
        other => {
            if let Some(digit) = other.strip_prefix('f') {
                let number = digit.parse::<u8>().ok()?;
                if !(1..=12).contains(&number) {
                    return None;
                }
                KeyCode::F(number)
            } else if key_token.chars().count() == 1 {
                let mut character = key_token.chars().next()?;
                if modifiers.contains(KeyModifiers::SHIFT) {
                    character = character.to_ascii_uppercase();
                } else {
                    character = character.to_ascii_lowercase();
                }
                KeyCode::Char(character)
            } else {
                return None;
            }
        }
    };
    Some(KeySpec { code, modifiers })
}

/// Chooses a newline chord that does not collide with the configured submit chord (`CLI-API-02`).
pub(crate) fn default_newline_for_submit(submit: &str) -> &'static str {
    if parse_binding(submit).is_some_and(|spec| {
        spec.code == KeyCode::Enter && spec.modifiers == KeyModifiers::NONE
    }) {
        "shift+enter"
    } else {
        "enter"
    }
}

/// Validated key bindings resolved from [`TuiKeybindings`].
pub(crate) struct ParsedKeybindings {
    submit: KeySpec,
    newline: KeySpec,
    cancel_turn: KeySpec,
    next_session: KeySpec,
    scroll_up: KeySpec,
    scroll_down: KeySpec,
    quit: KeySpec,
}

impl ParsedKeybindings {
    pub(crate) fn parse(bindings: &TuiKeybindings) -> Option<Self> {
        Some(Self {
            submit: parse_binding(&bindings.submit)?,
            newline: parse_binding(&bindings.newline)?,
            cancel_turn: parse_binding(&bindings.cancel_turn)?,
            next_session: parse_binding(&bindings.next_session)?,
            scroll_up: parse_binding(&bindings.scroll_up)?,
            scroll_down: parse_binding(&bindings.scroll_down)?,
            quit: parse_binding(&bindings.quit)?,
        })
    }

    /// Resolves a key event to an action; cancel/quit take precedence over editing.
    pub(crate) fn action(&self, key: &KeyEvent) -> Option<KeyAction> {
        if self.cancel_turn.matches(key) {
            Some(KeyAction::CancelTurn)
        } else if self.quit.matches(key) {
            Some(KeyAction::Quit)
        } else if self.next_session.matches(key) {
            Some(KeyAction::NextSession)
        } else if self.submit.matches(key) {
            Some(KeyAction::Submit)
        } else if self.newline.matches(key) {
            Some(KeyAction::Newline)
        } else if self.scroll_up.matches(key) {
            Some(KeyAction::ScrollUp)
        } else if self.scroll_down.matches(key) {
            Some(KeyAction::ScrollDown)
        } else {
            None
        }
    }
}

impl Default for ParsedKeybindings {
    fn default() -> Self {
        Self::parse(&TuiKeybindings::default())
            .expect("the built-in TUI keybindings are always valid")
    }
}

/// Validates non-empty, parseable, non-conflicting key chords (`CLI-API-02`).
pub(crate) fn validate(bindings: &TuiKeybindings) -> Result<(), String> {
    let named = [
        ("submit", &bindings.submit),
        ("newline", &bindings.newline),
        ("cancel_turn", &bindings.cancel_turn),
        ("next_session", &bindings.next_session),
        ("scroll_up", &bindings.scroll_up),
        ("scroll_down", &bindings.scroll_down),
        ("quit", &bindings.quit),
    ];
    let mut parsed = Vec::with_capacity(named.len());
    for (name, text) in named {
        if text.trim().is_empty() {
            return Err(format!("frontend_cli.keybindings.{name} must not be empty"));
        }
        let spec = parse_binding(text).ok_or_else(|| {
            format!("frontend_cli.keybindings.{name} is not a supported key chord")
        })?;
        parsed.push((name, spec));
    }
    for (index, (left_name, left)) in parsed.iter().enumerate() {
        for (right_name, right) in parsed.iter().skip(index + 1) {
            if left == right {
                return Err(format!(
                    "frontend_cli.keybindings.{left_name} and .{right_name} must differ"
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_supported_chords() {
        assert_eq!(
            parse_binding("enter"),
            Some(KeySpec { code: KeyCode::Enter, modifiers: KeyModifiers::NONE })
        );
        assert_eq!(
            parse_binding("Ctrl+C"),
            Some(KeySpec { code: KeyCode::Char('c'), modifiers: KeyModifiers::CONTROL })
        );
        assert_eq!(
            parse_binding("alt+left"),
            Some(KeySpec { code: KeyCode::Left, modifiers: KeyModifiers::ALT })
        );
        assert_eq!(
            parse_binding("f5"),
            Some(KeySpec { code: KeyCode::F(5), modifiers: KeyModifiers::NONE })
        );
        assert_eq!(
            parse_binding("space"),
            Some(KeySpec { code: KeyCode::Char(' '), modifiers: KeyModifiers::NONE })
        );
        assert_eq!(parse_binding("not-a-key"), None);
        assert_eq!(parse_binding("ctrl+"), None);
        assert_eq!(parse_binding("f13"), None);
    }

    #[test]
    fn default_bindings_match_the_documented_chords() {
        let defaults = TuiKeybindings::default();
        assert_eq!(defaults.submit, "enter");
        assert_eq!(defaults.newline, "shift+enter");
        assert_eq!(defaults.cancel_turn, "ctrl+c");
        assert_eq!(defaults.next_session, "ctrl+n");
        assert_eq!(defaults.scroll_up, "pageup");
        assert_eq!(defaults.scroll_down, "pagedown");
        assert_eq!(defaults.quit, "ctrl+q");
    }

    #[test]
    fn default_newline_depends_on_the_submit_chord() {
        assert_eq!(default_newline_for_submit("enter"), "shift+enter");
        assert_eq!(default_newline_for_submit("return"), "shift+enter");
        assert_eq!(default_newline_for_submit("ENTER"), "shift+enter");
        assert_eq!(default_newline_for_submit("ctrl+s"), "enter");
        assert_eq!(default_newline_for_submit(""), "enter");
        assert_eq!(default_newline_for_submit("invalid"), "enter");
    }

    #[test]
    fn default_bindings_map_to_actions() {
        let bindings = ParsedKeybindings::default();
        assert_eq!(
            bindings.action(&KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
            Some(KeyAction::Submit)
        );
        assert_eq!(
            bindings.action(&KeyEvent::new(KeyCode::Enter, KeyModifiers::SHIFT)),
            Some(KeyAction::Newline)
        );
        assert_eq!(
            bindings.action(&KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL)),
            Some(KeyAction::CancelTurn)
        );
        assert_eq!(
            bindings.action(&KeyEvent::new(KeyCode::Char('n'), KeyModifiers::CONTROL)),
            Some(KeyAction::NextSession)
        );
        assert_eq!(
            bindings.action(&KeyEvent::new(KeyCode::Char('q'), KeyModifiers::CONTROL)),
            Some(KeyAction::Quit)
        );
        assert_eq!(
            bindings.action(&KeyEvent::new(KeyCode::PageUp, KeyModifiers::NONE)),
            Some(KeyAction::ScrollUp)
        );
        assert_eq!(
            bindings.action(&KeyEvent::new(KeyCode::PageDown, KeyModifiers::NONE)),
            Some(KeyAction::ScrollDown)
        );
        assert_eq!(
            bindings.action(&KeyEvent::new(KeyCode::Char('x'), KeyModifiers::NONE)),
            None
        );
    }

    #[test]
    fn validation_rejects_invalid_and_conflicting_chords() {
        let mut bindings = TuiKeybindings::default();
        assert!(validate(&bindings).is_ok());

        bindings.submit = String::new();
        assert!(validate(&bindings).is_err());

        let mut bindings = TuiKeybindings::default();
        bindings.newline = String::new();
        assert!(validate(&bindings).is_err());

        let mut bindings = TuiKeybindings::default();
        bindings.submit = "ctrl+s".to_string();
        bindings.newline = "ctrl+s".to_string();
        assert!(validate(&bindings).is_err());

        let mut bindings = TuiKeybindings::default();
        bindings.quit = "ctrl+c".to_string();
        assert!(validate(&bindings).is_err());

        let mut bindings = TuiKeybindings::default();
        bindings.submit = "nonsense-chord".to_string();
        assert!(validate(&bindings).is_err());
    }
}
