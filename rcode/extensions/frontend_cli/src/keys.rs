//! TUI key-chord parsing and action mapping (`CLI-API-02`, `CLI-ACC-04`).
//!
//! Compiled only with the opt-in `tui` feature (`CLI-EXC-03`).

use crate::config::{TuiKeybindings, CLI_OWNER};
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use rcode_core::ConfigDiagnostic;

/// Semantic action selected by a TUI key chord.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KeyAction {
    ClearInput,
    CancelTurn,
    Quit,
    Submit,
    Newline,
    PopInjection,
    NextSession,
    ScrollUp,
    ScrollDown,
}

impl KeyAction {
    /// Priority tier (smaller numbers execute first).
    pub(crate) const fn priority(self) -> u8 {
        match self {
            Self::ClearInput => 1,
            Self::CancelTurn
            | Self::Quit
            | Self::Submit
            | Self::Newline
            | Self::PopInjection
            | Self::NextSession
            | Self::ScrollUp
            | Self::ScrollDown => 2,
        }
    }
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
    clear_input: KeySpec,
    cancel_turn: KeySpec,
    pop_injection: KeySpec,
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
            clear_input: parse_binding(&bindings.clear_input)?,
            cancel_turn: parse_binding(&bindings.cancel_turn)?,
            pop_injection: parse_binding(&bindings.pop_injection)?,
            next_session: parse_binding(&bindings.next_session)?,
            scroll_up: parse_binding(&bindings.scroll_up)?,
            scroll_down: parse_binding(&bindings.scroll_down)?,
            quit: parse_binding(&bindings.quit)?,
        })
    }

    /// Resolves matching key actions ordered by descending priority tiers (`CLI-API-02`).
    ///
    /// Priority 1 (highest): `clear_input`
    /// Priority 2: `cancel_turn`, `quit`, `submit`, `newline`, `pop_injection`,
    /// `next_session`, `scroll_up`, `scroll_down`
    pub(crate) fn matching_actions(&self, key: &KeyEvent) -> Vec<KeyAction> {
        let mut actions = Vec::with_capacity(2);
        if self.clear_input.matches(key) {
            actions.push(KeyAction::ClearInput);
        }
        if self.cancel_turn.matches(key) {
            actions.push(KeyAction::CancelTurn);
        }
        if self.quit.matches(key) {
            actions.push(KeyAction::Quit);
        }
        if self.submit.matches(key) {
            actions.push(KeyAction::Submit);
        }
        if self.newline.matches(key) {
            actions.push(KeyAction::Newline);
        }
        if self.pop_injection.matches(key) {
            actions.push(KeyAction::PopInjection);
        }
        if self.next_session.matches(key) {
            actions.push(KeyAction::NextSession);
        }
        if self.scroll_up.matches(key) {
            actions.push(KeyAction::ScrollUp);
        }
        if self.scroll_down.matches(key) {
            actions.push(KeyAction::ScrollDown);
        }
        actions
    }

    pub(crate) fn action(&self, key: &KeyEvent) -> Option<KeyAction> {
        self.matching_actions(key).into_iter().next()
    }
}

impl Default for ParsedKeybindings {
    fn default() -> Self {
        Self::parse(&TuiKeybindings::default())
            .expect("the built-in TUI keybindings are always valid")
    }
}

/// Validates non-empty, parseable, non-conflicting key chords (`CLI-API-02`).
///
/// Actions within the same priority tier must differ; actions in distinct priority tiers
/// (e.g. `clear_input` at priority 1 and `cancel_turn` at priority 2) may bind the same chord.
pub(crate) fn validate(bindings: &TuiKeybindings) -> Result<(), ConfigDiagnostic> {
    // Priority 1
    let priority_1 = [("frontend.cli.keybindings.clear_input", &bindings.clear_input)];
    // Priority 2
    let priority_2 = [
        ("frontend.cli.keybindings.submit", &bindings.submit),
        ("frontend.cli.keybindings.newline", &bindings.newline),
        ("frontend.cli.keybindings.cancel_turn", &bindings.cancel_turn),
        ("frontend.cli.keybindings.pop_injection", &bindings.pop_injection),
        ("frontend.cli.keybindings.next_session", &bindings.next_session),
        ("frontend.cli.keybindings.scroll_up", &bindings.scroll_up),
        ("frontend.cli.keybindings.scroll_down", &bindings.scroll_down),
        ("frontend.cli.keybindings.quit", &bindings.quit),
    ];

    for (field, text) in priority_1.iter().chain(priority_2.iter()) {
        if text.trim().is_empty() {
            return Err(ConfigDiagnostic::new(
                CLI_OWNER,
                *field,
                "empty_value",
                "set a non-empty supported key chord",
            ));
        }
        if parse_binding(text).is_none() {
            return Err(ConfigDiagnostic::new(
                CLI_OWNER,
                *field,
                "invalid_value",
                "use a supported key chord such as 'enter' or 'ctrl+c'",
            ));
        }
    }

    // Check uniqueness within priority 2
    let mut parsed_p2 = Vec::with_capacity(priority_2.len());
    for (field, text) in priority_2 {
        let spec = parse_binding(text).expect("validated above");
        parsed_p2.push((field, spec));
    }
    for (index, (_, left)) in parsed_p2.iter().enumerate() {
        for (right_field, right) in parsed_p2.iter().skip(index + 1) {
            if left == right {
                return Err(ConfigDiagnostic::new(
                    CLI_OWNER,
                    *right_field,
                    "duplicate_binding",
                    "use a key chord distinct from other actions in the same priority tier",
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
        assert_eq!(defaults.clear_input, "ctrl+c");
        assert_eq!(defaults.cancel_turn, "ctrl+c");
        assert_eq!(defaults.pop_injection, "ctrl+p");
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
            bindings.matching_actions(&KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL)),
            vec![KeyAction::ClearInput, KeyAction::CancelTurn]
        );
        assert_eq!(
            bindings.action(&KeyEvent::new(KeyCode::Char('p'), KeyModifiers::CONTROL)),
            Some(KeyAction::PopInjection)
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
    fn validation_rejects_invalid_and_same_tier_conflicting_chords() {
        let mut bindings = TuiKeybindings::default();
        assert!(validate(&bindings).is_ok());

        bindings.clear_input = "esc".to_string();
        assert!(validate(&bindings).is_ok());

        bindings.clear_input = "ctrl+q".to_string();
        assert!(validate(&bindings).is_ok());

        let mut bindings = TuiKeybindings::default();
        bindings.clear_input = String::new();
        let error = validate(&bindings).expect_err("empty chord rejects");
        assert_eq!(error.owner(), CLI_OWNER);
        assert_eq!(error.field(), "frontend.cli.keybindings.clear_input");
        assert_eq!(error.code(), "empty_value");

        let mut bindings = TuiKeybindings::default();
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
        bindings.pop_injection = "ctrl+s".to_string();
        bindings.submit = "ctrl+s".to_string();
        assert!(validate(&bindings).is_err());

        let mut bindings = TuiKeybindings::default();
        bindings.pop_injection = String::new();
        assert!(validate(&bindings).is_err());

        let mut bindings = TuiKeybindings::default();
        bindings.quit = "ctrl+c".to_string();
        let error = validate(&bindings).expect_err("same-tier conflict rejects");
        assert_eq!(error.field(), "frontend.cli.keybindings.quit");
        assert_eq!(error.code(), "duplicate_binding");

        let mut bindings = TuiKeybindings::default();
        bindings.submit = "nonsense-chord".to_string();
        let error = validate(&bindings).expect_err("unsupported chord rejects");
        assert_eq!(error.field(), "frontend.cli.keybindings.submit");
        assert_eq!(error.code(), "invalid_value");
    }
}
