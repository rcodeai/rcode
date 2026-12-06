//! Hot-reloadable `"frontend_cli"` configuration (`CLI-API-02`, `CLI-ACC-03`).
//!
//! Every field is optional on disk: a partial `[frontend_cli]` table merges onto
//! [`CliConfig::default`] instead of failing deserialization.

use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// Configuration namespace owned by this extension (`CLI-API-02`).
pub(crate) const CONFIG_NAMESPACE: &str = "frontend_cli";

/// User-facing terminal frontend settings (`CLI-API-02`).
///
/// Spec: CLI-API-02
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CliConfig {
    /// Text rendered before the interactive input position (prompt).
    pub prompt: String,
    /// Optional hot-reloadable history sink; switches are per-path and atomic, and `None`
    /// disables persistence (`CLI-API-04`).
    pub history_file: Option<PathBuf>,
    /// Enables transcript syntax highlighting in TUI mode (`CLI-API-02`).
    pub enable_syntax_highlighting: bool,
    /// Enables mouse-wheel scrolling in TUI mode (`CLI-API-06`).
    pub enable_mouse_scroll: bool,
    /// Renders subagent spawn/completion notices for the focused session.
    pub show_subagent_tree: bool,
    /// Renders tool start/completion notices and raw tool output chunks.
    pub show_tool_output: bool,
    /// TUI key chords; compiled only with the opt-in `tui` feature (`CLI-EXC-03`).
    #[cfg(feature = "tui")]
    pub keybindings: TuiKeybindings,
}

impl Default for CliConfig {
    fn default() -> Self {
        Self {
            prompt: "rcode> ".to_string(),
            history_file: None,
            enable_syntax_highlighting: false,
            enable_mouse_scroll: false,
            show_subagent_tree: true,
            show_tool_output: true,
            #[cfg(feature = "tui")]
            keybindings: TuiKeybindings::default(),
        }
    }
}

impl CliConfig {
    /// Validates a merged configuration section before it may become active (`CLI-API-02`).
    pub(crate) fn validate(&self) -> Result<(), String> {
        if let Some(path) = &self.history_file {
            if path.as_os_str().is_empty() {
                return Err("frontend_cli.history_file must not be empty".to_string());
            }
        }
        #[cfg(feature = "tui")]
        self.keybindings.validate()?;
        Ok(())
    }
}

/// TUI key chord names (`CLI-API-02`), e.g. `"ctrl+c"`, `"enter"`, or `"f2"`.
///
/// Spec: CLI-API-02
#[cfg(feature = "tui")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TuiKeybindings {
    pub submit: String,
    pub newline: String,
    pub clear_input: String,
    pub cancel_turn: String,
    pub next_session: String,
    pub scroll_up: String,
    pub scroll_down: String,
    pub quit: String,
}

#[cfg(feature = "tui")]
#[derive(Default, Deserialize)]
#[serde(default)]
struct TuiKeybindingsFields {
    submit: Option<String>,
    newline: Option<String>,
    clear_input: Option<String>,
    cancel_turn: Option<String>,
    next_session: Option<String>,
    scroll_up: Option<String>,
    scroll_down: Option<String>,
    quit: Option<String>,
}

#[cfg(feature = "tui")]
impl<'de> Deserialize<'de> for TuiKeybindings {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let fields = TuiKeybindingsFields::deserialize(deserializer)?;
        let defaults = Self::default();
        let submit = fields.submit.unwrap_or(defaults.submit);
        let newline = fields.newline.unwrap_or_else(|| {
            crate::keys::default_newline_for_submit(&submit).to_string()
        });
        Ok(Self {
            submit,
            newline,
            clear_input: fields.clear_input.unwrap_or(defaults.clear_input),
            cancel_turn: fields.cancel_turn.unwrap_or(defaults.cancel_turn),
            next_session: fields.next_session.unwrap_or(defaults.next_session),
            scroll_up: fields.scroll_up.unwrap_or(defaults.scroll_up),
            scroll_down: fields.scroll_down.unwrap_or(defaults.scroll_down),
            quit: fields.quit.unwrap_or(defaults.quit),
        })
    }
}

#[cfg(feature = "tui")]
impl Default for TuiKeybindings {
    fn default() -> Self {
        Self {
            submit: "enter".to_string(),
            newline: "shift+enter".to_string(),
            clear_input: "ctrl+c".to_string(),
            cancel_turn: "ctrl+c".to_string(),
            next_session: "ctrl+n".to_string(),
            scroll_up: "pageup".to_string(),
            scroll_down: "pagedown".to_string(),
            quit: "ctrl+q".to_string(),
        }
    }
}


#[cfg(feature = "tui")]
impl TuiKeybindings {
    pub(crate) fn validate(&self) -> Result<(), String> {
        crate::keys::validate(self)
    }
}
