//! Hot-reloadable `"frontend_cli"` configuration (`CLI-API-02`, `CLI-ACC-03`).
//!
//! Every field is optional on disk: a partial `[frontend_cli]` table merges onto
//! [`CliConfig::default`] instead of failing deserialization.

use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// Configuration namespace owned by this extension (`CLI-API-02`).
pub(crate) const CONFIG_NAMESPACE: &str = "frontend_cli";

pub(crate) const DEFAULT_PROMPT: &str = "rcode> ";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TuiColor {
    DarkGray,
    Gray,
    Black,
    White,
    Red,
    Green,
    Yellow,
    Blue,
    Magenta,
    Cyan,
    Rust,
    Rgb(u8, u8, u8),
}

pub(crate) fn parse_tui_color(value: &str) -> Option<TuiColor> {
    match value {
        "dark_gray" => Some(TuiColor::DarkGray),
        "gray" => Some(TuiColor::Gray),
        "black" => Some(TuiColor::Black),
        "white" => Some(TuiColor::White),
        "red" => Some(TuiColor::Red),
        "green" => Some(TuiColor::Green),
        "yellow" => Some(TuiColor::Yellow),
        "blue" => Some(TuiColor::Blue),
        "magenta" => Some(TuiColor::Magenta),
        "cyan" => Some(TuiColor::Cyan),
        "rust" => Some(TuiColor::Rust),
        _ => {
            let bytes = value.as_bytes();
            if bytes.len() != 7 || bytes[0] != b'#' {
                return None;
            }
            Some(TuiColor::Rgb(
                hex_pair(bytes[1], bytes[2])?,
                hex_pair(bytes[3], bytes[4])?,
                hex_pair(bytes[5], bytes[6])?,
            ))
        }
    }
}

fn hex_pair(high: u8, low: u8) -> Option<u8> {
    Some((hex_nibble(high)? << 4) | hex_nibble(low)?)
}

fn hex_nibble(value: u8) -> Option<u8> {
    match value {
        b'0'..=b'9' => Some(value - b'0'),
        b'a'..=b'f' => Some(value - b'a' + 10),
        b'A'..=b'F' => Some(value - b'A' + 10),
        _ => None,
    }
}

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
    /// Expands retained provider thinking in TUI mode (`CLI-API-07`).
    pub show_thinking: bool,
    /// Status-bar templates resolved by the TUI (`CLI-API-07`).
    pub status_bar: Vec<String>,
    /// Named or hexadecimal divider color (`CLI-API-07`).
    pub divider_color: String,
    /// TUI key chords; compiled only with the opt-in `tui` feature (`CLI-EXC-03`).
    #[cfg(feature = "tui")]
    pub keybindings: TuiKeybindings,
}

impl Default for CliConfig {
    fn default() -> Self {
        Self {
            prompt: DEFAULT_PROMPT.to_string(),
            history_file: None,
            enable_syntax_highlighting: false,
            enable_mouse_scroll: false,
            show_subagent_tree: true,
            show_tool_output: true,
            show_thinking: false,
            status_bar: vec![
                "{turn_status}".to_string(),
                "{background_busy}".to_string(),
                "{model}".to_string(),
                "config v{config_version}".to_string(),
            ],
            divider_color: "dark_gray".to_string(),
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
        if parse_tui_color(&self.divider_color).is_none() {
            return Err(
                "frontend_cli.divider_color must be a supported named color or #RRGGBB"
                    .to_string(),
            );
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
