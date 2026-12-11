//! Hot-reloadable `"frontend_cli"` configuration (`CLI-API-02`, `CLI-ACC-03`).
//!
//! Every field is optional on disk: a partial `[frontend_cli]` table merges onto
//! [`CliConfig::default`] instead of failing deserialization.

use rcode_core::{
    ConfigResolutionContext, ConfigValueError, PathExpansion, PathResolver,
};
use rcode_protocol::{
    status_template_from_raw, DEFAULT_BOTTOM_STATUS_TEMPLATE, DEFAULT_TOP_STATUS_TEMPLATE,
    DEFAULT_TURN_FOOTER_TEMPLATE,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;
use std::path::PathBuf;

/// Configuration namespace owned by this extension (`CLI-API-02`).
pub(crate) const CONFIG_NAMESPACE: &str = "frontend_cli";

pub(crate) const DEFAULT_PROMPT: &str = "rcode> ";
const DEFAULT_LOCAL_STATE_DIR: &str = "~/.rcode/local";

/// Static raw-field label used by value-free resolution failures.
const HISTORY_FILE_FIELD: &str = "history_file";

/// The declared `ExpandHome` resolution policy for `history_file`.
const HISTORY_FILE_RESOLVER: PathResolver = PathResolver::new(PathExpansion::ExpandHome);

const LOCAL_STATE_DIR_FIELD: &str = "local_state_dir";
const LOCAL_STATE_DIR_RESOLVER: PathResolver = PathResolver::new(PathExpansion::ExpandHome);

/// Samples the process home directory once for the owner's resolution lifetime.
///
/// The value is captured as a native [`PathBuf`] by the extension constructor and reused for
/// startup loading, every desired/effective validation pass, live reload, and checkpoint
/// restore comparisons.
pub(crate) fn system_home() -> Option<PathBuf> {
    #[cfg(windows)]
    const VARIABLE: &str = "USERPROFILE";
    #[cfg(not(windows))]
    const VARIABLE: &str = "HOME";
    std::env::var_os(VARIABLE)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// Resolves a present, non-null raw `history_file` through the declared `ExpandHome` policy.
pub(crate) fn resolve_history_file(
    section: &Value,
    context: &ConfigResolutionContext,
) -> Result<Option<PathBuf>, ConfigValueError> {
    let field = section
        .as_object()
        .and_then(|section| section.get(HISTORY_FILE_FIELD));
    match field {
        None | Some(Value::Null) => Ok(None),
        Some(value) => HISTORY_FILE_RESOLVER
            .resolve(value, HISTORY_FILE_FIELD, context)
            .map(Some),
    }
}

/// Owner-local raw-read failure: a malformed section, failed typed resolution, or rejected
/// merged configuration.
#[derive(Debug)]
pub(crate) enum ConfigReadError {
    /// The raw section could not be deserialized as [`CliConfig`].
    Section,
    /// A present raw field failed the declared resolver.
    Value(ConfigValueError),
    /// The resolved merged configuration failed owner validation.
    Validation(String),
}

impl fmt::Display for ConfigReadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Section => {
                write!(formatter, "invalid '{CONFIG_NAMESPACE}' configuration section")
            }
            Self::Value(error) => write!(formatter, "{error}"),
            Self::Validation(reason) => write!(formatter, "{reason}"),
        }
    }
}

/// Reads and resolves one raw `"frontend_cli"` section, including owner-resolved defaults.
pub(crate) fn read_section(
    section: Option<&Value>,
    context: &ConfigResolutionContext,
) -> Result<CliConfig, ConfigReadError> {
    let status_templates = section
        .map(|section| {
            let object = section.as_object();
            let top_status_bar = status_template_from_raw(
                object.and_then(|object| object.get("top_status_bar")),
                DEFAULT_TOP_STATUS_TEMPLATE,
            )
            .map_err(|_| ConfigReadError::Section)?;
            let status_bar = status_template_from_raw(
                object.and_then(|object| object.get("status_bar")),
                DEFAULT_BOTTOM_STATUS_TEMPLATE,
            )
            .map_err(|_| ConfigReadError::Section)?;
            let turn_footer = status_template_from_raw(
                object.and_then(|object| object.get("turn_footer")),
                DEFAULT_TURN_FOOTER_TEMPLATE,
            )
            .map_err(|_| ConfigReadError::Section)?;
            Ok::<_, ConfigReadError>((top_status_bar, status_bar, turn_footer))
        })
        .transpose()?;
    let mut config = match section {
        Some(section) => CliConfig::deserialize(section.clone()).map_err(|_| ConfigReadError::Section)?,
        None => CliConfig::default(),
    };
    if let Some((top_status_bar, status_bar, turn_footer)) = status_templates {
        config.top_status_bar = top_status_bar;
        config.status_bar = status_bar;
        config.turn_footer = turn_footer;
    }
    if let Some(section) = section {
        config.history_file = resolve_history_file(section, context).map_err(ConfigReadError::Value)?;
    }
    let local_state_dir = section
        .and_then(Value::as_object)
        .and_then(|section| section.get(LOCAL_STATE_DIR_FIELD));
    config.local_state_dir = match local_state_dir {
        Some(value) => LOCAL_STATE_DIR_RESOLVER.resolve(value, LOCAL_STATE_DIR_FIELD, context),
        None => LOCAL_STATE_DIR_RESOLVER.resolve(
            &Value::String(DEFAULT_LOCAL_STATE_DIR.to_string()),
            LOCAL_STATE_DIR_FIELD,
            context,
        ),
    }
    .map_err(ConfigReadError::Value)?;
    config.validate().map_err(ConfigReadError::Validation)?;
    Ok(config)
}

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
    /// Hot-reloadable directory containing frontend-local TUI focus state (`CLI-API-08`).
    pub local_state_dir: PathBuf,
    /// Defaults to true when omitted; explicit false disables fenced-code token styling
    /// in TUI mode (`CLI-API-02`, `CLI-API-07`).
    pub enable_syntax_highlighting: bool,
    /// Enables mouse-wheel scrolling in TUI mode (`CLI-API-06`).
    pub enable_mouse_scroll: bool,
    /// Renders subagent spawn/completion notices for the focused session.
    pub show_subagent_tree: bool,
    /// Renders tool start/completion notices and raw tool output chunks.
    pub show_tool_output: bool,
    /// Expands retained provider thinking in TUI mode (`CLI-API-07`).
    pub show_thinking: bool,
    /// Top status-bar templates resolved by the TUI (`CLI-API-07`).
    pub top_status_bar: Vec<String>,
    /// Status-bar templates resolved by the TUI (`CLI-API-07`).
    pub status_bar: Vec<String>,
    /// Independent per-turn reply footer templates in TUI mode (`CLI-API-07`).
    pub turn_footer: Vec<String>,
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
            local_state_dir: PathBuf::from(DEFAULT_LOCAL_STATE_DIR),
            enable_syntax_highlighting: true,
            enable_mouse_scroll: false,
            show_subagent_tree: true,
            show_tool_output: true,
            show_thinking: false,
            top_status_bar: DEFAULT_TOP_STATUS_TEMPLATE
                .iter()
                .map(|template| (*template).to_string())
                .collect(),
            status_bar: DEFAULT_BOTTOM_STATUS_TEMPLATE
                .iter()
                .map(|template| (*template).to_string())
                .collect(),
            turn_footer: DEFAULT_TURN_FOOTER_TEMPLATE
                .iter()
                .map(|template| (*template).to_string())
                .collect(),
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
        if self.local_state_dir.as_os_str().is_empty() {
            return Err("frontend_cli.local_state_dir must not be empty".to_string());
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn context(home: Option<&str>) -> ConfigResolutionContext {
        ConfigResolutionContext::new(home.map(PathBuf::from))
    }

    fn read(raw: Value, home: Option<&str>) -> Result<CliConfig, ConfigReadError> {
        read_section(Some(&raw), &context(home))
    }

    // CLI-ACC-03, CLI-ACC-19: omitted enables language-token styling; false remains an opt-out.
    #[test]
    fn syntax_highlighting_defaults_on_and_honors_explicit_false() {
        let absent = read_section(None, &context(Some("/home/user")))
            .expect("absent section uses defaults");
        assert!(absent.enable_syntax_highlighting);

        let omitted = read(json!({}), Some("/home/user"))
            .expect("missing field uses defaults");
        assert!(omitted.enable_syntax_highlighting);

        let disabled = read(
            json!({ "enable_syntax_highlighting": false }),
            Some("/home/user"),
        )
        .expect("explicit false deserializes");
        assert!(!disabled.enable_syntax_highlighting);
    }
    #[test]
    fn status_templates_use_shared_defaults_and_allow_empty_overrides() {
        let defaults =
            read_section(None, &context(Some("/home/user"))).expect("defaults resolve");
        assert_eq!(
            defaults.top_status_bar,
            DEFAULT_TOP_STATUS_TEMPLATE
                .iter()
                .map(|template| (*template).to_string())
                .collect::<Vec<_>>()
        );
        assert_eq!(
            defaults.status_bar,
            DEFAULT_BOTTOM_STATUS_TEMPLATE
                .iter()
                .map(|template| (*template).to_string())
                .collect::<Vec<_>>()
        );

        let configured = read(
            json!({ "top_status_bar": [], "status_bar": ["custom"] }),
            Some("/home/user"),
        )
        .expect("empty top template is valid");
        assert!(configured.top_status_bar.is_empty());
        assert_eq!(configured.status_bar, vec!["custom"]);
    }

    #[test]
    fn turn_footer_uses_shared_default_and_allows_empty_override() {
        let expected = DEFAULT_TURN_FOOTER_TEMPLATE
            .iter()
            .map(|template| (*template).to_string())
            .collect::<Vec<_>>();
        let absent_section =
            read_section(None, &context(Some("/home/user"))).expect("defaults resolve");
        assert_eq!(absent_section.turn_footer, expected);

        let omitted = read(json!({}), Some("/home/user")).expect("omitted footer uses default");
        assert_eq!(omitted.turn_footer, expected);

        let independently_configured = read(
            json!({ "top_status_bar": [], "status_bar": ["custom"] }),
            Some("/home/user"),
        )
        .expect("status bars and footer resolve independently");
        assert_eq!(independently_configured.turn_footer, expected);

        let disabled = read(
            json!({ "turn_footer": [], "status_bar": ["custom"] }),
            Some("/home/user"),
        )
        .expect("empty footer is valid");
        assert!(disabled.turn_footer.is_empty());
        assert_eq!(disabled.status_bar, vec!["custom"]);
    }

    #[test]
    fn malformed_turn_footer_templates_are_rejected_value_free() {
        for value in [json!(null), json!(["safe", 7]), json!(false), json!({})] {
            let error = read(json!({ "turn_footer": value }), Some("/home/user"))
                .expect_err("invalid footer template rejects");
            assert!(matches!(error, ConfigReadError::Section));
            assert_eq!(
                error.to_string(),
                "invalid 'frontend_cli' configuration section"
            );
        }
    }


    #[test]
    fn malformed_status_templates_are_rejected_value_free() {
        for field in ["top_status_bar", "status_bar"] {
            for value in [json!(null), json!(["safe", 7]), json!(false)] {
                let mut raw = serde_json::Map::new();
                raw.insert(field.to_string(), value);
                let error = read(Value::Object(raw), Some("/home/user"))
                    .expect_err("invalid status template rejects");
                assert!(matches!(error, ConfigReadError::Section));
                assert_eq!(
                    error.to_string(),
                    "invalid 'frontend_cli' configuration section"
                );
            }
        }
    }



    #[test]
    fn history_file_expands_a_leading_home_reference() {
        let config = read(json!({ "history_file": "~/state/cli-history" }), Some("/home/user"))
            .expect("resolution succeeds");
        assert_eq!(
            config.history_file,
            Some(PathBuf::from("/home/user/state/cli-history"))
        );
    }

    #[test]
    fn literal_absolute_and_null_history_paths_keep_their_meaning() {
        let literal = read(json!({ "history_file": "~user/state/cli-history" }), Some("/home"))
            .expect("literal resolution succeeds");
        assert_eq!(
            literal.history_file,
            Some(PathBuf::from("~user/state/cli-history"))
        );

        let relative = read(json!({ "history_file": "state/cli-history" }), Some("/home"))
            .expect("relative resolution succeeds");
        assert_eq!(relative.history_file, Some(PathBuf::from("state/cli-history")));

        let disabled = read(json!({ "history_file": null, "local_state_dir": "/local" }), None)
            .expect("null disables persistence");
        assert_eq!(disabled.history_file, None);
    }

    #[test]
    fn missing_home_rejects_only_a_home_reference() {
        let error = read(json!({ "history_file": "~/state/cli-history" }), None)
            .expect_err("missing home rejects");
        assert!(matches!(
            error,
            ConfigReadError::Value(error)
                if error.kind() == rcode_core::ConfigValueErrorKind::MissingHome
        ));

        assert!(read(json!({ "history_file": "/abs/history", "local_state_dir": "/local" }), None).is_ok());
    }

    #[test]
    fn local_state_directory_resolves_defaults_and_custom_paths() {
        let default = read_section(None, &context(Some("/home/user"))).expect("default resolves");
        assert_eq!(default.local_state_dir, PathBuf::from("/home/user/.rcode/local"));
        let custom = read(json!({ "local_state_dir": "~/custom" }), Some("/home/user"))
            .expect("custom home path resolves");
        assert_eq!(custom.local_state_dir, PathBuf::from("/home/user/custom"));
        let relative = read(json!({ "local_state_dir": "relative/local" }), None)
            .expect("relative path remains literal");
        assert_eq!(relative.local_state_dir, PathBuf::from("relative/local"));
        assert!(read(json!({ "local_state_dir": "" }), Some("/home/user")).is_err());
        assert!(read_section(None, &context(None)).is_err());
        let literal = read(json!({ "local_state_dir": "~user/local" }), None)
            .expect("another user's tilde remains literal");
        assert_eq!(literal.local_state_dir, PathBuf::from("~user/local"));
        let raw = json!({ "local_state_dir": "~/private-location" });
        let error = read_section(Some(&raw), &context(None)).expect_err("missing home rejects");
        assert!(matches!(error, ConfigReadError::Value(error)
            if error.field() == "local_state_dir" && error.kind() == rcode_core::ConfigValueErrorKind::MissingHome));
        assert!(!error.to_string().contains("private-location"));
        assert_eq!(raw["local_state_dir"], "~/private-location");
    }

    #[test]
    fn empty_resolved_history_path_is_still_rejected() {
        let error = read(json!({ "history_file": "" }), Some("/home"))
            .expect_err("empty path rejects");
        assert!(matches!(error, ConfigReadError::Validation(_)));
    }

    #[test]
    fn malformed_sections_are_value_free() {
        let error = read(json!({ "history_file": 7 }), Some("/home"))
            .expect_err("wrong type rejects");
        assert!(matches!(error, ConfigReadError::Section));
        assert_eq!(
            error.to_string(),
            "invalid 'frontend_cli' configuration section"
        );
    }
}
