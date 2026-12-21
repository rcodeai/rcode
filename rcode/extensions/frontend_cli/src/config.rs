//! Hot-reloadable `[frontend.cli]` configuration (`CLI-API-02`, `CLI-ACC-03`).
//!
//! CLI-owned fields are optional and merge onto [`CliConfig::default`]. Shared status templates
//! are read independently from the parent `[frontend]` table.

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

/// Parent configuration namespace containing CLI-owned settings under `frontend.cli`.
pub(crate) const CONFIG_NAMESPACE: &str = "frontend";

pub(crate) const DEFAULT_PROMPT: &str = "rcode> ";
const DEFAULT_LOCAL_STATE_DIR: &str = "~/.rcode/local";

const HISTORY_FILE_KEY: &str = "history_file";
/// Static raw-field label used by value-free resolution failures.
const HISTORY_FILE_FIELD: &str = "frontend.cli.history_file";

/// The declared `ExpandHome` resolution policy for `history_file`.
const HISTORY_FILE_RESOLVER: PathResolver = PathResolver::new(PathExpansion::ExpandHome);

const LOCAL_STATE_DIR_KEY: &str = "local_state_dir";
const LOCAL_STATE_DIR_FIELD: &str = "frontend.cli.local_state_dir";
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

/// Resolves a present, non-null raw `frontend.cli.history_file` through the declared
/// `ExpandHome` policy.
pub(crate) fn resolve_history_file(
    section: &Value,
    context: &ConfigResolutionContext,
) -> Result<Option<PathBuf>, ConfigValueError> {
    let field = section
        .as_object()
        .and_then(|section| section.get(HISTORY_FILE_KEY));
    resolve_history_file_value(field, context)
}

pub(crate) fn resolve_history_file_value(
    field: Option<&Value>,
    context: &ConfigResolutionContext,
) -> Result<Option<PathBuf>, ConfigValueError> {
    match field {
        None | Some(Value::Null) => Ok(None),
        Some(value) => HISTORY_FILE_RESOLVER
            .resolve(value, HISTORY_FILE_FIELD, context)
            .map(Some),
    }
}

pub(crate) fn resolve_local_state_dir_value(
    field: Option<&Value>,
    context: &ConfigResolutionContext,
) -> Result<PathBuf, ConfigReadError> {
    match field {
        Some(value) => LOCAL_STATE_DIR_RESOLVER
            .resolve(value, LOCAL_STATE_DIR_FIELD, context)
            .map_err(ConfigReadError::Value),
        None => {
            let default = Value::String(DEFAULT_LOCAL_STATE_DIR.to_string());
            LOCAL_STATE_DIR_RESOLVER
                .resolve(&default, LOCAL_STATE_DIR_FIELD, context)
                .map_err(ConfigReadError::Value)
        }
    }
}

/// Owner-local raw-read failure: a malformed section, failed typed resolution, or rejected
/// merged configuration.
#[derive(Debug)]
pub(crate) enum ConfigReadError {
    /// A section could not be deserialized as [`CliConfig`].
    Section(&'static str),
    /// A shared template field had the wrong shape.
    Field(&'static str),
    /// A present raw field failed the declared resolver.
    Value(ConfigValueError),
    /// The resolved merged configuration failed owner validation.
    Validation(String),
}

impl fmt::Display for ConfigReadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Section(path) => write!(formatter, "invalid '{path}' configuration section"),
            Self::Field(path) => write!(formatter, "invalid '{path}' configuration value"),
            Self::Value(error) => write!(formatter, "{error}"),
            Self::Validation(reason) => write!(formatter, "{reason}"),
        }
    }
}

/// Reads the parent `[frontend]` table and resolves its optional CLI child.
pub(crate) fn read_section(
    section: Option<&Value>,
    context: &ConfigResolutionContext,
) -> Result<ResolvedFrontendConfig, ConfigReadError> {
    let object = match section {
        Some(section) => Some(
            section
                .as_object()
                .ok_or(ConfigReadError::Section("frontend"))?,
        ),
        None => None,
    };
    let top_status_bar = status_template_from_raw(
        object.and_then(|object| object.get("top_status_bar")),
        DEFAULT_TOP_STATUS_TEMPLATE,
    )
    .map_err(|_| ConfigReadError::Field("frontend.top_status_bar"))?;
    let status_bar = status_template_from_raw(
        object.and_then(|object| object.get("status_bar")),
        DEFAULT_BOTTOM_STATUS_TEMPLATE,
    )
    .map_err(|_| ConfigReadError::Field("frontend.status_bar"))?;
    let turn_footer = status_template_from_raw(
        object.and_then(|object| object.get("turn_footer")),
        DEFAULT_TURN_FOOTER_TEMPLATE,
    )
    .map_err(|_| ConfigReadError::Field("frontend.turn_footer"))?;

    let cli_section = object.and_then(|object| object.get("cli"));
    let cli = match cli_section {
        Some(section) if !section.is_object() => {
            return Err(ConfigReadError::Section("frontend.cli"));
        }
        Some(section) => CliConfig::deserialize(section)
            .map_err(|_| ConfigReadError::Section("frontend.cli"))?,
        None => CliConfig::default(),
    };
    let mut config = ResolvedFrontendConfig {
        cli,
        shared: SharedFrontendTemplates {
            top_status_bar,
            status_bar,
            turn_footer,
        },
    };

    if let Some(section) = cli_section {
        config.cli.history_file =
            resolve_history_file(section, context).map_err(ConfigReadError::Value)?;
    }
    let local_state_dir = cli_section
        .and_then(Value::as_object)
        .and_then(|section| section.get(LOCAL_STATE_DIR_KEY));
    config.cli.local_state_dir = resolve_local_state_dir_value(local_state_dir, context)?;
    config.cli.validate().map_err(ConfigReadError::Validation)?;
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
/// TUI transcript notification grouping policy (`CLI-API-02`, `CLI-API-07`).
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum NotificationGrouping {
    #[default]
    Global,
    Normal,
    All,
    None,
}

/// User-facing terminal frontend settings (`CLI-API-02`).
///
/// Spec: CLI-API-02
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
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
    /// Default empty; TUI-only filters for global operation messages; Plain output is unchanged (`CLI-API-02`).
    pub hidden_notifications: Vec<String>,
    /// TUI transcript grouping policy; valid values are `global`, `normal`, `all`, and `none`.
    pub notification_grouping: NotificationGrouping,
    /// Renders tool start/completion notices and raw tool output chunks.
    pub show_tool_output: bool,
    /// Expands retained provider thinking in TUI mode (`CLI-API-07`).
    pub show_thinking: bool,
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
            hidden_notifications: Vec::new(),
            notification_grouping: NotificationGrouping::default(),
            show_tool_output: true,
            show_thinking: false,
            divider_color: "dark_gray".to_string(),
            #[cfg(feature = "tui")]
            keybindings: TuiKeybindings::default(),
        }
    }
}
/// Shared templates read from the parent `[frontend]` table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SharedFrontendTemplates {
    pub(crate) top_status_bar: Vec<String>,
    pub(crate) status_bar: Vec<String>,
    pub(crate) turn_footer: Vec<String>,
}

impl Default for SharedFrontendTemplates {
    fn default() -> Self {
        Self {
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
        }
    }
}

/// CLI settings together with the shared frontend templates resolved for the active config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedFrontendConfig {
    pub(crate) cli: CliConfig,
    pub(crate) shared: SharedFrontendTemplates,
}

impl Default for ResolvedFrontendConfig {
    fn default() -> Self {
        Self {
            cli: CliConfig::default(),
            shared: SharedFrontendTemplates::default(),
        }
    }
}



impl CliConfig {
    /// Returns whether an exact kind or trailing-`*` prefix matches (`CLI-API-02`).
    pub fn hides_notification(&self, kind: &str) -> bool {
        self.hidden_notifications.iter().any(|pattern| {
            pattern
                .strip_suffix('*')
                .map_or(kind == pattern.as_str(), |prefix| kind.starts_with(prefix))
        })
    }

    fn valid_hidden_notification_pattern(pattern: &str) -> bool {
        if pattern.is_empty() {
            return false;
        }
        let wildcard_count = pattern.matches('*').count();
        wildcard_count == 0 || (wildcard_count == 1 && pattern.ends_with('*'))
    }

    /// Validates a merged configuration section before it may become active (`CLI-API-02`).
    pub(crate) fn validate(&self) -> Result<(), String> {
        if let Some(path) = &self.history_file {
            if path.as_os_str().is_empty() {
                return Err("frontend.cli.history_file must not be empty".to_string());
            }
        }
        if self.local_state_dir.as_os_str().is_empty() {
            return Err("frontend.cli.local_state_dir must not be empty".to_string());
        }
        if self
            .hidden_notifications
            .iter()
            .any(|pattern| !Self::valid_hidden_notification_pattern(pattern))
        {
            return Err(
                "frontend.cli.hidden_notifications entries must be non-empty exact kinds or use one trailing '*'"
                    .to_string(),
            );
        }

        if parse_tui_color(&self.divider_color).is_none() {
            return Err(
                "frontend.cli.divider_color must be a supported named color or #RRGGBB"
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
    pub pop_injection: String,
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
    pop_injection: Option<String>,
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
            pop_injection: fields.pop_injection.unwrap_or(defaults.pop_injection),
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
            pop_injection: "ctrl+p".to_string(),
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

    fn read(raw: Value, home: Option<&str>) -> Result<ResolvedFrontendConfig, ConfigReadError> {
        let frontend = json!({ "cli": raw });
        read_section(Some(&frontend), &context(home))
    }

    fn read_frontend(
        raw: Value,
        home: Option<&str>,
    ) -> Result<ResolvedFrontendConfig, ConfigReadError> {
        read_section(Some(&raw), &context(home))
    }


    #[test]
    fn notification_grouping_defaults_to_global_and_accepts_exact_values() {
        let absent =
            read_section(None, &context(Some("/home/user"))).expect("defaults resolve");
        assert_eq!(
            absent.cli.notification_grouping,
            NotificationGrouping::Global
        );
        let serialized =
            serde_json::to_value(CliConfig::default()).expect("CLI config serializes");
        assert_eq!(serialized["notification_grouping"], "global");

        for (value, expected) in [
            ("global", NotificationGrouping::Global),
            ("normal", NotificationGrouping::Normal),
            ("all", NotificationGrouping::All),
            ("none", NotificationGrouping::None),
        ] {
            let config = read(
                json!({ "notification_grouping": value }),
                Some("/home/user"),
            )
            .expect("supported notification grouping deserializes");
            assert_eq!(config.cli.notification_grouping, expected);
            assert_eq!(
                serde_json::to_value(expected).expect("grouping serializes"),
                value
            );
        }
    }

    #[test]
    fn notification_grouping_rejects_unknown_or_noncanonical_values() {
        for value in ["Global", "mixed", ""] {
            let error = read(
                json!({ "notification_grouping": value }),
                Some("/home/user"),
            )
            .expect_err("unsupported notification grouping rejects");
            assert!(matches!(error, ConfigReadError::Section("frontend.cli")));
        }
    }

    #[test]
    fn hidden_notification_filters_default_and_match_exact_prefix_case_sensitively() {
        let defaults =
            read_section(None, &context(Some("/home/user"))).expect("defaults resolve");
        assert!(defaults.cli.hidden_notifications.is_empty());
        assert!(!defaults.cli.hides_notification("session.create"));

        let configured = read(
            json!({
                "hidden_notifications": ["session.create", "model.catalog.*"]
            }),
            Some("/home/user"),
        )
        .expect("exact and prefix filters are valid");
        assert!(configured.cli.hides_notification("session.create"));
        assert!(!configured
            .cli
            .hides_notification("session.create.extra"));
        assert!(configured
            .cli
            .hides_notification("model.catalog.refresh"));
        assert!(!configured
            .cli
            .hides_notification("Model.catalog.refresh"));
        assert!(!configured
            .cli
            .hides_notification("model.catalogue.refresh"));

        let all = read(json!({ "hidden_notifications": ["*"] }), Some("/home/user"))
            .expect("bare wildcard is valid");
        assert!(all.cli.hides_notification("session.create"));

        let serialized =
            serde_json::to_value(CliConfig::default()).expect("CLI config serializes");
        assert_eq!(serialized["hidden_notifications"], json!([]));
    }

    #[test]
    fn hidden_notification_filters_reject_empty_and_invalid_wildcards() {
        for pattern in ["", "*foo", "foo*bar", "foo**", "**", "foo*bar*"] {
            let error = read(
                json!({ "hidden_notifications": [pattern] }),
                Some("/home/user"),
            )
            .expect_err("invalid filter rejects");
            assert!(matches!(error, ConfigReadError::Validation(_)));
            assert_eq!(
                error.to_string(),
                "frontend.cli.hidden_notifications entries must be non-empty exact kinds or use one trailing '*'"
            );
        }
    }

    // CLI-ACC-03, CLI-ACC-19: omitted enables language-token styling; false remains an opt-out.
    #[test]
    fn syntax_highlighting_defaults_on_and_honors_explicit_false() {
        let absent = read_section(None, &context(Some("/home/user")))
            .expect("absent section uses defaults");
        assert!(absent.cli.enable_syntax_highlighting);

        let omitted = read(json!({}), Some("/home/user"))
            .expect("missing field uses defaults");
        assert!(omitted.cli.enable_syntax_highlighting);

        let disabled = read(
            json!({ "enable_syntax_highlighting": false }),
            Some("/home/user"),
        )
        .expect("explicit false deserializes");
        assert!(!disabled.cli.enable_syntax_highlighting);
    }
    #[test]
    fn cli_config_serialization_contains_only_cli_fields() {
        let config = serde_json::to_value(CliConfig::default()).expect("CLI config serializes");
        assert!(config.get("prompt").is_some());
        for shared_field in ["top_status_bar", "status_bar", "turn_footer"] {
            assert!(
                config.get(shared_field).is_none(),
                "CLI config must not serialize shared field {shared_field}"
            );
        }
    }
    #[test]
    fn status_templates_use_shared_defaults_and_allow_empty_overrides() {
        let defaults =
            read_section(None, &context(Some("/home/user"))).expect("defaults resolve");
        assert_eq!(
            defaults.shared.top_status_bar,
            DEFAULT_TOP_STATUS_TEMPLATE
                .iter()
                .map(|template| (*template).to_string())
                .collect::<Vec<_>>()
        );
        assert_eq!(
            defaults.shared.status_bar,
            DEFAULT_BOTTOM_STATUS_TEMPLATE
                .iter()
                .map(|template| (*template).to_string())
                .collect::<Vec<_>>()
        );

        let configured = read_frontend(
            json!({ "top_status_bar": [], "status_bar": ["custom"] }),
            Some("/home/user"),
        )
        .expect("empty top template is valid");
        assert!(configured.shared.top_status_bar.is_empty());
        assert_eq!(configured.shared.status_bar, vec!["custom"]);
    }

    #[test]
    fn partial_cli_config_reads_shared_templates_from_the_frontend_parent() {
        let config = read_frontend(
            json!({
                "top_status_bar": ["shared top"],
                "status_bar": ["shared bottom"],
                "turn_footer": ["shared footer"],
                "cli": { "prompt": "custom> ", "top_status_bar": 7 }
            }),
            Some("/home/user"),
        )
        .expect("partial CLI and shared settings resolve independently");

        assert_eq!(config.cli.prompt, "custom> ");
        assert!(config.cli.history_file.is_none());
        assert!(config.cli.enable_syntax_highlighting);
        assert_eq!(config.shared.top_status_bar, vec!["shared top"]);
        assert_eq!(config.shared.status_bar, vec!["shared bottom"]);
        assert_eq!(config.shared.turn_footer, vec!["shared footer"]);
    }


    #[test]
    fn turn_footer_uses_shared_default_and_allows_empty_override() {
        let expected = DEFAULT_TURN_FOOTER_TEMPLATE
            .iter()
            .map(|template| (*template).to_string())
            .collect::<Vec<_>>();
        let absent_section =
            read_section(None, &context(Some("/home/user"))).expect("defaults resolve");
        assert_eq!(absent_section.shared.turn_footer, expected);

        let omitted = read_frontend(json!({}), Some("/home/user")).expect("omitted footer defaults");
        assert_eq!(omitted.shared.turn_footer, expected);

        let independently_configured = read_frontend(
            json!({ "top_status_bar": [], "status_bar": ["custom"] }),
            Some("/home/user"),
        )
        .expect("status bars and footer resolve independently");
        assert_eq!(independently_configured.shared.turn_footer, expected);

        let disabled = read_frontend(
            json!({ "turn_footer": [], "status_bar": ["custom"] }),
            Some("/home/user"),
        )
        .expect("empty footer is valid");
        assert!(disabled.shared.turn_footer.is_empty());
        assert_eq!(disabled.shared.status_bar, vec!["custom"]);
    }

    #[test]
    fn malformed_turn_footer_templates_are_rejected_with_the_canonical_path() {
        for value in [json!(null), json!(["safe", 7]), json!(false), json!({})] {
            let error = read_frontend(json!({ "turn_footer": value }), Some("/home/user"))
                .expect_err("invalid footer template rejects");
            assert!(matches!(error, ConfigReadError::Field("frontend.turn_footer")));
            assert_eq!(
                error.to_string(),
                "invalid 'frontend.turn_footer' configuration value"
            );
        }
    }


    #[test]
    fn malformed_status_templates_are_rejected_with_the_canonical_path() {
        for (field, path) in [
            ("top_status_bar", "frontend.top_status_bar"),
            ("status_bar", "frontend.status_bar"),
        ] {
            for value in [json!(null), json!(["safe", 7]), json!(false)] {
                let mut raw = serde_json::Map::new();
                raw.insert(field.to_string(), value);
                let error = read_frontend(Value::Object(raw), Some("/home/user"))
                    .expect_err("invalid status template rejects");
                assert!(matches!(error, ConfigReadError::Field(actual) if actual == path));
                assert_eq!(
                    error.to_string(),
                    format!("invalid '{path}' configuration value")
                );
            }
        }
    }



    #[test]
    fn history_file_expands_a_leading_home_reference() {
        let config = read(json!({ "history_file": "~/state/cli-history" }), Some("/home/user"))
            .expect("resolution succeeds");
        assert_eq!(
            config.cli.history_file,
            Some(PathBuf::from("/home/user/state/cli-history"))
        );
    }

    #[test]
    fn literal_absolute_and_null_history_paths_keep_their_meaning() {
        let literal = read(json!({ "history_file": "~user/state/cli-history" }), Some("/home"))
            .expect("literal resolution succeeds");
        assert_eq!(
            literal.cli.history_file,
            Some(PathBuf::from("~user/state/cli-history"))
        );

        let relative = read(json!({ "history_file": "state/cli-history" }), Some("/home"))
            .expect("relative resolution succeeds");
        assert_eq!(relative.cli.history_file, Some(PathBuf::from("state/cli-history")));

        let disabled = read(json!({ "history_file": null, "local_state_dir": "/local" }), None)
            .expect("null disables persistence");
        assert_eq!(disabled.cli.history_file, None);
    }

    #[test]
    fn missing_home_rejects_only_a_home_reference() {
        let error = read(json!({ "history_file": "~/state/cli-history" }), None)
            .expect_err("missing home rejects");
        assert!(matches!(
            error,
            ConfigReadError::Value(error)
                if error.field() == "frontend.cli.history_file"
                    && error.kind() == rcode_core::ConfigValueErrorKind::MissingHome
        ));

        assert!(read(json!({ "history_file": "/abs/history", "local_state_dir": "/local" }), None).is_ok());
    }

    #[test]
    fn local_state_directory_resolves_defaults_and_custom_paths() {
        let default = read_section(None, &context(Some("/home/user"))).expect("default resolves");
        assert_eq!(default.cli.local_state_dir, PathBuf::from("/home/user/.rcode/local"));
        let custom = read(json!({ "local_state_dir": "~/custom" }), Some("/home/user"))
            .expect("custom home path resolves");
        assert_eq!(custom.cli.local_state_dir, PathBuf::from("/home/user/custom"));
        let relative = read(json!({ "local_state_dir": "relative/local" }), None)
            .expect("relative path remains literal");
        assert_eq!(relative.cli.local_state_dir, PathBuf::from("relative/local"));
        assert!(read(json!({ "local_state_dir": "" }), Some("/home/user")).is_err());
        assert!(read_section(None, &context(None)).is_err());
        let literal = read(json!({ "local_state_dir": "~user/local" }), None)
            .expect("another user's tilde remains literal");
        assert_eq!(literal.cli.local_state_dir, PathBuf::from("~user/local"));
        let raw = json!({ "local_state_dir": "~/private-location" });
        let frontend = json!({ "cli": raw });
        let error = read_section(Some(&frontend), &context(None)).expect_err("missing home rejects");
        assert!(matches!(error, ConfigReadError::Value(error)
            if error.field() == "frontend.cli.local_state_dir" && error.kind() == rcode_core::ConfigValueErrorKind::MissingHome));
        assert!(!error.to_string().contains("private-location"));
        assert_eq!(frontend["cli"]["local_state_dir"], "~/private-location");
    }

    #[test]
    fn empty_resolved_history_path_is_still_rejected() {
        let error = read(json!({ "history_file": "" }), Some("/home"))
            .expect_err("empty path rejects");
        assert!(matches!(error, ConfigReadError::Validation(_)));
    }

    #[cfg(feature = "tui")]
    #[test]
    fn partial_keybindings_default_and_override_pop_injection() {
        let defaults = read(json!({}), Some("/home/user")).expect("default keybindings resolve");
        assert_eq!(defaults.cli.keybindings.pop_injection, "ctrl+p");

        let custom = read(
            json!({ "keybindings": { "pop_injection": "ctrl+r" } }),
            Some("/home/user"),
        )
        .expect("partial keybindings deserialize");
        assert_eq!(custom.cli.keybindings.pop_injection, "ctrl+r");
        assert_eq!(custom.cli.keybindings.submit, "enter");
        assert_eq!(custom.cli.keybindings.newline, "shift+enter");
    }

    #[test]
    fn malformed_sections_are_value_free() {
        let error = read(json!({ "history_file": 7 }), Some("/home"))
            .expect_err("wrong type rejects");
        assert!(matches!(
            error,
            ConfigReadError::Section("frontend.cli")
        ));
        assert_eq!(
            error.to_string(),
            "invalid 'frontend.cli' configuration section"
        );

        let error = read_frontend(json!(false), Some("/home"))
            .expect_err("malformed frontend parent rejects");
        assert!(matches!(error, ConfigReadError::Section("frontend")));
        let error = read_frontend(json!({ "cli": ["rcode> "] }), Some("/home"))
            .expect_err("array is not a CLI config object");
        assert!(matches!(error, ConfigReadError::Section("frontend.cli")));
        assert_eq!(
            error.to_string(),
            "invalid 'frontend.cli' configuration section"
        );

    }
}
