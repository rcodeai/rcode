//! Hot-reloadable `[frontend.cli]` configuration (`CLI-API-02`, `CLI-ACC-03`).
//!
//! CLI-owned fields are optional and merge onto [`CliConfig::default`]. Shared status templates
//! are read independently from the parent `[frontend]` table.

use rcode_core::{
    ConfigDiagnostic, ConfigResolutionContext, ConfigValueError, ConfigValueErrorKind,
    PathExpansion, PathResolver, Scope,
};
use rcode_protocol::{
    scan_status_template, status_template_from_raw, DataRoot, StatusTemplateToken,
    DEFAULT_BOTTOM_STATUS_TEMPLATE, DEFAULT_TOP_STATUS_TEMPLATE, DEFAULT_TURN_FOOTER_TEMPLATE,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

/// Parent configuration namespace containing CLI-owned settings under `frontend.cli`.
pub(crate) const CONFIG_NAMESPACE: &str = "frontend";
/// Static owner label for CLI-owned configuration fields.
pub(crate) const CLI_OWNER: &str = "frontend_cli";
/// Static owner label for shared `[frontend]` template fields.
pub(crate) const SHARED_OWNER: &str = "frontend_shared";

pub(crate) const DEFAULT_PROMPT: &str = "rcode> ";
/// Placeholder for `CliConfig::default()`; `read_section_with_root` always derives the
/// omitted `local_state_dir` from the canonical `DataRoot`.
const DEFAULT_LOCAL_STATE_DIR: &str = "";

const HISTORY_FILE_KEY: &str = "history_file";
/// Static raw-field label used by value-free resolution failures.
const HISTORY_FILE_FIELD: &str = "frontend.cli.history_file";

/// The declared `ExpandHome` resolution policy for `history_file`.
const HISTORY_FILE_RESOLVER: PathResolver = PathResolver::new(PathExpansion::ExpandHome);

const LOCAL_STATE_DIR_KEY: &str = "local_state_dir";
const LOCAL_STATE_DIR_FIELD: &str = "frontend.cli.local_state_dir";
const LOCAL_STATE_DIR_RESOLVER: PathResolver = PathResolver::new(PathExpansion::ExpandHome);

const PROMPT_FIELD: &str = "frontend.cli.prompt";

/// Returns the single layout slot in one raw TUI prompt template (`CLI-API-07`).
///
/// Row templates allow at most one `{fill}` or `{fill:c}` slot and forbid `{input}`;
/// editor templates require exactly one unescaped `{input}` slot and forbid fill. The
/// returned byte range includes the braces and the character is the fill character or a
/// space for input. Escaped braces and style tags follow the shared protocol scanner.
#[cfg_attr(not(any(feature = "tui", test)), allow(dead_code))]
pub(crate) fn prompt_slot(
    text: &str,
    editor: bool,
) -> Result<Option<(std::ops::Range<usize>, char)>, String> {
    if text
        .chars()
        .any(|character| matches!(character, '\r' | '\n'))
    {
        return Err("prompt layout templates must be single-line".to_string());
    }

    let mut slot = None;
    let mut offset = 0usize;
    let mut after_unclosed_brace = false;
    for token in scan_status_template(text) {
        match token {
            StatusTemplateToken::Literal(literal) => {
                if after_unclosed_brace {
                    after_unclosed_brace = false;
                    if is_unterminated_layout_tag(literal) {
                        return Err("malformed prompt layout tag".to_string());
                    }
                }
                if literal == "{" {
                    after_unclosed_brace = true;
                }
                offset += literal.len();
            }
            StatusTemplateToken::EscapedBrace(_) => {
                offset += 2;
            }
            StatusTemplateToken::Style(_) => {
                let Some(closing) = text[offset..].find('}') else {
                    return Err("malformed prompt style tag".to_string());
                };
                offset += closing + 1;
            }
            StatusTemplateToken::Placeholder(expression) => {
                let start = offset;
                let end = start + expression.len() + 2;
                offset = end;
                let fill = if expression == "input" {
                    if !editor {
                        return Err("row templates must not contain {input}".to_string());
                    }
                    ' '
                } else if expression == "fill" {
                    if editor {
                        return Err("editor templates must not contain a fill slot".to_string());
                    }
                    ' '
                } else if let Some(character) = expression.strip_prefix("fill:") {
                    if editor {
                        return Err("editor templates must not contain a fill slot".to_string());
                    }
                    parse_prompt_fill(character)?
                } else if expression.starts_with("input:") {
                    return Err("malformed {input} slot".to_string());
                } else {
                    continue;
                };
                if slot.is_some() {
                    return Err("prompt layout templates allow at most one slot".to_string());
                }
                slot = Some((start..end, fill));
            }
        }
    }
    if editor && slot.is_none() {
        return Err("editor templates require exactly one {input} slot".to_string());
    }
    Ok(slot)
}

#[cfg_attr(not(any(feature = "tui", test)), allow(dead_code))]
fn is_unterminated_layout_tag(literal: &str) -> bool {
    literal == "fill"
        || literal.starts_with("fill:")
        || literal == "input"
        || literal.starts_with("input:")
}

#[cfg_attr(not(any(feature = "tui", test)), allow(dead_code))]
fn parse_prompt_fill(rest: &str) -> Result<char, String> {
    let mut characters = rest.chars();
    let Some(character) = characters.next() else {
        return Err("fill slots require one printable display cell".to_string());
    };
    if characters.next().is_some() || !is_printable_display_cell(character) {
        return Err("fill slots require one printable display cell".to_string());
    }
    Ok(character)
}

#[cfg_attr(not(any(feature = "tui", test)), allow(dead_code))]
fn is_printable_display_cell(character: char) -> bool {
    if character.is_control() || (character.is_whitespace() && character != ' ') {
        return false;
    }
    #[cfg(feature = "tui")]
    {
        let mut utf8 = [0u8; 4];
        let text = character.encode_utf8(&mut utf8);
        ratatui::text::Span::raw(&*text).width() == 1
    }
    #[cfg(not(feature = "tui"))]
    {
        true
    }
}

/// Samples the process home directory once for the owner's resolution lifetime.
///
/// The value is captured as a native [`PathBuf`] by the extension constructor and reused for
/// startup loading, every desired/effective validation pass, and live reload.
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

/// Returns the canonical root registered on root `Services`, or the Protocol default
/// selector over the extension's injected home (`PROTO-API-15`).
pub(crate) fn canonical_data_root(
    scope: &Scope,
    context: &ConfigResolutionContext,
) -> Option<Arc<DataRoot>> {
    if let Some(root) = scope.service::<DataRoot>() {
        return Some(root);
    }
    DataRoot::resolve(None, None, None, context.home_dir())
        .ok()
        .flatten()
        .map(Arc::new)
}

/// Resolves a present raw `frontend.cli.local_state_dir` through `ExpandHome`, or derives the
/// omitted default from the canonical `DataRoot` as `<data_root>/local` (`CLI-API-08`,
/// `PROTO-API-15`).
pub(crate) fn resolve_local_state_dir_value(
    field: Option<&Value>,
    context: &ConfigResolutionContext,
    data_root: Option<&DataRoot>,
) -> Result<PathBuf, ConfigReadError> {
    match field {
        Some(value) => LOCAL_STATE_DIR_RESOLVER
            .resolve(value, LOCAL_STATE_DIR_FIELD, context)
            .map_err(ConfigReadError::Value),
        None => {
            let root = match data_root {
                Some(root) => Some(root.path().to_path_buf()),
                None => DataRoot::resolve(None, None, None, context.home_dir())
                    .ok()
                    .flatten()
                    .map(|root| root.path().to_path_buf()),
            };
            root.map(|root| root.join("local")).ok_or_else(|| {
                ConfigReadError::Value(ConfigValueError::new(
                    LOCAL_STATE_DIR_FIELD,
                    ConfigValueErrorKind::MissingHome,
                ))
            })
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
    /// A CLI-owned field had the wrong JSON type.
    CliField(&'static str),
    /// A present raw field failed the declared resolver.
    Value(ConfigValueError),
    /// The resolved merged configuration failed owner validation.
    Validation(ConfigDiagnostic),
}

impl ConfigReadError {
    /// Projects this failure into a value-free actionable owner diagnostic (`CTR-API-05`).
    pub(crate) fn into_diagnostic(self) -> ConfigDiagnostic {
        match self {
            Self::Section("frontend") => ConfigDiagnostic::new(
                SHARED_OWNER,
                "frontend",
                "invalid_section",
                "configure [frontend] as a table",
            ),
            Self::Section(path) => ConfigDiagnostic::new(
                CLI_OWNER,
                path,
                "invalid_section",
                "configure [frontend.cli] as a table with valid field types",
            ),
            Self::Field(path) => ConfigDiagnostic::new(
                SHARED_OWNER,
                path,
                "invalid_type",
                shared_template_guidance(path),
            ),
            Self::CliField(path) => ConfigDiagnostic::new(
                CLI_OWNER,
                path,
                "invalid_type",
                cli_field_guidance(path),
            ),
            Self::Value(error) => ConfigDiagnostic::new(
                CLI_OWNER,
                error.field(),
                error.kind().code(),
                path_value_guidance(error.kind()),
            ),
            Self::Validation(diagnostic) => diagnostic,
        }
    }
}

fn shared_template_guidance(path: &'static str) -> &'static str {
    match path {
        "frontend.top_status_bar" | "frontend.status_bar" => {
            "use an array of status template strings"
        }
        "frontend.turn_footer" => "use an array of turn footer template strings",
        _ => "use an array of template strings",
    }
}

fn cli_field_guidance(path: &'static str) -> &'static str {
    match path {
        "frontend.cli.prompt" | "frontend.cli.divider_color" => "use a string",
        "frontend.cli.history_file" => "use a string path or null",
        "frontend.cli.local_state_dir" => "use a string directory path",
        "frontend.cli.enable_syntax_highlighting"
        | "frontend.cli.enable_mouse_scroll"
        | "frontend.cli.show_subagent_tree"
        | "frontend.cli.show_tool_output"
        | "frontend.cli.show_thinking"
        | "frontend.cli.merge_notifications" => "use true or false",
        "frontend.cli.hidden_notifications" => "use an array of strings",
        "frontend.cli.notification_grouping" => {
            "use one of global, normal, all, or none"
        }
        "frontend.cli.tool_result_mode" => "use one of hidden, brief, or full",
        "frontend.cli.tui_prompt" => "configure TUI prompt layouts as a table",
        "frontend.cli.tui_prompt.header" | "frontend.cli.tui_prompt.footer" => {
            "use an array of single-line layout strings"
        }
        "frontend.cli.tui_prompt.line"
        | "frontend.cli.tui_prompt.single"
        | "frontend.cli.tui_prompt.first"
        | "frontend.cli.tui_prompt.middle"
        | "frontend.cli.tui_prompt.last" => "use a single-line layout string",
        "frontend.cli.keybindings" => "configure keybindings as a table of key chords",
        "frontend.cli.keybindings.submit"
        | "frontend.cli.keybindings.newline"
        | "frontend.cli.keybindings.clear_input"
        | "frontend.cli.keybindings.cancel_turn"
        | "frontend.cli.keybindings.pop_injection"
        | "frontend.cli.keybindings.next_session"
        | "frontend.cli.keybindings.scroll_up"
        | "frontend.cli.keybindings.scroll_down"
        | "frontend.cli.keybindings.quit" => "use a string key chord",
        _ => "use a value of the expected type",
    }
}

fn path_value_guidance(kind: ConfigValueErrorKind) -> &'static str {
    match kind {
        ConfigValueErrorKind::InvalidType => "use a string path",
        ConfigValueErrorKind::InvalidSyntax => "use a supported path spelling",
        ConfigValueErrorKind::UnsupportedUnit => "use a supported unit for this field",
        ConfigValueErrorKind::InvalidValue => "use a non-empty path",
        ConfigValueErrorKind::MissingHome => {
            "cannot expand '~' without a home directory; use an absolute or relative path"
        }
        ConfigValueErrorKind::Overflow => "use a path within the supported length",
        ConfigValueErrorKind::InexactConversion => {
            "use a value that converts exactly to the field unit"
        }
    }
}

impl fmt::Display for ConfigReadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Section(path) => write!(formatter, "invalid '{path}' configuration section"),
            Self::Field(path) | Self::CliField(path) => {
                write!(formatter, "invalid '{path}' configuration value")
            }
            Self::Value(error) => write!(formatter, "{error}"),
            Self::Validation(diagnostic) => write!(formatter, "{diagnostic}"),
        }
    }
}

#[cfg(test)]
/// Reads the parent `[frontend]` table and resolves its optional CLI child.
pub(crate) fn read_section(
    section: Option<&Value>,
    context: &ConfigResolutionContext,
) -> Result<ResolvedFrontendConfig, ConfigReadError> {
    read_section_with_root(section, context, None)
}

/// Reads `[frontend]` with an explicitly selected canonical data root for the omitted
/// `local_state_dir` default (`PROTO-API-15`).
pub(crate) fn read_section_with_root(
    section: Option<&Value>,
    context: &ConfigResolutionContext,
    data_root: Option<&DataRoot>,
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
        Some(section) => {
            validate_cli_field_types(section)?;
            CliConfig::deserialize(section)
                .map_err(|_| ConfigReadError::Section("frontend.cli"))?
        }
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
    config.cli.local_state_dir = resolve_local_state_dir_value(local_state_dir, context, data_root)?;
    config.cli.validate().map_err(ConfigReadError::Validation)?;
    Ok(config)
}

fn validate_cli_field_types(section: &Value) -> Result<(), ConfigReadError> {
    let Some(object) = section.as_object() else {
        return Err(ConfigReadError::Section("frontend.cli"));
    };
    for (key, field) in [
        ("prompt", "frontend.cli.prompt"),
        ("divider_color", "frontend.cli.divider_color"),
        ("local_state_dir", "frontend.cli.local_state_dir"),
    ] {
        match object.get(key) {
            None | Some(Value::String(_)) => {}
            Some(_) => return Err(ConfigReadError::CliField(field)),
        }
    }
    match object.get("history_file") {
        None | Some(Value::String(_)) | Some(Value::Null) => {}
        Some(_) => return Err(ConfigReadError::CliField("frontend.cli.history_file")),
    }
    for (key, field) in [
        ("enable_syntax_highlighting", "frontend.cli.enable_syntax_highlighting"),
        ("enable_mouse_scroll", "frontend.cli.enable_mouse_scroll"),
        ("show_subagent_tree", "frontend.cli.show_subagent_tree"),
        ("show_tool_output", "frontend.cli.show_tool_output"),
        ("show_thinking", "frontend.cli.show_thinking"),
        ("merge_notifications", "frontend.cli.merge_notifications"),
    ] {
        match object.get(key) {
            None | Some(Value::Bool(_)) => {}
            Some(_) => return Err(ConfigReadError::CliField(field)),
        }
    }
    match object.get("hidden_notifications") {
        None => {}
        Some(Value::Array(entries)) if entries.iter().all(Value::is_string) => {}
        Some(_) => {
            return Err(ConfigReadError::CliField(
                "frontend.cli.hidden_notifications",
            ))
        }
    }
    match object.get("notification_grouping") {
        None | Some(Value::String(_)) => {}
        Some(_) => {
            return Err(ConfigReadError::CliField(
                "frontend.cli.notification_grouping",
            ))
        }
    }
    match object.get("tool_result_mode") {
        None => {}
        Some(Value::String(value)) if ToolResultMode::parse(value).is_some() => {}
        Some(_) => return Err(ConfigReadError::CliField("frontend.cli.tool_result_mode")),
    }
    #[cfg(feature = "tui")]
    match object.get("tui_prompt") {
        None => {}
        Some(Value::Object(prompt)) => {
            for (key, field) in [
                ("header", "frontend.cli.tui_prompt.header"),
                ("footer", "frontend.cli.tui_prompt.footer"),
            ] {
                match prompt.get(key) {
                    None => {}
                    Some(Value::Array(entries)) if entries.iter().all(Value::is_string) => {}
                    Some(_) => return Err(ConfigReadError::CliField(field)),
                }
            }
            for (key, field) in [
                ("line", "frontend.cli.tui_prompt.line"),
                ("single", "frontend.cli.tui_prompt.single"),
                ("first", "frontend.cli.tui_prompt.first"),
                ("middle", "frontend.cli.tui_prompt.middle"),
                ("last", "frontend.cli.tui_prompt.last"),
            ] {
                match prompt.get(key) {
                    None | Some(Value::String(_)) | Some(Value::Null) => {}
                    Some(_) => return Err(ConfigReadError::CliField(field)),
                }
            }
        }
        Some(_) => return Err(ConfigReadError::CliField("frontend.cli.tui_prompt")),
    }
    #[cfg(feature = "tui")]
    match object.get("keybindings") {
        None => {}
        Some(Value::Object(keybindings)) => {
            for (key, field) in [
                ("submit", "frontend.cli.keybindings.submit"),
                ("newline", "frontend.cli.keybindings.newline"),
                ("clear_input", "frontend.cli.keybindings.clear_input"),
                ("cancel_turn", "frontend.cli.keybindings.cancel_turn"),
                ("pop_injection", "frontend.cli.keybindings.pop_injection"),
                ("next_session", "frontend.cli.keybindings.next_session"),
                ("scroll_up", "frontend.cli.keybindings.scroll_up"),
                ("scroll_down", "frontend.cli.keybindings.scroll_down"),
                ("quit", "frontend.cli.keybindings.quit"),
            ] {
                match keybindings.get(key) {
                    None | Some(Value::String(_)) | Some(Value::Null) => {}
                    Some(_) => return Err(ConfigReadError::CliField(field)),
                }
            }
        }
        Some(_) => return Err(ConfigReadError::CliField("frontend.cli.keybindings")),
    }
    Ok(())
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

/// Independently hot-reloadable TUI prompt layout templates (`CLI-API-02`, `CLI-API-07`).
///
/// Spec: CLI-API-02
#[cfg(feature = "tui")]
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct TuiPromptConfig {
    /// Fixed rows above the scrolling editor; each row forbids `{input}` and allows at
    /// most one `{fill}` or `{fill:c}` slot.
    pub header: Vec<String>,
    /// Fixed rows below the scrolling editor; same grammar as `header`.
    pub footer: Vec<String>,
    /// Editor template for every visual row; requires exactly one `{input}`.
    pub line: Option<String>,
    /// Editor template for a single visual row.
    pub single: Option<String>,
    /// Editor template for the first of multiple visual rows.
    pub first: Option<String>,
    /// Editor template for a middle visual row.
    pub middle: Option<String>,
    /// Editor template for the last of multiple visual rows.
    pub last: Option<String>,
}

#[cfg(feature = "tui")]
impl TuiPromptConfig {
    fn validate(&self) -> Result<(), ConfigDiagnostic> {
        for (field, template) in [
            ("frontend.cli.tui_prompt.line", self.line.as_deref()),
            ("frontend.cli.tui_prompt.single", self.single.as_deref()),
            ("frontend.cli.tui_prompt.first", self.first.as_deref()),
            ("frontend.cli.tui_prompt.middle", self.middle.as_deref()),
            ("frontend.cli.tui_prompt.last", self.last.as_deref()),
        ] {
            if let Some(template) = template {
                if prompt_slot(template, true).is_err() {
                    return Err(prompt_layout_diagnostic(field, true));
                }
            }
        }
        for (field, rows) in [
            ("frontend.cli.tui_prompt.header", &self.header),
            ("frontend.cli.tui_prompt.footer", &self.footer),
        ] {
            for row in rows {
                if prompt_slot(row, false).is_err() {
                    return Err(prompt_layout_diagnostic(field, false));
                }
            }
        }
        Ok(())
    }
}

#[cfg(feature = "tui")]
fn prompt_layout_diagnostic(field: &'static str, editor: bool) -> ConfigDiagnostic {
    ConfigDiagnostic::new(
        CLI_OWNER,
        field,
        "invalid_value",
        if editor {
            "use a single-line template with exactly one {input} slot and no fill slot"
        } else {
            "use single-line rows without {input} and at most one printable {fill} or {fill:c} slot"
        },
    )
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

/// How much of a tool result frame the TUI renders (`CLI-API-02`, `CLI-API-10`).
///
/// Spec: CLI-API-02
#[derive(Debug, Clone, Copy, Default, Hash, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ToolResultMode {
    Hidden,
    #[default]
    Brief,
    Full,
}

impl ToolResultMode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Hidden => "hidden",
            Self::Brief => "brief",
            Self::Full => "full",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        match value {
            "hidden" => Some(Self::Hidden),
            "brief" => Some(Self::Brief),
            "full" => Some(Self::Full),
            _ => None,
        }
    }

    /// Cycles hidden -> brief -> full -> hidden for the TUI-local override.
    #[cfg(any(feature = "tui", test))]
    pub(crate) fn next(self) -> Self {
        match self {
            Self::Hidden => Self::Brief,
            Self::Brief => Self::Full,
            Self::Full => Self::Hidden,
        }
    }
}

/// User-facing terminal frontend settings (`CLI-API-02`).
///
/// Spec: CLI-API-02
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct CliConfig {
    /// Single-line style-formatted prompt for Plain, TUI command echoes, and editor fallback.
    pub prompt: String,
    /// Independently hot-reloadable TUI layout templates (`CLI-API-07`).
    #[cfg(feature = "tui")]
    pub tui_prompt: TuiPromptConfig,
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
    /// Default true; folds repeated visible TUI operation notices within each notification
    /// region (`CLI-API-02`, `CLI-API-06`).
    pub merge_notifications: bool,
    /// Renders tool start/completion notices and raw tool output chunks.
    pub show_tool_output: bool,
    /// TUI-only final tool result frame detail; `show_tool_output` remains the master switch.
    pub tool_result_mode: ToolResultMode,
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
            #[cfg(feature = "tui")]
            tui_prompt: TuiPromptConfig::default(),
            history_file: None,
            local_state_dir: PathBuf::from(DEFAULT_LOCAL_STATE_DIR),
            enable_syntax_highlighting: true,
            enable_mouse_scroll: false,
            show_subagent_tree: true,
            hidden_notifications: Vec::new(),
            notification_grouping: NotificationGrouping::default(),
            merge_notifications: true,
            show_tool_output: true,
            tool_result_mode: ToolResultMode::default(),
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
    pub(crate) fn validate(&self) -> Result<(), ConfigDiagnostic> {
        if self
            .prompt
            .chars()
            .any(|character| matches!(character, '\r' | '\n'))
        {
            return Err(ConfigDiagnostic::new(
                CLI_OWNER,
                PROMPT_FIELD,
                "invalid_value",
                "use single-line prompt text without CR or LF",
            ));
        }
        #[cfg(feature = "tui")]
        self.tui_prompt.validate()?;
        if let Some(path) = &self.history_file {
            if path.as_os_str().is_empty() {
                return Err(ConfigDiagnostic::new(
                    CLI_OWNER,
                    HISTORY_FILE_FIELD,
                    "empty_path",
                    "set history_file to a non-empty path or remove it to disable history",
                ));
            }
        }
        if self.local_state_dir.as_os_str().is_empty() {
            return Err(ConfigDiagnostic::new(
                CLI_OWNER,
                LOCAL_STATE_DIR_FIELD,
                "empty_path",
                "set local_state_dir to a non-empty directory path",
            ));
        }
        if self
            .hidden_notifications
            .iter()
            .any(|pattern| !Self::valid_hidden_notification_pattern(pattern))
        {
            return Err(ConfigDiagnostic::new(
                CLI_OWNER,
                "frontend.cli.hidden_notifications",
                "invalid_filter",
                "use non-empty exact notification kinds or a single trailing '*' prefix",
            ));
        }

        if parse_tui_color(&self.divider_color).is_none() {
            return Err(ConfigDiagnostic::new(
                CLI_OWNER,
                "frontend.cli.divider_color",
                "invalid_color",
                "use a supported named color or #RRGGBB",
            ));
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
    pub(crate) fn validate(&self) -> Result<(), ConfigDiagnostic> {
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
    fn merge_notifications_defaults_to_true_and_only_accepts_booleans() {
        let absent =
            read_section(None, &context(Some("/home/user"))).expect("defaults resolve");
        assert!(absent.cli.merge_notifications);

        let omitted = read(json!({}), Some("/home/user")).expect("omitted field defaults");
        assert!(omitted.cli.merge_notifications);

        let serialized =
            serde_json::to_value(CliConfig::default()).expect("CLI config serializes");
        assert_eq!(serialized["merge_notifications"], true);

        let disabled = read(
            json!({ "merge_notifications": false }),
            Some("/home/user"),
        )
        .expect("explicit false deserializes");
        assert!(!disabled.cli.merge_notifications);
        assert_eq!(
            disabled.cli.notification_grouping,
            NotificationGrouping::Global,
            "disabling merging leaves grouping unchanged"
        );

        for value in [json!("true"), json!(1), json!(null), json!([])] {
            let error = read(
                json!({ "merge_notifications": value }),
                Some("/home/user"),
            )
            .expect_err("non-boolean merging rejects");
            let ConfigReadError::CliField("frontend.cli.merge_notifications") = error else {
                panic!("invalid merge_notifications must be a typed CLI field error");
            };
        }
        let diagnostic =
            ConfigReadError::CliField("frontend.cli.merge_notifications").into_diagnostic();
        assert_eq!(diagnostic.owner(), CLI_OWNER);
        assert_eq!(diagnostic.field(), "frontend.cli.merge_notifications");
        assert_eq!(diagnostic.code(), "invalid_type");
        assert_eq!(diagnostic.guidance(), "use true or false");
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
    fn tool_result_mode_defaults_to_brief_and_accepts_exact_values() {
        let absent =
            read_section(None, &context(Some("/home/user"))).expect("defaults resolve");
        assert_eq!(absent.cli.tool_result_mode, ToolResultMode::Brief);
        let serialized =
            serde_json::to_value(CliConfig::default()).expect("CLI config serializes");
        assert_eq!(serialized["tool_result_mode"], "brief");

        for (value, expected) in [
            ("hidden", ToolResultMode::Hidden),
            ("brief", ToolResultMode::Brief),
            ("full", ToolResultMode::Full),
        ] {
            let config = read(json!({ "tool_result_mode": value }), Some("/home/user"))
                .expect("supported tool result mode deserializes");
            assert_eq!(config.cli.tool_result_mode, expected);
            assert_eq!(
                serde_json::to_value(expected).expect("mode serializes"),
                value
            );
        }
        assert_eq!(ToolResultMode::Brief.next(), ToolResultMode::Full);
        assert_eq!(ToolResultMode::Full.next(), ToolResultMode::Hidden);
        assert_eq!(ToolResultMode::Hidden.next(), ToolResultMode::Brief);
    }

    #[test]
    fn tool_result_mode_rejects_unknown_and_wrong_typed_values_with_owner_diagnostic() {
        for value in [json!("abbreviated"), json!("Brief"), json!(""), json!(true)] {
            let error = read(json!({ "tool_result_mode": value }), Some("/home/user"))
                .expect_err("invalid tool result mode rejects");
            let ConfigReadError::CliField("frontend.cli.tool_result_mode") = error else {
                panic!("invalid tool result mode must be a typed CLI field error");
            };
        }
        let diagnostic =
            ConfigReadError::CliField("frontend.cli.tool_result_mode").into_diagnostic();
        assert_eq!(diagnostic.owner(), CLI_OWNER);
        assert_eq!(diagnostic.field(), "frontend.cli.tool_result_mode");
        assert_eq!(diagnostic.guidance(), "use one of hidden, brief, or full");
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
            let ConfigReadError::Validation(diagnostic) = error else {
                panic!("invalid filter must be an owner validation diagnostic");
            };
            assert_eq!(
                diagnostic,
                ConfigDiagnostic::new(
                    CLI_OWNER,
                    "frontend.cli.hidden_notifications",
                    "invalid_filter",
                    "use non-empty exact notification kinds or a single trailing '*' prefix",
                )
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

        let root = tempfile::tempdir().expect("temporary data root");
        let data_root = DataRoot::new(root.path().to_path_buf()).expect("absolute data root");
        let from_root = read_section_with_root(None, &context(None), Some(&data_root))
            .expect("root default resolves without home");
        assert_eq!(from_root.cli.local_state_dir, root.path().join("local"));
        let explicit = json!({ "cli": { "local_state_dir": "~/custom" } });
        let explicit = read_section_with_root(
            Some(&explicit),
            &context(Some("/home/user")),
            Some(&data_root),
        )
        .expect("explicit home path expands from injected home");
        assert_eq!(explicit.cli.local_state_dir, PathBuf::from("/home/user/custom"));
    }

    #[test]
    fn empty_resolved_history_path_is_still_rejected() {
        let error = read(json!({ "history_file": "" }), Some("/home"))
            .expect_err("empty path rejects");
        assert!(matches!(
            error,
            ConfigReadError::Validation(diagnostic)
                if diagnostic
                    == ConfigDiagnostic::new(
                        CLI_OWNER,
                        HISTORY_FILE_FIELD,
                        "empty_path",
                        "set history_file to a non-empty path or remove it to disable history",
                    )
        ));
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
        assert_eq!(
            error.to_string(),
            "invalid 'frontend.cli.history_file' configuration value"
        );
        let diagnostic = error.into_diagnostic();
        assert_eq!(diagnostic.owner(), CLI_OWNER);
        assert_eq!(diagnostic.field(), "frontend.cli.history_file");
        assert_eq!(diagnostic.code(), "invalid_type");
        assert_eq!(diagnostic.guidance(), "use a string path or null");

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

    #[test]
    fn literal_prompt_rejects_embedded_cr_and_lf() {
        for prompt in ["line one\nline two", "line one\rline two"] {
            let error = read(json!({ "prompt": prompt }), Some("/home/user"))
                .expect_err("multi-line prompt rejects");
            let ConfigReadError::Validation(diagnostic) = error else {
                panic!("multi-line prompt must be an owner validation diagnostic");
            };
            assert_eq!(
                diagnostic,
                ConfigDiagnostic::new(
                    CLI_OWNER,
                    "frontend.cli.prompt",
                    "invalid_value",
                    "use single-line prompt text without CR or LF",
                )
            );
        }
        let single_line = read(json!({ "prompt": "λ> " }), Some("/home/user"))
            .expect("single-line prompt is valid");
        assert_eq!(single_line.cli.prompt, "λ> ");
    }

    #[test]
    fn row_prompt_slots_allow_at_most_one_fill_and_skip_escaped_braces() {
        assert_eq!(
            prompt_slot("plain row", false).expect("plain row is valid"),
            None
        );
        assert_eq!(
            prompt_slot("{{fill}} literal", false).expect("escaped braces are literal"),
            None
        );
        let text = "{bold}prefix {fill} suffix";
        let (range, fill) = prompt_slot(text, false)
            .expect("fill row is valid")
            .expect("fill slot exists");
        assert_eq!(&text[range], "{fill}");
        assert_eq!(fill, ' ');

        let text = "{dim}{fill:─}{reset}";
        let (range, fill) = prompt_slot(text, false)
            .expect("character fill row is valid")
            .expect("fill slot exists");
        assert_eq!(&text[range], "{fill:─}");
        assert_eq!(fill, '─');

        for invalid in [
            "{input}",
            "{fill}{fill}",
            "{fill}{fill:x}",
            "{fill:}",
            "{fill:ab}",
            "{fill:\u{2028}}",
            "{fill:\t}",
            "row\nbreak",
            "row\rbreak",
        ] {
            assert!(
                prompt_slot(invalid, false).is_err(),
                "row template must reject {invalid:?}"
            );
        }
        #[cfg(feature = "tui")]
        for invalid in ["{fill:界}", "{fill:\u{301}}"] {
            assert!(
                prompt_slot(invalid, false).is_err(),
                "row template must reject {invalid:?}"
            );
        }
    }

    #[test]
    fn prompt_slot_rejects_unterminated_layout_tags_without_rejecting_literals() {
        for malformed in [
            "{fill",
            "{fill:",
            "{fill:ab",
            "{input",
            "{input:",
            "{input:ab",
        ] {
            assert!(
                prompt_slot(malformed, false).is_err(),
                "row template must reject unterminated {malformed:?}"
            );
            assert!(
                prompt_slot(malformed, true).is_err(),
                "editor template must reject unterminated {malformed:?}"
            );
        }
        assert!(prompt_slot("{input}{fill:", true).is_err());
        assert!(prompt_slot("{input} {input:", true).is_err());
        assert!(prompt_slot("{session", false)
            .expect("unterminated unknown placeholder remains literal")
            .is_none());
        assert!(prompt_slot("{input} {session", true)
            .expect("unrelated unterminated literal stays valid after input")
            .is_some());
        assert!(prompt_slot("{{fill:", false)
            .expect("escaped opening brace is literal")
            .is_none());
        assert!(prompt_slot("{input} {{fill:", true)
            .expect("escaped opening brace stays literal after input")
            .is_some());
        assert!(prompt_slot("{input} {fillx}", true)
            .expect("unknown complete placeholder remains literal")
            .is_some());
    }

    #[test]
    fn editor_prompt_slots_require_exactly_one_unescaped_input() {
        let text = "{bold}λ {input} {reset}suffix";
        let (range, fill) = prompt_slot(text, true)
            .expect("editor template is valid")
            .expect("input slot exists");
        assert_eq!(&text[range], "{input}");
        assert_eq!(fill, ' ');

        for invalid in [
            "missing slot",
            "{{input}}",
            "{input}{input}",
            "{fill}{input}",
            "{input}{fill:x}",
            "{input:rgba}",
            "{input}{fill:",
            "{input}{input:",
            "{input}\n",
            "{input}\r",
        ] {
            assert!(
                prompt_slot(invalid, true).is_err(),
                "editor template must reject {invalid:?}"
            );
        }
        assert_eq!(
            prompt_slot("{input}", false).is_err(),
            true,
            "row templates forbid input"
        );
    }

    #[cfg(feature = "tui")]
    #[test]
    fn tui_prompt_fields_default_independently_and_validate_slots() {
        let defaults =
            read_section(None, &context(Some("/home/user"))).expect("defaults resolve");
        assert_eq!(defaults.cli.tui_prompt, TuiPromptConfig::default());
        assert!(defaults.cli.tui_prompt.header.is_empty());
        assert!(defaults.cli.tui_prompt.footer.is_empty());
        assert_eq!(defaults.cli.tui_prompt.line, None);
        assert_eq!(defaults.cli.tui_prompt.single, None);
        assert_eq!(defaults.cli.tui_prompt.first, None);
        assert_eq!(defaults.cli.tui_prompt.middle, None);
        assert_eq!(defaults.cli.tui_prompt.last, None);

        let configured = read(
            json!({
                "tui_prompt": {
                    "header": ["{bold}{rust}rcode{reset}"],
                    "footer": ["{dim}{fill:─}{reset}"],
                    "line": "{bold}λ {input}{reset}",
                    "single": "{input}",
                    "first": null,
                    "middle": null,
                    "last": null
                }
            }),
            Some("/home/user"),
        )
        .expect("valid templates resolve");
        assert_eq!(configured.cli.tui_prompt.header, vec!["{bold}{rust}rcode{reset}"]);
        assert_eq!(configured.cli.tui_prompt.footer, vec!["{dim}{fill:─}{reset}"]);
        assert_eq!(
            configured.cli.tui_prompt.line.as_deref(),
            Some("{bold}λ {input}{reset}")
        );
        assert_eq!(configured.cli.tui_prompt.single.as_deref(), Some("{input}"));
        assert_eq!(configured.cli.tui_prompt.first, None);
        assert_eq!(configured.cli.tui_prompt.middle, None);
        assert_eq!(configured.cli.tui_prompt.last, None);

        for (field, raw) in [
            (
                "frontend.cli.tui_prompt.header",
                json!({ "tui_prompt": { "header": ["{input}"] } }),
            ),
            (
                "frontend.cli.tui_prompt.header",
                json!({ "tui_prompt": { "header": ["{fill}{fill}"] } }),
            ),
            (
                "frontend.cli.tui_prompt.header",
                json!({ "tui_prompt": { "header": ["{fill:ab}"] } }),
            ),
            (
                "frontend.cli.tui_prompt.footer",
                json!({ "tui_prompt": { "footer": ["{fill:界}"] } }),
            ),
            (
                "frontend.cli.tui_prompt.header",
                json!({ "tui_prompt": { "header": ["{fill:\u{2028}}"] } }),
            ),
            (
                "frontend.cli.tui_prompt.line",
                json!({ "tui_prompt": { "line": "no input" } }),
            ),
            (
                "frontend.cli.tui_prompt.line",
                json!({ "tui_prompt": { "line": "{input}{fill:" } }),
            ),
            (
                "frontend.cli.tui_prompt.single",
                json!({ "tui_prompt": { "single": "{input}{input}" } }),
            ),
            (
                "frontend.cli.tui_prompt.first",
                json!({ "tui_prompt": { "first": "{fill}{input}" } }),
            ),
            (
                "frontend.cli.tui_prompt.middle",
                json!({ "tui_prompt": { "middle": "{input}\n" } }),
            ),
            (
                "frontend.cli.tui_prompt.last",
                json!({ "tui_prompt": { "last": "{input}\r" } }),
            ),
        ] {
            let error = read(raw, Some("/home/user")).expect_err("invalid template rejects");
            let ConfigReadError::Validation(diagnostic) = error else {
                panic!("invalid template must be an owner validation diagnostic");
            };
            assert_eq!(diagnostic.field(), field);
            assert_eq!(diagnostic.owner(), CLI_OWNER);
            assert_eq!(diagnostic.code(), "invalid_value");
        }
    }

    #[cfg(feature = "tui")]
    #[test]
    fn tui_prompt_field_shapes_are_independent() {
        for (field, raw) in [
            (
                "frontend.cli.tui_prompt",
                json!({ "tui_prompt": [] }),
            ),
            (
                "frontend.cli.tui_prompt.header",
                json!({ "tui_prompt": { "header": "not an array" } }),
            ),
            (
                "frontend.cli.tui_prompt.footer",
                json!({ "tui_prompt": { "footer": [7] } }),
            ),
            (
                "frontend.cli.tui_prompt.line",
                json!({ "tui_prompt": { "line": 7 } }),
            ),
            (
                "frontend.cli.tui_prompt.single",
                json!({ "tui_prompt": { "single": false } }),
            ),
            (
                "frontend.cli.tui_prompt.first",
                json!({ "tui_prompt": { "first": [] } }),
            ),
            (
                "frontend.cli.tui_prompt.middle",
                json!({ "tui_prompt": { "middle": 1 } }),
            ),
            (
                "frontend.cli.tui_prompt.last",
                json!({ "tui_prompt": { "last": {} } }),
            ),
        ] {
            let error = read(raw, Some("/home/user")).expect_err("wrong shape rejects");
            let ConfigReadError::CliField(actual) = error else {
                panic!("wrong shape must be a typed CLI field error");
            };
            assert_eq!(actual, field);
        }
    }
}
