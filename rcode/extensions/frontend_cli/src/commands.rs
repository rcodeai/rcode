//! Local slash-command parsing (`CLI-ACC-01`).

use rcode_core::CoreResult;
use rcode_command_contract::{model_command_spec, new_command_spec};
#[cfg(test)]
use rcode_command_contract::new_session_arguments;
use rcode_protocol::{
    classify_command_name, command_input_policy, help_syntax, parse_command,
    CommandArgCardinality, CommandArgKind, CommandArgSpec, CommandAlternative,
    CommandCandidateSource, CommandChoice, CommandGrammar, CommandHistory, CommandInputPolicy,
    CommandInputs, CommandInvocation, CommandOptionArity, CommandOptionSpec, CommandRegistry,
    CommandSpec, CommandSyntax, RegisteredCommand,
};
use std::collections::HashSet;

/// Contextual completion key for focused-session tool execution identities (`CLI-API-10`).
pub(crate) const TOOL_EXECUTION_COMPLETION_KEY: &str = "tool_execution_id";
/// Contextual completion key for `/trust` permission suggestions (`WTC-API-01`, `WTR-API-01`).
pub(crate) const WORKSPACE_TRUST_PERMISSIONS_COMPLETION_KEY: &str =
    "workspace_trust.permissions";

/// Resolves the active `grant`/`revoke` action token for `/trust` permission suggestions.
#[cfg(any(feature = "tui", test))]
pub(crate) fn workspace_trust_completion_action(
    input: &str,
) -> rcode_workspace_trust_contract::PermissionCommandAction {
    use rcode_workspace_trust_contract::PermissionCommandAction;
    let action = classify_command_name(input).and_then(|classification| {
        input[classification.raw_span.end..].split_whitespace().next()
    });
    if action == Some("revoke") {
        PermissionCommandAction::Revoke
    } else {
        PermissionCommandAction::Grant
    }
}

/// Maps WTC's pure permission suggestions into Protocol completion candidates.
#[cfg(any(feature = "tui", test))]
pub(crate) fn workspace_trust_permission_candidates(
    input: &str,
    granted: &std::collections::BTreeSet<String>,
) -> Vec<rcode_protocol::CommandCandidateValue> {
    rcode_workspace_trust_contract::permission_suggestions(
        workspace_trust_completion_action(input),
        granted,
    )
    .into_iter()
    .map(|suggestion| rcode_protocol::CommandCandidateValue {
        value: suggestion.value,
        label: suggestion.label,
        description: suggestion.description,
    })
    .collect()
}
/// Contextual completion key for configured main-role names (`PROTO-API-08`).
#[cfg(any(feature = "tui", test))]
pub(crate) const SESSION_ROLES_COMPLETION_KEY: &str = "session.roles";

/// Projects configured main roles into the shared completion candidate shape.
///
/// Candidates are supplied independent of focus from `SessionController::available_main_roles()`.
#[cfg(any(feature = "tui", test))]
pub(crate) fn main_role_completion_candidates(
    roles: &[rcode_protocol::AgentRoleInfo],
) -> Vec<rcode_protocol::CommandCandidateValue> {
    roles
        .iter()
        .map(|role| {
            let description = crate::display::single_line_display_text(&role.description)
                .unwrap_or_else(|| role.name.clone());
            rcode_protocol::CommandCandidateValue {
                value: role.name.clone(),
                label: role.name.clone(),
                description,
            }
        })
        .collect()
}

/// A parsed slash command or a normal prompt destined for the focused session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Command {
    Invocation(CommandInvocation),
    Prompt(String),
    Empty,
}


/// An effective descriptor snapshot and its visible registered spellings.

#[derive(Debug)]
pub(crate) struct CommandView {
    specs: Vec<CommandSpec>,
    visible_spellings: HashSet<String>,
    local_spellings: HashSet<String>,
    registered_spellings: HashSet<String>,
    registered_caller_spellings: HashSet<String>,
    #[cfg(feature = "tui")]
    completion_refresh_spellings: HashSet<String>,
}

impl CommandView {
    pub(crate) fn specs(&self) -> &[CommandSpec] {
        &self.specs
    }

    pub(crate) fn is_visible_spelling(&self, spelling: &str) -> bool {
        self.visible_spellings.contains(spelling)
    }

    pub(crate) fn is_local_spelling(&self, spelling: &str) -> bool {
        self.local_spellings.contains(spelling)
    }

    pub(crate) fn is_registered_spelling(&self, spelling: &str) -> bool {
        self.registered_spellings.contains(spelling)
    }

    pub(crate) fn is_registered_caller_spelling(&self, spelling: &str) -> bool {
        self.registered_caller_spellings.contains(spelling)
    }

    #[cfg(feature = "tui")]
    pub(crate) fn completion_refresh_spellings(&self) -> &HashSet<String> {
        &self.completion_refresh_spellings
    }

    pub(crate) fn has_registered_caller_prefix(&self, prefix: &str) -> bool {
        self.registered_caller_spellings
            .iter()
            .any(|spelling| spelling.starts_with(prefix))
    }

    pub(crate) fn registered_caller_for_input(&self, input: &str) -> Option<String> {
        let classification = classify_command_name(input)?;
        (!classification.ambiguous
            && self.is_registered_caller_spelling(&classification.decoded_name))
        .then_some(classification.decoded_name)
    }

    pub(crate) fn registered_command_for_input(&self, input: &str) -> Option<String> {
        let classification = classify_command_name(input)?;
        (!classification.ambiguous && self.is_registered_spelling(&classification.decoded_name))
            .then_some(classification.decoded_name)
    }

    #[cfg(any(feature = "tui", test))]
    fn into_specs(self) -> Vec<CommandSpec> {
        self.specs
    }
}

/// Builds the grammar and registered-name snapshot for one active CLI surface.
pub(crate) fn command_view(registry: Option<&CommandRegistry>, tui: bool) -> CommandView {
    let mut specs = local_command_specs(tui);
    let local_spellings = specs
        .iter()
        .flat_map(|spec| std::iter::once(&spec.name).chain(&spec.aliases))
        .cloned()
        .collect::<HashSet<_>>();
    let mut registered_spellings = HashSet::new();
    let mut registered_caller_spellings = HashSet::new();
    if let Some(registry) = registry {
        let mut shared_specs = registry.specs();
        shared_specs.sort_by(|left, right| left.name.cmp(&right.name));
        for mut shared in shared_specs {
            let visible_names = std::iter::once(shared.name.as_str())
                .chain(shared.aliases.iter().map(String::as_str))
                .filter(|name| !conflicts_with_name(name, &specs))
                .map(str::to_string)
                .collect::<Vec<_>>();
            let Some(effective_name) = visible_names.first() else {
                continue;
            };
            let is_caller =
                matches!(registry.get(effective_name), Some(RegisteredCommand::Caller(_)));
            shared.name = effective_name.clone();
            shared.aliases = visible_names.iter().skip(1).cloned().collect();
            registered_spellings.extend(visible_names.iter().cloned());
            if is_caller {
                registered_caller_spellings.extend(visible_names);
            }
            specs.push(shared);
        }
        if !registered_spellings.contains("/model") && !conflicts_with_name("/model", &specs) {
            specs.push(model_command_spec());
        }
    } else {
        specs.extend(fallback_command_specs());
    }
    let visible_spellings: HashSet<String> = specs
        .iter()
        .flat_map(|spec| std::iter::once(&spec.name).chain(&spec.aliases))
        .cloned()
        .collect();
    #[cfg(feature = "tui")]
    let mut completion_refresh_spellings = registered_spellings.clone();
    #[cfg(feature = "tui")]
    for local in ["/attach", "/session", "/workspace"] {
        if visible_spellings.contains(local) {
            completion_refresh_spellings.insert(local.to_string());
        }
    }
    CommandView {
        specs,
        visible_spellings,
        local_spellings,
        registered_spellings,
        registered_caller_spellings,
        #[cfg(feature = "tui")]
        completion_refresh_spellings,
    }
}

/// Applies visible command history policy without excluding malformed arguments.
pub(crate) fn history_policy(input: &str, view: &CommandView) -> CommandHistory {
    let eligibility = history_policy_for_specs(input, view.specs());
    if eligibility == CommandHistory::None {
        return eligibility;
    }
    let Some(classification) = classify_command_name(input) else {
        return eligibility;
    };
    if !view.is_visible_spelling(&classification.decoded_name) {
        return CommandHistory::None;
    }
    eligibility
}

/// Resolves declared command history policy without admitting or executing input.
///
/// Recognized commands, including malformed invocations, follow their declared
/// effective policy; unknown and ambiguous slash inputs stay excluded (`PROTO-API-08`,
/// `CLI-API-04`).
pub(crate) fn history_policy_for_specs(
    input: &str,
    specs: &[CommandSpec],
) -> CommandHistory {
    if !input.trim_start().starts_with('/') {
        return CommandHistory::Persistent;
    }
    let Some(classification) = classify_command_name(input) else {
        return CommandHistory::None;
    };
    if classification.ambiguous
        || !specs.iter().any(|spec| {
            spec.name == classification.decoded_name
                || spec.aliases.contains(&classification.decoded_name)
        })
    {
        return CommandHistory::None;
    }
    command_input_policy(input, specs).history
}

pub(crate) fn history_eligibility(
    input: &str,
    view: &CommandView,
    command_inputs: &CommandInputs,
) -> CommandHistory {
    let eligibility = history_policy(input, view);
    if eligibility == CommandHistory::None
        || view.registered_caller_for_input(input).is_none()
    {
        return eligibility;
    }
    command_inputs.history(input, eligibility)
}



/// Builds the single grammar source used by command parsing and TUI completion.
///
/// Installed registry descriptors are authoritative for shared commands. Minimal local
/// implementations are advertised only when no registry is installed; `/model` is also
/// advertised when an installed registry does not claim that spelling.
#[cfg(any(feature = "tui", test))]
pub(crate) fn completion_specs(
    registry: Option<&CommandRegistry>,
    tui: bool,
) -> Vec<CommandSpec> {
    command_view(registry, tui).into_specs()
}


/// Formats help from the exact effective descriptor snapshot used by ingress.
pub(super) fn surface_help_syntax(specs: &[CommandSpec]) -> CommandSyntax {
    let mut syntax = help_syntax(specs);
    syntax
        .text
        .push_str("\nother input is submitted to the focused session");
    syntax
}

/// Returns the usage for a recognized command name or alias in the input.
pub(super) fn usage_for_input(input: &str, specs: &[CommandSpec]) -> Option<String> {
    let input = input.trim_start();
    specs
        .iter()
        .find(|spec| {
            std::iter::once(spec.name.as_str())
                .chain(spec.aliases.iter().map(String::as_str))
                .any(|name| {
                    input.strip_prefix(name).is_some_and(|remainder| {
                        remainder
                            .chars()
                            .next()
                            .map_or(true, char::is_whitespace)
                    })
                })
        })
        .map(|spec| spec.usage())
}

fn conflicts_with_name(name: &str, existing: &[CommandSpec]) -> bool {
    existing
        .iter()
        .any(|spec| spec.name == name || spec.aliases.iter().any(|alias| alias == name))
}

fn local_command_specs(tui: bool) -> Vec<CommandSpec> {
    let mut retry = command_spec(
        "/retry",
        &[],
        "retry the focused session's latest interrupted request",
        vec![Vec::new()],
    );
    retry.input_policy.echo = false;
    let mut attach = command_spec(
        "/attach",
        &[],
        "stage an image or clear staged images for the focused session",
        vec![
            Vec::new(),
            vec![context_argument(
                "path",
                CommandArgKind::Token,
                CommandArgCardinality::Required,
                "fs.paths",
            )],
        ],
    );
    attach.grammar.alternatives[0].options.push(CommandOptionSpec {
        name: "clear".to_string(),
        long: "clear".to_string(),
        short: None,
        description: "Discard staged images".to_string(),
        arity: CommandOptionArity::Flag,
        repeatable: false,
    });
    let mut specs = vec![
        session_command_spec(),
        workspace_command_spec(),
        subagent_command_spec(),
        tools_command_spec(),
        attach,
        retry,
        command_spec(
            "/exit",
            &["/q"],
            "exit the CLI",
            vec![Vec::new()],
        ),
    ];
    if tui {
        specs.push(command_spec(
            "/thinking",
            &[],
            "expand or collapse provider thinking",
            vec![
                Vec::new(),
                vec![argument(
                    "mode",
                    CommandArgKind::Choice {
                        values: vec![
                            CommandChoice {
                                value: "on".to_string(),
                                description: "show provider thinking in the TUI".to_string(),
                            },
                            CommandChoice {
                                value: "off".to_string(),
                                description: "hide provider thinking in the TUI".to_string(),
                            },
                        ],
                    },
                    CommandArgCardinality::Required,
                )],
            ],
        ));
        specs.push(tool_result_command_spec());
    }
    specs
}

fn tool_result_command_spec() -> CommandSpec {
    command_spec(
        "/toolresult",
        &[],
        "choose tool result detail: hidden hides, brief abbreviates, full shows all",
        vec![
            Vec::new(),
            vec![argument(
                "mode",
                CommandArgKind::Choice {
                    values: vec![
                        CommandChoice {
                            value: "hidden".to_string(),
                            description: "hide final tool result frames in the TUI".to_string(),
                        },
                        CommandChoice {
                            value: "brief".to_string(),
                            description: "show a brief preview of each tool result in the TUI"
                                .to_string(),
                        },
                        CommandChoice {
                            value: "full".to_string(),
                            description: "show every line of each tool result in the TUI"
                                .to_string(),
                        },
                    ],
                },
                CommandArgCardinality::Required,
            )],
        ],
    )
}




fn fallback_command_specs() -> Vec<CommandSpec> {
    vec![
        command_spec(
            "/help",
            &[],
            "show this help",
            vec![Vec::new()],
        ),
        new_command_spec(),
        model_command_spec(),
    ]
}

fn command_spec(
    name: &str,
    aliases: &[&str],
    summary: &str,
    alternatives: Vec<Vec<CommandArgSpec>>,
) -> CommandSpec {
    CommandSpec {
        name: name.to_string(),
        aliases: aliases.iter().map(|alias| (*alias).to_string()).collect(),
        summary: summary.to_string(),
        grammar: CommandGrammar {
            alternatives: alternatives
                .into_iter()
                .map(|arguments| CommandAlternative {
                    arguments,
                    options: Vec::new(),
                    input_policy: None,
                })
                .collect(),
        },
        input_policy: CommandInputPolicy::default(),
    }
}
fn session_command_spec() -> CommandSpec {
    command_spec(
        "/session",
        &[],
        "switch, list, or delete sessions",
        vec![
            vec![
                session_action("sw", "switch to a session"),
                session_id_argument(),
            ],
            vec![session_action("ls", "list sessions")],
            vec![
                session_action("ls", "list sessions"),
                session_scope_argument(),
            ],
            vec![
                session_action("rm", "delete a session with confirmation"),
                session_id_argument(),
                confirmation_argument(),
            ],
            vec![
                session_action("rm", "delete a session with confirmation"),
                confirmation_argument(),
            ],
            vec![session_action("rm", "delete a session with confirmation")],
            vec![
                session_action("mv", "move a session to another directory"),
                session_id_argument(),
                context_argument(
                    "to",
                    CommandArgKind::Token,
                    CommandArgCardinality::Required,
                    "fs.dirs",
                ),
            ],
        ],
    )
}

fn workspace_command_spec() -> CommandSpec {
    command_spec(
        "/workspace",
        &[],
        "manage workspaces",
        vec![vec![
            session_action("mv", "move a workspace to another directory"),
            context_argument(
                "from",
                CommandArgKind::Token,
                CommandArgCardinality::Required,
                "fs.dirs",
            ),
            context_argument(
                "to",
                CommandArgKind::Token,
                CommandArgCardinality::Required,
                "fs.dirs",
            ),
        ]],
    )
}

fn context_argument(
    name: &str,
    kind: CommandArgKind,
    cardinality: CommandArgCardinality,
    key: &str,
) -> CommandArgSpec {
    CommandArgSpec {
        name: name.to_string(),
        syntax_label: None,
        kind,
        cardinality,
        candidate_source: Some(CommandCandidateSource::Context {
            key: key.to_string(),
        }),
        raw_syntax: None,
    }
}

#[cfg(any(feature = "tui", test))]
pub(crate) const FS_PATHS_COMPLETION_KEY: &str = "fs.paths";
#[cfg(any(feature = "tui", test))]
pub(crate) const FS_DIRS_COMPLETION_KEY: &str = "fs.dirs";
#[cfg(any(feature = "tui", test))]
const MAX_FS_COMPLETION_ENTRIES: usize = 256;

/// Returns `(context_key, active_prefix, dirs_only)` when `input[..cursor]` targets a command
/// slot that supports bounded local filesystem completion (`/attach`, `/new --dir`,
/// `/session mv`, `/workspace mv`). Uses the protocol quote/escape-aware lexer so paths with
/// spaces, backslash escapes, or quotes resolve accurately. Never matches `/trust` (`CLI-ACC-27`).
#[cfg(any(feature = "tui", test))]
pub(crate) fn active_fs_completion_request(
    input: &str,
    cursor: usize,
) -> Option<(&'static str, String, bool)> {
    let slot = rcode_protocol::command_completion_slot(input, cursor)?;
    let completed = slot.completed.as_slice();
    match slot.command_name.as_str() {
        "/attach" => {
            if completed.is_empty()
                && !(slot.active_quote == rcode_protocol::CommandLexQuote::None
                    && slot.active_prefix.starts_with('-'))
            {
                Some((FS_PATHS_COMPLETION_KEY, slot.active_prefix, false))
            } else {
                None
            }
        }
        "/new" => {
            if matches!(completed.last().map(String::as_str), Some("--dir" | "-d")) {
                Some((FS_DIRS_COMPLETION_KEY, slot.active_prefix, true))
            } else {
                None
            }
        }
        "/session" => {
            if completed.first().map(String::as_str) == Some("mv") && completed.len() == 2 {
                Some((FS_DIRS_COMPLETION_KEY, slot.active_prefix, true))
            } else {
                None
            }
        }
        "/workspace" => {
            if completed.first().map(String::as_str) == Some("mv")
                && matches!(completed.len(), 1 | 2)
            {
                Some((FS_DIRS_COMPLETION_KEY, slot.active_prefix, true))
            } else {
                None
            }
        }
        _ => None,
    }
}

#[cfg(feature = "tui")]
fn process_home_dir() -> Option<std::path::PathBuf> {
    #[cfg(windows)]
    const VARIABLE: &str = "USERPROFILE";
    #[cfg(not(windows))]
    const VARIABLE: &str = "HOME";

    std::env::var_os(VARIABLE)
        .filter(|value| !value.is_empty())
        .map(std::path::PathBuf::from)
}

#[cfg(any(feature = "tui", test))]
fn path_is_sep(ch: char, windows_style: bool) -> bool {
    ch == '/' || (windows_style && ch == '\\')
}

#[cfg(any(feature = "tui", test))]
fn is_windows_drive_absolute(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes[2], b'/' | b'\\')
}

#[cfg(any(feature = "tui", test))]
fn same_directory(a: &std::path::Path, b: &std::path::Path) -> bool {
    if a == b {
        return true;
    }
    match (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
        (Ok(ca), Ok(cb)) => ca == cb,
        _ => false,
    }
}

#[cfg(any(feature = "tui", test))]
fn display_prefix_for_dir(
    dir: &std::path::Path,
    home: Option<&std::path::Path>,
    sep: char,
) -> String {
    if let Some(home_dir) = home {
        if let Ok(rest) = dir.strip_prefix(home_dir) {
            if rest.as_os_str().is_empty() {
                return format!("~{sep}");
            }
            let mut out = format!("~{sep}");
            for component in rest.components() {
                if let std::path::Component::Normal(part) = component {
                    out.push_str(&part.to_string_lossy());
                    out.push(sep);
                }
            }
            return out;
        }
    }
    let mut out = dir.to_string_lossy().into_owned();
    if !out.ends_with('/') && !out.ends_with('\\') {
        out.push(sep);
    }
    out
}

/// Bounded, non-recursive single-directory filesystem suggestions for command path slots.
#[cfg(feature = "tui")]
pub(crate) fn fs_path_completion_candidates(
    base_dir: Option<&std::path::Path>,
    raw_prefix: &str,
    dirs_only: bool,
) -> Vec<rcode_protocol::CommandCandidateValue> {
    let home = process_home_dir();
    let cwd = std::env::current_dir().ok();
    fs_path_completion_candidates_with(
        base_dir,
        home.as_deref(),
        cwd.as_deref(),
        raw_prefix,
        dirs_only,
        std::path::MAIN_SEPARATOR,
    )
}

#[cfg(any(feature = "tui", test))]
pub(crate) fn fs_path_completion_candidates_with(
    base_dir: Option<&std::path::Path>,
    home_dir: Option<&std::path::Path>,
    cwd: Option<&std::path::Path>,
    raw_prefix: &str,
    dirs_only: bool,
    sep: char,
) -> Vec<rcode_protocol::CommandCandidateValue> {
    use std::path::PathBuf;
    let windows_style = sep == '\\';
    let (display_dir_prefix, fs_dir, basename_prefix) =
        if let Some(rest) = raw_prefix
            .strip_prefix("~/")
            .or_else(|| windows_style.then(|| raw_prefix.strip_prefix("~\\")).flatten())
        {
            let Some(home) = home_dir else {
                return Vec::new();
            };
            let leading = &raw_prefix[..2];
            match rest.rfind(|c| path_is_sep(c, windows_style)) {
                Some(idx) => {
                    let rel_dir = &rest[..=idx];
                    (
                        format!("{leading}{rel_dir}"),
                        home.join(rel_dir),
                        &rest[idx + 1..],
                    )
                }
                None => (leading.to_string(), home.to_path_buf(), rest),
            }
        } else if raw_prefix == "~" {
            if home_dir.is_some() {
                let value = format!("~{sep}");
                return vec![rcode_protocol::CommandCandidateValue {
                    label: value.clone(),
                    value,
                    description: "Home directory".to_string(),
                }];
            }
            return Vec::new();
        } else if raw_prefix.starts_with('/')
            || (windows_style
                && (is_windows_drive_absolute(raw_prefix) || raw_prefix.starts_with("\\\\")))
        {
            let idx = raw_prefix
                .rfind(|c| path_is_sep(c, windows_style))
                .unwrap_or(0);
            let dir_str = &raw_prefix[..=idx];
            (
                dir_str.to_string(),
                PathBuf::from(dir_str),
                &raw_prefix[idx + 1..],
            )
        } else {
            let (root, fell_back_to_home) = match (base_dir, home_dir, cwd) {
                (Some(dir), _, _) => (dir, false),
                (None, Some(home), _) => (home, true),
                (None, None, Some(c)) => (c, false),
                (None, None, None) => return Vec::new(),
            };
            match raw_prefix.rfind(|c| path_is_sep(c, windows_style)) {
                Some(idx) => {
                    let rel_dir = &raw_prefix[..=idx];
                    (
                        rel_dir.to_string(),
                        root.join(rel_dir),
                        &raw_prefix[idx + 1..],
                    )
                }
                None if raw_prefix.is_empty() => {
                    let display = if fell_back_to_home {
                        format!("~{sep}")
                    } else if cwd.is_some_and(|c| same_directory(root, c)) {
                        String::new()
                    } else {
                        display_prefix_for_dir(root, home_dir, sep)
                    };
                    (display, root.to_path_buf(), "")
                }
                None => (String::new(), root.to_path_buf(), raw_prefix),
            }
        };

    let Ok(read_dir) = std::fs::read_dir(&fs_dir) else {
        return Vec::new();
    };
    let show_hidden = basename_prefix.starts_with('.');
    let mut entries: Vec<(bool, String)> = Vec::new();
    for entry in read_dir.flatten() {
        let Ok(name) = entry.file_name().into_string() else {
            continue;
        };
        if name.chars().any(char::is_control) {
            continue;
        }
        if !show_hidden && name.starts_with('.') {
            continue;
        }
        if !name.starts_with(basename_prefix) {
            continue;
        }
        // Follow symlinks so symlinked directories like macOS `/tmp -> private/tmp` are included.
        let is_dir = std::fs::metadata(entry.path())
            .map(|m| m.is_dir())
            .unwrap_or(false);
        if dirs_only && !is_dir {
            continue;
        }
        entries.push((is_dir, name));
    }
    entries.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    entries.truncate(MAX_FS_COMPLETION_ENTRIES);
    entries
        .into_iter()
        .map(|(is_dir, name)| {
            let value = if is_dir {
                format!("{display_dir_prefix}{name}{sep}")
            } else {
                format!("{display_dir_prefix}{name}")
            };
            rcode_protocol::CommandCandidateValue {
                label: value.clone(),
                value,
                description: if is_dir { "Directory" } else { "File" }.to_string(),
            }
        })
        .collect()
}

fn subagent_command_spec() -> CommandSpec {
    let mut spec = command_spec(
        "/subagent",
        &[],
        "inspect a child conversation",
        vec![
            Vec::new(),
            vec![CommandArgSpec {
                name: "child_agent_id".to_string(),
                syntax_label: None,
                kind: CommandArgKind::Token,
                cardinality: CommandArgCardinality::Required,
                candidate_source: Some(CommandCandidateSource::Context {
                    key: "subagent_id".to_string(),
                }),
                raw_syntax: None,
            }],
        ],
    );
    spec.input_policy.echo = false;
    spec
}

fn tools_command_spec() -> CommandSpec {
    command_spec(
        "/tools",
        &[],
        "list or inspect tool presentations",
        vec![
            Vec::new(),
            vec![CommandArgSpec {
                name: "execution_id".to_string(),
                syntax_label: None,
                kind: CommandArgKind::Token,
                cardinality: CommandArgCardinality::Required,
                candidate_source: Some(CommandCandidateSource::Context {
                    key: TOOL_EXECUTION_COMPLETION_KEY.to_string(),
                }),
                raw_syntax: None,
            }],
        ],
    )
}

fn session_action(action: &str, description: &str) -> CommandArgSpec {
    argument(
        "action",
        CommandArgKind::Literal {
            value: action.to_string(),
            description: description.to_string(),
        },
        CommandArgCardinality::Required,
    )
}

fn session_scope_argument() -> CommandArgSpec {
    argument(
        "scope",
        CommandArgKind::Choice {
            values: vec![
                CommandChoice {
                    value: "current".to_string(),
                    description: "list current sessions in the preferred directory".to_string(),
                },
                CommandChoice {
                    value: "all".to_string(),
                    description: "list all sessions across all directories".to_string(),
                },
            ],
        },
        CommandArgCardinality::Required,
    )
}

fn confirmation_argument() -> CommandArgSpec {
    argument(
        "confirm",
        CommandArgKind::Literal {
            value: "confirm".to_string(),
            description: "confirm deletion".to_string(),
        },
        CommandArgCardinality::Required,
    )
}



fn argument(
    name: &str,
    kind: CommandArgKind,
    cardinality: CommandArgCardinality,
) -> CommandArgSpec {
    CommandArgSpec {
        name: name.to_string(),
        syntax_label: None,
        kind,
        cardinality,
        candidate_source: None,
        raw_syntax: None,
    }
}

fn session_id_argument() -> CommandArgSpec {
    CommandArgSpec {
        name: "session_id".to_string(),
        syntax_label: None,
        kind: CommandArgKind::SessionId,
        cardinality: CommandArgCardinality::Required,
        candidate_source: Some(CommandCandidateSource::Sessions),
        raw_syntax: None,
    }
}

#[cfg(test)]
pub(crate) fn test_trust_command_spec() -> CommandSpec {
    let action = |value: &str| {
        CommandArgSpec {
            name: "action".to_string(),
            syntax_label: None,
            kind: CommandArgKind::Literal {
                value: value.to_string(),
                description: format!("/trust {value}"),
            },
            cardinality: CommandArgCardinality::Required,
            candidate_source: None,
            raw_syntax: None,
        }
    };
    let permission = || {
        let mut arg = argument(
            "permission",
            CommandArgKind::Token,
            CommandArgCardinality::Required,
        );
        arg.candidate_source = Some(CommandCandidateSource::Context {
            key: WORKSPACE_TRUST_PERMISSIONS_COMPLETION_KEY.to_string(),
        });
        arg
    };
    let directory = || {
        argument(
            "directory",
            CommandArgKind::Token,
            CommandArgCardinality::Optional,
        )
    };
    command_spec(
        "/trust",
        &[],
        "manage workspace trust",
        vec![
            Vec::new(),
            vec![action("list")],
            vec![action("grant"), permission(), directory()],
            vec![action("revoke"), permission(), directory()],
        ],
    )
}

/// Parses one input line without performing any I/O.
pub(crate) fn parse(input: &str, specs: &[CommandSpec]) -> CoreResult<Command> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Ok(Command::Empty);
    }
    if !trimmed.starts_with('/') {
        return Ok(Command::Prompt(trimmed.to_string()));
    }
    parse_command(input, specs).map(Command::Invocation)
}


#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::CommandHistory;


    struct RegisteredTestCommand {
        spec: CommandSpec,
    }

    #[async_trait::async_trait]
    impl rcode_protocol::SharedCommand for RegisteredTestCommand {
        fn spec(&self) -> &CommandSpec {
            &self.spec
        }
        fn kind(&self, _invocation: &CommandInvocation) -> rcode_protocol::CommandKind {
            rcode_protocol::CommandKind::Query
        }

        async fn execute(
            &self,
            _scope: &rcode_core::Scope,
            _operation: Option<rcode_protocol::OperationContext>,
            _context: &rcode_protocol::CommandContext,
            _invocation: &CommandInvocation,
        ) -> CoreResult<rcode_protocol::CommandOutput> {
            Ok(rcode_protocol::CommandOutput {
                content: String::new(),
                is_error: false,
                extra: Default::default(),
                presentation: None,
            })
        }
    }

    fn report_registry() -> CommandRegistry {
        let registry = CommandRegistry::new();
        registry
            .register(std::sync::Arc::new(RegisteredTestCommand {
                spec: command_spec(
                    "/report",
                    &["/q"],
                    "show report",
                    vec![Vec::new()],
                ),
            }))
            .unwrap();
        registry
    }

    #[test]
    fn registered_alias_collision_preserves_the_shared_command() {
        let registry = report_registry();
        let specs = completion_specs(Some(&registry), false);
        let report = specs.iter().find(|spec| spec.name == "/report").unwrap();

        assert!(report.aliases.is_empty());
        assert_eq!(
            invocation(parse("/report", &specs).unwrap()).command_name,
            "/report"
        );
        assert_eq!(invocation(parse("/q", &specs).unwrap()).command_name, "/exit");

        let view = command_view(Some(&registry), false);
        assert!(view.is_registered_spelling("/report"));
        assert!(!view.is_registered_spelling("/q"));
    }

    #[test]
    fn effective_view_keeps_unshadowed_aliases_and_surface_precedence() {
        let registry = CommandRegistry::new();
        let mut shared_session = command_spec(
            "/session",
            &["/quiet", "/alternate", "/q"],
            "shared session",
            vec![Vec::new()],
        );
        shared_session.input_policy = CommandInputPolicy {
            history: CommandHistory::Process,
            echo: false,
        };
        registry
            .register(std::sync::Arc::new(RegisteredTestCommand {
                spec: shared_session,
            }))
            .unwrap();
        registry
            .register(std::sync::Arc::new(RegisteredTestCommand {
                spec: command_spec(
                    "/thinking",
                    &["/thinky"],
                    "shared thinking",
                    vec![Vec::new()],
                ),
            }))
            .unwrap();

        let plain = command_view(Some(&registry), false);
        let switch = plain
            .specs()
            .iter()
            .find(|spec| spec.summary == "shared session")
            .unwrap();
        assert_eq!(switch.name, "/quiet");
        assert_eq!(switch.aliases, vec!["/alternate".to_string()]);
        assert_eq!(
            switch.input_policy,
            CommandInputPolicy {
                history: CommandHistory::Process,
                echo: false,
            }
        );
        assert_eq!(
            rcode_protocol::command_input_policy("/quiet", plain.specs()),
            switch.input_policy
        );
        assert!(plain.is_registered_spelling("/quiet"));
        assert!(plain.is_registered_spelling("/alternate"));
        assert!(!plain.is_registered_spelling("/session"));
        assert!(!plain.is_registered_spelling("/q"));
        assert_eq!(registry.get("/quiet").unwrap().spec().name, "/session");
        assert!(surface_help_syntax(plain.specs())
            .text
            .contains("/quiet (aliases: /alternate) — shared session"));
        assert!(plain.is_registered_spelling("/thinking"));
        assert!(plain.is_registered_spelling("/thinky"));

        let tui = command_view(Some(&registry), true);
        let thinking = tui
            .specs()
            .iter()
            .find(|spec| spec.summary == "shared thinking")
            .unwrap();
        assert_eq!(thinking.name, "/thinky");
        assert!(!tui.is_registered_spelling("/thinking"));
        assert!(tui.is_registered_spelling("/thinky"));
        assert_eq!(registry.get("/thinky").unwrap().spec().name, "/thinking");
        assert!(tui
            .specs()
            .iter()
            .any(|spec| spec.name == "/thinking" && spec.summary != "shared thinking"));
    }

    #[test]
    fn attachment_command_is_local_on_both_surfaces() {
        for tui in [false, true] {
            let view = command_view(None, tui);
            assert!(view.is_local_spelling("/attach"));
            let parsed = parse("/attach \"image file.png\"", view.specs()).unwrap();
            match parsed {
                Command::Invocation(invocation) => {
                    assert_eq!(invocation.arguments[0].value, "image file.png");
                }
                _ => panic!("expected attachment command"),
            }
            let clear = parse("/attach --clear", view.specs()).unwrap();
            match clear {
                Command::Invocation(invocation) => {
                    assert_eq!(invocation.options[0].name, "clear");
                }
                _ => panic!("expected clear command"),
            }
        }
    }

    #[test]
    fn command_view_does_not_dispatch_spellings_added_after_its_snapshot() {
        let registry = CommandRegistry::new();
        let old_view = command_view(Some(&registry), false);
        registry
            .register(std::sync::Arc::new(RegisteredTestCommand {
                spec: command_spec(
                    "/late",
                    &[],
                    "registered later",
                    vec![Vec::new()],
                ),
            }))
            .unwrap();

        assert!(!old_view.is_registered_spelling("/late"));
        assert!(command_view(Some(&registry), false).is_registered_spelling("/late"));

    }

    #[test]
    fn surface_help_uses_registered_or_fallback_descriptors() {
        let fallback_view = command_view(None, false);
        let fallback = surface_help_syntax(fallback_view.specs()).text;
        assert!(!fallback.contains("/config"));
        let new_usage = fallback_view
            .specs()
            .iter()
            .find(|spec| spec.name == "/new")
            .expect("fallback new descriptor")
            .usage()
            .replace('\n', "\n  ");
        assert!(fallback.contains(&format!("{new_usage} — create a new session")));
        assert!(fallback.contains(
            "  /session — switch, list, or delete sessions\n    /session sw <session_id>\n    /session ls\n"
        ));
        assert!(fallback.contains("/session mv <session_id> <to>"));
        assert!(fallback.contains(
            "  /workspace mv <from> <to> — manage workspaces"
        ));
        assert!(fallback.contains("/retry — retry the focused session's latest interrupted request"));
        assert!(fallback.contains("/model"));
        assert!(!fallback.contains("/reload"));
        assert!(!fallback.contains("/sessions"));
        assert!(!fallback.contains("/switch"));
        assert!(!fallback.contains("/close"));
        assert!(!fallback.contains("/thinking"));
        assert!(!fallback.contains("/toolresult"));

        let fallback_tui_view = command_view(None, true);
        let fallback_tui = surface_help_syntax(fallback_tui_view.specs()).text;
        let thinking_help = "  /thinking — expand or collapse provider thinking\n    /thinking\n    /thinking {on|off}";
        assert!(fallback_tui.contains(thinking_help));
        let tool_result_help = "  /toolresult — choose tool result detail: hidden hides, brief abbreviates, full shows all\n    /toolresult\n    /toolresult {hidden|brief|full}";
        assert!(fallback_tui.contains(tool_result_help));

        let registry = report_registry();
        let registered = surface_help_syntax(command_view(Some(&registry), true).specs()).text;
        assert!(!registered.contains("/config"));
        assert!(registered.contains("/report — show report"));
        assert!(registered.contains(thinking_help));
        assert!(registered.contains(tool_result_help));
        assert!(!registered.contains("/new [title]"));
        assert!(!surface_help_syntax(command_view(Some(&registry), false).specs())
            .text
            .contains("/thinking"));
        assert!(!surface_help_syntax(command_view(Some(&registry), false).specs())
            .text
            .contains("/toolresult"));
    }

    #[test]
    fn toolresult_choices_describe_hidden_brief_and_full_only_in_tui_view() {
        let tui_specs = completion_specs(None, true);
        let spec = tui_specs
            .iter()
            .find(|spec| spec.name == "/toolresult")
            .expect("TUI toolresult descriptor");
        assert_eq!(spec.grammar.alternatives.len(), 2);
        assert!(spec.grammar.alternatives[0].arguments.is_empty());
        let mode = &spec.grammar.alternatives[1].arguments[0];
        let CommandArgKind::Choice { values } = &mode.kind else {
            panic!("toolresult mode must be a choice argument");
        };
        assert_eq!(
            values
                .iter()
                .map(|choice| (choice.value.as_str(), choice.description.as_str()))
                .collect::<Vec<_>>(),
            vec![
                ("hidden", "hide final tool result frames in the TUI"),
                (
                    "brief",
                    "show a brief preview of each tool result in the TUI"
                ),
                ("full", "show every line of each tool result in the TUI"),
            ]
        );
        let parsed = invocation(parse("/toolresult full", &tui_specs).unwrap());
        assert_eq!(parsed.arguments[0].name, "mode");
        assert_eq!(parsed.arguments[0].value, "full");
        assert!(parse("/toolresult", &tui_specs).is_ok());
        assert!(parse("/toolresult abbreviated", &tui_specs).is_err());

        let plain_specs = completion_specs(None, false);
        assert!(!plain_specs
            .iter()
            .any(|spec| spec.name == "/toolresult"));
        assert!(parse("/toolresult full", &plain_specs).is_err());
        let usage = spec.usage();
        assert_eq!(
            usage_for_input("/toolresult maybe", &tui_specs).as_deref(),
            Some(usage.as_str())
        );
    }

    #[test]
    fn recognized_invalid_tui_commands_return_usage() {
        let tui_specs = completion_specs(None, true);
        let thinking_usage = tui_specs
            .iter()
            .find(|spec| spec.name == "/thinking")
            .expect("TUI thinking descriptor")
            .usage();
        assert_eq!(
            usage_for_input("  /thinking maybe", &tui_specs).as_deref(),
            Some(thinking_usage.as_str())
        );

        let plain_specs = completion_specs(None, false);
        assert_eq!(usage_for_input("/thinking maybe", &plain_specs), None);
        assert_eq!(usage_for_input("/thinkingx maybe", &tui_specs), None);
    }

    fn fallback_specs() -> Vec<CommandSpec> {
        completion_specs(None, false)
    }

    #[test]
    fn shared_fallbacks_use_canonical_specs_for_parsing_and_completion() {
        let specs = fallback_specs();
        let canonical_specs = [new_command_spec(), model_command_spec()];
        for canonical in &canonical_specs {
            assert_eq!(
                specs.iter().find(|spec| spec.name == canonical.name),
                Some(canonical)
            );
        }
        assert!(!specs.iter().any(|spec| spec.name == "/reload"));

        let new = invocation(parse("/new alpha beta --dir /tmp/chats", &specs).unwrap());
        assert_eq!(new.arguments[0].name, "title");
        assert_eq!(new.arguments[0].value, "alpha beta");
        let (title, directory, role) = new_session_arguments(&new);
        assert_eq!(title.as_deref(), Some("alpha beta"));
        assert_eq!(directory, Some(std::path::PathBuf::from("/tmp/chats")));
        assert_eq!(role, None);

        let role_after = invocation(
            parse("/new alpha beta --dir /tmp/chats --role reviewer", &specs).unwrap(),
        );
        let (title, directory, role) = new_session_arguments(&role_after);
        assert_eq!(title.as_deref(), Some("alpha beta"));
        assert_eq!(directory, Some(std::path::PathBuf::from("/tmp/chats")));
        assert_eq!(role.as_deref(), Some("reviewer"));
        let role_before = invocation(parse("/new -r reviewer alpha beta", &specs).unwrap());
        let (title, directory, role) = new_session_arguments(&role_before);
        assert_eq!(title.as_deref(), Some("alpha beta"));
        assert_eq!(directory, None);
        assert_eq!(role.as_deref(), Some("reviewer"));
        assert!(invocation(parse("/session ls", &specs).unwrap())
            .arguments
            .iter()
            .any(|argument| argument.name == "action" && argument.value == "ls"));
        assert!(parse("/reload", &specs).is_err());

        let reset = invocation(parse("/model reset", &specs).unwrap());
        assert_eq!(reset.arguments[0].name, "action");
        assert_eq!(reset.arguments[0].value, "reset");

        let fallbacks = invocation(
            parse(
                "/model fallbacks openai/o3:default,anthropic/claude-3:default",
                &specs,
            )
            .unwrap(),
        );
        assert_eq!(
            fallbacks
                .arguments
                .iter()
                .map(|argument| argument.name.as_str())
                .collect::<Vec<_>>(),
            vec!["action", "fallback_specs"]
        );
        let reset_fallbacks = invocation(parse("/model fallbacks reset", &specs).unwrap());
        assert_eq!(
            reset_fallbacks
                .arguments
                .iter()
                .map(|argument| (argument.name.as_str(), argument.value.as_str()))
                .collect::<Vec<_>>(),
            vec![("action", "fallbacks"), ("fallback_specs", "reset")]
        );


        let primary = invocation(
            parse(
                "/model openai/gpt-4.1:default openai/o3:default anthropic/claude-3:default",
                &specs,
            )
            .unwrap(),
        );
        assert_eq!(
            primary
                .arguments
                .iter()
                .map(|argument| argument.name.as_str())
                .collect::<Vec<_>>(),
            vec!["model", "fallback", "fallback"]
        );

        let input = "/model f";
        let completion = rcode_protocol::complete_input(
            input,
            input.len(),
            &specs,
            &rcode_protocol::CommandCompletionContext::default(),
        )
        .unwrap();
        assert_eq!(
            completion
                .candidates
                .iter()
                .map(|candidate| {
                    (
                        candidate.label.as_str(),
                        candidate.insert_text.as_str(),
                    )
                })
                .collect::<Vec<_>>(),
            vec![("fallbacks {clear|reset|<provider/model:level,...>}", "fallbacks")]
        );

        let role_context = rcode_protocol::CommandCompletionContext {
            contextual_candidates: std::collections::BTreeMap::from([(
                SESSION_ROLES_COMPLETION_KEY.to_string(),
                main_role_completion_candidates(&[rcode_protocol::AgentRoleInfo {
                    name: "reviewer".to_string(),
                    description: "review changes".to_string(),
                }]),
            )]),
            ..Default::default()
        };
        for role_input in ["/new --role rev", "/new -r rev"] {
            let role_completion = rcode_protocol::complete_input(
                role_input,
                role_input.len(),
                &specs,
                &role_context,
            )
            .unwrap();
            let role_candidate = role_completion
                .candidates
                .iter()
                .find(|candidate| candidate.label == "reviewer")
                .unwrap_or_else(|| panic!("missing role completion for {role_input:?}"));
            assert_eq!(role_candidate.description, "review changes");
            assert_eq!(role_candidate.insert_text, "reviewer");
        }

        let session_input = "/session sw session-";
        let session_context = rcode_protocol::CommandCompletionContext {
            sessions: vec![rcode_protocol::CompletionSession {
                id: rcode_protocol::SessionId("session-2".to_string()),
                title: None,
                directory: None,
                focused: false,
                busy: false,
            }],
            ..Default::default()
        };
        let session_completion = rcode_protocol::complete_input(
            session_input,
            session_input.len(),
            &specs,
            &session_context,
        )
        .unwrap();
        let candidate = session_completion.candidates.first().unwrap();
        assert_eq!(candidate.label, "session-2 — unknown");
        assert_eq!(candidate.description, "session");
        assert_eq!(candidate.insert_text, "session-2");
    }

    fn invocation(command: Command) -> CommandInvocation {
        let Command::Invocation(invocation) = command else {
            panic!("input parses as a command invocation");
        };
        invocation
    }

    #[test]
    fn parses_commands_through_the_protocol_grammar() {
        let specs = fallback_specs();
        assert_eq!(
            parse("/exit", &specs).unwrap(),
            Command::Invocation(CommandInvocation {
                command_name: "/exit".to_string(),
                arguments: Vec::new(),
                options: Vec::new(),
            })
        );
        assert_eq!(
            invocation(parse("/new my chat", &specs).unwrap()).arguments[0].value,
            "my chat"
        );
        assert_eq!(
            invocation(parse("/new alpha \"beta gamma\"", &specs).unwrap()).arguments[0].value,
            "alpha beta gamma"
        );
        assert_eq!(parse("  hello world  ", &specs).unwrap(), Command::Prompt("hello world".to_string()));
        assert_eq!(
            parse("\"/help\"", &specs).unwrap(),
            Command::Prompt("\"/help\"".to_string())
        );
        assert_eq!(parse("", &specs).unwrap(), Command::Empty);
    }



    #[test]
    fn input_policy_resolves_aliases_and_ambiguous_editor_prefixes() {
        let specs = fallback_specs();
        assert_eq!(
            rcode_protocol::command_input_policy("/q", &specs),
            CommandInputPolicy::default()
        );
        let mut aliased = command_spec(
            "/report",
            &["/r"],
            "show report",
            vec![Vec::new()],
        );
        aliased.input_policy = CommandInputPolicy {
            history: CommandHistory::None,
            echo: false,
        };
        assert_eq!(
            rcode_protocol::command_input_policy("/r", &[aliased]),
            CommandInputPolicy {
                history: CommandHistory::None,
                echo: false,
            }
        );

        let mut private = command_spec(
            "/private",
            &[],
            "private input",
            vec![Vec::new()],
        );
        private.input_policy = CommandInputPolicy {
            history: CommandHistory::Process,
            echo: false,
        };
        for input in ["/private", "/private extra", "/private\" unfinished"] {
            assert_eq!(
                rcode_protocol::command_input_policy(input, &[private.clone()]),
                private.input_policy,
                "{input}"
            );
        }
        assert_eq!(
            rcode_protocol::command_input_policy("ordinary prompt", &specs),
            CommandInputPolicy::default()
        );
    }

    #[test]
    fn recognized_malformed_commands_follow_declared_history_policy() {
        let specs = fallback_specs();
        assert_eq!(
            history_policy_for_specs("ordinary prompt", &specs),
            CommandHistory::Persistent
        );
        assert_eq!(
            history_policy_for_specs("/unknown command", &specs),
            CommandHistory::None
        );
        assert_eq!(
            history_policy_for_specs("/subagent child extra", &specs),
            CommandHistory::Persistent
        );
        assert!(
            parse("/subagent child extra", &specs).is_err(),
            "history policy never makes malformed input executable"
        );

        let config = rcode_command_contract::config_command_spec();
        assert_eq!(
            history_policy_for_specs("/config set service.token \"secret\"", &[config.clone()]),
            CommandHistory::Process
        );
        assert_eq!(
            history_policy_for_specs("/config set", &[config.clone()]),
            CommandHistory::Process
        );
        assert_eq!(
            history_policy_for_specs("/config show", &[config.clone()]),
            CommandHistory::Persistent
        );
        assert_eq!(
            history_policy_for_specs("/config show extra extra", &[config]),
            CommandHistory::Process
        );

        let mut private = command_spec("/private", &[], "private input", vec![Vec::new()]);
        private.input_policy = CommandInputPolicy {
            history: CommandHistory::Process,
            echo: false,
        };
        assert_eq!(
            history_policy_for_specs("/private extra", &[private.clone()]),
            CommandHistory::Process
        );
        assert_eq!(
            history_policy_for_specs("/private\"unfinished", &[private]),
            CommandHistory::None
        );

        let mut omitted = command_spec("/omit", &[], "omitted input", vec![Vec::new()]);
        omitted.input_policy = CommandInputPolicy {
            history: CommandHistory::None,
            echo: true,
        };
        assert_eq!(
            history_policy_for_specs("/omit extra", &[omitted]),
            CommandHistory::None
        );
    }

    #[test]
    fn strict_grammar_rejects_malformed_and_surplus_arguments() {
        let specs = fallback_specs();
        for line in [
            "/exit extra",
            "/help extra",
            "/retry extra",
            "/private extra",
            "/session",
            "/session sw",
            "/session ls invalid",
            "/session rm session-2",
            "/session rm session-2 confirm extra",
            "/session rm confirm session-2",
            "/switch session-2",
            "/sessions",
            "/close confirm",
        ] {
            assert!(parse(line, &specs).is_err(), "{line}");
        }
    }

    #[test]
    fn session_grammar_accepts_only_supported_actions_and_targets() {
        let specs = fallback_specs();
        let focused = invocation(parse("/session rm confirm", &specs).unwrap());
        assert_eq!(focused.command_name, "/session");
        assert_eq!(focused.arguments[0].name, "action");
        assert_eq!(focused.arguments[0].value, "rm");
        assert_eq!(focused.arguments[1].name, "confirm");
        assert_eq!(focused.arguments[1].value, "confirm");

        let explicit = invocation(parse("/session rm session-2 confirm", &specs).unwrap());
        assert_eq!(explicit.arguments[0].value, "rm");
        assert_eq!(explicit.arguments[1].name, "session_id");
        assert_eq!(explicit.arguments[1].value, "session-2");
        assert_eq!(explicit.arguments[2].name, "confirm");
        assert_eq!(explicit.arguments[2].value, "confirm");

        let ids = specs
            .iter()
            .find(|spec| spec.name == "/session")
            .unwrap()
            .grammar
            .alternatives
            .iter()
            .flat_map(|alternative| &alternative.arguments)
            .filter(|argument| argument.name == "session_id")
            .collect::<Vec<_>>();
        assert_eq!(ids.len(), 3);
        assert!(ids.iter().all(|argument| {
            argument.candidate_source == Some(CommandCandidateSource::Sessions)
        }));
    }

    #[test]
    fn retry_command_is_local_strict_no_argument_action_with_description_and_history() {
        for tui in [false, true] {
            let specs = completion_specs(None, tui);
            let retry = specs
                .iter()
                .find(|spec| spec.name == "/retry")
                .expect("local retry descriptor exists on both surfaces");
            assert_eq!(retry.usage(), "/retry");
            assert_eq!(
                retry.summary,
                "retry the focused session's latest interrupted request"
            );
            assert!(retry.aliases.is_empty());
            assert_eq!(retry.grammar.alternatives.len(), 1);
            assert!(retry.grammar.alternatives[0].arguments.is_empty());
            assert!(parse("/retry", &specs).is_ok());
            for invalid in ["/retry extra", "/retry \"unfinished", "/retryx"] {
                assert!(parse(invalid, &specs).is_err(), "{invalid}");
            }
            assert_eq!(
                rcode_protocol::command_input_policy("/retry", &specs).history,
                CommandHistory::Persistent
            );
            assert!(
                !rcode_protocol::command_input_policy("/retry", &specs).echo,
                "/retry must not echo into the transcript"
            );

            let completion = rcode_protocol::complete_input(
                "/ret",
                "/ret".len(),
                &specs,
                &rcode_protocol::CommandCompletionContext::default(),
            )
            .expect("retry prefix has completion");
            assert_eq!(
                completion
                    .candidates
                    .iter()
                    .map(|candidate| (candidate.label.as_str(), candidate.description.as_str()))
                    .collect::<Vec<_>>(),
                vec![(
                    "/retry",
                    "retry the focused session's latest interrupted request"
                )]
            );
        }
    }

    #[test]
    fn subagent_command_accepts_only_an_optional_exact_child_id() {
        let specs = local_command_specs(false);

        let bare = invocation(parse("/subagent", &specs).unwrap());
        assert_eq!(bare.command_name, "/subagent");
        assert!(bare.arguments.is_empty());

        let targeted = invocation(parse("/subagent child:with:colon", &specs).unwrap());
        assert_eq!(targeted.arguments.len(), 1);
        assert_eq!(targeted.arguments[0].name, "child_agent_id");
        assert_eq!(targeted.arguments[0].value, "child:with:colon");
        assert!(parse("/subagent child extra", &specs).is_err());
        assert!(parse("/subagent \"unfinished", &specs).is_err());

        let descriptor = specs
            .iter()
            .find(|spec| spec.name == "/subagent")
            .expect("local child-inspection descriptor");
        let child_id = descriptor
            .grammar
            .alternatives
            .iter()
            .flat_map(|alternative| &alternative.arguments)
            .find(|argument| argument.name == "child_agent_id")
            .expect("child ID argument");
        assert_eq!(
            child_id.candidate_source,
            Some(CommandCandidateSource::Context {
                key: "subagent_id".to_string(),
            })
        );
        assert_eq!(
            descriptor.input_policy,
            CommandInputPolicy {
                history: CommandHistory::Persistent,
                echo: false,
            }
        );
        assert_eq!(
            rcode_protocol::command_input_policy("/subagent", &specs),
            descriptor.input_policy
        );
        assert_eq!(
            rcode_protocol::command_input_policy("/subagent child extra", &specs),
            descriptor.input_policy
        );
    }
    #[test]
    fn model_fallback_is_advertised_when_registry_does_not_claim_it() {
        let fallback = fallback_specs();
        for name in ["/new", "/session", "/subagent", "/model"] {
            assert!(
                fallback.iter().any(|spec| spec.name == name),
                "missing fallback completion for {name}"
            );
        }
        assert!(!fallback.iter().any(|spec| spec.name == "/reload"));
        assert!(!fallback.iter().any(|spec| spec.name == "/config"));
        assert!(parse("/config status", &fallback).is_err());

        let registry = CommandRegistry::new();
        let installed = completion_specs(Some(&registry), false);
        assert!(installed.iter().any(|spec| spec.name == "/help"));
        assert!(!installed.iter().any(|spec| spec.name == "/config"));
        assert!(installed.iter().any(|spec| spec.name == "/session"));
        assert!(installed.iter().any(|spec| spec.name == "/model"));
        assert!(parse("/config status", &installed).is_err());
        for name in ["/new", "/reload"] {
            assert!(
                !installed.iter().any(|spec| spec.name == name),
                "registered frontends must not widen with {name}"
            );
        }
        assert!(parse("/model ls --all", &installed).is_ok());
        assert!(parse("/new title", &installed).is_err());
    }

    #[test]

    fn local_model_fallback_uses_decoded_typed_arguments() {
        let specs = fallback_specs();
        let model = invocation(
            parse(
                "/model openai/gpt-4.1:high openai/o3:default",
                &specs,
            )
            .unwrap(),
        );
        assert_eq!(
            model.arguments.iter().map(|arg| arg.value.as_str()).collect::<Vec<_>>(),
            ["openai/gpt-4.1:high", "openai/o3:default"],
        );

        let switch = invocation(parse("/session sw \"session-2\"", &specs).unwrap());
        assert_eq!(switch.arguments.len(), 2);
        assert_eq!(switch.arguments[0].name, "action");
        assert_eq!(switch.arguments[0].value, "sw");
        assert_eq!(switch.arguments[1].name, "session_id");
        assert_eq!(switch.arguments[1].value, "session-2");
    }

    #[test]
    fn local_choices_are_described_by_protocol_completion() {
        fn suggestions(
            specs: &[CommandSpec],
            input: &str,
        ) -> Vec<(String, String, String)> {
            rcode_protocol::complete_input(
                input,
                input.len(),
                specs,
                &rcode_protocol::CommandCompletionContext::default(),
            )
            .expect("local command input has completion")
            .candidates
            .into_iter()
            .map(|candidate| {
                (
                    candidate.label,
                    candidate.insert_text,
                    candidate.description,
                )
            })
            .collect()
        }

        let specs = local_command_specs(true);
        assert_eq!(
            suggestions(&specs, "/session "),
            vec![
                (
                    "sw <session_id>".to_string(),
                    "sw".to_string(),
                    "switch to a session".to_string(),
                ),
                (
                    "ls [{current|all}]".to_string(),
                    "ls".to_string(),
                    "list sessions".to_string(),
                ),
                (
                    "rm [{<session_id> confirm|confirm}]".to_string(),
                    "rm".to_string(),
                    "delete a session with confirmation".to_string(),
                ),
                (
                    "mv <session_id> <to>".to_string(),
                    "mv".to_string(),
                    "move a session to another directory".to_string(),
                ),
            ],
        );
        assert_eq!(
            suggestions(&specs, "/session ls "),
            vec![
                (
                    "current".to_string(),
                    "current".to_string(),
                    "list current sessions in the preferred directory".to_string(),
                ),
                (
                    "all".to_string(),
                    "all".to_string(),
                    "list all sessions across all directories".to_string(),
                ),
            ],
        );
        assert_eq!(
            suggestions(&specs, "/session rm "),
            vec![(
                "confirm".to_string(),
                "confirm".to_string(),
                "confirm deletion".to_string(),
            )],
        );
        assert_eq!(
            suggestions(&specs, "/thinking "),
            vec![
                (
                    "on".to_string(),
                    "on".to_string(),
                    "show provider thinking in the TUI".to_string(),
                ),
                (
                    "off".to_string(),
                    "off".to_string(),
                    "hide provider thinking in the TUI".to_string(),
                ),
            ],
        );
    }

    #[test]
    fn ws03_move_descriptors_are_local_strict_and_parse_quoted_paths() {
        for tui in [false, true] {
            let registry = CommandRegistry::new();
            let view = command_view(Some(&registry), tui);
            assert!(view.is_local_spelling("/workspace"));
            assert!(view.is_local_spelling("/session"));
            assert!(!view.is_registered_spelling("/workspace"));
            assert!(!registry.specs().iter().any(|spec| {
                spec.name == "/workspace" || spec.name == "/session"
            }));
            let specs = view.specs();
            assert!(specs.iter().any(|spec| spec.name == "/workspace"));

            let ws = invocation(
                parse(
                    "/workspace mv \"../old dir\" \"/tmp/new dir\"",
                    specs,
                )
                .unwrap(),
            );
            assert_eq!(ws.command_name, "/workspace");
            assert_eq!(
                ws.arguments
                    .iter()
                    .map(|arg| (arg.name.as_str(), arg.value.as_str()))
                    .collect::<Vec<_>>(),
                [("action", "mv"), ("from", "../old dir"), ("to", "/tmp/new dir")]
            );

            let session = invocation(
                parse(
                    "/session mv session-2 \"relative/new dir\"",
                    specs,
                )
                .unwrap(),
            );
            assert_eq!(session.command_name, "/session");
            assert_eq!(
                session
                    .arguments
                    .iter()
                    .map(|arg| (arg.name.as_str(), arg.value.as_str()))
                    .collect::<Vec<_>>(),
                [
                    ("action", "mv"),
                    ("session_id", "session-2"),
                    ("to", "relative/new dir"),
                ]
            );

            for invalid in [
                "/workspace",
                "/workspace mv",
                "/workspace mv from",
                "/workspace ls a b",
                "/workspace mv a b extra",
                "/workspace mv \"unclosed b",
                "/session mv",
                "/session mv session-2",
                "/session mv session-2 dest extra",
                "/session mv \"unclosed dest",
            ] {
                assert!(parse(invalid, specs).is_err(), "{invalid}");
            }
        }
    }

    #[test]
    fn ws03_move_completion_offers_sessions_and_syntax_without_path_candidates() {
        let specs = local_command_specs(false);
        let context = rcode_protocol::CommandCompletionContext {
            sessions: vec![rcode_protocol::CompletionSession {
                id: rcode_protocol::SessionId("session-2".to_string()),
                title: None,
                directory: None,
                focused: false,
                busy: false,
            }],
            ..Default::default()
        };
        let session_slot = rcode_protocol::complete_input(
            "/session mv ",
            "/session mv ".len(),
            &specs,
            &context,
        )
        .expect("session slot completes");
        assert!(session_slot
            .candidates
            .iter()
            .any(|candidate| candidate.insert_text == "session-2"));

        for input in ["/workspace mv ", "/workspace mv src ", "/session mv session-2 "] {
            let count = rcode_protocol::complete_input(
                input,
                input.len(),
                &specs,
                &context,
            )
            .map(|completion| completion.candidates.len())
            .unwrap_or(0);
            assert_eq!(
                count, 0,
                "path slots must offer zero filesystem candidates for {input}"
            );
        }

        let ws_actions = rcode_protocol::complete_input(
            "/workspace ",
            "/workspace ".len(),
            &specs,
            &context,
        )
        .expect("workspace action completes");
        assert_eq!(ws_actions.candidates.len(), 1);
        assert_eq!(ws_actions.candidates[0].insert_text, "mv");
    }

}

#[cfg(test)]
mod workspace_trust_completion_tests {
    use super::*;
    use rcode_protocol::CommandCompletionContext;
    use std::collections::BTreeSet;

    #[test]
    fn plain_context_populates_grant_and_revoke_candidates_and_zero_directory_browsing() {
        let spec = test_trust_command_spec();
        let specs = vec![spec.clone()];
        let mut granted = BTreeSet::new();
        granted.insert("instructions".to_string());
        granted.insert("config.local.mcp".to_string());

        let mut grant_context = CommandCompletionContext::default();
        grant_context.contextual_candidates.insert(
            WORKSPACE_TRUST_PERMISSIONS_COMPLETION_KEY.to_string(),
            workspace_trust_permission_candidates("/trust grant ", &granted),
        );
        let grant_input = "/trust grant ";
        let grant_completion = rcode_protocol::complete_input(
            grant_input,
            grant_input.len(),
            &specs,
            &grant_context,
        )
        .expect("grant completion produces context candidates");
        assert!(grant_completion.candidates.iter().any(|candidate| candidate.insert_text.starts_with("instructions.*")));
        assert!(grant_completion.candidates.iter().any(|candidate| candidate.insert_text.starts_with("config.local.mcp")));
        assert!(grant_context
            .contextual_candidates
            .get(WORKSPACE_TRUST_PERMISSIONS_COMPLETION_KEY)
            .expect("grant key present")
            .iter()
            .all(|candidate| candidate.description != "Currently granted permission"));

        let mut revoke_context = CommandCompletionContext::default();
        revoke_context.contextual_candidates.insert(
            WORKSPACE_TRUST_PERMISSIONS_COMPLETION_KEY.to_string(),
            workspace_trust_permission_candidates("/trust revoke ", &granted),
        );
        let revoke_input = "/trust revoke ";
        let revoke_completion = rcode_protocol::complete_input(
            revoke_input,
            revoke_input.len(),
            &specs,
            &revoke_context,
        )
        .expect("revoke completion produces context candidates");
        let revoke_candidates = &revoke_context
            .contextual_candidates
            .get(WORKSPACE_TRUST_PERMISSIONS_COMPLETION_KEY)
            .expect("revoke key present")[..2];
        assert_eq!(revoke_candidates[0].value, "config.local.mcp");
        assert_eq!(revoke_candidates[0].description, "Currently granted permission");
        assert_eq!(revoke_candidates[1].value, "instructions");
        assert!(revoke_completion.candidates.iter().any(|candidate| candidate.insert_text.starts_with("instructions.reference")));
        assert!(!granted.contains("*"));

        let directory_input = "/trust grant instructions. ";
        let directory_completion = rcode_protocol::complete_input(
            directory_input,
            directory_input.len(),
            &specs,
            &revoke_context,
        );
        let directory_candidates = directory_completion
            .map(|completion| completion.candidates.len())
            .unwrap_or(0);
        assert_eq!(directory_candidates, 0, "directory position offers no filesystem candidates");

        let parsed = rcode_protocol::parse_command(
            "/trust grant config.shared.* \"/tmp/team project\"",
            &specs,
        )
        .expect("quoted directory parses through Protocol grammar");
        let permission = parsed.arguments.iter().find(|arg| arg.name == "permission").expect("permission arg");
        let directory_arg = parsed.arguments.iter().find(|arg| arg.name == "directory").expect("directory arg");
        assert_eq!(permission.value, "config.shared.*");
        assert_eq!(directory_arg.value, "/tmp/team project");

        let wildcard = rcode_protocol::parse_command("/trust revoke * /tmp", &specs)
            .expect("wildcard token parses literally");
        assert_eq!(wildcard.arguments[1].value, "*");
        assert_eq!(workspace_trust_completion_action("/trust revoke config"), rcode_workspace_trust_contract::PermissionCommandAction::Revoke);
        assert_eq!(workspace_trust_completion_action("/trust grant config"), rcode_workspace_trust_contract::PermissionCommandAction::Grant);
        assert_eq!(workspace_trust_completion_action("/trust"), rcode_workspace_trust_contract::PermissionCommandAction::Grant);
    }

    #[test]
    fn fs_path_completion_targets_only_permitted_commands_and_never_trust() {
        assert_eq!(
            active_fs_completion_request("/attach src/", "/attach src/".len()),
            Some((FS_PATHS_COMPLETION_KEY, "src/".to_string(), false))
        );
        assert_eq!(
            active_fs_completion_request("/new --dir /tmp/", "/new --dir /tmp/".len()),
            Some((FS_DIRS_COMPLETION_KEY, "/tmp/".to_string(), true))
        );
        assert_eq!(
            active_fs_completion_request("/session mv s-1 ", "/session mv s-1 ".len()),
            Some((FS_DIRS_COMPLETION_KEY, String::new(), true))
        );
        assert_eq!(
            active_fs_completion_request("/workspace mv ./a ", "/workspace mv ./a ".len()),
            Some((FS_DIRS_COMPLETION_KEY, String::new(), true))
        );
        assert_eq!(
            active_fs_completion_request("/trust grant instructions. /tmp/", "/trust grant instructions. /tmp/".len()),
            None,
            "/trust must stay zero-FS-I/O"
        );
        assert_eq!(
            active_fs_completion_request(
                r#"/new -d "My Folder/sub""#,
                r#"/new -d "My Folder/sub"#.len()
            ),
            Some((FS_DIRS_COMPLETION_KEY, "My Folder/sub".to_string(), true))
        );
        assert_eq!(
            active_fs_completion_request(
                r"/new -d My\ Folder/sub",
                r"/new -d My\ Folder/sub".len()
            ),
            Some((FS_DIRS_COMPLETION_KEY, "My Folder/sub".to_string(), true))
        );
        assert_eq!(
            active_fs_completion_request(
                r"/new -d 'C:\My Folder\'",
                r"/new -d 'C:\My Folder\".len()
            ),
            Some((FS_DIRS_COMPLETION_KEY, r"C:\My Folder\".to_string(), true))
        );

        let dir = std::env::temp_dir().join(format!(
            "rcode-cli-fs-test-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let home = dir.join("fake-home");
        let project = home.join("Projects").join("demo");
        let symlink_target = dir.join("real-target");
        std::fs::create_dir_all(project.join("child_dir")).unwrap();
        std::fs::create_dir_all(&symlink_target).unwrap();
        std::fs::write(project.join("pic.png"), "").unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&symlink_target, project.join("linked_dir")).unwrap();

        // Focused session == cwd -> concise relative entries + symlinked directory included.
        let all = fs_path_completion_candidates_with(
            Some(&project),
            Some(&home),
            Some(&project),
            "",
            false,
            '/',
        );
        assert!(all.iter().any(|c| c.value == "child_dir/"));
        assert!(all.iter().any(|c| c.value == "pic.png"));
        let dirs = fs_path_completion_candidates_with(
            Some(&project),
            Some(&home),
            Some(&project),
            "",
            true,
            '/',
        );
        assert!(dirs.iter().any(|c| c.value == "child_dir/"));
        #[cfg(unix)]
        assert!(dirs.iter().any(|c| c.value == "linked_dir/"), "symlinked dir must appear: {dirs:?}");

        // Focused session != cwd -> tilde-abbreviated prefix so `/new -d` resolves to session dir.
        let prefixed = fs_path_completion_candidates_with(
            Some(&project),
            Some(&home),
            Some(&dir),
            "",
            true,
            '/',
        );
        assert!(prefixed.iter().any(|c| c.value == "~/Projects/demo/child_dir/"), "{prefixed:?}");

        // No focused session -> falls back to user home directory with `~/` (Unix) / `~\` (Windows).
        let home_unix = fs_path_completion_candidates_with(None, Some(&home), Some(&dir), "", true, '/');
        assert!(home_unix.iter().any(|c| c.value == "~/Projects/"), "{home_unix:?}");

        let home_win = fs_path_completion_candidates_with(None, Some(&home), Some(&dir), "", true, '\\');
        assert!(home_win.iter().any(|c| c.value == r"~\Projects\"), "{home_win:?}");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
