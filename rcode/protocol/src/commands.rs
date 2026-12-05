//! Shared slash-command contract, thread-safe registry, and pure completion engine.
//!
//! Spec: PROTO-API-08

use crate::SessionId;
use rcode_core::{CoreError, CoreResult, Scope};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak};

/// Argument category used by frontends to provide context-sensitive completion.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandArgKind {
    None,
    FreeText,
    SessionId,
    Custom,
}

/// Declarative metadata for one shared slash command.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandSpec {
    pub name: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    pub usage: String,
    pub summary: String,
    pub takes_argument: bool,
    pub arg_kind: CommandArgKind,
}

/// Invocation context passed to a shared command.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandContext {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}

/// Result of executing a shared command.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandOutput {
    pub content: String,
    #[serde(default)]
    pub is_error: bool,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
}

/// Executable command registered with [`CommandRegistry`].
///
/// Spec: PROTO-API-08
#[async_trait::async_trait]
pub trait SharedCommand: Send + Sync {
    fn spec(&self) -> &CommandSpec;

    async fn execute(
        &self,
        scope: &Scope,
        ctx: &CommandContext,
        args: Option<&str>,
    ) -> CoreResult<CommandOutput>;
}

#[derive(Default)]
struct RegistryState {
    commands: HashMap<String, Arc<dyn SharedCommand>>,
    names: HashMap<String, String>,
}

#[derive(Default)]
struct RegistryInner {
    entries: RwLock<RegistryState>,
}

impl RegistryInner {
    fn read(&self) -> RwLockReadGuard<'_, RegistryState> {
        self.entries.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> RwLockWriteGuard<'_, RegistryState> {
        self.entries.write().unwrap_or_else(PoisonError::into_inner)
    }

    fn specs(&self) -> Vec<CommandSpec> {
        let entries = self.read();
        let mut specs: Vec<CommandSpec> = entries
            .commands
            .values()
            .map(|command| command.spec().clone())
            .collect();
        specs.sort_unstable_by(|left, right| left.name.cmp(&right.name));
        specs
    }
}

/// Thread-safe slash-command name and alias registry.
///
/// The registry starts with only `/help`; that command holds a weak reference to the registry so
/// its output always reflects the currently registered command specifications without creating a
/// reference cycle.
///
/// Spec: PROTO-API-08
pub struct CommandRegistry {
    inner: Arc<RegistryInner>,
}

impl Default for CommandRegistry {
    fn default() -> Self {
        let inner = Arc::new(RegistryInner::default());
        let spec = CommandSpec {
            name: "/help".to_string(),
            aliases: Vec::new(),
            usage: "/help".to_string(),
            summary: "show this help".to_string(),
            takes_argument: false,
            arg_kind: CommandArgKind::None,
        };
        let name = spec.name.clone();
        let command = Arc::new(HelpCommand {
            spec,
            registry: Arc::downgrade(&inner),
        });
        {
            let mut entries = inner.write();
            entries.names.insert(name.clone(), name.clone());
            entries.commands.insert(name, command);
        }
        Self { inner }
    }
}

impl CommandRegistry {
    /// Creates a registry pre-registered with only `/help`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a command after validating its canonical name and aliases.
    pub fn register(&self, command: Arc<dyn SharedCommand>) -> CoreResult<()> {
        let spec = command.spec().clone();
        if spec.name.is_empty() || !spec.name.starts_with('/') {
            return Err(command_registry_error(format!(
                "command name must be non-empty and start with '/': {:?}",
                spec.name
            )));
        }
        if let Some(alias) = spec.aliases.iter().find(|alias| !alias.starts_with('/')) {
            return Err(command_registry_error(format!(
                "command alias must start with '/': {alias:?}"
            )));
        }

        let mut entries = self.inner.write();
        if entries.names.contains_key(&spec.name) {
            return Err(duplicate_command_name(&spec.name));
        }
        for (index, alias) in spec.aliases.iter().enumerate() {
            if alias == &spec.name || spec.aliases[..index].contains(alias) {
                return Err(duplicate_command_name(alias));
            }
            if entries.names.contains_key(alias) {
                return Err(duplicate_command_name(alias));
            }
        }

        entries
            .names
            .insert(spec.name.clone(), spec.name.clone());
        for alias in &spec.aliases {
            entries.names.insert(alias.clone(), spec.name.clone());
        }
        entries.commands.insert(spec.name.clone(), command);
        Ok(())
    }

    /// Resolves a canonical command name or one of its aliases.
    pub fn get(&self, name_or_alias: &str) -> Option<Arc<dyn SharedCommand>> {
        let entries = self.inner.read();
        let canonical_name = entries.names.get(name_or_alias)?;
        entries.commands.get(canonical_name).map(Arc::clone)
    }

    /// Returns command specifications in deterministic canonical-name order.
    pub fn specs(&self) -> Vec<CommandSpec> {
        self.inner.specs()
    }

    /// Parses and executes one trimmed `/<name> [args]` command invocation.
    pub async fn execute(
        &self,
        scope: &Scope,
        ctx: &CommandContext,
        input: &str,
    ) -> CoreResult<CommandOutput> {
        let input = input.trim();
        if !input.starts_with('/') {
            return Err(command_registry_error(format!(
                "input is not a slash command: {input}"
            )));
        }

        let command_end = input.find(char::is_whitespace).unwrap_or(input.len());
        let name = &input[..command_end];
        let command = self
            .get(name)
            .ok_or_else(|| command_registry_error(format!("unknown command: {name}")))?;
        let raw_args = input[command_end..].trim();
        let args = (!raw_args.is_empty()).then_some(raw_args);
        command.execute(scope, ctx, args).await
    }
}

struct HelpCommand {
    spec: CommandSpec,
    registry: Weak<RegistryInner>,
}

#[async_trait::async_trait]
impl SharedCommand for HelpCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _ctx: &CommandContext,
        _args: Option<&str>,
    ) -> CoreResult<CommandOutput> {
        let registry = self.registry.upgrade().ok_or_else(|| {
            command_registry_error("command registry is no longer available")
        })?;
        let specs = registry.specs();
        let mut content = String::from("commands:");
        for spec in specs {
            content.push('\n');
            content.push_str("  ");
            content.push_str(&spec.usage);
            content.push_str(" — ");
            content.push_str(&spec.summary);
        }
        Ok(CommandOutput {
            content,
            is_error: false,
            extra: Map::new(),
        })
    }
}

fn command_registry_error(message: impl Into<String>) -> CoreError {
    CoreError::External {
        extension: "protocol".into(),
        message: message.into(),
    }
}

fn duplicate_command_name(name: &str) -> CoreError {
    command_registry_error(format!("duplicate command name or alias: {name}"))
}

/// Session metadata used to complete a `SessionId` command argument.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionSession {
    pub id: SessionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default)]
    pub focused: bool,
    #[serde(default)]
    pub busy: bool,
}

/// One command or session completion candidate.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionCandidate {
    pub insert_text: String,
    pub label: String,
    pub description: String,
    pub trailing_space: bool,
}

/// Completion candidates, contextual hint, and the byte range to replace in the input.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionResult {
    pub candidates: Vec<CompletionCandidate>,
    pub hint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replace_range: Option<(usize, usize)>,
}

/// Returns command or active-session completions for the input prefix at a byte-offset cursor.
///
/// Cursor positions beyond the input are clamped to its length; positions inside a UTF-8 code
/// point are snapped backward to the nearest character boundary. Replacement ranges are byte
/// offsets into `input`.
///
/// Spec: PROTO-API-08
pub fn complete_input(
    input: &str,
    cursor: usize,
    commands: &[CommandSpec],
    sessions: &[CompletionSession],
) -> Option<CompletionResult> {
    let cursor = clamp_cursor(input, cursor);
    let prefix = &input[..cursor];
    let trimmed = prefix.trim_start();
    if !trimmed.starts_with('/') {
        return None;
    }

    let leading_bytes = prefix.len() - trimmed.len();
    let command_end = trimmed.find(char::is_whitespace).unwrap_or(trimmed.len());
    let command_name = &trimmed[..command_end];

    if command_end == trimmed.len() {
        let token_start = leading_bytes;
        let token_end = token_end(input, token_start);
        let mut candidates = Vec::new();
        let mut exact_non_argument_match = None;

        for spec in commands {
            let matched_name = if spec.name.starts_with(command_name) {
                Some(spec.name.as_str())
            } else {
                spec.aliases
                    .iter()
                    .find(|alias| alias.starts_with(command_name))
                    .map(String::as_str)
            };
            let Some(matched_name) = matched_name else {
                continue;
            };

            if candidates.is_empty() {
                if !spec.takes_argument && command_name == matched_name {
                    exact_non_argument_match = Some(spec);
                }
            } else {
                exact_non_argument_match = None;
            }
            candidates.push(CompletionCandidate {
                insert_text: matched_name.to_string(),
                label: spec.usage.clone(),
                description: spec.summary.clone(),
                trailing_space: spec.takes_argument,
            });
        }

        if candidates.len() == 1 {
            if let Some(spec) = exact_non_argument_match {
                return Some(CompletionResult {
                    candidates: Vec::new(),
                    hint: command_hint(spec),
                    replace_range: None,
                });
            }
        }

        return Some(CompletionResult {
            candidates,
            hint: "Command completion".to_string(),
            replace_range: Some((token_start, token_end)),
        });
    }

    let Some(spec) = commands.iter().find(|spec| {
        spec.name == command_name || spec.aliases.iter().any(|alias| alias == command_name)
    }) else {
        return None;
    };
    if spec.arg_kind != CommandArgKind::SessionId {
        return Some(CompletionResult {
            candidates: Vec::new(),
            hint: command_hint(spec),
            replace_range: None,
        });
    }

    let args_with_separators = &trimmed[command_end..];
    let separator_bytes = args_with_separators.len() - args_with_separators.trim_start().len();
    let args_prefix = &args_with_separators[separator_bytes..];
    let arg_end = args_prefix.find(char::is_whitespace).unwrap_or(args_prefix.len());
    let arg_prefix = &args_prefix[..arg_end];
    if args_prefix[arg_end..].split_whitespace().next().is_some() {
        return None;
    }

    let argument_start = leading_bytes + command_end + separator_bytes;
    let replace_range = if arg_prefix.is_empty() {
        (cursor, cursor)
    } else {
        (argument_start, token_end(input, argument_start))
    };
    let candidates = sessions
        .iter()
        .filter(|session| {
            starts_with_case_insensitive(&session.id.0, arg_prefix)
                || session.title.as_deref().is_some_and(|title| {
                    starts_with_case_insensitive(title, arg_prefix)
                })
        })
        .map(|session| {
            let mut label = session.id.0.clone();
            if let Some(title) = &session.title {
                label.push_str(" (");
                label.push_str(title);
                label.push(')');
            }
            if session.focused {
                label.push_str(" [*]");
            }
            if session.busy {
                label.push_str(" [~]");
            }
            CompletionCandidate {
                insert_text: session.id.0.clone(),
                label,
                description: session
                    .title
                    .clone()
                    .unwrap_or_else(|| "session".to_string()),
                trailing_space: false,
            }
        })
        .collect();
    let hint = if sessions.is_empty() {
        "no active sessions".to_string()
    } else {
        command_hint(spec)
    };

    Some(CompletionResult {
        candidates,
        hint,
        replace_range: Some(replace_range),
    })
}

fn clamp_cursor(input: &str, cursor: usize) -> usize {
    let mut cursor = cursor.min(input.len());
    while !input.is_char_boundary(cursor) {
        cursor -= 1;
    }
    cursor
}

fn token_end(input: &str, token_start: usize) -> usize {
    input[token_start..]
        .find(char::is_whitespace)
        .map_or(input.len(), |offset| token_start + offset)
}

fn command_hint(spec: &CommandSpec) -> String {
    format!("{} — {}", spec.usage, spec.summary)
}

fn starts_with_case_insensitive(value: &str, prefix: &str) -> bool {
    let mut value = value.chars().flat_map(char::to_lowercase);
    prefix
        .chars()
        .flat_map(char::to_lowercase)
        .all(|character| value.next() == Some(character))
}
