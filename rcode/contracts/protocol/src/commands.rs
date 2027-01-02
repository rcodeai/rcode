//! Shared slash-command contract, thread-safe registry, and pure completion engine.
//!
//! Spec: PROTO-API-08, PROTO-API-10, PROTO-API-12

use crate::{
    ModelCatalogSnapshot, OperationContext, OperationId, OperationSource, Presentation, SessionId,
    ThinkingLevel,
};
use rcode_core::{CoreError, CoreResult, Scope};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::any::{Any, TypeId};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::sync::{
    Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak,
};

mod completion;
mod lexer;
mod parser;
mod usage;

pub use completion::{
    command_completion_slot, complete_input, complete_input_with_catalog,
    complete_input_with_catalog_and_raw_syntax, complete_input_with_raw_syntax,
    complete_input_with_segments, complete_input_with_sources, complete_input_with_syntax_spans,
    CompletionSyntax,
};
pub use parser::{classify_command_name, parse_command};
pub use usage::{
    compact_branch_label_syntax, compact_hint_syntax, compact_usage_syntax, help_syntax,
    CommandSyntax, CommandSyntaxRole, CommandSyntaxSpan,
};

/// One fixed choice and its completion description.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandChoice {
    pub value: String,
    pub description: String,
}

/// One argument accepted by a shared slash-command grammar.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CommandArgKind {
    /// One decoded shell-like token.
    Token,
    /// One decoded token interpreted by the owner as a session identifier.
    SessionId,
    /// One token that must equal this case-sensitive literal.
    Literal {
        value: String,
        description: String,
    },
    /// One token selected from these case-sensitive literal values.
    Choice {
        values: Vec<CommandChoice>,
    },
    /// The remaining shell-like words as one decoded value, retaining whitespace
    /// between source words.
    FreeTextRemainder,
    /// The remaining source text, passed verbatim to the command's embedded syntax.
    RawRemainder,
}

/// Cardinality of one grammar argument.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandArgCardinality {
    Required,
    Optional,
    ZeroOrMore,
    OneOrMore,
}

/// Source of safe, logical values for argument completion.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CommandCandidateSource {
    /// Values and safe display metadata come from `CommandCompletionContext::sessions`.
    Sessions,
    /// Values and safe display metadata come from the matching context key.
    Context { key: String },
}

/// Descriptor-scoped syntax-only source for completing one raw remainder.
///
/// `source_key` selects the caller-scoped [`CommandRawSyntaxSource`], and `key_argument`
/// names an earlier decoded argument whose value keys that source's entries.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandRawSyntaxSpec {
    pub source_key: String,
    pub key_argument: String,
}

/// One argument descriptor in a shared command grammar.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandArgSpec {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub syntax_label: Option<String>,
    pub kind: CommandArgKind,
    pub cardinality: CommandArgCardinality,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_source: Option<CommandCandidateSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_syntax: Option<CommandRawSyntaxSpec>,
}

/// Eligibility of a submitted command line for history.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandHistory {
    None,
    Process,
    #[default]
    Persistent,
}

/// History and echo behavior for one submitted command line.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandInputPolicy {
    pub history: CommandHistory,
    pub echo: bool,
}

impl Default for CommandInputPolicy {
    fn default() -> Self {
        Self {
            history: CommandHistory::Persistent,
            echo: true,
        }
    }
}

/// One complete accepted argument sequence.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandAlternative {
    pub arguments: Vec<CommandArgSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<CommandOptionSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_policy: Option<CommandInputPolicy>,
}

/// One named option accepted by a command alternative.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandOptionSpec {
    pub name: String,
    pub long: String,
    pub short: Option<char>,
    pub description: String,
    pub arity: CommandOptionArity,
    #[serde(default)]
    pub repeatable: bool,
}

/// Whether a named option consumes a separate token value.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CommandOptionArity {
    Flag,
    Value {
        kind: CommandArgKind,
        candidate_source: Option<CommandCandidateSource>,
    },
}

/// Complete shared argument grammar for a command.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandGrammar {
    /// Complete argument sequences accepted by this command. An empty `arguments`
    /// sequence is the explicit no-argument form.
    pub alternatives: Vec<CommandAlternative>,
}

/// Declarative metadata for one shared slash command.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandSpec {
    pub name: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    pub summary: String,
    pub grammar: CommandGrammar,
    /// Defaults to persistent history and echo; omitted on the wire when default.
    #[serde(default, skip_serializing_if = "is_default_command_input_policy")]
    pub input_policy: CommandInputPolicy,
}

fn is_default_command_input_policy(policy: &CommandInputPolicy) -> bool {
    *policy == CommandInputPolicy::default()
}

fn restrictive_input_policy(
    left: CommandInputPolicy,
    right: CommandInputPolicy,
) -> CommandInputPolicy {
    let history = match (left.history, right.history) {
        (CommandHistory::None, _) | (_, CommandHistory::None) => CommandHistory::None,
        (CommandHistory::Process, _) | (_, CommandHistory::Process) => CommandHistory::Process,
        _ => CommandHistory::Persistent,
    };
    CommandInputPolicy {
        history,
        echo: left.echo && right.echo,
    }
}

fn conservative_spec_input_policy(spec: &CommandSpec) -> CommandInputPolicy {
    spec.grammar.alternatives.iter().fold(
        spec.input_policy,
        |policy, alternative| {
            restrictive_input_policy(
                policy,
                alternative.input_policy.unwrap_or(spec.input_policy),
            )
        },
    )
}

fn uniform_spec_input_policy(spec: &CommandSpec) -> Option<CommandInputPolicy> {
    let mut alternative_policy = None;
    let mut alternatives_are_uniform = true;
    let mut conservative = spec.input_policy;

    for alternative in &spec.grammar.alternatives {
        let effective = alternative.input_policy.unwrap_or(spec.input_policy);
        conservative = restrictive_input_policy(conservative, effective);
        match alternative_policy {
            Some(previous) if previous != effective => alternatives_are_uniform = false,
            None => alternative_policy = Some(effective),
            _ => {}
        }
    }

    (alternatives_are_uniform
        && alternative_policy.map_or(true, |effective| effective == conservative))
    .then_some(conservative)
}

/// Resolves history and echo policy without executing or admitting a command.
///
/// Spec: PROTO-API-08
pub fn command_input_policy(input: &str, commands: &[CommandSpec]) -> CommandInputPolicy {
    let Some(classification) = parser::classify_command_name_word(input) else {
        return CommandInputPolicy::default();
    };
    let name = classification.decoded_name.as_ref();
    let mut matching = commands.iter().filter(|spec| {
        if classification.ambiguous {
            spec.name.starts_with(name)
                || spec.aliases.iter().any(|alias| alias.starts_with(name))
        } else {
            spec.name == name || spec.aliases.iter().any(|alias| alias == name)
        }
    });
    let Some(spec) = matching.next() else {
        return CommandInputPolicy::default();
    };

    if classification.ambiguous {
        return matching.fold(conservative_spec_input_policy(spec), |policy, spec| {
            restrictive_input_policy(policy, conservative_spec_input_policy(spec))
        });
    }

    if let Some(policy) = uniform_spec_input_policy(spec) {
        return policy;
    }

    parser::matching_alternative_index(input, classification.raw_span.end, spec)
        .and_then(|index| spec.grammar.alternatives.get(index))
        .map(|alternative| alternative.input_policy.unwrap_or(spec.input_policy))
        .unwrap_or_else(|| conservative_spec_input_policy(spec))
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

/// Byte span in the original command line.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandByteSpan {
    /// Inclusive UTF-8 byte offset in the original command line.
    pub start: usize,
    /// Exclusive UTF-8 byte offset in the original command line.
    pub end: usize,
}

/// Lexical classification of the first slash-command verb before strict parsing.
///
/// Spec: PROTO-API-10
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandNameClassification {
    /// Fully decoded first token, or the unambiguous decoded prefix when `ambiguous`.
    /// Always includes the raw, literal leading `/`.
    pub decoded_name: String,
    /// UTF-8 byte span for `decoded_name`; excludes an uncertain suffix and arguments.
    pub raw_span: CommandByteSpan,
    /// True only when an unfinished quote or trailing escape obscures the token boundary.
    pub ambiguous: bool,
}

/// One parsed argument value and its source span.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandArgument {
    /// The descriptor's name; repeated values produce repeated entries with this name.
    pub name: String,
    /// Decoded logical value, except `RawRemainder`, which is the exact source text.
    pub value: String,
    /// Original source bytes, including quotes and escapes where applicable.
    pub raw_span: CommandByteSpan,
}

/// Successfully parsed shared command invocation.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandInvocation {
    /// Always the canonical command name, even when the input used an alias.
    pub command_name: String,
    pub arguments: Vec<CommandArgument>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<CommandOptionOccurrence>,
}

/// One parsed named-option occurrence and its original source ranges.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandOptionOccurrence {
    pub name: String,
    pub value: Option<String>,
    pub option_span: CommandByteSpan,
    pub value_span: Option<CommandByteSpan>,
    pub preceding_positional_count: usize,
}

/// Result of executing a shared or caller-bound command.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandOutput {
    pub content: String,
    #[serde(default)]
    pub is_error: bool,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub extra: Map<String, Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presentation: Option<Presentation>,
}

impl CommandOutput {
    /// Builds a presented output together with its plain-text fallback.
    pub fn presented(presentation: Presentation, is_error: bool) -> Self {
        let content = presentation.plain_text();
        Self {
            content,
            is_error,
            extra: Map::new(),
            presentation: Some(presentation),
        }
    }
}


/// Classification of one complete parsed command invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandKind {
    Query,
    Action,
    Caller,
}

/// How an action's terminal feedback is delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandFeedback {
    Direct,
    OperationMessage,
}

/// Terminal behavior associated with a prepared command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandTerminal {
    None,
    Reload,
}

/// Strictly parsed handler invocation classified before action admission.
///
/// This value is intentionally neither `Clone` nor serializable, so a handler and its prepared
/// invocation cannot be duplicated or reconstructed from a wire payload.
pub struct PreparedCommand {
    handler: RegisteredCommand,
    invocation: CommandInvocation,
    kind: CommandKind,
}

impl PreparedCommand {
    /// Returns the feedback route for an action; queries and caller-bound commands are direct.
    pub fn feedback(&self) -> CommandFeedback {
        if self.kind != CommandKind::Action {
            return CommandFeedback::Direct;
        }

        match &self.handler {
            RegisteredCommand::Shared(command) => command.feedback(),
            RegisteredCommand::Caller(_) => CommandFeedback::Direct,
        }
    }

    /// Returns terminal behavior for an action or parsed caller invocation, independent of
    /// its feedback route.
    pub fn terminal(&self) -> CommandTerminal {
        match &self.handler {
            RegisteredCommand::Shared(command) => {
                if self.kind != CommandKind::Action {
                    return CommandTerminal::None;
                }
                command.terminal(&self.invocation)
            }
            RegisteredCommand::Caller(command) => {
                if self.kind != CommandKind::Caller {
                    return CommandTerminal::None;
                }
                command.terminal(&self.invocation)
            }
        }
    }

    /// Returns the command's pre-admission classification.
    pub fn kind(&self) -> CommandKind {
        self.kind
    }
}

/// Executable command registered with [`CommandRegistry`].
///
/// Spec: PROTO-API-08
#[async_trait::async_trait]
pub trait SharedCommand: Send + Sync {
    fn spec(&self) -> &CommandSpec;
    /// Purely classifies the complete parsed invocation before operation admission.
    fn kind(&self, invocation: &CommandInvocation) -> CommandKind;

    /// Synchronous, command-scoped completion candidates.
    fn completion_sources(&self, _scope: &Scope) -> Vec<CommandInputSource> {
        Vec::new()
    }

    /// Returns how an action's terminal feedback is delivered.
    fn feedback(&self) -> CommandFeedback {
        CommandFeedback::Direct
    }

    /// Returns terminal behavior associated with a parsed invocation.
    fn terminal(&self, _invocation: &CommandInvocation) -> CommandTerminal {
        CommandTerminal::None
    }

    async fn execute(
        &self,
        scope: &Scope,
        operation: Option<OperationContext>,
        ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput>;
}

/// Result of invoking a caller-bound command.
///
/// Spec: PROTO-API-08/12
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallerCommandResult {
    pub operation_id: Option<OperationId>,
    pub output: CommandOutput,
}

/// Executable command registered for trusted caller-owned continuations.
///
/// Spec: PROTO-API-08
#[async_trait::async_trait]
pub trait CallerCommand: Send + Sync {
    fn spec(&self) -> &CommandSpec;

    fn checkpoint_sources(&self, _scope: &Scope) -> Vec<CommandInputSource> {
        Vec::new()
    }

    async fn input_sources(&self, scope: &Scope) -> Vec<CommandInputSource> {
        self.checkpoint_sources(scope)
    }

    /// Returns synchronous sources specialized to decoded words preceding the active word.
    fn checkpoint_sources_for_input(
        &self,
        scope: &Scope,
        _context: &CommandInputContext,
    ) -> Vec<CommandInputSource> {
        self.checkpoint_sources(scope)
    }

    /// Returns asynchronous sources specialized to decoded words preceding the active word.
    async fn input_sources_for_input(
        &self,
        scope: &Scope,
        _context: &CommandInputContext,
    ) -> Vec<CommandInputSource> {
        self.input_sources(scope).await
    }

    fn checkpoint_raw_syntax_sources(&self, _scope: &Scope) -> Vec<CommandRawSyntaxSource> {
        Vec::new()
    }

    async fn raw_syntax_sources(&self, scope: &Scope) -> Vec<CommandRawSyntaxSource> {
        self.checkpoint_raw_syntax_sources(scope)
    }

    fn checkpoint_raw_syntax_sources_for_input(
        &self,
        scope: &Scope,
        _context: &CommandInputContext,
    ) -> Vec<CommandRawSyntaxSource> {
        self.checkpoint_raw_syntax_sources(scope)
    }

    async fn raw_syntax_sources_for_input(
        &self,
        scope: &Scope,
        _context: &CommandInputContext,
    ) -> Vec<CommandRawSyntaxSource> {
        self.raw_syntax_sources(scope).await
    }

    fn refine_history(
        &self,
        _input: &str,
        _sources: &[CommandInputSource],
        eligibility: CommandHistory,
    ) -> CommandHistory {
        eligibility
    }

    fn confirmation(&self, _invocation: &CommandInvocation) -> CommandConfirmation {
        CommandConfirmation::None
    }

    /// Returns terminal behavior declared for this parsed caller invocation.
    fn terminal(&self, _invocation: &CommandInvocation) -> CommandTerminal {
        CommandTerminal::None
    }

    async fn execute(
        &self,
        scope: &Scope,
        caller: &mut CommandCaller,
        operation: Option<OperationContext>,
        ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CallerCommandResult>;
}

/// A private typed continuation store owned by one trusted command origin.
///
/// Spec: PROTO-API-08
#[derive(Default)]
pub struct CommandCaller {
    values: HashMap<TypeId, Box<dyn Any + Send + Sync>>,
    confirmation: Arc<Mutex<Option<PendingConfirmation>>>,
    confirmation_owner: Arc<Mutex<Option<ActiveConfirmationOwner>>>,
    source: OperationSource,
}

struct PendingConfirmation {
    owner: String,
    value: Box<dyn Any + Send + Sync>,
    retain_on_drop: bool,
}

#[derive(Clone)]
struct ActiveConfirmationOwner {
    command: String,
    classification: CommandConfirmation,
}

impl CommandCaller {
    pub fn with_source(source: OperationSource) -> Self {
        Self {
            source,
            ..Self::default()
        }
    }

    pub fn source(&self) -> OperationSource {
        self.source
    }

    pub fn insert<T: Send + Sync + 'static>(&mut self, value: T) {
        self.values.insert(TypeId::of::<T>(), Box::new(value));
    }

    pub fn take<T: Send + Sync + 'static>(&mut self) -> Option<T> {
        self.values
            .remove(&TypeId::of::<T>())
            .and_then(|value| value.downcast::<T>().ok())
            .map(|value| *value)
    }

    /// Replaces the pending confirmation only while its owning command handles a preview.
    pub fn set_confirmation<T: Send + Sync + 'static>(&mut self, value: T) {
        let active = confirmation_owner_lock(&self.confirmation_owner).clone();
        let Some(active) = active
            .filter(|active| active.classification == CommandConfirmation::Preview)
        else {
            return;
        };
        *confirmation_slot_lock(&self.confirmation) = Some(PendingConfirmation {
            owner: active.command,
            value: Box::new(value),
            retain_on_drop: false,
        });
    }

    /// Takes the pending capability only from its owner while handling a confirmation.
    pub fn take_confirmation<T: Send + Sync + 'static>(&mut self) -> Option<T> {
        let active = confirmation_owner_lock(&self.confirmation_owner).clone()?;
        if active.classification != CommandConfirmation::Confirm {
            return None;
        }
        let mut slot = confirmation_slot_lock(&self.confirmation);
        let pending = slot.as_ref()?;
        if pending.owner != active.command || !pending.value.is::<T>() {
            return None;
        }
        slot.take()?
            .value
            .downcast::<T>()
            .ok()
            .map(|value| *value)
    }

    /// Atomically takes a matching pending confirmation under `Confirm`.
    ///
    /// An explicit predicate mismatch retains the exact entry across `Confirm` guard drop;
    /// every other unmatched `Confirm` drop path clears it as before.
    pub fn take_confirmation_if<T: Send + Sync + 'static>(
        &mut self,
        matches: impl FnOnce(&T) -> bool,
    ) -> Option<T> {
        let active = confirmation_owner_lock(&self.confirmation_owner).clone()?;
        if active.classification != CommandConfirmation::Confirm {
            return None;
        }
        let mut slot = confirmation_slot_lock(&self.confirmation);
        let pending = slot.as_mut()?;
        if pending.owner != active.command {
            return None;
        }
        let value = pending.value.downcast_ref::<T>()?;
        if !matches(value) {
            pending.retain_on_drop = true;
            return None;
        }
        slot.take()?
            .value
            .downcast::<T>()
            .ok()
            .map(|value| *value)
    }

    pub fn has_confirmation(&self) -> bool {
        confirmation_slot_lock(&self.confirmation).is_some()
    }

    pub fn discard_confirmation(&mut self) {
        *confirmation_slot_lock(&self.confirmation) = None;
    }

    fn bind_confirmation_owner(
        &self,
        owner: &str,
        classification: CommandConfirmation,
    ) -> ConfirmationOwnerGuard {
        let owner_slot = Arc::clone(&self.confirmation_owner);
        let previous = std::mem::replace(
            &mut *confirmation_owner_lock(&owner_slot),
            Some(ActiveConfirmationOwner {
                command: owner.to_string(),
                classification,
            }),
        );
        ConfirmationOwnerGuard {
            owner_slot,
            confirmation_slot: Arc::clone(&self.confirmation),
            owner: owner.to_string(),
            classification,
            previous,
            keep_preview: false,
        }
    }
}

fn confirmation_owner_lock(
    slot: &Mutex<Option<ActiveConfirmationOwner>>,
) -> MutexGuard<'_, Option<ActiveConfirmationOwner>> {
    slot.lock().unwrap_or_else(PoisonError::into_inner)
}

fn confirmation_slot_lock(
    slot: &Mutex<Option<PendingConfirmation>>,
) -> MutexGuard<'_, Option<PendingConfirmation>> {
    slot.lock().unwrap_or_else(PoisonError::into_inner)
}

struct ConfirmationOwnerGuard {
    owner_slot: Arc<Mutex<Option<ActiveConfirmationOwner>>>,
    confirmation_slot: Arc<Mutex<Option<PendingConfirmation>>>,
    owner: String,
    classification: CommandConfirmation,
    previous: Option<ActiveConfirmationOwner>,
    keep_preview: bool,
}

impl ConfirmationOwnerGuard {
    fn keep_preview(&mut self) {
        self.keep_preview = true;
    }
}

impl Drop for ConfirmationOwnerGuard {
    fn drop(&mut self) {
        if self.classification == CommandConfirmation::Confirm
            || (self.classification == CommandConfirmation::Preview && !self.keep_preview)
        {
            let mut confirmation = confirmation_slot_lock(&self.confirmation_slot);
            if let Some(pending) = confirmation
                .as_mut()
                .filter(|pending| pending.owner == self.owner)
            {
                if pending.retain_on_drop {
                    pending.retain_on_drop = false;
                } else {
                    *confirmation = None;
                }
            }
        }
        *confirmation_owner_lock(&self.owner_slot) = self.previous.take();
    }
}


/// One registered shared or caller-bound command handler.
///
/// Spec: PROTO-API-08
#[derive(Clone)]
pub enum RegisteredCommand {
    Shared(Arc<dyn SharedCommand>),
    Caller(Arc<dyn CallerCommand>),
}

impl RegisteredCommand {
    pub fn spec(&self) -> &CommandSpec {
        match self {
            Self::Shared(command) => command.spec(),
            Self::Caller(command) => command.spec(),
        }
    }
}

#[derive(Default)]
struct RegistryState {
    commands: HashMap<String, RegisteredCommand>,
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
            summary: "show this help".to_string(),
            grammar: CommandGrammar {
                alternatives: vec![CommandAlternative {
                    arguments: Vec::new(),
                    options: Vec::new(),
                    input_policy: None,
                }],
            },
            input_policy: CommandInputPolicy::default(),
        };
        let name = spec.name.clone();
        let command = Arc::new(HelpCommand {
            spec,
            registry: Arc::downgrade(&inner),
        });
        {
            let mut entries = inner.write();
            entries.names.insert(name.clone(), name.clone());
            entries
                .commands
                .insert(name, RegisteredCommand::Shared(command));
        }
        Self { inner }
    }
}

impl CommandRegistry {
    /// Creates a registry pre-registered with only `/help`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a command after validating its canonical name, aliases, and grammar.
    pub fn register(&self, command: Arc<dyn SharedCommand>) -> CoreResult<()> {
        self.register_handler(RegisteredCommand::Shared(command))
    }

    /// Registers a caller-bound command in the shared command-name namespace.
    pub fn register_caller(&self, command: Arc<dyn CallerCommand>) -> CoreResult<()> {
        self.register_handler(RegisteredCommand::Caller(command))
    }

    fn register_handler(&self, command: RegisteredCommand) -> CoreResult<()> {
        let spec = command.spec();
        if !is_command_name(&spec.name) {
            return Err(command_registry_error(
                "command name must be '/' followed by ASCII letters, digits, '_' or '-'",
            ));
        }
        if spec.aliases.iter().any(|alias| !is_command_name(alias)) {
            return Err(command_registry_error(
                "command alias must be '/' followed by ASCII letters, digits, '_' or '-'",
            ));
        }
        parser::validate_spec(spec).map_err(command_registry_error)?;

        let name = spec.name.clone();
        let aliases = spec.aliases.clone();
        let mut entries = self.inner.write();
        if entries.names.contains_key(&name) {
            return Err(duplicate_command_name(&name));
        }
        for (index, alias) in aliases.iter().enumerate() {
            if alias == &name || aliases[..index].contains(alias) {
                return Err(duplicate_command_name(alias));
            }
            if entries.names.contains_key(alias) {
                return Err(duplicate_command_name(alias));
            }
        }

        entries.names.insert(name.clone(), name.clone());
        for alias in aliases {
            entries.names.insert(alias, name.clone());
        }
        entries.commands.insert(name, command);
        Ok(())
    }

    /// Resolves a canonical command name or one of its aliases.
    pub fn get(&self, name_or_alias: &str) -> Option<RegisteredCommand> {
        let entries = self.inner.read();
        let canonical_name = entries.names.get(name_or_alias)?;
        entries.commands.get(canonical_name).cloned()
    }

    /// Builds an independent registry containing all commands at this instant.
    ///
    /// The snapshot's `/help` is bound to its own command specifications.
    pub fn snapshot(&self) -> Self {
        let snapshot = Self::default();
        let source = self.inner.read();
        let mut destination = snapshot.inner.write();
        for command in source.commands.values() {
            let spec = command.spec();
            if spec.name == "/help" {
                continue;
            }
            destination.names.insert(spec.name.clone(), spec.name.clone());
            for alias in &spec.aliases {
                destination
                    .names
                    .insert(alias.clone(), spec.name.clone());
            }
            destination
                .commands
                .insert(spec.name.clone(), command.clone());
        }
        drop(destination);
        drop(source);
        snapshot
    }

    fn input_handlers(&self) -> Vec<RegisteredCommand> {
        let entries = self.inner.read();
        let mut handlers = entries.commands.values().cloned().collect::<Vec<_>>();
        handlers.sort_unstable_by(|left, right| left.spec().name.cmp(&right.spec().name));
        handlers
    }

    /// Acquires synchronous verified metadata sources for checkpoints.
    pub fn checkpoint_inputs(&self, scope: &Scope) -> CommandInputs {
        CommandInputs {
            scope: Some(scope.clone()),
            commands: self
                .input_handlers()
                .into_iter()
                .map(|command| {
                    let (sources, raw_syntax_sources) = match &command {
                        RegisteredCommand::Caller(handler) => (handler.checkpoint_sources(scope), handler.checkpoint_raw_syntax_sources(scope)),
                        RegisteredCommand::Shared(handler) => (handler.completion_sources(scope), Vec::new()),
                    };
                    CommandInputEntry {
                        history_sources: sources.clone(),
                        sources,
                        context: None,
                        raw_syntax_sources,
                        command,
                    }
                })
                .collect(),
        }
    }

    /// Acquires dynamic sources only for the exact caller command named by this input.
    pub async fn command_inputs(&self, scope: &Scope, input: &str) -> CommandInputs {
        self.command_inputs_at(scope, input, input.len()).await
    }

    /// Acquires dynamic sources for the caller command and completion cursor.
    pub async fn command_inputs_at(&self, scope: &Scope, input: &str, cursor: usize) -> CommandInputs {
        let cursor = completion::clamp_cursor(input, cursor);
        let prefix = &input[..cursor];
        let Some(classification) = parser::classify_command_name_word(prefix)
            .filter(|classification| !classification.ambiguous)
        else {
            return CommandInputs::default();
        };
        let Some(command) = self.get(classification.decoded_name.as_ref()) else {
            return CommandInputs::default();
        };
        let context = input_context(input, cursor, command.spec());
        let (history_sources, sources, raw_syntax_sources) = match &command {
            RegisteredCommand::Caller(handler) => (
                handler.checkpoint_sources(scope),
                handler.input_sources_for_input(scope, &context).await,
                handler.raw_syntax_sources_for_input(scope, &context).await,
            ),
            RegisteredCommand::Shared(handler) => {
                let sources = handler.completion_sources(scope);
                (sources.clone(), sources, Vec::new())
            }
        };
        CommandInputs {
            scope: Some(scope.clone()),
            commands: vec![CommandInputEntry {
                command,
                context: Some(context),
                history_sources,
                sources,
                raw_syntax_sources,
            }],
        }
    }

    /// Classifies only a strictly valid registered caller-command invocation.
    pub fn confirmation(&self, input: &str) -> CommandConfirmation {
        let Ok(invocation) = self.parse(input) else {
            return CommandConfirmation::None;
        };
        let Some(RegisteredCommand::Caller(command)) = self.get(&invocation.command_name) else {
            return CommandConfirmation::None;
        };
        command.confirmation(&invocation)
    }

    /// Returns command specifications in deterministic canonical-name order.
    pub fn specs(&self) -> Vec<CommandSpec> {
        self.inner.specs()
    }

    /// Strictly parses one command line using its registered command grammar.
    pub fn parse(&self, input: &str) -> CoreResult<CommandInvocation> {
        parser::parse_registry(input, &self.inner)
    }

    /// Strictly parses an invocation, resolves its handler, and classifies it before admission.
    pub fn prepare(&self, input: &str) -> CoreResult<PreparedCommand> {
        let invocation = self.parse(input)?;
        let handler = self
            .get(&invocation.command_name)
            .ok_or_else(|| command_registry_error("unknown command"))?;
        let kind = match &handler {
            RegisteredCommand::Shared(command) => command.kind(&invocation),
            RegisteredCommand::Caller(_) => CommandKind::Caller,
        };
        Ok(PreparedCommand {
            handler,
            invocation,
            kind,
        })
    }

    /// Executes only an already prepared shared command.
    pub async fn execute(
        &self,
        scope: &Scope,
        operation: Option<OperationContext>,
        ctx: &CommandContext,
        prepared: PreparedCommand,
    ) -> CoreResult<CommandOutput> {
        let RegisteredCommand::Shared(handler) = prepared.handler else {
            return Err(command_registry_error(
                "caller-bound commands require execute_caller",
            ));
        };
        if prepared.kind == CommandKind::Caller {
            return Err(command_registry_error(
                "prepared command route does not match its handler",
            ));
        }
        if prepared.kind == CommandKind::Query
            && operation
                .as_ref()
                .is_some_and(|context| context.is_completion_owner())
        {
            return Err(command_registry_error(
                "a standalone query cannot own an operation completion permit",
            ));
        }
        if prepared.kind == CommandKind::Action && operation.is_none() {
            return Err(command_registry_error(
                "an action requires an operation context",
            ));
        }
        let operation = match (prepared.kind, operation) {
            (CommandKind::Query, Some(context)) => Some(context.nested()),
            (_, operation) => operation,
        };
        handler
            .execute(scope, operation, ctx, &prepared.invocation)
            .await
    }

    /// Executes only an already prepared caller-bound command without issuing an operation ID.
    pub async fn execute_caller(
        &self,
        scope: &Scope,
        caller: &mut CommandCaller,
        operation: Option<OperationContext>,
        ctx: &CommandContext,
        prepared: PreparedCommand,
    ) -> CoreResult<CallerCommandResult> {
        if prepared.kind != CommandKind::Caller {
            return Err(command_registry_error(
                "prepared command route does not match its handler",
            ));
        }
        let RegisteredCommand::Caller(handler) = prepared.handler else {
            return Err(command_registry_error("shared commands require execute"));
        };
        let operation = match handler.terminal(&prepared.invocation) {
            CommandTerminal::None => {
                if operation.is_some() {
                    return Err(command_registry_error(
                        "a non-reload caller command cannot receive an operation context",
                    ));
                }
                None
            }
            CommandTerminal::Reload => {
                let Some(context) = operation else {
                    return Err(command_registry_error(
                        "a reload caller command requires a root operation context",
                    ));
                };
                if !context.is_completion_owner() {
                    return Err(command_registry_error(
                        "a reload caller command requires a root operation context",
                    ));
                }
                if context.source() != caller.source() {
                    return Err(command_registry_error(
                        "a reload operation context must match the caller source",
                    ));
                }
                Some(context)
            }
        };
        let command_name = prepared.invocation.command_name.as_str();
        let confirmation = handler.confirmation(&prepared.invocation);
        if confirmation == CommandConfirmation::Preview {
            caller.discard_confirmation();
        }
        let mut confirmation_owner =
            caller.bind_confirmation_owner(command_name, confirmation);
        let result = handler
            .execute(scope, caller, operation, ctx, &prepared.invocation)
            .await;
        if let Ok(result) = &result {
            if confirmation == CommandConfirmation::Preview && !result.output.is_error {
                confirmation_owner.keep_preview();
            }
        }
        result
}
}

fn is_command_name(name: &str) -> bool {
    name.strip_prefix('/')
        .is_some_and(|suffix| {
            !suffix.is_empty()
                && suffix
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        })
}

struct HelpCommand {
    spec: CommandSpec,
    registry: Weak<RegistryInner>,
}

#[async_trait::async_trait]
impl SharedCommand for HelpCommand {
    fn kind(&self, _invocation: &CommandInvocation) -> CommandKind {
        CommandKind::Query
    }
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _operation: Option<OperationContext>,
        _ctx: &CommandContext,
        _invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        let registry = self
            .registry
            .upgrade()
            .ok_or_else(|| command_registry_error("command registry is no longer available"))?;
        let specs = registry.specs();
        let content = help_syntax(&specs).text;
        Ok(CommandOutput {
            content,
            is_error: false,
            extra: Map::new(),
            presentation: None,
        })
    }
}

pub(super) fn command_registry_error(message: impl Into<String>) -> CoreError {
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub directory: Option<std::path::PathBuf>,
    #[serde(default)]
    pub focused: bool,
    #[serde(default)]
    pub busy: bool,
}

/// Returns a terminal-safe abbreviated session identifier for display only.
pub fn short_session_id(id: &SessionId) -> String {
    let display = safe_display_text(&id.0);
    middle_ellipsize(display.as_ref(), 16)
}
/// Returns a terminal-safe completion label for a session identifier and optional title.
pub fn completion_id_label(id: &str, title: Option<&str>) -> String {
    let display = safe_display_text(id);
    let mut label = middle_ellipsize(display.as_ref(), 16);
    if let Some(title) = title.filter(|title| !title.trim().is_empty()) {
        label.push_str(" (");
        label.push_str(safe_display_text(title).as_ref());
        label.push(')');
    }
    label
}

/// Returns a terminal-safe display label for a session directory.
pub fn session_directory_label(directory: Option<&std::path::Path>) -> String {
    let Some(directory) = directory else {
        return "unknown".to_string();
    };
    let path = directory.to_string_lossy();
    let display = safe_display_text(path.as_ref());
    middle_ellipsize(display.as_ref(), 48)
}

fn safe_display_text(value: &str) -> Cow<'_, str> {
    let Some((first_control, _)) = value
        .char_indices()
        .find(|(_, character)| character.is_control())
    else {
        return Cow::Borrowed(value);
    };
    let mut display = String::with_capacity(value.len());
    display.push_str(&value[..first_control]);
    for character in value[first_control..].chars() {
        if character.is_control() {
            display.extend(character.escape_default());
        } else {
            display.push(character);
        }
    }
    Cow::Owned(display)
}

fn middle_ellipsize(value: &str, max_chars: usize) -> String {
    let char_count = value.chars().count();
    if char_count <= max_chars {
        return value.to_string();
    }
    let head_count = max_chars / 2;
    let tail_count = max_chars - head_count;
    let head_end = value
        .char_indices()
        .nth(head_count)
        .map_or(value.len(), |(index, _)| index);
    let tail_start = value
        .char_indices()
        .rev()
        .nth(tail_count - 1)
        .map_or(value.len(), |(index, _)| index);
    let mut display = String::with_capacity(
        head_end + '…'.len_utf8() + value.len() - tail_start,
    );
    display.push_str(&value[..head_end]);
    display.push('…');
    display.push_str(&value[tail_start..]);
    display
}

/// One logical value supplied for argument completion.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandCandidateValue {
    /// Logical decoded value; completion encodes it for the active lexical context.
    pub value: String,
    pub label: String,
    #[serde(default)]
    pub description: String,
}

/// Lexical quote style of the active command token at the completion cursor.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandLexQuote {
    None,
    Single,
    Double,
}

/// Tolerant lexical view of the command completion slot at a cursor position.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandCompletionSlot {
    pub command_name: String,
    pub completed: Vec<String>,
    pub active_prefix: String,
    pub active_quote: CommandLexQuote,
}
/// A display-safe logical candidate with optional intermediate completion stops.
///
/// Boundaries are UTF-8 byte offsets after caller-defined separators. A final boundary at
/// `value.len()` denotes a navigation-only stop, never a complete candidate.
/// Spec: PROTO-API-08
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentBoundary {
    pub end: usize,
    pub description: &'static str,
}

/// A display-safe logical candidate with optional intermediate completion stops.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentedCandidate {
    pub value: String,
    pub boundaries: Vec<SegmentBoundary>,
    /// Display-only metadata for this safe candidate.
    pub label: String,
    pub description: String,
}

/// One descriptor-selected segmented completion source.
///
/// `list_separator` applies only to the matching grammar slot and preserves the other list items.
/// Spec: PROTO-API-08
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentedSource<'a> {
    pub key: &'a str,
    pub candidates: &'a [SegmentedCandidate],
    pub list_separator: Option<char>,
}

/// Static syntax shape for one verified key's raw remainder completion.
///
/// Protocol does not depend on configuration types; callers project their own safe
/// syntax declarations into this generic form. Never serialized.
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawSyntax {
    Bool,
    String,
    ConstrainedString(&'static str),
    DynamicString {
        rule: &'static str,
        values: Vec<CommandCandidateValue>,
    },
    Enum(&'static [&'static str]),
    BoolArray,
    StringArray,
    EnumArray(&'static [&'static str]),
    Integer(RawIntegerSyntax),
    Float(RawFloatSyntax),
    Array(RawArraySyntax),
    Map(RawMapSyntax),
    Object(RawObjectSyntax),
    OneOf(RawOneOfSyntax),
}

/// Static numeric constraints. Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawIntegerSyntax {
    pub min: Option<i64>,
    pub max: Option<i64>,
    pub rule: Option<&'static str>,
}

/// Static decimal constraints. Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawFloatSyntax {
    pub min: Option<&'static str>,
    pub max: Option<&'static str>,
    pub finite: bool,
    pub rule: Option<&'static str>,
}

/// Recursive array syntax. Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawArraySyntax {
    pub items: Box<RawSyntax>,
    pub min_items: Option<usize>,
    pub max_items: Option<usize>,
    pub unique: bool,
    pub rule: Option<&'static str>,
}

/// Public object field syntax. Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawObjectFieldSyntax {
    pub name: &'static str,
    pub required: bool,
    pub syntax: RawSyntax,
}

/// Unknown object field policy. Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawUnknownFields {
    Reject,
    Ignore,
    OwnerSpecific(&'static str),
}

/// Recursive object syntax. Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawObjectSyntax {
    pub fields: Vec<RawObjectFieldSyntax>,
    pub unknown_fields: RawUnknownFields,
    pub rule: Option<&'static str>,
}

/// Static map key constraints. Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawMapKeySyntax {
    pub non_empty: bool,
    pub rule: Option<&'static str>,
}

/// Owner opt-in for released configured map keys. Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RawMapKeyCompletion {
    None,
    ConfiguredIds,
}

/// Recursive map syntax. Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawMapSyntax {
    pub key: RawMapKeySyntax,
    pub value: Box<RawSyntax>,
    pub key_completion: RawMapKeyCompletion,
    pub rule: Option<&'static str>,
}

/// Ordered syntax alternatives. Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawOneOfSyntax {
    pub alternatives: Vec<RawSyntax>,
    pub rule: Option<&'static str>,
}

/// Decoded cursor-local command input. Spec: PROTO-API-08
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CommandInputContext {
    pub preceding: Vec<String>,
    pub active: Option<String>,
    pub raw_root_key: Option<CommandRawRootKey>,
}

/// Selected immediate raw root key slot. Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandRawRootKey {
    pub source_key: String,
    pub key_argument: String,
    pub key_value: String,
}

/// One decoded preceding-argument key and its static raw syntax.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawSyntaxEntry {
    pub key: String,
    pub syntax: RawSyntax,
    pub configured_keys: Vec<String>,
}

/// Caller-scoped static raw-syntax sources keyed by the declared preceding argument value.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandRawSyntaxSource {
    pub key: &'static str,
    pub entries: Vec<RawSyntaxEntry>,
}

/// Descriptor-scoped safe completion values supplied by a caller-bound command.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandInputSource {
    pub key: &'static str,
    pub candidates: Vec<SegmentedCandidate>,
    pub list_separator: Option<char>,
}

#[derive(Clone, Default)]
pub struct CommandInputs {
    commands: Vec<CommandInputEntry>,
    scope: Option<Scope>,
}

#[derive(Clone)]
struct CommandInputEntry {
    command: RegisteredCommand,
    context: Option<CommandInputContext>,
    history_sources: Vec<CommandInputSource>,
    sources: Vec<CommandInputSource>,
    raw_syntax_sources: Vec<CommandRawSyntaxSource>,
}

impl CommandInputs {
    /// Refreshes the selected command's synchronous sources for the current cursor.
    pub fn for_completion(&self, input: &str, cursor: usize) -> Self {
        let Some(scope) = &self.scope else {
            return self.clone();
        };
        let cursor = completion::clamp_cursor(input, cursor);
        let prefix = &input[..cursor];
        let Some(entry) = self.entry_for_input(prefix) else {
            return Self::default();
        };
        let context = input_context(input, cursor, entry.command.spec());
        let mut entry = entry.clone();
        if entry.context.as_ref() != Some(&context) {
            match &entry.command {
                RegisteredCommand::Caller(handler) => {
                    entry.sources = handler.checkpoint_sources_for_input(scope, &context);
                    entry.raw_syntax_sources = handler.checkpoint_raw_syntax_sources_for_input(scope, &context);
                }
                RegisteredCommand::Shared(handler) => {
                    entry.sources = handler.completion_sources(scope);
                }
            }
            entry.context = Some(context);
        }
        Self { commands: vec![entry], scope: Some(scope.clone()) }
    }

    /// Iterates all acquired sources. For completion, prefer `completion_sources` so keys stay
    /// scoped to the command selected by the input.
    pub fn sources(&self) -> impl Iterator<Item = &CommandInputSource> {
        self.commands
            .iter()
            .flat_map(|command| command.sources.iter())
    }

    fn entry_for_input(&self, input: &str) -> Option<&CommandInputEntry> {
        let classification = parser::classify_command_name_word(input)?;
        if classification.ambiguous {
            return None;
        }
        self.commands.iter().find(|entry| {
            command_matches_classification(
                &classification.decoded_name,
                classification.ambiguous,
                entry.command.spec(),
            )
        })
    }

    fn sources_for_input<'a>(
        &'a self,
        input: &str,
    ) -> impl Iterator<Item = &'a CommandInputSource> + 'a {
        self.entry_for_input(input)
            .map(|entry| entry.sources.as_slice())
            .unwrap_or(&[])
            .iter()
    }

    /// Projects only the selected command's sources into the shared pure completion API.
    pub fn completion_sources(&self, input: &str) -> Vec<SegmentedSource<'_>> {
        self.sources_for_input(input)
            .map(|source| SegmentedSource {
                key: source.key,
                candidates: &source.candidates,
                list_separator: source.list_separator,
            })
            .collect()
    }

    /// Projects only the selected command's static raw-syntax sources.
    pub fn raw_syntax_sources<'a>(
        &'a self,
        input: &str,
    ) -> impl Iterator<Item = &'a CommandRawSyntaxSource> + 'a {
        self.entry_for_input(input)
            .map(|entry| entry.raw_syntax_sources.as_slice())
            .unwrap_or(&[])
            .iter()
    }

    /// Applies caller-specific history refinement without allowing eligibility to be widened.
    pub fn history(&self, input: &str, eligibility: CommandHistory) -> CommandHistory {
        let Some(classification) = parser::classify_command_name_word(input) else {
            return eligibility;
        };
        self.commands
            .iter()
            .filter(|entry| {
                command_matches_classification(
                    &classification.decoded_name,
                    classification.ambiguous,
                    entry.command.spec(),
                )
            })
            .fold(eligibility, |history, entry| {
                let spec = entry.command.spec();
                let policy = command_input_policy(input, std::slice::from_ref(spec)).history;
                let available = restrictive_history(eligibility, policy);
                let refined = match &entry.command {
                    RegisteredCommand::Caller(handler) => handler.refine_history(input, &entry.history_sources, available),
                    RegisteredCommand::Shared(_) => available,
                };
                restrictive_history(history, restrictive_history(available, refined))
            })
    }
}

fn input_context(input: &str, cursor: usize, spec: &CommandSpec) -> CommandInputContext {
    let cursor = completion::clamp_cursor(input, cursor);
    let prefix = &input[..cursor];
    let mut active = None;
    if let Some(start) = lexer::raw_initial_slash_start(prefix) {
        if let Ok(Some(command)) = lexer::next_word(prefix, start, lexer::WordMode::Tolerant) {
            let mut from = command.span.end;
            while let Ok(Some(word)) = lexer::next_word(prefix, from, lexer::WordMode::Tolerant) {
                from = word.span.end;
                if word.span.end == cursor || word.ambiguity_start.is_some() {
                    active = Some(word.decoded.into_owned());
                    break;
                }
            }
        }
    }
    CommandInputContext {
        preceding: completion::preceding_words(input, cursor),
        active,
        raw_root_key: completion::raw_root_key(input, cursor, spec),
    }
}

fn restrictive_history(left: CommandHistory, right: CommandHistory) -> CommandHistory {
    match (left, right) {
        (CommandHistory::None, _) | (_, CommandHistory::None) => CommandHistory::None,
        (CommandHistory::Process, _) | (_, CommandHistory::Process) => CommandHistory::Process,
        _ => CommandHistory::Persistent,
    }
}

fn command_matches_classification(name: &str, ambiguous: bool, spec: &CommandSpec) -> bool {
    if ambiguous {
        spec.name.starts_with(name) || spec.aliases.iter().any(|alias| alias.starts_with(name))
    } else {
        spec.name == name || spec.aliases.iter().any(|alias| alias == name)
    }
}

/// Invocation-specific classification for caller-bound preview confirmations.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CommandConfirmation {
    #[default]
    None,
    Preview,
    Confirm,
}

/// Precomputed safe completion values projected from one model catalog snapshot.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ModelCatalogCompletionCandidates {
    pub providers: Vec<CommandCandidateValue>,
    pub specs: Vec<SegmentedCandidate>,
    pub specs_csv: Vec<SegmentedCandidate>,
}

static BUILT_IN_THINKING_LEVELS: [ThinkingLevel; 7] = [
    ThinkingLevel::None,
    ThinkingLevel::Minimal,
    ThinkingLevel::Low,
    ThinkingLevel::Medium,
    ThinkingLevel::High,
    ThinkingLevel::Xhigh,
    ThinkingLevel::Max,
];


/// Projects safe model-catalog fields into the shared completion sources.
///
/// Providers without catalog rows receive only an intermediate `provider/` suggestion; model
/// requests remain unrestricted and may still use manually entered model identifiers.
/// Spec: PROTO-API-08
pub fn model_catalog_completion_candidates(
    snapshot: &ModelCatalogSnapshot,
) -> ModelCatalogCompletionCandidates {
    let mut candidates = ModelCatalogCompletionCandidates::default();
    for provider in &snapshot.providers {
        let provider_label = safe_display_text(&provider.provider_id);
        candidates.providers.push(CommandCandidateValue {
            value: provider.provider_id.clone(),
            label: format!("{} ({})", provider_label, provider.state_name()),
            description: format!(
                "{} model(s); catalog {}",
                provider.models.len(),
                provider.state_name()
            ),
        });

        if provider.models.is_empty() {
            let value = format!("{}/", provider.provider_id);
            candidates.specs.push(SegmentedCandidate {
                boundaries: vec![SegmentBoundary {
                    end: value.len(),
                    description: "No known models; model names may be entered manually.",
                }],
                label: format!("{}/", provider_label),
                description: format!(
                    "No known models in the {} catalog; model names may be entered manually.",
                    provider.state_name()
                ),
                value,
            });
            continue;
        }

        for model in &provider.models {
            let display_name = safe_display_text(
                model.display_name.as_deref().unwrap_or(model.id.as_str()),
            );
            let provider_id = safe_display_text(&provider.provider_id);
            let model_id = safe_display_text(&model.id);
            let usable_levels = model
                .thinking_levels
                .as_deref()
                .filter(|levels| !levels.is_empty());
            let mut levels = vec![("default", false), ("auto", false)];
            if let Some(advertised) = usable_levels {
                for level in advertised {
                    let level = level.as_str();
                    if !levels.iter().any(|(candidate, _)| *candidate == level) {
                        levels.push((level, false));
                    }
                }
            } else {
                levels.extend(
                    BUILT_IN_THINKING_LEVELS
                        .iter()
                        .map(|level| (level.as_str(), true)),
                );
            }

            for (level, support_unknown) in levels {
                let level_label = safe_display_text(level);
                let value = format!("{}/{}:{}", provider.provider_id, model.id, level);
                let provider_boundary = provider.provider_id.len() + 1;
                let level_boundary = provider_boundary + model.id.len() + 1;
                let description = if support_unknown {
                    format!(
                        "{}/{} · thinking level: {} (support unknown)",
                        provider_id, model_id, level_label
                    )
                } else {
                    format!(
                        "{}/{} · thinking level: {}",
                        provider_id, model_id, level_label
                    )
                };
                candidates.specs.push(SegmentedCandidate {
                    value,
                    boundaries: vec![
                        SegmentBoundary {
                            end: provider_boundary,
                            description: "Choose a model",
                        },
                        SegmentBoundary {
                            end: level_boundary,
                            description: "Choose a thinking level",
                        },
                    ],
                    label: format!("{} ({})", display_name, level_label),
                    description,
                });
            }
        }
    }
    candidates.specs_csv = candidates.specs.clone();
    candidates
}

/// Appends display-safe `@<preset>` candidates into both `specs` and `specs_csv`.
///
/// Spec: PROTO-API-08, CMD-API-01
pub fn append_model_preset_candidates(
    catalog: &mut ModelCatalogCompletionCandidates,
    presets: &[(String, String)],
) {
    for (name, summary) in presets {
        if name.trim().is_empty() || name.chars().any(char::is_control) {
            continue;
        }
        let value = format!("@{name}");
        if catalog.specs.iter().any(|existing| existing.value == value) {
            continue;
        }
        let label = format!("@{}", safe_display_text(name));
        let description = if summary.trim().is_empty() {
            "Configured model preset".to_string()
        } else {
            format!("Model preset: {}", safe_display_text(summary))
        };
        let candidate = SegmentedCandidate {
            value,
            boundaries: Vec::new(),
            label,
            description,
        };
        catalog.specs.push(candidate.clone());
        catalog.specs_csv.push(candidate);
    }
}



/// Explicit data available to the pure command completion engine.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandCompletionContext {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sessions: Vec<CompletionSession>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub contextual_candidates: BTreeMap<String, Vec<CommandCandidateValue>>,
}

/// One safe lexical insertion offered during completion.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionCandidate {
    /// Full lexical insertion for the returned replacement range, not an unescaped value.
    pub insert_text: String,
    pub label: String,
    pub description: String,
    pub trailing_space: bool,
    /// Optional relative UTF-8 byte offset into `insert_text` for placing the cursor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor_offset: Option<usize>,
}

/// Completion candidates, contextual hint, and the byte range to replace in the input.
///
/// Spec: PROTO-API-08
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionResult {
    pub candidates: Vec<CompletionCandidate>,
    pub hint: String,
    /// UTF-8 byte offsets, start-inclusive and end-exclusive, into the input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replace_range: Option<(usize, usize)>,
}
