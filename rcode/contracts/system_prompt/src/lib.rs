//! Pure system-prompt registry, provider, placement, budgeting, and hook contract.
//!
//! This crate owns only pure types, deterministic ordering/budgeting, and validation helpers.
//! Runtime acceptance, prompt assembly, and hook dispatch belong to the consuming runtime.
//!
//! Spec: SPM-API-01..04, SPM-INV-01..06

use rcode_core::{ConfigSnapshot, CoreError, CoreResult, Scope};
use rcode_protocol::{
    AgentContextState, AgentId, ModelSpec, SessionId, SessionMeta, TurnId, TurnState,
    WorkspacePolicy,
};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, PoisonError, RwLock};

const MAX_IDENTIFIER_BYTES: usize = 64;
const BUILT_IN_KINDS: [&str; 5] = [
    "generic_rules",
    "project_rules",
    "role",
    "skill_usage",
    "context",
];

/// Section taxonomy with stable priority ordering and canonical string names (`SPM-API-01`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PromptSectionKind {
    GenericRules,
    ProjectRules,
    Role,
    SkillUsage,
    Context,
    Custom(String),
}

impl PromptSectionKind {
    /// Priority used as the primary ordering key within a placement tier (`SPM-API-01`).
    pub fn priority(&self) -> u8 {
        match self {
            Self::GenericRules => 10,
            Self::ProjectRules => 20,
            Self::Role => 30,
            Self::SkillUsage => 40,
            Self::Context => 50,
            Self::Custom(_) => 60,
        }
    }

    /// Canonical name used by configuration and wire projections (`SPM-API-01`).
    pub fn as_str(&self) -> &str {
        match self {
            Self::GenericRules => "generic_rules",
            Self::ProjectRules => "project_rules",
            Self::Role => "role",
            Self::SkillUsage => "skill_usage",
            Self::Context => "context",
            Self::Custom(name) => name.as_str(),
        }
    }
}

/// Prompt-cache-safe placement tier (`SPM-API-01`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PromptPlacement {
    StaticPrefix,
    TurnVolatile,
}

impl PromptPlacement {
    /// Tier ordering key (`SPM-API-01`).
    pub fn priority(&self) -> u8 {
        match self {
            Self::StaticPrefix => 0,
            Self::TurnVolatile => 1,
        }
    }

    /// Canonical tier name (`SPM-API-01`).
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::StaticPrefix => "static_prefix",
            Self::TurnVolatile => "turn_volatile",
        }
    }
}

/// One validated prompt section contributed by a provider, config, or hook (`SPM-API-01`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromptSection {
    pub id: String,
    pub kind: PromptSectionKind,
    pub order: i32,
    pub placement: PromptPlacement,
    pub content: String,
    pub source: String,
}

/// Independent per-tier character caps for composed prompt sections (`SPM-API-01`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PromptBudget {
    pub max_static_chars: Option<usize>,
    pub max_volatile_chars: Option<usize>,
}

/// Closed, value-free reason a section was omitted (`SPM-API-01`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PromptOmissionReason {
    BudgetExceeded,
}

/// Value-free audit record for one section omitted during composition (`SPM-API-01`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromptOmission {
    pub id: String,
    pub kind: PromptSectionKind,
    pub placement: PromptPlacement,
    pub char_len: usize,
    pub reason: PromptOmissionReason,
}

/// Deterministic output of [`SystemPromptRegistry::compose`] (`SPM-API-01`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComposedPrompt {
    pub static_prefix: Option<String>,
    pub volatile_tail: Vec<PromptSection>,
    pub omissions: Vec<PromptOmission>,
}

/// Borrowed read-only invocation snapshot passed to [`SystemPromptProvider::render`] (`SPM-API-01`).
pub struct PromptContext<'a> {
    pub scope: &'a Scope,
    pub session_id: Option<&'a SessionId>,
    pub session_meta: Option<&'a SessionMeta>,
    pub agent: Option<&'a AgentContextState>,
    pub turn: Option<&'a TurnState>,
    pub primary_model: Option<&'a ModelSpec>,
    pub active_model: Option<&'a ModelSpec>,
    pub workspace_policy: Option<&'a WorkspacePolicy>,
    pub pinned_config: &'a ConfigSnapshot,
    pub iteration: u32,
}

fn is_valid_identifier_start(byte: u8) -> bool {
    byte.is_ascii_lowercase() || byte.is_ascii_digit()
}

fn is_valid_identifier_rest(byte: u8) -> bool {
    byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
}

fn is_valid_custom_kind_rest(byte: u8) -> bool {
    byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-')
}

fn is_built_in_kind_name(name: &str) -> bool {
    BUILT_IN_KINDS.contains(&name)
}

/// Validates a section/provider identifier (`SPM-API-01`).
///
/// Accepts only ASCII `[a-z0-9][a-z0-9._-]*` of length `1..=64` bytes.
pub fn validate_identifier(id: &str) -> CoreResult<()> {
    let bytes = id.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_IDENTIFIER_BYTES {
        return Err(CoreError::Config(
            "prompt identifier must be 1..=64 bytes".to_string(),
        ));
    }
    if !is_valid_identifier_start(bytes[0]) || !bytes[1..].iter().all(|&b| is_valid_identifier_rest(b))
    {
        return Err(CoreError::Config(
            "prompt identifier must match [a-z0-9][a-z0-9._-]*".to_string(),
        ));
    }
    Ok(())
}

/// Validates a custom section-kind name (`SPM-API-01`).
///
/// Accepts only ASCII `[a-z0-9][a-z0-9_-]*` of length `1..=64` bytes that does not collide with a
/// built-in [`PromptSectionKind`] name.
pub fn validate_custom_kind(name: &str) -> CoreResult<()> {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_IDENTIFIER_BYTES {
        return Err(CoreError::Config(
            "custom prompt kind must be 1..=64 bytes".to_string(),
        ));
    }
    if !is_valid_identifier_start(bytes[0]) || !bytes[1..].iter().all(|&b| is_valid_custom_kind_rest(b))
    {
        return Err(CoreError::Config(
            "custom prompt kind must match [a-z0-9][a-z0-9_-]*".to_string(),
        ));
    }
    if is_built_in_kind_name(name) {
        return Err(CoreError::Config(
            "custom prompt kind must not collide with a built-in kind".to_string(),
        ));
    }
    Ok(())
}

/// Validates one prompt section against the `SPM-API-01` field rules.
fn validate_section(section: &PromptSection) -> CoreResult<()> {
    validate_identifier(&section.id)?;
    validate_identifier(&section.source)?;
    if let PromptSectionKind::Custom(name) = &section.kind {
        validate_custom_kind(name)?;
    }
    if section.content.trim().is_empty() {
        return Err(CoreError::Config(
            "prompt section content must not be blank".to_string(),
        ));
    }
    Ok(())
}

/// Validates a set of sections fail-closed and rejects duplicate `id`s (`SPM-API-01`).
fn validate_sections(sections: &[PromptSection]) -> CoreResult<()> {
    let mut ids = BTreeSet::new();
    for section in sections {
        validate_section(section)?;
        if !ids.insert(section.id.as_str()) {
            return Err(CoreError::Config(
                "duplicate prompt section id".to_string(),
            ));
        }
    }
    Ok(())
}

/// Joins `StaticPrefix` sections in supplied slice order with `"\n\n"` (`SPM-API-01`).
pub fn render_static_prefix(sections: &[PromptSection]) -> Option<String> {
    let mut rendered: Option<String> = None;
    for section in sections
        .iter()
        .filter(|section| section.placement == PromptPlacement::StaticPrefix)
    {
        match &mut rendered {
            Some(output) => {
                output.push_str("\n\n");
                output.push_str(&section.content);
            }
            None => rendered = Some(section.content.clone()),
        }
    }
    rendered
}

fn section_order(left: &PromptSection, right: &PromptSection) -> Ordering {
    left.kind
        .priority()
        .cmp(&right.kind.priority())
        .then_with(|| left.order.cmp(&right.order))
        .then_with(|| left.id.as_bytes().cmp(right.id.as_bytes()))
}

fn rendered_tier_len(sections: &[PromptSection]) -> usize {
    let mut total = 0usize;
    for (index, section) in sections.iter().enumerate() {
        if index > 0 {
            total = total.saturating_add(2);
        }
        total = total.saturating_add(section.content.chars().count());
    }
    total
}

fn apply_budget(
    mut sections: Vec<PromptSection>,
    max_chars: Option<usize>,
    omissions: &mut Vec<PromptOmission>,
) -> Vec<PromptSection> {
    let Some(max_chars) = max_chars else {
        return sections;
    };
    let mut rendered_len = rendered_tier_len(&sections);
    while rendered_len > max_chars {
        let Some(removed) = sections.pop() else {
            break;
        };
        let removed_len = removed.content.chars().count();
        omissions.push(PromptOmission {
            id: removed.id,
            kind: removed.kind,
            placement: removed.placement,
            char_len: removed_len,
            reason: PromptOmissionReason::BudgetExceeded,
        });
        if sections.is_empty() {
            rendered_len = 0;
        } else {
            rendered_len = rendered_len.saturating_sub(removed_len.saturating_add(2));
        }
    }
    sections
}

/// Synchronous, zero-I/O provider of one prompt section (`SPM-API-02`, `SPM-INV-03`).
pub trait SystemPromptProvider: Send + Sync + 'static {
    fn id(&self) -> &'static str;
    fn kind(&self) -> PromptSectionKind;
    fn order(&self) -> i32 {
        0
    }
    fn placement(&self) -> PromptPlacement;
    fn render(&self, ctx: &PromptContext<'_>) -> CoreResult<Option<String>>;
}

#[derive(Clone)]
struct RegisteredProvider {
    provider: Arc<dyn SystemPromptProvider>,
    kind: PromptSectionKind,
    order: i32,
    placement: PromptPlacement,
}

/// Canonical root registry of system prompt providers (`SPM-API-02`).
///
/// Locks are held only around registry snapshots and mutations; provider callbacks always run
/// after the internal snapshot has been taken and the lock released.
#[derive(Default)]
pub struct SystemPromptRegistry {
    providers: RwLock<Arc<BTreeMap<&'static str, RegisteredProvider>>>,
}

impl SystemPromptRegistry {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers one provider, rejecting invalid IDs/kinds and duplicate IDs (`SPM-API-02`).
    pub fn register(&self, provider: Arc<dyn SystemPromptProvider>) -> CoreResult<()> {
        let id = provider.id();
        validate_identifier(id)?;
        let kind = provider.kind();
        if let PromptSectionKind::Custom(name) = &kind {
            validate_custom_kind(name)?;
        }
        let order = provider.order();
        let placement = provider.placement();

        let mut providers = self
            .providers
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if providers.contains_key(id) {
            return Err(CoreError::Config(
                "duplicate system prompt provider id".to_string(),
            ));
        }
        Arc::make_mut(&mut providers).insert(
            id,
            RegisteredProvider {
                provider,
                kind,
                order,
                placement,
            },
        );
        Ok(())
    }

    /// Returns registered provider IDs in ascending ASCII byte order (`SPM-API-02`).
    pub fn provider_ids(&self) -> Vec<&'static str> {
        let providers = self
            .providers
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        providers.keys().copied().collect()
    }

    /// Collects rendered sections for one placement tier in deterministic order (`SPM-API-02`).
    pub fn collect(
        &self,
        ctx: &PromptContext<'_>,
        placement: PromptPlacement,
    ) -> CoreResult<Vec<PromptSection>> {
        let snapshot = {
            let providers = self
                .providers
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            Arc::clone(&providers)
        };
        let mut selected: Vec<(&'static str, &RegisteredProvider)> = snapshot
            .iter()
            .filter(|(_, registered)| registered.placement == placement)
            .map(|(id, registered)| (*id, registered))
            .collect();
        selected.sort_by(|(left_id, left), (right_id, right)| {
            left.kind
                .priority()
                .cmp(&right.kind.priority())
                .then_with(|| left.order.cmp(&right.order))
                .then_with(|| (*left_id).as_bytes().cmp((*right_id).as_bytes()))
        });

        let mut sections = Vec::with_capacity(selected.len());
        for (id, registered) in selected {
            let Some(content) = registered.provider.render(ctx)? else {
                continue;
            };
            if content.trim().is_empty() {
                continue;
            }
            sections.push(PromptSection {
                id: id.to_string(),
                kind: registered.kind.clone(),
                order: registered.order,
                placement: registered.placement,
                content,
                source: id.to_string(),
            });
        }
        validate_sections(&sections)?;
        sections.sort_by(section_order);
        Ok(sections)
    }

    /// Sorts and budgets validated sections per placement tier (`SPM-API-02`, `SPM-INV-01`).
    ///
    /// Callers must validate inputs (and unique section IDs) fail-closed before composition;
    /// invalid sections are never silently dropped here.
    pub fn compose(sections: Vec<PromptSection>, budget: &PromptBudget) -> ComposedPrompt {
        let mut static_sections = Vec::new();
        let mut volatile_sections = Vec::new();
        for section in sections {
            match section.placement {
                PromptPlacement::StaticPrefix => static_sections.push(section),
                PromptPlacement::TurnVolatile => volatile_sections.push(section),
            }
        }
        static_sections.sort_by(section_order);
        volatile_sections.sort_by(section_order);

        let mut omissions = Vec::new();
        let static_survivors = apply_budget(
            static_sections,
            budget.max_static_chars,
            &mut omissions,
        );
        let volatile_survivors = apply_budget(
            volatile_sections,
            budget.max_volatile_chars,
            &mut omissions,
        );
        let static_prefix = render_static_prefix(&static_survivors);
        ComposedPrompt {
            static_prefix,
            volatile_tail: volatile_survivors,
            omissions,
        }
    }
}

/// `system_prompt.*` hook constants (`SPM-API-03`).
pub mod hooks {
    use crate::BeforeIterationPromptPayload;
    use rcode_core::{HookErrorPolicy, HookKey};

    /// `system_prompt.before_iteration`: safe mid-turn volatile prompt notice hook.
    pub const BEFORE_ITERATION: HookKey<BeforeIterationPromptPayload> = HookKey::new(
        "system_prompt.before_iteration",
        HookErrorPolicy::FailFast,
    );
}

/// Payload for `hooks::BEFORE_ITERATION` (`SPM-API-03`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BeforeIterationPromptPayload {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub iteration: u32,
    pub primary_model: ModelSpec,
    pub volatile_sections: Vec<PromptSection>,
}

#[cfg(test)]
mod tests;
