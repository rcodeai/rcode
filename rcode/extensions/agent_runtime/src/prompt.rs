//! Dynamic system prompt providers, composition, and mid-turn volatile prompt hooks.
//!
//! Spec: AGT-API-11, SPM-API-01..04, SPM-INV-01..06

use crate::config::{
    parse_prompt_kind, parse_prompt_placement, rule_is_active, AgentKind, AgentRuntimeConfig,
    PromptFacts, TimeContextMode,
};
use crate::config_bindings::AgentRuntimeBindings;
use rcode_core::{ConfigSnapshot, CoreError, CoreResult, Scope};
use rcode_protocol::{
    AgentContextState, ModelSpec, ProviderRegistry, SessionId, SessionMeta, ToolDefinition,
    TurnState, WorkspacePolicy,
};
use rcode_system_prompt_contract::{
    validate_custom_kind, validate_identifier, PromptBudget, PromptContext, PromptPlacement,
    PromptSection, PromptSectionKind, SystemPromptProvider, SystemPromptRegistry,
};
use std::collections::HashSet;
use std::sync::Arc;

const LEGACY_PROMPT_ID: &str = "agent_runtime.legacy_prompt";

/// Borrowed per-invocation inputs for one prompt composition.
pub(crate) struct PromptInputs<'a> {
    pub(crate) scope: &'a Scope,
    pub(crate) session_id: &'a SessionId,
    pub(crate) session_meta: Option<&'a SessionMeta>,
    pub(crate) agent: &'a AgentContextState,
    pub(crate) turn: &'a TurnState,
    pub(crate) primary_model: &'a ModelSpec,
    pub(crate) active_model: Option<&'a ModelSpec>,
    pub(crate) workspace_policy: Option<&'a WorkspacePolicy>,
    pub(crate) pinned_config: &'a ConfigSnapshot,
    pub(crate) iteration: u32,
}

impl<'a> PromptInputs<'a> {
    fn context(&self) -> PromptContext<'a> {
        PromptContext {
            scope: self.scope,
            session_id: Some(self.session_id),
            session_meta: self.session_meta,
            agent: Some(self.agent),
            turn: Some(self.turn),
            primary_model: Some(self.primary_model),
            active_model: self.active_model,
            workspace_policy: self.workspace_policy,
            pinned_config: self.pinned_config,
            iteration: self.iteration,
        }
    }

    fn facts<'b>(&'b self, tools: &'b [ToolDefinition]) -> PromptFacts<'b> {
        PromptFacts {
            role: self.agent.role.as_deref(),
            agent_kind: agent_kind(self.agent),
            target: self.active_model.or(Some(self.primary_model)),
            tools,
            has_directory: self
                .session_meta
                .and_then(|meta| meta.directory.as_ref())
                .is_some(),
        }
    }
}

fn agent_kind(agent: &AgentContextState) -> AgentKind {
    if agent.depth == 0 {
        AgentKind::Main
    } else {
        AgentKind::Subagent
    }
}

/// Startup-captured fixed offset from UTC in minutes (`AGT-API-11`).
///
/// Rendering never performs ambient clock or timezone lookups; only this startup capture reads
/// the process environment. A missing or non-fixed timezone deterministically captures UTC.
pub(crate) fn startup_time_offset_minutes() -> i32 {
    std::env::var("TZ")
        .ok()
        .and_then(|value| parse_fixed_timezone(&value))
        .unwrap_or(0)
}

fn parse_fixed_timezone(raw: &str) -> Option<i32> {
    let mut value = raw.trim();
    if value.is_empty() {
        return None;
    }
    if let Some(rest) = value.strip_prefix("UTC").or_else(|| value.strip_prefix("GMT")) {
        value = rest;
    }
    if value.is_empty() {
        return Some(0);
    }
    let bytes = value.as_bytes();
    let (sign, rest) = match bytes.first()? {
        b'+' => (1, &value[1..]),
        b'-' => (-1, &value[1..]),
        _ => return None,
    };
    let (hours, minutes) = if rest.len() == 5 && rest.as_bytes()[2] == b':' {
        (&rest[..2], &rest[3..])
    } else if rest.len() == 4 {
        (&rest[..2], &rest[2..])
    } else {
        return None;
    };
    if !hours.bytes().all(|byte| byte.is_ascii_digit())
        || !minutes.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    let hours: i32 = hours.parse().ok()?;
    let minutes: i32 = minutes.parse().ok()?;
    if hours > 23 || minutes > 59 {
        return None;
    }
    Some(sign * (hours * 60 + minutes))
}

fn offset_label(minutes: i32) -> String {
    if minutes == 0 {
        return "UTC".to_string();
    }
    let sign = if minutes < 0 { '-' } else { '+' };
    let total = minutes.unsigned_abs();
    format!("UTC{sign}{:02}:{:02}", total / 60, total % 60)
}

/// Converts Unix milliseconds plus a fixed offset into civil date/time fields.
fn civil_datetime(unix_ms: u64, offset_minutes: i32) -> (i64, u32, u32, u32, u32, u32) {
    let total_ms = i128::from(unix_ms) + i128::from(offset_minutes) * 60_000;
    let total_secs = total_ms.div_euclid(1_000);
    let days = total_secs.div_euclid(86_400);
    let secs_of_day = total_secs.rem_euclid(86_400);
    let hour = (secs_of_day / 3_600) as u32;
    let minute = ((secs_of_day % 3_600) / 60) as u32;
    let second = (secs_of_day % 60) as u32;

    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = (mp + if mp < 10 { 3 } else { -9 }) as u32;
    let year = year + i128::from(month <= 2);
    (year as i64, month, day, hour, minute, second)
}

fn format_date(unix_ms: u64, offset_minutes: i32) -> String {
    let (year, month, day, _, _, _) = civil_datetime(unix_ms, offset_minutes);
    format!("{year:04}-{month:02}-{day:02}")
}

fn format_turn_time(unix_ms: u64, offset_minutes: i32) -> String {
    let (year, month, day, hour, minute, second) = civil_datetime(unix_ms, offset_minutes);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}")
}

struct CurrentDateProvider {
    bindings: Arc<AgentRuntimeBindings>,
    offset_minutes: i32,
}

impl SystemPromptProvider for CurrentDateProvider {
    fn id(&self) -> &'static str {
        "agent_runtime.current_date"
    }

    fn kind(&self) -> PromptSectionKind {
        PromptSectionKind::Context
    }

    fn placement(&self) -> PromptPlacement {
        PromptPlacement::StaticPrefix
    }

    fn render(&self, ctx: &PromptContext<'_>) -> CoreResult<Option<String>> {
        let config = self.bindings.evaluate_snapshot(ctx.pinned_config)?;
        if config.time_context != TimeContextMode::Date {
            return Ok(None);
        }
        let Some(turn) = ctx.turn else {
            return Ok(None);
        };
        let date = format_date(turn.started_at_ms, self.offset_minutes);
        Ok(Some(format!(
            "Current date: {date} ({})",
            offset_label(self.offset_minutes)
        )))
    }
}

struct CurrentTurnTimeProvider {
    bindings: Arc<AgentRuntimeBindings>,
    offset_minutes: i32,
}

impl SystemPromptProvider for CurrentTurnTimeProvider {
    fn id(&self) -> &'static str {
        "agent_runtime.current_turn_time"
    }

    fn kind(&self) -> PromptSectionKind {
        PromptSectionKind::Context
    }

    fn placement(&self) -> PromptPlacement {
        PromptPlacement::TurnVolatile
    }

    fn render(&self, ctx: &PromptContext<'_>) -> CoreResult<Option<String>> {
        let config = self.bindings.evaluate_snapshot(ctx.pinned_config)?;
        if config.time_context != TimeContextMode::Turn {
            return Ok(None);
        }
        let Some(turn) = ctx.turn else {
            return Ok(None);
        };
        let timestamp = format_turn_time(turn.started_at_ms, self.offset_minutes);
        Ok(Some(format!(
            "Current turn time: {timestamp} ({})",
            offset_label(self.offset_minutes)
        )))
    }
}

struct ModelInfoProvider {
    bindings: Arc<AgentRuntimeBindings>,
}

impl SystemPromptProvider for ModelInfoProvider {
    fn id(&self) -> &'static str {
        "agent_runtime.model_info"
    }

    fn kind(&self) -> PromptSectionKind {
        PromptSectionKind::Context
    }

    fn placement(&self) -> PromptPlacement {
        PromptPlacement::StaticPrefix
    }

    fn render(&self, ctx: &PromptContext<'_>) -> CoreResult<Option<String>> {
        let config = self.bindings.evaluate_snapshot(ctx.pinned_config)?;
        if !config.enable_model_info {
            return Ok(None);
        }
        let Some(model) = ctx.active_model.or(ctx.primary_model) else {
            return Ok(None);
        };
        let mut rendered = format!("Active model: {model}");
        if let Some(registry) = ctx.scope.service::<ProviderRegistry>() {
            let snapshot = registry.model_catalog_snapshot();
            if let Some(info) = snapshot
                .providers
                .iter()
                .find(|provider| provider.provider_id == model.provider)
                .and_then(|provider| {
                    provider
                        .models
                        .iter()
                        .find(|entry| entry.id == model.model)
                })
            {
                if let Some(window) = info.context_window {
                    rendered.push_str(&format!("; context window: {window} tokens"));
                }
                if let Some(vision) = info.vision {
                    rendered.push_str(&format!(
                        "; vision: {}",
                        if vision { "supported" } else { "unsupported" }
                    ));
                }
            }
        }
        Ok(Some(rendered))
    }
}

struct SessionContextProvider {
    bindings: Arc<AgentRuntimeBindings>,
}

impl SystemPromptProvider for SessionContextProvider {
    fn id(&self) -> &'static str {
        "agent_runtime.session_context"
    }

    fn kind(&self) -> PromptSectionKind {
        PromptSectionKind::Context
    }

    fn placement(&self) -> PromptPlacement {
        PromptPlacement::StaticPrefix
    }

    fn render(&self, ctx: &PromptContext<'_>) -> CoreResult<Option<String>> {
        let session_id = ctx
            .session_id
            .or_else(|| ctx.session_meta.map(|meta| &meta.session_id))
            .or_else(|| ctx.agent.map(|agent| &agent.session_id));
        let Some(session_id) = session_id else {
            return Ok(None);
        };
        let config = self.bindings.evaluate_snapshot(ctx.pinned_config)?;
        if !config.enable_session_context {
            return Ok(None);
        }
        let mut lines = vec![format!("Session: {}", session_id.0)];
        if let Some(directory) = ctx
            .session_meta
            .and_then(|meta| meta.directory.as_ref())
        {
            lines.push(format!("Directory: {}", directory.display()));
        }
        let role = ctx
            .agent
            .and_then(|agent| agent.role.as_deref())
            .unwrap_or("none");
        lines.push(format!("Role: {role}"));
        if let Some(agent) = ctx.agent {
            lines.push(format!("Agent: {}", agent.agent_id.0));
            lines.push(format!("Depth: {}", agent.depth));
            lines.push(format!("Context mode: {}", context_mode_name(agent)));
            lines.push(format!(
                "Allowed tools: {}",
                allowed_tools_summary(agent.allowed_tools.as_deref())
            ));
        }
        lines.push(format!("Max tool iterations: {}", config.max_tool_iterations));
        Ok(Some(lines.join("\n")))
    }
}

fn context_mode_name(agent: &AgentContextState) -> &'static str {
    match agent.context_mode {
        rcode_protocol::ContextMode::Isolated => "isolated",
        rcode_protocol::ContextMode::ForkedSnapshot => "forked_snapshot",
        rcode_protocol::ContextMode::SharedWorkspace => "shared_workspace",
    }
}

fn allowed_tools_summary(allowed: Option<&[String]>) -> String {
    match allowed {
        None => "all".to_string(),
        Some(names) if names.is_empty() => "none".to_string(),
        Some(names) => {
            let mut sorted = names.to_vec();
            sorted.sort();
            sorted.dedup();
            sorted.join(", ")
        }
    }
}

/// Registers the four built-in providers on the root `SystemPromptRegistry` during `init`.
pub(crate) fn register_builtins(
    registry: &SystemPromptRegistry,
    bindings: Arc<AgentRuntimeBindings>,
    offset_minutes: i32,
) -> CoreResult<()> {
    registry.register(Arc::new(CurrentDateProvider {
        bindings: Arc::clone(&bindings),
        offset_minutes,
    }))?;
    registry.register(Arc::new(CurrentTurnTimeProvider {
        bindings: Arc::clone(&bindings),
        offset_minutes,
    }))?;
    registry.register(Arc::new(ModelInfoProvider {
        bindings: Arc::clone(&bindings),
    }))?;
    registry.register(Arc::new(SessionContextProvider { bindings }))?;
    Ok(())
}

fn validate_section_fields(section: &PromptSection) -> CoreResult<()> {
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

fn validate_unique_sections(sections: &[PromptSection]) -> CoreResult<()> {
    let mut ids = HashSet::new();
    for section in sections {
        validate_section_fields(section)?;
        if !ids.insert(section.id.as_str()) {
            return Err(CoreError::Config(
                "duplicate prompt section id".to_string(),
            ));
        }
    }
    Ok(())
}

pub(crate) fn validate_config_ids(
    registry: &SystemPromptRegistry,
    config: &AgentRuntimeConfig,
) -> CoreResult<()> {
    let provider_ids = registry.provider_ids();
    if provider_ids.contains(&LEGACY_PROMPT_ID) {
        return Err(CoreError::Config(
            "registered system prompt provider id conflicts with the reserved legacy prompt id"
                .to_string(),
        ));
    }
    let mut ids = HashSet::new();
    for rule in &config.system_prompts {
        validate_identifier(&rule.id)?;
        if provider_ids.contains(&rule.id.as_str())
            || rule.id == LEGACY_PROMPT_ID
            || !ids.insert(rule.id.as_str())
        {
            return Err(CoreError::Config(
                "duplicate or conflicting system prompt section id".to_string(),
            ));
        }
    }
    Ok(())
}

fn active_config_sections(
    config: &AgentRuntimeConfig,
    facts: &PromptFacts<'_>,
    placement: PromptPlacement,
) -> CoreResult<Vec<PromptSection>> {
    let mut sections = Vec::new();
    for rule in &config.system_prompts {
        if !rule_is_active(rule, facts)? {
            continue;
        }
        let kind = parse_prompt_kind(&rule.kind)?;
        let rule_placement = parse_prompt_placement(&rule.placement)?;
        if rule_placement != placement {
            continue;
        }
        sections.push(PromptSection {
            id: rule.id.clone(),
            kind,
            order: rule.order,
            placement: rule_placement,
            content: rule.text.clone(),
            source: "agent_runtime".to_string(),
        });
    }
    Ok(sections)
}

fn legacy_prompt_section(prompt: Option<&str>) -> Option<PromptSection> {
    let content = prompt?;
    if content.trim().is_empty() {
        return None;
    }
    Some(PromptSection {
        id: LEGACY_PROMPT_ID.to_string(),
        kind: PromptSectionKind::Role,
        order: 0,
        placement: PromptPlacement::StaticPrefix,
        content: content.to_string(),
        source: "agent_runtime".to_string(),
    })
}

/// Collects, validates, and composes the static prefix for one target context.
pub(crate) fn compose_static_prefix_with_tools(
    inputs: &PromptInputs<'_>,
    config: &AgentRuntimeConfig,
    legacy_prompt: Option<&str>,
    effective_tools: &[ToolDefinition],
) -> CoreResult<Option<String>> {
    let registry = inputs
        .scope
        .require_service::<SystemPromptRegistry>()
        .map_err(|_| CoreError::ServiceMissing("rcode_system_prompt_contract::SystemPromptRegistry"))?;
    validate_config_ids(&registry, config)?;
    let context = inputs.context();
    let facts = inputs.facts(effective_tools);
    let mut sections = registry.collect(&context, PromptPlacement::StaticPrefix)?;
    sections.extend(active_config_sections(
        config,
        &facts,
        PromptPlacement::StaticPrefix,
    )?);
    if let Some(section) = legacy_prompt_section(legacy_prompt) {
        sections.push(section);
    }
    validate_unique_sections(&sections)?;
    let composed = SystemPromptRegistry::compose(sections, &PromptBudget::default());
    Ok(composed.static_prefix)
}

/// Collects, validates, sorts, and budgets the once-per-iteration `TurnVolatile` base.
pub(crate) fn compose_turn_volatile(
    inputs: &PromptInputs<'_>,
    config: &AgentRuntimeConfig,
    effective_tools: &[ToolDefinition],
) -> CoreResult<Vec<PromptSection>> {
    let registry = inputs
        .scope
        .require_service::<SystemPromptRegistry>()
        .map_err(|_| CoreError::ServiceMissing("rcode_system_prompt_contract::SystemPromptRegistry"))?;
    validate_config_ids(&registry, config)?;
    let context = inputs.context();
    let facts = inputs.facts(effective_tools);
    let mut sections = registry.collect(&context, PromptPlacement::TurnVolatile)?;
    sections.extend(active_config_sections(
        config,
        &facts,
        PromptPlacement::TurnVolatile,
    )?);
    validate_unique_sections(&sections)?;
    let composed = SystemPromptRegistry::compose(sections, &PromptBudget::default());
    Ok(composed.volatile_tail)
}

/// Validates, sorts, and budgets hook-mutated volatile sections fail-closed.
pub(crate) fn finalize_turn_volatile(
    inputs: &PromptInputs<'_>,
    config: &AgentRuntimeConfig,
    initial_ids: &HashSet<String>,
    sections: Vec<PromptSection>,
) -> CoreResult<Vec<PromptSection>> {
    let registry = inputs
        .scope
        .require_service::<SystemPromptRegistry>()
        .map_err(|_| CoreError::ServiceMissing("rcode_system_prompt_contract::SystemPromptRegistry"))?;
    validate_config_ids(&registry, config)?;
    let provider_ids = registry.provider_ids();
    let mut seen = HashSet::new();
    for section in &sections {
        validate_section_fields(section)?;
        if section.placement != PromptPlacement::TurnVolatile {
            return Err(CoreError::Config(
                "volatile prompt sections must use turn_volatile placement".to_string(),
            ));
        }
        if !seen.insert(section.id.as_str()) {
            return Err(CoreError::Config(
                "duplicate prompt section id".to_string(),
            ));
        }
        if !initial_ids.contains(section.id.as_str())
            && (provider_ids.contains(&section.id.as_str())
                || section.id == LEGACY_PROMPT_ID
                || config.system_prompts.iter().any(|rule| rule.id == section.id))
        {
            return Err(CoreError::Config(
                "duplicate or conflicting system prompt section id".to_string(),
            ));
        }
    }
    let composed = SystemPromptRegistry::compose(sections, &PromptBudget::default());
    Ok(composed.volatile_tail)
}

pub(crate) fn initial_volatile_ids(sections: &[PromptSection]) -> HashSet<String> {
    sections.iter().map(|section| section.id.clone()).collect()
}
