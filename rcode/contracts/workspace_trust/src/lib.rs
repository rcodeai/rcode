//! Zero-I/O workspace trust permissions, gate, event topic, and `/trust` helpers (`WTC-API-01`, `WTC-API-02`).
#![forbid(unsafe_code)]

use rcode_core::{CoreError, CoreResult, EventTopic};
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;

pub const PERMISSION_INSTRUCTIONS: &str = "instructions";
pub const PERMISSION_INSTRUCTIONS_REFERENCE: &str = "instructions.reference";
pub const PERMISSION_CONFIG_SHARED: &str = "config.shared";
pub const PERMISSION_CONFIG_SHARED_SKILLS: &str = "config.shared.skills";
pub const PERMISSION_CONFIG_SHARED_MCP: &str = "config.shared.mcp";
pub const PERMISSION_CONFIG_SHARED_EXECUTE: &str = "config.shared.execute";
pub const PERMISSION_CONFIG_LOCAL: &str = "config.local";
pub const PERMISSION_CONFIG_LOCAL_SKILLS: &str = "config.local.skills";
pub const PERMISSION_CONFIG_LOCAL_MCP: &str = "config.local.mcp";
pub const PERMISSION_CONFIG_LOCAL_EXECUTE: &str = "config.local.execute";

pub const CURRENT_PERMISSIONS: [&str; 10] = [
    PERMISSION_INSTRUCTIONS,
    PERMISSION_INSTRUCTIONS_REFERENCE,
    PERMISSION_CONFIG_SHARED,
    PERMISSION_CONFIG_SHARED_SKILLS,
    PERMISSION_CONFIG_SHARED_MCP,
    PERMISSION_CONFIG_SHARED_EXECUTE,
    PERMISSION_CONFIG_LOCAL,
    PERMISSION_CONFIG_LOCAL_SKILLS,
    PERMISSION_CONFIG_LOCAL_MCP,
    PERMISSION_CONFIG_LOCAL_EXECUTE,
];

pub type WorkspaceTrustFuture<'a, T> =
    Pin<Box<dyn Future<Output = CoreResult<T>> + Send + 'a>>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspaceTrustSnapshot {
    pub generation: u64,
    pub permission_version: u64,
    pub permissions: BTreeSet<String>,
    pub revocation_generations: BTreeMap<String, u64>,
    pub revocations_known: bool,
}

impl WorkspaceTrustSnapshot {
    pub fn is_granted(&self, permission: &str) -> bool {
        self.permissions.contains(permission)
    }

    pub fn summary(&self) -> String {
        if self.permissions.is_empty() {
            "none".to_string()
        } else if CURRENT_PERMISSIONS
            .iter()
            .all(|permission| self.permissions.contains(*permission))
        {
            "all".to_string()
        } else {
            self.permissions
                .iter()
                .cloned()
                .collect::<Vec<_>>()
                .join(", ")
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspaceTrustChangedEvent {
    pub workspace: String,
    pub generation: u64,
    pub permission_version: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PermissionDefinition {
    pub id: String,
    pub introduced_in: u64,
    pub retired_in: Option<u64>,
    pub grant_if: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspaceTrustRecord {
    pub permission_version: u64,
    pub permissions: BTreeSet<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PermissionSuggestion {
    pub value: String,
    pub label: String,
    pub description: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PermissionCommandAction {
    Grant,
    Revoke,
}

pub trait WorkspaceTrustGate: Send + Sync + 'static {
    fn snapshot(&self, w: &Path) -> WorkspaceTrustSnapshot;
    fn load<'a>(&'a self, w: &'a Path) -> WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot>;
}

pub mod topics {
    use super::{EventTopic, WorkspaceTrustChangedEvent};
    use rcode_core::DeliveryMode;

    pub const WORKSPACE_TRUST_CHANGED: EventTopic<WorkspaceTrustChangedEvent> =
        EventTopic::new("workspace_trust.changed", DeliveryMode::Broadcast);
}

fn config_err(message: &str) -> CoreError {
    CoreError::Config(message.to_string())
}

fn is_literal_segment(segment: &str) -> bool {
    let mut chars = segment.chars();
    match chars.next() {
        Some(c) if c.is_ascii_lowercase() => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn is_valid_id(id: &str) -> bool {
    !id.is_empty() && id.split('.').all(is_literal_segment)
}

pub fn expand_permission_pattern(pattern: &str) -> CoreResult<BTreeSet<String>> {
    if pattern == "*" {
        return Ok(CURRENT_PERMISSIONS.iter().map(|s| (*s).to_string()).collect());
    }
    if is_valid_id(pattern) {
        if CURRENT_PERMISSIONS.contains(&pattern) {
            return Ok(BTreeSet::from([pattern.to_string()]));
        }
        return Err(config_err("permission pattern matched no current permissions"));
    }
    let segments: Vec<&str> = pattern.split('.').collect();
    if segments.iter().any(|s| s.is_empty()) {
        return Err(config_err("permission pattern has an empty segment"));
    }
    let result: BTreeSet<String> = if segments.last() == Some(&"*") && segments.len() >= 2 {
        let prefix_segments = &segments[..segments.len() - 1];
        if !prefix_segments.iter().all(|s| is_literal_segment(s)) {
            return Err(config_err("invalid subtree permission prefix"));
        }
        let prefix = prefix_segments.join(".");
        let child_prefix = format!("{prefix}.");
        CURRENT_PERMISSIONS
            .iter()
            .filter(|id| **id == prefix || id.starts_with(&child_prefix))
            .map(|s| (*s).to_string())
            .collect()
    } else {
        if segments.len() < 2
            || !is_literal_segment(segments[0])
            || !is_literal_segment(segments[segments.len() - 1])
            || !segments[1..segments.len() - 1]
                .iter()
                .all(|s| s.as_bytes() == b"*" || is_literal_segment(s))
        {
            return Err(config_err("invalid permission wildcard pattern"));
        }
        CURRENT_PERMISSIONS
            .iter()
            .filter(|id| {
                let id_segments: Vec<&str> = id.split('.').collect();
                id_segments.len() == segments.len()
                    && segments.iter().zip(&id_segments).all(|(pat, actual)| {
                        pat.as_bytes() == b"*" || pat == actual
                    })
            })
            .map(|s| (*s).to_string())
            .collect()
    };
    if result.is_empty() {
        return Err(config_err("permission pattern matched no current permissions"));
    }
    Ok(result)
}

const GRANT_PRESETS: [&str; 10] = [
    "instructions.*",
    "instructions",
    "instructions.reference",
    "config.shared.*",
    "config.local.*",
    "config.*.skills",
    "config.*.mcp",
    "config.*.execute",
    "config.*",
    "*",
];

fn suggestion(value: &str, description: &str) -> PermissionSuggestion {
    PermissionSuggestion {
        value: value.to_string(),
        label: value.to_string(),
        description: description.to_string(),
    }
}

pub fn permission_suggestions(
    action: PermissionCommandAction,
    granted: &BTreeSet<String>,
) -> Vec<PermissionSuggestion> {
    let mut out = Vec::new();
    let mut seen = BTreeSet::new();
    if action == PermissionCommandAction::Revoke {
        let current_granted: BTreeSet<&str> = granted
            .iter()
            .map(String::as_str)
            .filter(|id| CURRENT_PERMISSIONS.contains(id))
            .collect();
        for id in current_granted {
            seen.insert(id.to_string());
            out.push(suggestion(id, "Currently granted permission"));
        }
    }
    for preset in GRANT_PRESETS {
        if seen.insert(preset.to_string()) {
            out.push(suggestion(preset, "Expand matching current permissions"));
        }
    }
    for id in CURRENT_PERMISSIONS {
        if seen.insert(id.to_string()) {
            out.push(suggestion(id, "Grant a single permission"));
        }
    }
    out
}

#[derive(Clone, Debug)]
enum RuleExpr {
    Id(String),
    Any(Option<String>),
    All(Option<String>),
    And(Box<RuleExpr>, Box<RuleExpr>),
    Or(Box<RuleExpr>, Box<RuleExpr>),
}

struct RuleParser<'a> {
    input: &'a str,
    pos: usize,
}

impl<'a> RuleParser<'a> {
    fn skip_ws(&mut self) {
        while self.pos < self.input.len() {
            let b = self.input.as_bytes()[self.pos];
            if b.is_ascii_whitespace() {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn peek_byte(&self) -> Option<u8> {
        self.input.as_bytes().get(self.pos).copied()
    }

    fn parse_expr(&mut self) -> Result<RuleExpr, ()> {
        let mut lhs = self.parse_and()?;
        loop {
            self.skip_ws();
            if self.peek_byte() == Some(b'|') {
                self.pos += 1;
                let rhs = self.parse_and()?;
                lhs = RuleExpr::Or(Box::new(lhs), Box::new(rhs));
            } else {
                break;
            }
        }
        Ok(lhs)
    }

    fn parse_and(&mut self) -> Result<RuleExpr, ()> {
        let mut lhs = self.parse_primary()?;
        loop {
            self.skip_ws();
            if self.peek_byte() == Some(b'&') {
                self.pos += 1;
                let rhs = self.parse_primary()?;
                lhs = RuleExpr::And(Box::new(lhs), Box::new(rhs));
            } else {
                break;
            }
        }
        Ok(lhs)
    }

    fn parse_primary(&mut self) -> Result<RuleExpr, ()> {
        self.skip_ws();
        if self.peek_byte() == Some(b'(') {
            self.pos += 1;
            let inner = self.parse_expr()?;
            self.skip_ws();
            if self.peek_byte() != Some(b')') {
                return Err(());
            }
            self.pos += 1;
            return Ok(inner);
        }
        self.parse_term()
    }

    fn parse_term(&mut self) -> Result<RuleExpr, ()> {
        self.skip_ws();
        let start = self.pos;
        if self.peek_byte() == Some(b':') {
            self.pos += 1;
            return self.parse_quantifier(None);
        }
        while let Some(b) = self.peek_byte() {
            if b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'.' {
                self.pos += 1;
            } else {
                break;
            }
        }
        let path = &self.input[start..self.pos];
        if !is_valid_id(path) {
            return Err(());
        }
        if self.peek_byte() == Some(b':') {
            self.pos += 1;
            self.parse_quantifier(Some(path.to_string()))
        } else {
            Ok(RuleExpr::Id(path.to_string()))
        }
    }

    fn parse_quantifier(&mut self, group: Option<String>) -> Result<RuleExpr, ()> {
        let rest = &self.input[self.pos..];
        if rest.starts_with("any") {
            self.pos += 3;
            if self.peek_byte().is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_') {
                return Err(());
            }
            Ok(RuleExpr::Any(group))
        } else if rest.starts_with("all") {
            self.pos += 3;
            if self.peek_byte().is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_') {
                return Err(());
            }
            Ok(RuleExpr::All(group))
        } else {
            Err(())
        }
    }
}

fn parse_rule(expr: &str) -> Result<RuleExpr, ()> {
    let mut parser = RuleParser { input: expr, pos: 0 };
    let rule = parser.parse_expr()?;
    parser.skip_ws();
    if parser.pos != expr.len() {
        return Err(());
    }
    Ok(rule)
}

fn validate_rule_refs(rule: &RuleExpr, known: &BTreeSet<&str>) -> Result<(), ()> {
    match rule {
        RuleExpr::Id(id) => {
            if known.contains(id.as_str()) {
                Ok(())
            } else {
                Err(())
            }
        }
        RuleExpr::Any(_) | RuleExpr::All(_) => Ok(()),
        RuleExpr::And(l, r) | RuleExpr::Or(l, r) => {
            validate_rule_refs(l, known)?;
            validate_rule_refs(r, known)
        }
    }
}

fn group_members<'a>(active: &'a BTreeSet<String>, group: &str) -> BTreeSet<&'a str> {
    let prefix = format!("{group}.");
    active
        .iter()
        .filter(|id| id.as_str() == group || id.starts_with(&prefix))
        .map(String::as_str)
        .collect()
}

fn eval_rule(rule: &RuleExpr, active: &BTreeSet<String>, snapshot: &BTreeSet<String>) -> bool {
    match rule {
        RuleExpr::Id(id) => snapshot.contains(id),
        RuleExpr::Any(None) => !active.is_empty() && active.iter().any(|id| snapshot.contains(id)),
        RuleExpr::All(None) => !active.is_empty() && active.is_subset(snapshot),
        RuleExpr::Any(Some(group)) => {
            let members = group_members(active, group);
            !members.is_empty() && members.iter().any(|id| snapshot.contains(*id))
        }
        RuleExpr::All(Some(group)) => {
            let members = group_members(active, group);
            !members.is_empty() && members.iter().all(|id| snapshot.contains(*id))
        }
        RuleExpr::And(l, r) => eval_rule(l, active, snapshot) && eval_rule(r, active, snapshot),
        RuleExpr::Or(l, r) => eval_rule(l, active, snapshot) || eval_rule(r, active, snapshot),
    }
}

pub struct PermissionCatalog {
    current_version: u64,
    definitions: Vec<PermissionDefinition>,
    index: BTreeMap<String, usize>,
    rules: BTreeMap<String, RuleExpr>,
}

impl PermissionCatalog {
    pub fn new(current_version: u64, definitions: Vec<PermissionDefinition>) -> CoreResult<Self> {
        if current_version == 0 {
            return Err(config_err("permission catalog version must be >= 1"));
        }
        let mut index = BTreeMap::new();
        let mut known_ids = BTreeSet::new();
        for (i, def) in definitions.iter().enumerate() {
            if !is_valid_id(&def.id) {
                return Err(config_err("invalid permission ID in catalog"));
            }
            if index.insert(def.id.clone(), i).is_some() {
                return Err(config_err("duplicate permission ID in catalog"));
            }
            known_ids.insert(def.id.as_str());
            if def.introduced_in == 0 || def.introduced_in > current_version {
                return Err(config_err("permission introduced_in out of bounds"));
            }
            if let Some(retired) = def.retired_in {
                if retired <= def.introduced_in || retired > current_version {
                    return Err(config_err("permission retired_in out of bounds"));
                }
            }
        }
        let mut rules = BTreeMap::new();
        for def in &definitions {
            if let Some(expr) = &def.grant_if {
                if def.introduced_in <= 1 {
                    return Err(config_err("grant_if requires introduced_in > 1"));
                }
                let rule = parse_rule(expr)
                    .map_err(|()| config_err("invalid grant_if expression"))?;
                validate_rule_refs(&rule, &known_ids)
                    .map_err(|()| config_err("grant_if references unknown permission"))?;
                rules.insert(def.id.clone(), rule);
            }
        }
        Ok(Self { current_version, definitions, index, rules })
    }

    pub fn current_version(&self) -> u64 {
        self.current_version
    }

    pub fn definition(&self, id: &str) -> Option<&PermissionDefinition> {
        self.index.get(id).map(|i| &self.definitions[*i])
    }

    pub fn active_ids(&self, v: u64) -> BTreeSet<String> {
        if v == 0 || v > self.current_version {
            return BTreeSet::new();
        }
        self.definitions
            .iter()
            .filter(|d| d.introduced_in <= v && d.retired_in.is_none_or(|r| v < r))
            .map(|d| d.id.clone())
            .collect()
    }

    fn is_active_at(&self, def: &PermissionDefinition, v: u64) -> bool {
        def.introduced_in <= v && def.retired_in.is_none_or(|r| v < r)
    }
}

pub fn builtin_permission_catalog() -> PermissionCatalog {
    let definitions = CURRENT_PERMISSIONS
        .iter()
        .map(|id| PermissionDefinition {
            id: (*id).to_string(),
            introduced_in: 1,
            retired_in: None,
            grant_if: None,
        })
        .collect();
    PermissionCatalog::new(1, definitions).expect("built-in permission catalog is valid")
}

pub fn migrate_permissions(
    record: &WorkspaceTrustRecord,
    catalog: &PermissionCatalog,
) -> CoreResult<WorkspaceTrustRecord> {
    let p = record.permission_version;
    if p == 0 || p > catalog.current_version {
        return Err(CoreError::External {
            extension: "workspace_trust".to_string(),
            message: "unsupported workspace trust permission version".to_string(),
        });
    }
    for id in &record.permissions {
        match catalog.definition(id) {
            Some(def) if is_valid_id(id) && catalog.is_active_at(def, p) => {}
            _ => return Err(config_err("stored permission is unknown or inactive at record version")),
        }
    }
    if p == catalog.current_version {
        return Ok(record.clone());
    }
    let mut snapshot = record.permissions.clone();
    for v in p..catalog.current_version {
        let active_v = catalog.active_ids(v);
        let active_next = catalog.active_ids(v + 1);
        let mut next: BTreeSet<String> = snapshot
            .iter()
            .filter(|id| active_next.contains(*id))
            .cloned()
            .collect();
        let mut additions = BTreeSet::new();
        for def in &catalog.definitions {
            if def.introduced_in == v + 1
                && catalog.is_active_at(def, v + 1)
                && def.grant_if.is_some()
            {
                if let Some(rule) = catalog.rules.get(&def.id) {
                    if eval_rule(rule, &active_v, &snapshot) {
                        additions.insert(def.id.clone());
                    }
                }
            }
        }
        next.extend(additions);
        snapshot = next;
    }
    Ok(WorkspaceTrustRecord { permission_version: catalog.current_version, permissions: snapshot })
}
