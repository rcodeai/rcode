//! Pure, zero-I/O shared contract for scoped skill discovery, trust gating, lazy content access,
//! explicit activation/revocation, config-matched generation publication, canonical metadata character
//! accounting, and parent-to-child scope intersection.
//!
//! The crate defines types, traits, keys, topics, hooks, and pure in-memory registry/policy/budget
//! logic only. It performs no I/O, registers no extension, and provides no public rendering helper.
//!
//! Spec: SKC-API-01..05, SKC-INV-01..07, SKC-EXC-01..06

#![forbid(unsafe_code)]

use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{AgentId, SessionId};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

fn skill_error(message: &'static str) -> CoreError {
    CoreError::External {
        extension: "skills".to_string(),
        message: message.to_string(),
    }
}

// ---------------------------------------------------------------------------
// SKC-API-01: Identifiers, Sources, & Skill Metadata DTOs
// ---------------------------------------------------------------------------

fn is_valid_token(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return false;
    }
    let first = bytes[0];
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return false;
    }
    bytes.iter().all(|byte| {
        byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_' || *byte == b'-'
    })
}

/// Validated skill identifier (`^[a-z0-9][a-z0-9_-]*$`, 1..=64 ASCII bytes).
///
/// Spec: SKC-API-01, SKC-ACC-01
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SkillId(String);

impl SkillId {
    /// Validates and wraps a skill identifier. Errors are value-free.
    pub fn new(raw: impl Into<String>) -> CoreResult<Self> {
        let raw = raw.into();
        if !is_valid_token(&raw) {
            return Err(skill_error("skill identifier is invalid"));
        }
        Ok(Self(raw))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SkillId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for SkillId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// Validated stable identity of a declaring skill source.
///
/// Spec: SKC-API-01, SKC-ACC-01
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SkillSourceId(String);

impl SkillSourceId {
    /// Validates and wraps a skill source identifier. Errors are value-free.
    pub fn new(raw: impl Into<String>) -> CoreResult<Self> {
        let raw = raw.into();
        if !is_valid_token(&raw) {
            return Err(skill_error("skill source identifier is invalid"));
        }
        Ok(Self(raw))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SkillSourceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for SkillSourceId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// Nonempty declaration/config-derived equality revision token (`1..=128` bytes, no controls).
///
/// Not ordered and never derived from lazy resource bytes.
///
/// Spec: SKC-API-01, SKC-ACC-01, SKC-ACC-06
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SkillVersion(String);

impl SkillVersion {
    /// Validates and wraps a skill version token. Errors are value-free.
    pub fn new(raw: impl Into<String>) -> CoreResult<Self> {
        let raw = raw.into();
        if raw.is_empty() || raw.len() > 128 || raw.chars().any(char::is_control) {
            return Err(skill_error("skill version is invalid"));
        }
        Ok(Self(raw))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SkillVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for SkillVersion {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// Declaration origin only; grants no trust or privilege by itself.
///
/// Spec: SKC-API-01
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SkillSourceKind {
    Inline,
    Extension,
}

/// Trust eligibility and optional display label of a declaring source.
///
/// `trusted_origin` is established by the declaring owner before metadata exposure and is never
/// granted by [`SkillTrustGate`].
///
/// Spec: SKC-API-01, SKC-API-03
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillSourceRef {
    pub source_id: SkillSourceId,
    pub kind: SkillSourceKind,
    pub trusted_origin: bool,
    pub origin_label: Option<String>,
    /// Internal caller-workspace binding; never serialized into catalog JSON.
    pub workspace: Option<PathBuf>,
}

impl SkillSourceRef {
    /// Constructs a global/legacy source reference with `workspace: None`.
    pub fn new(source_id: SkillSourceId, kind: SkillSourceKind, trusted_origin: bool) -> Self {
        Self {
            source_id,
            kind,
            trusted_origin,
            origin_label: None,
            workspace: None,
        }
    }

    /// Binds this source reference to an exact canonical caller workspace.
    pub fn with_workspace(mut self, workspace: impl Into<PathBuf>) -> Self {
        self.workspace = Some(workspace.into());
        self
    }
}

/// Whether an entry is listed by default or hidden until explicitly activated.
///
/// Spec: SKC-API-01
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum SkillVisibility {
    #[default]
    Listed,
    Hidden,
}

/// Body-free skill metadata DTO.
///
/// Spec: SKC-API-01, SKC-INV-05
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillMetadata {
    pub id: SkillId,
    pub source: SkillSourceRef,
    pub version: SkillVersion,
    pub name: String,
    pub description: String,
    pub tags: Vec<String>,
    pub when_to_use: Option<String>,
    pub allowed_tools: Option<Vec<String>>,
    pub metadata: BTreeMap<String, String>,
    pub has_resources: bool,
    pub enabled: bool,
    pub visibility: SkillVisibility,
}

/// One locally served lazy skill artifact without host paths.
///
/// Spec: SKC-API-01
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SkillResourceKind {
    Meta,
    Body,
}

/// Fixed value-free diagnostic reasons.
///
/// Spec: SKC-API-01, SKC-ACC-01
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SkillOmissionReason {
    BudgetExceeded,
    Untrusted,
    Revoked,
    OutOfScope,
    AmbiguousId,
    Disabled,
    Hidden,
    SourceUnavailable,
}

impl SkillOmissionReason {
    /// Stable lowercase diagnostic spelling; never contains body text, secrets, or host paths.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BudgetExceeded => "budget_exceeded",
            Self::Untrusted => "untrusted",
            Self::Revoked => "revoked",
            Self::OutOfScope => "out_of_scope",
            Self::AmbiguousId => "ambiguous_id",
            Self::Disabled => "disabled",
            Self::Hidden => "hidden",
            Self::SourceUnavailable => "source_unavailable",
        }
    }
}

impl fmt::Display for SkillOmissionReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Disclosure-eligible omission diagnostic.
///
/// Only `BudgetExceeded` and `AmbiguousId` entries are disclosure-eligible and carry identifiers.
///
/// Spec: SKC-API-01, SKC-INV-03
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillOmissionDiagnostic {
    pub id: Option<SkillId>,
    pub source_id: Option<SkillSourceId>,
    pub reason: SkillOmissionReason,
}

/// Immutable accepted catalog projection.
///
/// `entries` is sorted by `(id, source.source_id)`; `omitted` is sorted by
/// `(reason.as_str(), id, source_id)` with absent identifiers before present ones.
///
/// Spec: SKC-API-01, SKC-API-02
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillCatalogSnapshot {
    pub generation: u64,
    pub configured_char_budget: usize,
    pub entries: Vec<SkillMetadata>,
    pub omitted: Vec<SkillOmissionDiagnostic>,
}

/// Lazy resource content returned only by [`SkillContentProvider::load`].
///
/// `version` is the entry's declaration [`SkillVersion`] unchanged, never derived from bytes.
///
/// Spec: SKC-API-01, SKC-INV-05
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillContent {
    pub text: String,
    pub version: SkillVersion,
    pub media_type: &'static str,
}

// ---------------------------------------------------------------------------
// SKC-API-02: SkillRegistry, Lazy Content Provider, & Rendered Budget
// ---------------------------------------------------------------------------

/// Boxed sendable future returned by skill provider and activation operations.
///
/// Spec: SKC-API-02, SKC-API-04
pub type SkillFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Provider-owned lazy content loader for `Meta`/`Body` artifacts.
///
/// Spec: SKC-API-02, SKC-INV-06
pub trait SkillContentProvider: Send + Sync + 'static {
    fn load<'a>(
        &'a self,
        scope: &'a Scope,
        entry: &'a SkillMetadata,
        resource: &'a SkillResourceKind,
    ) -> SkillFuture<'a, CoreResult<Option<SkillContent>>>;
}

/// Registry-enforced, per-source live validity hook independent of `SkillTrustGate`.
///
/// Must be synchronous, non-blocking, and zero-I/O. Never called with a registry lock held.
pub trait SkillLiveGate: Send + Sync + 'static {
    fn is_live(&self, scope: &Scope, source: &SkillSourceRef) -> bool;
}

static NEXT_REGISTRY_ID: AtomicU64 = AtomicU64::new(1);
static NEXT_SOURCE_TOKEN: AtomicU64 = AtomicU64::new(1);

/// Generation-fenced registration token for one source claimed in one registry.
///
/// Clones share the same identity; dropping the token does not unregister the source.
///
/// Spec: SKC-API-02, SKC-ACC-02
#[derive(Clone, Debug)]
pub struct SkillRegistration {
    registry_id: u64,
    source_id: SkillSourceId,
    token_id: u64,
}

struct PublishedSource {
    entries: BTreeMap<SkillId, SkillMetadata>,
    configured_char_budget: usize,
    provider: Arc<dyn SkillContentProvider>,
    live_gate: Option<Arc<dyn SkillLiveGate>>,
}

struct RegisteredSource {
    token_id: u64,
    last_revision: u64,
    live_gate: Option<Arc<dyn SkillLiveGate>>,
    published: Option<Arc<PublishedSource>>,
}

struct RegistryInner {
    generation: u64,
    enabled: bool,
    configured_char_budget: usize,
    sources: BTreeMap<SkillSourceId, RegisteredSource>,
}

const CONFIG_SOURCE_ID: &str = "config";

struct PublishedSnapshot {
    enabled: bool,
    generation: u64,
    configured_char_budget: usize,
    sources: Vec<Arc<PublishedSource>>,
}

fn tightest_configured_budget(inner: &RegistryInner) -> usize {
    inner
        .sources
        .values()
        .filter_map(|source| source.published.as_ref())
        .map(|published| published.configured_char_budget)
        .min()
        .unwrap_or(usize::MAX)
}

/// Canonical root service for skill catalog publication, disclosure, and lazy content loading.
///
/// All operations are synchronous and zero-I/O except [`Self::load_resource`], which awaits the
/// generation-bound [`SkillContentProvider`]. Registry locks are never held while calling a
/// [`SkillTrustGate`] or [`SkillContentProvider`].
///
/// Spec: SKC-API-02
pub struct SkillRegistry {
    registry_id: u64,
    inner: Mutex<RegistryInner>,
}

impl Default for SkillRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl SkillRegistry {
    pub fn new() -> Self {
        Self {
            registry_id: NEXT_REGISTRY_ID.fetch_add(1, Ordering::Relaxed),
            inner: Mutex::new(RegistryInner {
                generation: 0,
                enabled: true,
                configured_char_budget: usize::MAX,
                sources: BTreeMap::new(),
            }),
        }
    }

    fn lock_inner(&self) -> MutexGuard<'_, RegistryInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn invalid_registration() -> CoreError {
        skill_error("skill source registration is invalid")
    }

    /// Atomically claims one unique source identity and returns its registration token.
    ///
    /// No metadata, budget, or provider is published before the first [`Self::replace_source`].
    pub fn register_source(&self, source_id: SkillSourceId) -> CoreResult<SkillRegistration> {
        self.register_source_with_live_gate(source_id, None)
    }

    /// Claims one unique source identity with an optional registry-enforced live gate.
    pub fn register_source_with_live_gate(
        &self,
        source_id: SkillSourceId,
        live_gate: Option<Arc<dyn SkillLiveGate>>,
    ) -> CoreResult<SkillRegistration> {
        let mut inner = self.lock_inner();
        if inner.sources.contains_key(&source_id) {
            return Err(skill_error("skill source is already registered"));
        }
        let token_id = NEXT_SOURCE_TOKEN.fetch_add(1, Ordering::Relaxed);
        inner.sources.insert(
            source_id.clone(),
            RegisteredSource {
                token_id,
                last_revision: 0,
                live_gate,
                published: None,
            },
        );
        Ok(SkillRegistration {
            registry_id: self.registry_id,
            source_id,
            token_id,
        })
    }

    /// Atomically publishes one immutable source generation.
    ///
    /// `(source_id, id, version)` identifies an entry, not an immutable metadata or provider
    /// binding. Every accepted replacement advances the catalog generation, even when that
    /// identity is unchanged; generation-pinned state must be revalidated.
    ///
    /// `revision` must be strictly increasing per source; entries must belong to the registration's
    /// source and carry unique `SkillId` values. The entries, configured rendered-output budget,
    /// and provider are captured together and old state is dropped outside the registry lock.
    pub fn replace_source(
        &self,
        registration: &SkillRegistration,
        revision: u64,
        entries: Vec<SkillMetadata>,
        configured_char_budget: usize,
        provider: Arc<dyn SkillContentProvider>,
    ) -> CoreResult<()> {
        self.publish_source(
            registration,
            revision,
            None,
            entries,
            configured_char_budget,
            provider,
        )
    }

    /// Atomically publishes the config-owned source generation together with global availability.
    ///
    /// Only the `"config"` source registration is authorized to commit `enabled`; independent
    /// source publications preserve the committed availability bit. Validation and revision checks
    /// complete before any state changes, so a rejected publication leaves both the catalog and
    /// availability unchanged.
    pub fn replace_config_source(
        &self,
        registration: &SkillRegistration,
        revision: u64,
        enabled: bool,
        entries: Vec<SkillMetadata>,
        configured_char_budget: usize,
        provider: Arc<dyn SkillContentProvider>,
    ) -> CoreResult<()> {
        if registration.source_id.as_str() != CONFIG_SOURCE_ID {
            return Err(Self::invalid_registration());
        }
        self.publish_source(
            registration,
            revision,
            Some(enabled),
            entries,
            configured_char_budget,
            provider,
        )
    }

    fn publish_source(
        &self,
        registration: &SkillRegistration,
        revision: u64,
        enabled: Option<bool>,
        entries: Vec<SkillMetadata>,
        configured_char_budget: usize,
        provider: Arc<dyn SkillContentProvider>,
    ) -> CoreResult<()> {
        if registration.registry_id != self.registry_id {
            return Err(Self::invalid_registration());
        }
        let mut map: BTreeMap<SkillId, SkillMetadata> = BTreeMap::new();
        for entry in entries {
            if entry.source.source_id != registration.source_id {
                return Err(skill_error("skill entry source does not match registration"));
            }
            if map.insert(entry.id.clone(), entry).is_some() {
                return Err(skill_error("duplicate skill identifier in source"));
            }
        }
        let retired = {
            let mut inner = self.lock_inner();
            let (token_id, last_revision, live_gate) = {
                let source = inner
                    .sources
                    .get(&registration.source_id)
                    .ok_or_else(Self::invalid_registration)?;
                (source.token_id, source.last_revision, source.live_gate.clone())
            };
            if token_id != registration.token_id {
                return Err(Self::invalid_registration());
            }
            if revision <= last_revision {
                return Err(skill_error("skill source revision is stale"));
            }
            let next_generation = inner
                .generation
                .checked_add(1)
                .ok_or_else(|| skill_error("skill catalog generation is exhausted"))?;
            inner.generation = next_generation;
            if let Some(enabled) = enabled {
                inner.enabled = enabled;
            }
            let retired = {
                let source = inner
                    .sources
                    .get_mut(&registration.source_id)
                    .expect("validated source exists");
                source.last_revision = revision;
                let published = Arc::new(PublishedSource {
                    entries: map,
                    configured_char_budget,
                    provider,
                    live_gate,
                });
                source.published.replace(published)
            };
            inner.configured_char_budget = tightest_configured_budget(&inner);
            retired
        };
        drop(retired);
        Ok(())
    }

    /// Removes a registered source and its published generation, advancing catalog generation if
    /// the source had been published. Old handles are dropped outside the registry lock.
    pub fn unregister_source(&self, registration: &SkillRegistration) -> CoreResult<()> {
        if registration.registry_id != self.registry_id {
            return Err(Self::invalid_registration());
        }
        let retired = {
            let mut inner = self.lock_inner();
            let (token_id, had_published) = {
                let source = inner
                    .sources
                    .get(&registration.source_id)
                    .ok_or_else(Self::invalid_registration)?;
                (source.token_id, source.published.is_some())
            };
            if token_id != registration.token_id {
                return Err(Self::invalid_registration());
            }
            if had_published {
                let next_generation = inner
                    .generation
                    .checked_add(1)
                    .ok_or_else(|| skill_error("skill catalog generation is exhausted"))?;
                inner.generation = next_generation;
            }
            let removed = inner
                .sources
                .remove(&registration.source_id)
                .expect("validated source exists");
            inner.configured_char_budget = tightest_configured_budget(&inner);
            removed.published
        };
        drop(retired);
        Ok(())
    }

    fn availability_at_generation(&self, generation: u64) -> bool {
        let inner = self.lock_inner();
        inner.enabled && inner.generation == generation
    }

    fn published_snapshot(&self) -> PublishedSnapshot {
        let inner = self.lock_inner();
        let sources = if inner.enabled {
            inner
                .sources
                .values()
                .filter_map(|source| source.published.as_ref())
                .map(Arc::clone)
                .collect()
        } else {
            Vec::new()
        };
        PublishedSnapshot {
            enabled: inner.enabled,
            generation: inner.generation,
            configured_char_budget: inner.configured_char_budget,
            sources,
        }
    }

    fn matching_sources_snapshot(
        &self,
        id: &SkillId,
    ) -> (bool, u64, Vec<Arc<PublishedSource>>, bool) {
        let inner = self.lock_inner();
        if !inner.enabled {
            return (false, inner.generation, Vec::new(), false);
        }
        let mut sources = Vec::new();
        let mut any_match = false;
        for source in inner.sources.values() {
            if let Some(published) = &source.published {
                if published.entries.contains_key(id) {
                    any_match = true;
                    sources.push(Arc::clone(published));
                }
            }
        }
        (true, inner.generation, sources, any_match)
    }

    /// Returns the canonical accepted catalog projection under trust, scope, and character budgets.
    ///
    /// Spec: SKC-API-02, SKC-ACC-02, SKC-ACC-04
    pub fn catalog(
        &self,
        scope: &Scope,
        caller_char_cap: Option<usize>,
    ) -> CoreResult<SkillCatalogSnapshot> {
        let snapshot = self.published_snapshot();
        let configured_char_budget = snapshot.configured_char_budget;
        let effective_bound = configured_char_budget.min(caller_char_cap.unwrap_or(usize::MAX));
        if !snapshot.enabled {
            if catalog_frame_chars() > effective_bound {
                return Err(catalog_limit_error(effective_bound));
            }
            return Ok(SkillCatalogSnapshot {
                generation: snapshot.generation,
                configured_char_budget,
                entries: Vec::new(),
                omitted: Vec::new(),
            });
        }
        let policy = resolve_scope_policy(scope)?;
        let gate = scope.service::<dyn SkillTrustGate>();
        let gate_ref = gate.as_deref();

        let mut eligible_by_id: BTreeMap<&SkillId, Vec<&SkillMetadata>> = BTreeMap::new();
        for source in &snapshot.sources {
            for (id, metadata) in &source.entries {
                if !source_live_admissible(
                    scope,
                    &metadata.source,
                    source.live_gate.as_deref(),
                ) {
                    continue;
                }
                if !metadata.enabled {
                    continue;
                }
                if metadata.visibility != SkillVisibility::Listed {
                    continue;
                }
                if !policy.permits(id, false) {
                    continue;
                }
                if !trust_admissible(scope, gate_ref, &metadata.source) {
                    continue;
                }
                eligible_by_id.entry(id).or_default().push(metadata);
            }
        }

        let mut items: Vec<SkillMetadata> = Vec::new();
        let mut omitted: Vec<SkillOmissionDiagnostic> = Vec::new();
        for (id, matches) in eligible_by_id {
            let has_global = matches.iter().any(|m| m.source.workspace.is_none());
            let matches: Vec<&SkillMetadata> = if has_global {
                matches
                    .into_iter()
                    .filter(|m| m.source.workspace.is_none())
                    .collect()
            } else {
                matches
            };
            if matches.len() > 1 {
                for metadata in matches {
                    omitted.push(SkillOmissionDiagnostic {
                        id: Some((*id).clone()),
                        source_id: Some(metadata.source.source_id.clone()),
                        reason: SkillOmissionReason::AmbiguousId,
                    });
                }
            } else if let Some(metadata) = matches.first() {
                items.push((**metadata).clone());
            }
        }
        items.sort_by(|left, right| {
            (&left.id, &left.source.source_id).cmp(&(&right.id, &right.source.source_id))
        });

        let mut item_costs: Vec<usize> = items.iter().map(item_chars).collect();
        let mut items_sum = 0usize;
        for cost in &item_costs {
            items_sum = items_sum
                .checked_add(*cost)
                .ok_or_else(|| catalog_limit_error(effective_bound))?;
        }
        let mut omitted_sum = 0usize;
        for diagnostic in &omitted {
            omitted_sum = omitted_sum
                .checked_add(diagnostic_chars(diagnostic))
                .ok_or_else(|| catalog_limit_error(effective_bound))?;
        }

        loop {
            let total = catalog_len(items.len(), items_sum, omitted.len(), omitted_sum);
            if total.map_or(false, |chars| chars <= effective_bound) {
                break;
            }
            let Some(removed) = items.pop() else {
                return Err(catalog_limit_error(effective_bound));
            };
            let removed_cost = item_costs.pop().unwrap_or(0);
            items_sum -= removed_cost;
            let diagnostic = SkillOmissionDiagnostic {
                id: Some(removed.id.clone()),
                source_id: Some(removed.source.source_id.clone()),
                reason: SkillOmissionReason::BudgetExceeded,
            };
            omitted_sum = omitted_sum
                .checked_add(diagnostic_chars(&diagnostic))
                .ok_or_else(|| catalog_limit_error(effective_bound))?;
            omitted.push(diagnostic);
        }
        sort_omitted(&mut omitted);

        Ok(SkillCatalogSnapshot {
            generation: snapshot.generation,
            configured_char_budget,
            entries: items,
            omitted,
        })
    }

    /// Resolves one disclosure-eligible bare skill id together with the accepted registry
    /// generation from the same immutable snapshot.
    ///
    /// This direct admission path is independent of catalog rendering limits. Returns `Ok(None)`
    /// when no workspace/live-gate-visible source declares the id; visible but ineligible matching
    /// entries fail closed with value-free errors. Live eligibility and the generation are
    /// rechecked after eligibility evaluation before the pair is returned.
    ///
    /// Spec: SKC-API-02, SKC-ACC-02, SKC-ACC-03, SKC-ACC-04
    pub fn get_metadata(
        &self,
        scope: &Scope,
        id: &SkillId,
    ) -> CoreResult<Option<(u64, SkillMetadata)>> {
        let (enabled, captured_generation, sources, _any_match) =
            self.matching_sources_snapshot(id);
        if !enabled {
            return Err(skill_error("skill is unavailable"));
        }
        let policy = resolve_scope_policy(scope)?;
        let gate = scope.service::<dyn SkillTrustGate>();
        let gate_ref = gate.as_deref();

        let mut eligible: Vec<&SkillMetadata> = Vec::new();
        let mut any_visible_match = false;
        for source in &sources {
            let Some(metadata) = source.entries.get(id) else {
                continue;
            };
            if !source_live_admissible(
                scope,
                &metadata.source,
                source.live_gate.as_deref(),
            ) {
                continue;
            }
            any_visible_match = true;
            if !metadata.enabled {
                continue;
            }
            let hidden = metadata.visibility == SkillVisibility::Hidden;
            if !policy.permits(id, hidden) {
                continue;
            }
            if !trust_admissible(scope, gate_ref, &metadata.source) {
                continue;
            }
            eligible.push(metadata);
        }
        prefer_global(&mut eligible, |m| m.source.workspace.is_none());
        match eligible.len() {
            0 if any_visible_match => Err(skill_error("skill is unavailable")),
            0 => Ok(None),
            1 => {
                // Recheck live workspace/gate/trust eligibility and accepted generation after
                // eligibility evaluation before pairing metadata with the generation.
                let recheck = {
                    let mut entries = Vec::new();
                    for source in &sources {
                        let Some(current) = source.entries.get(id) else {
                            continue;
                        };
                        if source_live_admissible(
                            scope,
                            &current.source,
                            source.live_gate.as_deref(),
                        ) && current.enabled
                            && policy.permits(id, current.visibility == SkillVisibility::Hidden)
                            && trust_admissible(scope, gate_ref, &current.source)
                        {
                            entries.push(current);
                        }
                    }
                    prefer_global(&mut entries, |m| m.source.workspace.is_none());
                    entries
                };
                if recheck.len() != 1
                    || recheck[0] != eligible[0]
                    || !self.availability_at_generation(captured_generation)
                {
                    return Err(skill_error("skill is unavailable"));
                }
                Ok(Some((captured_generation, (*eligible[0]).clone())))
            }
            _ => Err(skill_error("skill identifier is ambiguous")),
        }
    }

    /// Lazily loads one generation-bound `Meta` or `Body` artifact.
    ///
    /// Trust, scope, and generation are revalidated after the asynchronous provider returns, and
    /// any change discards the content and fails closed.
    ///
    /// Spec: SKC-API-02, SKC-ACC-03, SKC-ACC-06
    pub async fn load_resource(
        &self,
        scope: &Scope,
        id: &SkillId,
        resource: &SkillResourceKind,
    ) -> CoreResult<Option<SkillContent>> {
        let (enabled, captured_generation, sources, any_match) =
            self.matching_sources_snapshot(id);
        if !enabled {
            return Err(skill_error("skill is unavailable"));
        }
        let policy = resolve_scope_policy(scope)?;
        let gate = scope.service::<dyn SkillTrustGate>();
        let eligible = collect_eligible(&sources, id, scope, gate.as_deref(), &policy);
        if eligible.is_empty() {
            return if any_match {
                Err(skill_error("skill is unavailable"))
            } else {
                Ok(None)
            };
        }
        if eligible.len() > 1 {
            return Err(skill_error("skill identifier is ambiguous"));
        }
        if !self.availability_at_generation(captured_generation) {
            return Err(skill_error("skill is unavailable"));
        }
        let (metadata, provider) = eligible[0].clone();

        let loaded = provider.load(scope, &metadata, resource).await?;
        let (still_enabled, current_generation, current_sources, _) =
            self.matching_sources_snapshot(id);
        if !still_enabled || current_generation != captured_generation {
            return Err(skill_error("skill is unavailable"));
        }
        let Some(mut content) = loaded else {
            return Ok(None);
        };
        let current_policy = resolve_scope_policy(scope)?;
        let current_gate = scope.service::<dyn SkillTrustGate>();
        let current_eligible =
            collect_eligible(&current_sources, id, scope, current_gate.as_deref(), &current_policy);
        if current_eligible.len() != 1 {
            return if current_eligible.len() > 1 {
                Err(skill_error("skill identifier is ambiguous"))
            } else {
                Err(skill_error("skill is unavailable"))
            };
        }
        let (current_metadata, current_provider) = &current_eligible[0];
        if current_metadata != &metadata || !Arc::ptr_eq(current_provider, &provider) {
            return Err(skill_error("skill is unavailable"));
        }
        // Recheck the accepted generation after the final trust/scope eligibility evaluation so a
        // publication during that evaluation cannot release bytes from a retired snapshot.
        if !self.availability_at_generation(captured_generation) {
            return Err(skill_error("skill is unavailable"));
        }
        // The served version is always the entry's declaration version, never derived from bytes.
        content.version = metadata.version.clone();
        Ok(Some(content))
    }
}

fn resolve_scope_policy(scope: &Scope) -> CoreResult<SkillScopePolicy> {
    scope
        .get_inherited(&keys::SKILLS_SCOPE_POLICY)
        .map(|policy| policy.unwrap_or_default())
        .map_err(|_| skill_error("skill scope policy is invalid"))
}

fn source_live_admissible(
    scope: &Scope,
    source: &SkillSourceRef,
    live_gate: Option<&dyn SkillLiveGate>,
) -> bool {
    if let Some(workspace) = &source.workspace {
        let Ok(Some(meta)) = scope.get_inherited(&rcode_protocol::keys::SESSION_META) else {
            return false;
        };
        if meta.directory.as_ref() != Some(workspace) {
            return false;
        }
        return live_gate.map_or(false, |gate| gate.is_live(scope, source));
    }
    live_gate.map_or(true, |gate| gate.is_live(scope, source))
}

fn prefer_global<T>(entries: &mut Vec<T>, is_global: impl Fn(&T) -> bool) {
    if entries.iter().any(|entry| is_global(entry)) {
        entries.retain(|entry| is_global(entry));
    }
}

fn trust_admissible(
    scope: &Scope,
    gate: Option<&dyn SkillTrustGate>,
    source: &SkillSourceRef,
) -> bool {
    if let Some(gate) = gate {
        let state = gate.check(scope, source);
        if !source.trusted_origin {
            return false;
        }
        return matches!(state, Ok(SkillTrustState::Trusted));
    }
    source.trusted_origin
}

fn collect_eligible(
    sources: &[Arc<PublishedSource>],
    id: &SkillId,
    scope: &Scope,
    gate: Option<&dyn SkillTrustGate>,
    policy: &SkillScopePolicy,
) -> Vec<(SkillMetadata, Arc<dyn SkillContentProvider>)> {
    let mut eligible = Vec::new();
    for source in sources {
        let Some(metadata) = source.entries.get(id) else {
            continue;
        };
        if !source_live_admissible(
            scope,
            &metadata.source,
            source.live_gate.as_deref(),
        ) {
            continue;
        }
        if !metadata.enabled {
            continue;
        }
        let hidden = metadata.visibility == SkillVisibility::Hidden;
        if !policy.permits(id, hidden) {
            continue;
        }
        if !trust_admissible(scope, gate, &metadata.source) {
            continue;
        }
        eligible.push(((*metadata).clone(), Arc::clone(&source.provider)));
    }
    prefer_global(&mut eligible, |(m, _)| m.source.workspace.is_none());
    eligible
}

// ---------------------------------------------------------------------------
// Private canonical `{items, omitted}` character accounting (no public rendering API)
// ---------------------------------------------------------------------------

#[derive(Default)]
struct CharCounter {
    chars: usize,
}

impl CharCounter {
    fn new() -> Self {
        Self { chars: 0 }
    }

    fn push(&mut self, text: &str) {
        self.chars += text.chars().count();
    }

    fn push_json_string(&mut self, value: &str) {
        self.chars += 1;
        for ch in value.chars() {
            match ch {
                '"' | '\\' => self.chars += 2,
                '\u{0008}' | '\u{0009}' | '\u{000A}' | '\u{000C}' | '\u{000D}' => self.chars += 2,
                ch if (ch as u32) <= 0x1F => self.chars += 6,
                _ => self.chars += 1,
            }
        }
        self.chars += 1;
    }
}

fn count_string_array(counter: &mut CharCounter, values: &[String]) {
    for (index, value) in values.iter().enumerate() {
        if index > 0 {
            counter.push(",");
        }
        counter.push_json_string(value);
    }
}

fn count_item(counter: &mut CharCounter, item: &SkillMetadata) {
    counter.push("{\"id\":");
    counter.push_json_string(item.id.as_str());
    counter.push(",\"source_id\":");
    counter.push_json_string(item.source.source_id.as_str());
    counter.push(",\"version\":");
    counter.push_json_string(item.version.as_str());
    counter.push(",\"name\":");
    counter.push_json_string(&item.name);
    counter.push(",\"description\":");
    counter.push_json_string(&item.description);
    counter.push(",\"tags\":[");
    count_string_array(counter, &item.tags);
    counter.push("]");
    if let Some(when_to_use) = &item.when_to_use {
        counter.push(",\"when_to_use\":");
        counter.push_json_string(when_to_use);
    }
    if let Some(allowed_tools) = &item.allowed_tools {
        counter.push(",\"allowed_tools\":[");
        count_string_array(counter, allowed_tools);
        counter.push("]");
    }
    counter.push(",\"metadata\":{");
    for (index, (key, value)) in item.metadata.iter().enumerate() {
        if index > 0 {
            counter.push(",");
        }
        counter.push_json_string(key);
        counter.push(":");
        counter.push_json_string(value);
    }
    counter.push("},\"has_resources\":");
    counter.push(if item.has_resources { "true" } else { "false" });
    counter.push("}");
}

fn count_diagnostic(counter: &mut CharCounter, diagnostic: &SkillOmissionDiagnostic) {
    counter.push("{");
    let mut first = true;
    if let Some(id) = &diagnostic.id {
        counter.push("\"id\":");
        counter.push_json_string(id.as_str());
        first = false;
    }
    if let Some(source_id) = &diagnostic.source_id {
        if !first {
            counter.push(",");
        }
        counter.push("\"source_id\":");
        counter.push_json_string(source_id.as_str());
        first = false;
    }
    if !first {
        counter.push(",");
    }
    counter.push("\"reason\":");
    counter.push_json_string(diagnostic.reason.as_str());
    counter.push("}");
}

fn item_chars(item: &SkillMetadata) -> usize {
    let mut counter = CharCounter::new();
    count_item(&mut counter, item);
    counter.chars
}

fn diagnostic_chars(diagnostic: &SkillOmissionDiagnostic) -> usize {
    let mut counter = CharCounter::new();
    count_diagnostic(&mut counter, diagnostic);
    counter.chars
}

fn catalog_frame_chars() -> usize {
    let mut counter = CharCounter::new();
    counter.push("{\"items\":[");
    counter.push("],\"omitted\":[");
    counter.push("]}");
    counter.chars
}

fn catalog_len(
    items_count: usize,
    items_sum: usize,
    omitted_count: usize,
    omitted_sum: usize,
) -> Option<usize> {
    catalog_frame_chars()
        .checked_add(items_sum)?
        .checked_add(omitted_sum)?
        .checked_add(items_count.saturating_sub(1))?
        .checked_add(omitted_count.saturating_sub(1))
}

fn catalog_limit_error(effective_bound: usize) -> CoreError {
    CoreError::LimitExceeded {
        resource: "skills.catalog".to_string(),
        limit: effective_bound,
    }
}

fn sort_omitted(omitted: &mut [SkillOmissionDiagnostic]) {
    omitted.sort_by(|left, right| {
        (left.reason.as_str(), left.id.as_ref(), left.source_id.as_ref()).cmp(&(
            right.reason.as_str(),
            right.id.as_ref(),
            right.source_id.as_ref(),
        ))
    });
}

// ---------------------------------------------------------------------------
// SKC-API-03: Trust Gate Boundary
// ---------------------------------------------------------------------------

/// Live trust state evaluated by a narrow-only [`SkillTrustGate`].
///
/// Spec: SKC-API-03
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkillTrustState {
    Trusted,
    Untrusted,
    Revoked,
}

/// Synchronous, deterministic, zero-I/O trust decision boundary.
///
/// A gate may only deny or revoke; it can never upgrade `trusted_origin == false`.
///
/// Spec: SKC-API-03
pub trait SkillTrustGate: Send + Sync + 'static {
    fn check(&self, scope: &Scope, source: &SkillSourceRef) -> CoreResult<SkillTrustState>;
}

// ---------------------------------------------------------------------------
// SKC-API-04: Scoped Access Policy, Explicit Activation Service, & Keys
// ---------------------------------------------------------------------------

/// Monotonically narrowable scoped skill access policy.
///
/// Spec: SKC-API-04, SKC-ACC-05
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SkillScopePolicy {
    pub allowed_ids: Option<BTreeSet<SkillId>>,
    pub denied_ids: BTreeSet<SkillId>,
    pub allow_hidden_activation: bool,
}

impl SkillScopePolicy {
    /// Computes the monotonic intersection of this parent ceiling with a requested policy.
    pub fn narrow(&self, requested: &SkillScopePolicy) -> SkillScopePolicy {
        let allowed_ids = match (&self.allowed_ids, &requested.allowed_ids) {
            (None, None) => None,
            (None, Some(requested)) => Some(requested.clone()),
            (Some(parent), None) => Some(parent.clone()),
            (Some(parent), Some(requested)) => {
                Some(parent.intersection(requested).cloned().collect())
            }
        };
        let mut denied_ids = self.denied_ids.clone();
        denied_ids.extend(requested.denied_ids.iter().cloned());
        SkillScopePolicy {
            allowed_ids,
            denied_ids,
            allow_hidden_activation: self.allow_hidden_activation
                && requested.allow_hidden_activation,
        }
    }

    /// Checks denial, allowed-set membership, and hidden visibility requirements.
    pub fn permits(&self, id: &SkillId, hidden: bool) -> bool {
        if self.denied_ids.contains(id) {
            return false;
        }
        if let Some(allowed) = &self.allowed_ids {
            if !allowed.contains(id) {
                return false;
            }
        }
        !hidden || self.allow_hidden_activation
    }
}

/// Explicit origin of an activation request; discovery never activates.
///
/// Spec: SKC-API-04, SKC-INV-04
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SkillActivationOrigin {
    ExplicitUser,
    ExplicitTool,
    HostConfigured,
}

/// Provenance record pinned to the accepted catalog generation and entry version.
///
/// Spec: SKC-API-04, SKC-ACC-05
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillActivation {
    pub id: SkillId,
    pub source_id: SkillSourceId,
    pub version: SkillVersion,
    pub generation: u64,
    pub origin: SkillActivationOrigin,
    pub activated_at_ms: u64,
}

/// Immutable ordered snapshot of explicit activations keyed by [`SkillId`].
///
/// The owning activation service updates the identified target agent's local map through
/// `Scope::update_local`. Readers use only that agent's local map, treat absence as empty, and
/// never inherit another agent's activation records or authority.
///
/// Spec: SKC-API-04, SKC-ACC-05
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SkillActivations {
    entries: BTreeMap<SkillId, SkillActivation>,
}

impl SkillActivations {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, id: &SkillId) -> Option<&SkillActivation> {
        self.entries.get(id)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&SkillId, &SkillActivation)> {
        self.entries.iter()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns a new collection with `activation` recorded or replaced by its id.
    pub fn with_activated(&self, activation: SkillActivation) -> Self {
        let mut entries = self.entries.clone();
        entries.insert(activation.id.clone(), activation);
        Self { entries }
    }

    /// Returns a new collection without any activation for `id`.
    pub fn without(&self, id: &SkillId) -> Self {
        let mut entries = self.entries.clone();
        entries.remove(id);
        Self { entries }
    }
}

/// Explicit activation/revocation boundary owned and implemented by `rcode-skills`.
///
/// Both operations require an identified target agent scope with matching session and agent
/// context identities. Session permission inheritance does not share activation records.
/// Spec: SKC-API-04
pub trait SkillActivationService: Send + Sync + 'static {
    fn activate<'a>(
        &'a self,
        scope: &'a Scope,
        id: &'a SkillId,
        origin: SkillActivationOrigin,
    ) -> SkillFuture<'a, CoreResult<SkillActivation>>;

    fn revoke<'a>(
        &'a self,
        scope: &'a Scope,
        id: &'a SkillId,
        reason: SkillOmissionReason,
    ) -> SkillFuture<'a, CoreResult<Option<SkillActivation>>>;
}

/// Canonical typed scoped-state keys owned by the skills feature (`skills.*`).
pub mod keys {
    use super::{SkillActivations, SkillScopePolicy};
    use rcode_core::StateKey;
    use std::sync::Arc;

    /// Effective session skill permissions, inherited unchanged by trusted-session agents.
    pub const SKILLS_SCOPE_POLICY: StateKey<SkillScopePolicy> =
        StateKey::new("skills.scope_policy");

    /// Identified agent's local activation snapshot; readers must not use inherited lookup.
    pub const SKILLS_ACTIVATIONS: StateKey<Arc<SkillActivations>> =
        StateKey::new("skills.activations");
}

// ---------------------------------------------------------------------------
// SKC-API-05: Namespaced Events & Hooks (`skills.*`)
// ---------------------------------------------------------------------------

/// Metadata-only notification published after a source generation advances.
///
/// Spec: SKC-API-05
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillsCatalogUpdatedEvent {
    pub source_id: SkillSourceId,
    pub generation: u64,
    pub count: usize,
}

/// Explicit activation notification; carries no body text.
///
/// Spec: SKC-API-05
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillActivatedEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub activation: SkillActivation,
}

/// Activation/revocation clearing notification; carries no body text or raw paths.
///
/// Spec: SKC-API-05
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillRevokedEvent {
    pub session_id: Option<SessionId>,
    pub source_id: Option<SkillSourceId>,
    pub skill_id: Option<SkillId>,
    pub reason: SkillOmissionReason,
}

/// Gatekeeper payload passed to `skills.before_activate` only inside explicit activation.
///
/// Spec: SKC-API-05
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkillActivateHookPayload {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub metadata: SkillMetadata,
    pub origin: SkillActivationOrigin,
    pub deny_reason: Option<String>,
}

/// Canonical `skills.*` event topics.
///
/// Spec: SKC-API-05
pub mod topics {
    use super::{SkillActivatedEvent, SkillRevokedEvent, SkillsCatalogUpdatedEvent};
    use rcode_core::{DeliveryMode, EventTopic};

    pub const SKILLS_CATALOG_UPDATED: EventTopic<SkillsCatalogUpdatedEvent> =
        EventTopic::new("skills.catalog.updated", DeliveryMode::Broadcast);
    pub const SKILLS_ACTIVATED: EventTopic<SkillActivatedEvent> =
        EventTopic::new("skills.activated", DeliveryMode::Reliable);
    pub const SKILLS_REVOKED: EventTopic<SkillRevokedEvent> =
        EventTopic::new("skills.revoked", DeliveryMode::Reliable);
}

/// Canonical gatekeeper hook for explicit activation.
///
/// Spec: SKC-API-05
pub mod hooks {
    use super::SkillActivateHookPayload;
    use rcode_core::{HookErrorPolicy, HookKey};

    pub const SKILLS_BEFORE_ACTIVATE: HookKey<SkillActivateHookPayload> =
        HookKey::new("skills.before_activate", HookErrorPolicy::FailFast);
}
