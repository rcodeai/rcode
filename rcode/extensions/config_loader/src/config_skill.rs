//! Built-in configuration skill (`CFG-API-12`, `SKC-API-02..03`).
//!
//! The loader publishes one enabled, listed `config` skill from the trusted `config_loader`
//! extension source on the canonical root `SkillRegistry`. Metadata is static, the Markdown
//! guide is returned lazily from an embedded string, and the source imposes no catalog budget
//! restriction. No live settings, secrets, or permission grants are exposed.

use crate::NAMESPACE;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_skills_contract::{
    SkillContent, SkillContentProvider, SkillFuture, SkillId, SkillMetadata, SkillRegistration,
    SkillRegistry, SkillResourceKind, SkillSourceId, SkillSourceKind, SkillSourceRef,
    SkillVersion, SkillVisibility,
};
use serde::Serialize;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Stable skill identifier published by this extension (`CFG-API-12`).
pub(crate) const SKILL_ID: &str = "config";
/// Stable trusted extension skill source identifier (`CFG-API-12`).
pub(crate) const SOURCE_ID: &str = "config_loader";
/// Static declaration version; never derived from lazy guide bytes (`SKC-API-01`).
const SKILL_VERSION: &str = "2";
/// Lazy embedded Markdown guide served only for `SkillResourceKind::Body`.
pub(crate) const GUIDE: &str = include_str!("config_skill.md");

/// Retained registry/source handle for loader-lifetime ownership and explicit cleanup.
pub(crate) struct RegisteredSkillSource {
    registry: Arc<SkillRegistry>,
    registration: SkillRegistration,
}

impl RegisteredSkillSource {
    /// Unregisters the built-in source; safe to call once on shutdown or failed init cleanup.
    pub(crate) fn unregister(self) {
        if let Err(error) = self.registry.unregister_source(&self.registration) {
            tracing::warn!(
                error = %error.diagnostic(),
                "built-in configuration skill source unregistration failed"
            );
        }
    }
}

fn unavailable_error() -> CoreError {
    CoreError::External {
        extension: NAMESPACE.to_string(),
        message: "built-in configuration skill is unavailable".to_string(),
    }
}

fn builtin_metadata() -> CoreResult<SkillMetadata> {
    Ok(SkillMetadata {
        id: SkillId::new(SKILL_ID).map_err(|_| unavailable_error())?,
        source: SkillSourceRef {
            source_id: SkillSourceId::new(SOURCE_ID).map_err(|_| unavailable_error())?,
            kind: SkillSourceKind::Extension,
            trusted_origin: true,
            origin_label: None,
            workspace: None,
        },
        version: SkillVersion::new(SKILL_VERSION).map_err(|_| unavailable_error())?,
        name: "Configure rcode".to_string(),
        description: "Discover, read guides for, inspect, edit, and validate rcode settings through config:// routes and scoped /config; virtual changes stay temporary in GlobalTemp or project Temp until explicitly saved."
            .to_string(),
        tags: vec!["config".to_string(), "settings".to_string()],
        when_to_use: Some(
            "When discovering configuration keys, reading owner guides or safe global/workspace values, staging GlobalTemp or project Temp changes via config:// or /config --target, or choosing the matching global or targeted project save."
                .to_string(),
        ),
        allowed_tools: None,
        metadata: BTreeMap::new(),
        has_resources: false,
        enabled: true,
        visibility: SkillVisibility::Listed,
    })
}

/// Deterministic `meta.json` shape matching the standard `skill://skills/<id>/meta.json` fields.
#[derive(Serialize)]
struct MetadataJson<'a> {
    id: &'a str,
    source_id: &'a str,
    source_kind: &'static str,
    trusted_origin: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    origin_label: Option<&'a str>,
    version: &'a str,
    name: &'a str,
    description: &'a str,
    tags: &'a [String],
    #[serde(skip_serializing_if = "Option::is_none")]
    when_to_use: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    allowed_tools: Option<&'a [String]>,
    metadata: &'a BTreeMap<String, String>,
    has_resources: bool,
    enabled: bool,
    visibility: &'static str,
}

fn render_metadata(metadata: &SkillMetadata) -> CoreResult<String> {
    let source_kind = match metadata.source.kind {
        SkillSourceKind::Inline => "inline",
        SkillSourceKind::Extension => "extension",
    };
    let visibility = match metadata.visibility {
        SkillVisibility::Listed => "listed",
        SkillVisibility::Hidden => "hidden",
    };
    let rendered = MetadataJson {
        id: metadata.id.as_str(),
        source_id: metadata.source.source_id.as_str(),
        source_kind,
        trusted_origin: metadata.source.trusted_origin,
        origin_label: metadata.source.origin_label.as_deref(),
        version: metadata.version.as_str(),
        name: &metadata.name,
        description: &metadata.description,
        tags: &metadata.tags,
        when_to_use: metadata.when_to_use.as_deref(),
        allowed_tools: metadata.allowed_tools.as_deref(),
        metadata: &metadata.metadata,
        has_resources: metadata.has_resources,
        enabled: metadata.enabled,
        visibility,
    };
    serde_json::to_string(&rendered).map_err(|_| unavailable_error())
}

struct ConfigSkillProvider;

impl SkillContentProvider for ConfigSkillProvider {
    fn load<'a>(
        &'a self,
        scope: &'a Scope,
        entry: &'a SkillMetadata,
        resource: &'a SkillResourceKind,
    ) -> SkillFuture<'a, CoreResult<Option<SkillContent>>> {
        Box::pin(async move {
            if scope.cancellation().is_cancelled() {
                return Err(CoreError::Cancelled);
            }
            if entry.id.as_str() != SKILL_ID || entry.source.source_id.as_str() != SOURCE_ID {
                return Ok(None);
            }
            let (text, media_type) = match resource {
                SkillResourceKind::Meta => (render_metadata(entry)?, "application/json"),
                SkillResourceKind::Body => (GUIDE.to_string(), "text/markdown"),
            };
            Ok(Some(SkillContent {
                text,
                version: entry.version.clone(),
                media_type,
            }))
        })
    }
}

/// Registers and publishes the built-in configuration skill on the canonical root registry.
///
/// No catalog budget restriction is applied (`usize::MAX`), and a conflicting skill identifier
/// from another source is left to the registry's normal ambiguity handling.
pub(crate) fn register(scope: &Scope) -> CoreResult<RegisteredSkillSource> {
    let registry = scope.get_or_init_service(|| Arc::new(SkillRegistry::new()));
    let entry = builtin_metadata()?;
    let source_id = SkillSourceId::new(SOURCE_ID).map_err(|_| unavailable_error())?;
    let registration = registry.register_source(source_id)?;
    let provider: Arc<dyn SkillContentProvider> = Arc::new(ConfigSkillProvider);
    if let Err(error) = registry.replace_source(&registration, 1, vec![entry], usize::MAX, provider) {
        let _ = registry.unregister_source(&registration);
        return Err(error);
    }
    Ok(RegisteredSkillSource {
        registry,
        registration,
    })
}
