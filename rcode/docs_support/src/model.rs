//! Deterministic JSON schema emitted by `cargo rcode-docs` (`DOC-API-01`, `DOC-INV-01`).

use serde::{Deserialize, Serialize};

/// Top-level reference bundle consumed by VitePress theme components.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferenceDoc {
    pub schema_version: u32,
    pub sections: Vec<ConfigSectionDoc>,
    pub restart_fields: Vec<RestartFieldDoc>,
    pub preset_defaults: Vec<PresetDefaultDoc>,
    pub extensions: Vec<ExtensionDoc>,
    pub commands: Vec<CommandDoc>,
    pub status_placeholders: Vec<StatusPlaceholderDoc>,
    pub guide_sources: Vec<GuideSourceDoc>,
    pub public_tools: Vec<String>,
    pub public_virtual_prefixes: Vec<String>,
    pub operation_message_kinds: Vec<OperationMessageKindDoc>,
}

/// Documentation bundle for one configuration table / namespace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigSectionDoc {
    pub name: String,
    pub owner: String,
    pub extension_dir: Option<String>,
    pub validator_id: Option<String>,
    pub section_absent: Option<String>,
    pub section_null: Option<String>,
    pub partial_section: Option<String>,
    pub unknown_fields: Option<String>,
    pub fields: Vec<ConfigFieldDoc>,
    pub protected_paths: Vec<ProtectedPathDoc>,
}

/// Documentation entry for one configuration field or nested member.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigFieldDoc {
    pub path: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rust_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub syntax: Option<String>,
    pub input_syntax: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub enum_values: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub default: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effective: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub apply: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restart_comparator: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub absent_policy: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub null_policy: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub disclosure: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sensitivity: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub protected: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub hidden: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub doc: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub presentation_description: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub children: Vec<ConfigFieldDoc>,
}

/// Summary row for fields requiring process restart on semantic change.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestartFieldDoc {
    pub path: String,
    pub section: String,
    pub comparator_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// Default override declared by a preset via `PresetDefaults`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresetDefaultDoc {
    pub preset: String,
    pub section: String,
    pub key: String,
    pub value: String,
}

/// Official workspace extension manifest summary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtensionDoc {
    pub dir: String,
    pub package: String,
    pub description: String,
    pub auto_discoverable: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub features: Vec<String>,
}

/// Shared slash command metadata collected from `CommandRegistry`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandDoc {
    pub name: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    pub summary: String,
    pub usage: String,
    pub history: String,
    pub echo: bool,
}

/// Registered public status-variable declaration from `StatusBarRegistry`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusPlaceholderDoc {
    pub key: String,
    pub description: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub demands: Vec<String>,
}

/// Public guide-source metadata declared on one verified presentation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GuideSourceDoc {
    pub path: String,
    pub sources: Vec<String>,
}

/// Public protected-path inventory entry (name only, never values).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtectedPathDoc {
    pub path: String,
    pub subtree: bool,
}

/// Constant entry in `rcode_protocol::operation_message_kinds`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationMessageKindDoc {
    pub constant: String,
    pub kind: String,
}
