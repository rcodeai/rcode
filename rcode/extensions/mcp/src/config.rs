//! `[mcp]` validated configuration, redacting `Debug`, and CQC declarations/presentations
//! (`MCP-API-01`, `MCP-ACC-02`, `CQC-API-01/02`, `CTR-API-05`).

use rcode_config_contract::{
    ApplyTiming, BindingRegistry, Candidate, ConfigPresentationPayload, DeclaredInputs, Disclosure,
    DisclosurePolicy, FactDeclaration, FactKey, FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath,
    FieldScope, InputDeclaration, InputSyntax, IntegerSyntax, MapKeyCompletion, MapKeySyntax, MapSyntax,
    MemberScalar, MemberSelection, MemberValue, ObjectFieldSyntax, ObjectSyntax, OneOfSyntax,
    OwnerDeclaration, OwnerRegistration, PartialSection, PersistenceSensitivity,
    PresentationBatch, PresentationDeclaration, PresentationKey, PresentationRow, SafeDisplayValue,
    SectionAbsent, SectionNull, UnknownFields, CONFIG_CONTRACT_PRESENTATION,
};
use rcode_core::{
    ConfigDiagnostic, ConfigDocument, ConfigResolutionContext, ConfigValueErrorKind, CoreError,
    CoreResult, CountResolver, DurationResolver, DurationUnit, HookOutcome, PathExpansion,
    PathResolver, Scope, HOOK_CONFIG_VALIDATE,
};
use rcode_protocol::{DataRoot, DeferredToolMode};
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

pub const CONFIG_SECTION: &str = "mcp";
const OWNER: &str = "mcp";
const VALIDATOR_ID: &str = "mcp.validate";

const DEFAULT_INDEX_MAX_CHARS: usize = 16_384;
const DEFAULT_MAX_DETAIL_CHARS: usize = 32_768;
const DEFAULT_INDEX_PAGE_SIZE: usize = 64;
const MIN_BUDGET_CHARS: usize = 1_024;
const MAX_BUDGET_CHARS: usize = 1_048_576;
const DEFAULT_TIMEOUT_MS: u64 = 120_000;
const MIN_TIMEOUT_MS: u64 = 50;

const SERVERS_FIELD: FieldKey = FieldKey::new("servers");
const INDEX_MAX_CHARS_FIELD: FieldKey = FieldKey::new("index_max_chars");
const MAX_DETAIL_CHARS_FIELD: FieldKey = FieldKey::new("max_detail_chars");
const INDEX_PAGE_SIZE_FIELD: FieldKey = FieldKey::new("index_page_size");
const TOOL_MODE_FIELD: FieldKey = FieldKey::new("tool_mode");
const ALWAYS_SHOW_SCHEMA_FIELD: FieldKey = FieldKey::new("always_show_schema");

const SERVERS_PATH: FieldPath = FieldPath::new(&["mcp", "servers"]);
const INDEX_MAX_CHARS_PATH: FieldPath = FieldPath::new(&["mcp", "index_max_chars"]);
const MAX_DETAIL_CHARS_PATH: FieldPath = FieldPath::new(&["mcp", "max_detail_chars"]);
const INDEX_PAGE_SIZE_PATH: FieldPath = FieldPath::new(&["mcp", "index_page_size"]);
const TOOL_MODE_PATH: FieldPath = FieldPath::new(&["mcp", "tool_mode"]);
const ALWAYS_SHOW_SCHEMA_PATH: FieldPath = FieldPath::new(&["mcp", "always_show_schema"]);

const SERVERS_KEY: PresentationKey = PresentationKey::new("mcp.servers", SERVERS_PATH);
const INDEX_MAX_CHARS_KEY: PresentationKey =
    PresentationKey::new("mcp.index_max_chars", INDEX_MAX_CHARS_PATH);
const MAX_DETAIL_CHARS_KEY: PresentationKey =
    PresentationKey::new("mcp.max_detail_chars", MAX_DETAIL_CHARS_PATH);
const INDEX_PAGE_SIZE_KEY: PresentationKey =
    PresentationKey::new("mcp.index_page_size", INDEX_PAGE_SIZE_PATH);
const TOOL_MODE_KEY: PresentationKey = PresentationKey::new("mcp.tool_mode", TOOL_MODE_PATH);
const ALWAYS_SHOW_SCHEMA_KEY: PresentationKey =
    PresentationKey::new("mcp.always_show_schema", ALWAYS_SHOW_SCHEMA_PATH);

static MCP_DEFAULT: FactKey<McpConfig> = FactKey::new("mcp.default");
static MCP_VALUE: FactKey<McpConfig> = FactKey::new("mcp.value");

// Spec: MCP-API-01
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct McpServerId(String);

impl McpServerId {
    pub fn parse(raw: &str) -> Result<Self, ()> {
        let bytes = raw.as_bytes();
        if bytes.is_empty() || bytes.len() > 64 {
            return Err(());
        }
        let first_ok = bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit();
        if !first_ok {
            return Err(());
        }
        let rest_ok = bytes[1..]
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_' || *byte == b'-');
        if !rest_ok {
            return Err(());
        }
        Ok(Self(raw.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for McpServerId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

// Spec: MCP-API-01
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ToolPolicy {
    #[default]
    Allow,
    Ask,
    Deny,
}

// Spec: MCP-API-01, MCP-API-02
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum McpProtocolVersion {
    V2025_11_25,
    #[default]
    V2026_07_28,
}

impl McpProtocolVersion {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::V2025_11_25 => "2025-11-25",
            Self::V2026_07_28 => "2026-07-28",
        }
    }
}

// Spec: MCP-API-01
#[derive(Clone, PartialEq, Eq)]
pub enum McpAuthConfig {
    Bearer { vault_name: String },
    Header { vault_name: String, header: String, prefix: String },
}

impl McpAuthConfig {
    pub fn vault_name(&self) -> &str {
        match self {
            Self::Bearer { vault_name } | Self::Header { vault_name, .. } => vault_name,
        }
    }

    pub fn kind_str(&self) -> &'static str {
        match self {
            Self::Bearer { .. } => "bearer",
            Self::Header { .. } => "header",
        }
    }
}

impl fmt::Debug for McpAuthConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("McpAuthConfig")
            .field("kind", &self.kind_str())
            .field("value", &"<redacted>")
            .finish()
    }
}

// Spec: MCP-API-01
#[derive(Clone, PartialEq, Eq)]
pub enum McpServerTransport {
    Stdio {
        command: String,
        args: Vec<String>,
        cwd: Option<PathBuf>,
        env: BTreeMap<String, String>,
    },
    StreamableHttp {
        url: String,
        headers: BTreeMap<String, String>,
        auth: Option<McpAuthConfig>,
    },
}

impl fmt::Debug for McpServerTransport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stdio { command, args, cwd, env } => {
                let redacted_env: BTreeMap<&str, &'static str> =
                    env.keys().map(|key| (key.as_str(), "<redacted>")).collect();
                formatter
                    .debug_struct("Stdio")
                    .field("command", command)
                    .field("args", &format_args!("<redacted {} args>", args.len()))
                    .field("cwd", cwd)
                    .field("env", &redacted_env)
                    .finish()
            }
            Self::StreamableHttp { url, headers, auth } => {
                let redacted_headers: BTreeMap<&str, &'static str> =
                    headers.keys().map(|key| (key.as_str(), "<redacted>")).collect();
                formatter
                    .debug_struct("StreamableHttp")
                    .field("url", &url_origin_without_query(url))
                    .field("headers", &redacted_headers)
                    .field("auth", &auth.as_ref().map(|_| "<redacted auth>"))
                    .finish()
            }
        }
    }
}

// Spec: MCP-API-01
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum InstructionMode {
    #[default]
    Disabled,
    Server,
    Custom,
}

impl InstructionMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Server => "server",
            Self::Custom => "custom",
        }
    }
}

// Spec: MCP-API-01
#[derive(Clone, PartialEq, Eq)]
pub struct McpServerConfig {
    pub transport: McpServerTransport,
    pub tool_policy: ToolPolicy,
    pub tool_mode: Option<DeferredToolMode>,
    pub timeout_ms: u64,
    pub protocol_version: McpProtocolVersion,
    pub instructions: InstructionMode,
    pub custom_instructions: Option<String>,
}

impl McpServerConfig {
    pub fn effective_tool_mode(&self, global: DeferredToolMode) -> DeferredToolMode {
        self.tool_mode.unwrap_or(global)
    }

    pub fn identity_digest(&self, id: &McpServerId) -> String {
        crate::state::identity_digest(id, self)
    }
}

impl fmt::Debug for McpServerConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("McpServerConfig")
            .field("transport", &self.transport)
            .field("tool_policy", &self.tool_policy)
            .field("tool_mode", &self.tool_mode)
            .field("timeout_ms", &self.timeout_ms)
            .field("protocol_version", &self.protocol_version)
            .field("instructions", &self.instructions)
            .field("custom_instructions", &self.custom_instructions.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

// Spec: MCP-API-01
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct McpConfig {
    pub index_max_chars: usize,
    pub max_detail_chars: usize,
    pub index_page_size: usize,
    pub tool_mode: DeferredToolMode,
    pub always_show_schema: bool,
    pub servers: BTreeMap<McpServerId, McpServerConfig>,
}

impl Default for McpConfig {
    fn default() -> Self {
        Self {
            index_max_chars: DEFAULT_INDEX_MAX_CHARS,
            max_detail_chars: DEFAULT_MAX_DETAIL_CHARS,
            index_page_size: DEFAULT_INDEX_PAGE_SIZE,
            tool_mode: DeferredToolMode::Auto,
            always_show_schema: false,
            servers: BTreeMap::new(),
        }
    }
}

fn url_origin_without_query(url: &str) -> String {
    let base = match url.find(['?', '#']) {
        Some(index) => &url[..index],
        None => url,
    };
    base.to_string()
}

fn diagnostic(field: &'static str, code: &'static str, guidance: &'static str) -> ConfigDiagnostic {
    ConfigDiagnostic::new(OWNER, field, code, guidance)
}

pub(crate) fn clone_context(context: &ConfigResolutionContext) -> ConfigResolutionContext {
    ConfigResolutionContext::new(context.home_dir().map(Path::to_path_buf))
}

fn normalize_lexically(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            Component::RootDir => normalized.push(Component::RootDir.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                let _ = normalized.pop();
            }
            Component::Normal(segment) => normalized.push(segment),
        }
    }
    normalized
}

fn valid_nul_free_text(value: &Value) -> Option<&str> {
    let text = value.as_str()?;
    if text.is_empty() || text.contains('\0') {
        None
    } else {
        Some(text)
    }
}

fn parse_tool_mode(raw: &Value, field: &'static str) -> Result<DeferredToolMode, ConfigDiagnostic> {
    match raw.as_str() {
        Some("auto") => Ok(DeferredToolMode::Auto),
        Some("dynamic") => Ok(DeferredToolMode::Dynamic),
        Some("native") => Ok(DeferredToolMode::Native),
        Some("native_if_support") => Ok(DeferredToolMode::NativeIfSupport),
        _ => Err(diagnostic(
            field,
            "invalid_tool_mode",
            "use auto, dynamic, native, or native_if_support",
        )),
    }
}

fn budget_guidance(kind: ConfigValueErrorKind) -> &'static str {
    match kind {
        ConfigValueErrorKind::InvalidType => {
            "use a nonnegative character count or an exact count string such as 16.384k"
        }
        ConfigValueErrorKind::InvalidSyntax => {
            "use a decimal count string with one base-1000 unit such as 16.384k"
        }
        ConfigValueErrorKind::UnsupportedUnit => "use k, m, g, or t suffixes",
        ConfigValueErrorKind::InvalidValue => "use a nonnegative character count",
        ConfigValueErrorKind::MissingHome => "use a nonnegative character count",
        ConfigValueErrorKind::Overflow | ConfigValueErrorKind::InexactConversion => {
            "use an exact integer character count"
        }
    }
}

fn parse_budget(
    section: &serde_json::Map<String, Value>,
    field: &'static str,
    default: usize,
) -> Result<usize, ConfigDiagnostic> {
    let Some(raw) = section.get(field) else {
        return Ok(default);
    };
    let value = CountResolver::new()
        .resolve_usize(raw, field)
        .map_err(|error| diagnostic(field, error.kind().code(), budget_guidance(error.kind())))?;
    if !(MIN_BUDGET_CHARS..=MAX_BUDGET_CHARS).contains(&value) {
        return Err(diagnostic(
            field,
            "out_of_range",
            "use a character count between 1024 and 1048576",
        ));
    }
    Ok(value)
}

fn parse_page_size(section: &serde_json::Map<String, Value>) -> Result<usize, ConfigDiagnostic> {
    let Some(raw) = section.get("index_page_size") else {
        return Ok(DEFAULT_INDEX_PAGE_SIZE);
    };
    let Some(value) = raw.as_u64() else {
        return Err(diagnostic("index_page_size", "type", "use an integer between 1 and 256"));
    };
    if !(1..=256).contains(&value) {
        return Err(diagnostic("index_page_size", "out_of_range", "use an integer between 1 and 256"));
    }
    Ok(value as usize)
}

fn valid_header_name(name: &str) -> bool {
    !name.is_empty()
        && name.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'!' | b'#' | b'$' | b'%' | b'&' | b'\'' | b'*' | b'+' | b'-' | b'.'
                        | b'^' | b'_' | b'`' | b'|' | b'~'
                )
        })
}

fn header_value_safe(value: &str) -> bool {
    value.bytes().all(|byte| (0x20..=0x7e).contains(&byte))
}

fn blocked_static_header(lower: &str) -> bool {
    matches!(
        lower,
        "authorization"
            | "host"
            | "connection"
            | "content-length"
            | "transfer-encoding"
            | "mcp-session-id"
            | "mcp-protocol-version"
            | "mcp-method"
            | "mcp-name"
    )
}

fn blocked_auth_header(lower: &str) -> bool {
    matches!(
        lower,
        "host" | "content-length" | "mcp-session-id" | "mcp-protocol-version" | "mcp-method" | "mcp-name"
    )
}

fn parse_http_url(raw: &Value) -> Result<String, ConfigDiagnostic> {
    let Some(url) = valid_nul_free_text(raw) else {
        return Err(diagnostic("servers.url", "invalid_url", "use a nonempty URL string without NUL"));
    };
    if url.chars().any(|ch| ch.is_whitespace() || ch.is_control()) {
        return Err(diagnostic("servers.url", "invalid_url", "use an absolute HTTP or HTTPS URL without whitespace"));
    }
    let Some((scheme, rest)) = url.split_once("://") else {
        return Err(diagnostic("servers.url", "invalid_url", "use an absolute http:// or https:// URL"));
    };
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    if authority.is_empty() || authority.contains('@') {
        return Err(diagnostic("servers.url", "userinfo_rejected", "do not put userinfo credentials in the MCP URL"));
    }
    let host = if let Some(stripped) = authority.strip_prefix('[') {
        let Some(end) = stripped.find(']') else {
            return Err(diagnostic("servers.url", "invalid_url", "close the IPv6 bracket in the MCP URL host"));
        };
        let tail = &stripped[end + 1..];
        if !tail.is_empty() && !tail.starts_with(':') {
            return Err(diagnostic("servers.url", "invalid_url", "use a valid port after the IPv6 host"));
        }
        &stripped[..end]
    } else {
        let host = authority.split(':').next().unwrap_or("");
        if let Some(port) = authority.strip_prefix(host).and_then(|s| s.strip_prefix(':')) {
            if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
                return Err(diagnostic("servers.url", "invalid_url", "use a numeric TCP port"));
            }
        }
        host
    };
    if host.is_empty() {
        return Err(diagnostic("servers.url", "invalid_url", "include a host in the MCP URL"));
    }
    match scheme {
        "https" => Ok(url.to_string()),
        "http"
            if host == "localhost" || host == "127.0.0.1" || host == "::1" =>
        {
            Ok(url.to_string())
        }
        "http" => Err(diagnostic(
            "servers.url",
            "non_loopback_http",
            "use https:// for remote MCP servers, or http:// only on localhost, 127.0.0.1, or ::1",
        )),
        _ => Err(diagnostic("servers.url", "unsupported_scheme", "use an http:// or https:// URL scheme")),
    }
}

fn parse_env(raw: &Value) -> Result<BTreeMap<String, String>, ConfigDiagnostic> {
    let Some(object) = raw.as_object() else {
        return Err(diagnostic("servers.env", "type", "use a table of environment variable names to strings"));
    };
    let mut env = BTreeMap::new();
    for (key, value) in object {
        let valid_key = !key.is_empty()
            && (key.as_bytes()[0].is_ascii_uppercase() || key.as_bytes()[0].is_ascii_lowercase() || key.as_bytes()[0] == b'_')
            && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_');
        if !valid_key {
            return Err(diagnostic(
                "servers.env",
                "invalid_env_key",
                "use environment variable names matching [A-Za-z_][A-Za-z0-9_]*",
            ));
        }
        let Some(text) = value.as_str() else {
            return Err(diagnostic("servers.env", "type", "use string values for environment variables"));
        };
        if text.contains('\0') {
            return Err(diagnostic("servers.env", "nul_rejected", "environment values must not contain NUL characters"));
        }
        env.insert(key.clone(), text.to_string());
    }
    Ok(env)
}

fn parse_cwd(
    raw: &Value,
    context: &ConfigResolutionContext,
    data_root: Option<&DataRoot>,
    enforce_data_root: bool,
    project_base: Option<&Path>,
) -> Result<PathBuf, ConfigDiagnostic> {
    let Some(text) = valid_nul_free_text(raw) else {
        return Err(diagnostic("servers.cwd", "invalid_path", "use a nonempty cwd path string without NUL"));
    };
    if text.starts_with('~')
        && !(text == "~"
            || text.starts_with("~/")
            || (cfg!(windows) && text.starts_with("~\\")))
    {
        return Err(diagnostic("servers.cwd", "invalid_path", "use an absolute path, leading ~ path, or DataRoot-relative path"));
    }
    let resolved = PathResolver::new(PathExpansion::ExpandHome)
        .resolve(raw, "cwd", context)
        .map_err(|error| diagnostic("servers.cwd", error.kind().code(), "use a valid cwd path with configured home for ~"))?;
    if resolved.is_relative() {
        if let Some(base) = project_base {
            return Ok(normalize_lexically(&base.join(resolved)));
        }
        if let Some(root) = data_root {
            return Ok(normalize_lexically(&root.path().join(resolved)));
        }
        if enforce_data_root {
            return Err(diagnostic(
                "servers.cwd",
                "data_root_missing",
                "use an absolute cwd path or ensure DataRoot is registered before startup",
            ));
        }
    }
    Ok(normalize_lexically(&resolved))
}

fn parse_auth(
    raw: &Value,
    headers: &BTreeMap<String, String>,
) -> Result<Option<McpAuthConfig>, ConfigDiagnostic> {
    if raw.is_null() {
        return Err(diagnostic("servers.auth", "null_rejected", "omit auth or use an auth table"));
    }
    let Some(object) = raw.as_object() else {
        return Err(diagnostic("servers.auth", "type", "use an auth table with kind and vault_name"));
    };
    for key in object.keys() {
        if !matches!(key.as_str(), "kind" | "vault_name" | "header" | "prefix") {
            return Err(diagnostic("servers.auth", "unknown_field", "use only kind, vault_name, header, and prefix in auth"));
        }
    }
    let Some(kind) = object.get("kind").and_then(Value::as_str) else {
        return Err(diagnostic("servers.auth", "missing_kind", "set auth kind to bearer or header"));
    };
    let vault_name = object
        .get("vault_name")
        .and_then(valid_nul_free_text)
        .ok_or_else(|| diagnostic("servers.auth", "invalid_vault_name", "set a valid Vault entry name for vault_name"))?;
    if rcode_vault_contract::VaultKey::new("mcp", vault_name).is_err() {
        return Err(diagnostic(
            "servers.auth",
            "invalid_vault_name",
            "use a Vault name of ASCII letters, digits, dot, underscore, or hyphen up to 128 bytes",
        ));
    }
    match kind {
        "bearer" => {
            if object.contains_key("header") || object.contains_key("prefix") {
                return Err(diagnostic("servers.auth", "cross_auth_field", "bearer auth accepts only kind and vault_name"));
            }
            Ok(Some(McpAuthConfig::Bearer { vault_name: vault_name.to_string() }))
        }
        "header" => {
            let header = object
                .get("header")
                .and_then(valid_nul_free_text)
                .ok_or_else(|| diagnostic("servers.auth", "missing_header", "set the HTTP header name to receive the Vault secret"))?;
            let lower_header = header.to_ascii_lowercase();
            if !valid_header_name(header)
                || blocked_auth_header(&lower_header)
                || headers.keys().any(|existing| existing.eq_ignore_ascii_case(header))
            {
                return Err(diagnostic(
                    "servers.auth",
                    "invalid_auth_header",
                    "choose a valid custom header name not present in headers, Host, Content-Length, or MCP protocol headers",
                ));
            }
            let prefix = match object.get("prefix") {
                None => String::new(),
                Some(value) => {
                    let Some(text) = value.as_str() else {
                        return Err(diagnostic("servers.auth", "type", "use a string for auth prefix"));
                    };
                    if text.contains('\0') || !header_value_safe(text) {
                        return Err(diagnostic("servers.auth", "invalid_prefix", "use a header-safe ASCII prefix without control characters"));
                    }
                    text.to_string()
                }
            };
            Ok(Some(McpAuthConfig::Header {
                vault_name: vault_name.to_string(),
                header: header.to_string(),
                prefix,
            }))
        }
        _ => Err(diagnostic("servers.auth", "invalid_kind", "use bearer or header for auth kind")),
    }
}

fn parse_server(
    raw: &Value,
    context: &ConfigResolutionContext,
    data_root: Option<&DataRoot>,
    enforce_data_root: bool,
    project_base: Option<&Path>,
) -> Result<McpServerConfig, ConfigDiagnostic> {
    let Some(object) = raw.as_object() else {
        return Err(diagnostic("servers", "type", "use a table for each MCP server entry"));
    };
    for key in object.keys() {
        if !matches!(
            key.as_str(),
            "transport"
                | "tool_policy"
                | "tool_mode"
                | "timeout_ms"
                | "protocol_version"
                | "instructions"
                | "custom_instructions"
                | "command"
                | "args"
                | "cwd"
                | "env"
                | "url"
                | "headers"
                | "auth"
        ) {
            return Err(diagnostic(
                "servers",
                "unknown_field",
                "remove unsupported or enabled keys; server entries do not accept an enabled flag",
            ));
        }
    }
    let Some(transport_tag) = object.get("transport").and_then(Value::as_str) else {
        return Err(diagnostic("servers.transport", "missing_transport", "set transport to stdio or streamable_http"));
    };
    let tool_policy = match object.get("tool_policy") {
        None => ToolPolicy::Allow,
        Some(value) => match value.as_str() {
            Some("allow") => ToolPolicy::Allow,
            Some("ask") => ToolPolicy::Ask,
            Some("deny") => ToolPolicy::Deny,
            _ => return Err(diagnostic("servers.tool_policy", "invalid_policy", "use allow, ask, or deny")),
        },
    };
    let tool_mode = match object.get("tool_mode") {
        None => None,
        Some(raw) => Some(parse_tool_mode(raw, "servers.tool_mode")?),
    };
    let timeout_ms = match object.get("timeout_ms") {
        None => DEFAULT_TIMEOUT_MS,
        Some(raw) => DurationResolver::new(DurationUnit::Milliseconds)
            .resolve(raw, "timeout_ms")
            .map_err(|error| diagnostic("servers.timeout_ms", error.kind().code(), "use a duration of at least 50ms such as 120000 or \"2m\""))?,
    };
    if timeout_ms < MIN_TIMEOUT_MS {
        return Err(diagnostic("servers.timeout_ms", "out_of_range", "use a timeout_ms of at least 50 milliseconds"));
    }
    let protocol_version = match object.get("protocol_version") {
        None => McpProtocolVersion::default(),
        Some(value) => match value.as_str() {
            Some("2025-11-25") => McpProtocolVersion::V2025_11_25,
            Some("2026-07-28") => McpProtocolVersion::V2026_07_28,
            _ => return Err(diagnostic("servers.protocol_version", "unsupported_version", "use 2025-11-25 or 2026-07-28")),
        },
    };

    let instructions = match object.get("instructions") {
        None => InstructionMode::default(),
        Some(value) => match value.as_str() {
            Some("disabled") => InstructionMode::Disabled,
            Some("server") => InstructionMode::Server,
            Some("custom") => InstructionMode::Custom,
            _ => return Err(diagnostic("servers.instructions", "invalid_instructions", "use disabled, server, or custom")),
        },
    };
    let custom_instructions = match instructions {
        InstructionMode::Custom => {
            let Some(text) = object.get("custom_instructions").and_then(Value::as_str) else {
                return Err(diagnostic("servers.custom_instructions", "missing_custom_instructions", "custom instructions mode requires a nonblank custom_instructions string"));
            };
            if text.trim().is_empty() || text.contains('\0') {
                return Err(diagnostic("servers.custom_instructions", "invalid_custom_instructions", "custom_instructions must be a nonblank string without NUL characters"));
            }
            Some(text.to_string())
        }
        InstructionMode::Disabled | InstructionMode::Server => {
            if object.contains_key("custom_instructions") {
                return Err(diagnostic("servers.custom_instructions", "unexpected_custom_instructions", "custom_instructions is accepted only when instructions is custom"));
            }
            None
        }
    };

    let transport = match transport_tag {
        "stdio" => {
            if object.contains_key("url") || object.contains_key("headers") || object.contains_key("auth") {
                return Err(diagnostic("servers", "cross_transport_field", "stdio entries do not accept url, headers, or auth"));
            }
            let command = object
                .get("command")
                .and_then(valid_nul_free_text)
                .ok_or_else(|| diagnostic("servers.command", "missing_command", "set a direct executable command string for stdio servers"))?
                .to_string();
            let args = match object.get("args") {
                None => Vec::new(),
                Some(value) => {
                    let Some(items) = value.as_array() else {
                        return Err(diagnostic("servers.args", "type", "use an array of argument strings"));
                    };
                    let mut args = Vec::with_capacity(items.len());
                    for item in items {
                        let Some(text) = item.as_str() else {
                            return Err(diagnostic("servers.args", "type", "use string elements in args"));
                        };
                        if text.contains('\0') {
                            return Err(diagnostic("servers.args", "nul_rejected", "args elements must not contain NUL characters"));
                        }
                        args.push(text.to_string());
                    }
                    args
                }
            };
            let cwd = match object.get("cwd") {
                None => project_base.map(Path::to_path_buf),
                Some(raw) => Some(parse_cwd(raw, context, data_root, enforce_data_root, project_base)?),
            };
            let env = match object.get("env") {
                None => BTreeMap::new(),
                Some(raw) => parse_env(raw)?,
            };
            McpServerTransport::Stdio { command, args, cwd, env }
        }
        "streamable_http" => {
            if object.contains_key("command") || object.contains_key("args") || object.contains_key("cwd") || object.contains_key("env") {
                return Err(diagnostic("servers", "cross_transport_field", "streamable_http entries do not accept command, args, cwd, or env"));
            }
            let url = parse_http_url(object.get("url").unwrap_or(&Value::Null))?;
            let headers = match object.get("headers") {
                None => BTreeMap::new(),
                Some(raw) => {
                    let Some(map) = raw.as_object() else {
                        return Err(diagnostic("servers.headers", "type", "use a table of non-secret HTTP header strings"));
                    };
                    let mut parsed = BTreeMap::new();
                    for (name, value) in map {
                        let Some(text) = value.as_str() else {
                            return Err(diagnostic("servers.headers", "type", "use string HTTP header values"));
                        };
                        let lower = name.to_ascii_lowercase();
                        if !valid_header_name(name) || blocked_static_header(&lower) {
                            return Err(diagnostic("servers.headers", "blocked_header", "remove reserved or invalid static HTTP headers from headers"));
                        }
                        if text.contains('\0') || !header_value_safe(text) {
                            return Err(diagnostic("servers.headers", "invalid_header_value", "use visible ASCII HTTP header values without control characters"));
                        }
                        if parsed.insert(lower, text.to_string()).is_some() {
                            return Err(diagnostic("servers.headers", "duplicate_header", "remove case-insensitive duplicate header names"));
                        }
                    }
                    parsed
                }
            };
            let auth = match object.get("auth") {
                None => None,
                Some(raw) => parse_auth(raw, &headers)?,
            };
            McpServerTransport::StreamableHttp { url, headers, auth }
        }
        _ => return Err(diagnostic("servers.transport", "invalid_transport", "use stdio or streamable_http")),
    };

    Ok(McpServerConfig { transport, tool_policy, tool_mode, timeout_ms, protocol_version, instructions, custom_instructions })
}

pub fn parse_mcp_config(
    document: &ConfigDocument,
    context: &ConfigResolutionContext,
    data_root: Option<&DataRoot>,
) -> Result<McpConfig, ConfigDiagnostic> {
    parse_config_inner(document, context, data_root, true)
}

fn parse_config_inner(
    document: &ConfigDocument,
    context: &ConfigResolutionContext,
    data_root: Option<&DataRoot>,
    enforce_data_root: bool,
) -> Result<McpConfig, ConfigDiagnostic> {
    let Some(section_value) = document.get(CONFIG_SECTION) else {
        return Ok(McpConfig::default());
    };
    if section_value.is_null() {
        return Err(diagnostic("mcp", "null_section", "omit [mcp] or use a table; null is not accepted"));
    }
    let Some(section) = section_value.as_object() else {
        return Err(diagnostic("mcp", "type", "use a [mcp] table"));
    };
    for key in section.keys() {
        if key == "enabled" {
            return Err(diagnostic(
                "enabled",
                "forbidden_enabled_key",
                "remove the enabled key from [mcp]; server enablement is opt-in via /mcp enable",
            ));
        }
        if !matches!(
            key.as_str(),
            "servers" | "index_max_chars" | "max_detail_chars" | "index_page_size" | "tool_mode" | "always_show_schema"
        ) {
            return Err(diagnostic(
                "mcp",
                "unknown_field",
                "remove unknown keys from [mcp]; allowed keys are servers, index_max_chars, max_detail_chars, index_page_size, tool_mode, and always_show_schema",
            ));
        }
    }
    let index_max_chars = parse_budget(section, "index_max_chars", DEFAULT_INDEX_MAX_CHARS)?;
    let max_detail_chars = parse_budget(section, "max_detail_chars", DEFAULT_MAX_DETAIL_CHARS)?;
    let index_page_size = parse_page_size(section)?;
    let tool_mode = match section.get("tool_mode") {
        None => DeferredToolMode::Auto,
        Some(raw) => parse_tool_mode(raw, "tool_mode")?,
    };
    let always_show_schema = match section.get("always_show_schema") {
        None => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => return Err(diagnostic("always_show_schema", "type", "use a boolean for always_show_schema")),
    };
    let mut servers = BTreeMap::new();
    if let Some(raw_servers) = section.get("servers") {
        let Some(map) = raw_servers.as_object() else {
            return Err(diagnostic("servers", "type", "use a table of MCP server definitions keyed by server id"));
        };
        for (raw_id, raw_entry) in map {
            let id = McpServerId::parse(raw_id)
                .map_err(|_| diagnostic("servers", "invalid_id", "use server ids matching [a-z0-9][a-z0-9_-]* of length 1 to 64 bytes"))?;
            let parsed = parse_server(raw_entry, context, data_root, enforce_data_root, None)?;
            servers.insert(id, parsed);
        }
    }
    Ok(McpConfig {
        index_max_chars,
        max_detail_chars,
        index_page_size,
        tool_mode,
        always_show_schema,
        servers,
    })
}

/// Parses one authorized project layer's `mcp.servers` map only (`MCP-API-01`).
///
/// Project root scalars are ignored (global `McpConfig` scalars govern policy); derived `ws-<k>`
/// IDs that fail `McpServerId` (including the 64-byte cap) or collide with a global literal server
/// ID are omitted individually, as are invalid entries. Stdio `cwd` defaults to `canonical_cwd`
/// and relative `cwd` resolves lexically against `canonical_cwd` (never DataRoot or process cwd).
pub fn parse_project_servers(
    document: &ConfigDocument,
    context: &ConfigResolutionContext,
    global_config: &McpConfig,
    canonical_cwd: &Path,
) -> BTreeMap<McpServerId, McpServerConfig> {
    let mut out = BTreeMap::new();
    let Some(raw_servers) = document
        .get(CONFIG_SECTION)
        .and_then(Value::as_object)
        .and_then(|section| section.get("servers"))
        .and_then(Value::as_object)
    else {
        return out;
    };
    for (raw_id, raw_entry) in raw_servers {
        let Ok(id) = McpServerId::parse(&format!("ws-{raw_id}")) else {
            continue;
        };
        if global_config.servers.contains_key(&id) {
            continue;
        }
        if let Ok(config) = parse_server(
            raw_entry,
            context,
            None,
            false,
            Some(canonical_cwd),
        ) {
            out.insert(id, config);
        }
    }
    out
}

/// Returns the verbatim configured `cwd` string for a project server key, or `None` when omitted.
/// Never resolves, expands, or defaults the path; execution cwd resolution stays in `parse_project_servers`.
pub fn project_server_raw_cwd<'a>(
    document: &'a ConfigDocument,
    local_id: &str,
) -> Option<&'a str> {
    document
        .get(CONFIG_SECTION)?
        .as_object()?
        .get("servers")?
        .as_object()?
        .get(local_id)?
        .as_object()?
        .get("cwd")?
        .as_str()
}

// --- CQC static syntax, member selections, and guides ---

static TIMEOUT_SYNTAX: InputSyntax = InputSyntax::Integer(&IntegerSyntax {
    min: Some(50),
    max: None,
    rule: Some("RPC and cancel deadline in milliseconds or duration strings such as 2s, at least 50 ms"),
});

static TOOL_MODE_SYNTAX: InputSyntax =
    InputSyntax::Enum(&["auto", "dynamic", "native", "native_if_support"]);
static PROTOCOL_VERSION_SYNTAX: InputSyntax = InputSyntax::Enum(&["2025-11-25", "2026-07-28"]);
static INSTRUCTIONS_SYNTAX: InputSyntax = InputSyntax::Enum(&["disabled", "server", "custom"]);

static AUTH_KIND_FIELD: [ObjectFieldSyntax; 2] = [
    ObjectFieldSyntax { name: "kind", required: true, syntax: InputSyntax::Enum(&["bearer", "header"]) },
    ObjectFieldSyntax { name: "prefix", required: false, syntax: InputSyntax::ConstrainedString("optional ASCII header prefix for header auth") },
];

static AUTH_OBJECT_SYNTAX: ObjectSyntax = ObjectSyntax {
    fields: &AUTH_KIND_FIELD,
    unknown_fields: UnknownFields::Ignore,
    rule: Some("HTTP Vault auth kind bearer or header; vault_name and header are also required for their kinds per guide"),
};

static AUTH_SELECTION: MemberSelection = MemberSelection::Fields(&[
    ("kind", MemberSelection::Scalar),
    ("prefix", MemberSelection::Scalar),
    ("vault_name", MemberSelection::Hidden),
    ("header", MemberSelection::Hidden),
]);

static ENTRY_FIELDS: &[ObjectFieldSyntax] = &[
    ObjectFieldSyntax { name: "transport", required: true, syntax: InputSyntax::Enum(&["stdio", "streamable_http"]) },
    ObjectFieldSyntax { name: "tool_policy", required: false, syntax: InputSyntax::Enum(&["allow", "ask", "deny"]) },
    ObjectFieldSyntax { name: "tool_mode", required: false, syntax: TOOL_MODE_SYNTAX },
    ObjectFieldSyntax { name: "timeout_ms", required: false, syntax: TIMEOUT_SYNTAX },
    ObjectFieldSyntax { name: "protocol_version", required: false, syntax: PROTOCOL_VERSION_SYNTAX },
    ObjectFieldSyntax { name: "instructions", required: false, syntax: INSTRUCTIONS_SYNTAX },
    ObjectFieldSyntax { name: "auth", required: false, syntax: InputSyntax::Object(&AUTH_OBJECT_SYNTAX) },
];

static ENTRY_OBJECT_SYNTAX: ObjectSyntax = ObjectSyntax {
    fields: ENTRY_FIELDS,
    unknown_fields: UnknownFields::Ignore,
    rule: Some("server entry; sensitive or transport-specific fields are manually editable per the guide"),
};

static ENTRY_SELECTION: MemberSelection = MemberSelection::Fields(&[
    ("transport", MemberSelection::Scalar),
    ("tool_policy", MemberSelection::Scalar),
    ("tool_mode", MemberSelection::Scalar),
    ("timeout_ms", MemberSelection::Scalar),
    ("protocol_version", MemberSelection::Scalar),
    ("instructions", MemberSelection::Scalar),
    ("custom_instructions", MemberSelection::Hidden),
    ("auth", AUTH_SELECTION),
    ("command", MemberSelection::Hidden),
    ("args", MemberSelection::Hidden),
    ("cwd", MemberSelection::Hidden),
    ("env", MemberSelection::Hidden),
    ("url", MemberSelection::Hidden),
    ("headers", MemberSelection::Hidden),
]);

static SERVERS_MAP_SYNTAX: MapSyntax = MapSyntax {
    key: MapKeySyntax {
        non_empty: true,
        rule: Some("lowercase server id matching [a-z0-9][a-z0-9_-]* of length 1 to 64 bytes; manual keys are accepted"),
    },
    value: InputSyntax::Object(&ENTRY_OBJECT_SYNTAX),
    key_completion: MapKeyCompletion::ConfiguredIds,
    rule: Some("MCP servers keyed by lowercase server id"),
};

static COUNT_ALTERNATIVES: [InputSyntax; 2] = [
    InputSyntax::Integer(&IntegerSyntax { min: Some(1024), max: Some(1048576), rule: Some("integer from 1024 to 1048576") }),
    InputSyntax::ConstrainedString("exact count string such as 16k from 1024 to 1048576"),
];

static COUNT_SYNTAX: InputSyntax = InputSyntax::OneOf(&OneOfSyntax {
    alternatives: &COUNT_ALTERNATIVES,
    rule: Some("character budget between 1024 and 1048576"),
});

const INDEX_MAX_CHARS_GUIDE: &str = r#"`mcp.index_max_chars` bounds one complete `mcp://index` page JSON in Unicode scalars, including JSON escaping, framing, separators, and omission diagnostics. It defaults to `16384` and accepts integers or exact decimal count strings with k, m, g, or t units between 1024 and 1048576. Whole items that would overflow the budget are omitted and counted in `omitted.page_budget`; JSON items are never character-sliced. It applies live at the next VFS read without restarting or reconnecting MCP servers."#;

const MAX_DETAIL_CHARS_GUIDE: &str = r#"`mcp.max_detail_chars` is the clip budget (`VirtualFileRequest.detail_max_chars`) that tool_runtime passes on trusted source `Read` requests for exact `mcp://tools/<ref>` detail paths. It defaults to `32768` and accepts integers or exact decimal count strings from 1024 to 1048576. The MCP provider still returns its complete compact reference snapshot and never slices JSON characters; budget or range clipping outside the provider never prevents selection when an actual non-empty provider excerpt is delivered. `mcp://schemas/<ref>` and `mcp://index` never receive this detail budget. It applies live at the next read."#;

const INDEX_PAGE_SIZE_GUIDE: &str = r#"`mcp.index_page_size` is the maximum number of source `(server, name)` items per `mcp://index` page before character-budget packing. It defaults to `64` and must be an integer from 1 to 256. Page cursors are random hex tokens backed by a bounded in-memory FIFO table; unknown or stale cursors fail with a fixed value-free error asking to re-read `mcp://index`. It applies live at the next index read."#;

const TOOL_MODE_GUIDE: &str = r#"`mcp.tool_mode` is the global default invocation admission mode for loaded MCP tools. Allowed values are `"auto"` (default), `"dynamic"`, `"native"`, and `"native_if_support"`, with precedence given to a server entry's optional `mcp.servers.<id>.tool_mode` override: effective mode is `entry.tool_mode` when set, otherwise live `mcp.tool_mode`. Unknown tools report this live global mode.

In `auto`, a natively projected loaded tool is invoked natively and an unprojected but bridge-eligible tool is invoked through `dynamic_tool`. In `dynamic`, loaded tools always use the `dynamic_tool` bridge. In `native`, tools only run when natively projected and wait rather than bridge-falling back. In `native_if_support`, tools avoid `dynamic_tool` (behaving like `native`) only when the active provider supports native dynamic tool injection, and use `dynamic_tool` without mutating top-level tools otherwise. Changing `mcp.tool_mode` applies live at the next presentation or call admission, preserves DataStore enablement, and never changes declaration `version()` or republishes tools."#;

const ALWAYS_SHOW_SCHEMA_GUIDE: &str = r#"`mcp.always_show_schema` is a boolean defaulting to `false`. When `false`, `mcp://tools/<ref>` always returns the mode-neutral compact JSON `{name, truncated:false, schema_ref, hint}`. When `true`, that compact snapshot also inserts the full pinned `schema` field immediately after `name` if the whole serialized JSON fits within `mcp.max_detail_chars`; otherwise `schema` is omitted whole and `truncated` is `true`. JSON is never character-sliced. This flag never makes pending or unselected tools callable, never changes selection or admission rules, and preserves DataStore enablement on change. It applies live at the next read."#;

const SERVERS_GUIDE: &str = r#"`mcp.servers` maps `McpServerId` keys (`^[a-z0-9][a-z0-9_-]*$`, 1 to 64 bytes; manual TOML keys are allowed) to MCP server entries. There is NO `enabled` field: `[mcp]` and entries reject any `enabled` key, and enabling is explicit user consent persisted in the `Local` DataStore (`/mcp enable <id>` and `/mcp disable <id>`), independent of config reloads and restarts. Entry fields:

- `transport` (required): `"stdio"` (direct child process execution) or `"streamable_http"`. Unknown keys and cross-transport keys are rejected (`command`, `args`, `cwd`, `env` only on stdio; `url`, `headers`, `auth` only on HTTP).
- `tool_policy` (optional, default `"allow"`): `"allow"` skips the approval broker, `"ask"` asks via `ApprovalBroker` (absent broker denies), `"deny"` denies calls and keeps tools out of `Live`. Keeps enablement and digest unchanged.
- `tool_mode` (optional, `"auto"` / `"dynamic"` / `"native"` / `"native_if_support"`): per-server override of `mcp.tool_mode`. When omitted (`None`), the server inherits the live global `mcp.tool_mode`; effective mode = `entry.tool_mode` else global. Precedence and mode semantics: `dynamic` never uses native route, `native` never falls back to `dynamic_tool` bridge and waits for native projection, `native_if_support` avoids `dynamic_tool` only when the active provider supports native dynamic tool injection and uses `dynamic_tool` otherwise, `auto` uses native when projected on the candidate and bridge-eligible `dynamic_tool` otherwise. Keeps enablement and digest unchanged.
- `timeout_ms` (optional, default `120000`): DurationResolver integer milliseconds or unit string (`ms`, `s`, `m`, `h`, `d`), minimum `50` ms. Bounds each RPC and cancellation deadline (excluding human approval wait). Keeps enablement and digest unchanged.
- `protocol_version` (optional, default `"2026-07-28"`): `"2025-11-25"` (initialize handshake, session header, GET SSE/DELETE, server `-32601`/`ping`) or `"2026-07-28"` (no initialize, no session id, HTTP POST-only with `MCP-Protocol-Version`/`Mcp-Method`/`Mcp-Name` headers and `_meta` protocolVersion on HTTP and stdio). Changing `protocol_version` keeps DataStore enablement and reconnects.
- `instructions` (optional, default `"disabled"`): `"disabled"` omits instruction text from VFS detail/full-schema objects, `"server"` uses that live connection's nonblank handshake `instructions` text when available (absent/malformed handshake text yields none), and `"custom"` uses `custom_instructions`. Values other than these strings (including booleans) are rejected.
- `custom_instructions` (required iff `instructions = "custom"`, otherwise forbidden): a nonblank string (NUL-free) supplied verbatim as untrusted server data, never as permissions or static prompt text; custom text is redacted in `Debug` and hidden from CQC projections (`instructions` mode alone is projected). Both fields change live without reconnecting and never change `identity_digest` or reset DataStore enablement.
- stdio `command` (required): direct executable string; no shell wrapper is used. Resets enablement on change.
- stdio `args` (optional, default `[]`): array of strings passed directly as argv. Resets enablement on change.
- stdio `cwd` (optional, default unset): child-only working directory; `PathResolver` with `ExpandHome` expands `~`, relative paths resolve lexically against `DataRoot` (rejected if `DataRoot` is absent). Never mutates process cwd. Resets enablement on change.
- stdio `env` (optional, default `{}`): child-only environment overlay; keys must match `^[A-Za-z_][A-Za-z0-9_]*$` and values are NUL-free strings and may be secrets. Values are redacted in `Debug` and CQC projections. Resets enablement on change.
- HTTP `url` (required): absolute URL without userinfo. `https` is allowed for any host; plain `http` is allowed only for loopback hosts `localhost`, `127.0.0.1`, or `::1`. Resets enablement on change.
- HTTP `headers` (optional, default `{}`): non-secret HTTP header strings; names must be valid HTTP tokens, values visible ASCII without controls, and `Authorization`, `Host`, `Connection`, `Content-Length`, `Transfer-Encoding`, `Mcp-Session-Id`, `MCP-Protocol-Version`, `Mcp-Method`, and `Mcp-Name` are blocked case-insensitively. Header values are redacted in `Debug` and CQC projections. Resets enablement on change.
- HTTP `auth` (optional, default none): table with `kind = "bearer"` and `vault_name` (Vault key `mcp`/`vault_name`, validated `VaultKey` component) sending `Authorization: Bearer <v>`, OR `kind = "header"`, `vault_name`, `header` (valid custom header name not in `headers`, `Host`, `Content-Length`, or MCP protocol headers), and optional `prefix` (default `""`) sending `<header>: <prefix><v>`. Secrets are read from Vault at connect and rechecked before `tools/call`; changing `auth` source resets enablement, while rotating Vault secret bytes keeps enablement.

Identity digest and reset: changing `transport`, stdio `command`/`args`/`cwd`/`env`, or HTTP `url`/`headers`/`auth` changes `identity_digest`, so the stored DataStore enable record mismatches and the server turns off (stale record CAS-removed). Changing `tool_policy`, entry `tool_mode`, `mcp.tool_mode`, `always_show_schema`, `timeout_ms`, `instructions`, `custom_instructions`, or `protocol_version` never resets DataStore enablement (`protocol_version` reconnects with a new attempt; `instructions`/`custom_instructions` apply live without reconnecting). All fields apply `NextUse` live in-process."#;

pub fn register_config(
    scope: &Scope,
    context: &ConfigResolutionContext,
    data_root: Option<Arc<DataRoot>>,
) -> CoreResult<()> {
    let registry = scope.get_or_init_service(|| Arc::new(BindingRegistry::new()));
    let field = |key: FieldKey, path: FieldPath, sensitivity: PersistenceSensitivity| {
        FieldDeclaration::new(
            key,
            path,
            MCP_VALUE.id(),
            Some(MCP_DEFAULT.id()),
            FieldAbsent::DefaultFact,
            FieldNull::Reject,
            ApplyTiming::NextUse,
            None,
            DisclosurePolicy::OwnerSafeProjection,
            sensitivity,
        )
    };
    let declaration = OwnerDeclaration::new(
        OWNER,
        CONFIG_SECTION,
        VALIDATOR_ID,
        SectionAbsent::Defaults,
        SectionNull::Reject,
        PartialSection::FillFieldDefaults,
        UnknownFields::Reject,
        vec![
            field(SERVERS_FIELD, SERVERS_PATH, PersistenceSensitivity::Credential)
                .with_scope(FieldScope::Workspace),
            field(INDEX_MAX_CHARS_FIELD, INDEX_MAX_CHARS_PATH, PersistenceSensitivity::Ordinary),
            field(MAX_DETAIL_CHARS_FIELD, MAX_DETAIL_CHARS_PATH, PersistenceSensitivity::Ordinary),
            field(INDEX_PAGE_SIZE_FIELD, INDEX_PAGE_SIZE_PATH, PersistenceSensitivity::Ordinary),
            field(TOOL_MODE_FIELD, TOOL_MODE_PATH, PersistenceSensitivity::Ordinary),
            field(ALWAYS_SHOW_SCHEMA_FIELD, ALWAYS_SHOW_SCHEMA_PATH, PersistenceSensitivity::Ordinary),
        ],
    );
    let owner = registry.register_owner(declaration);
    owner.register_fact(FactDeclaration::new(
        MCP_DEFAULT,
        clone_context(context),
        [],
        [],
        default_mcp_config,
    ))?;
    owner.register_fact(FactDeclaration::new(
        MCP_VALUE,
        clone_context(context),
        [
            SERVERS_FIELD,
            INDEX_MAX_CHARS_FIELD,
            MAX_DETAIL_CHARS_FIELD,
            INDEX_PAGE_SIZE_FIELD,
            TOOL_MODE_FIELD,
            ALWAYS_SHOW_SCHEMA_FIELD,
        ],
        [InputDeclaration::required(MCP_DEFAULT)],
        compute_mcp_config,
    ))?;
    for (presentation, guide, selection, syntax) in [
        (
            PresentationDeclaration::new(SERVERS_KEY, "configure MCP stdio and HTTP servers", [], [SERVERS_FIELD]),
            SERVERS_GUIDE,
            Some(SERVERS_SELECTION_MAP),
            Some(InputSyntax::Map(&SERVERS_MAP_SYNTAX)),
        ),
        (
            PresentationDeclaration::new(INDEX_MAX_CHARS_KEY, "bound mcp index page JSON size", [], [INDEX_MAX_CHARS_FIELD]),
            INDEX_MAX_CHARS_GUIDE,
            Some(MemberSelection::Scalar),
            Some(COUNT_SYNTAX),
        ),
        (
            PresentationDeclaration::new(MAX_DETAIL_CHARS_KEY, "set trusted MCP detail read clip budget", [], [MAX_DETAIL_CHARS_FIELD]),
            MAX_DETAIL_CHARS_GUIDE,
            Some(MemberSelection::Scalar),
            Some(COUNT_SYNTAX),
        ),
        (
            PresentationDeclaration::new(INDEX_PAGE_SIZE_KEY, "set MCP index source page size", [], [INDEX_PAGE_SIZE_FIELD]),
            INDEX_PAGE_SIZE_GUIDE,
            Some(MemberSelection::Scalar),
            Some(InputSyntax::Integer(&IntegerSyntax { min: Some(1), max: Some(256), rule: Some("source items per page") })),
        ),
        (
            PresentationDeclaration::new(TOOL_MODE_KEY, "set global MCP invocation tool mode", [], [TOOL_MODE_FIELD]),
            TOOL_MODE_GUIDE,
            Some(MemberSelection::Scalar),
            Some(TOOL_MODE_SYNTAX),
        ),
        (
            PresentationDeclaration::new(ALWAYS_SHOW_SCHEMA_KEY, "include full schema in MCP detail snapshot when it fits", [], [ALWAYS_SHOW_SCHEMA_FIELD]),
            ALWAYS_SHOW_SCHEMA_GUIDE,
            Some(MemberSelection::Scalar),
            Some(InputSyntax::Bool),
        ),
    ] {
        let mut declaration = presentation.with_guide(guide);
        if let Some(selection) = selection {
            declaration = declaration.with_member_selection(selection);
        }
        if let Some(syntax) = syntax {
            declaration = declaration.with_syntax(syntax);
        }
        owner.register_presentation(declaration)?;
    }

    let validation_registry = registry.clone();
    let validation_context = clone_context(context);
    let validation_data_root = data_root;
    scope.hooks().register(&HOOK_CONFIG_VALIDATE, 0, move |_scope, payload| {
        let registry = validation_registry.clone();
        let context = clone_context(&validation_context);
        let data_root = validation_data_root.clone();
        Box::pin(async move {
            if let Err(error) = registry.verify() {
                payload.rejection_reason = Some(error.diagnostic(OWNER));
                return Ok(HookOutcome::ShortCircuit);
            }
            if let Err(diagnostic) = parse_mcp_config(payload.candidate.document(), &context, data_root.as_deref()) {
                payload.rejection_reason = Some(diagnostic);
                return Ok(HookOutcome::ShortCircuit);
            }
            Ok(HookOutcome::Continue)
        })
    })?;

    let presentation_owner = owner.clone();
    scope.hooks().register(
        &CONFIG_CONTRACT_PRESENTATION,
        0,
        move |_scope, batch: &mut PresentationBatch| {
            let owner = presentation_owner.clone();
            Box::pin(async move {
                batch.for_owner(&owner, |payload| project(payload, &owner))?;
                Ok(HookOutcome::Continue)
            })
        },
    )?;
    Ok(())
}

const SERVERS_SELECTION_MAP: MemberSelection = MemberSelection::Map(&ENTRY_SELECTION);

fn default_mcp_config(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<McpConfig> {
    Ok(McpConfig::default())
}

fn compute_mcp_config(candidate: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<McpConfig> {
    let context = candidate.context();
    candidate.with_raw_field(&SERVERS_FIELD, |document, _| {
        parse_config_inner(document, context, None, false)
            .map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))
    })
}

fn field_for_key(key: PresentationKey) -> Option<FieldKey> {
    if key == SERVERS_KEY {
        Some(SERVERS_FIELD)
    } else if key == INDEX_MAX_CHARS_KEY {
        Some(INDEX_MAX_CHARS_FIELD)
    } else if key == MAX_DETAIL_CHARS_KEY {
        Some(MAX_DETAIL_CHARS_FIELD)
    } else if key == INDEX_PAGE_SIZE_KEY {
        Some(INDEX_PAGE_SIZE_FIELD)
    } else if key == TOOL_MODE_KEY {
        Some(TOOL_MODE_FIELD)
    } else if key == ALWAYS_SHOW_SCHEMA_KEY {
        Some(ALWAYS_SHOW_SCHEMA_FIELD)
    } else {
        None
    }
}

fn default_display_for_key(config: &McpConfig, key: PresentationKey) -> SafeDisplayValue {
    if key == SERVERS_KEY {
        SafeDisplayValue::inline_table(Vec::new())
    } else if key == INDEX_MAX_CHARS_KEY {
        SafeDisplayValue::integer(config.index_max_chars as i128)
    } else if key == MAX_DETAIL_CHARS_KEY {
        SafeDisplayValue::integer(config.max_detail_chars as i128)
    } else if key == INDEX_PAGE_SIZE_KEY {
        SafeDisplayValue::integer(config.index_page_size as i128)
    } else if key == TOOL_MODE_KEY {
        SafeDisplayValue::string(tool_mode_str(config.tool_mode))
    } else if key == ALWAYS_SHOW_SCHEMA_KEY {
        SafeDisplayValue::boolean(config.always_show_schema)
    } else {
        SafeDisplayValue::absent()
    }
}

fn tool_mode_str(mode: DeferredToolMode) -> &'static str {
    match mode {
        DeferredToolMode::Auto => "auto",
        DeferredToolMode::Dynamic => "dynamic",
        DeferredToolMode::Native => "native",
        DeferredToolMode::NativeIfSupport => "native_if_support",
    }
}

fn member_to_display(value: MemberValue<'_>) -> Option<SafeDisplayValue> {
    match value {
        MemberValue::Absent | MemberValue::Null => None,
        MemberValue::Scalar(MemberScalar::Boolean(value)) => Some(SafeDisplayValue::boolean(value)),
        MemberValue::Scalar(MemberScalar::Integer(value)) => Some(SafeDisplayValue::integer(value as i128)),
        MemberValue::Scalar(MemberScalar::Unsigned(value)) => Some(SafeDisplayValue::integer(value as i128)),
        MemberValue::Scalar(MemberScalar::Float(value)) if value.is_finite() => Some(SafeDisplayValue::float(value)),
        MemberValue::Scalar(MemberScalar::Float(_)) => None,
        MemberValue::Scalar(MemberScalar::String(value)) => Some(SafeDisplayValue::string(value)),
        MemberValue::Array(items) => Some(SafeDisplayValue::array(
            items.into_iter().map(|item| member_to_display(item).unwrap_or_else(SafeDisplayValue::absent)).collect(),
        )),
        MemberValue::Map(entries) => Some(SafeDisplayValue::inline_table(
            entries.into_iter().filter_map(|(key, value)| {
                member_to_display(value).map(|value| (key.to_owned(), value))
            }).collect(),
        )),
        MemberValue::Fields(fields) => Some(SafeDisplayValue::inline_table(
            fields.into_iter().filter_map(|(key, value)| {
                member_to_display(value).map(|value| (key.to_owned(), value))
            }).collect(),
        )),
    }
}

fn project(payload: &mut ConfigPresentationPayload, owner: &OwnerRegistration) -> CoreResult<()> {
    let key = *payload.request().metadata.key();
    let Some(field_key) = field_for_key(key) else {
        return Ok(());
    };
    if payload.is_default_only() {
        let Some(default) = payload.evaluation(owner, &key, &MCP_DEFAULT)? else {
            return Ok(());
        };
        let display = default_display_for_key(&default, key);
        payload.push(owner, PresentationRow::default_only(key, Some(display)))?;
        return Ok(());
    }
    let effective = {
        let Some(members) = payload.selected_members(owner, &key)? else {
            return Ok(());
        };
        member_to_display(members).unwrap_or_else(|| default_display_for_key(&McpConfig::default(), key))
    };
    let Some(field) = payload
        .request()
        .metadata
        .field_closure()
        .iter()
        .find(|field| field.key() == &field_key)
    else {
        return Ok(());
    };
    let Disclosure::Known(source) = payload.evidence().source(field) else {
        return Ok(());
    };
    let default = default_display_for_key(&McpConfig::default(), key);
    let row = PresentationRow::new(
        key,
        Disclosure::Known(Some(default)),
        Disclosure::Known(effective),
        Disclosure::Known(ApplyTiming::NextUse),
        Disclosure::Known(source),
    );
    payload.push(owner, row)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::ConfigResolutionContext;
    use serde_json::json;

    fn parse_value(value: Value, root: Option<&DataRoot>) -> Result<McpConfig, ConfigDiagnostic> {
        let map = value.as_object().unwrap().clone();
        parse_mcp_config(&map, &ConfigResolutionContext::new(None), root)
    }

    #[test]
    fn defaults_and_forbidden_enabled_and_cross_keys() {
        let cfg = parse_value(json!({}), None).unwrap();
        assert_eq!(cfg, McpConfig::default());
        assert!(parse_value(json!({"mcp": null}), None).is_err());
        for enabled in [json!(true), json!(false)] {
            assert!(parse_value(json!({"mcp": {"enabled": enabled}}), None).is_err());
        }
        let cross_http = json!({"mcp": {"servers": {"a": {"transport": "stdio", "command": "srv", "url": "https://x"}}}});
        assert!(parse_value(cross_http, None).is_err());
        let cross_stdio = json!({"mcp": {"servers": {"a": {"transport": "streamable_http", "url": "http://localhost:1", "command": "srv"}}}});
        assert!(parse_value(cross_stdio, None).is_err());
        let entry_enabled = json!({"mcp": {"servers": {"a": {"transport": "stdio", "command": "srv", "enabled": true}}}});
        assert!(parse_value(entry_enabled, None).is_err());
    }

    #[test]
    fn url_loopback_and_header_and_auth_rules() {
        for bad in ["http://example.com/mcp", "http://127.0.0.2/mcp", "https://user:pw@example.com/mcp", "ftp://localhost/x", "http://[::2]/"] {
            assert!(parse_value(json!({"mcp": {"servers": {"a": {"transport": "streamable_http", "url": bad}}}}), None).is_err(), "accepted {bad}");
        }
        for good in ["http://localhost:3000/mcp", "http://127.0.0.1:3000", "http://[::1]:8080/mcp", "https://mcp.example.com/mcp?api=1"] {
            assert!(parse_value(json!({"mcp": {"servers": {"a": {"transport": "streamable_http", "url": good}}}}), None).is_ok(), "rejected {good}");
        }
        let blocked = json!({"mcp": {"servers": {"a": {"transport": "streamable_http", "url": "https://x.test", "headers": {"Mcp-Method": "x"}}}}});
        assert!(parse_value(blocked, None).is_err());
        let auth_conflict = json!({"mcp": {"servers": {"a": {"transport": "streamable_http", "url": "https://x.test", "headers": {"X-Token": "a"}, "auth": {"kind": "header", "vault_name": "tok", "header": "x-token"}}}}});
        assert!(parse_value(auth_conflict, None).is_err());
        let valid = parse_value(json!({"mcp": {"servers": {"a": {
            "transport": "streamable_http", "url": "https://x.test/mcp?secret=querysecret",
            "headers": {"X-Custom": "headervalue"},
            "auth": {"kind": "header", "vault_name": "my-vault", "header": "X-Auth", "prefix": "Tok "}
        }}}}), None).unwrap();
        let debug = format!("{:?}", valid.servers.values().next().unwrap());
        assert!(!debug.contains("querysecret") && !debug.contains("headervalue") && !debug.contains("my-vault") && !debug.contains("X-Auth"));
    }

    #[test]
    fn id_timeout_and_std_env_rules() {
        for bad_id in ["", "Upper", "-bad", "has.dot", "a b"] {
            assert!(McpServerId::parse(bad_id).is_err());
        }
        assert!(McpServerId::parse(&"a".repeat(64)).is_ok());
        assert!(McpServerId::parse(&"a".repeat(65)).is_err());
        assert!(parse_value(json!({"mcp": {"servers": {"a": {"transport": "stdio", "command": "srv", "timeout_ms": "49ms"}}}}), None).is_err());
        assert!(parse_value(json!({"mcp": {"servers": {"a": {"transport": "stdio", "command": "srv", "timeout_ms": "2s"}}}}), None).is_ok());
        assert!(parse_value(json!({"mcp": {"servers": {"a": {"transport": "stdio", "command": "srv", "env": {"BAD-KEY": "x"}}}}}), None).is_err());
        assert!(parse_value(json!({"mcp": {"servers": {"a": {"transport": "stdio", "command": "srv", "cwd": "rel/dir"}}}}), None).is_err());
        let root = DataRoot::new(PathBuf::from("/tmp/mcp-data")).unwrap();
        let with_cwd = parse_value(json!({"mcp": {"servers": {"a": {"transport": "stdio", "command": "srv", "cwd": "rel/dir", "args": ["--token", "argssecret"], "env": {"SECRET": "envsecret"}}}}}), Some(&root)).unwrap();
        let entry = with_cwd.servers.values().next().unwrap();
        match &entry.transport {
            McpServerTransport::Stdio { cwd, .. } => assert_eq!(cwd.as_deref(), Some(Path::new("/tmp/mcp-data/rel/dir"))),
            _ => panic!("expected stdio"),
        }
        let debug = format!("{:?}", entry);
        assert!(!debug.contains("argssecret") && !debug.contains("envsecret"));
    }

    #[test]
    fn cqc_registration_verifies_and_exposes_expected_metadata() {
        let scope = Scope::new_root(ConfigDocument::new());
        let context = ConfigResolutionContext::new(None);
        register_config(&scope, &context, None).expect("register mcp cqc");
        let registry = scope.require_service::<BindingRegistry>().unwrap();
        let metadata = registry.presentation_metadata().expect("verified presentation metadata");
        assert_eq!(metadata.len(), 6);
        let servers_meta = metadata.iter().find(|item| item.key() == &SERVERS_KEY).unwrap();
        assert!(matches!(servers_meta.syntax(), Some(InputSyntax::Map(map)) if map.key_completion == MapKeyCompletion::ConfiguredIds));
        assert_eq!(servers_meta.guide(), Some(SERVERS_GUIDE));
        assert!(servers_meta.guide().unwrap().chars().count() <= 8000);
        for item in metadata.iter() {
            assert!(item.guide().is_some_and(|guide| guide.chars().count() <= 8000));
        }
        let MemberSelection::Fields(fields) = ENTRY_SELECTION else {
            panic!("expected fields selection");
        };
        assert!(fields.iter().any(|(name, selection)| *name == "instructions" && matches!(selection, MemberSelection::Scalar)));
        assert!(fields.iter().any(|(name, selection)| *name == "custom_instructions" && matches!(selection, MemberSelection::Hidden)));
    }

    #[test]
    fn mcp_instr_modes_validation_redaction_and_digest() {
        let base = json!({"transport": "stdio", "command": "srv"});
        let default_cfg = parse_value(json!({"mcp": {"servers": {"a": base.clone()}}}), None).unwrap();
        let default_entry = default_cfg.servers.values().next().unwrap();
        assert_eq!(default_entry.instructions, InstructionMode::Disabled);
        assert_eq!(default_entry.custom_instructions, None);

        let custom_text = "secret custom guidance text";
        let custom_cfg = parse_value(json!({"mcp": {"servers": {"a": {
            "transport": "stdio", "command": "srv", "instructions": "custom", "custom_instructions": custom_text
        }}}}), None).unwrap();
        let custom_entry = custom_cfg.servers.values().next().unwrap();
        assert_eq!(custom_entry.instructions, InstructionMode::Custom);
        assert_eq!(custom_entry.custom_instructions.as_deref(), Some(custom_text));
        let debug = format!("{:?}", custom_entry);
        assert!(!debug.contains(custom_text) && debug.contains("<redacted>"));
        let id = McpServerId::parse("a").unwrap();
        assert_eq!(default_entry.identity_digest(&id), custom_entry.identity_digest(&id));
        let server_mode = parse_value(json!({"mcp": {"servers": {"a": {
            "transport": "stdio", "command": "srv", "instructions": "server"
        }}}}), None).unwrap();
        assert_eq!(server_mode.servers.values().next().unwrap().instructions, InstructionMode::Server);
        assert_eq!(default_entry.identity_digest(&id), server_mode.servers.values().next().unwrap().identity_digest(&id));

        for invalid in [
            json!({"instructions": true}),
            json!({"instructions": "other"}),
            json!({"instructions": "custom"}),
            json!({"instructions": "custom", "custom_instructions": "   "}),
            json!({"instructions": "custom", "custom_instructions": false}),
            json!({"instructions": "server", "custom_instructions": "text"}),
            json!({"instructions": "disabled", "custom_instructions": "text"}),
            json!({"custom_instructions": "text"}),
        ] {
            let mut entry = base.as_object().unwrap().clone();
            for (k, v) in invalid.as_object().unwrap() {
                entry.insert(k.clone(), v.clone());
            }
            assert!(parse_value(json!({"mcp": {"servers": {"a": Value::Object(entry)}}}), None).is_err());
        }
    }
}
