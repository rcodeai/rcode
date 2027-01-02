//! Workspace-bound project MCP identity helpers (`MCP-API-01`, `MCP-ACC-12..13`).
//!
//! Pin liveness is owned by `McpShared::workspace_projection_live` over
//! `crate::discovery::WorkspaceToolPin`; the disjoint enable key is owned by
//! `crate::state::project_enable_key` and re-exported here for callers that prefer bindings.

use crate::config::{McpAuthConfig, McpServerConfig, McpServerId, McpServerTransport};
use rcode_config_contract::ConfigSourceLayer;
use rcode_workspace_trust_contract::{
    PERMISSION_CONFIG_LOCAL_MCP, PERMISSION_CONFIG_SHARED_MCP,
};
use sha2::{Digest, Sha256};
use std::path::Path;

pub use crate::state::project_enable_key;

/// Standalone `.mcp` trust permission for a project source layer (`None` for `Global`).
pub fn layer_permission(layer: ConfigSourceLayer) -> Option<&'static str> {
    match layer {
        ConfigSourceLayer::ProjectShared => Some(PERMISSION_CONFIG_SHARED_MCP),
        ConfigSourceLayer::ProjectLocal => Some(PERMISSION_CONFIG_LOCAL_MCP),
        ConfigSourceLayer::Global => None,
    }
}

fn feed(hasher: &mut Sha256, bytes: &[u8]) {
    hasher.update((bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

fn push_hex(hasher: Sha256) -> String {
    let digest = hasher.finalize();
    let mut out = String::with_capacity(64);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in digest {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

/// Project server `identity_digest`: domain-separated SHA-256 over `canonical_cwd`, effective
/// `ws-` ID, and the same reset-relevant transport/config fields as global identity (no Vault
/// bytes; non-reset policy/mode/timeout/protocol fields excluded).
pub fn project_identity_digest(
    canonical_cwd: &Path,
    server_id: &McpServerId,
    config: &McpServerConfig,
) -> String {
    let mut hasher = Sha256::new();
    feed(&mut hasher, b"rcode.mcp.identity.ws.v1");
    feed(&mut hasher, canonical_cwd.as_os_str().as_encoded_bytes());
    feed(&mut hasher, server_id.as_str().as_bytes());
    match &config.transport {
        McpServerTransport::Stdio { command, args, cwd, env } => {
            feed(&mut hasher, b"stdio");
            feed(&mut hasher, command.as_bytes());
            feed(&mut hasher, &(args.len() as u64).to_be_bytes());
            for arg in args {
                feed(&mut hasher, arg.as_bytes());
            }
            match cwd {
                Some(path) => {
                    feed(&mut hasher, b"cwd_set");
                    feed(&mut hasher, path.as_os_str().as_encoded_bytes());
                }
                None => feed(&mut hasher, b"cwd_unset"),
            }
            feed(&mut hasher, &(env.len() as u64).to_be_bytes());
            for (key, value) in env {
                feed(&mut hasher, key.as_bytes());
                feed(&mut hasher, value.as_bytes());
            }
        }
        McpServerTransport::StreamableHttp { url, headers, auth } => {
            feed(&mut hasher, b"streamable_http");
            feed(&mut hasher, url.as_bytes());
            let mut sorted: Vec<(String, &str)> = headers
                .iter()
                .map(|(key, value)| (key.to_ascii_lowercase(), value.as_str()))
                .collect();
            sorted.sort_by(|left, right| left.0.cmp(&right.0));
            feed(&mut hasher, &(sorted.len() as u64).to_be_bytes());
            for (key, value) in sorted {
                feed(&mut hasher, key.as_bytes());
                feed(&mut hasher, value.as_bytes());
            }
            match auth {
                None => {
                    feed(&mut hasher, b"none");
                    feed(&mut hasher, b"");
                    feed(&mut hasher, b"");
                    feed(&mut hasher, b"");
                }
                Some(McpAuthConfig::Bearer { vault_name }) => {
                    feed(&mut hasher, b"bearer");
                    feed(&mut hasher, vault_name.as_bytes());
                    feed(&mut hasher, b"");
                    feed(&mut hasher, b"");
                }
                Some(McpAuthConfig::Header { vault_name, header, prefix }) => {
                    feed(&mut hasher, b"header");
                    feed(&mut hasher, vault_name.as_bytes());
                    feed(&mut hasher, header.to_ascii_lowercase().as_bytes());
                    feed(&mut hasher, prefix.as_bytes());
                }
            }
        }
    }
    push_hex(hasher)
}
