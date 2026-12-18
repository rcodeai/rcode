//! Strict committed-generation manifest serialization and parsing.
//!
//! Spec: CSP-API-05

use rcode_core::{CoreError, CoreResult};

pub(crate) const MANIFEST_FORMAT: u32 = 1;
pub(crate) const MANIFEST_FILE: &str = "manifest.json";
pub(crate) const PAYLOADS_DIR: &str = "payloads";

/// `manifest.json` exactly as specified; unknown and missing fields are rejected.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Manifest {
    pub format: u32,
    pub generation: u64,
    pub created_at_ms: u64,
    pub participants: Vec<ManifestParticipant>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ManifestParticipant {
    pub id: String,
    pub schema_version: u32,
    pub length: u64,
    pub sha256: String,
}

impl Manifest {
    pub(crate) fn encode(&self) -> CoreResult<Vec<u8>> {
        serde_json::to_vec(self)
            .map_err(|_| CoreError::Checkpoint("checkpoint manifest serialization failed".into()))
    }

    pub(crate) fn decode(bytes: &[u8]) -> CoreResult<Self> {
        serde_json::from_slice(bytes)
            .map_err(|_| CoreError::Checkpoint("checkpoint manifest is invalid".into()))
    }
}
