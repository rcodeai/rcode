use crate::custody::Mode;
use redb::TableDefinition;
use rcode_vault_contract::VaultError;

pub(super) const HEADER_TABLE: TableDefinition<&str, &[u8]> =
    TableDefinition::new("vault_header_v1");
pub(super) const RECORDS_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("vault_records_v1");
pub(super) const HEADER_KEY: &str = "state";

pub(super) const FORMAT_VERSION: u8 = 1;
pub(super) const RECORD_VERSION: u8 = 1;
pub(super) const MAX_VALUE_LEN: usize = 1024 * 1024;
pub(super) const RECORD_NONCE_LEN: usize = 24;
pub(super) const AEAD_TAG_LEN: usize = 16;
pub(super) const RECORD_OVERHEAD: usize = 1 + RECORD_NONCE_LEN + AEAD_TAG_LEN;
pub(super) const MIN_RECORD_LEN: usize = RECORD_OVERHEAD + 1;
pub(super) const MAX_RECORD_LEN: usize = RECORD_OVERHEAD + MAX_VALUE_LEN;

const HEADER_MAGIC: &[u8; 8] = b"RCVAULT\0";
const HEADER_PREFIX_LEN: usize = 8 + 3 + 3 * 32;
const HEADER_MAC_LEN: usize = 32;
const READY_HEADER_LEN: usize = HEADER_PREFIX_LEN + HEADER_MAC_LEN;
const STATE_PROVISIONING: u8 = 0;
const STATE_READY: u8 = 1;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum HeaderState {
    Provisioning,
    Ready,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Header {
    pub(super) database_id: [u8; 32],
    pub(super) salt: [u8; 32],
    pub(super) locator: [u8; 32],
    pub(super) mode: Mode,
    state: HeaderState,
    mac: Option<[u8; 32]>,
}

impl Header {
    pub(super) fn provisioning(
        database_id: [u8; 32],
        salt: [u8; 32],
        locator: [u8; 32],
        mode: Mode,
    ) -> Self {
        Self {
            database_id,
            salt,
            locator,
            mode,
            state: HeaderState::Provisioning,
            mac: None,
        }
    }

    pub(super) fn ready(&self, mac: [u8; 32]) -> Self {
        Self {
            state: HeaderState::Ready,
            mac: Some(mac),
            ..*self
        }
    }

    pub(super) fn state(&self) -> HeaderState {
        self.state
    }

    pub(super) fn mac(&self) -> Option<[u8; 32]> {
        self.mac
    }

    pub(super) fn prefix(&self) -> [u8; HEADER_PREFIX_LEN] {
        let mut bytes = [0; HEADER_PREFIX_LEN];
        let mut offset = 0;
        bytes[offset..offset + HEADER_MAGIC.len()].copy_from_slice(HEADER_MAGIC);
        offset += HEADER_MAGIC.len();
        bytes[offset] = FORMAT_VERSION;
        offset += 1;
        bytes[offset] = match self.state {
            HeaderState::Provisioning => STATE_PROVISIONING,
            HeaderState::Ready => STATE_READY,
        };
        offset += 1;
        bytes[offset] = self.mode as u8;
        offset += 1;
        bytes[offset..offset + 32].copy_from_slice(&self.database_id);
        offset += 32;
        bytes[offset..offset + 32].copy_from_slice(&self.salt);
        offset += 32;
        bytes[offset..offset + 32].copy_from_slice(&self.locator);
        bytes
    }

    pub(super) fn encode_provisioning(&self) -> [u8; HEADER_PREFIX_LEN] {
        self.prefix()
    }

    pub(super) fn encode_ready(&self) -> Result<[u8; READY_HEADER_LEN], VaultError> {
        if self.state != HeaderState::Ready {
            return Err(VaultError::Corrupt);
        }
        let mac = self.mac.ok_or(VaultError::Corrupt)?;
        let mut bytes = [0; READY_HEADER_LEN];
        bytes[..HEADER_PREFIX_LEN].copy_from_slice(&self.prefix());
        bytes[HEADER_PREFIX_LEN..].copy_from_slice(&mac);
        Ok(bytes)
    }
}

pub(super) fn decode_header(bytes: &[u8]) -> Result<Header, VaultError> {
    if bytes.len() < HEADER_PREFIX_LEN || bytes[..HEADER_MAGIC.len()] != HEADER_MAGIC[..] {
        return Err(VaultError::Corrupt);
    }

    let version = bytes[HEADER_MAGIC.len()];
    if version != FORMAT_VERSION {
        return Err(VaultError::UnsupportedVersion);
    }

    let state = match bytes[HEADER_MAGIC.len() + 1] {
        STATE_PROVISIONING if bytes.len() == HEADER_PREFIX_LEN => HeaderState::Provisioning,
        STATE_READY if bytes.len() == READY_HEADER_LEN => HeaderState::Ready,
        STATE_PROVISIONING | STATE_READY => return Err(VaultError::Corrupt),
        _ => return Err(VaultError::Corrupt),
    };
    let mode = match bytes[HEADER_MAGIC.len() + 2] {
        1 => Mode::System,
        2 => Mode::File,
        _ => return Err(VaultError::Corrupt),
    };

    let mut offset = HEADER_MAGIC.len() + 3;
    let database_id = take_array::<32>(bytes, &mut offset)?;
    let salt = take_array::<32>(bytes, &mut offset)?;
    let locator = take_array::<32>(bytes, &mut offset)?;
    let mac = if state == HeaderState::Ready {
        Some(take_array::<32>(bytes, &mut offset)?)
    } else {
        None
    };
    if offset != bytes.len() {
        return Err(VaultError::Corrupt);
    }

    Ok(Header {
        database_id,
        salt,
        locator,
        mode,
        state,
        mac,
    })
}

fn take_array<const N: usize>(bytes: &[u8], offset: &mut usize) -> Result<[u8; N], VaultError> {
    let end = offset.checked_add(N).ok_or(VaultError::Corrupt)?;
    let source = bytes.get(*offset..end).ok_or(VaultError::Corrupt)?;
    let mut result = [0; N];
    result.copy_from_slice(source);
    *offset = end;
    Ok(result)
}
