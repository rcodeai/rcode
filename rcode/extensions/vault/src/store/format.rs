use crate::custody::Mode;
use redb::TableDefinition;
use rcode_vault_contract::VaultError;

pub(super) const HEADER_TABLE: TableDefinition<&str, &[u8]> =
    TableDefinition::new("vault_header_v1");
pub(super) const RECORDS_TABLE: TableDefinition<&[u8], &[u8]> =
    TableDefinition::new("vault_records_v1");
pub(super) const HEADER_KEY: &str = "state";

pub(super) const RECORD_VERSION: u8 = 1;
pub(super) const MAX_VALUE_LEN: usize = 1024 * 1024;
pub(super) const RECORD_NONCE_LEN: usize = 24;
pub(super) const AEAD_TAG_LEN: usize = 16;
pub(super) const RECORD_OVERHEAD: usize = 1 + RECORD_NONCE_LEN + AEAD_TAG_LEN;
pub(super) const MIN_RECORD_LEN: usize = RECORD_OVERHEAD + 1;
pub(super) const MAX_RECORD_LEN: usize = RECORD_OVERHEAD + MAX_VALUE_LEN;

pub(super) const HEADER_PREFIX_LEN: usize = 8 + 3 + 3 * 32;
pub(super) const KEY_DESCRIPTOR_LEN: usize = 1 + 32 + 32;
const WRAPPED_INDEX_CIPHERTEXT_LEN: usize = 32 + AEAD_TAG_LEN;
const WRAPPED_INDEX_KEY_LEN: usize = 1 + RECORD_NONCE_LEN + WRAPPED_INDEX_CIPHERTEXT_LEN;
pub(super) const MIGRATION_INTENT_VERSION: u8 = 1;
pub(super) const CLEANUP_EVIDENCE_VERSION: u8 = 1;
const WRAPPED_INDEX_KEY_VERSION: u8 = 1;
const MIGRATION_INTENT_LEN: usize = 1 + 2 * KEY_DESCRIPTOR_LEN + 32 + 32;
const CLEANUP_EVIDENCE_LEN: usize = 1 + KEY_DESCRIPTOR_LEN + 32 + 32;
const MAX_HEADER_PREFIX_LEN: usize =
    HEADER_PREFIX_LEN + 1 + WRAPPED_INDEX_KEY_LEN + MIGRATION_INTENT_LEN + CLEANUP_EVIDENCE_LEN;

const HEADER_MAGIC: &[u8; 8] = b"RCVAULT\0";
const HEADER_VERSION_V1: u8 = 1;
const HEADER_VERSION_V2: u8 = 2;
const HEADER_MAC_LEN: usize = 32;
const STATE_PROVISIONING: u8 = 0;
const STATE_READY: u8 = 1;
const FLAG_WRAPPED_INDEX_KEY: u8 = 1 << 0;
const FLAG_MIGRATION_INTENT: u8 = 1 << 1;
const FLAG_CLEANUP_EVIDENCE: u8 = 1 << 2;
const ALL_SECTION_FLAGS: u8 =
    FLAG_WRAPPED_INDEX_KEY | FLAG_MIGRATION_INTENT | FLAG_CLEANUP_EVIDENCE;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HeaderState {
    Provisioning,
    Ready,
}

/// Exact custody descriptor bound by migration intent, cleanup evidence and
/// wrapped index-key encryption.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct KeyDescriptor {
    pub(super) mode: Mode,
    pub(super) locator: [u8; 32],
    pub(super) salt: [u8; 32],
}

impl KeyDescriptor {
    pub(super) fn from_header(header: &Header) -> Self {
        Self {
            mode: header.mode,
            locator: header.locator,
            salt: header.salt,
        }
    }

    pub(super) fn encode(&self) -> [u8; KEY_DESCRIPTOR_LEN] {
        let mut bytes = [0; KEY_DESCRIPTOR_LEN];
        bytes[0] = self.mode as u8;
        bytes[1..33].copy_from_slice(&self.locator);
        bytes[33..].copy_from_slice(&self.salt);
        bytes
    }

    fn decode(bytes: &[u8], offset: &mut usize) -> Result<Self, VaultError> {
        let mode = decode_mode(take_byte(bytes, offset)?)?;
        let locator = take_array::<32>(bytes, offset)?;
        let salt = take_array::<32>(bytes, offset)?;
        Ok(Self {
            mode,
            locator,
            salt,
        })
    }
}

/// Authenticated pre-commit migration state carried by the source header.
/// The tags hold no master material: `destination_key_tag` is keyed by the
/// source master's migration-intent derivation. `file_slot` is a source-keyed
/// opaque binding of the file-side path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct MigrationIntent {
    pub(super) source: KeyDescriptor,
    pub(super) destination: KeyDescriptor,
    pub(super) file_slot: [u8; 32],
    pub(super) destination_key_tag: [u8; 32],
}

impl MigrationIntent {
    fn encode(&self) -> [u8; MIGRATION_INTENT_LEN] {
        let mut bytes = [0; MIGRATION_INTENT_LEN];
        let source_start = 1;
        let destination_start = source_start + KEY_DESCRIPTOR_LEN;
        let file_slot_start = destination_start + KEY_DESCRIPTOR_LEN;
        let tag_start = file_slot_start + 32;
        bytes[0] = MIGRATION_INTENT_VERSION;
        bytes[source_start..destination_start].copy_from_slice(&self.source.encode());
        bytes[destination_start..file_slot_start].copy_from_slice(&self.destination.encode());
        bytes[file_slot_start..tag_start].copy_from_slice(&self.file_slot);
        bytes[tag_start..].copy_from_slice(&self.destination_key_tag);
        bytes
    }

    fn decode(bytes: &[u8], offset: &mut usize) -> Result<Self, VaultError> {
        let version = take_byte(bytes, offset)?;
        if version != MIGRATION_INTENT_VERSION {
            return Err(VaultError::UnsupportedVersion);
        }
        let source = KeyDescriptor::decode(bytes, offset)?;
        let destination = KeyDescriptor::decode(bytes, offset)?;
        let file_slot = take_array::<32>(bytes, offset)?;
        let destination_key_tag = take_array::<32>(bytes, offset)?;
        Ok(Self {
            source,
            destination,
            file_slot,
            destination_key_tag,
        })
    }
}

/// Authenticated post-commit cleanup evidence carried by the destination
/// header. `source_key_tag` is keyed by the destination master's cleanup
/// derivation, so no old master is stored in the database. `file_slot` is a
/// destination-keyed opaque binding of the file-side path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CleanupEvidence {
    pub(super) source: KeyDescriptor,
    pub(super) file_slot: [u8; 32],
    pub(super) source_key_tag: [u8; 32],
}

impl CleanupEvidence {
    fn encode(&self) -> [u8; CLEANUP_EVIDENCE_LEN] {
        let mut bytes = [0; CLEANUP_EVIDENCE_LEN];
        let source_start = 1;
        let file_slot_start = source_start + KEY_DESCRIPTOR_LEN;
        let tag_start = file_slot_start + 32;
        bytes[0] = CLEANUP_EVIDENCE_VERSION;
        bytes[source_start..file_slot_start].copy_from_slice(&self.source.encode());
        bytes[file_slot_start..tag_start].copy_from_slice(&self.file_slot);
        bytes[tag_start..].copy_from_slice(&self.source_key_tag);
        bytes
    }

    fn decode(bytes: &[u8], offset: &mut usize) -> Result<Self, VaultError> {
        let version = take_byte(bytes, offset)?;
        if version != CLEANUP_EVIDENCE_VERSION {
            return Err(VaultError::UnsupportedVersion);
        }
        let source = KeyDescriptor::decode(bytes, offset)?;
        let file_slot = take_array::<32>(bytes, offset)?;
        let source_key_tag = take_array::<32>(bytes, offset)?;
        Ok(Self {
            source,
            file_slot,
            source_key_tag,
        })
    }
}

/// Fixed-size authenticated ciphertext of the preserved stable index key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct WrappedIndexKey {
    nonce: [u8; RECORD_NONCE_LEN],
    ciphertext: [u8; WRAPPED_INDEX_CIPHERTEXT_LEN],
}

impl WrappedIndexKey {
    pub(super) fn new(
        nonce: [u8; RECORD_NONCE_LEN],
        ciphertext: [u8; WRAPPED_INDEX_CIPHERTEXT_LEN],
    ) -> Self {
        Self { nonce, ciphertext }
    }

    pub(super) fn nonce(&self) -> &[u8; RECORD_NONCE_LEN] {
        &self.nonce
    }

    pub(super) fn ciphertext(&self) -> &[u8; WRAPPED_INDEX_CIPHERTEXT_LEN] {
        &self.ciphertext
    }

    fn encode(&self) -> [u8; WRAPPED_INDEX_KEY_LEN] {
        let mut bytes = [0; WRAPPED_INDEX_KEY_LEN];
        bytes[0] = WRAPPED_INDEX_KEY_VERSION;
        bytes[1..1 + RECORD_NONCE_LEN].copy_from_slice(&self.nonce);
        bytes[1 + RECORD_NONCE_LEN..].copy_from_slice(&self.ciphertext);
        bytes
    }

    fn decode(bytes: &[u8], offset: &mut usize) -> Result<Self, VaultError> {
        let version = take_byte(bytes, offset)?;
        if version != WRAPPED_INDEX_KEY_VERSION {
            return Err(VaultError::UnsupportedVersion);
        }
        let nonce = take_array::<RECORD_NONCE_LEN>(bytes, offset)?;
        let ciphertext = take_array::<WRAPPED_INDEX_CIPHERTEXT_LEN>(bytes, offset)?;
        Ok(Self { nonce, ciphertext })
    }
}

/// Versioned authenticated public header. Legacy v1 provisioning/ready
/// headers remain encodable and decodable; v2 adds optional migration fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Header {
    pub(super) database_id: [u8; 32],
    pub(super) salt: [u8; 32],
    pub(super) locator: [u8; 32],
    pub(super) mode: Mode,
    version: u8,
    state: HeaderState,
    mac: Option<[u8; 32]>,
    wrapped_index_key: Option<WrappedIndexKey>,
    migration_intent: Option<MigrationIntent>,
    cleanup_evidence: Option<CleanupEvidence>,
}

pub(super) struct HeaderPrefix {
    bytes: [u8; MAX_HEADER_PREFIX_LEN],
    len: usize,
}

impl HeaderPrefix {
    pub(super) fn as_slice(&self) -> &[u8] {
        &self.bytes[..self.len]
    }

    pub(super) fn len(&self) -> usize {
        self.len
    }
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
            version: HEADER_VERSION_V1,
            state: HeaderState::Provisioning,
            mac: None,
            wrapped_index_key: None,
            migration_intent: None,
            cleanup_evidence: None,
        }
    }

    /// Creates an unsigned ready header for a destination generation. Call
    /// `ready` after authenticating the final encoded prefix.
    pub(super) fn unsigned_ready(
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
            version: HEADER_VERSION_V1,
            state: HeaderState::Ready,
            mac: None,
            wrapped_index_key: None,
            migration_intent: None,
            cleanup_evidence: None,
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

    #[cfg(test)]
    pub(super) fn version(&self) -> u8 {
        self.version
    }

    pub(super) fn mac(&self) -> Option<[u8; 32]> {
        self.mac
    }

    pub(super) fn descriptor(&self) -> KeyDescriptor {
        KeyDescriptor::from_header(self)
    }

    pub(super) fn wrapped_index_key(&self) -> Option<WrappedIndexKey> {
        self.wrapped_index_key
    }

    pub(super) fn migration_intent(&self) -> Option<MigrationIntent> {
        self.migration_intent
    }

    pub(super) fn cleanup_evidence(&self) -> Option<CleanupEvidence> {
        self.cleanup_evidence
    }

    pub(super) fn with_wrapped_index_key(&self, wrapped: WrappedIndexKey) -> Self {
        Self {
            version: HEADER_VERSION_V2,
            mac: None,
            wrapped_index_key: Some(wrapped),
            ..*self
        }
    }

    pub(super) fn with_migration_intent(&self, intent: MigrationIntent) -> Self {
        Self {
            version: HEADER_VERSION_V2,
            mac: None,
            migration_intent: Some(intent),
            ..*self
        }
    }

    pub(super) fn with_cleanup_evidence(&self, evidence: CleanupEvidence) -> Self {
        Self {
            version: HEADER_VERSION_V2,
            mac: None,
            cleanup_evidence: Some(evidence),
            ..*self
        }
    }

    pub(super) fn without_cleanup_evidence(&self) -> Self {
        Self {
            mac: None,
            cleanup_evidence: None,
            ..*self
        }
    }

    fn has_sections(&self) -> bool {
        self.wrapped_index_key.is_some()
            || self.migration_intent.is_some()
            || self.cleanup_evidence.is_some()
    }

    fn validate(&self) -> Result<(), VaultError> {
        if self.version != HEADER_VERSION_V1 && self.version != HEADER_VERSION_V2 {
            return Err(VaultError::Corrupt);
        }
        match self.state {
            HeaderState::Provisioning => {
                if self.version != HEADER_VERSION_V1 || self.mac.is_some() || self.has_sections() {
                    return Err(VaultError::Corrupt);
                }
            }
            HeaderState::Ready => {
                if self.version == HEADER_VERSION_V1 && self.has_sections() {
                    return Err(VaultError::Corrupt);
                }
                if self.migration_intent.is_some() && self.cleanup_evidence.is_some() {
                    return Err(VaultError::Corrupt);
                }
                if self.cleanup_evidence.is_some() && self.wrapped_index_key.is_none() {
                    return Err(VaultError::Corrupt);
                }
            }
        }
        if let Some(intent) = self.migration_intent {
            if intent.source != KeyDescriptor::from_header(self)
                || intent.source.mode == intent.destination.mode
            {
                return Err(VaultError::Corrupt);
            }
        }
        if let Some(evidence) = self.cleanup_evidence {
            if evidence.source.mode == self.mode {
                return Err(VaultError::Corrupt);
            }
        }
        Ok(())
    }

    pub(super) fn prefix(&self) -> Result<HeaderPrefix, VaultError> {
        self.validate()?;
        let mut bytes = [0; MAX_HEADER_PREFIX_LEN];
        let mut offset = 0;
        bytes[offset..offset + HEADER_MAGIC.len()].copy_from_slice(HEADER_MAGIC);
        offset += HEADER_MAGIC.len();
        bytes[offset] = self.version;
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
        offset += 32;

        if self.version == HEADER_VERSION_V2 {
            let mut flags = 0;
            if self.wrapped_index_key.is_some() {
                flags |= FLAG_WRAPPED_INDEX_KEY;
            }
            if self.migration_intent.is_some() {
                flags |= FLAG_MIGRATION_INTENT;
            }
            if self.cleanup_evidence.is_some() {
                flags |= FLAG_CLEANUP_EVIDENCE;
            }
            bytes[offset] = flags;
            offset += 1;
            if let Some(wrapped) = self.wrapped_index_key {
                let encoded = wrapped.encode();
                bytes[offset..offset + encoded.len()].copy_from_slice(&encoded);
                offset += encoded.len();
            }
            if let Some(intent) = self.migration_intent {
                let encoded = intent.encode();
                bytes[offset..offset + encoded.len()].copy_from_slice(&encoded);
                offset += encoded.len();
            }
            if let Some(evidence) = self.cleanup_evidence {
                let encoded = evidence.encode();
                bytes[offset..offset + encoded.len()].copy_from_slice(&encoded);
                offset += encoded.len();
            }
        }
        Ok(HeaderPrefix { bytes, len: offset })
    }

    pub(super) fn encode_provisioning(&self) -> Result<[u8; HEADER_PREFIX_LEN], VaultError> {
        if self.state != HeaderState::Provisioning || self.mac.is_some() {
            return Err(VaultError::Corrupt);
        }
        let prefix = self.prefix()?;
        if prefix.len() != HEADER_PREFIX_LEN {
            return Err(VaultError::Corrupt);
        }
        let mut bytes = [0; HEADER_PREFIX_LEN];
        bytes.copy_from_slice(prefix.as_slice());
        Ok(bytes)
    }

    pub(super) fn encode_ready(&self) -> Result<Vec<u8>, VaultError> {
        if self.state != HeaderState::Ready {
            return Err(VaultError::Corrupt);
        }
        let mac = self.mac.ok_or(VaultError::Corrupt)?;
        let prefix = self.prefix()?;
        let mut bytes = vec![0; prefix.len() + HEADER_MAC_LEN];
        bytes[..prefix.len()].copy_from_slice(prefix.as_slice());
        bytes[prefix.len()..].copy_from_slice(&mac);
        Ok(bytes)
    }
}

pub(super) fn decode_header(bytes: &[u8]) -> Result<Header, VaultError> {
    if bytes.len() < HEADER_MAGIC.len() + 1
        || bytes.get(..HEADER_MAGIC.len()) != Some(&HEADER_MAGIC[..])
    {
        return Err(VaultError::Corrupt);
    }
    let version = bytes[HEADER_MAGIC.len()];
    match version {
        HEADER_VERSION_V1 => decode_v1(bytes),
        HEADER_VERSION_V2 => decode_v2(bytes),
        _ => Err(VaultError::UnsupportedVersion),
    }
}

fn decode_v1(bytes: &[u8]) -> Result<Header, VaultError> {
    if bytes.len() < HEADER_PREFIX_LEN {
        return Err(VaultError::Corrupt);
    }
    let state = match bytes[HEADER_MAGIC.len() + 1] {
        STATE_PROVISIONING if bytes.len() == HEADER_PREFIX_LEN => HeaderState::Provisioning,
        STATE_READY if bytes.len() == HEADER_PREFIX_LEN + HEADER_MAC_LEN => HeaderState::Ready,
        STATE_PROVISIONING | STATE_READY => return Err(VaultError::Corrupt),
        _ => return Err(VaultError::Corrupt),
    };
    let mode = decode_mode(bytes[HEADER_MAGIC.len() + 2])?;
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
    let header = Header {
        database_id,
        salt,
        locator,
        mode,
        version: HEADER_VERSION_V1,
        state,
        mac,
        wrapped_index_key: None,
        migration_intent: None,
        cleanup_evidence: None,
    };
    header.validate()?;
    Ok(header)
}

fn decode_v2(bytes: &[u8]) -> Result<Header, VaultError> {
    if bytes.len() < HEADER_PREFIX_LEN + 1 {
        return Err(VaultError::Corrupt);
    }
    let state = match bytes[HEADER_MAGIC.len() + 1] {
        STATE_READY => HeaderState::Ready,
        _ => return Err(VaultError::Corrupt),
    };
    let mode = decode_mode(bytes[HEADER_MAGIC.len() + 2])?;
    let mut offset = HEADER_MAGIC.len() + 3;
    let database_id = take_array::<32>(bytes, &mut offset)?;
    let salt = take_array::<32>(bytes, &mut offset)?;
    let locator = take_array::<32>(bytes, &mut offset)?;
    let flags = take_byte(bytes, &mut offset)?;
    if flags & !ALL_SECTION_FLAGS != 0 {
        return Err(VaultError::Corrupt);
    }
    let wrapped_index_key = if flags & FLAG_WRAPPED_INDEX_KEY != 0 {
        Some(WrappedIndexKey::decode(bytes, &mut offset)?)
    } else {
        None
    };
    let migration_intent = if flags & FLAG_MIGRATION_INTENT != 0 {
        Some(MigrationIntent::decode(bytes, &mut offset)?)
    } else {
        None
    };
    let cleanup_evidence = if flags & FLAG_CLEANUP_EVIDENCE != 0 {
        Some(CleanupEvidence::decode(bytes, &mut offset)?)
    } else {
        None
    };
    let mac = take_array::<32>(bytes, &mut offset)?;
    if offset != bytes.len() {
        return Err(VaultError::Corrupt);
    }
    let header = Header {
        database_id,
        salt,
        locator,
        mode,
        version: HEADER_VERSION_V2,
        state,
        mac: Some(mac),
        wrapped_index_key,
        migration_intent,
        cleanup_evidence,
    };
    header.validate()?;
    Ok(header)
}

fn decode_mode(value: u8) -> Result<Mode, VaultError> {
    match value {
        1 => Ok(Mode::System),
        2 => Ok(Mode::File),
        _ => Err(VaultError::Corrupt),
    }
}

fn take_byte(bytes: &[u8], offset: &mut usize) -> Result<u8, VaultError> {
    let value = *bytes.get(*offset).ok_or(VaultError::Corrupt)?;
    *offset = offset.checked_add(1).ok_or(VaultError::Corrupt)?;
    Ok(value)
}

fn take_array<const N: usize>(bytes: &[u8], offset: &mut usize) -> Result<[u8; N], VaultError> {
    let end = offset.checked_add(N).ok_or(VaultError::Corrupt)?;
    let source = bytes.get(*offset..end).ok_or(VaultError::Corrupt)?;
    let mut result = [0; N];
    result.copy_from_slice(source);
    *offset = end;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::{RECORD_NONCE_LEN, WRAPPED_INDEX_CIPHERTEXT_LEN};
    use super::*;
    use crate::custody::Mode;

    fn base(mode: Mode) -> Header {
        Header::unsigned_ready([1; 32], [2; 32], [3; 32], mode)
    }

    fn signed(header: Header) -> Header {
        header.ready([0x5A; 32])
    }

    fn wrapped() -> WrappedIndexKey {
        WrappedIndexKey::new([0x11; RECORD_NONCE_LEN], [0x22; WRAPPED_INDEX_CIPHERTEXT_LEN])
    }

    fn intent(source: &Header) -> MigrationIntent {
        MigrationIntent {
            source: KeyDescriptor::from_header(source),
            destination: KeyDescriptor {
                mode: Mode::System,
                locator: [0x31; 32],
                salt: [0x32; 32],
            },
            file_slot: [0x34; 32],
            destination_key_tag: [0x33; 32],
        }
    }

    fn cleanup(source: KeyDescriptor) -> CleanupEvidence {
        CleanupEvidence {
            source,
            file_slot: [0x45; 32],
            source_key_tag: [0x44; 32],
        }
    }

    #[test]
    fn legacy_v1_provisioning_and_ready_roundtrip() {
        let pending = Header::provisioning([1; 32], [2; 32], [3; 32], Mode::File);
        let encoded = pending.encode_provisioning().unwrap();
        assert_eq!(encoded.len(), HEADER_PREFIX_LEN);
        assert_eq!(decode_header(&encoded).unwrap(), pending);

        let ready = signed(base(Mode::System));
        let encoded = ready.encode_ready().unwrap();
        assert_eq!(encoded.len(), HEADER_PREFIX_LEN + HEADER_MAC_LEN);
        let decoded = decode_header(&encoded).unwrap();
        assert_eq!(decoded, ready);
        assert_eq!(decoded.version(), HEADER_VERSION_V1);
    }

    #[test]
    fn v2_wrapped_intent_and_cleanup_roundtrip() {
        let with_wrapped = signed(base(Mode::File).with_wrapped_index_key(wrapped()));
        let decoded = decode_header(&with_wrapped.encode_ready().unwrap()).unwrap();
        assert_eq!(decoded, with_wrapped);
        assert!(decoded.wrapped_index_key().is_some());

        let source = base(Mode::File);
        let with_intent = signed(
            source
                .with_wrapped_index_key(wrapped())
                .with_migration_intent(intent(&source)),
        );
        let decoded = decode_header(&with_intent.encode_ready().unwrap()).unwrap();
        assert_eq!(decoded, with_intent);
        assert_eq!(
            decoded.migration_intent().unwrap().file_slot,
            [0x34; 32]
        );

        let source = KeyDescriptor::from_header(&base(Mode::File));
        let destination = base(Mode::System);
        let with_cleanup = signed(
            destination
                .with_wrapped_index_key(wrapped())
                .with_cleanup_evidence(cleanup(source)),
        );
        let decoded = decode_header(&with_cleanup.encode_ready().unwrap()).unwrap();
        assert_eq!(decoded, with_cleanup);
        assert_eq!(decoded.cleanup_evidence().unwrap().file_slot, [0x45; 32]);

        let cleared = with_cleanup.without_cleanup_evidence();
        let committed = signed(cleared);
        assert_eq!(committed.version(), HEADER_VERSION_V2);
        assert!(committed.cleanup_evidence().is_none());
        assert!(committed.wrapped_index_key().is_some());
        assert_eq!(
            decode_header(&committed.encode_ready().unwrap()).unwrap(),
            committed
        );
    }

    #[test]
    fn v2_empty_ready_roundtrips_without_downgrading_version() {
        let empty = signed(base(Mode::System));
        let encoded = empty.encode_ready().unwrap();
        let mut v2 = encoded.clone();
        v2[8] = HEADER_VERSION_V2;
        v2.insert(HEADER_PREFIX_LEN, 0);
        let decoded = decode_header(&v2).unwrap();
        assert_eq!(decoded.version(), HEADER_VERSION_V2);
        assert_eq!(decoded.mac(), empty.mac());
        assert_eq!(decoded.migration_intent(), None);
        assert_eq!(decoded.cleanup_evidence(), None);
        assert_eq!(decoded.wrapped_index_key(), None);
    }

    #[test]
    fn invalid_v2_section_combinations_are_rejected() {
        let source = base(Mode::File);
        let both = signed(
            source
                .with_wrapped_index_key(wrapped())
                .with_migration_intent(intent(&source))
                .with_cleanup_evidence(cleanup(KeyDescriptor::from_header(&base(Mode::System)))),
        );
        assert!(both.encode_ready().is_err());

        let cleanup_without_wrapped = signed(
            base(Mode::System).with_cleanup_evidence(cleanup(KeyDescriptor::from_header(&source))),
        );
        assert!(cleanup_without_wrapped.encode_ready().is_err());

        let source_descriptor = KeyDescriptor::from_header(&base(Mode::File));
        let mut mismatched = source.with_migration_intent(intent(&source));
        mismatched.migration_intent = Some(MigrationIntent {
            source: KeyDescriptor {
                locator: [9; 32],
                ..source_descriptor
            },
            ..intent(&source)
        });
        assert!(signed(mismatched).encode_ready().is_err());

        let same_mode = source.with_migration_intent(MigrationIntent {
            destination: KeyDescriptor {
                mode: Mode::File,
                ..intent(&source).destination
            },
            ..intent(&source)
        });
        assert!(signed(same_mode).encode_ready().is_err());
    }

    #[test]
    fn truncated_oversized_and_malformed_headers_are_rejected() {
        let ready = signed(base(Mode::System));
        let encoded = ready.encode_ready().unwrap();

        assert_eq!(decode_header(&encoded[..encoded.len() - 1]), Err(VaultError::Corrupt));
        let mut oversized = encoded.clone();
        oversized.push(0);
        assert_eq!(decode_header(&oversized), Err(VaultError::Corrupt));

        let mut bad_version = encoded.clone();
        bad_version[8] = 3;
        assert_eq!(
            decode_header(&bad_version),
            Err(VaultError::UnsupportedVersion)
        );

        let mut bad_magic = encoded;
        bad_magic[0] ^= 1;
        assert_eq!(decode_header(&bad_magic), Err(VaultError::Corrupt));

        let mut provisioning = Header::provisioning([1; 32], [2; 32], [3; 32], Mode::System)
            .encode_provisioning()
            .unwrap();
        provisioning[8] = HEADER_VERSION_V2;
        assert_eq!(decode_header(&provisioning), Err(VaultError::Corrupt));
    }

    #[test]
    fn v2_unknown_flags_and_nested_versions_fail_closed() {
        let ready = signed(base(Mode::System).with_wrapped_index_key(wrapped()));
        let mut bytes = ready.encode_ready().unwrap();
        bytes[HEADER_PREFIX_LEN] |= 0x80;
        assert_eq!(decode_header(&bytes), Err(VaultError::Corrupt));

        let mut bytes = signed(base(Mode::System).with_wrapped_index_key(wrapped()))
            .encode_ready()
            .unwrap();
        bytes[HEADER_PREFIX_LEN + 1] = 2;
        assert_eq!(
            decode_header(&bytes),
            Err(VaultError::UnsupportedVersion)
        );

        let source = base(Mode::File);
        let mut bytes = signed(source.with_migration_intent(intent(&source)))
            .encode_ready()
            .unwrap();
        let intent_start = HEADER_PREFIX_LEN + 1;
        bytes[intent_start] = 2;
        assert_eq!(
            decode_header(&bytes),
            Err(VaultError::UnsupportedVersion)
        );

        let source = KeyDescriptor::from_header(&base(Mode::File));
        let mut bytes = signed(
            base(Mode::System)
                .with_wrapped_index_key(wrapped())
                .with_cleanup_evidence(cleanup(source)),
        )
        .encode_ready()
        .unwrap();
        let cleanup_start = HEADER_PREFIX_LEN + 1 + WRAPPED_INDEX_KEY_LEN;
        bytes[cleanup_start] = 2;
        assert_eq!(
            decode_header(&bytes),
            Err(VaultError::UnsupportedVersion)
        );
    }

    #[test]
    fn encoding_rejects_invalid_state_and_stale_shapes() {
        let pending = Header::provisioning([1; 32], [2; 32], [3; 32], Mode::System);
        assert!(pending.ready([0; 32]).encode_provisioning().is_err());
        assert!(pending.encode_ready().is_err());
        let modified = pending.with_wrapped_index_key(wrapped());
        assert!(modified.encode_provisioning().is_err());
    }
}
