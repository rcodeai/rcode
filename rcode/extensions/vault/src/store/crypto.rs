use crate::store::format::{
    CleanupEvidence, Header, HeaderState, KeyDescriptor, MigrationIntent, WrappedIndexKey,
    AEAD_TAG_LEN, CLEANUP_EVIDENCE_VERSION, KEY_DESCRIPTOR_LEN, MAX_RECORD_LEN, MAX_VALUE_LEN,
    MIGRATION_INTENT_VERSION, MIN_RECORD_LEN, RECORD_NONCE_LEN, RECORD_OVERHEAD, RECORD_VERSION,
};
use chacha20poly1305::{
    aead::{Aead, KeyInit, Payload},
    XChaCha20Poly1305, XNonce,
};
use hkdf::Hkdf;
use hmac::{Hmac, Mac};
use rcode_vault_contract::{VaultError, VaultKey, VaultValue};
use sha2::Sha256;
use zeroize::Zeroizing;

const INDEX_LABEL: &[u8] = b"rcode.vault.index.v1";
const RECORD_LABEL: &[u8] = b"rcode.vault.record-key.v1";
const HEADER_LABEL: &[u8] = b"rcode.vault.header-key.v1";
const WRAP_KEY_LABEL: &[u8] = b"rcode.vault.index-wrap-key.v1";
const INTENT_KEY_LABEL: &[u8] = b"rcode.vault.migration-intent-key.v1";
const CLEANUP_KEY_LABEL: &[u8] = b"rcode.vault.migration-cleanup-key.v1";
const FILE_SLOT_KEY_LABEL: &[u8] = b"rcode.vault.file-slot-key.v1";
const RECORD_AAD_LABEL: &[u8] = b"rcode.vault.record.v1";
const WRAP_AAD_LABEL: &[u8] = b"rcode.vault.index-wrap.v1";
const INTENT_TAG_LABEL: &[u8] = b"rcode.vault.migration-intent.v1";
const CLEANUP_TAG_LABEL: &[u8] = b"rcode.vault.migration-cleanup.v1";
const FILE_SLOT_LABEL: &[u8] = b"rcode.vault.file-slot.v1";

const INDEX_KEY_LEN: usize = 32;
const WRAPPED_INDEX_CIPHERTEXT_LEN: usize = INDEX_KEY_LEN + AEAD_TAG_LEN;
const WRAP_AAD_LEN: usize = WRAP_AAD_LABEL.len() + 32 + KEY_DESCRIPTOR_LEN;

pub(super) struct Keys {
    index: Zeroizing<[u8; 32]>,
    record: Zeroizing<[u8; 32]>,
    header: Zeroizing<[u8; 32]>,
    wrap: Zeroizing<[u8; 32]>,
    intent: Zeroizing<[u8; 32]>,
    cleanup: Zeroizing<[u8; 32]>,
    file_slot: Zeroizing<[u8; 32]>,
}

impl Keys {
    pub(super) fn index_key(&self) -> &[u8; 32] {
        &*self.index
    }
}

pub(super) fn derive_keys(master: &[u8; 32], salt: &[u8; 32]) -> Result<Keys, VaultError> {
    let hkdf = Hkdf::<Sha256>::new(Some(salt), master);
    Ok(Keys {
        index: expand_key(&hkdf, INDEX_LABEL)?,
        record: expand_key(&hkdf, RECORD_LABEL)?,
        header: expand_key(&hkdf, HEADER_LABEL)?,
        wrap: expand_key(&hkdf, WRAP_KEY_LABEL)?,
        intent: expand_key(&hkdf, INTENT_KEY_LABEL)?,
        cleanup: expand_key(&hkdf, CLEANUP_KEY_LABEL)?,
        file_slot: expand_key(&hkdf, FILE_SLOT_KEY_LABEL)?,
    })
}

fn expand_key(hkdf: &Hkdf<Sha256>, label: &[u8]) -> Result<Zeroizing<[u8; 32]>, VaultError> {
    let mut key = Zeroizing::new([0; 32]);
    hkdf.expand(label, &mut key[..])
        .map_err(|_| VaultError::Corrupt)?;
    Ok(key)
}

/// Opaque authenticated binding of the file-side path for a migration.
/// The exact native path bytes never enter the database.
pub(super) fn file_slot(
    keys: &Keys,
    path: &std::path::Path,
) -> Result<[u8; 32], VaultError> {
    let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(&keys.file_slot[..])
        .map_err(|_| VaultError::Corrupt)?;
    let bytes = path.as_os_str().as_encoded_bytes();
    let len = u64::try_from(bytes.len()).map_err(|_| VaultError::Corrupt)?;
    mac.update(FILE_SLOT_LABEL);
    mac.update(&len.to_be_bytes());
    mac.update(bytes);
    Ok(finish_tag(mac))
}

fn header_hmac(keys: &Keys) -> Result<Hmac<Sha256>, VaultError> {
    <Hmac<Sha256> as Mac>::new_from_slice(&keys.header[..]).map_err(|_| VaultError::Corrupt)
}

pub(super) fn header_mac(keys: &Keys, header: &Header) -> Result<[u8; 32], VaultError> {
    let prefix = header.prefix()?;
    let mut mac = header_hmac(keys)?;
    mac.update(prefix.as_slice());
    Ok(finish_tag(mac))
}

pub(super) fn verify_header(keys: &Keys, header: &Header) -> Result<(), VaultError> {
    let tag = header.mac().ok_or(VaultError::Corrupt)?;
    let prefix = header.prefix()?;
    let mut mac = header_hmac(keys)?;
    mac.update(prefix.as_slice());
    mac.verify_slice(&tag).map_err(|_| VaultError::Corrupt)
}

fn finish_tag(mac: Hmac<Sha256>) -> [u8; 32] {
    let bytes = mac.finalize().into_bytes();
    let mut tag = [0; 32];
    tag.copy_from_slice(&bytes);
    tag
}

pub(super) fn record_index(keys: &Keys, key: &VaultKey) -> Result<[u8; 32], VaultError> {
    let namespace = key.namespace().as_bytes();
    let name = key.name().as_bytes();
    let namespace_len = (namespace.len() as u16).to_be_bytes();
    let name_len = (name.len() as u16).to_be_bytes();
    let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(&keys.index[..])
        .map_err(|_| VaultError::Corrupt)?;
    mac.update(INDEX_LABEL);
    mac.update(&namespace_len);
    mac.update(namespace);
    mac.update(&name_len);
    mac.update(name);
    Ok(finish_tag(mac))
}

pub(super) fn encrypt_record(
    keys: &Keys,
    database_id: &[u8; 32],
    index: &[u8; 32],
    plaintext: &[u8],
) -> Result<Vec<u8>, VaultError> {
    let cipher = XChaCha20Poly1305::new_from_slice(&keys.record[..])
        .map_err(|_| VaultError::Corrupt)?;
    let mut nonce = [0; RECORD_NONCE_LEN];
    getrandom::fill(&mut nonce).map_err(|_| VaultError::Io)?;
    let aad = associated_data(database_id, index);
    let ciphertext = cipher
        .encrypt(
            XNonce::from_slice(&nonce),
            Payload {
                msg: plaintext,
                aad: &aad,
            },
        )
        .map_err(|_| VaultError::Io)?;

    let mut record = Vec::with_capacity(RECORD_OVERHEAD + plaintext.len());
    record.push(RECORD_VERSION);
    record.extend_from_slice(&nonce);
    record.extend_from_slice(&ciphertext);
    Ok(record)
}

pub(super) fn decrypt_record(
    keys: &Keys,
    database_id: &[u8; 32],
    index: &[u8; 32],
    record: &[u8],
) -> Result<VaultValue, VaultError> {
    if !(MIN_RECORD_LEN..=MAX_RECORD_LEN).contains(&record.len()) {
        return Err(VaultError::Corrupt);
    }
    if record[0] != RECORD_VERSION {
        return Err(VaultError::UnsupportedVersion);
    }

    let cipher = XChaCha20Poly1305::new_from_slice(&keys.record[..])
        .map_err(|_| VaultError::Corrupt)?;
    let nonce_end = 1 + RECORD_NONCE_LEN;
    let aad = associated_data(database_id, index);
    let plaintext = cipher
        .decrypt(
            XNonce::from_slice(&record[1..nonce_end]),
            Payload {
                msg: &record[nonce_end..],
                aad: &aad,
            },
        )
        .map_err(|_| VaultError::Corrupt)?;
    let mut plaintext = Zeroizing::new(plaintext);
    if plaintext.is_empty() || plaintext.len() > MAX_VALUE_LEN {
        return Err(VaultError::Corrupt);
    }
    VaultValue::new(std::mem::take(&mut *plaintext)).map_err(|_| VaultError::Corrupt)
}

fn associated_data(database_id: &[u8; 32], index: &[u8; 32]) -> [u8; RECORD_AAD_LABEL.len() + 64] {
    let mut aad = [0; RECORD_AAD_LABEL.len() + 64];
    aad[..RECORD_AAD_LABEL.len()].copy_from_slice(RECORD_AAD_LABEL);
    let database_id_start = RECORD_AAD_LABEL.len();
    aad[database_id_start..database_id_start + 32].copy_from_slice(database_id);
    aad[database_id_start + 32..].copy_from_slice(index);
    aad
}

fn wrap_aad(header: &Header) -> [u8; WRAP_AAD_LEN] {
    let descriptor = KeyDescriptor::from_header(header).encode();
    let mut aad = [0; WRAP_AAD_LEN];
    let mut offset = 0;
    aad[offset..offset + WRAP_AAD_LABEL.len()].copy_from_slice(WRAP_AAD_LABEL);
    offset += WRAP_AAD_LABEL.len();
    aad[offset..offset + 32].copy_from_slice(&header.database_id);
    offset += 32;
    aad[offset..].copy_from_slice(&descriptor);
    aad
}

pub(super) fn wrap_index_key(
    destination_keys: &Keys,
    destination_header: &Header,
    index_key: &[u8; 32],
) -> Result<WrappedIndexKey, VaultError> {
    if destination_header.wrapped_index_key().is_some()
        || destination_header.state() != HeaderState::Ready
    {
        return Err(VaultError::Corrupt);
    }
    let cipher = XChaCha20Poly1305::new_from_slice(&destination_keys.wrap[..])
        .map_err(|_| VaultError::Corrupt)?;
    let mut nonce = [0; RECORD_NONCE_LEN];
    getrandom::fill(&mut nonce).map_err(|_| VaultError::Io)?;
    let aad = wrap_aad(destination_header);
    let ciphertext = cipher
        .encrypt(
            XNonce::from_slice(&nonce),
            Payload {
                msg: index_key,
                aad: &aad,
            },
        )
        .map_err(|_| VaultError::Io)?;
    let mut ciphertext_fixed = [0; WRAPPED_INDEX_CIPHERTEXT_LEN];
    if ciphertext.len() != ciphertext_fixed.len() {
        return Err(VaultError::Io);
    }
    ciphertext_fixed.copy_from_slice(&ciphertext);
    Ok(WrappedIndexKey::new(nonce, ciphertext_fixed))
}

pub(super) fn unwrap_index_key(
    keys: &Keys,
    header: &Header,
) -> Result<Zeroizing<[u8; 32]>, VaultError> {
    let wrapped = header.wrapped_index_key().ok_or(VaultError::Corrupt)?;
    let cipher =
        XChaCha20Poly1305::new_from_slice(&keys.wrap[..]).map_err(|_| VaultError::Corrupt)?;
    let aad = wrap_aad(header);
    let plaintext = cipher
        .decrypt(
            XNonce::from_slice(wrapped.nonce()),
            Payload {
                msg: wrapped.ciphertext(),
                aad: &aad,
            },
        )
        .map_err(|_| VaultError::Corrupt)?;
    let plaintext = Zeroizing::new(plaintext);
    if plaintext.len() != INDEX_KEY_LEN {
        return Err(VaultError::Corrupt);
    }
    let mut index = [0; INDEX_KEY_LEN];
    index.copy_from_slice(&plaintext[..]);
    Ok(Zeroizing::new(index))
}

pub(super) fn resolve_index_key(mut keys: Keys, header: &Header) -> Result<Keys, VaultError> {
    if header.wrapped_index_key().is_some() {
        let index = unwrap_index_key(&keys, header)?;
        keys.index = index;
    }
    Ok(keys)
}

pub(super) fn derive_store_keys(master: &[u8; 32], header: &Header) -> Result<Keys, VaultError> {
    let keys = derive_keys(master, &header.salt)?;
    verify_header(&keys, header)?;
    resolve_index_key(keys, header)
}

fn intent_hmac(
    keys: &Keys,
    database_id: &[u8; 32],
    source: &KeyDescriptor,
    destination: &KeyDescriptor,
    file_slot: &[u8; 32],
    candidate_master: &[u8; 32],
) -> Result<Hmac<Sha256>, VaultError> {
    let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(&keys.intent[..])
        .map_err(|_| VaultError::Corrupt)?;
    mac.update(INTENT_TAG_LABEL);
    mac.update(&[MIGRATION_INTENT_VERSION]);
    mac.update(database_id);
    mac.update(&source.encode());
    mac.update(&destination.encode());
    mac.update(file_slot);
    mac.update(candidate_master);
    Ok(mac)
}

pub(super) fn create_migration_intent(
    source_keys: &Keys,
    source_header: &Header,
    destination: KeyDescriptor,
    candidate_destination_master: &[u8; 32],
    file_slot: [u8; 32],
) -> Result<MigrationIntent, VaultError> {
    if source_header.state() != HeaderState::Ready {
        return Err(VaultError::Corrupt);
    }
    let source = KeyDescriptor::from_header(source_header);
    if source.mode == destination.mode {
        return Err(VaultError::Corrupt);
    }
    let mac = intent_hmac(
        source_keys,
        &source_header.database_id,
        &source,
        &destination,
        &file_slot,
        candidate_destination_master,
    )?;
    Ok(MigrationIntent {
        source,
        destination,
        file_slot,
        destination_key_tag: finish_tag(mac),
    })
}

pub(super) fn verify_migration_intent_candidate(
    source_keys: &Keys,
    intent_header: &Header,
    candidate_destination_master: &[u8; 32],
) -> Result<(), VaultError> {
    verify_header(source_keys, intent_header)?;
    let intent = intent_header
        .migration_intent()
        .ok_or(VaultError::Corrupt)?;
    let source = KeyDescriptor::from_header(intent_header);
    if intent.source != source || intent.source.mode == intent.destination.mode {
        return Err(VaultError::Corrupt);
    }
    let mac = intent_hmac(
        source_keys,
        &intent_header.database_id,
        &intent.source,
        &intent.destination,
        &intent.file_slot,
        candidate_destination_master,
    )?;
    mac.verify_slice(&intent.destination_key_tag)
        .map_err(|_| VaultError::Corrupt)
}

fn cleanup_hmac(
    keys: &Keys,
    database_id: &[u8; 32],
    destination: &KeyDescriptor,
    source: &KeyDescriptor,
    file_slot: &[u8; 32],
    candidate_old_master: &[u8; 32],
) -> Result<Hmac<Sha256>, VaultError> {
    let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(&keys.cleanup[..])
        .map_err(|_| VaultError::Corrupt)?;
    mac.update(CLEANUP_TAG_LABEL);
    mac.update(&[CLEANUP_EVIDENCE_VERSION]);
    mac.update(database_id);
    mac.update(&destination.encode());
    mac.update(&source.encode());
    mac.update(file_slot);
    mac.update(candidate_old_master);
    Ok(mac)
}

pub(super) fn create_cleanup_evidence(
    destination_keys: &Keys,
    destination_header: &Header,
    source: KeyDescriptor,
    old_master: &[u8; 32],
    file_slot: [u8; 32],
) -> Result<CleanupEvidence, VaultError> {
    if destination_header.state() != HeaderState::Ready {
        return Err(VaultError::Corrupt);
    }
    let destination = KeyDescriptor::from_header(destination_header);
    if source.mode == destination.mode {
        return Err(VaultError::Corrupt);
    }
    let mac = cleanup_hmac(
        destination_keys,
        &destination_header.database_id,
        &destination,
        &source,
        &file_slot,
        old_master,
    )?;
    Ok(CleanupEvidence {
        source,
        file_slot,
        source_key_tag: finish_tag(mac),
    })
}

pub(super) fn verify_cleanup_candidate(
    destination_keys: &Keys,
    destination_header: &Header,
    candidate_old_master: &[u8; 32],
) -> Result<(), VaultError> {
    verify_header(destination_keys, destination_header)?;
    let evidence = destination_header
        .cleanup_evidence()
        .ok_or(VaultError::Corrupt)?;
    let destination = KeyDescriptor::from_header(destination_header);
    if evidence.source.mode == destination.mode {
        return Err(VaultError::Corrupt);
    }
    let mac = cleanup_hmac(
        destination_keys,
        &destination_header.database_id,
        &destination,
        &evidence.source,
        &evidence.file_slot,
        candidate_old_master,
    )?;
    mac.verify_slice(&evidence.source_key_tag)
        .map_err(|_| VaultError::Corrupt)
}

#[cfg(test)]
mod tests {
    use super::{
        create_cleanup_evidence, create_migration_intent, decrypt_record, derive_keys,
        derive_store_keys, encrypt_record, file_slot, header_mac, record_index, unwrap_index_key,
        verify_cleanup_candidate, verify_header, verify_migration_intent_candidate,
        wrap_index_key, Keys,
    };
    use crate::custody::Mode;
    use crate::store::format::{
        decode_header, CleanupEvidence, Header, KeyDescriptor, MigrationIntent, WrappedIndexKey,
    };
    use rcode_vault_contract::{VaultError, VaultKey};
    use std::path::Path;
    use zeroize::Zeroizing;

    fn ready_header(
        database_id: [u8; 32],
        salt: [u8; 32],
        locator: [u8; 32],
        mode: Mode,
    ) -> Header {
        Header::unsigned_ready(database_id, salt, locator, mode)
    }

    fn sign(keys: &Keys, header: Header) -> Header {
        let mac = header_mac(keys, &header).unwrap();
        header.ready(mac)
    }

    fn committed(keys: &Keys, header: Header) -> Header {
        decode_header(&sign(keys, header).encode_ready().unwrap()).unwrap()
    }

    #[test]
    fn legacy_index_and_records_roundtrip_under_existing_format() {
        let database_id = [0x01; 32];
        let salt = [0x02; 32];
        let locator = [0x03; 32];
        let master = Zeroizing::new([0x04; 32]);
        let keys = derive_keys(&master, &salt).unwrap();
        let header = sign(
            &keys,
            ready_header(database_id, salt, locator, Mode::System),
        );
        let decoded = decode_header(&header.encode_ready().unwrap()).unwrap();
        assert_eq!(decoded.version(), 1);
        let opened = derive_store_keys(&master, &decoded).unwrap();
        assert_eq!(opened.index_key(), keys.index_key());

        let key = VaultKey::new("provider", "identity").unwrap();
        let index = record_index(&opened, &key).unwrap();
        let encrypted = encrypt_record(&opened, &database_id, &index, b"legacy-value").unwrap();
        let value = decrypt_record(&opened, &database_id, &index, &encrypted).unwrap();
        assert_eq!(value.expose(), b"legacy-value");

        let mut tampered = header.encode_ready().unwrap();
        tampered[50] ^= 1;
        let tampered = decode_header(&tampered).unwrap();
        assert!(matches!(
            verify_header(&keys, &tampered),
            Err(VaultError::Corrupt)
        ));
        assert!(matches!(
            derive_store_keys(&master, &tampered),
            Err(VaultError::Corrupt)
        ));
    }

    #[test]
    fn wrapped_index_key_roundtrips_and_binds_database_and_destination() {
        let database_id = [0x10; 32];
        let salt = [0x11; 32];
        let locator = [0x12; 32];
        let master = Zeroizing::new([0x13; 32]);
        let keys = derive_keys(&master, &salt).unwrap();
        let unsigned = ready_header(database_id, salt, locator, Mode::System);
        let index_key = [0x14; 32];

        let wrapped = wrap_index_key(&keys, &unsigned, &index_key).unwrap();
        let second = wrap_index_key(&keys, &unsigned, &index_key).unwrap();
        assert_ne!(wrapped.nonce(), second.nonce());
        assert!(wrap_index_key(
            &keys,
            &unsigned.with_wrapped_index_key(wrapped),
            &index_key
        )
        .is_err());

        let header = committed(&keys, unsigned.with_wrapped_index_key(wrapped));
        assert_eq!(header.version(), 2);
        assert_eq!(&*unwrap_index_key(&keys, &header).unwrap(), &index_key);
        let resolved = derive_store_keys(&master, &header).unwrap();
        assert_eq!(resolved.index_key(), &index_key);

        let mut changed_ciphertext = *wrapped.ciphertext();
        changed_ciphertext[0] ^= 1;
        let tampered_wrapped = WrappedIndexKey::new(*wrapped.nonce(), changed_ciphertext);
        assert!(matches!(
            unwrap_index_key(&keys, &unsigned.with_wrapped_index_key(tampered_wrapped)),
            Err(VaultError::Corrupt)
        ));

        let other_database = ready_header([0x90; 32], salt, locator, Mode::System)
            .with_wrapped_index_key(wrapped);
        assert!(matches!(
            unwrap_index_key(&keys, &other_database),
            Err(VaultError::Corrupt)
        ));
        let other_destination = ready_header(database_id, salt, [0x91; 32], Mode::System)
            .with_wrapped_index_key(wrapped);
        assert!(matches!(
            unwrap_index_key(&keys, &other_destination),
            Err(VaultError::Corrupt)
        ));

        let wrong_master = Zeroizing::new([0x92; 32]);
        let wrong_keys = derive_keys(&wrong_master, &salt).unwrap();
        assert!(matches!(
            unwrap_index_key(&wrong_keys, &header),
            Err(VaultError::Corrupt)
        ));
    }

    #[test]
    fn migration_intent_roundtrips_and_rejects_tampered_candidates() {
        let database_id = [0x20; 32];
        let source_salt = [0x21; 32];
        let source_locator = [0x22; 32];
        let old_master = Zeroizing::new([0x23; 32]);
        let new_master = Zeroizing::new([0x24; 32]);
        let source = ready_header(database_id, source_salt, source_locator, Mode::File);
        let source_keys = derive_keys(&old_master, &source_salt).unwrap();
        let destination = KeyDescriptor {
            mode: Mode::System,
            locator: [0x25; 32],
            salt: [0x26; 32],
        };

        let intent = {
            let slot = file_slot(&source_keys, Path::new("vault.key")).unwrap();
            let intent =
                create_migration_intent(&source_keys, &source, destination, &new_master, slot)
                    .unwrap();
            assert_eq!(intent.file_slot, slot);
            intent
        };
        assert_eq!(intent.source, KeyDescriptor::from_header(&source));
        assert_eq!(intent.destination, destination);
        assert!(create_migration_intent(
            &source_keys,
            &source,
            KeyDescriptor {
                mode: Mode::File,
                ..destination
            },
            &new_master,
            intent.file_slot,
        )
        .is_err());

        let intent_header = committed(&source_keys, source.with_migration_intent(intent));
        assert_eq!(intent_header.version(), 2);
        verify_migration_intent_candidate(&source_keys, &intent_header, &new_master).unwrap();
        assert!(matches!(
            verify_migration_intent_candidate(&source_keys, &intent_header, &[0x27; 32]),
            Err(VaultError::Corrupt)
        ));

        let mut bad_tag = intent;
        bad_tag.destination_key_tag[0] ^= 1;
        let signed_bad_tag = sign(&source_keys, source.with_migration_intent(bad_tag));
        assert!(matches!(
            verify_migration_intent_candidate(&source_keys, &signed_bad_tag, &new_master),
            Err(VaultError::Corrupt)
        ));

        let mut bad_slot = intent;
        bad_slot.file_slot[0] ^= 1;
        let signed_bad_slot = sign(&source_keys, source.with_migration_intent(bad_slot));
        assert!(matches!(
            verify_migration_intent_candidate(&source_keys, &signed_bad_slot, &new_master),
            Err(VaultError::Corrupt)
        ));

        let mut bad_destination = intent.destination;
        bad_destination.locator[0] ^= 1;
        let bad_descriptor = MigrationIntent {
            destination: bad_destination,
            ..intent
        };
        let signed_bad_descriptor = sign(&source_keys, source.with_migration_intent(bad_descriptor));
        assert!(matches!(
            verify_migration_intent_candidate(&source_keys, &signed_bad_descriptor, &new_master),
            Err(VaultError::Corrupt)
        ));

        let mut tampered_bytes = intent_header.encode_ready().unwrap();
        let last = tampered_bytes.len() - 1;
        tampered_bytes[last] ^= 1;
        let tampered_header = decode_header(&tampered_bytes).unwrap();
        assert!(matches!(
            verify_migration_intent_candidate(&source_keys, &tampered_header, &new_master),
            Err(VaultError::Corrupt)
        ));
    }

    #[test]
    fn cleanup_evidence_roundtrips_and_rejects_tampered_old_keys() {
        let database_id = [0x30; 32];
        let source_salt = [0x31; 32];
        let source_locator = [0x32; 32];
        let destination_salt = [0x33; 32];
        let destination_locator = [0x34; 32];
        let old_master = Zeroizing::new([0x35; 32]);
        let new_master = Zeroizing::new([0x36; 32]);

        let source = ready_header(database_id, source_salt, source_locator, Mode::File);
        let source_keys = derive_keys(&old_master, &source_salt).unwrap();
        let destination = ready_header(
            database_id,
            destination_salt,
            destination_locator,
            Mode::System,
        );
        let destination_keys = derive_keys(&new_master, &destination_salt).unwrap();
        let wrapped =
            wrap_index_key(&destination_keys, &destination, source_keys.index_key()).unwrap();
        let destination_with_wrapped = destination.with_wrapped_index_key(wrapped);
        let source_descriptor = KeyDescriptor::from_header(&source);
        let slot = file_slot(&destination_keys, Path::new("vault.key")).unwrap();
        let evidence = create_cleanup_evidence(
            &destination_keys,
            &destination_with_wrapped,
            source_descriptor,
            &old_master,
            slot,
        )
        .unwrap();
        assert_eq!(evidence.source, source_descriptor);
        assert_eq!(evidence.file_slot, slot);
        assert!(create_cleanup_evidence(
            &destination_keys,
            &destination_with_wrapped,
            KeyDescriptor {
                mode: Mode::System,
                ..source_descriptor
            },
            &old_master,
            slot,
        )
        .is_err());

        let header = committed(
            &destination_keys,
            destination_with_wrapped.with_cleanup_evidence(evidence),
        );
        assert!(header.cleanup_evidence().is_some());
        verify_cleanup_candidate(&destination_keys, &header, &old_master).unwrap();
        assert!(matches!(
            verify_cleanup_candidate(&destination_keys, &header, &[0x37; 32]),
            Err(VaultError::Corrupt)
        ));

        let wrong_master = Zeroizing::new([0x38; 32]);
        let wrong_destination_keys = derive_keys(&wrong_master, &destination_salt).unwrap();
        assert!(matches!(
            verify_cleanup_candidate(&wrong_destination_keys, &header, &old_master),
            Err(VaultError::Corrupt)
        ));

        let mut bad_tag = evidence;
        bad_tag.source_key_tag[0] ^= 1;
        let signed_bad_tag = sign(
            &destination_keys,
            destination_with_wrapped.with_cleanup_evidence(bad_tag),
        );
        assert!(matches!(
            verify_cleanup_candidate(&destination_keys, &signed_bad_tag, &old_master),
            Err(VaultError::Corrupt)
        ));

        let mut bad_slot = evidence;
        bad_slot.file_slot[0] ^= 1;
        let signed_bad_slot = sign(
            &destination_keys,
            destination_with_wrapped.with_cleanup_evidence(bad_slot),
        );
        assert!(matches!(
            verify_cleanup_candidate(&destination_keys, &signed_bad_slot, &old_master),
            Err(VaultError::Corrupt)
        ));

        let mut bad_source = source_descriptor;
        bad_source.locator[0] ^= 1;
        let bad_evidence = CleanupEvidence {
            source: bad_source,
            ..evidence
        };
        let signed_bad_source = sign(
            &destination_keys,
            destination_with_wrapped.with_cleanup_evidence(bad_evidence),
        );
        assert!(matches!(
            verify_cleanup_candidate(&destination_keys, &signed_bad_source, &old_master),
            Err(VaultError::Corrupt)
        ));

        let cleared = committed(&destination_keys, header.without_cleanup_evidence());
        assert!(cleared.cleanup_evidence().is_none());
        assert!(cleared.wrapped_index_key().is_some());
        let resolved = derive_store_keys(&new_master, &cleared).unwrap();
        assert_eq!(resolved.index_key(), source_keys.index_key());

        let key = VaultKey::new("provider", "identity").unwrap();
        let index = record_index(&source_keys, &key).unwrap();
        assert_eq!(record_index(&resolved, &key).unwrap(), index);
        let reencrypted = encrypt_record(&resolved, &database_id, &index, b"migrated").unwrap();
        let value = decrypt_record(&resolved, &database_id, &index, &reencrypted).unwrap();
        assert_eq!(value.expose(), b"migrated");
    }

    #[test]
    fn file_slot_is_keyed_and_path_bound() {
        let salt = [0x40; 32];
        let keys = derive_keys(&[0x41; 32], &salt).unwrap();
        let other_keys = derive_keys(&[0x42; 32], &salt).unwrap();
        let first = file_slot(&keys, Path::new("vault.key")).unwrap();
        let second = file_slot(&keys, Path::new("other.key")).unwrap();
        let other_key = file_slot(&other_keys, Path::new("vault.key")).unwrap();
        assert_ne!(first, second);
        assert_ne!(first, other_key);
        assert_eq!(first, file_slot(&keys, Path::new("vault.key")).unwrap());
    }
}
