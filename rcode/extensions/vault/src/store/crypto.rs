use crate::store::format::{
    Header, MAX_RECORD_LEN, MAX_VALUE_LEN, MIN_RECORD_LEN, RECORD_NONCE_LEN, RECORD_OVERHEAD,
    RECORD_VERSION,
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
const RECORD_AAD_LABEL: &[u8] = b"rcode.vault.record.v1";

pub(super) struct Keys {
    index: Zeroizing<[u8; 32]>,
    record: Zeroizing<[u8; 32]>,
    header: Zeroizing<[u8; 32]>,
}

pub(super) fn derive_keys(master: &[u8; 32], salt: &[u8; 32]) -> Result<Keys, VaultError> {
    let hkdf = Hkdf::<Sha256>::new(Some(salt), master);
    let mut index = Zeroizing::new([0; 32]);
    let mut record = Zeroizing::new([0; 32]);
    let mut header = Zeroizing::new([0; 32]);
    hkdf.expand(INDEX_LABEL, &mut index[..])
        .map_err(|_| VaultError::Corrupt)?;
    hkdf.expand(RECORD_LABEL, &mut record[..])
        .map_err(|_| VaultError::Corrupt)?;
    hkdf.expand(HEADER_LABEL, &mut header[..])
        .map_err(|_| VaultError::Corrupt)?;
    Ok(Keys {
        index,
        record,
        header,
    })
}

pub(super) fn header_mac(keys: &Keys, header: &Header) -> Result<[u8; 32], VaultError> {
    let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(&keys.header[..])
        .map_err(|_| VaultError::Corrupt)?;
    mac.update(&header.prefix());
    let bytes = mac.finalize().into_bytes();
    let mut tag = [0; 32];
    tag.copy_from_slice(&bytes);
    Ok(tag)
}

pub(super) fn verify_header(keys: &Keys, header: &Header) -> Result<(), VaultError> {
    let tag = header.mac().ok_or(VaultError::Corrupt)?;
    let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(&keys.header[..])
        .map_err(|_| VaultError::Corrupt)?;
    mac.update(&header.prefix());
    mac.verify_slice(&tag).map_err(|_| VaultError::Corrupt)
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
    let bytes = mac.finalize().into_bytes();
    let mut index = [0; 32];
    index.copy_from_slice(&bytes);
    Ok(index)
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
