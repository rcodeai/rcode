//! Explicit custody migration state machine (`VEX-API-05`).
//!
//! Every transition is authenticated and serialized under exclusive database
//! ownership: a source-authenticated intent before any destination key exists, one
//! durable redb commit replacing all records and the header with cleanup evidence,
//! read-back verification of the new generation, deletion of only the matching old
//! key with durable confirmation, and finally clearing the cleanup evidence.

use crate::config::VaultSettings;
use crate::custody::{self, Mode};
use crate::files::Directory;
use crate::store::crypto::{self, Keys};
use crate::store::engine::{
    initialize_write, map_storage_error, map_table_error, map_transaction_error, read_header,
    verify_records_table,
};
use crate::store::format::{
    Header, HeaderState, KeyDescriptor, HEADER_KEY, HEADER_TABLE, RECORDS_TABLE,
};
use crate::system::SystemStore;
use crate::warning::Notice;
use rcode_vault_contract::VaultError;
use redb::{Database, ReadableDatabase, ReadableTable};
use std::path::Path;
use std::sync::atomic::Ordering;
use zeroize::Zeroizing;

pub(super) fn open_existing(
    directory: &Directory,
    database: &Database,
    header: Header,
    settings: &VaultSettings,
    system: &dyn SystemStore,
    notice: &dyn Fn(Notice),
) -> Result<(Header, Keys), VaultError> {
    if header.state() != HeaderState::Ready {
        return Err(VaultError::Corrupt);
    }

    let target = settings
        .system_storage
        .map(|system| if system { Mode::System } else { Mode::File });

    // Reject an explicit custody request that conflicts with any pending migration
    // destination before touching a backend. A compatible explicit mode may recover
    // pending work; an already activated process rejects a conflicting later change.
    let pending_destination = if let Some(intent) = header.migration_intent() {
        Some(intent.destination.mode)
    } else if header.cleanup_evidence().is_some() {
        Some(header.mode)
    } else {
        None
    };
    if let Some(target) = target {
        match pending_destination {
            Some(destination) => {
                if destination != target {
                    return Err(VaultError::UnsafeStorage);
                }
            }
            None => {
                if settings.activated.load(Ordering::Acquire) && header.mode != target {
                    return Err(VaultError::UnsafeStorage);
                }
            }
        }
    }

    let mut resolved_migration = false;
    let (header, master, keys) = if header.migration_intent().is_some() {
        let source_master = load_required_master(directory, system, header.mode, &header.locator)?;
        let source_keys = crypto::derive_store_keys(&source_master, &header)?;
        let (committed_header, dest_master, dest_keys) = resume_intent(
            directory,
            database,
            &header,
            &source_master,
            &source_keys,
            &settings.key_path,
            system,
        )?;
        let (cleared_header, dest_keys) = verify_and_cleanup(
            directory,
            database,
            &committed_header,
            &dest_master,
            dest_keys,
            &settings.key_path,
            system,
            notice,
        )?;
        resolved_migration = true;
        (cleared_header, dest_master, dest_keys)
    } else if header.cleanup_evidence().is_some() {
        let dest_master = load_required_master(directory, system, header.mode, &header.locator)?;
        let dest_keys = crypto::derive_store_keys(&dest_master, &header)?;
        let evidence = header.cleanup_evidence().ok_or(VaultError::Corrupt)?;
        if evidence.file_slot != crypto::file_slot(&dest_keys, &settings.key_path)? {
            return Err(VaultError::UnsafeStorage);
        }
        verify_generation(database, &header, &dest_keys, None)?;
        let (cleared_header, dest_keys) = verify_and_cleanup(
            directory,
            database,
            &header,
            &dest_master,
            dest_keys,
            &settings.key_path,
            system,
            notice,
        )?;
        resolved_migration = true;
        (cleared_header, dest_master, dest_keys)
    } else {
        let master = load_required_master(directory, system, header.mode, &header.locator)?;
        let keys = crypto::derive_store_keys(&master, &header)?;
        (header, master, keys)
    };
    verify_records_table(database)?;

    match target {
        None => {
            if header.mode == Mode::File {
                notice(Notice::FileFallback);
            }
            settings.activated.store(true, Ordering::Release);
            Ok((header, keys))
        }
        Some(target) => {
            if header.mode == target {
                settings.activated.store(true, Ordering::Release);
                return Ok((header, keys));
            }
            if settings.activated.load(Ordering::Acquire) || resolved_migration {
                settings.activated.store(true, Ordering::Release);
                return Err(VaultError::UnsafeStorage);
            }
            let (migrated_header, migrated_keys) = migrate(
                directory,
                database,
                &header,
                &master,
                &keys,
                target,
                &settings.key_path,
                system,
                notice,
            )?;
            settings.activated.store(true, Ordering::Release);
            Ok((migrated_header, migrated_keys))
        }
    }
}

fn load_optional_master(
    directory: &Directory,
    system: &dyn SystemStore,
    mode: Mode,
    locator: &[u8; 32],
) -> Result<Option<Zeroizing<[u8; 32]>>, VaultError> {
    match mode {
        Mode::System => system.load_optional(locator),
        Mode::File => directory.read_key_optional(),
    }
}

fn load_required_master(
    directory: &Directory,
    system: &dyn SystemStore,
    mode: Mode,
    locator: &[u8; 32],
) -> Result<Zeroizing<[u8; 32]>, VaultError> {
    load_optional_master(directory, system, mode, locator)?.ok_or(VaultError::Corrupt)
}

fn random_32() -> Result<[u8; 32], VaultError> {
    let mut bytes = [0u8; 32];
    getrandom::fill(&mut bytes).map_err(|_| VaultError::Io)?;
    Ok(bytes)
}

fn fresh_destination(mode: Mode) -> Result<KeyDescriptor, VaultError> {
    Ok(KeyDescriptor {
        mode,
        locator: random_32()?,
        salt: random_32()?,
    })
}

fn source_base_header(intent_header: &Header, source: KeyDescriptor) -> Header {
    let base = Header::unsigned_ready(
        intent_header.database_id,
        source.salt,
        source.locator,
        source.mode,
    );
    match intent_header.wrapped_index_key() {
        Some(wrapped) => base.with_wrapped_index_key(wrapped),
        None => base,
    }
}

fn migrate(
    directory: &Directory,
    database: &Database,
    source_header: &Header,
    source_master: &Zeroizing<[u8; 32]>,
    source_keys: &Keys,
    target: Mode,
    key_path: &Path,
    system: &dyn SystemStore,
    notice: &dyn Fn(Notice),
) -> Result<(Header, Keys), VaultError> {
    if source_header.mode == target {
        return Err(VaultError::Corrupt);
    }
    // Confirmed system unavailability must fail before committing an intent so the
    // authoritative source generation remains normally usable.
    if target == Mode::System {
        match system.available() {
            Ok(true) => {}
            Ok(false) => return Err(VaultError::Unavailable),
            Err(error) => return Err(error),
        }
    }
    let destination = fresh_destination(target)?;
    let dest_master = custody::generate_master()?;
    let file_slot = crypto::file_slot(source_keys, key_path)?;
    let intent = crypto::create_migration_intent(
        source_keys,
        source_header,
        destination,
        &dest_master,
        file_slot,
    )?;
    let unsigned = source_header.with_migration_intent(intent);
    let mac = crypto::header_mac(source_keys, &unsigned)?;
    let intent_header = unsigned.ready(mac);
    commit_header_expect(directory, database, source_header, &intent_header)?;
    directory.sync()?;

    match load_optional_master(directory, system, target, &destination.locator)? {
        Some(existing) => {
            verify_destination_candidate(source_keys, &intent_header, &existing)?;
            if custody::verify_master(&dest_master, &existing).is_err() {
                return Err(VaultError::UnsafeStorage);
            }
            if target == Mode::File {
                directory.sync_key()?;
            }
        }
        None => create_destination_key(directory, system, &destination, &dest_master)?,
    }

    let (committed_header, dest_keys) = finalize_generation(
        directory,
        database,
        &intent_header,
        source_master,
        source_keys,
        &dest_master,
        key_path,
    )?;
    verify_and_cleanup(
        directory,
        database,
        &committed_header,
        &dest_master,
        dest_keys,
        key_path,
        system,
        notice,
    )
}

fn resume_intent(
    directory: &Directory,
    database: &Database,
    intent_header: &Header,
    source_master: &Zeroizing<[u8; 32]>,
    source_keys: &Keys,
    key_path: &Path,
    system: &dyn SystemStore,
) -> Result<(Header, Zeroizing<[u8; 32]>, Keys), VaultError> {
    let intent = intent_header
        .migration_intent()
        .ok_or(VaultError::Corrupt)?;
    if intent.source != intent_header.descriptor() || intent.source.mode == intent.destination.mode
    {
        return Err(VaultError::Corrupt);
    }
    let file_slot = crypto::file_slot(source_keys, key_path)?;
    if intent.file_slot != file_slot {
        return Err(VaultError::UnsafeStorage);
    }

    match load_optional_master(
        directory,
        system,
        intent.destination.mode,
        &intent.destination.locator,
    )? {
        Some(existing) => {
            verify_destination_candidate(source_keys, intent_header, &existing)?;
            if intent.destination.mode == Mode::File {
                directory.sync_key()?;
            }
            let (committed_header, dest_keys) = finalize_generation(
                directory,
                database,
                intent_header,
                source_master,
                source_keys,
                &existing,
                key_path,
            )?;
            Ok((committed_header, existing, dest_keys))
        }
        None => {
            // The destination is confirmed absent: the authenticated source may
            // durably replace the intent with a fresh candidate in the same direction.
            let fresh_master = custody::generate_master()?;
            let fresh_destination = fresh_destination(intent.destination.mode)?;
            if fresh_destination.mode == Mode::System {
                match system.available() {
                    Ok(true) => {}
                    Ok(false) => return Err(VaultError::Unavailable),
                    Err(error) => return Err(error),
                }
            }
            let source_base = source_base_header(intent_header, intent.source);
            let fresh_intent = crypto::create_migration_intent(
                source_keys,
                &source_base,
                fresh_destination,
                &fresh_master,
                file_slot,
            )?;
            let unsigned = source_base.with_migration_intent(fresh_intent);
            let mac = crypto::header_mac(source_keys, &unsigned)?;
            let fresh_header = unsigned.ready(mac);
            commit_header_expect(directory, database, intent_header, &fresh_header)?;
            directory.sync()?;
            create_destination_key(directory, system, &fresh_destination, &fresh_master)?;
            let (committed_header, dest_keys) = finalize_generation(
                directory,
                database,
                &fresh_header,
                source_master,
                source_keys,
                &fresh_master,
                key_path,
            )?;
            Ok((committed_header, fresh_master, dest_keys))
        }
    }
}

fn verify_destination_candidate(
    source_keys: &Keys,
    intent_header: &Header,
    candidate: &Zeroizing<[u8; 32]>,
) -> Result<(), VaultError> {
    crypto::verify_migration_intent_candidate(source_keys, intent_header, candidate)
        .map_err(|_| VaultError::UnsafeStorage)
}

fn create_destination_key(
    directory: &Directory,
    system: &dyn SystemStore,
    destination: &KeyDescriptor,
    master: &Zeroizing<[u8; 32]>,
) -> Result<(), VaultError> {
    match destination.mode {
        Mode::System => {
            match system.available() {
                Ok(true) => {}
                Ok(false) => return Err(VaultError::Unavailable),
                Err(error) => return Err(error),
            }
            system.create(&destination.locator, master)?;
            let readback = system
                .load_optional(&destination.locator)?
                .ok_or(VaultError::Corrupt)?;
            custody::verify_master(master, &readback)?;
            Ok(())
        }
        Mode::File => {
            directory.create_key(master)?;
            directory.sync_key()?;
            let readback = directory.read_key_optional()?.ok_or(VaultError::Corrupt)?;
            custody::verify_master(master, &readback)?;
            directory.sync_key()?;
            Ok(())
        }
    }
}

fn finalize_generation(
    directory: &Directory,
    database: &Database,
    intent_header: &Header,
    source_master: &Zeroizing<[u8; 32]>,
    source_keys: &Keys,
    dest_master: &Zeroizing<[u8; 32]>,
    key_path: &Path,
) -> Result<(Header, Keys), VaultError> {
    let intent = intent_header
        .migration_intent()
        .ok_or(VaultError::Corrupt)?;
    let destination = intent.destination;
    let dest_keys = crypto::derive_keys(dest_master, &destination.salt)?;
    let dest_unsigned = Header::unsigned_ready(
        intent_header.database_id,
        destination.salt,
        destination.locator,
        destination.mode,
    );
    let wrapped =
        crypto::wrap_index_key(&dest_keys, &dest_unsigned, source_keys.index_key())?;
    let file_slot = crypto::file_slot(&dest_keys, key_path)?;
    let evidence = crypto::create_cleanup_evidence(
        &dest_keys,
        &dest_unsigned,
        intent.source,
        source_master,
        file_slot,
    )?;
    let unsigned = dest_unsigned
        .with_wrapped_index_key(wrapped)
        .with_cleanup_evidence(evidence);
    let mac = crypto::header_mac(&dest_keys, &unsigned)?;
    let dest_header = unsigned.ready(mac);
    let count = reencrypt_and_commit(
        directory,
        database,
        intent_header,
        &dest_header,
        source_keys,
        &dest_keys,
    )?;

    // Read back and authenticate the committed destination before any old key
    // may be deleted. An uncertain read-back leaves both keys untouched.
    let stored = read_header(database)
        .map_err(|_| VaultError::OutcomeUnknown)?
        .ok_or(VaultError::OutcomeUnknown)?;
    if stored != dest_header {
        return Err(VaultError::OutcomeUnknown);
    }
    let stored_keys = crypto::derive_store_keys(dest_master, &stored)?;
    if stored_keys.index_key() != source_keys.index_key() {
        return Err(VaultError::Corrupt);
    }
    verify_generation(database, &stored, &stored_keys, Some(count))?;
    Ok((stored, stored_keys))
}

fn reencrypt_and_commit(
    directory: &Directory,
    database: &Database,
    intent_header: &Header,
    dest_header: &Header,
    source_keys: &Keys,
    dest_keys: &Keys,
) -> Result<usize, VaultError> {
    directory.verify_database_identity()?;
    let transaction = database
        .begin_write()
        .map_err(map_transaction_error)?;
    let mut transaction = transaction;
    initialize_write(&mut transaction)?;
    let expected = intent_header.encode_ready()?;
    {
        let metadata = transaction
            .open_table(HEADER_TABLE)
            .map_err(map_table_error)?;
        let current = metadata
            .get(HEADER_KEY)
            .map_err(map_storage_error)?
            .ok_or(VaultError::Corrupt)?;
        if current.value() != expected.as_slice() {
            return Err(VaultError::Corrupt);
        }
    }

    let database_id = intent_header.database_id;
    let indices: Vec<[u8; 32]> = {
        let table = transaction
            .open_table(RECORDS_TABLE)
            .map_err(map_table_error)?;
        let mut indices = Vec::new();
        for entry in table.iter().map_err(map_storage_error)? {
            let (key, _value) = entry.map_err(map_storage_error)?;
            let bytes = key.value();
            if bytes.len() != 32 {
                return Err(VaultError::Corrupt);
            }
            let mut index = [0u8; 32];
            index.copy_from_slice(bytes);
            indices.push(index);
        }
        indices
    };

    {
        let mut table = transaction
            .open_table(RECORDS_TABLE)
            .map_err(map_table_error)?;
        for index in &indices {
            let record = table
                .get(index.as_slice())
                .map_err(map_storage_error)?
                .ok_or(VaultError::Corrupt)?;
            let plaintext = crypto::decrypt_record(
                source_keys,
                &database_id,
                index,
                record.value(),
            )?;
            drop(record);
            let encrypted =
                crypto::encrypt_record(dest_keys, &database_id, index, plaintext.expose())?;
            table
                .insert(index.as_slice(), encrypted.as_slice())
                .map_err(map_storage_error)?;
        }
    }

    {
        let mut metadata = transaction
            .open_table(HEADER_TABLE)
            .map_err(map_table_error)?;
        let encoded = dest_header.encode_ready()?;
        metadata
            .insert(HEADER_KEY, encoded.as_slice())
            .map_err(map_storage_error)?;
    }

    directory.verify_database_identity()?;
    match transaction.commit() {
        Ok(()) => Ok(indices.len()),
        Err(_) => Err(VaultError::OutcomeUnknown),
    }
}

fn verify_generation(
    database: &Database,
    header: &Header,
    keys: &Keys,
    expected_count: Option<usize>,
) -> Result<(), VaultError> {
    crypto::verify_header(keys, header)?;
    let transaction = database
        .begin_read()
        .map_err(map_transaction_error)?;
    let table = transaction
        .open_table(RECORDS_TABLE)
        .map_err(map_table_error)?;
    let mut count = 0usize;
    for entry in table.iter().map_err(map_storage_error)? {
        let (key, value) = entry.map_err(map_storage_error)?;
        let bytes = key.value();
        if bytes.len() != 32 {
            return Err(VaultError::Corrupt);
        }
        let mut index = [0u8; 32];
        index.copy_from_slice(bytes);
        let _ = crypto::decrypt_record(keys, &header.database_id, &index, value.value())?;
        count += 1;
    }
    if let Some(expected) = expected_count {
        if count != expected {
            return Err(VaultError::Corrupt);
        }
    }
    Ok(())
}

fn verify_and_cleanup(
    directory: &Directory,
    database: &Database,
    dest_header: &Header,
    dest_master: &Zeroizing<[u8; 32]>,
    dest_keys: Keys,
    key_path: &Path,
    system: &dyn SystemStore,
    notice: &dyn Fn(Notice),
) -> Result<(Header, Keys), VaultError> {
    let evidence = dest_header
        .cleanup_evidence()
        .ok_or(VaultError::Corrupt)?;
    let source = evidence.source;
    if source.mode == dest_header.mode {
        return Err(VaultError::Corrupt);
    }
    if evidence.file_slot != crypto::file_slot(&dest_keys, key_path)? {
        return Err(VaultError::UnsafeStorage);
    }

    directory.verify_database_identity()?;

    let old_master = load_optional_master(directory, system, source.mode, &source.locator)?;
    if let Some(old_master) = &old_master {
        crypto::verify_cleanup_candidate(&dest_keys, dest_header, old_master)
            .map_err(|_| VaultError::UnsafeStorage)?;
    }

    // Re-read and reverify the destination credential at cleanup time, after old-key
    // inspection and before any deletion or accepted absence.
    let current_destination =
        load_optional_master(directory, system, dest_header.mode, &dest_header.locator)?
            .ok_or(VaultError::Corrupt)?;
    if custody::verify_master(dest_master, &current_destination).is_err() {
        return Err(VaultError::UnsafeStorage);
    }
    // Recheck the opened database identity before any deletion or before accepting
    // confirmed absence as cleanable under the authenticated evidence.
    directory.verify_database_identity()?;

    match old_master {
        Some(old_master) => {
            // The identity check immediately precedes deleting the old credential.
            directory.verify_database_identity()?;
            match source.mode {
                Mode::System => {
                    system.delete_if_matches(&source.locator, &old_master)?;
                    if system.load_optional(&source.locator)?.is_some() {
                        return Err(VaultError::Corrupt);
                    }
                }
                Mode::File => {
                    directory.delete_key_if_matches(&old_master)?;
                    directory.sync_key()?;
                    if directory.read_key_optional()?.is_some() {
                        return Err(VaultError::Corrupt);
                    }
                }
            }
        }
        None => {
            // Confirmed absence is acceptable only under the authenticated header
            // cleanup evidence; make the absence durable where a directory entry exists.
            match source.mode {
                Mode::System => {
                    if system.load_optional(&source.locator)?.is_some() {
                        return Err(VaultError::Corrupt);
                    }
                }
                Mode::File => {
                    directory.sync_key()?;
                    if directory.read_key_optional()?.is_some() {
                        return Err(VaultError::Corrupt);
                    }
                }
            }
        }
    }

    let unsigned = dest_header.without_cleanup_evidence();
    let mac = crypto::header_mac(&dest_keys, &unsigned)?;
    let cleared = unsigned.ready(mac);
    commit_header_expect(directory, database, dest_header, &cleared)?;
    let stored = read_header(database)
        .map_err(|_| VaultError::OutcomeUnknown)?
        .ok_or(VaultError::OutcomeUnknown)?;
    if stored != cleared {
        return Err(VaultError::OutcomeUnknown);
    }
    crypto::verify_header(&dest_keys, &stored)?;
    if stored.cleanup_evidence().is_some() || stored.migration_intent().is_some() {
        return Err(VaultError::Corrupt);
    }
    notice(match stored.mode {
        Mode::File => Notice::MigratedToFile,
        Mode::System => Notice::MigratedToSystem,
    });
    Ok((stored, dest_keys))
}

fn commit_header_expect(
    directory: &Directory,
    database: &Database,
    expected: &Header,
    replacement: &Header,
) -> Result<(), VaultError> {
    directory.verify_database_identity()?;
    let transaction = database
        .begin_write()
        .map_err(map_transaction_error)?;
    let mut transaction = transaction;
    initialize_write(&mut transaction)?;
    let expected_bytes = expected.encode_ready()?;
    let replacement_bytes = replacement.encode_ready()?;
    {
        let mut metadata = transaction
            .open_table(HEADER_TABLE)
            .map_err(map_table_error)?;
        let current = metadata
            .get(HEADER_KEY)
            .map_err(map_storage_error)?
            .ok_or(VaultError::Corrupt)?;
        if current.value() != expected_bytes.as_slice() {
            return Err(VaultError::Corrupt);
        }
        drop(current);
        metadata
            .insert(HEADER_KEY, replacement_bytes.as_slice())
            .map_err(map_storage_error)?;
    }
    directory.verify_database_identity()?;
    match transaction.commit() {
        Ok(()) => Ok(()),
        Err(_) => Err(VaultError::OutcomeUnknown),
    }
}
