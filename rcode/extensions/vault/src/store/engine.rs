use crate::config::VaultSettings;
use crate::custody::Mode;
use crate::files::Directory;
use crate::store::crypto::{self, Keys};
use crate::store::format::{decode_header, Header, HEADER_KEY, HEADER_TABLE, RECORDS_TABLE};
use crate::store::migration;
use crate::store::{Operation, Output};
use crate::system::SystemStore;
use crate::warning::Notice;
use rcode_vault_contract::{VaultError, VaultKey};
use redb::{
    Builder, CommitError, Database, DatabaseError, Durability, ReadableDatabase, ReadableTable,
    StorageError, TableError, TransactionError, WriteTransaction,
};
use std::fs::File;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::{Duration, Instant};

const OPEN_WAIT: Duration = Duration::from_secs(2);
const OPEN_RETRY: Duration = Duration::from_millis(5);

struct OpenStore<'a> {
    database: &'a Database,
    header: Header,
    keys: Keys,
}

pub(super) fn execute(
    settings: &VaultSettings,
    system: &dyn SystemStore,
    key: &VaultKey,
    operation: Operation,
    notice: &dyn Fn(Notice),
) -> Result<Output, VaultError> {
    let directory = Directory::open_paths(&settings.store_path, &settings.key_path)?;
    let preflight_mode = preflight_mode(&directory, system, settings.system_storage)?;
    let deadline = Instant::now() + OPEN_WAIT;
    let (file, fresh) = database_file(&directory, deadline)?;
    let database = open_database(&directory, file, fresh, deadline)?;
    let opened = open_store(
        &directory,
        &database,
        fresh,
        preflight_mode,
        settings,
        system,
        notice,
    )?;

    match operation {
        Operation::Get => get(&opened, key),
        operation => mutate(&opened, key, operation),
    }
}

fn preflight_mode(
    directory: &Directory,
    system: &dyn SystemStore,
    system_storage: Option<bool>,
) -> Result<Option<Mode>, VaultError> {
    if !directory.database_absent()? {
        return Ok(None);
    }
    if let Err(error) = directory.ensure_key_absent() {
        if error != VaultError::UnsafeStorage || directory.database_absent()? {
            return Err(error);
        }
        return Ok(None);
    }
    let mode = match system_storage {
        Some(true) => match system.available() {
            Ok(true) => Ok(Mode::System),
            Ok(false) => Err(VaultError::Unavailable),
            Err(error) => Err(error),
        },
        Some(false) => Ok(Mode::File),
        None => Mode::select(system),
    };
    match mode {
        Ok(mode) => Ok(Some(mode)),
        Err(error) => {
            if !directory.database_absent()? {
                return Ok(None);
            }
            Err(error)
        }
    }
}

fn open_store<'a>(
    directory: &Directory,
    database: &'a Database,
    fresh: bool,
    preflight_mode: Option<Mode>,
    settings: &VaultSettings,
    system: &dyn SystemStore,
    notice: &dyn Fn(Notice),
) -> Result<OpenStore<'a>, VaultError> {
    match read_header(database)? {
        None if fresh => {
            let mode = preflight_mode.ok_or(VaultError::UnsafeStorage)?;
            let (header, keys) = initialize(
                directory,
                database,
                mode,
                settings.system_storage,
                system,
                notice,
            )?;
            settings.activated.store(true, Ordering::Release);
            Ok(OpenStore {
                database,
                header,
                keys,
            })
        }
        None => Err(VaultError::Corrupt),
        Some(header) => {
            let (header, keys) =
                migration::open_existing(directory, database, header, settings, system, notice)?;
            Ok(OpenStore {
                database,
                header,
                keys,
            })
        }
    }
}

fn initialize(
    directory: &Directory,
    database: &Database,
    mode: Mode,
    system_storage: Option<bool>,
    system: &dyn SystemStore,
    notice: &dyn Fn(Notice),
) -> Result<(Header, Keys), VaultError> {
    if mode == Mode::File && system_storage.is_none() {
        notice(Notice::FileFallback);
    }

    let mut random = [0; 96];
    getrandom::fill(&mut random).map_err(|_| VaultError::Io)?;
    let database_id = take_32(&random, 0);
    let salt = take_32(&random, 32);
    let locator = take_32(&random, 64);
    let pending = Header::provisioning(database_id, salt, locator, mode);

    // The file's directory entry must be durable before its provisioning marker can
    // authorize creation of an external credential.
    directory.sync()?;
    if let Err(error) = commit_provisioning(database, &pending) {
        if error == VaultError::OutcomeUnknown {
            let _ = read_header(database).map(|stored| stored == Some(pending));
        }
        return Err(error);
    }
    directory.sync()?;

    let master = mode.master(directory, system, &pending.locator, true)?;
    // Publish the key file and all new directory entries before the ready marker.
    if mode == Mode::File {
        directory.sync_key()?;
    }
    directory.sync()?;
    let keys = crypto::derive_keys(&master, &pending.salt)?;
    let unsigned_ready = pending.ready([0; 32]);
    let ready = unsigned_ready.ready(crypto::header_mac(&keys, &unsigned_ready)?);
    if let Err(error) = commit_ready(database, &pending, &ready) {
        if error == VaultError::OutcomeUnknown {
            if let Ok(Some(observed)) = read_header(database) {
                let _ = crypto::verify_header(&keys, &observed);
            }
        }
        return Err(error);
    }

    let confirmed = read_header(database).map_err(|_| VaultError::OutcomeUnknown)?;
    if confirmed != Some(ready) {
        return Err(VaultError::OutcomeUnknown);
    }
    crypto::verify_header(&keys, &ready)?;
    verify_records_table(database)?;

    Ok((ready, keys))
}

fn take_32(bytes: &[u8; 96], offset: usize) -> [u8; 32] {
    let mut value = [0; 32];
    value.copy_from_slice(&bytes[offset..offset + 32]);
    value
}

fn database_file(
    directory: &Directory,
    deadline: Instant,
) -> Result<(File, bool), VaultError> {
    loop {
        match directory.database() {
            Ok(database) => return Ok(database),
            Err(VaultError::Corrupt) if Instant::now() < deadline => {
                thread::sleep(OPEN_RETRY);
            }
            Err(error) => return Err(error),
        }
    }
}

fn open_database(
    directory: &Directory,
    first_file: File,
    fresh: bool,
    deadline: Instant,
) -> Result<Database, VaultError> {
    let mut candidate = Some(first_file);
    let mut first = true;

    loop {
        let file = match candidate.take() {
            Some(file) => file,
            None => database_file(directory, deadline)?.0,
        };
        let file_len = file.metadata().map_err(|_| VaultError::Io)?.len();
        if first && fresh && file_len != 0 {
            return Err(VaultError::UnsafeStorage);
        }
        first = false;

        if !fresh && file_len == 0 {
            if Instant::now() >= deadline {
                return Err(VaultError::UnsafeStorage);
            }
            thread::sleep(OPEN_RETRY);
            continue;
        }

        let mut builder = Builder::new();
        builder.set_repair_callback(move |repair| {
            if !fresh {
                repair.abort();
            }
        });
        match builder.create_file(file) {
            Ok(database) => return Ok(database),
            Err(DatabaseError::DatabaseAlreadyOpen) => {
                if Instant::now() >= deadline {
                    return Err(VaultError::Busy);
                }
                thread::sleep(OPEN_RETRY);
            }
            Err(error) => return Err(map_database_error(error)),
        }
    }
}

pub(super) fn read_header(database: &Database) -> Result<Option<Header>, VaultError> {
    let transaction = database
        .begin_read()
        .map_err(map_transaction_error)?;
    let table = match transaction.open_table(HEADER_TABLE) {
        Ok(table) => table,
        Err(TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(error) => return Err(map_table_error(error)),
    };
    let value = table.get(HEADER_KEY).map_err(map_storage_error)?;
    match value {
        Some(value) => decode_header(value.value()).map(Some),
        None => Ok(None),
    }
}

pub(super) fn initialize_write(transaction: &mut WriteTransaction) -> Result<(), VaultError> {
    transaction
        .set_durability(Durability::Immediate)
        .map_err(|_| VaultError::Io)?;
    transaction.set_two_phase_commit(true);
    transaction.set_quick_repair(true);
    Ok(())
}

fn commit_provisioning(database: &Database, pending: &Header) -> Result<(), VaultError> {
    let transaction = database.begin_write().map_err(map_transaction_error)?;
    let mut transaction = transaction;
    initialize_write(&mut transaction)?;
    let encoded = pending.encode_provisioning()?;
    {
        let mut metadata = transaction
            .open_table(HEADER_TABLE)
            .map_err(map_table_error)?;
        if metadata
            .get(HEADER_KEY)
            .map_err(map_storage_error)?
            .is_some()
        {
            return Err(VaultError::Corrupt);
        }
        metadata
            .insert(HEADER_KEY, encoded.as_slice())
            .map_err(map_storage_error)?;
    }
    {
        let _records = transaction
            .open_table(RECORDS_TABLE)
            .map_err(map_table_error)?;
    }
    transaction.commit().map_err(map_commit_error)
}

fn commit_ready(
    database: &Database,
    pending: &Header,
    ready: &Header,
) -> Result<(), VaultError> {
    let transaction = database.begin_write().map_err(map_transaction_error)?;
    let mut transaction = transaction;
    initialize_write(&mut transaction)?;
    let expected = pending.encode_provisioning()?;
    let encoded = ready.encode_ready()?;
    {
        let mut metadata = transaction
            .open_table(HEADER_TABLE)
            .map_err(map_table_error)?;
        let current = metadata
            .get(HEADER_KEY)
            .map_err(map_storage_error)?
            .ok_or(VaultError::Corrupt)?;
        let is_expected = current.value() == expected.as_slice();
        drop(current);
        if !is_expected {
            return Err(VaultError::Corrupt);
        }
        metadata
            .insert(HEADER_KEY, encoded.as_slice())
            .map_err(map_storage_error)?;
    }
    transaction.commit().map_err(map_commit_error)
}

pub(super) fn verify_records_table(database: &Database) -> Result<(), VaultError> {
    let transaction = database
        .begin_read()
        .map_err(map_transaction_error)?;
    transaction
        .open_table(RECORDS_TABLE)
        .map(|_| ())
        .map_err(map_table_error)
}

fn get(store: &OpenStore, key: &VaultKey) -> Result<Output, VaultError> {
    let index = crypto::record_index(&store.keys, key)?;
    let transaction = store
        .database
        .begin_read()
        .map_err(map_transaction_error)?;
    let table = transaction
        .open_table(RECORDS_TABLE)
        .map_err(map_table_error)?;
    let value = match table.get(index.as_slice()).map_err(map_storage_error)? {
        Some(record) => Some(crypto::decrypt_record(
            &store.keys,
            &store.header.database_id,
            &index,
            record.value(),
        )?),
        None => None,
    };
    Ok(Output::Value(value))
}

fn mutate(
    store: &OpenStore,
    key: &VaultKey,
    operation: Operation,
) -> Result<Output, VaultError> {
    let index = crypto::record_index(&store.keys, key)?;
    let mut transaction = store
        .database
        .begin_write()
        .map_err(map_transaction_error)?;
    initialize_write(&mut transaction)?;
    let mut table = transaction
        .open_table(RECORDS_TABLE)
        .map_err(map_table_error)?;
    let existing = match table.get(index.as_slice()).map_err(map_storage_error)? {
        Some(record) => Some(crypto::decrypt_record(
            &store.keys,
            &store.header.database_id,
            &index,
            record.value(),
        )?),
        None => None,
    };

    match operation {
        Operation::Put(value) => {
            drop(existing);
            let encrypted = crypto::encrypt_record(
                &store.keys,
                &store.header.database_id,
                &index,
                value.expose(),
            )?;
            table
                .insert(index.as_slice(), encrypted.as_slice())
                .map_err(map_storage_error)?;
            drop(table);
            commit_mutation(store, &index, Some(encrypted.as_slice()), transaction)?;
            Ok(Output::Written)
        }
        Operation::Delete => {
            if existing.is_none() {
                drop(table);
                drop(transaction);
                return Ok(Output::Deleted(false));
            }
            drop(existing);
            table
                .remove(index.as_slice())
                .map_err(map_storage_error)?;
            drop(table);
            commit_mutation(store, &index, None, transaction)?;
            Ok(Output::Deleted(true))
        }
        Operation::GetOrCreate(candidate) => {
            if let Some(existing) = existing {
                drop(table);
                drop(transaction);
                return Ok(Output::Value(Some(existing)));
            }
            let encrypted = crypto::encrypt_record(
                &store.keys,
                &store.header.database_id,
                &index,
                candidate.expose(),
            )?;
            table
                .insert(index.as_slice(), encrypted.as_slice())
                .map_err(map_storage_error)?;
            drop(table);
            commit_mutation(store, &index, Some(encrypted.as_slice()), transaction)?;
            Ok(Output::Value(Some(candidate)))
        }
        Operation::Get => Err(VaultError::Corrupt),
    }
}

fn commit_mutation(
    store: &OpenStore,
    index: &[u8; 32],
    expected: Option<&[u8]>,
    transaction: WriteTransaction,
) -> Result<(), VaultError> {
    match transaction.commit() {
        Ok(()) => Ok(()),
        Err(error) => {
            let _ = reconcile_record(store, index, expected);
            Err(map_commit_error(error))
        }
    }
}

fn reconcile_record(
    store: &OpenStore,
    index: &[u8; 32],
    expected: Option<&[u8]>,
) -> Result<bool, VaultError> {
    let transaction = store
        .database
        .begin_read()
        .map_err(map_transaction_error)?;
    let table = transaction
        .open_table(RECORDS_TABLE)
        .map_err(map_table_error)?;
    match table.get(index.as_slice()).map_err(map_storage_error)? {
        Some(record) => {
            let matches = expected.is_some_and(|expected| expected == record.value());
            let _value = crypto::decrypt_record(
                &store.keys,
                &store.header.database_id,
                index,
                record.value(),
            )?;
            Ok(matches)
        }
        None => Ok(expected.is_none()),
    }
}

pub(super) fn map_database_error(error: DatabaseError) -> VaultError {
    match error {
        DatabaseError::DatabaseAlreadyOpen | DatabaseError::TransactionInProgress => {
            VaultError::Busy
        }
        DatabaseError::UpgradeRequired(_) => VaultError::UnsupportedVersion,
        DatabaseError::RepairAborted => VaultError::Corrupt,
        DatabaseError::Storage(error) => map_storage_error(error),
        _ => VaultError::Io,
    }
}

pub(super) fn map_transaction_error(error: TransactionError) -> VaultError {
    match error {
        TransactionError::Storage(error) => map_storage_error(error),
        TransactionError::ReadTransactionStillInUse(_) => VaultError::Corrupt,
        _ => VaultError::Io,
    }
}

pub(super) fn map_table_error(error: TableError) -> VaultError {
    match error {
        TableError::Storage(error) => map_storage_error(error),
        TableError::TableDoesNotExist(_) => VaultError::Corrupt,
        _ => VaultError::Corrupt,
    }
}

pub(super) fn map_storage_error(error: StorageError) -> VaultError {
    match error {
        StorageError::Corrupted(_) => VaultError::Corrupt,
        _ => VaultError::Io,
    }
}

fn map_commit_error(_error: CommitError) -> VaultError {
    VaultError::OutcomeUnknown
}
