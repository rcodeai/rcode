use super::{execute, Operation, Output};
use crate::store::crypto;
use crate::store::format::{
    decode_header, Header, HeaderState, HEADER_KEY, HEADER_TABLE, RECORDS_TABLE,
};
use crate::system::SystemStore;
use rcode_vault_contract::{VaultError, VaultKey, VaultValue};
use redb::{Builder, Database, Durability, ReadableDatabase, ReadableTable};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use tempfile::TempDir;
use zeroize::Zeroizing;

const CRASH_STORE_HOME_ENV: &str = "RCODE_VAULT_CRASH_STORE_HOME";

struct TestSystem {
    available: AtomicBool,
    locked: AtomicBool,
    entries: Mutex<HashMap<[u8; 32], Zeroizing<[u8; 32]>>>,
    creates: AtomicUsize,
}

impl TestSystem {
    fn new(available: bool) -> Self {
        Self {
            available: AtomicBool::new(available),
            locked: AtomicBool::new(false),
            entries: Mutex::new(HashMap::new()),
            creates: AtomicUsize::new(0),
        }
    }

    fn set_available(&self, available: bool) {
        self.available.store(available, Ordering::Relaxed);
    }
    fn set_locked(&self, locked: bool) {
        self.locked.store(locked, Ordering::Relaxed);
    }


    fn create_count(&self) -> usize {
        self.creates.load(Ordering::Relaxed)
    }

    fn replace_key(&self, id: &[u8; 32], key: [u8; 32]) {
        self.entries
            .lock()
            .unwrap()
            .insert(*id, Zeroizing::new(key));
    }

    fn remove_key(&self, id: &[u8; 32]) {
        self.entries.lock().unwrap().remove(id);
    }
}

impl SystemStore for TestSystem {
    fn available(&self) -> Result<bool, VaultError> {
        if self.locked.load(Ordering::Relaxed) {
            return Err(VaultError::Locked);
        }
        Ok(self.available.load(Ordering::Relaxed))
    }

    fn create(&self, id: &[u8; 32], key: &[u8; 32]) -> Result<(), VaultError> {
        self.creates.fetch_add(1, Ordering::Relaxed);
        let mut entries = self.entries.lock().map_err(|_| VaultError::Io)?;
        if entries.contains_key(id) {
            return Err(VaultError::UnsafeStorage);
        }
        entries.insert(*id, Zeroizing::new(*key));
        Ok(())
    }

    fn load(&self, id: &[u8; 32]) -> Result<Zeroizing<[u8; 32]>, VaultError> {
        self.entries
            .lock()
            .map_err(|_| VaultError::Io)?
            .get(id)
            .map(|key| Zeroizing::new(**key))
            .ok_or(VaultError::Unavailable)
    }
}

fn key(namespace: &str, name: &str) -> VaultKey {
    VaultKey::new(namespace, name).unwrap()
}

fn value(bytes: &[u8]) -> VaultValue {
    VaultValue::new(bytes.to_vec()).unwrap()
}

fn execute_at(
    home: &Path,
    system: &dyn SystemStore,
    key: &VaultKey,
    operation: Operation,
) -> Result<Output, VaultError> {
    execute(home, system, key, operation, &|| {})
}

fn database_path(home: &Path) -> PathBuf {
    home.join(".rcode").join("local").join("vault.db")
}

fn raw_header(home: &Path) -> Vec<u8> {
    let database = Database::open(database_path(home)).unwrap();
    let transaction = database.begin_read().unwrap();
    let metadata = transaction.open_table(HEADER_TABLE).unwrap();
    metadata
        .get(HEADER_KEY)
        .unwrap()
        .unwrap()
        .value()
        .to_vec()
}

fn parsed_header(home: &Path) -> Header {
    decode_header(&raw_header(home)).unwrap()
}

fn record_index(system: &TestSystem, home: &Path, key: &VaultKey) -> [u8; 32] {
    let header = parsed_header(home);
    let master = system.load(&header.locator).unwrap();
    let keys = crypto::derive_keys(&master, &header.salt).unwrap();
    crypto::record_index(&keys, key).unwrap()
}

fn raw_record(system: &TestSystem, home: &Path, key: &VaultKey) -> Vec<u8> {
    let index = record_index(system, home, key);
    let database = Database::open(database_path(home)).unwrap();
    let transaction = database.begin_read().unwrap();
    let records = transaction.open_table(RECORDS_TABLE).unwrap();
    records
        .get(index.as_slice())
        .unwrap()
        .unwrap()
        .value()
        .to_vec()
}

fn rewrite_header(home: &Path, bytes: &[u8]) {
    let database = Database::open(database_path(home)).unwrap();
    let mut transaction = database.begin_write().unwrap();
    transaction
        .set_durability(Durability::Immediate)
        .unwrap();
    transaction.set_two_phase_commit(true);
    transaction.set_quick_repair(true);
    {
        let mut metadata = transaction.open_table(HEADER_TABLE).unwrap();
        metadata.insert(HEADER_KEY, bytes).unwrap();
    }
    transaction.commit().unwrap();
}

fn rewrite_record(system: &TestSystem, home: &Path, key: &VaultKey, mutate: impl FnOnce(&mut Vec<u8>)) {
    let index = record_index(system, home, key);
    let database = Database::open(database_path(home)).unwrap();
    let mut transaction = database.begin_write().unwrap();
    transaction
        .set_durability(Durability::Immediate)
        .unwrap();
    transaction.set_two_phase_commit(true);
    transaction.set_quick_repair(true);
    {
        let mut records = transaction.open_table(RECORDS_TABLE).unwrap();
        let mut record = records
            .get(index.as_slice())
            .unwrap()
            .unwrap()
            .value()
            .to_vec();
        mutate(&mut record);
        records.insert(index.as_slice(), record.as_slice()).unwrap();
    }
    transaction.commit().unwrap();
}

fn seed_pending(home: &Path, locator: [u8; 32]) {
    let directory = crate::files::Directory::open(home).unwrap();
    let (file, fresh) = directory.database().unwrap();
    assert!(fresh);
    directory.sync().unwrap();
    let database = redb::Builder::new().create_file(file).unwrap();
    let pending = Header::provisioning([1; 32], [2; 32], locator, crate::custody::Mode::System);
    let encoded = pending.encode_provisioning();
    let mut transaction = database.begin_write().unwrap();
    transaction
        .set_durability(Durability::Immediate)
        .unwrap();
    transaction.set_two_phase_commit(true);
    transaction.set_quick_repair(true);
    {
        let mut metadata = transaction.open_table(HEADER_TABLE).unwrap();
        metadata.insert(HEADER_KEY, encoded.as_slice()).unwrap();
    }
    {
        let _records = transaction.open_table(RECORDS_TABLE).unwrap();
    }
    transaction.commit().unwrap();
    directory.sync().unwrap();
}

fn crash_store_and_exit(home: &Path) -> ! {
    let directory = crate::files::Directory::open(home).unwrap();
    assert!(directory.database_absent().unwrap());
    directory.ensure_key_absent().unwrap();
    let (file, fresh) = directory.database().unwrap();
    assert!(fresh);
    directory.sync().unwrap();

    let database = Builder::new().create_file(file).unwrap();
    let master = Zeroizing::new([0x5A; 32]);
    let database_id = [0x11; 32];
    let salt = [0x22; 32];
    let locator = [0x33; 32];
    let pending = Header::provisioning(database_id, salt, locator, crate::custody::Mode::File);
    let encoded_pending = pending.encode_provisioning();
    {
        let mut transaction = database.begin_write().unwrap();
        transaction
            .set_durability(Durability::Immediate)
            .unwrap();
        transaction.set_two_phase_commit(true);
        transaction.set_quick_repair(true);
        {
            let mut metadata = transaction.open_table(HEADER_TABLE).unwrap();
            metadata
                .insert(HEADER_KEY, encoded_pending.as_slice())
                .unwrap();
        }
        {
            let _records = transaction.open_table(RECORDS_TABLE).unwrap();
        }
        transaction.commit().unwrap();
    }
    directory.sync().unwrap();

    directory.create_key(&*master).unwrap();
    directory.sync().unwrap();
    let keys = crypto::derive_keys(&*master, &salt).unwrap();
    let unsigned_ready = pending.ready([0; 32]);
    let ready = unsigned_ready.ready(crypto::header_mac(&keys, &unsigned_ready).unwrap());
    let encoded_ready = ready.encode_ready().unwrap();
    {
        let mut transaction = database.begin_write().unwrap();
        transaction
            .set_durability(Durability::Immediate)
            .unwrap();
        transaction.set_two_phase_commit(true);
        transaction.set_quick_repair(true);
        let mut metadata = transaction.open_table(HEADER_TABLE).unwrap();
        metadata
            .insert(HEADER_KEY, encoded_ready.as_slice())
            .unwrap();
        drop(metadata);
        transaction.commit().unwrap();
    }
    directory.sync().unwrap();

    let record_key = key("crash", "survives");
    let index = crypto::record_index(&keys, &record_key).unwrap();
    let encrypted = crypto::encrypt_record(&keys, &database_id, &index, b"quick-repair-crash")
        .unwrap();
    {
        let mut transaction = database.begin_write().unwrap();
        transaction
            .set_durability(Durability::Immediate)
            .unwrap();
        transaction.set_two_phase_commit(true);
        transaction.set_quick_repair(true);
        {
            let mut records = transaction.open_table(RECORDS_TABLE).unwrap();
            records.insert(index.as_slice(), encrypted.as_slice()).unwrap();
        }
        transaction.commit().unwrap();
    }
    directory.sync().unwrap();
    std::process::exit(0)
}

#[test]
fn crash_store_child() {
    let Some(home) = std::env::var_os(CRASH_STORE_HOME_ENV) else {
        return;
    };
    crash_store_and_exit(Path::new(&home));
}

#[test]
fn crud_and_namespace_separation_survive_database_reopen() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let first_key = key("provider.alpha", "identity");
    let second_key = key("provider.beta", "identity");

    assert!(matches!(
        execute_at(home.path(), &system, &first_key, Operation::Get).unwrap(),
        Output::Value(None)
    ));
    assert!(matches!(
        execute_at(home.path(), &system, &first_key, Operation::Put(value(b"alpha-secret"))).unwrap(),
        Output::Written
    ));
    assert!(matches!(
        execute_at(home.path(), &system, &second_key, Operation::Put(value(b"beta-secret"))).unwrap(),
        Output::Written
    ));

    let first = match execute_at(home.path(), &system, &first_key, Operation::Get).unwrap() {
        Output::Value(Some(value)) => value,
        _ => panic!("stored record was not returned"),
    };
    let second = match execute_at(home.path(), &system, &second_key, Operation::Get).unwrap() {
        Output::Value(Some(value)) => value,
        _ => panic!("stored record was not returned"),
    };
    assert_eq!(first.expose(), b"alpha-secret");
    assert_eq!(second.expose(), b"beta-secret");
    assert!(matches!(
        execute_at(home.path(), &system, &first_key, Operation::Delete).unwrap(),
        Output::Deleted(true)
    ));
    assert!(matches!(
        execute_at(home.path(), &system, &first_key, Operation::Delete).unwrap(),
        Output::Deleted(false)
    ));
    assert!(matches!(
        execute_at(home.path(), &system, &first_key, Operation::Get).unwrap(),
        Output::Value(None)
    ));
    assert_eq!(system.create_count(), 1);
}


#[test]
fn locked_custody_preflight_leaves_no_database_and_can_retry() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let key = key("provider", "locked-first");
    system.set_locked(true);

    assert!(matches!(
        execute_at(home.path(), &system, &key, Operation::Put(value(b"after-unlock"))),
        Err(VaultError::Locked)
    ));
    assert!(!database_path(home.path()).exists());

    system.set_locked(false);
    assert!(matches!(
        execute_at(home.path(), &system, &key, Operation::Put(value(b"after-unlock"))).unwrap(),
        Output::Written
    ));
    assert_eq!(system.create_count(), 1);
}

#[test]
fn committed_record_survives_abrupt_process_exit_and_reopen() {
    let home = TempDir::new().unwrap();
    let output = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "store::tests::crash_store_child",
            "--nocapture",
        ])
        .env(CRASH_STORE_HOME_ENV, home.path())
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "crash helper failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let system = TestSystem::new(false);
    let value = match execute_at(home.path(), &system, &key("crash", "survives"), Operation::Get)
        .unwrap()
    {
        Output::Value(Some(value)) => value,
        _ => panic!("committed record was not recovered after process exit"),
    };
    assert_eq!(value.expose(), b"quick-repair-crash");
}
#[test]
fn concurrent_get_or_create_returns_one_durable_winner() {
    const CREATORS: usize = 12;
    let home = TempDir::new().unwrap();
    let path = home.path().to_path_buf();
    let system = Arc::new(TestSystem::new(true));
    let barrier = Arc::new(Barrier::new(CREATORS));
    let key = key("provider", "shared-identity");
    let mut workers = Vec::with_capacity(CREATORS);

    for creator in 0..CREATORS {
        let home = path.clone();
        let system = Arc::clone(&system);
        let barrier = Arc::clone(&barrier);
        let key = key.clone();
        workers.push(thread::spawn(move || {
            let candidate = format!("candidate-{creator}").into_bytes();
            barrier.wait();
            match execute_at(
                &home,
                system.as_ref(),
                &key,
                Operation::GetOrCreate(value(&candidate)),
            )
            .unwrap()
            {
                Output::Value(Some(value)) => value.expose().to_vec(),
                _ => panic!("get_or_create did not return its winning value"),
            }
        }));
    }

    let winners = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect::<Vec<_>>();
    assert!(winners.iter().all(|winner| winner == &winners[0]));
    let stored = match execute_at(path.as_path(), system.as_ref(), &key, Operation::Get).unwrap() {
        Output::Value(Some(value)) => value,
        _ => panic!("winning record was not durable"),
    };
    assert_eq!(stored.expose(), winners[0]);
    assert_eq!(system.create_count(), 1);
}

#[test]
fn header_tampering_and_key_rotation_fail_closed() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let key = key("provider", "identity");
    execute_at(home.path(), &system, &key, Operation::Put(value(b"protected"))).unwrap();

    let header = raw_header(home.path());
    let mut changed_header = header.clone();
    changed_header[43] ^= 1;
    rewrite_header(home.path(), &changed_header);
    assert!(matches!(
        execute_at(home.path(), &system, &key, Operation::Get),
        Err(VaultError::Corrupt)
    ));

    rewrite_header(home.path(), &header);
    let mut unsupported_header = header.clone();
    unsupported_header[8] = 2;
    rewrite_header(home.path(), &unsupported_header);
    assert!(matches!(
        execute_at(home.path(), &system, &key, Operation::Get),
        Err(VaultError::UnsupportedVersion)
    ));
    rewrite_header(home.path(), &header);
    let parsed = decode_header(&header).unwrap();
    system.replace_key(&parsed.locator, [0xA5; 32]);
    assert!(matches!(
        execute_at(home.path(), &system, &key, Operation::Get),
        Err(VaultError::Corrupt)
    ));
}

#[test]
fn altered_ciphertext_never_returns_plaintext() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let key = key("provider", "identity");
    execute_at(home.path(), &system, &key, Operation::Put(value(b"ciphertext-check"))).unwrap();
    rewrite_record(&system, home.path(), &key, |record| record[25] ^= 0x80);

    assert!(matches!(
        execute_at(home.path(), &system, &key, Operation::Get),
        Err(VaultError::Corrupt)
    ));
}

#[test]
fn repeated_writes_use_distinct_nonces_and_persist_only_ciphertext() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let key = key("private.namespace", "plain-key-name");
    let plaintext = b"unique plaintext marker";

    execute_at(home.path(), &system, &key, Operation::Put(value(plaintext))).unwrap();
    let first_record = raw_record(&system, home.path(), &key);
    execute_at(home.path(), &system, &key, Operation::Put(value(plaintext))).unwrap();
    let second_record = raw_record(&system, home.path(), &key);
    assert_ne!(&first_record[1..25], &second_record[1..25]);

    let database_bytes = fs::read(database_path(home.path())).unwrap();
    assert!(!database_bytes
        .windows(plaintext.len())
        .any(|window| window == plaintext));
    assert!(!database_bytes
        .windows(b"plain-key-name".len())
        .any(|window| window == b"plain-key-name"));
    assert!(!database_bytes
        .windows(b"private.namespace".len())
        .any(|window| window == b"private.namespace"));
}

#[test]
fn interrupted_provisioning_is_not_reinitialized() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let locator = [9; 32];
    seed_pending(home.path(), locator);
    system.create(&locator, &[7; 32]).unwrap();
    let creates = system.create_count();

    assert!(matches!(
        execute_at(home.path(), &system, &key("provider", "identity"), Operation::Get),
        Err(VaultError::Corrupt)
    ));
    assert_eq!(system.create_count(), creates);
    assert!(matches!(
        parsed_header(home.path()).state(),
        HeaderState::Provisioning
    ));
}

#[test]
fn orphaned_key_file_is_rejected_before_system_custody_provisioning() {
    let home = TempDir::new().unwrap();
    let directory = crate::files::Directory::open(home.path()).unwrap();
    directory.create_key(&[0xA5; 32]).unwrap();
    let system = TestSystem::new(true);

    assert!(matches!(
        execute_at(
            home.path(),
            &system,
            &key("provider", "identity"),
            Operation::Get
        ),
        Err(VaultError::UnsafeStorage)
    ));
    assert_eq!(system.create_count(), 0);
    assert_eq!(&*directory.read_key().unwrap(), &[0xA5; 32]);
    assert!(!database_path(home.path()).exists());
}

#[test]
fn system_custody_never_falls_back_when_its_bound_key_is_missing() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let key = key("provider", "system-bound");
    execute_at(home.path(), &system, &key, Operation::Put(value(b"system-custody"))).unwrap();
    let header = parsed_header(home.path());
    system.remove_key(&header.locator);
    system.set_available(false);
    let warnings = AtomicUsize::new(0);
    let warning = || {
        warnings.fetch_add(1, Ordering::Relaxed);
    };

    assert!(execute(home.path(), &system, &key, Operation::Get, &warning).is_err());
    assert_eq!(warnings.load(Ordering::Relaxed), 0);
    assert_eq!(system.create_count(), 1);
    assert!(!home.path().join(".rcode/local/vault.key").exists());
}

#[test]
fn file_custody_is_pinned_and_warns_once_per_access() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(false);
    let key = key("provider", "file-backed");
    let warnings = AtomicUsize::new(0);
    let warning = || {
        warnings.fetch_add(1, Ordering::Relaxed);
    };

    execute(
        home.path(),
        &system,
        &key,
        Operation::Put(value(b"file-custody")),
        &warning,
    )
    .unwrap();
    system.set_available(true);
    assert!(matches!(
        execute(home.path(), &system, &key, Operation::Get, &warning).unwrap(),
        Output::Value(Some(_))
    ));

    assert_eq!(warnings.load(Ordering::Relaxed), 2);
    assert_eq!(system.create_count(), 0);
    assert!(home.path().join(".rcode/local/vault.key").exists());
}

#[test]
fn existing_empty_database_is_rejected() {
    let home = TempDir::new().unwrap();
    let directory = crate::files::Directory::open(home.path()).unwrap();
    let (file, fresh) = directory.database().unwrap();
    assert!(fresh);
    drop(file);
    let system = TestSystem::new(true);

    assert!(
        execute_at(home.path(), &system, &key("provider", "identity"), Operation::Get).is_err()
    );
    assert_eq!(system.create_count(), 0);
    drop(directory);
}
