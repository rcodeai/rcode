use super::{execute, Operation, Output};
use crate::config::VaultSettings;
use crate::custody::Mode;
use crate::store::crypto;
use crate::store::format::{
    decode_header, Header, HeaderState, HEADER_KEY, HEADER_TABLE, RECORDS_TABLE,
};
use crate::system::SystemStore;
use crate::warning::Notice;
use rcode_vault_contract::{VaultError, VaultKey, VaultValue};
use redb::{Builder, Database, Durability, ReadableDatabase};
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
    available_calls: AtomicUsize,
    create_failure: Mutex<Option<VaultError>>,
    delete_failure: Mutex<Option<VaultError>>,
    foreign_absent: AtomicBool,
    foreign_key: Mutex<[u8; 32]>,
    load_optional_hook: Mutex<Option<Box<dyn FnMut(&TestSystem, &[u8; 32]) + Send>>>,
}

impl TestSystem {
    fn new(available: bool) -> Self {
        Self {
            available: AtomicBool::new(available),
            locked: AtomicBool::new(false),
            entries: Mutex::new(HashMap::new()),
            creates: AtomicUsize::new(0),
            available_calls: AtomicUsize::new(0),
            create_failure: Mutex::new(None),
            delete_failure: Mutex::new(None),
            foreign_absent: AtomicBool::new(false),
            foreign_key: Mutex::new([0; 32]),
            load_optional_hook: Mutex::new(None),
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

    fn available_count(&self) -> usize {
        self.available_calls.load(Ordering::Relaxed)
    }

    fn key_count(&self) -> usize {
        self.entries.lock().unwrap().len()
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

    fn set_create_failure(&self, error: Option<VaultError>) {
        *self.create_failure.lock().unwrap() = error;
    }

    fn set_delete_failure(&self, error: Option<VaultError>) {
        *self.delete_failure.lock().unwrap() = error;
    }

    fn set_foreign_absent(&self, key: Option<[u8; 32]>) {
        match key {
            Some(key) => {
                *self.foreign_key.lock().unwrap() = key;
                self.foreign_absent.store(true, Ordering::Release);
            }
            None => self.foreign_absent.store(false, Ordering::Release),
        }
    }

    fn set_load_optional_hook(
        &self,
        hook: impl FnMut(&TestSystem, &[u8; 32]) + Send + 'static,
    ) {
        *self.load_optional_hook.lock().unwrap() = Some(Box::new(hook));
    }
}

impl SystemStore for TestSystem {
    fn available(&self) -> Result<bool, VaultError> {
        self.available_calls.fetch_add(1, Ordering::Relaxed);
        if self.locked.load(Ordering::Relaxed) {
            return Err(VaultError::Locked);
        }
        Ok(self.available.load(Ordering::Relaxed))
    }

    fn create(&self, id: &[u8; 32], key: &[u8; 32]) -> Result<(), VaultError> {
        self.creates.fetch_add(1, Ordering::Relaxed);
        if let Some(error) = self.create_failure.lock().unwrap().take() {
            return Err(error);
        }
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

    fn load_optional(
        &self,
        id: &[u8; 32],
    ) -> Result<Option<Zeroizing<[u8; 32]>>, VaultError> {
        if self.locked.load(Ordering::Relaxed) {
            return Err(VaultError::Locked);
        }
        {
            let mut hook = self.load_optional_hook.lock().unwrap();
            if let Some(hook) = hook.as_mut() {
                hook(self, id);
            }
        }
        let entries = self.entries.lock().map_err(|_| VaultError::Io)?;
        if let Some(key) = entries.get(id) {
            return Ok(Some(Zeroizing::new(**key)));
        }
        if self.foreign_absent.load(Ordering::Acquire) {
            return Ok(Some(Zeroizing::new(*self.foreign_key.lock().unwrap())));
        }
        Ok(None)
    }

    fn delete_if_matches(
        &self,
        id: &[u8; 32],
        expected: &[u8; 32],
    ) -> Result<(), VaultError> {
        if self.locked.load(Ordering::Relaxed) {
            return Err(VaultError::Locked);
        }
        if let Some(error) = self.delete_failure.lock().unwrap().take() {
            return Err(error);
        }
        let mut entries = self.entries.lock().map_err(|_| VaultError::Io)?;
        match entries.get(id) {
            None => Ok(()),
            Some(current) if **current == *expected => {
                entries.remove(id);
                Ok(())
            }
            Some(_) => Err(VaultError::UnsafeStorage),
        }
    }
}

fn key(namespace: &str, name: &str) -> VaultKey {
    VaultKey::new(namespace, name).unwrap()
}

fn value(bytes: &[u8]) -> VaultValue {
    VaultValue::new(bytes.to_vec()).unwrap()
}

fn database_path(home: &Path) -> PathBuf {
    home.join(".rcode").join("local").join("vault.db")
}

fn key_path(home: &Path) -> PathBuf {
    home.join(".rcode").join("local").join("vault.key")
}

fn settings(home: &Path, system_storage: Option<bool>) -> VaultSettings {
    settings_with_paths(
        database_path(home),
        key_path(home),
        system_storage,
    )
}

fn settings_with_paths(
    store_path: PathBuf,
    key_path: PathBuf,
    system_storage: Option<bool>,
) -> VaultSettings {
    VaultSettings {
        store_path,
        key_path,
        system_storage,
        activated: AtomicBool::new(false),
    }
}

fn execute_at(
    settings: &VaultSettings,
    system: &dyn SystemStore,
    key: &VaultKey,
    operation: Operation,
) -> Result<Output, VaultError> {
    execute(settings, system, key, operation, &|_: Notice| {})
}

fn execute_with_notices(
    settings: &VaultSettings,
    system: &dyn SystemStore,
    key: &VaultKey,
    operation: Operation,
    notices: &Mutex<Vec<Notice>>,
) -> Result<Output, VaultError> {
    execute(settings, system, key, operation, &|notice| {
        notices.lock().unwrap().push(notice)
    })
}

fn read_value(
    settings: &VaultSettings,
    system: &dyn SystemStore,
    key: &VaultKey,
    notices: &Mutex<Vec<Notice>>,
) -> Result<Option<Vec<u8>>, VaultError> {
    match execute_with_notices(settings, system, key, Operation::Get, notices)? {
        Output::Value(value) => Ok(value.map(|value| value.expose().to_vec())),
        _ => panic!("store output does not match get"),
    }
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

fn header_master(system: &TestSystem, home: &Path, header: &Header) -> Zeroizing<[u8; 32]> {
    match header.mode {
        Mode::System => system.load(&header.locator).unwrap(),
        Mode::File => crate::files::Directory::open(home)
            .unwrap()
            .read_key()
            .unwrap(),
    }
}

fn header_keys(system: &TestSystem, home: &Path, header: &Header) -> crypto::Keys {
    let master = header_master(system, home, header);
    crypto::derive_store_keys(&master, header).unwrap()
}

fn record_index(system: &TestSystem, home: &Path, key: &VaultKey) -> [u8; 32] {
    let header = parsed_header(home);
    let keys = header_keys(system, home, &header);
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

fn replace_record(system: &TestSystem, home: &Path, key: &VaultKey, bytes: &[u8]) {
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
        records.insert(index.as_slice(), bytes).unwrap();
    }
    transaction.commit().unwrap();
}

fn rewrite_record(
    system: &TestSystem,
    home: &Path,
    key: &VaultKey,
    mutate: impl FnOnce(&mut Vec<u8>),
) {
    let mut record = raw_record(system, home, key);
    mutate(&mut record);
    replace_record(system, home, key, &record);
}

fn seed_pending(home: &Path, locator: [u8; 32]) {
    let directory = crate::files::Directory::open(home).unwrap();
    let (file, fresh) = directory.database().unwrap();
    assert!(fresh);
    directory.sync().unwrap();
    let database = redb::Builder::new().create_file(file).unwrap();
    let pending = Header::provisioning([1; 32], [2; 32], locator, Mode::System);
    let encoded = pending.encode_provisioning().unwrap();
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
    let pending = Header::provisioning(database_id, salt, locator, Mode::File);
    let encoded_pending = pending.encode_provisioning().unwrap();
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

    directory.create_key(&master).unwrap();
    directory.sync_key().unwrap();
    directory.sync().unwrap();
    let keys = crypto::derive_keys(&master, &salt).unwrap();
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
    let settings = settings(home.path(), None);
    let first_key = key("provider.alpha", "identity");
    let second_key = key("provider.beta", "identity");

    assert!(matches!(
        execute_at(&settings, &system, &first_key, Operation::Get).unwrap(),
        Output::Value(None)
    ));
    assert!(matches!(
        execute_at(
            &settings,
            &system,
            &first_key,
            Operation::Put(value(b"alpha-secret"))
        )
        .unwrap(),
        Output::Written
    ));
    assert!(matches!(
        execute_at(
            &settings,
            &system,
            &second_key,
            Operation::Put(value(b"beta-secret"))
        )
        .unwrap(),
        Output::Written
    ));

    let first = match execute_at(&settings, &system, &first_key, Operation::Get).unwrap() {
        Output::Value(Some(value)) => value,
        _ => panic!("stored record was not returned"),
    };
    let second = match execute_at(&settings, &system, &second_key, Operation::Get).unwrap() {
        Output::Value(Some(value)) => value,
        _ => panic!("stored record was not returned"),
    };
    assert_eq!(first.expose(), b"alpha-secret");
    assert_eq!(second.expose(), b"beta-secret");
    assert!(matches!(
        execute_at(&settings, &system, &first_key, Operation::Delete).unwrap(),
        Output::Deleted(true)
    ));
    assert!(matches!(
        execute_at(&settings, &system, &first_key, Operation::Delete).unwrap(),
        Output::Deleted(false)
    ));
    assert!(matches!(
        execute_at(&settings, &system, &first_key, Operation::Get).unwrap(),
        Output::Value(None)
    ));
    assert_eq!(system.create_count(), 1);
}

#[test]
fn locked_custody_preflight_leaves_no_database_and_can_retry() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let settings = settings(home.path(), None);
    let key = key("provider", "locked-first");
    system.set_locked(true);

    assert!(matches!(
        execute_at(
            &settings,
            &system,
            &key,
            Operation::Put(value(b"after-unlock"))
        ),
        Err(VaultError::Locked)
    ));
    assert!(!database_path(home.path()).exists());

    system.set_locked(false);
    assert!(matches!(
        execute_at(
            &settings,
            &system,
            &key,
            Operation::Put(value(b"after-unlock"))
        )
        .unwrap(),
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
    let settings = settings(home.path(), None);
    let value = match execute_at(&settings, &system, &key("crash", "survives"), Operation::Get)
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
            let settings = settings(&home, None);
            let candidate = format!("candidate-{creator}").into_bytes();
            barrier.wait();
            match execute_at(
                &settings,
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
    let settings = settings(path.as_path(), None);
    let stored = match execute_at(&settings, system.as_ref(), &key, Operation::Get).unwrap() {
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
    let settings = settings(home.path(), None);
    let key = key("provider", "identity");
    execute_at(
        &settings,
        &system,
        &key,
        Operation::Put(value(b"protected")),
    )
    .unwrap();

    let header = raw_header(home.path());
    let mut changed_header = header.clone();
    changed_header[43] ^= 1;
    rewrite_header(home.path(), &changed_header);
    assert!(matches!(
        execute_at(&settings, &system, &key, Operation::Get),
        Err(VaultError::Corrupt)
    ));

    rewrite_header(home.path(), &header);
    let mut unsupported_header = header.clone();
    unsupported_header[8] = 3;
    rewrite_header(home.path(), &unsupported_header);
    assert!(matches!(
        execute_at(&settings, &system, &key, Operation::Get),
        Err(VaultError::UnsupportedVersion)
    ));
    rewrite_header(home.path(), &header);
    let parsed = decode_header(&header).unwrap();
    system.replace_key(&parsed.locator, [0xA5; 32]);
    assert!(matches!(
        execute_at(&settings, &system, &key, Operation::Get),
        Err(VaultError::Corrupt)
    ));
}

#[test]
fn altered_ciphertext_never_returns_plaintext() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let settings = settings(home.path(), None);
    let key = key("provider", "identity");
    execute_at(
        &settings,
        &system,
        &key,
        Operation::Put(value(b"ciphertext-check")),
    )
    .unwrap();
    rewrite_record(&system, home.path(), &key, |record| record[25] ^= 0x80);

    assert!(matches!(
        execute_at(&settings, &system, &key, Operation::Get),
        Err(VaultError::Corrupt)
    ));
}

#[test]
fn repeated_writes_use_distinct_nonces_and_persist_only_ciphertext() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let settings = settings(home.path(), None);
    let key = key("private.namespace", "plain-key-name");
    let plaintext = b"unique plaintext marker";

    execute_at(&settings, &system, &key, Operation::Put(value(plaintext))).unwrap();
    let first_record = raw_record(&system, home.path(), &key);
    execute_at(&settings, &system, &key, Operation::Put(value(plaintext))).unwrap();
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
    let settings = settings(home.path(), None);

    assert!(matches!(
        execute_at(
            &settings,
            &system,
            &key("provider", "identity"),
            Operation::Get
        ),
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
    let settings = settings(home.path(), None);

    assert!(matches!(
        execute_at(
            &settings,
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
    let settings = settings(home.path(), None);
    let key = key("provider", "system-bound");
    execute_at(
        &settings,
        &system,
        &key,
        Operation::Put(value(b"system-custody")),
    )
    .unwrap();
    let header = parsed_header(home.path());
    system.remove_key(&header.locator);
    system.set_available(false);
    let warnings = AtomicUsize::new(0);

    assert!(execute(
        &settings,
        &system,
        &key,
        Operation::Get,
        &|_: Notice| {
            warnings.fetch_add(1, Ordering::Relaxed);
        }
    )
    .is_err());
    assert_eq!(warnings.load(Ordering::Relaxed), 0);
    assert_eq!(system.create_count(), 1);
    assert!(!key_path(home.path()).exists());
}

#[test]
fn file_custody_is_pinned_and_warns_once_per_access() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(false);
    let settings = settings(home.path(), None);
    let key = key("provider", "file-backed");
    let warnings = AtomicUsize::new(0);
    let warning = |_notice: Notice| {
        warnings.fetch_add(1, Ordering::Relaxed);
    };

    execute(
        &settings,
        &system,
        &key,
        Operation::Put(value(b"file-custody")),
        &warning,
    )
    .unwrap();
    system.set_available(true);
    assert!(matches!(
        execute(&settings, &system, &key, Operation::Get, &warning).unwrap(),
        Output::Value(Some(_))
    ));

    assert_eq!(warnings.load(Ordering::Relaxed), 2);
    assert_eq!(system.create_count(), 0);
    assert!(key_path(home.path()).exists());
}

#[test]
fn existing_empty_database_is_rejected() {
    let home = TempDir::new().unwrap();
    let directory = crate::files::Directory::open(home.path()).unwrap();
    let (file, fresh) = directory.database().unwrap();
    assert!(fresh);
    drop(file);
    let system = TestSystem::new(true);
    let settings = settings(home.path(), None);

    assert!(execute_at(
        &settings,
        &system,
        &key("provider", "identity"),
        Operation::Get
    )
    .is_err());
    assert_eq!(system.create_count(), 0);
    drop(directory);
}

#[test]
fn explicit_file_selection_is_silent_and_skips_system_probe() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    system.set_locked(true);
    let explicit_file = settings(home.path(), Some(false));
    let notices = Mutex::new(Vec::new());
    let key = key("provider", "explicit-file");

    execute_with_notices(
        &explicit_file,
        &system,
        &key,
        Operation::Put(value(b"silent-file")),
        &notices,
    )
    .unwrap();
    assert!(notices.lock().unwrap().is_empty());
    assert_eq!(system.create_count(), 0);
    assert!(key_path(home.path()).exists());
    assert_eq!(
        read_value(&explicit_file, &system, &key, &notices).unwrap(),
        Some(b"silent-file".to_vec())
    );
    assert!(notices.lock().unwrap().is_empty());
}

#[test]
fn explicit_system_requires_system_custody_without_fallback() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(false);
    let explicit_system = settings(home.path(), Some(true));
    let notices = Mutex::new(Vec::new());
    let key = key("provider", "explicit-system");

    assert_eq!(
        execute_with_notices(
            &explicit_system,
            &system,
            &key,
            Operation::Put(value(b"needs-system")),
            &notices,
        )
        .err().expect("vault operation should fail"),
        VaultError::Unavailable
    );
    assert!(notices.lock().unwrap().is_empty());
    assert!(!database_path(home.path()).exists());
    assert!(!key_path(home.path()).exists());
    assert_eq!(system.create_count(), 0);

    system.set_locked(true);
    assert_eq!(
        execute_with_notices(
            &explicit_system,
            &system,
            &key,
            Operation::Get,
            &notices,
        )
        .err().expect("vault operation should fail"),
        VaultError::Locked
    );
    assert!(!database_path(home.path()).exists());
}

#[test]
fn migrates_both_directions_across_multiple_records_and_reopen() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let auto = settings(home.path(), None);
    let keys = [
        key("provider.alpha", "one"),
        key("provider.beta", "two"),
        key("provider.gamma", "three"),
    ];
    let plaintexts: [&[u8]; 3] = [
        &b"alpha-secret"[..],
        &b"beta-secret"[..],
        &b"gamma-secret"[..],
    ];

    for (index, record_key) in keys.iter().enumerate() {
        execute_at(
            &auto,
            &system,
            record_key,
            Operation::Put(value(plaintexts[index])),
        )
        .unwrap();
    }
    let original_header = parsed_header(home.path());
    assert_eq!(original_header.mode, Mode::System);
    assert_eq!(original_header.version(), 1);
    assert!(original_header.wrapped_index_key().is_none());
    let original_master: [u8; 32] = *system.load(&original_header.locator).unwrap();
    let original_index_key = {
        let keys = header_keys(&system, home.path(), &original_header);
        *keys.index_key()
    };
    let original_indexes: Vec<[u8; 32]> = keys
        .iter()
        .map(|record_key| record_index(&system, home.path(), record_key))
        .collect();
    let original_records: Vec<Vec<u8>> = keys
        .iter()
        .map(|record_key| raw_record(&system, home.path(), record_key))
        .collect();

    // System -> File: explicit false migrates and emits exactly one directional warning.
    let to_file = settings(home.path(), Some(false));
    let notices = Mutex::new(Vec::new());
    assert_eq!(
        read_value(&to_file, &system, &keys[0], &notices).unwrap(),
        Some(plaintexts[0].to_vec())
    );
    assert_eq!(*notices.lock().unwrap(), vec![Notice::MigratedToFile]);
    assert!(system
        .load_optional(&original_header.locator)
        .unwrap()
        .is_none());
    assert!(crate::files::Directory::open(home.path())
        .unwrap()
        .read_key_optional()
        .unwrap()
        .is_some());
    let file_header = parsed_header(home.path());
    assert_eq!(file_header.mode, Mode::File);
    assert_eq!(file_header.version(), 2);
    assert_eq!(file_header.database_id, original_header.database_id);
    assert_ne!(file_header.salt, original_header.salt);
    assert_ne!(file_header.locator, original_header.locator);
    assert!(file_header.wrapped_index_key().is_some());
    assert!(file_header.cleanup_evidence().is_none());
    let file_master: [u8; 32] = *crate::files::Directory::open(home.path())
        .unwrap()
        .read_key()
        .unwrap();
    for (index, record_key) in keys.iter().enumerate() {
        assert_eq!(
            record_index(&system, home.path(), record_key),
            original_indexes[index]
        );
        let record = raw_record(&system, home.path(), record_key);
        assert_ne!(record, original_records[index]);
        assert_eq!(record[0], 1);
    }
    assert_eq!(
        read_value(&to_file, &system, &keys[2], &notices).unwrap(),
        Some(plaintexts[2].to_vec())
    );

    // Reopen in explicit file mode without notices or migration.
    let reopen_file = settings(home.path(), Some(false));
    let reopen_notices = Mutex::new(Vec::new());
    assert_eq!(
        read_value(&reopen_file, &system, &keys[1], &reopen_notices).unwrap(),
        Some(plaintexts[1].to_vec())
    );
    assert!(reopen_notices.lock().unwrap().is_empty());

    // File -> System: explicit true migrates back with fresh keys and rewrapped index.
    let to_system = settings(home.path(), Some(true));
    let back_notices = Mutex::new(Vec::new());
    assert_eq!(
        read_value(&to_system, &system, &keys[1], &back_notices).unwrap(),
        Some(plaintexts[1].to_vec())
    );
    assert_eq!(*back_notices.lock().unwrap(), vec![Notice::MigratedToSystem]);
    assert!(crate::files::Directory::open(home.path())
        .unwrap()
        .read_key_optional()
        .unwrap()
        .is_none());
    let system_header = parsed_header(home.path());
    assert_eq!(system_header.mode, Mode::System);
    assert_eq!(system_header.version(), 2);
    assert_eq!(system_header.database_id, original_header.database_id);
    assert_ne!(system_header.salt, file_header.salt);
    assert_ne!(system_header.locator, file_header.locator);
    assert!(system_header.wrapped_index_key().is_some());
    assert!(system_header.cleanup_evidence().is_none());
    assert!(system
        .load_optional(&system_header.locator)
        .unwrap()
        .is_some());
    assert_eq!(system.key_count(), 1);
    let final_master: [u8; 32] = *system.load(&system_header.locator).unwrap();
    let database_bytes = fs::read(database_path(home.path())).unwrap();
    for material in [
        &original_master[..],
        &file_master[..],
        &final_master[..],
        &original_index_key[..],
    ] {
        assert!(!database_bytes
            .windows(material.len())
            .any(|window| window == material));
    }
    for (index, record_key) in keys.iter().enumerate() {
        assert_eq!(
            record_index(&system, home.path(), record_key),
            original_indexes[index]
        );
        assert_eq!(
            read_value(&to_system, &system, record_key, &back_notices).unwrap(),
            Some(plaintexts[index].to_vec())
        );
    }

    // Automatic reopen pins the existing system custody without fallback notices.
    let auto_reopen = settings(home.path(), None);
    let auto_notices = Mutex::new(Vec::new());
    assert_eq!(
        read_value(&auto_reopen, &system, &keys[0], &auto_notices).unwrap(),
        Some(plaintexts[0].to_vec())
    );
    assert!(auto_notices.lock().unwrap().is_empty());
}

#[test]
fn independent_paths_activate_and_migrate() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let store_path = home.path().join("data").join("custom.db");
    let key_path = home.path().join("keys").join("custom.key");
    let file_settings = settings_with_paths(
        store_path.clone(),
        key_path.clone(),
        Some(false),
    );
    let key = key("provider", "independent");
    let notices = Mutex::new(Vec::new());
    execute_with_notices(
        &file_settings,
        &system,
        &key,
        Operation::Put(value(b"independent-paths")),
        &notices,
    )
    .unwrap();
    assert!(store_path.exists());
    assert!(key_path.exists());
    assert!(notices.lock().unwrap().is_empty());

    let system_settings =
        settings_with_paths(store_path.clone(), key_path.clone(), Some(true));
    assert_eq!(
        read_value(&system_settings, &system, &key, &notices).unwrap(),
        Some(b"independent-paths".to_vec())
    );
    assert_eq!(*notices.lock().unwrap(), vec![Notice::MigratedToSystem]);
    assert!(!key_path.exists());
    assert_eq!(system.key_count(), 1);
    assert_eq!(parsed_header_from_path(&store_path).mode, Mode::System);
}

fn parsed_header_from_path(store_path: &Path) -> Header {
    let database = Database::open(store_path).unwrap();
    let transaction = database.begin_read().unwrap();
    let metadata = transaction.open_table(HEADER_TABLE).unwrap();
    decode_header(metadata.get(HEADER_KEY).unwrap().unwrap().value()).unwrap()
}

#[test]
fn activation_conflict_rejects_conflicting_custody_change() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let auto = settings(home.path(), None);
    let key = key("provider", "conflict");
    execute_at(&auto, &system, &key, Operation::Put(value(b"conflict-data"))).unwrap();

    let explicit_file = settings(home.path(), Some(false));
    let notices = Mutex::new(Vec::new());
    assert_eq!(
        read_value(&explicit_file, &system, &key, &notices).unwrap(),
        Some(b"conflict-data".to_vec())
    );
    assert_eq!(*notices.lock().unwrap(), vec![Notice::MigratedToFile]);

    let explicit_system = settings(home.path(), Some(true));
    let system_notices = Mutex::new(Vec::new());
    assert_eq!(
        read_value(&explicit_system, &system, &key, &system_notices).unwrap(),
        Some(b"conflict-data".to_vec())
    );
    assert_eq!(
        *system_notices.lock().unwrap(),
        vec![Notice::MigratedToSystem]
    );

    let after_conflict = Mutex::new(Vec::new());
    assert_eq!(
        execute_with_notices(
            &explicit_file,
            &system,
            &key,
            Operation::Get,
            &after_conflict,
        )
        .err().expect("vault operation should fail"),
        VaultError::UnsafeStorage
    );
    assert!(after_conflict.lock().unwrap().is_empty());
    let header = parsed_header(home.path());
    assert_eq!(header.mode, Mode::System);
    assert!(system.load_optional(&header.locator).unwrap().is_some());
    assert!(crate::files::Directory::open(home.path())
        .unwrap()
        .read_key_optional()
        .unwrap()
        .is_none());
}

#[test]
fn interrupted_intent_reissues_fresh_candidate_when_destination_absent() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let source_file = settings(home.path(), Some(false));
    let keys = [key("provider", "first"), key("provider", "second")];
    execute_at(
        &source_file,
        &system,
        &keys[0],
        Operation::Put(value(b"first-secret")),
    )
    .unwrap();
    execute_at(
        &source_file,
        &system,
        &keys[1],
        Operation::Put(value(b"second-secret")),
    )
    .unwrap();

    let target_system = settings(home.path(), Some(true));
    system.set_create_failure(Some(VaultError::Locked));
    let failed_notices = Mutex::new(Vec::new());
    assert_eq!(
        execute_with_notices(
            &target_system,
            &system,
            &keys[0],
            Operation::Get,
            &failed_notices,
        )
        .err().expect("vault operation should fail"),
        VaultError::Locked
    );
    assert!(failed_notices.lock().unwrap().is_empty());
    let intent_header = parsed_header(home.path());
    let intent = intent_header.migration_intent().unwrap();
    assert_eq!(intent.source.mode, Mode::File);
    assert_eq!(intent.destination.mode, Mode::System);
    let abandoned_locator = intent.destination.locator;
    assert!(intent_header.cleanup_evidence().is_none());
    assert!(system.load_optional(&abandoned_locator).unwrap().is_none());
    assert!(crate::files::Directory::open(home.path())
        .unwrap()
        .read_key_optional()
        .unwrap()
        .is_some());

    let recovered_notices = Mutex::new(Vec::new());
    assert_eq!(
        read_value(
            &target_system,
            &system,
            &keys[0],
            &recovered_notices
        )
        .unwrap(),
        Some(b"first-secret".to_vec())
    );
    assert_eq!(
        *recovered_notices.lock().unwrap(),
        vec![Notice::MigratedToSystem]
    );
    let final_header = parsed_header(home.path());
    assert_eq!(final_header.mode, Mode::System);
    assert!(final_header.migration_intent().is_none());
    assert!(final_header.cleanup_evidence().is_none());
    assert_ne!(final_header.locator, abandoned_locator);
    assert!(system.load_optional(&abandoned_locator).unwrap().is_none());
    assert!(system.load_optional(&final_header.locator).unwrap().is_some());
    assert!(crate::files::Directory::open(home.path())
        .unwrap()
        .read_key_optional()
        .unwrap()
        .is_none());
    assert_eq!(
        read_value(
            &target_system,
            &system,
            &keys[1],
            &recovered_notices
        )
        .unwrap(),
        Some(b"second-secret".to_vec())
    );
}

#[test]
fn interrupted_after_destination_provisioning_resumes_same_destination() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let source_file = settings(home.path(), Some(false));
    let keys = [key("provider", "one"), key("provider", "two")];
    execute_at(
        &source_file,
        &system,
        &keys[0],
        Operation::Put(value(b"one-secret")),
    )
    .unwrap();
    execute_at(
        &source_file,
        &system,
        &keys[1],
        Operation::Put(value(b"two-secret")),
    )
    .unwrap();
    let original_record = raw_record(&system, home.path(), &keys[1]);
    rewrite_record(&system, home.path(), &keys[1], |record| record[25] ^= 0x40);

    let target_system = settings(home.path(), Some(true));
    let failed_notices = Mutex::new(Vec::new());
    assert_eq!(
        execute_with_notices(
            &target_system,
            &system,
            &keys[0],
            Operation::Get,
            &failed_notices,
        )
        .err().expect("vault operation should fail"),
        VaultError::Corrupt
    );
    assert!(failed_notices.lock().unwrap().is_empty());
    let intent_header = parsed_header(home.path());
    let intent = intent_header.migration_intent().unwrap();
    let destination_locator = intent.destination.locator;
    assert!(system.load_optional(&destination_locator).unwrap().is_some());
    assert_eq!(system.key_count(), 1);
    assert!(crate::files::Directory::open(home.path())
        .unwrap()
        .read_key_optional()
        .unwrap()
        .is_some());

    replace_record(&system, home.path(), &keys[1], &original_record);
    let recovered_notices = Mutex::new(Vec::new());
    assert_eq!(
        read_value(&target_system, &system, &keys[1], &recovered_notices).unwrap(),
        Some(b"two-secret".to_vec())
    );
    assert_eq!(
        *recovered_notices.lock().unwrap(),
        vec![Notice::MigratedToSystem]
    );
    let final_header = parsed_header(home.path());
    assert_eq!(final_header.locator, destination_locator);
    assert_eq!(system.key_count(), 1);
    assert!(crate::files::Directory::open(home.path())
        .unwrap()
        .read_key_optional()
        .unwrap()
        .is_none());
}

#[test]
fn interrupted_after_commit_finishes_cleanup_and_warns() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let auto = settings(home.path(), None);
    let keys = [key("provider", "one"), key("provider", "two")];
    execute_at(&auto, &system, &keys[0], Operation::Put(value(b"one"))).unwrap();
    execute_at(&auto, &system, &keys[1], Operation::Put(value(b"two"))).unwrap();
    let source_locator = parsed_header(home.path()).locator;

    let target_file = settings(home.path(), Some(false));
    system.set_delete_failure(Some(VaultError::Locked));
    let failed_notices = Mutex::new(Vec::new());
    assert_eq!(
        execute_with_notices(
            &target_file,
            &system,
            &keys[0],
            Operation::Get,
            &failed_notices,
        )
        .err().expect("vault operation should fail"),
        VaultError::Locked
    );
    assert!(failed_notices.lock().unwrap().is_empty());
    let cleanup_header = parsed_header(home.path());
    assert_eq!(cleanup_header.mode, Mode::File);
    assert!(cleanup_header.cleanup_evidence().is_some());
    assert!(cleanup_header.migration_intent().is_none());
    assert!(system.load_optional(&source_locator).unwrap().is_some());
    assert!(crate::files::Directory::open(home.path())
        .unwrap()
        .read_key_optional()
        .unwrap()
        .is_some());

    // A conflicting explicit mode must reject the pending File destination
    // without probing system storage or clearing the cleanup evidence.
    let conflicting = settings(home.path(), Some(true));
    let conflict_notices = Mutex::new(Vec::new());
    let available_before = system.available_count();
    let creates_before = system.create_count();
    assert_eq!(
        execute_with_notices(
            &conflicting,
            &system,
            &keys[0],
            Operation::Get,
            &conflict_notices,
        )
        .err()
        .expect("vault operation should fail"),
        VaultError::UnsafeStorage
    );
    assert!(conflict_notices.lock().unwrap().is_empty());
    assert_eq!(system.available_count(), available_before);
    assert_eq!(system.create_count(), creates_before);
    assert!(parsed_header(home.path()).cleanup_evidence().is_some());
    assert!(system.load_optional(&source_locator).unwrap().is_some());

    let recovered_notices = Mutex::new(Vec::new());
    assert_eq!(
        read_value(&target_file, &system, &keys[0], &recovered_notices).unwrap(),
        Some(b"one".to_vec())
    );
    assert_eq!(
        *recovered_notices.lock().unwrap(),
        vec![Notice::MigratedToFile]
    );
    let cleared_header = parsed_header(home.path());
    assert_eq!(cleared_header.mode, Mode::File);
    assert!(cleared_header.cleanup_evidence().is_none());
    assert!(system.load_optional(&source_locator).unwrap().is_none());
    assert_eq!(
        read_value(&target_file, &system, &keys[1], &recovered_notices).unwrap(),
        Some(b"two".to_vec())
    );
}

#[test]
fn already_absent_old_key_is_accepted_only_under_authenticated_cleanup() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let auto = settings(home.path(), None);
    let record_key = key("provider", "absent-old");
    execute_at(
        &auto,
        &system,
        &record_key,
        Operation::Put(value(b"present-new")),
    )
    .unwrap();
    let source_locator = parsed_header(home.path()).locator;

    let target_file = settings(home.path(), Some(false));
    system.set_delete_failure(Some(VaultError::Locked));
    assert_eq!(
        execute_at(&target_file, &system, &record_key, Operation::Get).err().expect("vault operation should fail"),
        VaultError::Locked
    );
    assert!(parsed_header(home.path()).cleanup_evidence().is_some());
    system.remove_key(&source_locator);
    system.set_delete_failure(None);

    let notices = Mutex::new(Vec::new());
    assert_eq!(
        read_value(&target_file, &system, &record_key, &notices).unwrap(),
        Some(b"present-new".to_vec())
    );
    assert_eq!(*notices.lock().unwrap(), vec![Notice::MigratedToFile]);
    let header = parsed_header(home.path());
    assert!(header.cleanup_evidence().is_none());
    assert!(crate::files::Directory::open(home.path())
        .unwrap()
        .read_key_optional()
        .unwrap()
        .is_some());
}

#[test]
fn cleanup_never_deletes_replacement_key() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let auto = settings(home.path(), None);
    let record_key = key("provider", "replacement");
    execute_at(
        &auto,
        &system,
        &record_key,
        Operation::Put(value(b"replacement-guard")),
    )
    .unwrap();
    let source_locator = parsed_header(home.path()).locator;

    let target_file = settings(home.path(), Some(false));
    system.set_delete_failure(Some(VaultError::Locked));
    assert_eq!(
        execute_at(&target_file, &system, &record_key, Operation::Get).err().expect("vault operation should fail"),
        VaultError::Locked
    );
    system.replace_key(&source_locator, [0xA5; 32]);
    system.set_delete_failure(None);

    let notices = Mutex::new(Vec::new());
    assert_eq!(
        execute_with_notices(
            &target_file,
            &system,
            &record_key,
            Operation::Get,
            &notices,
        )
        .err().expect("vault operation should fail"),
        VaultError::UnsafeStorage
    );
    assert!(notices.lock().unwrap().is_empty());
    assert_eq!(&*system.load_optional(&source_locator).unwrap().unwrap(), &[0xA5; 32]);
    let header = parsed_header(home.path());
    assert!(header.cleanup_evidence().is_some());
    assert!(crate::files::Directory::open(home.path())
        .unwrap()
        .read_key_optional()
        .unwrap()
        .is_some());
}

#[test]
fn destination_file_collision_fails_closed_without_overwriting() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let auto = settings(home.path(), None);
    let record_key = key("provider", "file-collision");
    execute_at(
        &auto,
        &system,
        &record_key,
        Operation::Put(value(b"authoritative-old")),
    )
    .unwrap();
    let source_locator = parsed_header(home.path()).locator;
    let directory = crate::files::Directory::open(home.path()).unwrap();
    directory.create_key(&[0xA5; 32]).unwrap();

    let target_file = settings(home.path(), Some(false));
    let notices = Mutex::new(Vec::new());
    assert_eq!(
        execute_with_notices(
            &target_file,
            &system,
            &record_key,
            Operation::Get,
            &notices,
        )
        .err().expect("vault operation should fail"),
        VaultError::UnsafeStorage
    );
    assert!(notices.lock().unwrap().is_empty());
    assert_eq!(&*directory.read_key_optional().unwrap().unwrap(), &[0xA5; 32]);
    assert!(system.load_optional(&source_locator).unwrap().is_some());
    let intent_header = parsed_header(home.path());
    assert!(intent_header.migration_intent().is_some());
    assert!(intent_header.cleanup_evidence().is_none());

    // Reopening with the opposite configuration still fails closed while the
    // unrelated key remains, and does not overwrite or delete it.
    let reopen_notices = Mutex::new(Vec::new());
    assert_eq!(
        execute_with_notices(
            &auto,
            &system,
            &record_key,
            Operation::Get,
            &reopen_notices,
        )
        .err().expect("vault operation should fail"),
        VaultError::UnsafeStorage
    );
    assert_eq!(&*directory.read_key_optional().unwrap().unwrap(), &[0xA5; 32]);
    assert!(system.load_optional(&source_locator).unwrap().is_some());

    directory.delete_key_if_matches(&[0xA5; 32]).unwrap();
    let recovered_notices = Mutex::new(Vec::new());
    assert_eq!(
        read_value(&target_file, &system, &record_key, &recovered_notices).unwrap(),
        Some(b"authoritative-old".to_vec())
    );
    assert_eq!(
        *recovered_notices.lock().unwrap(),
        vec![Notice::MigratedToFile]
    );
    let final_header = parsed_header(home.path());
    assert_eq!(final_header.mode, Mode::File);
    assert!(final_header.cleanup_evidence().is_none());
    assert!(system.load_optional(&source_locator).unwrap().is_none());
    assert!(directory.read_key_optional().unwrap().is_some());
}

#[test]
fn destination_system_collision_fails_closed_without_overwriting() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let source_file = settings(home.path(), Some(false));
    let record_key = key("provider", "system-collision");
    execute_at(
        &source_file,
        &system,
        &record_key,
        Operation::Put(value(b"file-authoritative")),
    )
    .unwrap();
    let directory = crate::files::Directory::open(home.path()).unwrap();

    let target_system = settings(home.path(), Some(true));
    system.set_foreign_absent(Some([0xA5; 32]));
    let notices = Mutex::new(Vec::new());
    assert_eq!(
        execute_with_notices(
            &target_system,
            &system,
            &record_key,
            Operation::Get,
            &notices,
        )
        .err().expect("vault operation should fail"),
        VaultError::UnsafeStorage
    );
    assert!(notices.lock().unwrap().is_empty());
    assert_eq!(system.create_count(), 0);
    assert_eq!(system.key_count(), 0);
    assert!(directory.read_key_optional().unwrap().is_some());
    assert!(parsed_header(home.path()).migration_intent().is_some());

    system.set_foreign_absent(None);
    let recovered_notices = Mutex::new(Vec::new());
    assert_eq!(
        read_value(&target_system, &system, &record_key, &recovered_notices).unwrap(),
        Some(b"file-authoritative".to_vec())
    );
    assert_eq!(
        *recovered_notices.lock().unwrap(),
        vec![Notice::MigratedToSystem]
    );
    let final_header = parsed_header(home.path());
    assert_eq!(final_header.mode, Mode::System);
    assert!(final_header.cleanup_evidence().is_none());
    assert_eq!(system.key_count(), 1);
    assert!(directory.read_key_optional().unwrap().is_none());
}

#[test]
fn corrupted_source_record_aborts_without_cleanup_and_repeats_safely() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let source_file = settings(home.path(), Some(false));
    let keys = [key("provider", "good"), key("provider", "bad")];
    execute_at(&source_file, &system, &keys[0], Operation::Put(value(b"good"))).unwrap();
    execute_at(&source_file, &system, &keys[1], Operation::Put(value(b"bad"))).unwrap();
    rewrite_record(&system, home.path(), &keys[1], |record| record[25] ^= 0x01);

    let target_system = settings(home.path(), Some(true));
    let notices = Mutex::new(Vec::new());
    assert_eq!(
        execute_with_notices(
            &target_system,
            &system,
            &keys[0],
            Operation::Get,
            &notices,
        )
        .err().expect("vault operation should fail"),
        VaultError::Corrupt
    );
    assert!(notices.lock().unwrap().is_empty());
    let intent_header = parsed_header(home.path());
    let destination_locator = intent_header
        .migration_intent()
        .unwrap()
        .destination
        .locator;
    assert!(intent_header.cleanup_evidence().is_none());
    assert!(system.load_optional(&destination_locator).unwrap().is_some());
    assert!(crate::files::Directory::open(home.path())
        .unwrap()
        .read_key_optional()
        .unwrap()
        .is_some());

    assert_eq!(
        execute_at(&target_system, &system, &keys[0], Operation::Get).err().expect("vault operation should fail"),
        VaultError::Corrupt
    );
    assert_eq!(system.key_count(), 1);
    assert!(crate::files::Directory::open(home.path())
        .unwrap()
        .read_key_optional()
        .unwrap()
        .is_some());
    assert!(notices.lock().unwrap().is_empty());
}

#[test]
fn tampered_intent_header_fails_closed_without_replacing_keys() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let source_file = settings(home.path(), Some(false));
    let record_key = key("provider", "intent-tamper");
    execute_at(
        &source_file,
        &system,
        &record_key,
        Operation::Put(value(b"intent-data")),
    )
    .unwrap();

    let target_system = settings(home.path(), Some(true));
    system.set_create_failure(Some(VaultError::Locked));
    assert_eq!(
        execute_at(&target_system, &system, &record_key, Operation::Get).err().expect("vault operation should fail"),
        VaultError::Locked
    );
    let mut intent_header = raw_header(home.path());
    let last = intent_header.len() - 1;
    intent_header[last] ^= 0x01;
    rewrite_header(home.path(), &intent_header);

    system.set_create_failure(None);
    assert_eq!(
        execute_at(&target_system, &system, &record_key, Operation::Get).err().expect("vault operation should fail"),
        VaultError::Corrupt
    );
    assert_eq!(system.key_count(), 0);
    assert!(crate::files::Directory::open(home.path())
        .unwrap()
        .read_key_optional()
        .unwrap()
        .is_some());
    assert!(parsed_header(home.path()).migration_intent().is_some());
}

#[test]
fn tampered_cleanup_header_fails_closed_without_deleting_old_key() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let auto = settings(home.path(), None);
    let record_key = key("provider", "cleanup-tamper");
    execute_at(
        &auto,
        &system,
        &record_key,
        Operation::Put(value(b"cleanup-data")),
    )
    .unwrap();
    let source_locator = parsed_header(home.path()).locator;

    let target_file = settings(home.path(), Some(false));
    system.set_delete_failure(Some(VaultError::Locked));
    assert_eq!(
        execute_at(&target_file, &system, &record_key, Operation::Get).err().expect("vault operation should fail"),
        VaultError::Locked
    );
    let mut cleanup_header = raw_header(home.path());
    let last = cleanup_header.len() - 1;
    cleanup_header[last] ^= 0x01;
    rewrite_header(home.path(), &cleanup_header);
    system.set_delete_failure(None);

    assert_eq!(
        execute_at(&target_file, &system, &record_key, Operation::Get).err().expect("vault operation should fail"),
        VaultError::Corrupt
    );
    assert!(system.load_optional(&source_locator).unwrap().is_some());
    assert!(crate::files::Directory::open(home.path())
        .unwrap()
        .read_key_optional()
        .unwrap()
        .is_some());
    assert!(parsed_header(home.path()).cleanup_evidence().is_some());
}

#[test]
fn pending_intent_with_opposite_config_rejects_before_side_effects() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let source_file = settings(home.path(), Some(false));
    let record_key = key("provider", "opposite");
    execute_at(
        &source_file,
        &system,
        &record_key,
        Operation::Put(value(b"opposite-data")),
    )
    .unwrap();

    let target_system = settings(home.path(), Some(true));
    system.set_create_failure(Some(VaultError::Locked));
    assert_eq!(
        execute_at(&target_system, &system, &record_key, Operation::Get)
            .err()
            .expect("vault operation should fail"),
        VaultError::Locked
    );
    system.set_create_failure(None);
    let intent_header = parsed_header(home.path());
    let intent = intent_header.migration_intent().unwrap();
    let intent_destination_locator = intent.destination.locator;
    assert_eq!(intent.source.mode, Mode::File);
    assert_eq!(intent.destination.mode, Mode::System);
    assert_eq!(system.key_count(), 0);
    let available_before = system.available_count();
    let creates_before = system.create_count();

    // An already active explicit-file process rejects the conflicting pending
    // destination before any system probe, key creation or source deletion.
    let notices = Mutex::new(Vec::new());
    assert_eq!(
        execute_with_notices(
            &source_file,
            &system,
            &record_key,
            Operation::Get,
            &notices,
        )
        .err()
        .expect("vault operation should fail"),
        VaultError::UnsafeStorage
    );
    assert!(notices.lock().unwrap().is_empty());
    assert_eq!(system.available_count(), available_before);
    assert_eq!(system.create_count(), creates_before);
    assert_eq!(system.key_count(), 0);
    let unchanged = parsed_header(home.path());
    assert_eq!(
        unchanged.migration_intent().unwrap().destination.locator,
        intent_destination_locator
    );
    assert!(crate::files::Directory::open(home.path())
        .unwrap()
        .read_key_optional()
        .unwrap()
        .is_some());

    // Even a fresh explicit-file instance rejects before side effects while the
    // pending migration destination is System.
    let fresh_opposite_file = settings(home.path(), Some(false));
    let fresh_notices = Mutex::new(Vec::new());
    assert_eq!(
        execute_with_notices(
            &fresh_opposite_file,
            &system,
            &record_key,
            Operation::Get,
            &fresh_notices,
        )
        .err()
        .expect("vault operation should fail"),
        VaultError::UnsafeStorage
    );
    assert!(fresh_notices.lock().unwrap().is_empty());
    assert_eq!(system.available_count(), available_before);
    assert_eq!(system.create_count(), creates_before);

    // Compatible recovery proceeds, reissuing the confirmed-absent destination.
    let recovery_notices = Mutex::new(Vec::new());
    assert_eq!(
        read_value(&target_system, &system, &record_key, &recovery_notices).unwrap(),
        Some(b"opposite-data".to_vec())
    );
    assert_eq!(
        *recovery_notices.lock().unwrap(),
        vec![Notice::MigratedToSystem]
    );
    let final_header = parsed_header(home.path());
    assert_eq!(final_header.mode, Mode::System);
    assert_ne!(final_header.locator, intent_destination_locator);
    assert!(final_header.migration_intent().is_none());
    assert!(final_header.cleanup_evidence().is_none());
    assert!(system.load_optional(&final_header.locator).unwrap().is_some());
    assert!(crate::files::Directory::open(home.path())
        .unwrap()
        .read_key_optional()
        .unwrap()
        .is_none());
    assert_eq!(system.key_count(), 1);

    let reopen_system = settings(home.path(), None);
    let reopen_notices = Mutex::new(Vec::new());
    assert_eq!(
        read_value(&reopen_system, &system, &record_key, &reopen_notices).unwrap(),
        Some(b"opposite-data".to_vec())
    );
}

#[test]
fn wrong_key_path_rejects_intent_before_accepting_destination_absence() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let store_path = home.path().join("data").join("vault.db");
    let key_a = home.path().join("keys-a").join("vault.key");
    let key_b = home.path().join("keys-b").join("vault.key");
    let auto = settings_with_paths(store_path.clone(), key_a.clone(), None);
    let record_key = key("provider", "wrong-path-intent");
    execute_at(
        &auto,
        &system,
        &record_key,
        Operation::Put(value(b"wrong-path-intent-data")),
    )
    .unwrap();
    let source_locator = parsed_header_from_path(&store_path).locator;

    // An unrelated key at the configured file path commits an intent and then
    // fails the destination proof check without overwriting it.
    let directory_a = crate::files::Directory::open_paths(&store_path, &key_a).unwrap();
    directory_a.create_key(&[0xA5; 32]).unwrap();
    let target_file_a = settings_with_paths(store_path.clone(), key_a.clone(), Some(false));
    assert_eq!(
        execute_at(&target_file_a, &system, &record_key, Operation::Get)
            .err()
            .expect("vault operation should fail"),
        VaultError::UnsafeStorage
    );
    let pending_destination = parsed_header_from_path(&store_path)
        .migration_intent()
        .unwrap()
        .destination
        .locator;
    directory_a.delete_key_if_matches(&[0xA5; 32]).unwrap();

    // A compatible explicit-file target with a different key path rejects on the
    // authenticated slot before accepting destination absence or reissuing.
    let wrong_file = settings_with_paths(store_path.clone(), key_b.clone(), Some(false));
    let notices = Mutex::new(Vec::new());
    let creates_before = system.create_count();
    let available_before = system.available_count();
    assert_eq!(
        execute_with_notices(&wrong_file, &system, &record_key, Operation::Get, &notices)
            .err()
            .expect("vault operation should fail"),
        VaultError::UnsafeStorage
    );
    assert!(notices.lock().unwrap().is_empty());
    assert!(!key_b.exists());
    assert_eq!(system.create_count(), creates_before);
    assert_eq!(system.available_count(), available_before);
    assert_eq!(system.key_count(), 1);
    assert!(system.load_optional(&source_locator).unwrap().is_some());
    let unchanged = parsed_header_from_path(&store_path);
    let intent = unchanged.migration_intent().unwrap();
    assert_eq!(intent.destination.mode, Mode::File);
    assert_eq!(intent.destination.locator, pending_destination);

    // Recovery at the path bound into the intent still completes.
    let recovered_notices = Mutex::new(Vec::new());
    assert_eq!(
        read_value(&target_file_a, &system, &record_key, &recovered_notices).unwrap(),
        Some(b"wrong-path-intent-data".to_vec())
    );
    assert_eq!(
        *recovered_notices.lock().unwrap(),
        vec![Notice::MigratedToFile]
    );
    assert_eq!(system.key_count(), 0);
    assert!(key_a.exists());
}

#[test]
fn wrong_key_path_rejects_cleanup_evidence_before_absence_or_deletion() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let store_path = home.path().join("data").join("vault.db");
    let key_a = home.path().join("keys-a").join("vault.key");
    let key_b = home.path().join("keys-b").join("vault.key");
    let auto = settings_with_paths(store_path.clone(), key_a.clone(), None);
    let record_key = key("provider", "wrong-path-cleanup");
    execute_at(
        &auto,
        &system,
        &record_key,
        Operation::Put(value(b"wrong-path-cleanup-data")),
    )
    .unwrap();
    let source_locator = parsed_header_from_path(&store_path).locator;

    let target_file_a = settings_with_paths(store_path.clone(), key_a.clone(), Some(false));
    system.set_delete_failure(Some(VaultError::Locked));
    assert_eq!(
        execute_at(&target_file_a, &system, &record_key, Operation::Get)
            .err()
            .expect("vault operation should fail"),
        VaultError::Locked
    );
    system.set_delete_failure(None);
    assert!(parsed_header_from_path(&store_path)
        .cleanup_evidence()
        .is_some());
    assert!(system.load_optional(&source_locator).unwrap().is_some());

    // Replicate the exact destination key at a different configured key path and
    // remove the old key so only the authenticated file slot protects cleanup.
    let directory_a = crate::files::Directory::open_paths(&store_path, &key_a).unwrap();
    let destination_master = directory_a.read_key().unwrap();
    let directory_b = crate::files::Directory::open_paths(&store_path, &key_b).unwrap();
    directory_b.create_key(&destination_master).unwrap();
    system.remove_key(&source_locator);

    let wrong_file = settings_with_paths(store_path.clone(), key_b.clone(), Some(false));
    let notices = Mutex::new(Vec::new());
    let creates_before = system.create_count();
    let available_before = system.available_count();
    assert_eq!(
        execute_with_notices(&wrong_file, &system, &record_key, Operation::Get, &notices)
            .err()
            .expect("vault operation should fail"),
        VaultError::UnsafeStorage
    );
    assert!(notices.lock().unwrap().is_empty());
    assert_eq!(system.create_count(), creates_before);
    assert_eq!(system.available_count(), available_before);
    assert!(parsed_header_from_path(&store_path)
        .cleanup_evidence()
        .is_some());
    assert!(key_a.exists());
    assert!(key_b.exists());
    assert!(system.load_optional(&source_locator).unwrap().is_none());

    // The same cleanup evidence remains recoverable at the bound key path.
    let recovered_notices = Mutex::new(Vec::new());
    assert_eq!(
        read_value(&target_file_a, &system, &record_key, &recovered_notices).unwrap(),
        Some(b"wrong-path-cleanup-data".to_vec())
    );
    assert_eq!(
        *recovered_notices.lock().unwrap(),
        vec![Notice::MigratedToFile]
    );
    let header = parsed_header_from_path(&store_path);
    assert!(header.cleanup_evidence().is_none());
    assert!(key_a.exists());
}

#[cfg(unix)]
#[test]
fn unix_database_replacement_after_open_blocks_cleanup_deletion() {
    use std::os::unix::fs::PermissionsExt;

    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let auto = settings(home.path(), None);
    let record_key = key("provider", "db-replaced");
    execute_at(
        &auto,
        &system,
        &record_key,
        Operation::Put(value(b"db-replaced-data")),
    )
    .unwrap();
    let source_locator = parsed_header(home.path()).locator;

    let target_file = settings(home.path(), Some(false));
    system.set_delete_failure(Some(VaultError::Locked));
    assert_eq!(
        execute_at(&target_file, &system, &record_key, Operation::Get)
            .err()
            .expect("vault operation should fail"),
        VaultError::Locked
    );
    system.set_delete_failure(None);
    assert!(parsed_header(home.path()).cleanup_evidence().is_some());
    assert!(system.load_optional(&source_locator).unwrap().is_some());

    let database_path = database_path(home.path());
    let replacement_path = home
        .path()
        .join(".rcode")
        .join("local")
        .join("vault.db.replacement");
    let mut replaced = false;
    system.set_load_optional_hook(move |_system, _id| {
        if replaced {
            return;
        }
        replaced = true;
        fs::copy(&database_path, &replacement_path).unwrap();
        let mut permissions = fs::metadata(&replacement_path).unwrap().permissions();
        permissions.set_mode(0o600);
        fs::set_permissions(&replacement_path, permissions).unwrap();
        fs::rename(&replacement_path, &database_path).unwrap();
    });

    let notices = Mutex::new(Vec::new());
    assert_eq!(
        execute_with_notices(
            &target_file,
            &system,
            &record_key,
            Operation::Get,
            &notices,
        )
        .err()
        .expect("vault operation should fail"),
        VaultError::UnsafeStorage
    );
    assert!(notices.lock().unwrap().is_empty());
    assert!(system.load_optional(&source_locator).unwrap().is_some());
    assert!(parsed_header(home.path()).cleanup_evidence().is_some());
    assert!(crate::files::Directory::open(home.path())
        .unwrap()
        .read_key_optional()
        .unwrap()
        .is_some());
}

#[test]
fn cleanup_rechecks_destination_key_before_deleting_source() {
    let home = TempDir::new().unwrap();
    let system = TestSystem::new(true);
    let source_file = settings(home.path(), Some(false));
    let record_key = key("provider", "dest-recheck");
    execute_at(
        &source_file,
        &system,
        &record_key,
        Operation::Put(value(b"dest-recheck-data")),
    )
    .unwrap();
    let original_file_master = *crate::files::Directory::open(home.path())
        .unwrap()
        .read_key()
        .unwrap();

    // Interrupt cleanup after the File->System final commit by replacing the old
    // file key before its cleanup proof is verified.
    let store_path = database_path(home.path());
    let file_key_path = key_path(home.path());
    let replacement_source = original_file_master;
    let mut replaced_source = false;
    system.set_load_optional_hook(move |_system, _id| {
        if replaced_source {
            return;
        }
        replaced_source = true;
        let directory =
            crate::files::Directory::open_paths(&store_path, &file_key_path).unwrap();
        directory
            .delete_key_if_matches(&replacement_source)
            .unwrap();
        directory.create_key(&[0xA5; 32]).unwrap();
    });

    let target_system = settings(home.path(), Some(true));
    let notices = Mutex::new(Vec::new());
    assert_eq!(
        execute_with_notices(
            &target_system,
            &system,
            &record_key,
            Operation::Get,
            &notices,
        )
        .err()
        .expect("vault operation should fail"),
        VaultError::UnsafeStorage
    );
    assert!(notices.lock().unwrap().is_empty());
    let cleanup_header = parsed_header(home.path());
    assert_eq!(cleanup_header.mode, Mode::System);
    assert!(cleanup_header.cleanup_evidence().is_some());
    let destination_locator = cleanup_header.locator;
    let directory = crate::files::Directory::open(home.path()).unwrap();
    directory.delete_key_if_matches(&[0xA5; 32]).unwrap();
    directory.create_key(&original_file_master).unwrap();
    directory.sync_key().unwrap();
    assert!(system.load_optional(&destination_locator).unwrap().is_some());

    // Replace the destination key on the cleanup-time re-read, after the header
    // was authenticated with the original destination key.
    let mut destination_loads = 0usize;
    system.set_load_optional_hook(move |system, id| {
        if id == &destination_locator {
            destination_loads += 1;
            if destination_loads == 2 {
                system.replace_key(&destination_locator, [0xB6; 32]);
            }
        }
    });

    let recovery = settings(home.path(), Some(true));
    let recovery_notices = Mutex::new(Vec::new());
    assert_eq!(
        execute_with_notices(
            &recovery,
            &system,
            &record_key,
            Operation::Get,
            &recovery_notices,
        )
        .err()
        .expect("vault operation should fail"),
        VaultError::UnsafeStorage
    );
    assert!(recovery_notices.lock().unwrap().is_empty());
    assert_eq!(
        &*system.load_optional(&destination_locator).unwrap().unwrap(),
        &[0xB6; 32]
    );
    assert!(directory.read_key_optional().unwrap().is_some());
    let remaining_source = directory.read_key_optional().unwrap().unwrap();
    assert_eq!(&*remaining_source, &original_file_master);
    let header = parsed_header(home.path());
    assert_eq!(header.locator, destination_locator);
    assert!(header.cleanup_evidence().is_some());
}
