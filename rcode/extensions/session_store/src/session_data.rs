//! Lease-bound session small-data transactions (`STR-API-06`, `PROTO-API-15`).

use crate::common::data_error;
use rcode_core::{CoreError, CoreResult};
#[cfg(test)]
use rcode_protocol::AgentId;
use rcode_protocol::{DataApplied, DataCommit, DataEntry, DataExpectation, DataMutationOutcome, DataNamespace, SessionDataOwner};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::cell::Cell;

const MAX_VALUE: usize = 1024 * 1024;
const MAX_NAMESPACE: usize = 16 * 1024 * 1024;
const MAX_KEYS: usize = 8192;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum StoredOwner { Session, Agent(String) }

impl StoredOwner {
    fn from_owner(owner: &SessionDataOwner) -> CoreResult<Self> {
        match owner {
            SessionDataOwner::Session => Ok(Self::Session),
            SessionDataOwner::Agent(agent) => {
                crate::id::validate_agent_id(agent).map_err(|_| data_error("invalid session data owner"))?;
                Ok(Self::Agent(agent.0.clone()))
            }
        }
    }
    #[cfg(test)]
    fn validate(&self) -> CoreResult<()> {
        if let Self::Agent(agent) = self { crate::id::validate_agent_id(&AgentId::new(agent)).map_err(|_| data_error("invalid session data owner"))?; }
        Ok(())
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyDataV1 { key: String, revision: u64, value: Value }
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NamespaceDataV1 {
    namespace: String,
    keys: Vec<KeyDataV1>,
    #[serde(skip)]
    encoded_size: Cell<usize>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OwnerDataV1 { owner: StoredOwner, namespaces: Vec<NamespaceDataV1> }
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionDataFileV1 { version: u32, entries: Vec<OwnerDataV1> }

impl Default for SessionDataFileV1 {
    fn default() -> Self { Self { version: 1, entries: Vec::new() } }
}

fn validate_key(key: &str) -> CoreResult<()> {
    if key.is_empty() || key.len() > 512 || key.contains('\0') {
        return Err(data_error("invalid session data key"));
    }
    Ok(())
}
fn limit(resource: &str, limit: usize) -> CoreError {
    CoreError::LimitExceeded { resource: resource.to_string(), limit }
}
fn validate_value(value: &Value) -> CoreResult<()> {
    let mut counter = ByteCounter(0);
    serde_json::to_writer(&mut counter, value).map_err(|_| data_error("invalid session data value"))?;
    if counter.0 > MAX_VALUE { return Err(limit("session data value bytes", MAX_VALUE)); }
    Ok(())
}
#[cfg(test)]
fn validate_namespace(namespace: &NamespaceDataV1) -> CoreResult<()> {
    DataNamespace::parse(&namespace.namespace).map_err(|_| data_error("invalid session data namespace"))?;
    if namespace.keys.len() > MAX_KEYS { return Err(limit("session data keys", MAX_KEYS)); }
    let mut previous: Option<&str> = None;
    for entry in &namespace.keys {
        validate_key(&entry.key)?;
        if entry.revision == 0 || previous.is_some_and(|key| key >= entry.key.as_str()) {
            return Err(data_error("invalid session data entries"));
        }
        validate_value(&entry.value)?;
        previous = Some(&entry.key);
    }
    let mut counter = ByteCounter(0);
    serde_json::to_writer(&mut counter, namespace).map_err(|_| data_error("invalid session data namespace"))?;
    if counter.0 > MAX_NAMESPACE { return Err(limit("session data namespace bytes", MAX_NAMESPACE)); }
    namespace.encoded_size.set(counter.0);
    Ok(())
}
fn current(entry: &KeyDataV1) -> DataEntry { DataEntry { value: entry.value.clone(), revision: entry.revision } }
fn matches(expectation: DataExpectation, current: Option<&KeyDataV1>) -> bool {
    match expectation {
        DataExpectation::Any => true,
        DataExpectation::Absent => current.is_none(),
        DataExpectation::Revision(revision) => current.is_some_and(|entry| entry.revision == revision),
    }
}

struct ByteCounter(usize);
impl std::io::Write for ByteCounter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(bytes.len());
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
}

#[derive(Serialize)]
struct KeyPreview<'a> { key: &'a str, revision: u64, value: &'a Value }

fn validate_set_size(
    namespace: &DataNamespace,
    existing: Option<&NamespaceDataV1>,
    key: &str,
    revision: u64,
    value: &Value,
) -> CoreResult<()> {
    let old_keys = existing.map_or(&[][..], |entry| entry.keys.as_slice());
    let position = old_keys.binary_search_by(|entry| entry.key.as_str().cmp(key));
    if old_keys.len() + usize::from(position.is_err()) > MAX_KEYS { return Err(limit("session data keys", MAX_KEYS)); }
    let initial = match existing {
        Some(namespace) => namespace_size(namespace)?,
        None => namespace_size(&NamespaceDataV1 { namespace: namespace.as_str().to_owned(), keys: Vec::new(), encoded_size: Cell::new(0) })?,
    };
    let new_size = key_size(&KeyPreview { key, revision, value })?;
    let old_size = match position {
        Ok(index) => key_size(&old_keys[index])?,
        Err(_) => 0,
    };
    let comma = usize::from(position.is_err() && !old_keys.is_empty());
    let size = initial.saturating_sub(old_size).saturating_add(new_size).saturating_add(comma);
    if size > MAX_NAMESPACE { return Err(limit("session data namespace bytes", MAX_NAMESPACE)); }
    Ok(())
}

fn key_size(entry: &impl Serialize) -> CoreResult<usize> {
    let mut counter = ByteCounter(0);
    serde_json::to_writer(&mut counter, entry).map_err(|_| data_error("invalid session data namespace"))?;
    Ok(counter.0)
}

fn namespace_size(namespace: &NamespaceDataV1) -> CoreResult<usize> {
    let cached = namespace.encoded_size.get();
    if cached != 0 { return Ok(cached); }
    let size = key_size(namespace)?;
    namespace.encoded_size.set(size);
    Ok(size)
}

impl SessionDataFileV1 {
    #[cfg(test)]
    pub(crate) fn validate(&self) -> CoreResult<()> {
        if self.version != 1 { return Err(data_error("unsupported session data version")); }
        let mut previous: Option<&StoredOwner> = None;
        for owner in &self.entries {
            owner.owner.validate()?;
            if previous.is_some_and(|entry| entry >= &owner.owner) {
                return Err(data_error("invalid session data owners"));
            }
            let mut previous_namespace: Option<&str> = None;
            for namespace in &owner.namespaces {
                if previous_namespace.is_some_and(|name| name >= namespace.namespace.as_str()) {
                    return Err(data_error("invalid session data namespaces"));
                }
                validate_namespace(namespace)?;
                previous_namespace = Some(&namespace.namespace);
            }
            previous = Some(&owner.owner);
        }
        Ok(())
    }
    fn locate(&self, owner: &StoredOwner, namespace: &DataNamespace) -> Option<&NamespaceDataV1> {
        self.entries.binary_search_by(|entry| entry.owner.cmp(owner)).ok()
            .and_then(|index| self.entries[index].namespaces.binary_search_by(|entry| entry.namespace.as_str().cmp(namespace.as_str())).ok().map(|ns| &self.entries[index].namespaces[ns]))
    }
    pub(crate) fn get(&self, owner: &SessionDataOwner, namespace: &DataNamespace, key: &str) -> CoreResult<Option<DataEntry>> {
        let owner = StoredOwner::from_owner(owner)?;
        validate_key(key)?;
        Ok(self.locate(&owner, namespace).and_then(|ns| ns.keys.binary_search_by(|entry| entry.key.as_str().cmp(key)).ok().map(|index| current(&ns.keys[index]))))
    }
    pub(crate) fn keys(&self, owner: &SessionDataOwner, namespace: &DataNamespace) -> CoreResult<Vec<String>> {
        let owner = StoredOwner::from_owner(owner)?;
        Ok(self.locate(&owner, namespace).map(|ns| ns.keys.iter().map(|entry| entry.key.clone()).collect()).unwrap_or_default())
    }
    pub(crate) fn prepare_set(&self, owner: &SessionDataOwner, namespace: &DataNamespace, key: &str, expectation: DataExpectation, value: &Value) -> CoreResult<DataMutationOutcome> {
        let owner = StoredOwner::from_owner(owner)?;
        validate_key(key)?;
        let existing = self.locate(&owner, namespace);
        let old = existing.and_then(|ns| ns.keys.binary_search_by(|entry| entry.key.as_str().cmp(key)).ok().map(|index| &ns.keys[index]));
        if !matches(expectation, old) { return Ok(DataMutationOutcome::Conflict { current: old.map(current) }); }
        let revision = match old { Some(entry) => entry.revision.checked_add(1).ok_or_else(|| data_error("session data revision overflow"))?, None => 1 };
        validate_value(value)?;
        validate_set_size(namespace, existing, key, revision, value)?;
        Ok(DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Set(DataEntry { value: value.clone(), revision }) }))
    }
    pub(crate) fn prepare_remove(&self, owner: &SessionDataOwner, namespace: &DataNamespace, key: &str, expectation: DataExpectation) -> CoreResult<DataMutationOutcome> {
        let owner = StoredOwner::from_owner(owner)?;
        validate_key(key)?;
        let old = self.locate(&owner, namespace).and_then(|ns| ns.keys.binary_search_by(|entry| entry.key.as_str().cmp(key)).ok().map(|index| &ns.keys[index]));
        if !matches(expectation, old) { return Ok(DataMutationOutcome::Conflict { current: old.map(current) }); }
        if old.is_none() { return Ok(DataMutationOutcome::Unchanged); }
        Ok(DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Removed }))
    }
    pub(crate) fn prepare_clear(&self, owner: &SessionDataOwner, namespace: &DataNamespace) -> CoreResult<DataMutationOutcome> {
        let owner = StoredOwner::from_owner(owner)?;
        let removed = self.locate(&owner, namespace).map_or(0, |entry| entry.keys.len());
        if removed == 0 { return Ok(DataMutationOutcome::Unchanged); }
        Ok(DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Cleared { removed } }))
    }
    pub(crate) fn set(&mut self, owner: &SessionDataOwner, namespace: &DataNamespace, key: &str, expectation: DataExpectation, value: Value) -> CoreResult<DataMutationOutcome> {
        let outcome = self.prepare_set(owner, namespace, key, expectation, &value)?;
        let revision = match &outcome {
            DataMutationOutcome::Applied(DataCommit { applied: DataApplied::Set(entry) }) => entry.revision,
            _ => return Ok(outcome),
        };
        self.apply_prepared_set(owner, namespace, key, DataEntry { revision, value })?;
        Ok(outcome)
    }
    pub(crate) fn remove(&mut self, owner: &SessionDataOwner, namespace: &DataNamespace, key: &str, expectation: DataExpectation) -> CoreResult<DataMutationOutcome> {
        let outcome = self.prepare_remove(owner, namespace, key, expectation)?;
        if !matches!(outcome, DataMutationOutcome::Applied(_)) { return Ok(outcome); }
        self.apply_prepared_remove(owner, namespace, key)?;
        Ok(outcome)
    }
    pub(crate) fn clear(&mut self, owner: &SessionDataOwner, namespace: &DataNamespace) -> CoreResult<DataMutationOutcome> {
        let outcome = self.prepare_clear(owner, namespace)?;
        if !matches!(outcome, DataMutationOutcome::Applied(_)) { return Ok(outcome); }
        self.apply_prepared_clear(owner, namespace)?;
        Ok(outcome)
    }
    pub(crate) fn apply_prepared_set(&mut self, owner: &SessionDataOwner, namespace: &DataNamespace, key: &str, entry: DataEntry) -> CoreResult<()> {
        let owner = StoredOwner::from_owner(owner)?;
        let owner_index = match self.entries.binary_search_by(|entry| entry.owner.cmp(&owner)) { Ok(index) => index, Err(index) => { self.entries.insert(index, OwnerDataV1 { owner, namespaces: Vec::new() }); index } };
        let namespaces = &mut self.entries[owner_index].namespaces;
        let ns_index = match namespaces.binary_search_by(|entry| entry.namespace.as_str().cmp(namespace.as_str())) {
            Ok(index) => index,
            Err(index) => { namespaces.insert(index, NamespaceDataV1 { namespace: namespace.as_str().to_string(), keys: Vec::new(), encoded_size: Cell::new(0) }); index }
        };
        let ns = &mut namespaces[ns_index];
        let initial = namespace_size(ns)?;
        let position = ns.keys.binary_search_by(|item| item.key.as_str().cmp(key));
        let old_size = match position { Ok(index) => key_size(&ns.keys[index])?, Err(_) => 0 };
        let entry = KeyDataV1 { key: key.to_owned(), revision: entry.revision, value: entry.value };
        let new_size = key_size(&entry)?;
        let comma = usize::from(position.is_err() && !ns.keys.is_empty());
        match position { Ok(index) => ns.keys[index] = entry, Err(index) => ns.keys.insert(index, entry) }
        ns.encoded_size.set(initial - old_size + new_size + comma);
        Ok(())
    }
    pub(crate) fn apply_prepared_remove(&mut self, owner: &SessionDataOwner, namespace: &DataNamespace, key: &str) -> CoreResult<()> {
        let owner = StoredOwner::from_owner(owner)?;
        let owner_index = self.entries.binary_search_by(|entry| entry.owner.cmp(&owner)).expect("existing owner");
        let namespaces = &mut self.entries[owner_index].namespaces;
        let ns_index = namespaces.binary_search_by(|entry| entry.namespace.as_str().cmp(namespace.as_str())).expect("existing namespace");
        let ns = &mut namespaces[ns_index];
        let initial = namespace_size(ns)?;
        let index = ns.keys.binary_search_by(|entry| entry.key.as_str().cmp(key)).expect("existing key");
        let old_size = key_size(&ns.keys[index])?;
        let comma = usize::from(ns.keys.len() > 1);
        ns.keys.remove(index);
        ns.encoded_size.set(initial - old_size - comma);
        if ns.keys.is_empty() { namespaces.remove(ns_index); }
        if namespaces.is_empty() { self.entries.remove(owner_index); }
        Ok(())
    }
    pub(crate) fn apply_prepared_clear(&mut self, owner: &SessionDataOwner, namespace: &DataNamespace) -> CoreResult<()> {
        let owner = StoredOwner::from_owner(owner)?;
        let owner_index = self.entries.binary_search_by(|entry| entry.owner.cmp(&owner)).expect("prepared owner");
        let namespaces = &mut self.entries[owner_index].namespaces;
        let index = namespaces.binary_search_by(|entry| entry.namespace.as_str().cmp(namespace.as_str())).expect("prepared namespace");
        namespaces.remove(index);
        if namespaces.is_empty() { self.entries.remove(owner_index); }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn str_acc_23_prepare_operations_do_not_mutate() {
        let mut document = SessionDataFileV1::default();
        let namespace = DataNamespace::new("sample", "notes").unwrap();
        let owner = SessionDataOwner::Session;
        assert!(matches!(document.prepare_set(&owner, &namespace, "x", DataExpectation::Absent, &json!("value")).unwrap(), DataMutationOutcome::Applied(_)));
        assert!(document.get(&owner, &namespace, "x").unwrap().is_none());
        document.set(&owner, &namespace, "x", DataExpectation::Absent, json!("value")).unwrap();
        assert!(matches!(document.prepare_remove(&owner, &namespace, "x", DataExpectation::Revision(1)).unwrap(), DataMutationOutcome::Applied(_)));
        assert!(matches!(document.prepare_clear(&owner, &namespace).unwrap(), DataMutationOutcome::Applied(_)));
        assert_eq!(document.get(&owner, &namespace, "x").unwrap().unwrap().revision, 1);
    }

    #[test]
    fn str_acc_23_encoded_size_tracks_replacements_and_removals() {
        let mut document = SessionDataFileV1::default();
        let namespace = DataNamespace::new("sample", "notes").unwrap();
        let owner = SessionDataOwner::Session;
        for index in 0..12 {
            document.set(&owner, &namespace, "é", DataExpectation::Any, json!(format!("value-{}", index))).unwrap();
            document.set(&owner, &namespace, "other", DataExpectation::Any, json!([index])).unwrap();
            let state = document.locate(&StoredOwner::Session, &namespace).unwrap();
            assert_eq!(state.encoded_size.get(), serde_json::to_vec(state).unwrap().len());
        }
        document.remove(&owner, &namespace, "é", DataExpectation::Any).unwrap();
        let state = document.locate(&StoredOwner::Session, &namespace).unwrap();
        assert_eq!(state.encoded_size.get(), serde_json::to_vec(state).unwrap().len());
    }

    #[test]
    fn str_acc_23_rejects_invalid_revision_order_and_owner() {
        for value in [
            json!({"version": 2, "entries": []}),
            json!({"version": 1, "entries": [{"owner":{"agent":"../bad"},"namespaces":[]}]}),
            json!({"version": 1, "entries": [{"owner":"session","namespaces":[{"namespace":"sample.notes","keys":[{"key":"x","revision":0,"value":null}]}]}]}),
            json!({"version": 1, "entries": [{"owner":"session","namespaces":[{"namespace":"sample.notes","keys":[{"key":"z","revision":1,"value":0},{"key":"a","revision":1,"value":0}]}]}]}),
        ] {
            let document: SessionDataFileV1 = serde_json::from_value(value).unwrap();
            assert!(document.validate().is_err());
        }
    }

    #[test]
    fn str_acc_23_revision_overflow_has_no_effect() {
        let value = json!({"version":1,"entries":[{"owner":"session","namespaces":[{"namespace":"sample.notes","keys":[{"key":"x","revision":u64::MAX,"value":0}]}]}]});
        let mut document: SessionDataFileV1 = serde_json::from_value(value).unwrap();
        document.validate().unwrap();
        let namespace = DataNamespace::new("sample", "notes").unwrap();
        assert!(document.set(&SessionDataOwner::Session, &namespace, "x", DataExpectation::Revision(u64::MAX), json!(1)).is_err());
        assert_eq!(document.get(&SessionDataOwner::Session, &namespace, "x").unwrap().unwrap().value, json!(0));
    }
}
