//! Frontend-local TUI focus state (`CLI-API-08`).

use crate::history::create_temporary;
use rcode_protocol::SessionId;
use serde_json::{Map, Value};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

const FILE_NAME: &str = "frontend-cli-state.json";
const FOCUS_KEY: &str = "last_focused_session";

pub(crate) struct LocalState {
    path: PathBuf,
    saved_focus: Option<SessionId>,
}

impl LocalState {
    /// Opens a local state object without creating or modifying it.
    pub(crate) fn load(directory: &Path) -> io::Result<Self> {
        let path = directory.join(FILE_NAME);
        let fields = read_document(&path)?;
        let saved_focus = fields
            .get(FOCUS_KEY)
            .and_then(Value::as_str)
            .map(SessionId::new);
        Ok(Self { path, saved_focus })
    }

    pub(crate) fn saved_focus(&self) -> Option<&SessionId> {
        self.saved_focus.as_ref()
    }

    /// Re-reads before every update so unrelated keys are retained and corrupt state is never
    /// replaced, even if the file changed after it was initially opened.
    pub(crate) fn save(&mut self, focused: Option<&SessionId>) -> io::Result<()> {
        let mut fields = read_document(&self.path)?;
        if let Some(session_id) = focused {
            fields.insert(FOCUS_KEY.to_string(), Value::String(session_id.0.clone()));
        } else {
            fields.remove(FOCUS_KEY);
        }
        let contents = serde_json::to_vec(&Value::Object(fields))
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid local state"))?;
        atomic_replace(&self.path, &contents, |source, destination| {
            fs::rename(source, destination)
        })?;
        self.saved_focus = focused.cloned();
        Ok(())
    }
}

fn read_document(path: &Path) -> io::Result<Map<String, Value>> {
    let contents = match fs::read(path) {
        Ok(contents) => contents,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Map::new()),
        Err(error) => return Err(error),
    };
    let Value::Object(fields) = serde_json::from_slice(&contents)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid local state"))?
    else {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid local state"));
    };
    if fields.get(FOCUS_KEY).is_some_and(|value| !value.is_string()) {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid local state"));
    }
    Ok(fields)
}

fn atomic_replace(
    path: &Path,
    contents: &[u8],
    rename: impl FnOnce(&Path, &Path) -> io::Result<()>,
) -> io::Result<()> {
    let parent = path.parent().filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let file_name = path.file_name().ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "local state path has no file name")
    })?;
    let (temporary, mut file) = create_temporary(parent, file_name)?;
    let written = file.write_all(contents);
    drop(file);
    let result = written.and_then(|()| rename(&temporary, path));
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn missing_state_and_focus_changes_preserve_other_keys() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let target = directory.path().join("nested");
        let path = target.join(FILE_NAME);
        let mut state = LocalState::load(&target).expect("missing state is empty");
        assert!(state.saved_focus().is_none());

        state.save(Some(&SessionId::new("session-a"))).expect("focus saves");
        let initial: Value = serde_json::from_slice(&fs::read(&path).expect("state exists"))
            .expect("state is JSON");
        assert_eq!(initial, json!({"last_focused_session": "session-a"}));

        fs::write(&path, br#"{"other":{"keep":true},"last_focused_session":"session-a"}"#)
            .expect("state fixture writes");
        state.save(Some(&SessionId::new("session-b"))).expect("focus changes");
        let reopened = LocalState::load(&target).expect("state reopens");
        assert_eq!(reopened.saved_focus(), Some(&SessionId::new("session-b")));
        state.save(None).expect("focus clears");
        let cleared: Value = serde_json::from_slice(&fs::read(&path).expect("state exists"))
            .expect("state is JSON");
        assert_eq!(cleared, json!({"other": {"keep": true}}));
    }

    #[test]
    fn corrupt_or_unreadable_state_is_never_replaced() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join(FILE_NAME);
        let mut state = LocalState::load(directory.path()).expect("missing state is empty");
        for corrupt in ["{bad", "[]", "{\"last_focused_session\":null}", "{\"last_focused_session\":7}"] {
            fs::write(&path, corrupt).expect("corrupt fixture writes");
            assert!(LocalState::load(directory.path()).is_err());
            assert!(state.save(Some(&SessionId::new("session-a"))).is_err());
            assert_eq!(fs::read_to_string(&path).expect("fixture remains"), corrupt);
        }
        fs::remove_file(&path).expect("fixture removed");
        fs::create_dir(&path).expect("unreadable state fixture");
        assert!(LocalState::load(directory.path()).is_err());
        assert!(state.save(None).is_err());
        assert!(path.is_dir());
    }

    #[test]
    fn failed_atomic_replacement_preserves_original_and_removes_temporary() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join(FILE_NAME);
        let original = br#"{"other":"original"}"#;
        fs::write(&path, original).expect("original state writes");
        let result = atomic_replace(&path, br#"{"other":"replacement"}"#, |_, _| {
            Err(io::Error::new(io::ErrorKind::Other, "replacement failed"))
        });
        assert!(result.is_err());
        assert_eq!(fs::read(&path).expect("original remains").as_slice(), original);
        let entries: Vec<_> = fs::read_dir(directory.path())
            .expect("directory reads")
            .map(|entry| entry.expect("directory entry").file_name())
            .collect();
        assert_eq!(entries, vec![path.file_name().expect("file name").to_os_string()]);
    }
}
