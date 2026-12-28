//! In-memory editor source for authorized virtual snapshots.

use omp_edit::error::{EditError, EditResult, Rejection};
use omp_edit::files::{FileRead, FileSource};
use omp_edit::path_policy::PathPolicy;
use omp_edit::text::{detect_line_ending, normalize_to_lf, strip_bom, LineEnding};
use omp_edit::{Location, Resolved};
use rcode_protocol::{parse_virtual_target, VirtualFileSnapshot};
use std::collections::HashMap;
use std::sync::Arc;

pub(super) struct VirtualSource {
    policy: PathPolicy,
    entries: HashMap<(String, String), (Location, Option<VirtualFileSnapshot>)>,
}

impl VirtualSource {
    pub(super) fn new(policy: PathPolicy) -> Self {
        Self { policy, entries: HashMap::new() }
    }

    pub(super) fn insert(&mut self, prefix: &str, suffix: &str, location: Location, snapshot: Option<VirtualFileSnapshot>) {
        self.entries.insert((prefix.to_ascii_lowercase(), suffix.to_owned()), (location, snapshot));
    }

    fn target(&self, authored: &str) -> EditResult<&(Location, Option<VirtualFileSnapshot>)> {
        let target = parse_virtual_target(authored).map_err(|error| EditError::apply(error.to_string()))?
            .ok_or_else(|| EditError::apply("edit target is not a virtual URI"))?;
        self.entries.get(&(target.prefix.to_ascii_lowercase(), target.path.to_owned()))
            .ok_or_else(|| EditError::apply("edit target was not authorized"))
    }
}

impl FileSource for VirtualSource {
    fn policy(&self) -> &PathPolicy { &self.policy }

    fn resolve(&mut self, authored: &str, _must_exist: bool) -> EditResult<Resolved> {
        Ok(Resolved { location: self.target(authored)?.0.clone(), display: authored.to_owned() })
    }

    fn exists(&mut self, location: &Location) -> bool {
        self.entries.values().any(|(key, snapshot)| key == location && snapshot.is_some())
    }

    fn read(&mut self, authored: &str) -> EditResult<Arc<FileRead>> {
        let resolved = self.resolve(authored, true)?;
        self.try_read(&resolved)?.ok_or_else(|| EditError::rejected(Rejection::FileNotFound, format!("File not found: {}", resolved.display)))
    }

    fn try_read(&mut self, resolved: &Resolved) -> EditResult<Option<Arc<FileRead>>> {
        let Some(snapshot) = self.entries.values().find(|(key, _)| key == &resolved.location)
            .and_then(|(_, snapshot)| snapshot.as_ref()) else { return Ok(None); };
        let raw = snapshot.text.clone();
        let (bom, body) = strip_bom(&raw);
        let text = normalize_to_lf(body).into_owned();
        let ending: LineEnding = detect_line_ending(body);
        Ok(Some(Arc::new(FileRead {
            canonical: resolved.location.clone(), resolved: resolved.clone(),
            raw: raw.clone(), bom, ending, text, is_notebook: false,
        })))
    }

    fn clear(&mut self) {}
}
