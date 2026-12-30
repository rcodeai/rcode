//! Private fixtures shared by the virtual forwarding integration tests.
//!
//! Spec: TOOL-API-06, TOOL-ACC-17, PROTO-API-04, PROTO-ACC-25

use super::common::{initialized, section_with};
use super::TextProvider;
use rcode_core::Scope;
use rcode_protocol::{
    VirtualFileForwardTarget, VirtualFileRegistration, VirtualFileRegistry, VirtualFileRoute,
};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::Arc;
use tempfile::TempDir;

pub(crate) fn virtual_forward(uri: &str) -> VirtualFileRoute {
    VirtualFileRoute::Forward(VirtualFileForwardTarget::Virtual { uri: uri.to_string() })
}

pub(crate) fn disk_forward(
    path: PathBuf,
    within: Option<Vec<PathBuf>>,
) -> VirtualFileRoute {
    VirtualFileRoute::Forward(VirtualFileForwardTarget::Disk { path, within })
}

pub(crate) fn provider_with(
    route: Option<VirtualFileRoute>,
    files: &[(&str, &str)],
) -> Arc<TextProvider> {
    let provider = Arc::new(TextProvider::default());
    {
        let mut state = provider.0.lock().unwrap();
        state.route = route;
        for (path, text) in files {
            state.files.insert((*path).to_string(), ((*text).to_string(), 1));
        }
    }
    provider
}

pub(crate) fn set_route(provider: &Arc<TextProvider>, route: VirtualFileRoute) {
    provider.0.lock().unwrap().route = Some(route);
}

pub(crate) fn set_route_for(provider: &Arc<TextProvider>, path: &str, route: VirtualFileRoute) {
    provider.0.lock().unwrap().route_by_path.insert(path.to_string(), route);
}

pub(crate) fn register_provider(
    root: &Scope,
    prefix: &str,
    provider: &Arc<TextProvider>,
) -> VirtualFileRegistration {
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| {
        Arc::new(VirtualFileRegistry::new())
    });
    registry.register(prefix, provider.clone()).unwrap()
}

pub(crate) async fn fixture_with(
    rules: Value,
    overrides: Value,
) -> (TempDir, Scope, Arc<TextProvider>) {
    let temp = TempDir::new().unwrap();
    let mut section = section_with(temp.path(), json!({
        "edit_mode": "apply_patch",
        "virtual_files": rules,
    }));
    if let (Some(section), Some(overrides)) = (section.as_object_mut(), overrides.as_object()) {
        for (key, value) in overrides {
            section.insert(key.clone(), value.clone());
        }
    }
    let (root, _extension) = initialized(section).await;
    let provider = Arc::new(TextProvider::default());
    register_provider(&root, "mem", &provider);
    (temp, root, provider)
}

pub(crate) fn first_header(value: &Value) -> String {
    value["results"][0]["output"]
        .as_str()
        .expect("virtual target output")
        .lines()
        .next()
        .expect("first output line")
        .to_string()
}

pub(crate) fn header_tag(header: &str) -> String {
    header
        .rsplit_once('#')
        .expect("hashline tag separator")
        .1
        .trim_end_matches(']')
        .to_string()
}
