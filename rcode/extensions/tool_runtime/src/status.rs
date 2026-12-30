//! Workspace directory status bar providers (`TOOL-API-07`, `PROTO-API-09`, `PROTO-API-11`).
//!
//! Both providers are synchronous, I/O-free projections from the shared safe
//! `StatusDisplayInput::paths` snapshot plus the home and process cwd captured once by this
//! owner during `init`.

use rcode_core::CoreResult;
use rcode_protocol::{
    status_path_label, StatusBarItemProvider, StatusBarRegistry, StatusDisplayInput, StatusPaths,
    StatusValueDemand, StatusValueKind, StatusVariableDeclaration,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(crate) const WORKSPACE_DIR_KEY: &str = "tool_workspace_dir";
pub(crate) const WORKSPACE_DIR_NAME_KEY: &str = "tool_workspace_dir_name";
const WORKSPACE_DIR_DESCRIPTION: &str =
    "effective workspace root directory of the focused session";
const WORKSPACE_DIR_NAME_DESCRIPTION: &str =
    "name of the effective workspace root directory of the focused session";

/// Registers both workspace directory providers on the shared status registry.
///
/// Spec: TOOL-API-07, PROTO-API-09
pub(crate) fn register_providers(
    registry: &StatusBarRegistry,
    home: Option<PathBuf>,
    cwd: Option<PathBuf>,
) -> CoreResult<()> {
    registry.register(Arc::new(WorkspaceStatusProvider {
        name_only: false,
        home: home.clone(),
        cwd: cwd.clone(),
    }))?;
    registry.register(Arc::new(WorkspaceStatusProvider {
        name_only: true,
        home,
        cwd,
    }))
}

struct WorkspaceStatusProvider {
    name_only: bool,
    home: Option<PathBuf>,
    cwd: Option<PathBuf>,
}

impl StatusBarItemProvider for WorkspaceStatusProvider {
    fn declaration(&self) -> StatusVariableDeclaration {
        let (key, description) = if self.name_only {
            (WORKSPACE_DIR_NAME_KEY, WORKSPACE_DIR_NAME_DESCRIPTION)
        } else {
            (WORKSPACE_DIR_KEY, WORKSPACE_DIR_DESCRIPTION)
        };
        StatusVariableDeclaration {
            key,
            description,
            kind: StatusValueKind::Text,
            demand: StatusValueDemand {
                paths: true,
                ..StatusValueDemand::default()
            },
        }
    }

    fn value(&self, input: &StatusDisplayInput<'_>) -> Option<String> {
        if input.session_id.is_none() {
            return None;
        }
        let paths = input.paths?;
        let workspace_root = paths.workspace_root.as_deref()?;
        let resolved = resolve_workspace_root(workspace_root, paths, self.cwd.as_deref())?;
        Some(status_path_label(
            &resolved,
            self.home.as_deref(),
            self.name_only,
        ))
    }
}

/// Resolves `workspace_root` lexically like tool execution: absolute roots stay fixed, while
/// relative roots resolve against the captured policy base, then the session directory, then
/// the captured process cwd.
///
/// Spec: TOOL-API-07
fn resolve_workspace_root(
    workspace_root: &Path,
    paths: &StatusPaths,
    cwd: Option<&Path>,
) -> Option<PathBuf> {
    if workspace_root.is_absolute() {
        return Some(workspace_root.to_path_buf());
    }
    let base = paths
        .base_directory
        .as_deref()
        .or(paths.directory.as_deref())
        .or(cwd)?;
    Some(base.join(workspace_root))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_core::{ConfigDocument, Scope, ScopeId};
    use rcode_protocol::SessionId;

    fn scope_id() -> ScopeId {
        Scope::new_root(ConfigDocument::new()).id()
    }

    fn absolute(parts: &[&str]) -> PathBuf {
        #[cfg(windows)]
        let mut path = PathBuf::from("C:\\");
        #[cfg(not(windows))]
        let mut path = PathBuf::from("/");
        for part in parts {
            path.push(part);
        }
        path
    }

    fn paths(
        root: Option<PathBuf>,
        base: Option<PathBuf>,
        directory: Option<PathBuf>,
    ) -> StatusPaths {
        StatusPaths {
            scope_id: scope_id(),
            directory,
            workspace_root: root,
            base_directory: base,
        }
    }

    fn provider(name_only: bool, home: Option<&Path>, cwd: Option<&Path>) -> WorkspaceStatusProvider {
        WorkspaceStatusProvider {
            name_only,
            home: home.map(Path::to_path_buf),
            cwd: cwd.map(Path::to_path_buf),
        }
    }

    fn display<'a>(
        session_id: Option<&'a SessionId>,
        paths: Option<&'a StatusPaths>,
    ) -> StatusDisplayInput<'a> {
        StatusDisplayInput {
            session_id,
            paths,
            ..StatusDisplayInput::default()
        }
    }

    fn expected_path(parts: &[&str]) -> String {
        let mut path = PathBuf::from("~");
        for part in parts {
            path.push(part);
        }
        path.to_string_lossy().into_owned()
    }

    #[test]
    fn declarations_are_text_with_only_paths_demand() {
        for (name_only, key) in [
            (false, WORKSPACE_DIR_KEY),
            (true, WORKSPACE_DIR_NAME_KEY),
        ] {
            let declaration = provider(name_only, None, None).declaration();
            assert_eq!(declaration.key, key);
            assert_eq!(declaration.kind, StatusValueKind::Text);
            assert_eq!(
                declaration.demand,
                StatusValueDemand {
                    paths: true,
                    ..StatusValueDemand::default()
                }
            );
            assert!(!declaration.description.is_empty());
        }
    }

    #[test]
    fn relative_root_priority_uses_base_then_session_directory_then_cwd() {
        let session = SessionId::new("session-1");
        let cwd = absolute(&["cwd"]);
        let directory = absolute(&["session-dir"]);
        let base = absolute(&["policy-base"]);
        const RELATIVE_ROOT: &str = "workspace";

        let with_base = paths(Some(PathBuf::from(RELATIVE_ROOT)), Some(base.clone()), Some(directory.clone()));
        let value = provider(false, None, Some(&cwd))
            .value(&display(Some(&session), Some(&with_base)))
            .expect("base resolves relative root");
        assert_eq!(value, base.join(RELATIVE_ROOT).to_string_lossy().into_owned());

        let with_directory = paths(Some(PathBuf::from(RELATIVE_ROOT)), None, Some(directory.clone()));
        let value = provider(false, None, Some(&cwd))
            .value(&display(Some(&session), Some(&with_directory)))
            .expect("session directory resolves relative root");
        assert_eq!(value, directory.join(RELATIVE_ROOT).to_string_lossy().into_owned());

        let with_cwd = paths(Some(PathBuf::from(RELATIVE_ROOT)), None, None);
        let value = provider(false, None, Some(&cwd))
            .value(&display(Some(&session), Some(&with_cwd)))
            .expect("captured cwd resolves relative root");
        assert_eq!(value, cwd.join(RELATIVE_ROOT).to_string_lossy().into_owned());
    }

    #[test]
    fn absolute_root_stays_fixed_and_home_abbreviation_is_component_exact() {
        let session = SessionId::new("session-1");
        let home = absolute(&["home", "user"]);
        let fixed = absolute(&["abs", "workspace"]);
        let absolute_paths = paths(
            Some(fixed.clone()),
            Some(absolute(&["other", "base"])),
            Some(absolute(&["other", "session"])),
        );
        let value = provider(false, Some(&home), Some(&fixed))
            .value(&display(Some(&session), Some(&absolute_paths)))
            .expect("absolute root");
        assert_eq!(value, fixed.to_string_lossy().into_owned());

        let under_home = paths(
            Some(absolute(&["home", "user", "project"])),
            None,
            None,
        );
        let value = provider(false, Some(&home), None)
            .value(&display(Some(&session), Some(&under_home)))
            .expect("root under home");
        assert_eq!(value, expected_path(&["project"]));
        let name = provider(true, Some(&home), None)
            .value(&display(Some(&session), Some(&under_home)))
            .expect("name under home");
        assert_eq!(name, "project");

        let home_itself = paths(Some(home.clone()), None, None);
        let value = provider(false, Some(&home), None)
            .value(&display(Some(&session), Some(&home_itself)))
            .expect("home root");
        assert_eq!(value, "~");
        let name = provider(true, Some(&home), None)
            .value(&display(Some(&session), Some(&home_itself)))
            .expect("home name");
        assert_eq!(
            name,
            home.file_name()
                .expect("home basename")
                .to_string_lossy()
                .into_owned()
        );

        let sibling_prefix = paths(
            Some(absolute(&["home", "user2", "project"])),
            None,
            None,
        );
        let value = provider(false, Some(&home), None)
            .value(&display(Some(&session), Some(&sibling_prefix)))
            .expect("sibling-prefix root");
        assert_eq!(
            value,
            absolute(&["home", "user2", "project"])
                .to_string_lossy()
                .into_owned()
        );

        let root = absolute(&[]);
        let root_paths = paths(Some(root.clone()), None, None);
        let value = provider(false, Some(&home), None)
            .value(&display(Some(&session), Some(&root_paths)))
            .expect("root path");
        assert_eq!(value, root.to_string_lossy().into_owned());
        let name = provider(true, Some(&home), None)
            .value(&display(Some(&session), Some(&root_paths)))
            .expect("root name");
        assert_eq!(name, root.to_string_lossy().into_owned());
    }

    #[test]
    fn missing_focus_snapshot_root_or_base_is_absent() {
        let session = SessionId::new("session-1");
        let cwd = absolute(&["cwd"]);
        let present = paths(
            Some(PathBuf::from("workspace")),
            Some(absolute(&["base"])),
            Some(absolute(&["session"])),
        );
        let full = provider(false, None, Some(&cwd));

        assert_eq!(full.value(&display(None, Some(&present))), None);
        assert_eq!(full.value(&display(Some(&session), None)), None);
        assert_eq!(
            full.value(&display(
                Some(&session),
                Some(&paths(None, Some(absolute(&["base"])), None))
            )),
            None
        );
        let relative_only = paths(Some(PathBuf::from("workspace")), None, None);
        assert!(
            full.value(&display(Some(&session), Some(&relative_only)))
                .is_some(),
            "captured cwd is the final relative base"
        );
        assert_eq!(
            provider(false, None, None).value(&display(Some(&session), Some(&relative_only))),
            None,
            "missing final base is absent"
        );
    }
}
