use std::collections::{BTreeMap, HashMap};

use rcode_core::{ConfigDiagnostic, ConfigDocument, ConfigPath, CoreError};
use serde_json::Value;

use super::provenance::SourceLayer;
use super::{loader_diagnostic, strip_escaped_command_literal, CommandRunner};

/// Value-free classification of an executable `!command` resolution failure.
pub(super) enum CommandResolutionFailure {
    Empty { path: String },
    Failed { path: String },
    Cutoff { path: String },
}

impl std::fmt::Debug for CommandResolutionFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty { .. } => formatter.write_str("CommandResolutionFailure::Empty"),
            Self::Failed { .. } => formatter.write_str("CommandResolutionFailure::Failed"),
            Self::Cutoff { .. } => formatter.write_str("CommandResolutionFailure::Cutoff"),
        }
    }
}

impl CommandResolutionFailure {
    fn path(&self) -> &str {
        match self {
            Self::Empty { path } | Self::Failed { path } | Self::Cutoff { path } => path,
        }
    }

    pub(super) fn diagnostic(&self) -> ConfigDiagnostic {
        match self {
            Self::Empty { .. } => loader_diagnostic(
                "command",
                "empty",
                "provide a non-empty shell command or remove the command marker",
            ),
            Self::Failed { .. } => loader_diagnostic(
                "command",
                "failed",
                "fix or remove the failing executable command value; commands must exit successfully and emit UTF-8 output",
            ),
            Self::Cutoff { .. } => loader_diagnostic(
                "command",
                "cutoff",
                "project command authorization changed before spawn; recheck workspace trust grants and retry",
            ),
        }
    }

    pub(super) fn into_core_error(self) -> CoreError {
        let path = self.path().to_owned();
        match self {
            Self::Empty { .. } => CoreError::Config(format!(
                "empty shell command at configuration path '{path}'; provide a non-empty shell command or remove the command marker"
            )),
            Self::Failed { .. } => CoreError::Config(format!(
                "shell command failed at configuration path '{path}'; fix or remove the failing executable command value"
            )),
            Self::Cutoff { .. } => CoreError::Config(format!(
                "workspace command authorization cutoff rejected execution at configuration path '{path}'"
            )),
        }
    }
}

/// Value-free failure when a per-spawn authorization cutoff rejects a command handoff.
pub(super) fn command_cutoff_error() -> CoreError {
    CoreError::Config(
        "workspace command authorization cutoff rejected execution before handoff".to_string(),
    )
}

/// Process-local evidence for command results already accepted at their original paths.
///
/// The raw expression is retained only as a private cache key; values are never formatted or
/// serialized for diagnostics. Callers replace an accepted cache only after its candidate is
/// accepted by the config store.
#[derive(Default)]
pub(super) struct CommandResolutionCache {
    entries: HashMap<CommandPath, CachedCommandEvidence>,
    /// Source-layer-scoped command outputs for one candidate assembly; never reused across
    /// different source layers at the same path.
    scoped_entries: BTreeMap<SourceLayer, HashMap<CommandPath, CachedCommand>>,
}

#[derive(Clone)]
struct CachedCommand {
    expression: String,
    output: String,
}
enum CachedCommandEvidence {
    Resolved(CachedCommand),
    Reverted {
        effective: Option<CachedCommand>,
        desired: Option<CachedCommand>,
    },
}

impl CachedCommandEvidence {
    fn matching(&self, expression: &str) -> Option<&CachedCommand> {
        match self {
            Self::Resolved(cached) if cached.expression == expression => Some(cached),
            Self::Resolved(_) => None,
            Self::Reverted { effective, desired } => desired
                .iter()
                .chain(effective.iter())
                .find(|cached| cached.expression == expression),
        }
    }

    fn effective(&self) -> Option<&CachedCommand> {
        match self {
            Self::Resolved(cached) => Some(cached),
            Self::Reverted { effective, .. } => effective.as_ref(),
        }
    }

    fn candidate(&self) -> Option<&CachedCommand> {
        match self {
            Self::Resolved(cached) => Some(cached),
            Self::Reverted { effective, desired } => desired.as_ref().or(effective.as_ref()),
        }
    }
}

impl CommandResolutionCache {
    /// Retains active effective evidence and desired evidence for commands overlapping the exact
    /// reverted paths from the successful `CORE-API-07` receipt, never the recomputed pending set.
    pub(super) fn preserve_reverted(
        active: &Self,
        desired: Self,
        reverted_paths: &[ConfigPath],
    ) -> Self {
        if reverted_paths.is_empty() {
            return desired;
        }

        let mut entries = HashMap::with_capacity(desired.entries.len());
        for (path, evidence) in desired.entries {
            let Some(command) = evidence.candidate().cloned() else {
                continue;
            };
            if overlaps_reverted_path(&path, reverted_paths) {
                let effective = if is_under_reverted_path(&path, reverted_paths) {
                    active
                        .entries
                        .get(&path)
                        .and_then(CachedCommandEvidence::effective)
                        .cloned()
                } else {
                    None
                };
                entries.insert(
                    path,
                    CachedCommandEvidence::Reverted {
                        effective,
                        desired: Some(command),
                    },
                );
            } else {
                entries.insert(path, CachedCommandEvidence::Resolved(command));
            }
        }

        for (path, evidence) in &active.entries {
            if is_under_reverted_path(path, reverted_paths) && !entries.contains_key(path) {
                if let Some(effective) = evidence.effective().cloned() {
                    entries.insert(
                        (*path).clone(),
                        CachedCommandEvidence::Reverted {
                            effective: Some(effective),
                            desired: None,
                        },
                    );
                }
            }
        }

        Self {
            entries,
            scoped_entries: BTreeMap::new(),
        }
    }
}

fn is_under_reverted_path(path: &CommandPath, reverted_paths: &[ConfigPath]) -> bool {
    reverted_paths.iter().any(|reverted| {
        let segments = reverted.segments();
        segments.len() <= path.0.len()
            && segments.iter().zip(&path.0).all(|(expected, actual)| {
                matches!(actual, PathSegment::Object(key) if key == expected)
            })
    })
}

fn overlaps_reverted_path(path: &CommandPath, reverted_paths: &[ConfigPath]) -> bool {
    is_under_reverted_path(path, reverted_paths)
        || reverted_paths.iter().any(|reverted| {
            let segments = reverted.segments();
            path.0.len() < segments.len()
                && path.0.iter().zip(segments).all(|(actual, expected)| {
                    matches!(actual, PathSegment::Object(key) if key == expected)
                })
        })
}

#[derive(Clone, Eq, Hash, PartialEq)]
struct CommandPath(Vec<PathSegment>);

#[derive(Clone, Eq, Hash, PartialEq)]
enum PathSegment {
    Object(String),
    Array(usize),
}

enum PathSegmentRef<'a> {
    Object(&'a str),
    Array(usize),
}

impl CommandPath {
    fn from_segments(segments: &[PathSegmentRef<'_>]) -> Self {
        Self(
            segments
                .iter()
                .map(|segment| match segment {
                    PathSegmentRef::Object(key) => PathSegment::Object((*key).to_owned()),
                    PathSegmentRef::Array(index) => PathSegment::Array(*index),
                })
                .collect(),
        )
    }

    fn key_segments(&self) -> Vec<String> {
        self.0
            .iter()
            .map(|segment| match segment {
                PathSegment::Object(key) => key.clone(),
                PathSegment::Array(index) => index.to_string(),
            })
            .collect()
    }
}

/// Resolves executable string leaves and returns evidence for the candidate's active results.
///
/// `reusable` is supplied only for loader-owned runtime source updates. Full reloads and editor
/// mutations pass `None`, preserving their existing command execution behavior. The returned
/// cache is a candidate result and must not replace accepted evidence until the candidate is
/// accepted, including an accepted unchanged proposal.
pub(super) async fn resolve_command_values(
    document: &mut ConfigDocument,
    runner: &dyn CommandRunner,
    reusable: Option<&CommandResolutionCache>,
) -> Result<CommandResolutionCache, CommandResolutionFailure> {
    resolve_command_values_with_cutoff(document, runner, reusable, |_| true).await
}

/// Resolves `!command` leaves with a synchronous authorization check immediately before each
/// child-process handoff (`CFG-API-13` command-spawn cutoff). A `false` cutoff prevents that
/// process (and any later command in the batch) from spawning and aborts resolution; cutoff is
/// also checked before any cached output is reused so revoked grants never serve old results.
pub(super) async fn resolve_command_values_with_cutoff<F>(
    document: &mut ConfigDocument,
    runner: &dyn CommandRunner,
    reusable: Option<&CommandResolutionCache>,
    mut cutoff: F,
) -> Result<CommandResolutionCache, CommandResolutionFailure>
where
    F: FnMut(&[String]) -> bool,
{
    let mut commands = Vec::new();
    let mut path = Vec::new();
    let mut display_path = String::new();
    for (key, value) in document.iter_mut() {
        path.clear();
        path.push(PathSegmentRef::Object(key));
        display_path.clear();
        display_path.push_str(key);
        collect_command_values(value, &mut path, &mut display_path, &mut commands);
    }

    let mut resolved = CommandResolutionCache::default();
    for (value, display_path, path) in commands {
        if !cutoff(&path.key_segments()) {
            return Err(CommandResolutionFailure::Cutoff { path: display_path });
        }
        let expression = value.as_str().to_owned();
        let command = expression
            .strip_prefix('!')
            .expect("only executable command values are collected");
        if command.trim().is_empty() {
            return Err(CommandResolutionFailure::Empty { path: display_path });
        }

        let output = match reusable
            .and_then(|cache| cache.entries.get(&path))
            .and_then(|cached| cached.matching(&expression))
        {
            Some(cached) => cached.output.clone(),
            None => runner
                .run(command)
                .await
                .map_err(|_| CommandResolutionFailure::Failed { path: display_path })?,
        };

        *value = output.clone();
        resolved.entries.insert(
            path,
            CachedCommandEvidence::Resolved(CachedCommand { expression, output }),
        );
    }

    Ok(resolved)
}

/// Single-pass, source-scoped `!command` resolution for detached workspace candidate views.
///
/// Commands are identified from `document` exactly once before any output is written back, so
/// escaped literals unescaped during collection and outputs beginning with `!` are never
/// re-executed. Cached results are keyed by `(source layer, path, original expression)` via
/// `source_for` and are never substituted across sources. `cutoff` runs both before cache reuse
/// and at the spawn handoff inside `CommandRunner::run_with_cutoff`.
pub(super) async fn resolve_scoped_command_values<F, S>(
    document: &mut ConfigDocument,
    runner: &dyn CommandRunner,
    cache: &mut CommandResolutionCache,
    source_for: &S,
    cutoff: &F,
) -> Result<(), CommandResolutionFailure>
where
    F: Fn(&[String]) -> bool + Sync,
    S: Fn(&[String]) -> Option<SourceLayer> + Sync,
{
    let mut commands = Vec::new();
    let mut path = Vec::new();
    let mut display_path = String::new();
    for (key, value) in document.iter_mut() {
        path.clear();
        path.push(PathSegmentRef::Object(key));
        display_path.clear();
        display_path.push_str(key);
        collect_command_values(value, &mut path, &mut display_path, &mut commands);
    }

    for (value, display_path, path) in commands {
        let key_segments = path.key_segments();
        if !cutoff(&key_segments) {
            return Err(CommandResolutionFailure::Cutoff { path: display_path });
        }
        let expression = value.as_str().to_owned();
        let command = expression
            .strip_prefix('!')
            .expect("only executable command values are collected");
        if command.trim().is_empty() {
            return Err(CommandResolutionFailure::Empty { path: display_path });
        }

        let source = source_for(&key_segments);
        let cached_output = source
            .and_then(|layer| cache.scoped_entries.get(&layer))
            .and_then(|entries| entries.get(&path))
            .filter(|cached| cached.expression == expression)
            .map(|cached| cached.output.clone());

        let output = match cached_output {
            Some(output) => output,
            None => {
                let handoff = || cutoff(&key_segments);
                match runner.run_with_cutoff(command, &handoff).await {
                    Ok(output) => output,
                    Err(_) => {
                        if !cutoff(&key_segments) {
                            return Err(CommandResolutionFailure::Cutoff { path: display_path });
                        }
                        return Err(CommandResolutionFailure::Failed { path: display_path });
                    }
                }
            }
        };

        if let Some(layer) = source {
            cache.scoped_entries.entry(layer).or_default().insert(
                path,
                CachedCommand {
                    expression,
                    output: output.clone(),
                },
            );
        }
        *value = output;
    }

    Ok(())
}

fn collect_command_values<'a>(
    value: &'a mut Value,
    path: &mut Vec<PathSegmentRef<'a>>,
    display_path: &mut String,
    commands: &mut Vec<(&'a mut String, String, CommandPath)>,
) {
    if is_selector_path(path) {
        return;
    }

    match value {
        Value::Object(object) => {
            for (key, value) in object {
                let path_length = path.len();
                path.push(PathSegmentRef::Object(key));
                let display_length = display_path.len();
                display_path.push('.');
                display_path.push_str(key);
                collect_command_values(value, path, display_path, commands);
                display_path.truncate(display_length);
                path.truncate(path_length);
            }
        }
        Value::Array(array) => {
            for (index, value) in array.iter_mut().enumerate() {
                let path_length = path.len();
                path.push(PathSegmentRef::Array(index));
                let display_length = display_path.len();
                std::fmt::Write::write_fmt(display_path, format_args!("[{index}]"))
                    .expect("writing an array index to a string cannot fail");
                collect_command_values(value, path, display_path, commands);
                display_path.truncate(display_length);
                path.truncate(path_length);
            }
        }
        Value::String(value) => {
            if !strip_escaped_command_literal(value) && value.starts_with('!') {
                commands.push((
                    value,
                    display_path.clone(),
                    CommandPath::from_segments(path),
                ));
            }
        }
        _ => {}
    }
}

fn is_selector_path(path: &[PathSegmentRef<'_>]) -> bool {
    matches!(
        path,
        [PathSegmentRef::Object("config_loader"), PathSegmentRef::Object("path")]
            | [PathSegmentRef::Object("config_loader"), PathSegmentRef::Object("env_prefix")]
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use serde_json::json;
    use std::sync::Mutex;

    struct RecordingRunner {
        commands: Mutex<Vec<String>>,
        output: String,
    }

    impl RecordingRunner {
        fn new(output: &str) -> Self {
            Self {
                commands: Mutex::new(Vec::new()),
                output: output.to_owned(),
            }
        }

        fn calls(&self) -> Vec<String> {
            self.commands.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl CommandRunner for RecordingRunner {
        async fn run(&self, command: &str) -> rcode_core::CoreResult<String> {
            self.commands.lock().unwrap().push(command.to_owned());
            Ok(self.output.clone())
        }
    }

    fn document(value: Value) -> ConfigDocument {
        value.as_object().unwrap().clone()
    }

    #[tokio::test]
    async fn reuses_exact_active_command_results_and_preserves_output_bytes() {
        let output = "first\r\nsecond \u{00e9}\0";
        let runner = RecordingRunner::new(output);
        let mut first = document(json!({
            "nested": {"command": "!read-value"},
            "commands": ["!read-array"]
        }));
        let accepted = resolve_command_values(&mut first, &runner, None)
            .await
            .unwrap();
        assert_eq!(
            first
                .get("nested")
                .unwrap()
                .get("command")
                .unwrap()
                .as_str()
                .unwrap()
                .as_bytes(),
            output.as_bytes()
        );
        assert_eq!(
            first
                .get("commands")
                .unwrap()
                .get(0)
                .unwrap()
                .as_str()
                .unwrap()
                .as_bytes(),
            output.as_bytes()
        );
        let calls = runner.calls();
        assert_eq!(calls.len(), 2);
        assert!(calls.contains(&"read-value".to_owned()));
        assert!(calls.contains(&"read-array".to_owned()));

        let mut unchanged = document(json!({
            "nested": {"command": "!read-value"},
            "commands": ["!read-array"]
        }));
        let _next = resolve_command_values(&mut unchanged, &runner, Some(&accepted))
            .await
            .unwrap();
        let mut full_reload = document(json!({
            "nested": {"command": "!read-value"},
            "commands": ["!read-array"]
        }));
        let _full_reload = resolve_command_values(&mut full_reload, &runner, None)
            .await
            .unwrap();
        assert_eq!(runner.calls().len(), 4);
        assert_eq!(
            unchanged
                .get("nested")
                .unwrap()
                .get("command")
                .unwrap()
                .as_str()
                .unwrap()
                .as_bytes(),
            output.as_bytes()
        );
        assert_eq!(
            unchanged
                .get("commands")
                .unwrap()
                .get(0)
                .unwrap()
                .as_str()
                .unwrap()
                .as_bytes(),
            output.as_bytes()
        );
    }

    #[tokio::test]
    async fn runs_changed_moved_and_newly_revealed_expressions() {
        let runner = RecordingRunner::new("resolved");
        let mut first = document(json!({
            "items": ["!array-command"],
            "left": "!same-command",
            "nested": {"command": "!old-command"}
        }));
        let accepted = resolve_command_values(&mut first, &runner, None)
            .await
            .unwrap();
        assert_eq!(runner.calls().len(), 3);

        let mut next = document(json!({
            "items": [],
            "left": "!same-command",
            "moved": "!same-command",
            "nested": {"command": "!new-command"},
            "revealed": "!array-command"
        }));
        let _next = resolve_command_values(&mut next, &runner, Some(&accepted))
            .await
            .unwrap();
        let calls = runner.calls();
        assert_eq!(calls.len(), 6);
        assert_eq!(
            calls.iter().filter(|call| call.as_str() == "same-command").count(),
            2
        );
        assert_eq!(
            calls.iter().filter(|call| call.as_str() == "old-command").count(),
            1
        );
        assert_eq!(
            calls.iter().filter(|call| call.as_str() == "new-command").count(),
            1
        );
        assert_eq!(
            calls.iter().filter(|call| call.as_str() == "array-command").count(),
            2
        );
        assert_eq!(next.get("left").unwrap(), "resolved");
        assert_eq!(next.get("moved").unwrap(), "resolved");
        assert_eq!(
            next.get("nested").unwrap().get("command").unwrap(),
            "resolved"
        );
        assert_eq!(next.get("revealed").unwrap(), "resolved");
    }

    #[tokio::test]
    async fn preserves_effective_and_desired_results_for_reverted_commands() {
        let effective_runner = RecordingRunner::new("effective-output");
        let mut effective_document = document(json!({
            "service": {"commands": ["!effective-command"]}
        }));
        let effective_cache = resolve_command_values(
            &mut effective_document,
            &effective_runner,
            None,
        )
        .await
        .unwrap();

        let desired_runner = RecordingRunner::new("desired-output");
        let mut desired_document = document(json!({
            "service": {"commands": ["!desired-command"]}
        }));
        let desired_cache =
            resolve_command_values(&mut desired_document, &desired_runner, None)
                .await
                .unwrap();

        let reverted_paths = [ConfigPath::new(["service"]).unwrap()];
        let mut accepted_cache = CommandResolutionCache::preserve_reverted(
            &effective_cache,
            desired_cache,
            &reverted_paths,
        );
        assert_eq!(effective_runner.calls(), vec!["effective-command"]);
        assert_eq!(desired_runner.calls(), vec!["desired-command"]);

        let unchanged_runner = RecordingRunner::new("unexpected-output");
        let mut unchanged_document = document(json!({
            "service": {"commands": ["!desired-command"]}
        }));
        let unchanged_cache = resolve_command_values(
            &mut unchanged_document,
            &unchanged_runner,
            Some(&accepted_cache),
        )
        .await
        .unwrap();
        assert!(unchanged_runner.calls().is_empty());
        assert_eq!(
            unchanged_document
                .get("service")
                .unwrap()
                .get("commands")
                .unwrap()
                .get(0)
                .unwrap(),
            "desired-output"
        );
        accepted_cache = CommandResolutionCache::preserve_reverted(
            &accepted_cache,
            unchanged_cache,
            &reverted_paths,
        );

        let withdrawal_runner = RecordingRunner::new("unexpected-output");
        let mut withdrawal_document = document(json!({
            "service": {"commands": ["!effective-command"]}
        }));
        let withdrawal_cache = resolve_command_values(
            &mut withdrawal_document,
            &withdrawal_runner,
            Some(&accepted_cache),
        )
        .await
        .unwrap();
        assert!(withdrawal_runner.calls().is_empty());
        assert_eq!(
            withdrawal_document
                .get("service")
                .unwrap()
                .get("commands")
                .unwrap()
                .get(0)
                .unwrap(),
            "effective-output"
        );
        let _accepted = CommandResolutionCache::preserve_reverted(
            &accepted_cache,
            withdrawal_cache,
            &[],
        );
    }

    #[tokio::test]
    async fn retains_effective_command_when_reverted_desired_has_no_expression() {
        let effective_runner = RecordingRunner::new("effective-output");
        let mut effective_document = document(json!({
            "service": {"command": "!effective-command"}
        }));
        let effective_cache = resolve_command_values(
            &mut effective_document,
            &effective_runner,
            None,
        )
        .await
        .unwrap();

        let desired_runner = RecordingRunner::new("unexpected-output");
        let mut desired_document = document(json!({"service": {}}));
        let desired_cache =
            resolve_command_values(&mut desired_document, &desired_runner, None)
                .await
                .unwrap();
        let reverted_paths = [ConfigPath::new(["service"]).unwrap()];
        let accepted_cache = CommandResolutionCache::preserve_reverted(
            &effective_cache,
            desired_cache,
            &reverted_paths,
        );

        let withdrawal_runner = RecordingRunner::new("unexpected-output");
        let mut withdrawal_document = document(json!({
            "service": {"command": "!effective-command"}
        }));
        let _withdrawal_cache = resolve_command_values(
            &mut withdrawal_document,
            &withdrawal_runner,
            Some(&accepted_cache),
        )
        .await
        .unwrap();
        assert!(desired_runner.calls().is_empty());
        assert!(withdrawal_runner.calls().is_empty());
        assert_eq!(
            withdrawal_document
                .get("service")
                .unwrap()
                .get("command")
                .unwrap(),
            "effective-output"
        );
    }

    #[tokio::test]
    async fn does_not_retain_command_discarded_by_ancestor_reversion() {
        let active_runner = RecordingRunner::new("active-output");
        let mut active_document = document(json!({
            "service": {"restart": "active"}
        }));
        let active_cache =
            resolve_command_values(&mut active_document, &active_runner, None)
                .await
                .unwrap();

        let desired_runner = RecordingRunner::new("discarded-output");
        let mut desired_document = document(json!({"service": "!read"}));
        let desired_cache =
            resolve_command_values(&mut desired_document, &desired_runner, None)
                .await
                .unwrap();
        let nested_reverted = [ConfigPath::new(["service", "restart"]).unwrap()];
        let reverted_cache = CommandResolutionCache::preserve_reverted(
            &active_cache,
            desired_cache,
            &nested_reverted,
        );

        let next_runner = RecordingRunner::new("unexpected-output");
        let mut next_document = document(json!({
            "service": {"other": "new"}
        }));
        let next_cache =
            resolve_command_values(&mut next_document, &next_runner, Some(&reverted_cache))
                .await
                .unwrap();
        let parent_reverted = [ConfigPath::new(["service"]).unwrap()];
        let reverted_cache = CommandResolutionCache::preserve_reverted(
            &reverted_cache,
            next_cache,
            &parent_reverted,
        );

        let withdrawal_runner = RecordingRunner::new("fresh-output");
        let mut withdrawal_document = document(json!({"service": "!read"}));
        let _withdrawal_cache = resolve_command_values(
            &mut withdrawal_document,
            &withdrawal_runner,
            Some(&reverted_cache),
        )
        .await
        .unwrap();

        assert_eq!(desired_runner.calls(), vec!["read"]);
        assert!(next_runner.calls().is_empty());
        assert_eq!(withdrawal_runner.calls(), vec!["read"]);
        assert_eq!(
            withdrawal_document.get("service").unwrap(),
            "fresh-output"
        );
    }

    #[tokio::test]
    async fn retains_effective_evidence_only_for_actual_reverted_paths() {
        let active_runner = RecordingRunner::new("active-output");
        let mut active_document = document(json!({
            "service": {
                "mode": "!active-mode",
                "flag": "!active-flag"
            }
        }));
        let active_cache =
            resolve_command_values(&mut active_document, &active_runner, None)
                .await
                .unwrap();

        let desired_runner = RecordingRunner::new("desired-output");
        let mut desired_document = document(json!({
            "service": {
                "mode": "!desired-mode",
                "flag": "!desired-flag"
            }
        }));
        let desired_cache =
            resolve_command_values(&mut desired_document, &desired_runner, None)
                .await
                .unwrap();

        let reverted_paths = [ConfigPath::new(["service", "mode"]).unwrap()];
        let reverted_cache = CommandResolutionCache::preserve_reverted(
            &active_cache,
            desired_cache,
            &reverted_paths,
        );

        let next_runner = RecordingRunner::new("fresh-output");
        let mut next_document = document(json!({
            "service": {
                "mode": "!active-mode",
                "flag": "!active-flag"
            }
        }));
        let _next_cache = resolve_command_values(
            &mut next_document,
            &next_runner,
            Some(&reverted_cache),
        )
        .await
        .unwrap();
        assert_eq!(
            next_runner.calls(),
            vec!["active-flag"],
            "only the actual reverted path retains active command evidence"
        );
        assert_eq!(
            next_document
                .get("service")
                .unwrap()
                .get("mode")
                .unwrap(),
            "active-output",
            "reverted path reuses retained active evidence"
        );
        assert_eq!(
            next_document
                .get("service")
                .unwrap()
                .get("flag")
                .unwrap(),
            "fresh-output",
            "non-reverted sibling must not inherit stale active evidence"
        );
    }



    #[tokio::test]
    async fn preserves_literal_escaping_and_selector_exclusions() {
        let runner = RecordingRunner::new("!command-output");
        let mut candidate = document(json!({
            "config_loader": {
                "path": "!not-a-command",
                "env_prefix": "\\!also-literal"
            },
            "config_loader.path": "!execute-dotted-path",
            "config_loader.env_prefix": "!execute-dotted-prefix",
            "literal": "\\!literal",
            "double": "\\\\!double",
            "triple": "\\\\\\!triple",
            "share": "\\\\server\\share",
            "not_escape": "\\n",
            "executable": "!execute"
        }));
        let cache = resolve_command_values(&mut candidate, &runner, None)
            .await
            .unwrap();

        let calls = runner.calls();
        assert_eq!(calls.len(), 3);
        assert!(calls.contains(&"execute".to_owned()));
        assert!(calls.contains(&"execute-dotted-path".to_owned()));
        assert!(calls.contains(&"execute-dotted-prefix".to_owned()));
        let config_loader = candidate.get("config_loader").unwrap();
        assert_eq!(config_loader.get("path").unwrap(), "!not-a-command");
        assert_eq!(
            config_loader.get("env_prefix").unwrap(),
            "\\!also-literal"
        );
        assert_eq!(
            candidate.get("config_loader.path").unwrap(),
            "!command-output"
        );
        assert_eq!(
            candidate.get("config_loader.env_prefix").unwrap(),
            "!command-output"
        );
        assert_eq!(candidate.get("literal").unwrap(), "!literal");
        assert_eq!(candidate.get("double").unwrap(), "\\!double");
        assert_eq!(candidate.get("triple").unwrap(), "\\\\!triple");
        assert_eq!(candidate.get("share").unwrap(), "\\\\server\\share");
        assert_eq!(candidate.get("not_escape").unwrap(), "\\n");
        assert_eq!(candidate.get("executable").unwrap(), "!command-output");
        assert_eq!(cache.entries.len(), 3);
    }

    #[tokio::test]
    async fn gate3_scoped_cache_separates_sources_and_expressions() {
        let runner = RecordingRunner::new("same-output");
        let mut cache = CommandResolutionCache::default();
        let shared_source = |_: &[String]| Some(SourceLayer::ProjectSharedFile);
        let local_source = |_: &[String]| Some(SourceLayer::ProjectLocalFile);

        let mut shared = document(json!({"ws": {"v": "!shared-expr"}}));
        resolve_scoped_command_values(
            &mut shared,
            &runner,
            &mut cache,
            &shared_source,
            &|_: &[String]| true,
        )
        .await
        .unwrap();
        let mut local = document(json!({"ws": {"v": "!local-expr"}}));
        resolve_scoped_command_values(
            &mut local,
            &runner,
            &mut cache,
            &local_source,
            &|_: &[String]| true,
        )
        .await
        .unwrap();
        assert_eq!(local["ws"]["v"], "same-output");
        assert_eq!(runner.calls(), vec!["shared-expr", "local-expr"]);

        // Identical source + path + expression reuses cached output with zero runner calls.
        let mut repeated = document(json!({"ws": {"v": "!local-expr"}}));
        resolve_scoped_command_values(
            &mut repeated,
            &runner,
            &mut cache,
            &local_source,
            &|_: &[String]| true,
        )
        .await
        .unwrap();
        assert_eq!(repeated["ws"]["v"], "same-output");
        assert_eq!(runner.calls().len(), 2);

        // Output starting with `!` and escaped literals are never re-scanned as commands.
        let bang_runner = RecordingRunner::new("!looks-like-command");
        let mut bang_doc = document(json!({"ws": {"v": "!bang-cmd"}, "lit": "\\!literal-cmd"}));
        resolve_scoped_command_values(
            &mut bang_doc,
            &bang_runner,
            &mut CommandResolutionCache::default(),
            &shared_source,
            &|_: &[String]| true,
        )
        .await
        .unwrap();
        assert_eq!(bang_doc["ws"]["v"], "!looks-like-command");
        assert_eq!(bang_doc["lit"], "!literal-cmd");
        assert_eq!(bang_runner.calls(), vec!["bang-cmd"]);
    }

    #[tokio::test]
    async fn gate3_handoff_cutoff_blocks_spawn_immediately() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let allowed = std::sync::Arc::new(AtomicBool::new(true));
        struct RevokeOnFirstRunner {
            allowed: std::sync::Arc<AtomicBool>,
            spawned: Mutex<Vec<String>>,
        }
        #[async_trait]
        impl CommandRunner for RevokeOnFirstRunner {
            async fn run(&self, command: &str) -> rcode_core::CoreResult<String> {
                self.spawned.lock().unwrap().push(command.to_owned());
                if command == "first" {
                    self.allowed.store(false, Ordering::SeqCst);
                }
                Ok("done".to_owned())
            }
        }
        let runner = RevokeOnFirstRunner {
            allowed: allowed.clone(),
            spawned: Mutex::new(Vec::new()),
        };
        let mut doc = document(json!({"a": "!first", "b": "!second"}));
        let cutoff = |_: &[String]| allowed.load(Ordering::SeqCst);
        let result = resolve_scoped_command_values(
            &mut doc,
            &runner,
            &mut CommandResolutionCache::default(),
            &|_: &[String]| Some(SourceLayer::ProjectSharedFile),
            &cutoff,
        )
        .await;
        assert!(result.is_err());
        assert_eq!(*runner.spawned.lock().unwrap(), vec!["first".to_string()]);

        let shell = crate::ShellCommandRunner;
        let rejected = shell
            .run_with_cutoff("printf should-not-spawn", &|| false)
            .await
            .expect_err("cutoff false rejects shell spawn");
        assert!(rejected.to_string().contains("cutoff rejected"));
        let allowed_out = shell
            .run_with_cutoff("printf ok", &|| true)
            .await
            .expect("cutoff true permits shell spawn");
        assert_eq!(allowed_out, "ok");
    }
}
