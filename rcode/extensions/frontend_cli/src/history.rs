//! Bounded, file-backed interactive input history (`CLI-API-04`, `CLI-API-06`, `CLI-ACC-03`).

use rcode_core::Scope;
use rcode_protocol::{CommandHistory, CommandInputs, CommandRegistry};
#[cfg(test)]
use rcode_protocol::CommandSpec;
use std::borrow::Cow;
use std::collections::HashMap;
use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
/// Maximum number of remembered lines; older entries are dropped first.
const MAX_ENTRIES: usize = 2_000;

/// Process-local sequence making temporary save names unique even within one directory.
static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(1);

/// Input history split into volatile recall and the active durable history projection.
#[derive(Default)]
pub(crate) struct History {
    entries: Vec<Arc<str>>,
    persistent_entries: Vec<Arc<str>>,
}

impl History {
    /// Loads only entries eligible for the active durable history sink.
    ///
    /// A missing file is empty, while any other I/O failure is reported to the caller so it can
    /// disable persistence without overwriting the destination.
    #[cfg(test)]
    pub(crate) fn load(path: &Path, commands: &[CommandSpec]) -> io::Result<Self> {
        let contents = match fs::read_to_string(path) {
            Ok(contents) => contents,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(Self::default());
            }
            Err(error) => return Err(error),
        };
        let mut history = Self::default();
        for line in contents.lines() {
            let decoded = decode_entry(line);
            let eligibility =
                crate::commands::history_policy_for_specs(decoded.as_ref(), commands);
            if eligibility == CommandHistory::Persistent {
                history.push(decoded.as_ref(), eligibility);
            }
        }
        Ok(history)
    }

    /// Loads history with asynchronous input refinement for only visible caller routes.
    pub(crate) async fn load_with_registry(
        path: &Path,
        command_view: &crate::commands::CommandView,
        registry: &CommandRegistry,
        scope: &Scope,
    ) -> io::Result<Self> {
        let contents = match fs::read_to_string(path) {
            Ok(contents) => contents,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(Self::default());
            }
            Err(error) => return Err(error),
        };
        let mut history = Self::default();
        let mut command_inputs_cache = HashMap::new();
        for line in contents.lines() {
            let decoded = decode_entry(line);
            let policy = crate::commands::history_policy(decoded.as_ref(), command_view);
            if policy == CommandHistory::None {
                continue;
            }
            let eligibility = if let Some(caller_name) =
                command_view.registered_caller_for_input(decoded.as_ref())
            {
                let cache_key = registry
                    .get(&caller_name)
                    .map(|command| command.spec().name.clone())
                    .unwrap_or(caller_name);
                if !command_inputs_cache.contains_key(&cache_key) {
                    let command_inputs = registry.command_inputs(scope, decoded.as_ref()).await;
                    command_inputs_cache.insert(cache_key.clone(), command_inputs);
                }
                crate::commands::history_eligibility(
                    decoded.as_ref(),
                    command_view,
                    command_inputs_cache
                        .get(&cache_key)
                        .expect("selected caller inputs are cached"),
                )
            } else {
                policy
            };
            if eligibility == CommandHistory::Persistent {
                history.push(decoded.as_ref(), eligibility);
            }
        }
        Ok(history)
    }

    /// Read-only view of all eligible entries used for interactive recall.
    pub(crate) fn entries(&self) -> &[Arc<str>] {
        &self.entries
    }

    /// Read-only view used by checkpoint capture and durable persistence.
    pub(crate) fn persistent_entries(&self) -> &[Arc<str>] {
        &self.persistent_entries
    }

    /// Installs checkpoint entries that remain eligible for the current durable sink.
    #[cfg(test)]
    pub(crate) fn from_entries(entries: Vec<String>, commands: &[CommandSpec]) -> Self {
        let mut history = Self::default();
        for entry in entries {
            let eligibility = crate::commands::history_policy_for_specs(&entry, commands);
            if eligibility == CommandHistory::Persistent {
                history.push(&entry, eligibility);
            }
        }
        history
    }

    /// Installs checkpoint entries through the current effective command snapshot.
    pub(crate) fn from_entries_with_inputs(
        entries: Vec<String>,
        command_view: &crate::commands::CommandView,
        command_inputs: &CommandInputs,
    ) -> Self {
        let mut history = Self::default();
        for entry in entries {
            let eligibility =
                crate::commands::history_eligibility(&entry, command_view, command_inputs);
            if eligibility == CommandHistory::Persistent {
                history.push(&entry, eligibility);
            }
        }
        history
    }

    /// Records one eligible entry, trimming ordinary prompts while preserving raw slash commands.
    pub(crate) fn push(&mut self, entry: &str, eligibility: CommandHistory) {
        if eligibility == CommandHistory::None {
            return;
        }
        // Match Protocol's raw leading-slash rule without allocating a decoded command name.
        let is_raw_slash_command = entry
            .chars()
            .find(|character| !character.is_whitespace())
            .is_some_and(|character| character == '/');
        let entry = if is_raw_slash_command {
            entry
        } else {
            entry.trim()
        };
        if !entry.is_empty() {
            self.insert(entry, eligibility);
        }
    }

    fn insert(&mut self, entry: &str, eligibility: CommandHistory) {
        if eligibility == CommandHistory::None {
            return;
        }
        let add_to_recall = self
            .entries
            .last()
            .map_or(true, |last| last.as_ref() != entry);
        let add_to_persistent = eligibility == CommandHistory::Persistent
            && self
                .persistent_entries
                .last()
                .map_or(true, |last| last.as_ref() != entry);
        if !add_to_recall && !add_to_persistent {
            return;
        }

        let entry = self
            .entries
            .last()
            .filter(|last| last.as_ref() == entry)
            .or_else(|| {
                self.persistent_entries
                    .last()
                    .filter(|last| last.as_ref() == entry)
            })
            .map(Arc::clone)
            .unwrap_or_else(|| Arc::<str>::from(entry));
        if add_to_recall {
            append_bounded(&mut self.entries, Arc::clone(&entry));
        }
        if add_to_persistent {
            append_bounded(&mut self.persistent_entries, entry);
        }
    }

    /// Atomically replaces `path` with the eligible history using a unique same-directory
    /// temporary file (`CLI-API-04`).
    ///
    /// An empty durable history writes nothing, so a frontend that never received eligible
    /// input neither creates a stray file nor truncates an existing one. Any failure leaves the
    /// destination untouched and removes the temporary file before returning.
    pub(crate) fn save(&self, path: &Path) -> io::Result<()> {
        if self.persistent_entries.is_empty() {
            return Ok(());
        }
        let parent = match path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => Path::new("."),
        };
        fs::create_dir_all(parent)?;
        let file_name = path.file_name().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "history path has no file name")
        })?;

        let capacity = self
            .persistent_entries
            .iter()
            .fold(0usize, |capacity, entry| {
                capacity.saturating_add(for_each_encoded_part(entry, |_| {}).saturating_add(1))
            });
        let mut contents = String::with_capacity(capacity);
        for entry in &self.persistent_entries {
            for_each_encoded_part(entry, |part| contents.push_str(part));
            contents.push('\n');
        }
        let (temporary, mut file) = create_temporary(parent, file_name)?;
        // One write for the complete persisted form. The shared escaping helper keeps this
        // byte-for-byte aligned with checkpoint fingerprinting (`CLI-API-05`, `CLI-API-06`).
        let written = file.write_all(contents.as_bytes());
        drop(file);
        if let Err(error) = written {
            let _ = fs::remove_file(&temporary);
            return Err(error);
        }
        if let Err(error) = fs::rename(&temporary, path) {
            let _ = fs::remove_file(&temporary);
            return Err(error);
        }
        Ok(())
    }
}

fn append_bounded(entries: &mut Vec<Arc<str>>, entry: Arc<str>) {
    if entries.len() >= MAX_ENTRIES {
        entries.remove(0);
    }
    entries.push(entry);
}

/// Visits the encoded slices of one entry and returns its encoded byte length. Sharing this
/// helper keeps file persistence and checkpoint fingerprints in the same canonical form
/// (`CLI-API-05`, `CLI-API-06`).
pub(crate) fn for_each_encoded_part(entry: &str, mut visit: impl FnMut(&str)) -> usize {
    let mut encoded_len = 0usize;
    let mut plain_start = 0usize;
    for (index, character) in entry.char_indices() {
        let escape = match character {
            '\\' => "\\\\",
            '\n' => "\\n",
            '\r' => "\\r",
            _ => continue,
        };
        if plain_start < index {
            let plain = &entry[plain_start..index];
            encoded_len = encoded_len.saturating_add(plain.len());
            visit(plain);
        }
        encoded_len = encoded_len.saturating_add(escape.len());
        visit(escape);
        plain_start = index + character.len_utf8();
    }
    if plain_start < entry.len() {
        let plain = &entry[plain_start..];
        encoded_len = encoded_len.saturating_add(plain.len());
        visit(plain);
    }
    encoded_len
}

fn decode_entry(encoded: &str) -> Cow<'_, str> {
    let mut decoded = None;
    let mut plain_start = 0usize;
    let mut characters = encoded.char_indices().peekable();
    while let Some((index, character)) = characters.next() {
        if character != '\\' {
            continue;
        }
        let Some((next_index, next_character)) = characters.peek().copied() else {
            continue;
        };
        let decoded_character = match next_character {
            '\\' => '\\',
            'n' => '\n',
            'r' => '\r',
            _ => continue,
        };
        let output = decoded.get_or_insert_with(|| String::with_capacity(encoded.len()));
        output.push_str(&encoded[plain_start..index]);
        output.push(decoded_character);
        characters.next();
        plain_start = next_index + next_character.len_utf8();
    }
    match decoded {
        Some(mut decoded) => {
            decoded.push_str(&encoded[plain_start..]);
            Cow::Owned(decoded)
        }
        None => Cow::Borrowed(encoded),
    }
}

/// Creates a new uniquely named temporary file beside the destination (`CLI-API-04`).
pub(crate) fn create_temporary(
    parent: &Path,
    file_name: &std::ffi::OsStr,
) -> io::Result<(std::path::PathBuf, std::fs::File)> {
    for _ in 0..64 {
        let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let mut name = OsString::from(".");
        name.push(file_name);
        name.push(format!(".tmp.{}.{}", std::process::id(), sequence));
        let candidate = parent.join(name);
        match OpenOptions::new().write(true).create_new(true).open(&candidate) {
            Ok(file) => return Ok((candidate, file)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "unable to create a unique history temporary file",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::CommandInputPolicy;
    use std::path::Path;

    fn policy(history: CommandHistory, echo: bool) -> CommandInputPolicy {
        CommandInputPolicy { history, echo }
    }

    fn descriptor(
        name: &str,
        input_policy: CommandInputPolicy,
        alternative_policy: Option<CommandInputPolicy>,
    ) -> CommandSpec {
        CommandSpec {
            name: name.to_string(),
            aliases: Vec::new(),
            summary: "history test command".to_string(),
            grammar: rcode_protocol::CommandGrammar {
                alternatives: vec![rcode_protocol::CommandAlternative {
                    arguments: Vec::new(),
                    options: Vec::new(),
                    input_policy: alternative_policy,
                }],
            },
            input_policy,
        }
    }

    fn text(entries: &[Arc<str>]) -> Vec<&str> {
        entries.iter().map(|entry| entry.as_ref()).collect()
    }

    fn assert_no_temporary_files(directory: &Path) {
        let leftovers = std::fs::read_dir(directory)
            .expect("directory is readable")
            .map(|entry| {
                entry
                    .expect("directory entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .filter(|name| name.contains(".tmp."))
            .collect::<Vec<_>>();
        assert!(
            leftovers.is_empty(),
            "temporary files remain: {leftovers:?}"
        );
    }

    #[test]
    fn history_skips_blank_lines_and_deduplicates_each_eligible_projection() {
        let mut history = History::default();
        history.push("  first  ", CommandHistory::Persistent);
        history.push("first", CommandHistory::Persistent);
        history.push("", CommandHistory::Persistent);
        history.push("volatile", CommandHistory::Process);
        history.push("volatile", CommandHistory::Process);
        history.push("first", CommandHistory::Persistent);

        assert_eq!(text(history.entries()), vec!["first", "volatile", "first"]);
        assert_eq!(text(history.persistent_entries()), vec!["first"]);
        assert!(Arc::ptr_eq(
            &history.entries()[0],
            &history.persistent_entries()[0]
        ));
    }

    #[test]
    fn process_only_entries_cannot_evict_durable_history() {
        let mut history = History::default();
        history.push("durable", CommandHistory::Persistent);
        for index in 0..MAX_ENTRIES {
            history.push(&format!("volatile-{index}"), CommandHistory::Process);
        }

        assert_eq!(history.entries().len(), MAX_ENTRIES);
        assert_eq!(
            history.entries().first().map(|entry| entry.as_ref()),
            Some("volatile-0")
        );
        assert_eq!(text(history.persistent_entries()), vec!["durable"]);
    }

    #[test]
    fn history_round_trips_through_a_unique_temporary_directory() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("nested").join("cli-history");
        let mut history = History::default();
        history.push("/help", CommandHistory::Persistent);
        history.push("hello world", CommandHistory::Persistent);
        history.save(&path).expect("history is writable");

        let contents = std::fs::read_to_string(&path).expect("history file exists");
        assert_eq!(contents, "/help\nhello world\n");

        let commands = [descriptor(
            "/help",
            policy(CommandHistory::Persistent, true),
            None,
        )];
        let loaded = History::load(&path, &commands).expect("history loads");
        assert_eq!(text(loaded.entries()), vec!["/help", "hello world"]);
        assert_eq!(text(loaded.persistent_entries()), vec!["/help", "hello world"]);
    }

    #[test]
    fn raw_command_bytes_survive_recall_file_and_checkpoint_import() {
        let input = "  /help path\\ ";
        let mut help = descriptor(
            "/help",
            policy(CommandHistory::Persistent, true),
            None,
        );
        help.grammar.alternatives[0]
            .arguments
            .push(rcode_protocol::CommandArgSpec {
                name: "topic".to_string(),
                syntax_label: None,
                kind: rcode_protocol::CommandArgKind::FreeTextRemainder,
                cardinality: rcode_protocol::CommandArgCardinality::Optional,
                candidate_source: None,
                raw_syntax: None,
            });
        let commands = [help];
        let mut history = History::default();
        history.push(input, CommandHistory::Persistent);

        assert_eq!(text(history.entries()), vec![input]);
        assert_eq!(text(history.persistent_entries()), vec![input]);

        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("cli-history");
        history.save(&path).expect("history is writable");
        let loaded = History::load(&path, &commands).expect("history loads");
        assert_eq!(text(loaded.entries()), vec![input]);
        assert_eq!(text(loaded.persistent_entries()), vec![input]);

        let restored = History::from_entries(vec![input.to_string()], &commands);
        assert_eq!(text(restored.entries()), vec![input]);
        assert_eq!(text(restored.persistent_entries()), vec![input]);
    }

    #[test]
    fn raw_invalid_command_newline_survives_process_recall() {
        let input = "/unregistered command\n";
        let mut history = History::default();
        history.push(input, CommandHistory::Process);

        assert_eq!(text(history.entries()), vec![input]);
        assert!(history.persistent_entries().is_empty());
    }

    #[test]
    fn ordinary_whitespace_and_quoted_or_escaped_slash_prompts_are_trimmed() {
        let mut history = History::default();
        history.push("  ordinary prompt  ", CommandHistory::Persistent);
        history.push("  \"/unregistered command\"  ", CommandHistory::Persistent);
        history.push("  \\/unregistered command  ", CommandHistory::Persistent);

        assert_eq!(
            text(history.entries()),
            vec![
                "ordinary prompt",
                "\"/unregistered command\"",
                "\\/unregistered command"
            ]
        );
    }

    // CLI-ACC-13: multiline prompts and literal escape sequences survive history persistence.
    #[test]
    fn multiline_history_round_trips_escaped_entries() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("cli-history");
        let entry = concat!(
            "line one",
            "\n",
            r"literal \n and literal slash \\ and carriage ",
            "\r",
            "line",
        );
        let mut history = History::default();
        history.push(entry, CommandHistory::Persistent);
        history.save(&path).expect("history is writable");

        let contents = std::fs::read_to_string(&path).expect("history file exists");
        assert_eq!(
            contents,
            concat!(
                r"line one\nliteral \\n and literal slash \\\\ and carriage \rline",
                "\n"
            )
        );
        assert_eq!(
            text(History::load(&path, &[])
                .expect("history loads")
                .entries()),
            vec![entry]
        );
    }

    #[test]
    fn history_load_keeps_unknown_legacy_escapes_literal() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("cli-history");
        std::fs::write(&path, concat!(r"C:\path\x", "\n", r"legacy \q", "\n"))
            .expect("history is writable");

        assert_eq!(
            text(History::load(&path, &[])
                .expect("history loads")
                .entries()),
            vec![r"C:\path\x", r"legacy \q"]
        );
    }

    #[test]
    fn file_import_filters_current_policy_without_changing_other_eligible_inputs() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("cli-history");
        std::fs::write(
            &path,
            concat!(
                "/omit\n",
                "/volatile\n",
                "/malformed \"unfinished\n",
                "/unknown\n",
                "\"/omit\"\n",
            ),
        )
        .expect("history is writable");
        let commands = [
            descriptor("/omit", policy(CommandHistory::None, false), None),
            descriptor("/volatile", policy(CommandHistory::Process, false), None),
            descriptor(
                "/malformed",
                policy(CommandHistory::Persistent, true),
                Some(policy(CommandHistory::None, false)),
            ),
        ];

        let loaded = History::load(&path, &commands).expect("history loads");
        assert_eq!(text(loaded.entries()), vec!["\"/omit\""]);
        assert_eq!(text(loaded.persistent_entries()), vec!["\"/omit\""]);
    }

    #[test]
    fn checkpoint_import_filters_and_bounds_durable_entries() {
        let commands = [descriptor(
            "/omit",
            policy(CommandHistory::None, false),
            None,
        )];
        let entries = (0..MAX_ENTRIES + 1)
            .map(|index| {
                if index == 0 {
                    "/omit".to_string()
                } else {
                    format!("entry-{index}")
                }
            })
            .collect();

        let history = History::from_entries(entries, &commands);
        assert_eq!(history.entries().len(), MAX_ENTRIES);
        assert_eq!(
            history.entries().first().map(|entry| entry.as_ref()),
            Some("entry-1")
        );
        assert_eq!(history.persistent_entries().len(), MAX_ENTRIES);
    }

    #[test]
    fn missing_history_is_empty_and_io_failures_are_reported() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let missing = directory.path().join("missing");
        assert!(
            History::load(&missing, &[])
                .expect("a missing history file loads as empty")
                .entries()
                .is_empty()
        );

        let unreadable = directory.path().join("history-directory");
        std::fs::create_dir(&unreadable).expect("temporary directory");
        assert!(History::load(&unreadable, &[]).is_err());
    }

    #[test]
    fn save_replaces_atomically_and_removes_temporary_files() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("cli-history");
        std::fs::write(&path, "/old\n").expect("old history is writable");
        let mut history = History::default();
        history.push("/new", CommandHistory::Persistent);
        history.save(&path).expect("history is writable");

        assert_eq!(
            std::fs::read_to_string(&path).expect("history is readable"),
            "/new\n"
        );
        assert_no_temporary_files(directory.path());
    }

    #[test]
    fn failed_save_removes_temporary_file_and_leaves_destination_unchanged() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let destination = directory.path().join("history-directory");
        std::fs::create_dir(&destination).expect("temporary directory");
        let mut history = History::default();
        history.push("/new", CommandHistory::Persistent);
        assert!(history.save(&destination).is_err());
        assert!(destination.is_dir());
        assert_no_temporary_files(directory.path());
    }

    #[test]
    fn empty_durable_history_neither_creates_nor_truncates_a_file() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("nested").join("cli-history");
        let mut history = History::default();
        history.push("process only", CommandHistory::Process);
        history.save(&path).expect("no-op save succeeds");
        assert!(!path.exists());
        assert!(!path.parent().expect("parent exists").exists());

        let existing = directory.path().join("cli-history");
        std::fs::write(&existing, "/old\n").expect("existing history is writable");
        history
            .save(&existing)
            .expect("process-only save is a no-op");
        assert_eq!(
            std::fs::read_to_string(&existing).expect("existing history remains readable"),
            "/old\n"
        );
    }
}
