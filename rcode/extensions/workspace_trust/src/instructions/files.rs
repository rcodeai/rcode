//! Instruction discovery and bounded reference loading (`WTR-API-02`).
//!
//! Filesystem probes and reads run only after live authorization succeeds and are re-checked after
//! asynchronous I/O so stale or revoked results are never published (`WTR-ACC-08/09`).

use crate::config::InstructionSettings;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io::Read;
use std::path::{Component, Path, PathBuf};

const MAX_DIAGNOSTIC_LABEL: usize = 96;
const MAX_REFERENCE_PROBES: usize = 4096;

const CODE_INVALID_REFERENCE: &str = "invalid_reference";
const CODE_OUTSIDE: &str = "reference_outside_workspace";
const CODE_MISSING: &str = "reference_missing";
const CODE_NOT_REGULAR: &str = "reference_not_regular";
const CODE_INVALID_UTF8: &str = "invalid_utf8";
const CODE_DEPTH: &str = "reference_depth_exceeded";
const CODE_CYCLE: &str = "reference_cycle";
const CODE_BUDGET: &str = "budget_exceeded";
const CODE_LIMIT: &str = "limit_exceeded";

/// Snapshot of live authority inputs used to fence filesystem probes and reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LiveAuth {
    pub(crate) generation: u64,
    pub(crate) instructions: bool,
    pub(crate) references: bool,
}

/// One coalesced diagnostic entry, sorted by `(code, label)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Diagnostic {
    pub(crate) code: &'static str,
    pub(crate) label: String,
    pub(crate) count: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Segment {
    hop: usize,
    framed: String,
}

/// Immutable loaded result kept in the session cache; `render_with_refs` performs zero I/O.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LoadedInstructions {
    pub(crate) text: String,
    #[allow(dead_code)]
    pub(crate) diagnostics: Vec<Diagnostic>,
    segments: Vec<Segment>,
    max_chars: usize,
}

impl LoadedInstructions {
    pub(crate) fn render_with_refs(&self, allow_refs: bool) -> Option<String> {
        if allow_refs {
            return if self.text.is_empty() {
                None
            } else {
                Some(self.text.clone())
            };
        }
        render_packed(&self.segments, &[], self.max_chars, false)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LoadOutcome {
    Loaded(LoadedInstructions),
    Unauthorized,
    Stale,
}

fn is_plain_filename(name: &str) -> bool {
    if name.is_empty() || name == "." || name == ".." {
        return false;
    }
    if name.starts_with(' ') || name.ends_with(' ') {
        return false;
    }
    !name
        .chars()
        .any(|c| c == '/' || c == '\\' || c.is_control())
}

fn normal_depth(path: &Path, root: &Path) -> Option<usize> {
    let rel = path.strip_prefix(root).ok()?;
    let mut depth = 0usize;
    for component in rel.components() {
        match component {
            Component::Normal(_) => depth += 1,
            _ => return None,
        }
    }
    Some(depth)
}

/// Root (depth 0) through the visited directory pruned to `max_depth`, never above `root`.
pub(crate) fn directory_chain(root: &Path, visited: &Path, max_depth: usize) -> Vec<PathBuf> {
    if normal_depth(visited, root).is_none() {
        return Vec::new();
    }
    let Ok(rel) = visited.strip_prefix(root) else {
        return Vec::new();
    };
    let parts: Vec<_> = rel.components().collect();
    let take = parts.len().min(max_depth);
    let mut out = vec![root.to_path_buf()];
    let mut current = root.to_path_buf();
    for component in parts.into_iter().take(take) {
        if let Component::Normal(part) = component {
            current.push(part);
            out.push(current.clone());
        }
    }
    out
}

/// Merges accumulated per-session directory chains in deterministic root-to-deep order.
pub(crate) fn merge_chains(
    root: &Path,
    chains: &[Vec<PathBuf>],
    max_depth: usize,
) -> Vec<PathBuf> {
    let mut set = BTreeSet::new();
    for chain in chains {
        for dir in chain {
            if let Some(depth) = normal_depth(dir, root) {
                if depth <= max_depth {
                    set.insert(dir.clone());
                }
            }
        }
    }
    let mut dirs: Vec<PathBuf> = set.into_iter().collect();
    dirs.sort_by_key(|dir| normal_depth(dir, root).unwrap_or(0));
    dirs
}

pub(crate) async fn load(
    root: &Path,
    chains: &[Vec<PathBuf>],
    settings: &InstructionSettings,
    auth: &(dyn Fn() -> LiveAuth + Sync),
) -> LoadOutcome {
    if !settings.enabled {
        return LoadOutcome::Unauthorized;
    }
    let initial = auth();
    if !initial.instructions {
        return LoadOutcome::Unauthorized;
    }
    let start_generation = initial.generation;
    let refs_enabled = initial.references && settings.max_reference_depth > 0;
    let byte_limit = settings.max_chars.saturating_mul(4).saturating_add(4);

    let mut visited: HashSet<PathBuf> = HashSet::new();
    let mut segments: Vec<Segment> = Vec::new();
    let mut diagnostics: BTreeMap<(&'static str, String), usize> = BTreeMap::new();
    let mut probes = 0usize;
    let mut limit_reported = false;
    let mut frames: Vec<Frame> = Vec::new();

    let dirs = merge_chains(root, chains, settings.max_depth);
    for dir in dirs {
        for filename in &settings.filenames {
            if !is_plain_filename(filename) {
                continue;
            }
            if let Err(outcome) = check_live(auth, start_generation) {
                return outcome;
            }
            let candidate = dir.join(filename);
            let resolved = resolve_file(root, &candidate).await;
            if let Err(outcome) = check_live(auth, start_generation) {
                return outcome;
            }
            let Resolve::Regular(canonical) = resolved else {
                continue;
            };
            if visited.contains(&canonical) {
                continue;
            }
            let read = read_file(root, &canonical, byte_limit).await;
            if let Err(outcome) = check_live(auth, start_generation) {
                return outcome;
            }
            match read {
                ReadOutcome::Text(text) => {
                    let label = relative_label(root, &canonical);
                    push_segment(
                        &mut segments,
                        &mut diagnostics,
                        settings.max_chars,
                        0,
                        &label,
                        &text,
                    );
                    visited.insert(canonical.clone());
                    if refs_enabled {
                        frames.push(Frame {
                            canonical,
                            hop: 0,
                            refs: extract_references(&text).into_iter(),
                        });
                        if let Err(outcome) = drain_refs(
                            root,
                            settings,
                            settings.max_reference_depth,
                            byte_limit,
                            auth,
                            start_generation,
                            &mut frames,
                            &mut visited,
                            &mut segments,
                            &mut diagnostics,
                            &mut probes,
                            &mut limit_reported,
                        )
                        .await
                        {
                            return outcome;
                        }
                    }
                }
                ReadOutcome::Oversized => {
                    add_diag(
                        &mut diagnostics,
                        CODE_BUDGET,
                        relative_label(root, &canonical),
                    );
                }
                ReadOutcome::InvalidUtf8 => {
                    add_diag(
                        &mut diagnostics,
                        CODE_INVALID_UTF8,
                        relative_label(root, &canonical),
                    );
                }
                ReadOutcome::Missing
                | ReadOutcome::Outside
                | ReadOutcome::Unreadable => {}
            }
        }
    }

    let ordered = collect_diagnostics(diagnostics);
    let lines: Vec<String> = ordered.iter().map(format_diagnostic).collect();
    let text = render_packed(&segments, &lines, settings.max_chars, true).unwrap_or_default();
    LoadOutcome::Loaded(LoadedInstructions {
        text,
        diagnostics: ordered,
        segments,
        max_chars: settings.max_chars,
    })
}

fn check_live(
    auth: &(dyn Fn() -> LiveAuth + Sync),
    start_generation: u64,
) -> Result<LiveAuth, LoadOutcome> {
    let live = auth();
    if !live.instructions {
        return Err(LoadOutcome::Unauthorized);
    }
    if live.generation != start_generation {
        return Err(LoadOutcome::Stale);
    }
    Ok(live)
}

#[allow(clippy::too_many_arguments)]
async fn drain_refs(
    root: &Path,
    settings: &InstructionSettings,
    max_reference_depth: usize,
    byte_limit: usize,
    auth: &(dyn Fn() -> LiveAuth + Sync),
    start_generation: u64,
    frames: &mut Vec<Frame>,
    visited: &mut HashSet<PathBuf>,
    segments: &mut Vec<Segment>,
    diagnostics: &mut BTreeMap<(&'static str, String), usize>,
    probes: &mut usize,
    limit_reported: &mut bool,
) -> Result<(), LoadOutcome> {
    while !frames.is_empty() {
        let next = frames.last_mut().and_then(|frame| frame.refs.next());
        let Some(candidate) = next else {
            frames.pop();
            continue;
        };
        let live = check_live(auth, start_generation)?;
        if !live.references {
            return Err(LoadOutcome::Stale);
        }
        let raw_label = match &candidate {
            RefCandidate::Valid(target) => safe_label(target),
            RefCandidate::Invalid(raw) => safe_label(raw),
        };
        let RefCandidate::Valid(target) = candidate else {
            add_diag(diagnostics, CODE_INVALID_REFERENCE, raw_label);
            continue;
        };
        let parent_hop = frames.last().map(|frame| frame.hop).unwrap_or(0);
        let child_hop = parent_hop.saturating_add(1);
        if child_hop > max_reference_depth {
            add_diag(diagnostics, CODE_DEPTH, raw_label);
            continue;
        }
        if *probes >= MAX_REFERENCE_PROBES {
            if !*limit_reported {
                add_diag(diagnostics, CODE_LIMIT, "references".to_string());
                *limit_reported = true;
            }
            continue;
        }
        *probes += 1;
        let relative = normalize_relative(&target);
        let candidate_path = root.join(&relative);
        let resolved = resolve_file(root, &candidate_path).await;
        check_live(auth, start_generation)?;
        match resolved {
            Resolve::Missing => add_diag(diagnostics, CODE_MISSING, raw_label),
            Resolve::Outside => {
                // Never include the resolved outside path in diagnostics.
                add_diag(diagnostics, CODE_OUTSIDE, raw_label);
            }
            Resolve::NotRegular => add_diag(diagnostics, CODE_NOT_REGULAR, raw_label),
            Resolve::Regular(canonical) => {
                if frames.iter().any(|frame| frame.canonical == canonical) {
                    let label = relative_label(root, &canonical);
                    add_diag(diagnostics, CODE_CYCLE, label);
                    continue;
                }
                if visited.contains(&canonical) {
                    continue;
                }
                let read = read_file(root, &canonical, byte_limit).await;
                check_live(auth, start_generation)?;
                match read {
                    ReadOutcome::Text(text) => {
                        let label = relative_label(root, &canonical);
                        push_segment(
                            segments,
                            diagnostics,
                            settings.max_chars,
                            child_hop,
                            &label,
                            &text,
                        );
                        visited.insert(canonical.clone());
                        frames.push(Frame {
                            canonical,
                            hop: child_hop,
                            refs: extract_references(&text).into_iter(),
                        });
                    }
                    ReadOutcome::Oversized => {
                        let label = relative_label(root, &canonical);
                        add_diag(diagnostics, CODE_BUDGET, label);
                    }
                    ReadOutcome::InvalidUtf8 => {
                        let label = relative_label(root, &canonical);
                        add_diag(diagnostics, CODE_INVALID_UTF8, label);
                    }
                    ReadOutcome::Missing => add_diag(diagnostics, CODE_MISSING, raw_label),
                    ReadOutcome::Outside => add_diag(diagnostics, CODE_OUTSIDE, raw_label),
                    ReadOutcome::Unreadable => {}
                }
            }
        }
    }
    Ok(())
}

struct Frame {
    canonical: PathBuf,
    hop: usize,
    refs: std::vec::IntoIter<RefCandidate>,
}

fn push_segment(
    segments: &mut Vec<Segment>,
    diagnostics: &mut BTreeMap<(&'static str, String), usize>,
    max_chars: usize,
    hop: usize,
    label: &str,
    text: &str,
) {
    let framed = format!("--- {label} ---\n{text}");
    if framed.chars().count() > max_chars {
        add_diag(diagnostics, CODE_BUDGET, label.to_string());
        return;
    }
    segments.push(Segment { hop, framed });
}

fn render_packed(
    segments: &[Segment],
    diagnostic_lines: &[String],
    max_chars: usize,
    allow_refs: bool,
) -> Option<String> {
    let mut chosen: Vec<&Segment> = Vec::new();
    let mut used = 0usize;
    for segment in segments {
        if !allow_refs && segment.hop > 0 {
            continue;
        }
        let len = segment.framed.chars().count();
        let separator = if chosen.is_empty() { 0 } else { 2 };
        if used.saturating_add(separator).saturating_add(len) <= max_chars {
            used += separator + len;
            chosen.push(segment);
        }
    }
    if chosen.is_empty() {
        return None;
    }
    let mut out = String::new();
    for (index, segment) in chosen.iter().enumerate() {
        if index > 0 {
            out.push_str("\n\n");
        }
        out.push_str(&segment.framed);
    }
    let mut trailer_started = false;
    for line in diagnostic_lines {
        let separator = if trailer_started { 1 } else { 2 };
        let line_len = line.chars().count();
        if used.saturating_add(separator).saturating_add(line_len) <= max_chars {
            out.push_str(if trailer_started { "\n" } else { "\n\n" });
            out.push_str(line);
            used += separator + line_len;
            trailer_started = true;
        }
    }
    Some(out)
}

fn add_diag(
    diagnostics: &mut BTreeMap<(&'static str, String), usize>,
    code: &'static str,
    label: String,
) {
    *diagnostics.entry((code, label)).or_insert(0) += 1;
}

fn collect_diagnostics(map: BTreeMap<(&'static str, String), usize>) -> Vec<Diagnostic> {
    map.into_iter()
        .map(|((code, label), count)| Diagnostic { code, label, count })
        .collect()
}

fn format_diagnostic(diag: &Diagnostic) -> String {
    format!("{}: {} ({})", diag.code, diag.label, diag.count)
}

enum Resolve {
    Missing,
    Outside,
    NotRegular,
    Regular(PathBuf),
}

async fn resolve_file(root: &Path, candidate: &Path) -> Resolve {
    let root = root.to_path_buf();
    let candidate = candidate.to_path_buf();
    tokio::task::spawn_blocking(move || match std::fs::canonicalize(&candidate) {
        Ok(canonical) if !canonical.starts_with(&root) => Resolve::Outside,
        Ok(canonical) => match std::fs::metadata(&canonical) {
            Ok(meta) if meta.is_file() => Resolve::Regular(canonical),
            Ok(_) => Resolve::NotRegular,
            Err(_) => Resolve::Missing,
        },
        Err(_) => Resolve::Missing,
    })
    .await
    .unwrap_or(Resolve::Missing)
}

enum ReadOutcome {
    Text(String),
    Oversized,
    InvalidUtf8,
    Missing,
    Outside,
    Unreadable,
}

fn root_identity_mismatch() -> std::io::Error {
    std::io::Error::other("workspace root identity mismatch")
}

/// Open a capability-bound handle to canonical `root` and verify it still names that exact root.
fn open_bound_root(root: &Path) -> std::io::Result<cap_std::fs::Dir> {
    if !root.is_absolute() || std::fs::canonicalize(root)? != root {
        return Err(root_identity_mismatch());
    }
    let dir = cap_std::fs::Dir::open_ambient_dir(root, cap_std::ambient_authority())?;
    let opened_meta = dir.try_clone()?.into_std_file().metadata()?;
    let path_meta = std::fs::metadata(root)?;
    if !opened_meta.is_dir() || !path_meta.is_dir() {
        return Err(root_identity_mismatch());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if opened_meta.dev() != path_meta.dev() || opened_meta.ino() != path_meta.ino() {
            return Err(root_identity_mismatch());
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        if path_meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(root_identity_mismatch());
        }
    }
    Ok(dir)
}

/// Open the checked canonical relative target through the bound root handle and read from that handle.
fn read_under_bound_dir(
    dir: &cap_std::fs::Dir,
    root: &Path,
    canonical: &Path,
    byte_limit: usize,
) -> ReadOutcome {
    match std::fs::canonicalize(canonical) {
        Ok(current) if current == canonical && current.starts_with(root) => {}
        Ok(_) => return ReadOutcome::Outside,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return ReadOutcome::Missing,
        Err(_) => return ReadOutcome::Unreadable,
    }
    let Ok(rel) = canonical.strip_prefix(root) else {
        return ReadOutcome::Outside;
    };
    if rel.as_os_str().is_empty()
        || !rel.components().all(|part| matches!(part, Component::Normal(_)))
    {
        return ReadOutcome::Outside;
    }
    // Open the canonical relative path relative to the bound root handle, never by absolute path.
    // In-root symlinks were already resolved to their relative canonical target above; if a path
    // component is substituted, `Dir::open` still resolves beneath the bound directory handle.
    let opened = match dir.open(rel) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return ReadOutcome::Missing,
        Err(err)
            if matches!(
                err.kind(),
                std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::InvalidInput
            ) =>
        {
            return ReadOutcome::Outside;
        }
        Err(_) => return ReadOutcome::Unreadable,
    };
    let file: std::fs::File = opened.into_std();
    match file.metadata() {
        Ok(meta) if meta.is_file() => {}
        _ => return ReadOutcome::Unreadable,
    }
    let cap = u64::try_from(byte_limit)
        .unwrap_or(u64::MAX)
        .saturating_add(1);
    let mut buf = Vec::new();
    if file.take(cap).read_to_end(&mut buf).is_err() {
        return ReadOutcome::Unreadable;
    }
    if u64::try_from(buf.len()).unwrap_or(u64::MAX) > u64::try_from(byte_limit).unwrap_or(u64::MAX) {
        return ReadOutcome::Oversized;
    }
    let bytes = if buf.starts_with(&[0xEF, 0xBB, 0xBF]) {
        &buf[3..]
    } else {
        &buf[..]
    };
    match std::str::from_utf8(bytes) {
        Ok(text) => ReadOutcome::Text(text.to_string()),
        Err(_) => ReadOutcome::InvalidUtf8,
    }
}

async fn read_file(root: &Path, canonical: &Path, byte_limit: usize) -> ReadOutcome {
    let root = root.to_path_buf();
    let canonical = canonical.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let dir = match open_bound_root(&root) {
            Ok(dir) => dir,
            Err(_) => return ReadOutcome::Unreadable,
        };
        read_under_bound_dir(&dir, &root, &canonical, byte_limit)
    })
    .await
    .unwrap_or(ReadOutcome::Unreadable)
}

enum RefCandidate {
    Valid(String),
    Invalid(String),
}

fn extract_references(content: &str) -> Vec<RefCandidate> {
    let mut out = Vec::new();
    let mut fence: Option<(char, usize)> = None;
    for raw_line in content.split('\n') {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        let leading = line.bytes().take_while(|b| *b == b' ').count();
        let rest = if leading <= line.len() { &line[leading..] } else { "" };
        if let Some((marker, min_run)) = fence {
            if leading <= 3 {
                if let Some((ch, run, tail)) = fence_run(rest) {
                    if ch == marker && run >= min_run && tail.chars().all(|c| c == ' ') {
                        fence = None;
                    }
                }
            }
            continue;
        }
        if leading > 3 {
            continue;
        }
        if let Some((ch, run, _)) = fence_run(rest) {
            if run >= 3 {
                fence = Some((ch, run));
                continue;
            }
        }
        let trimmed = rest.trim_end_matches(' ');
        if !trimmed.starts_with('@') {
            continue;
        }
        out.push(parse_reference(trimmed));
    }
    out
}

fn fence_run(text: &str) -> Option<(char, usize, &str)> {
    let mut chars = text.chars();
    let first = chars.next()?;
    if first != '`' && first != '~' {
        return None;
    }
    let mut run = 1usize;
    let mut byte_end = first.len_utf8();
    for ch in chars {
        if ch == first {
            run += 1;
            byte_end += ch.len_utf8();
        } else {
            break;
        }
    }
    Some((first, run, &text[byte_end..]))
}

fn parse_reference(line: &str) -> RefCandidate {
    let after = &line[1..];
    if let Some(quoted) = after.strip_prefix('"') {
        let mut chars = quoted.chars();
        let mut target = String::new();
        let mut closed = false;
        while let Some(ch) = chars.next() {
            if ch == '"' {
                closed = true;
                break;
            }
            if ch == '\\' {
                match chars.next() {
                    Some('"') => target.push('"'),
                    _ => return RefCandidate::Invalid(after.to_string()),
                }
            } else {
                target.push(ch);
            }
        }
        if !closed || chars.any(|c| c != ' ') || !valid_target(&target) {
            return RefCandidate::Invalid(after.to_string());
        }
        return RefCandidate::Valid(target);
    }
    if after.is_empty()
        || after.contains('"')
        || after.chars().any(char::is_whitespace)
        || !valid_target(after)
    {
        return RefCandidate::Invalid(after.to_string());
    }
    RefCandidate::Valid(after.to_string())
}

fn valid_target(target: &str) -> bool {
    if target.is_empty()
        || target.starts_with('/')
        || target.starts_with('\\')
        || target.starts_with('~')
        || target.starts_with('!')
    {
        return false;
    }
    for ch in target.chars() {
        if ch.is_control()
            || matches!(
                ch,
                '\\' | ':' | '~' | '*' | '?' | '[' | ']' | '{' | '}' | '$' | '`'
            )
        {
            return false;
        }
    }
    !target.split('/').any(|segment| segment == "..")
}

fn normalize_relative(target: &str) -> PathBuf {
    let mut out = PathBuf::new();
    for part in target.split('/') {
        if !part.is_empty() && part != "." {
            out.push(part);
        }
    }
    out
}

fn safe_label(raw: &str) -> String {
    raw.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .take(MAX_DIAGNOSTIC_LABEL)
        .collect()
}

fn relative_label(root: &Path, canonical: &Path) -> String {
    match canonical.strip_prefix(root) {
        Ok(rel) => rel
            .components()
            .filter_map(|component| match component {
                Component::Normal(part) => Some(part.to_string_lossy().into_owned()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("/"),
        Err(_) => "file".to_string(),
    }
}

#[cfg(test)]
mod tests;
