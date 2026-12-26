//! Ordered shell operation policy shared by configuration and managed execution.
//!
//! The policy is a pure value: matching is lexical, token-wise, case-sensitive, and never
//! touches the filesystem. User rules are evaluated first, followed by the conservative built-in
//! allow rules, and finally `default_action`.
//!
//! Spec: PROTO-API-04, TOOL-API-02

use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// Action chosen for one shell operation.
///
/// Spec: PROTO-API-04, TOOL-API-02
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShellAction {
    Allow,
    Deny,
    #[default]
    Ask,
}

/// Kind of shell operation evaluated against a rule.
///
/// Spec: PROTO-API-04, TOOL-API-02
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShellOperationKind {
    External,
    Builtin,
    Function,
    Source,
    Redirect,
}

/// One expanded shell operation presented to [`ShellPolicy::decide`].
///
/// `target` is the expanded command name, resolved external path, or file target for the
/// operation kind, and `args` are the already-expanded argument tokens (excluding the target).
///
/// Spec: PROTO-API-04, TOOL-API-02
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShellOperation {
    pub kind: ShellOperationKind,
    pub target: String,
    pub args: Vec<String>,
    pub cwd: PathBuf,
}

/// Token matching mode for a shell rule.
///
/// Spec: PROTO-API-04, TOOL-API-02
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShellMatch {
    #[default]
    Exact,
    Glob,
}

/// One ordered shell operation rule.
///
/// In `Exact` mode `target` and each configured `args` token match the complete token exactly.
/// In `Glob` mode `*` and `?` match zero or more characters or one character within a token,
/// and a final standalone `**` argument token matches the remaining arguments. An absent `args`
/// matches any arguments; an empty `args` list matches only zero arguments.
///
/// Spec: PROTO-API-04, TOOL-API-02
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShellRule {
    pub kind: ShellOperationKind,
    pub target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args: Option<Vec<String>>,
    #[serde(rename = "match", default)]
    pub match_mode: ShellMatch,
    pub action: ShellAction,
}

/// Effective immutable shell policy inherited by every child scope.
///
/// Spec: PROTO-API-04, TOOL-API-02, PROTO-INV-02
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ShellPolicy {
    /// Whether trusted system and user login profiles load before agent input.
    pub load_profile: bool,
    /// Whether the user bashrc loads before agent input.
    pub load_bashrc: bool,
    /// Action used when neither a user rule nor a built-in allow rule matches.
    pub default_action: ShellAction,
    /// Ordered user rules, evaluated before the appended built-in allow rules.
    pub execute_policy: Vec<ShellRule>,
}

impl Default for ShellPolicy {
    fn default() -> Self {
        Self {
            load_profile: true,
            load_bashrc: true,
            default_action: ShellAction::Ask,
            execute_policy: Vec::new(),
        }
    }
}

impl ShellPolicy {
    /// Validates the configured rule shapes.
    ///
    /// Unknown fields, invalid actions and invalid kinds are rejected during deserialization;
    /// this checks malformed rule contents without touching the filesystem.
    ///
    /// Spec: PROTO-API-04, TOOL-API-02
    pub fn validate(&self) -> Result<(), String> {
        for (index, rule) in self.execute_policy.iter().enumerate() {
            if rule.target.is_empty() {
                return Err(format!("shell rule {index}: target must not be empty"));
            }
            if rule.kind == ShellOperationKind::External
                && rule.match_mode == ShellMatch::Exact
                && !is_absolute_external_target(&rule.target)
            {
                return Err(format!(
                    "shell rule {index}: exact external target must be an absolute resolved path"
                ));
            }
        }
        Ok(())
    }

    /// Chooses the action for one expanded shell operation.
    ///
    /// Ordered user rules are evaluated first and stop at the first match, so an explicit user
    /// deny overrides a matching built-in allow. Built-in allow rules are appended after the
    /// complete user list, and only unmatched operations fall through to `default_action`.
    ///
    /// Spec: PROTO-API-04, TOOL-API-02
    pub fn decide(&self, operation: &ShellOperation) -> ShellAction {
        for rule in &self.execute_policy {
            if rule.matches(operation) {
                return rule.action;
            }
        }
        if matches_builtin_allow(operation) {
            return ShellAction::Allow;
        }
        self.default_action
    }
}

/// Accepts Unix-style absolute paths on every platform and native absolute paths otherwise.
fn is_absolute_external_target(target: &str) -> bool {
    target.starts_with('/') || std::path::Path::new(target).is_absolute()
}

impl ShellRule {
    fn matches(&self, operation: &ShellOperation) -> bool {
        if self.kind != operation.kind
            || !token_matches(&self.target, &operation.target, self.match_mode)
        {
            return false;
        }
        match &self.args {
            None => true,
            Some(expected) => args_match(expected, &operation.args, self.match_mode),
        }
    }
}

/// Conservative built-in allows appended after the complete user rule list.
///
/// Only simple builtins (never same-named functions) and fixed trusted external paths with no
/// arguments are allowed; no basename or arbitrary PATH lookup is ever matched.
fn matches_builtin_allow(operation: &ShellOperation) -> bool {
    match operation.kind {
        ShellOperationKind::Builtin => match operation.target.as_str() {
            "pwd" | "echo" | "true" | "false" | "cd" => true,
            "export" => builtin_export_allow(&operation.args),
            _ => false,
        },
        ShellOperationKind::External => {
            operation.args.is_empty()
                && matches!(
                    operation.target.as_str(),
                    "/bin/ls"
                        | "/usr/bin/ls"
                        | "/bin/uname"
                        | "/usr/bin/uname"
                        | "/bin/whoami"
                        | "/usr/bin/whoami"
                )
        }
        ShellOperationKind::Function | ShellOperationKind::Source | ShellOperationKind::Redirect => {
            false
        }
    }
}

/// Auto-allows only ordinary variable exports: one or more `NAME` or `NAME=value` arguments.
///
/// Options, invalid variable names, and sensitive command-loader variables require the configured
/// default action or an explicit user rule instead.
fn builtin_export_allow(args: &[String]) -> bool {
    !args.is_empty() && args.iter().all(|argument| is_ordinary_export_argument(argument))
}

fn is_ordinary_export_argument(argument: &str) -> bool {
    if argument.starts_with('-') {
        return false;
    }
    let name = argument
        .split_once('=')
        .map_or(argument, |(name, _)| name);
    is_ordinary_variable_name(name) && !is_sensitive_export_variable(name)
}

fn is_ordinary_variable_name(name: &str) -> bool {
    let mut characters = name.chars();
    match characters.next() {
        Some(first) if first.is_ascii_alphabetic() || first == '_' => {}
        _ => return false,
    }
    characters.all(|character| character.is_ascii_alphanumeric() || character == '_')
}

fn is_sensitive_export_variable(name: &str) -> bool {
    name.starts_with("LD_")
        || name.starts_with("DYLD_")
        || matches!(
            name,
            "BASH_ENV"
                | "ENV"
                | "PATH"
                | "IFS"
                | "CDPATH"
                | "GLOBIGNORE"
                | "SHELLOPTS"
                | "BASHOPTS"
                | "BASH_LOADABLES_PATH"
                | "PROMPT_COMMAND"
                | "PS4"
                | "PYTHONPATH"
                | "PYTHONSTARTUP"
                | "PERL5LIB"
                | "PERL5OPT"
                | "RUBYLIB"
                | "RUBYOPT"
                | "NODE_OPTIONS"
                | "JAVA_TOOL_OPTIONS"
        )
}

fn token_matches(pattern: &str, token: &str, mode: ShellMatch) -> bool {
    match mode {
        ShellMatch::Exact => pattern == token,
        ShellMatch::Glob => wildcard_match(pattern, token),
    }
}

fn args_match(expected: &[String], actual: &[String], mode: ShellMatch) -> bool {
    match mode {
        ShellMatch::Exact => expected == actual,
        ShellMatch::Glob => {
            if let Some((last, prefix)) = expected.split_last() {
                if last == "**" {
                    return actual.len() >= prefix.len()
                        && prefix
                            .iter()
                            .zip(actual)
                            .all(|(pattern, token)| token_matches(pattern, token, ShellMatch::Glob));
                }
            }
            expected.len() == actual.len()
                && expected
                    .iter()
                    .zip(actual)
                    .all(|(pattern, token)| token_matches(pattern, token, ShellMatch::Glob))
        }
    }
}

/// Pure, bounded, non-backtracking wildcard match for `*` and `?` within one token.
///
/// The pattern is split on `*`; the first segment is anchored to the token start when the
/// pattern does not begin with `*`, the last segment is anchored to the token end when the
/// pattern does not end with `*`, and each middle segment is matched at its leftmost position
/// while scanning strictly forward. Every scan is bounded by the token length and never retries
/// an earlier position, so there is no recursive or exponential backtracking.
fn wildcard_match(pattern: &str, token: &str) -> bool {
    let pattern_char_count = pattern.chars().count();
    let token_char_count = token.chars().count();

    // Fast path: without `*` the whole token must match in place, allocation-free.
    if !pattern.contains('*') {
        return pattern_char_count == token_char_count
            && pattern.chars().zip(token.chars()).all(|(pattern, token)| {
                pattern == '?' || pattern == token
            });
    }

    let pattern: Vec<char> = pattern.chars().collect();
    let token: Vec<char> = token.chars().collect();

    let mut segments: Vec<&[char]> = Vec::new();
    for segment in pattern.split(|character| *character == '*') {
        if !segment.is_empty() {
            segments.push(segment);
        }
    }
    if segments.is_empty() {
        return true;
    }

    let mut remaining = token.as_slice();
    let mut first = 0;
    if pattern[0] != '*' {
        let segment = segments[0];
        if remaining.len() < segment.len()
            || !segment_matches(segment, &remaining[..segment.len()])
        {
            return false;
        }
        remaining = &remaining[segment.len()..];
        first = 1;
    }

    let mut last = segments.len();
    if pattern[pattern.len() - 1] != '*' && last > first {
        last -= 1;
        let segment = segments[last];
        let tail_start = remaining.len().checked_sub(segment.len());
        match tail_start {
            Some(start) if segment_matches(segment, &remaining[start..]) => {
                remaining = &remaining[..start];
            }
            _ => return false,
        }
    }

    for &segment in &segments[first..last] {
        match find_segment(segment, remaining) {
            Some(position) => remaining = &remaining[position + segment.len()..],
            None => return false,
        }
    }
    true
}

fn segment_matches(pattern: &[char], token: &[char]) -> bool {
    pattern.len() == token.len()
        && pattern
            .iter()
            .zip(token)
            .all(|(pattern, token)| *pattern == '?' || pattern == token)
}

fn find_segment(segment: &[char], token: &[char]) -> Option<usize> {
    if segment.len() > token.len() {
        return None;
    }
    let last_start = token.len() - segment.len();
    for start in 0..=last_start {
        if segment_matches(segment, &token[start..start + segment.len()]) {
            return Some(start);
        }
    }
    None
}
