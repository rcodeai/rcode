//! `PROTO-ACC-04` / `PROTO-INV-02`: `WorkspacePolicy::narrow` may only tighten permissions.
//!
//! CTR-INV-07: policies are pure values; these tests touch no filesystem paths.

use rcode_core::CoreError;
use rcode_protocol::{
    ShellAction, ShellMatch, ShellOperationKind, ShellPolicy, ShellRule, WorkspacePolicy,
};
use std::path::PathBuf;
use std::sync::Arc;

fn roots(paths: &[&str]) -> Arc<[PathBuf]> {
    paths
        .iter()
        .map(|path| PathBuf::from(*path))
        .collect::<Vec<PathBuf>>()
        .into()
}

fn chain(policy: &WorkspacePolicy) -> Vec<PathBuf> {
    policy.ancestor_roots.to_vec()
}

fn shell_policy(action: ShellAction) -> ShellPolicy {
    ShellPolicy {
        load_profile: false,
        load_bashrc: false,
        default_action: action,
        execute_policy: vec![ShellRule {
            kind: ShellOperationKind::Builtin,
            target: "custom".to_string(),
            args: None,
            match_mode: ShellMatch::Exact,
            action,
        }],
    }
}

fn policy_with_ancestry_and_shell(
    ancestor_roots: &[&str],
    root: &str,
    default_timeout_ms: u64,
    max_output_bytes: usize,
    shell: ShellPolicy,
) -> WorkspacePolicy {
    WorkspacePolicy {
        ancestor_roots: roots(ancestor_roots),
        base_directory: None,
        workspace_root: PathBuf::from(root),
        default_timeout_ms,
        max_output_bytes,
        shell,
    }
}

fn policy_with_ancestry(
    ancestor_roots: &[&str],
    root: &str,
    default_timeout_ms: u64,
    max_output_bytes: usize,
) -> WorkspacePolicy {
    policy_with_ancestry_and_shell(
        ancestor_roots,
        root,
        default_timeout_ms,
        max_output_bytes,
        ShellPolicy::default(),
    )
}

fn policy(
    root: &str,
    default_timeout_ms: u64,
    max_output_bytes: usize,
) -> WorkspacePolicy {
    policy_with_ancestry(&[], root, default_timeout_ms, max_output_bytes)
}

#[test]
fn narrow_caps_timeout_and_output() {
    let parent = policy("/workspace", 30_000, 65_536);
    let requested = policy("/workspace/project", 5_000, 1_024);

    let narrowed = parent
        .narrow(&requested)
        .expect("a descendant root must be allowed");

    assert_eq!(
        narrowed.workspace_root,
        PathBuf::from("/workspace/project")
    );
    assert_eq!(narrowed.default_timeout_ms, 5_000);
    assert_eq!(narrowed.max_output_bytes, 1_024);
}

#[test]
fn narrow_never_widens_caps_requested_above_the_parent() {
    let parent = policy("/workspace", 1_000, 2_048);
    let requested = policy("/workspace", 9_999, 9_999);

    let narrowed = parent.narrow(&requested).expect("equal root is allowed");
    assert_eq!(narrowed.default_timeout_ms, 1_000);
    assert_eq!(narrowed.max_output_bytes, 2_048);
}

#[test]
fn narrow_retains_parent_shell_policy_snapshot() {
    let parent_shell = shell_policy(ShellAction::Deny);
    let requested_shell = shell_policy(ShellAction::Allow);
    let parent = policy_with_ancestry_and_shell(
        &[],
        "/workspace",
        1_000,
        1_000,
        parent_shell.clone(),
    );
    let requested = policy_with_ancestry_and_shell(
        &[],
        "/workspace/project",
        1_000,
        1_000,
        requested_shell,
    );

    let narrowed = parent
        .narrow(&requested)
        .expect("a descendant root must be allowed");

    assert_eq!(
        narrowed.shell, parent_shell,
        "child narrowing must retain the parent's captured shell policy"
    );
}

#[test]
fn narrow_rejects_roots_outside_the_parent() {
    let parent = policy("/workspace/project", 1_000, 1_000);

    for escape in [
        "/workspace",
        "/etc",
        "/workspace/project-sibling",
        "/workspace/project/../other",
    ] {
        let error = parent
            .narrow(&policy(escape, 1_000, 1_000))
            .expect_err("an escaping root must be rejected");
        assert!(
            matches!(error, CoreError::Config(_)),
            "escaping root '{escape}' must fail with CoreError::Config, got {error:?}"
        );
    }
}

#[test]
fn narrow_folds_lexical_dot_segments_before_containment_checks() {
    let parent = policy("/workspace/project", 1_000, 1_000);
    let requested = policy("/workspace/project/./src/../notes", 1_000, 1_000);

    let narrowed = parent.narrow(&requested).expect("normalized root stays inside");
    assert_eq!(
        narrowed.workspace_root,
        PathBuf::from("/workspace/project/notes")
    );

    let saturating = policy("/../workspace/project/src", 1_000, 1_000);
    assert_eq!(
        parent
            .narrow(&saturating)
            .expect("parent traversal at the root saturates")
            .workspace_root,
        PathBuf::from("/workspace/project/src")
    );
}

#[test]
fn narrow_handles_relative_roots_without_gaining_traversal_weight() {
    let parent = policy("work", 1_000, 1_000);

    let inside = parent
        .narrow(&policy("work/sub", 1_000, 1_000))
        .expect("nested relative root is allowed");
    assert_eq!(inside.workspace_root, PathBuf::from("work/sub"));

    for escape in ["../work", "work/../other", "other"] {
        assert!(
            parent.narrow(&policy(escape, 1_000, 1_000)).is_err(),
            "relative root '{escape}' escapes the parent"
        );
    }
}

#[test]
fn narrow_treats_a_dot_root_as_the_relative_current_directory() {
    let parent = policy(".", 1_000, 1_000);

    let inside = parent
        .narrow(&policy("./nested/work", 1_000, 1_000))
        .expect("relative children of `.` are inside the root");
    assert_eq!(inside.workspace_root, PathBuf::from("nested/work"));

    for escape in ["/etc", "../outside", ".", ""] {
        let error = parent.narrow(&policy(escape, 1_000, 1_000));
        assert!(
            matches!(error, Err(CoreError::Config(_))),
            "relative root '{escape}' escapes `.`, got {error:?}"
        );
    }
}

#[test]
fn repeated_narrowing_is_monotonic() {
    let root = policy("/workspace", 900, 4_096);
    let once = root
        .narrow(&policy("/workspace/a", 5_000, 8_192))
        .expect("first narrowing");
    let twice = once
        .narrow(&policy("/workspace/a/b", 100, 100))
        .expect("second narrowing");

    assert!(twice.default_timeout_ms <= once.default_timeout_ms);
    assert!(twice.max_output_bytes <= once.max_output_bytes);
    assert!(twice
        .workspace_root
        .starts_with(once.workspace_root.as_path()));
}

#[test]
fn narrow_derives_root_first_ancestor_chain_from_the_parent_only() {
    let root = policy("/workspace", 30_000, 65_536);
    assert!(
        root.ancestor_roots.is_empty(),
        "the root policy carries no strict ancestors"
    );

    let level_one = root
        .narrow(&policy("/workspace/project", 30_000, 65_536))
        .expect("first narrowing");
    assert_eq!(chain(&level_one), vec![PathBuf::from("/workspace")]);

    let level_two = level_one
        .narrow(&policy("/workspace/project/src", 30_000, 65_536))
        .expect("second narrowing");
    assert_eq!(
        chain(&level_two),
        vec![
            PathBuf::from("/workspace"),
            PathBuf::from("/workspace/project")
        ]
    );

    let level_three = level_two
        .narrow(&policy("/workspace/project/src/lib", 30_000, 65_536))
        .expect("third narrowing");
    assert_eq!(
        chain(&level_three),
        vec![
            PathBuf::from("/workspace"),
            PathBuf::from("/workspace/project"),
            PathBuf::from("/workspace/project/src")
        ]
    );
}

#[test]
fn narrow_ignores_requested_ancestry_and_base_directory() {
    let mut parent = policy_with_ancestry(&["/trusted"], "/workspace", 1_000, 1_000);
    parent.base_directory = Some(PathBuf::from("/trusted/session"));
    let mut requested = policy_with_ancestry(
        &["/etc", "/", "/workspace/project"],
        "/workspace/project",
        1_000,
        1_000,
    );
    requested.base_directory = Some(PathBuf::from("/untrusted/request"));

    let narrowed = parent.narrow(&requested).expect("narrowing succeeds");
    assert_eq!(
        chain(&narrowed),
        vec![PathBuf::from("/trusted"), PathBuf::from("/workspace")],
        "the child chain must extend only the trusted parent chain"
    );
    assert_eq!(
        narrowed.base_directory,
        parent.base_directory,
        "the requested base directory must not replace the trusted parent base"
    );
}

#[test]
fn narrow_preserves_repeated_equal_root_ancestors() {
    let root = policy("/workspace", 1_000, 1_000);

    let first = root
        .narrow(&policy("/workspace", 1_000, 1_000))
        .expect("equal root is allowed");
    assert_eq!(chain(&first), vec![PathBuf::from("/workspace")]);

    let second = first
        .narrow(&policy("/workspace", 1_000, 1_000))
        .expect("equal root is allowed");
    assert_eq!(
        chain(&second),
        vec![PathBuf::from("/workspace"), PathBuf::from("/workspace")],
        "repeated narrowing with an equal root records each boundary"
    );
}

#[test]
fn narrow_preserves_explicit_dot_for_dot_and_empty_roots() {
    for dot_root in [".", ""] {
        let parent = policy(dot_root, 1_000, 1_000);
        let narrowed = parent
            .narrow(&policy("nested/work", 1_000, 1_000))
            .expect("relative child under a dot root is allowed");

        assert_eq!(
            chain(&narrowed),
            vec![PathBuf::from(".")],
            "parent root {dot_root:?} must be recorded as explicit '.'"
        );

        let nested = narrowed
            .narrow(&policy("nested/work/deep", 1_000, 1_000))
            .expect("nested relative root is allowed");
        assert_eq!(
            chain(&nested),
            vec![PathBuf::from("."), PathBuf::from("nested/work")]
        );
    }
}

#[test]
fn narrow_records_relative_ancestry_in_root_first_order() {
    let child = policy("work", 1_000, 1_000)
        .narrow(&policy("work/sub", 1_000, 1_000))
        .expect("relative child");
    assert_eq!(chain(&child), vec![PathBuf::from("work")]);

    let grandchild = child
        .narrow(&policy("work/sub/deep", 1_000, 1_000))
        .expect("relative grandchild");
    assert_eq!(
        chain(&grandchild),
        vec![PathBuf::from("work"), PathBuf::from("work/sub")]
    );
}

#[test]
fn narrow_normalizes_the_appended_parent_boundary() {
    let parent = policy("/workspace/./project/../project", 1_000, 1_000);
    let child = parent
        .narrow(&policy("/workspace/project/sub", 1_000, 1_000))
        .expect("narrowing succeeds");

    assert_eq!(chain(&child), vec![PathBuf::from("/workspace/project")]);
}

#[test]
fn cloning_a_policy_shares_the_ancestor_chain_allocation() {
    let parent = policy_with_ancestry(&["/", "/workspace"], "/workspace/project", 1_000, 1_000);
    let clone = parent.clone();

    assert!(Arc::ptr_eq(&parent.ancestor_roots, &clone.ancestor_roots));
    assert_eq!(chain(&clone), chain(&parent));
}
