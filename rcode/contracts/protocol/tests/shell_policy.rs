//! `PROTO-API-04` / `TOOL-API-02`: ordered shell operation policy, pure matching, conservative
//! built-in allows and fail-closed defaults.
//!
//! CTR-INV-07: every test builds local values only and touches no filesystem or global state.

use rcode_protocol::{
    ShellAction, ShellMatch, ShellOperation, ShellOperationKind, ShellPolicy, ShellRule,
};
use serde_json::json;
use std::path::PathBuf;

fn operation(kind: ShellOperationKind, target: &str, args: &[&str]) -> ShellOperation {
    ShellOperation {
        kind,
        target: target.to_string(),
        args: args.iter().map(|arg| (*arg).to_string()).collect(),
        cwd: PathBuf::from("/workspace"),
    }
}

fn rule(
    kind: ShellOperationKind,
    target: &str,
    args: Option<&[&str]>,
    match_mode: ShellMatch,
    action: ShellAction,
) -> ShellRule {
    ShellRule {
        kind,
        target: target.to_string(),
        args: args.map(|args| args.iter().map(|arg| (*arg).to_string()).collect()),
        match_mode,
        action,
    }
}

fn policy_with(rules: Vec<ShellRule>, default_action: ShellAction) -> ShellPolicy {
    ShellPolicy {
        default_action,
        execute_policy: rules,
        ..ShellPolicy::default()
    }
}

#[test]
fn default_policy_loads_startup_files_and_asks_for_unmatched_operations() {
    let policy = ShellPolicy::default();
    assert!(policy.load_profile);
    assert!(policy.load_bashrc);
    assert_eq!(policy.default_action, ShellAction::Ask);
    assert!(policy.execute_policy.is_empty());
    assert_eq!(policy.validate(), Ok(()));

    for operation in [
        operation(ShellOperationKind::External, "/opt/bin/custom", &[]),
        operation(ShellOperationKind::Function, "deploy", &[]),
        operation(ShellOperationKind::Source, "/tmp/script.sh", &[]),
        operation(ShellOperationKind::Redirect, "/tmp/out", &[]),
    ] {
        assert_eq!(policy.decide(&operation), ShellAction::Ask);
    }
}

#[test]
fn shell_policy_serde_defaults_and_rejects_unknown_or_invalid_fields() {
    assert_eq!(
        serde_json::from_value::<ShellPolicy>(json!({})).expect("empty section uses defaults"),
        ShellPolicy::default()
    );

    let decoded: ShellPolicy = serde_json::from_value(json!({
        "load_profile": false,
        "load_bashrc": false,
        "default_action": "deny",
        "execute_policy": [
            {
                "kind": "external",
                "target": "/usr/bin/git",
                "args": ["status"],
                "match": "glob",
                "action": "allow"
            },
            {
                "kind": "builtin",
                "target": "echo",
                "action": "ask"
            }
        ]
    }))
    .expect("valid shell policy deserializes");

    assert!(!decoded.load_profile);
    assert!(!decoded.load_bashrc);
    assert_eq!(decoded.default_action, ShellAction::Deny);
    assert_eq!(decoded.execute_policy[0].match_mode, ShellMatch::Glob);
    assert_eq!(
        decoded.execute_policy[0].args,
        Some(vec!["status".to_string()])
    );
    assert_eq!(decoded.execute_policy[1].match_mode, ShellMatch::Exact);
    assert_eq!(decoded.execute_policy[1].args, None);

    let encoded = serde_json::to_value(&decoded).expect("policy serializes");
    assert_eq!(encoded["execute_policy"][0]["match"], json!("glob"));
    assert!(encoded["execute_policy"][1].get("args").is_none());

    assert!(serde_json::from_value::<ShellPolicy>(json!({"unknown": true})).is_err());
    assert!(serde_json::from_value::<ShellPolicy>(json!({"default_action": "maybe"})).is_err());
    assert!(serde_json::from_value::<ShellPolicy>(json!({
        "execute_policy": [{"kind": "unknown", "target": "x", "action": "allow"}]
    }))
    .is_err());
    assert!(serde_json::from_value::<ShellPolicy>(json!({
        "execute_policy": [{
            "kind": "builtin",
            "target": "echo",
            "match": "regex",
            "action": "allow"
        }]
    }))
    .is_err());
    assert!(serde_json::from_value::<ShellPolicy>(json!({
        "execute_policy": [{
            "kind": "builtin",
            "target": "echo",
            "action": "allow",
            "unknown": true
        }]
    }))
    .is_err());
}

#[test]
fn validate_rejects_malformed_rules() {
    let mut policy = ShellPolicy::default();
    assert_eq!(policy.validate(), Ok(()));

    policy.execute_policy = vec![rule(
        ShellOperationKind::Builtin,
        "",
        None,
        ShellMatch::Exact,
        ShellAction::Allow,
    )];
    assert!(policy.validate().is_err());

    policy.execute_policy = vec![rule(
        ShellOperationKind::External,
        "ls",
        None,
        ShellMatch::Exact,
        ShellAction::Allow,
    )];
    assert!(
        policy.validate().is_err(),
        "an external basename is not a resolved path"
    );

    policy.execute_policy = vec![
        rule(
            ShellOperationKind::External,
            "/usr/bin/git",
            None,
            ShellMatch::Exact,
            ShellAction::Allow,
        ),
        rule(
            ShellOperationKind::External,
            "/usr/bin/*",
            Some(&["**"]),
            ShellMatch::Glob,
            ShellAction::Ask,
        ),
        rule(
            ShellOperationKind::External,
            "*/cargo",
            None,
            ShellMatch::Glob,
            ShellAction::Allow,
        ),
        rule(
            ShellOperationKind::External,
            "**",
            Some(&["**"]),
            ShellMatch::Glob,
            ShellAction::Ask,
        ),
        rule(
            ShellOperationKind::Builtin,
            "export",
            Some(&[]),
            ShellMatch::Exact,
            ShellAction::Allow,
        ),
    ];
    assert_eq!(policy.validate(), Ok(()));
}

#[test]
fn user_external_glob_rules_match_resolved_paths_without_relaxing_builtin_defaults() {
    let policy = policy_with(
        vec![
            rule(
                ShellOperationKind::External,
                "*/cargo",
                None,
                ShellMatch::Glob,
                ShellAction::Allow,
            ),
            rule(
                ShellOperationKind::External,
                "**",
                Some(&["--version"]),
                ShellMatch::Glob,
                ShellAction::Ask,
            ),
        ],
        ShellAction::Deny,
    );
    assert_eq!(policy.validate(), Ok(()));

    assert_eq!(
        policy.decide(&operation(
            ShellOperationKind::External,
            "/usr/bin/cargo",
            &["build"]
        )),
        ShellAction::Allow
    );
    assert_eq!(
        policy.decide(&operation(
            ShellOperationKind::External,
            "/opt/bin/rustc",
            &["--version"]
        )),
        ShellAction::Ask
    );
    assert_eq!(
        policy.decide(&operation(
            ShellOperationKind::External,
            "/opt/bin/rustc",
            &["build"]
        )),
        ShellAction::Deny
    );
    assert_eq!(
        policy.decide(&operation(ShellOperationKind::External, "/bin/ls", &[])),
        ShellAction::Allow,
        "built-in defaults remain exact fixed trusted paths"
    );
    assert_eq!(
        policy.decide(&operation(ShellOperationKind::External, "/usr/local/bin/ls", &[])),
        ShellAction::Deny
    );
}

#[test]
fn exact_matching_compares_complete_tokens_case_sensitively() {
    let policy = policy_with(
        vec![
            rule(
                ShellOperationKind::External,
                "/usr/bin/git",
                Some(&["status"]),
                ShellMatch::Exact,
                ShellAction::Allow,
            ),
            rule(
                ShellOperationKind::External,
                "/bin/*",
                None,
                ShellMatch::Exact,
                ShellAction::Deny,
            ),
        ],
        ShellAction::Ask,
    );

    assert_eq!(
        policy.decide(&operation(
            ShellOperationKind::External,
            "/usr/bin/git",
            &["status"]
        )),
        ShellAction::Allow
    );
    for non_match in [
        operation(ShellOperationKind::External, "/usr/bin/git", &["status", "x"]),
        operation(ShellOperationKind::External, "/usr/bin/git", &["statuses"]),
        operation(ShellOperationKind::External, "/usr/bin/git", &["Status"]),
        operation(ShellOperationKind::External, "/usr/bin/git", &[]),
        operation(ShellOperationKind::External, "/usr/bin/git-foo", &["status"]),
        operation(ShellOperationKind::Builtin, "/usr/bin/git", &["status"]),
    ] {
        assert_eq!(policy.decide(&non_match), ShellAction::Ask);
    }

    assert_eq!(
        policy.decide(&operation(ShellOperationKind::External, "/bin/*", &[])),
        ShellAction::Deny,
        "exact mode treats wildcard characters literally"
    );
    assert_eq!(
        policy.decide(&operation(
            ShellOperationKind::External,
            "/bin/ls",
            &[]
        )),
        ShellAction::Allow,
        "an unmatched exact rule falls through to the built-in allow"
    );
}

#[test]
fn rule_argument_presence_distinguishes_any_from_zero_arguments() {
    let policy = policy_with(
        vec![
            rule(
                ShellOperationKind::Builtin,
                "any-args",
                None,
                ShellMatch::Exact,
                ShellAction::Allow,
            ),
            rule(
                ShellOperationKind::Builtin,
                "no-args",
                Some(&[]),
                ShellMatch::Exact,
                ShellAction::Allow,
            ),
        ],
        ShellAction::Ask,
    );

    assert_eq!(
        policy.decide(&operation(ShellOperationKind::Builtin, "any-args", &[])),
        ShellAction::Allow
    );
    assert_eq!(
        policy.decide(&operation(ShellOperationKind::Builtin, "any-args", &["one", "two"])),
        ShellAction::Allow
    );
    assert_eq!(
        policy.decide(&operation(ShellOperationKind::Builtin, "no-args", &[])),
        ShellAction::Allow
    );
    assert_eq!(
        policy.decide(&operation(ShellOperationKind::Builtin, "no-args", &["one"])),
        ShellAction::Ask
    );
}

#[test]
fn glob_matches_within_tokens_and_a_final_standalone_star_star_matches_remaining_args() {
    let policy = policy_with(
        vec![
            rule(
                ShellOperationKind::External,
                "/usr/bin/g?t",
                Some(&["build", "--release"]),
                ShellMatch::Glob,
                ShellAction::Allow,
            ),
            rule(
                ShellOperationKind::Builtin,
                "echo",
                Some(&["**"]),
                ShellMatch::Glob,
                ShellAction::Allow,
            ),
            rule(
                ShellOperationKind::Redirect,
                "/tmp/out-*",
                Some(&["**", "tail"]),
                ShellMatch::Glob,
                ShellAction::Allow,
            ),
        ],
        ShellAction::Ask,
    );

    assert_eq!(
        policy.decide(&operation(
            ShellOperationKind::External,
            "/usr/bin/git",
            &["build", "--release"]
        )),
        ShellAction::Allow
    );
    assert_eq!(
        policy.decide(&operation(
            ShellOperationKind::External,
            "/usr/bin/git",
            &["build", "--debug"]
        )),
        ShellAction::Ask
    );

    for args in [vec![], vec!["hello"], vec!["hello", "world"]] {
        assert_eq!(
            policy.decide(&operation(ShellOperationKind::Builtin, "echo", &args)),
            ShellAction::Allow,
            "final ** must match zero or more remaining arguments"
        );
    }

    assert_eq!(
        policy.decide(&operation(
            ShellOperationKind::Redirect,
            "/tmp/out-1",
            &["tail"]
        )),
        ShellAction::Ask,
        "a non-final standalone ** is an ordinary single-token wildcard"
    );
    assert_eq!(
        policy.decide(&operation(
            ShellOperationKind::Redirect,
            "/tmp/out-1",
            &["mid", "tail"]
        )),
        ShellAction::Allow
    );
    assert_eq!(
        policy.decide(&operation(
            ShellOperationKind::Redirect,
            "/tmp/out-1",
            &["a", "b", "tail"]
        )),
        ShellAction::Ask
    );
}

#[test]
fn glob_matching_handles_unicode_and_stays_bounded_on_pathological_patterns() {
    let policy = policy_with(
        vec![rule(
            ShellOperationKind::Function,
            "caf?*",
            None,
            ShellMatch::Glob,
            ShellAction::Allow,
        )],
        ShellAction::Ask,
    );

    assert_eq!(
        policy.decide(&operation(ShellOperationKind::Function, "café", &[])),
        ShellAction::Allow
    );
    assert_eq!(
        policy.decide(&operation(ShellOperationKind::Function, "cafe", &[])),
        ShellAction::Allow
    );
    assert_eq!(
        policy.decide(&operation(ShellOperationKind::Function, "caf", &[])),
        ShellAction::Ask
    );

    let pathological = format!("{}b", "*a".repeat(64));
    let pathological_policy = policy_with(
        vec![rule(
            ShellOperationKind::Function,
            &pathological,
            None,
            ShellMatch::Glob,
            ShellAction::Allow,
        )],
        ShellAction::Ask,
    );
    let long_target = "a".repeat(512);
    assert_eq!(
        pathological_policy.decide(&operation(
            ShellOperationKind::Function,
            &long_target,
            &[]
        )),
        ShellAction::Ask
    );
    assert_eq!(
        pathological_policy.decide(&operation(
            ShellOperationKind::Function,
            &format!("{long_target}b"),
            &[]
        )),
        ShellAction::Allow
    );
}

#[test]
fn ordered_user_rules_stop_at_the_first_match() {
    let policy = policy_with(
        vec![
            rule(
                ShellOperationKind::External,
                "/usr/bin/git",
                Some(&["push"]),
                ShellMatch::Exact,
                ShellAction::Deny,
            ),
            rule(
                ShellOperationKind::External,
                "/usr/bin/git",
                Some(&["push"]),
                ShellMatch::Exact,
                ShellAction::Allow,
            ),
            rule(
                ShellOperationKind::External,
                "/usr/bin/git",
                None,
                ShellMatch::Exact,
                ShellAction::Ask,
            ),
        ],
        ShellAction::Deny,
    );

    assert_eq!(
        policy.decide(&operation(
            ShellOperationKind::External,
            "/usr/bin/git",
            &["push"]
        )),
        ShellAction::Deny
    );
    assert_eq!(
        policy.decide(&operation(
            ShellOperationKind::External,
            "/usr/bin/git",
            &["status"]
        )),
        ShellAction::Ask
    );
    assert_eq!(
        policy.decide(&operation(ShellOperationKind::External, "/usr/bin/other", &[])),
        ShellAction::Deny
    );
}

#[test]
fn explicit_user_deny_overrides_matching_builtin_allow_but_unmatched_uses_default() {
    let policy = policy_with(
        vec![rule(
            ShellOperationKind::External,
            "/bin/ls",
            Some(&[]),
            ShellMatch::Exact,
            ShellAction::Deny,
        )],
        ShellAction::Ask,
    );

    assert_eq!(
        policy.decide(&operation(ShellOperationKind::External, "/bin/ls", &[])),
        ShellAction::Deny
    );
    assert_eq!(
        policy.decide(&operation(ShellOperationKind::External, "/usr/bin/ls", &[])),
        ShellAction::Allow,
        "a user deny only overrides the operations it matches"
    );

    let deny_default = policy_with(Vec::new(), ShellAction::Deny);
    assert_eq!(
        deny_default.decide(&operation(ShellOperationKind::Builtin, "pwd", &[])),
        ShellAction::Allow,
        "built-in allows are appended before the default action"
    );
    assert_eq!(
        deny_default.decide(&operation(ShellOperationKind::External, "/opt/bin/custom", &[])),
        ShellAction::Deny
    );
}

#[test]
fn builtin_export_autoallow_accepts_only_ordinary_variable_exports() {
    let policy = ShellPolicy::default();

    for args in [
        vec!["FOO"],
        vec!["FOO=bar"],
        vec!["FOO="],
        vec!["FOO=bar=baz"],
        vec!["FOO", "BAR=baz"],
        vec!["_PRIVATE=1"],
        vec!["lowercase"],
    ] {
        assert_eq!(
            policy.decide(&operation(ShellOperationKind::Builtin, "export", &args)),
            ShellAction::Allow,
            "ordinary export arguments {args:?} are allowed"
        );
    }

    for args in [
        vec![],
        vec!["-p"],
        vec!["--"],
        vec!["-f", "func"],
        vec!["-n", "FOO"],
        vec!["1FOO=bar"],
        vec!["FOO-BAR=1"],
        vec!["=bar"],
        vec!["FOO BAR=1"],
        vec!["FOO=bar", "-p"],
        vec!["BASH_ENV=/tmp/loader"],
        vec!["ENV=/tmp/loader"],
        vec!["PATH=/tmp/evil"],
        vec!["LD_PRELOAD=/tmp/evil.so"],
        vec!["LD_LIBRARY_PATH=/tmp/evil"],
        vec!["DYLD_INSERT_LIBRARIES=/tmp/evil.dylib"],
        vec!["DYLD_LIBRARY_PATH=/tmp/evil"],
        vec!["SHELLOPTS=xtrace"],
        vec!["BASHOPTS=xpg_echo"],
        vec!["BASH_LOADABLES_PATH=/tmp"],
        vec!["PROMPT_COMMAND=evil"],
        vec!["PS4=$(evil)"],
        vec!["IFS=:"],
        vec!["CDPATH=/tmp"],
        vec!["GLOBIGNORE=*"],
        vec!["PYTHONPATH=/tmp/evil"],
        vec!["NODE_OPTIONS=--require=/tmp/evil.js"],
    ] {
        assert_eq!(
            policy.decide(&operation(ShellOperationKind::Builtin, "export", &args)),
            ShellAction::Ask,
            "non-ordinary or sensitive export arguments {args:?} require the default action"
        );
    }
}

#[test]
fn builtin_allows_are_conservative_and_never_match_functions_or_basenames() {
    let policy = ShellPolicy::default();

    for target in ["pwd", "echo", "true", "false", "cd"] {
        assert_eq!(
            policy.decide(&operation(ShellOperationKind::Builtin, target, &[])),
            ShellAction::Allow,
            "simple builtin {target} is allowed"
        );
        assert_eq!(
            policy.decide(&operation(ShellOperationKind::Function, target, &[])),
            ShellAction::Ask,
            "a same-named function must never inherit the builtin allow"
        );
    }
    assert_eq!(
        policy.decide(&operation(ShellOperationKind::Builtin, "export", &[])),
        ShellAction::Ask,
        "no-argument export can dump environment values and is not auto-allowed"
    );
    assert_eq!(
        policy.decide(&operation(ShellOperationKind::Builtin, "export", &["FOO=bar"])),
        ShellAction::Allow,
        "ordinary variable export is auto-allowed"
    );

    for target in [
        "/bin/ls",
        "/usr/bin/ls",
        "/bin/uname",
        "/usr/bin/uname",
        "/bin/whoami",
        "/usr/bin/whoami",
    ] {
        assert_eq!(
            policy.decide(&operation(ShellOperationKind::External, target, &[])),
            ShellAction::Allow,
            "fixed trusted external path {target} without arguments is allowed"
        );
        assert_eq!(
            policy.decide(&operation(ShellOperationKind::External, target, &["-l"])),
            ShellAction::Ask,
            "trusted external path {target} with arguments requires the default action"
        );
    }

    for (kind, target) in [
        (ShellOperationKind::External, "ls"),
        (ShellOperationKind::External, "/usr/local/bin/ls"),
        (ShellOperationKind::External, "/bin/echo"),
        (ShellOperationKind::Builtin, "ls"),
        (ShellOperationKind::Source, "/bin/ls"),
        (ShellOperationKind::Redirect, "/bin/ls"),
    ] {
        assert_eq!(
            policy.decide(&operation(kind, target, &[])),
            ShellAction::Ask,
            "{kind:?} {target} must not receive a built-in allow"
        );
    }
}
