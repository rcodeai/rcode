//! Focused `read` selection, totals, and hashline credit integration scenarios.
//!
//! Spec: TOOL-API-04, PROTO-API-13
//!
//! CTR-INV-07: every test owns its private `TempDir` and `Scope`; no global state is touched.

mod common;

use common::{
    call, caller, config_document, execute, init, initialized, section_with, workspace_policy,
    PinnedRun,
};
use omp_edit::store::file_hash;
use rcode_core::{EventReceiver, Scope, ScopeFilter};
use rcode_protocol::{topics, ParamType};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use tempfile::TempDir;

fn write(path: &Path, contents: &str) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("create fixture parent");
    }
    std::fs::write(path, contents).expect("write fixture file");
}

fn workspace(temp: &TempDir) -> PathBuf {
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    workspace
}

fn drain<T: Clone + Send + Sync + 'static>(receiver: &mut EventReceiver<T>) -> Vec<T> {
    receiver
        .drain_observer_snapshot()
        .expect("observer subscription")
        .into_iter()
        .map(|envelope| (*envelope.payload).clone())
        .collect()
}

async fn read_one(scope: &Scope, arguments: Value) -> rcode_protocol::ToolCallResult {
    execute(scope, vec![call("read-call", "read", arguments)])
        .await
        .remove(0)
}

#[tokio::test]
async fn read_schema_declares_optional_positive_bounds() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace(&temp);
    for mode in ["sloppy", "hashline"] {
        let (root, _extension) =
            initialized(section_with(&workspace, json!({ "edit_mode": mode }))).await;
        let definition = common::registry(&root)
            .get("read")
            .expect("read tool")
            .definition();
        assert_eq!(definition.name, "read");
        assert!(
            definition.raw_json_schema.is_none(),
            "read schema must stay Protocol-generated in {mode}"
        );
        let parameter = |name: &str| {
            definition
                .parameters
                .iter()
                .find(|parameter| parameter.name == name)
                .unwrap_or_else(|| panic!("missing {name} parameter in {mode}"))
        };
        let path = parameter("path");
        assert_eq!(path.param_type, ParamType::String);
        assert!(path.required);
        for name in ["start_line", "end_line", "start_char", "end_char"] {
            let bound = parameter(name);
            assert_eq!(bound.param_type, ParamType::Integer, "{name} in {mode}");
            assert!(!bound.required, "{name} in {mode}");
            assert_eq!(bound.default, None, "{name} in {mode}");
        }
        let projected = rcode_protocol::tool_json_schema(&definition);
        let required = projected["required"]
            .as_array()
            .expect("required schema array");
        assert!(required.contains(&json!("path")), "{mode}: {projected}");
        for name in ["start_line", "end_line", "start_char", "end_char"] {
            assert_eq!(
                projected["properties"][name]["type"],
                json!("integer"),
                "{name} in {mode}"
            );
            assert!(
                !required.contains(&json!(name)),
                "{name} must stay optional in {mode}"
            );
        }
    }
}

#[tokio::test]
async fn omitted_bounds_cap_at_8000_scalars_with_totals_and_explicit_bypass() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace(&temp);
    let content: String = (0..100)
        .map(|index| format!("L{index:03}-{}\n", "x".repeat(92)))
        .collect();
    assert_eq!(content.chars().count(), 9_800);
    write(&workspace.join("big.txt"), &content);

    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "max_output_chars": 20_000 }),
    ))
    .await;
    let caller = caller(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation subscription");

    let result = read_one(&caller, json!({ "path": "big.txt" })).await;
    assert!(!result.is_error, "{}", result.output);
    assert!(
        result.truncated,
        "default omission must be flagged as truncated: {}",
        result.output
    );
    let prefix: String = content.chars().take(8_000).collect();
    assert!(result.output.starts_with(&prefix), "{}", result.output);
    assert!(
        !result.output.contains("L099-"),
        "omitted tail must not be returned: {}",
        result.output
    );
    assert!(
        result.output.contains("9800 characters"),
        "omission hint must report the full character total: {}",
        result.output
    );
    assert!(
        result.output.contains("100 lines"),
        "omission hint must report the full line total: {}",
        result.output
    );
    assert!(
        result.output.contains(
            "start_line and end_line to select lines (1-based inclusive), then start_char and \
             end_char for Unicode scalar positions relative to those lines]"
        ),
        "omission hint must explain continuation with explicit bounds: {}",
        result.output
    );
    let presentations = drain(&mut completed);
    assert_eq!(presentations.len(), 1);
    let suffix = presentations[0]
        .result_header_suffix
        .as_deref()
        .expect("read information suffix");
    assert!(
        suffix.contains("100"),
        "partial-read suffix must include the total line count: {suffix}"
    );

    // Explicit bounds bypass only the 8000-scalar default, not the hard scalar budget.
    let explicit = read_one(
        &caller,
        json!({ "path": "big.txt", "start_char": 1, "end_char": 9000 }),
    )
    .await;
    let expected: String = content.chars().take(9_000).collect();
    assert!(!explicit.is_error, "{}", explicit.output);
    assert_eq!(explicit.output, expected);
    assert!(!explicit.truncated);

    let full = read_one(&caller, json!({ "path": "big.txt", "start_line": 1 })).await;
    assert!(!full.is_error, "{}", full.output);
    assert_eq!(full.output, content);
    assert!(!full.truncated);
}

#[tokio::test]
async fn default_cap_totals_count_crlf_breaks_and_no_phantom_final_line() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace(&temp);
    let content = "αβ\r\n".repeat(2_500);
    write(&workspace.join("crlf.txt"), &content);
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "max_output_chars": 20_000 }),
    ))
    .await;
    let caller = caller(&root);

    let result = read_one(&caller, json!({ "path": "crlf.txt" })).await;
    assert!(!result.is_error, "{}", result.output);
    assert!(result.truncated);
    let prefix: String = content.chars().take(8_000).collect();
    assert!(result.output.starts_with(&prefix), "{}", result.output);
    assert!(
        result.output.contains("2500 lines"),
        "CRLF is one break with no phantom final line: {}",
        result.output
    );
    assert!(
        result.output.contains("10000 characters"),
        "totals count Unicode scalars including line endings: {}",
        result.output
    );
}

#[tokio::test]
async fn selection_counts_unicode_scalars_crlf_and_relative_positions() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace(&temp);
    write(&workspace.join("unicode.txt"), "αβγ\r\nδεζ\r\nηθι");
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "max_output_chars": 4_096 }),
    ))
    .await;
    let caller = caller(&root);

    let cases = [
        (
            "line-two",
            json!({ "path": "unicode.txt", "start_line": 2, "end_line": 2 }),
            "δεζ\r\n",
        ),
        (
            "relative-char",
            json!({
                "path": "unicode.txt",
                "start_line": 2,
                "end_line": 2,
                "start_char": 2,
                "end_char": 2
            }),
            "ε",
        ),
        (
            "crlf-char",
            json!({
                "path": "unicode.txt",
                "start_line": 1,
                "end_line": 2,
                "start_char": 4,
                "end_char": 5
            }),
            "\r\n",
        ),
        (
            "partial-line",
            json!({
                "path": "unicode.txt",
                "start_line": 1,
                "end_line": 1,
                "end_char": 4
            }),
            "αβγ\r",
        ),
        (
            "across-relative",
            json!({
                "path": "unicode.txt",
                "start_line": 1,
                "end_line": 2,
                "start_char": 6,
                "end_char": 7
            }),
            "δε",
        ),
        (
            "last-line",
            json!({ "path": "unicode.txt", "start_line": 3 }),
            "ηθι",
        ),
        (
            "past-eof",
            json!({ "path": "unicode.txt", "start_line": 4 }),
            "",
        ),
        (
            "past-char-eof",
            json!({ "path": "unicode.txt", "start_char": 14 }),
            "",
        ),
    ];
    for (id, arguments, expected) in cases {
        let results = execute(&caller, vec![call(id, "read", arguments)]).await;
        assert!(!results[0].is_error, "{id}: {}", results[0].output);
        assert_eq!(results[0].output, expected, "{id}");
    }
}

#[tokio::test]
async fn selection_rejects_invalid_bounds_and_clamps_oversized_ends() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace(&temp);
    write(&workspace.join("lines.txt"), "one\ntwo\nthree\n");
    write(&workspace.join("empty.txt"), "");
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "max_output_chars": 4_096 }),
    ))
    .await;
    let caller = caller(&root);

    let valid = [
        (
            "clamp-line",
            json!({ "path": "lines.txt", "start_line": 2, "end_line": 99 }),
            "two\nthree\n",
        ),
        (
            "clamp-char",
            json!({ "path": "lines.txt", "start_line": 2, "end_char": 999 }),
            "two\nthree\n",
        ),
        (
            "last-line",
            json!({ "path": "lines.txt", "start_line": 3, "end_line": 3 }),
            "three\n",
        ),
        ("past-eof", json!({ "path": "lines.txt", "start_line": 99 }), ""),
        ("empty-file", json!({ "path": "empty.txt" }), ""),
    ];
    let invalid = [
        ("zero-start-line", json!({ "path": "lines.txt", "start_line": 0 })),
        ("zero-end-line", json!({ "path": "lines.txt", "end_line": 0 })),
        ("zero-start-char", json!({ "path": "lines.txt", "start_char": 0 })),
        ("zero-end-char", json!({ "path": "lines.txt", "end_char": 0 })),
        (
            "negative-start-line",
            json!({ "path": "lines.txt", "start_line": -1 }),
        ),
        (
            "fractional-start-line",
            json!({ "path": "lines.txt", "start_line": 1.5 }),
        ),
        (
            "string-start-char",
            json!({ "path": "lines.txt", "start_char": "1" }),
        ),
        (
            "boolean-end-char",
            json!({ "path": "lines.txt", "end_char": true }),
        ),
        (
            "reversed-lines",
            json!({ "path": "lines.txt", "start_line": 3, "end_line": 2 }),
        ),
        (
            "reversed-chars",
            json!({ "path": "lines.txt", "start_char": 5, "end_char": 2 }),
        ),
        (
            "reversed-selected-chars",
            json!({
                "path": "lines.txt",
                "start_line": 2,
                "end_line": 2,
                "start_char": 5,
                "end_char": 4
            }),
        ),
        (
            "unknown-key",
            json!({ "path": "lines.txt", "start_offset": 1 }),
        ),
    ];

    let mut calls = Vec::new();
    for (id, arguments, _) in &valid {
        calls.push(call(*id, "read", arguments.clone()));
    }
    for (id, arguments) in &invalid {
        calls.push(call(*id, "read", arguments.clone()));
    }
    let results = execute(&caller, calls).await;
    let by_id = |needle: &str| {
        results
            .iter()
            .find(|result| result.call_id == needle)
            .unwrap_or_else(|| panic!("missing result for {needle}"))
    };
    for (id, _, expected) in &valid {
        let result = by_id(*id);
        assert!(!result.is_error, "{id}: {}", result.output);
        assert_eq!(result.output, *expected, "{id}");
    }
    for (id, _) in &invalid {
        let result = by_id(*id);
        assert!(result.is_error, "{id} must be rejected: {}", result.output);
        assert!(!result.output.is_empty(), "{id} must explain the rejection");
    }
}

#[tokio::test]
async fn explicit_selection_still_honors_hard_scalar_cap() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace(&temp);
    let content = format!("{}\r\n", "é".repeat(300));
    write(&workspace.join("wide.txt"), &content);
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "max_output_chars": 256 }),
    ))
    .await;
    let caller = caller(&root);

    let explicit = read_one(
        &caller,
        json!({
            "path": "wide.txt",
            "start_line": 1,
            "end_char": 200
        }),
    )
    .await;
    assert!(!explicit.is_error, "{}", explicit.output);
    assert!(!explicit.truncated);
    assert_eq!(explicit.output, "é".repeat(200));

    let default = read_one(&caller, json!({ "path": "wide.txt" })).await;
    assert!(!default.is_error, "{}", default.output);
    assert!(default.truncated);
    assert_eq!(default.output.chars().count(), 256);
    assert_eq!(default.output, "é".repeat(256));
}

#[tokio::test]
async fn hashline_selection_keeps_absolute_lines_full_tag_and_partial_rejection() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace(&temp);
    let mut original: String = (1..=12)
        .map(|line| format!("line-{line:02}-{}", "x".repeat(16)))
        .collect::<Vec<_>>()
        .join("\n");
    original.push('\n');
    write(&workspace.join("long.txt"), &original);
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "edit_mode": "hashline", "max_output_chars": 4_096 }),
    ))
    .await;
    let caller = caller(&root);
    let tag = file_hash(&original);

    // Fresh session before any read/edit: a partial row must never grant edit credit.
    let partial = read_one(
        &caller,
        json!({
            "path": "long.txt",
            "start_line": 9,
            "end_line": 9,
            "start_char": 2,
            "end_char": 4
        }),
    )
    .await;
    assert!(!partial.is_error, "{}", partial.output);
    let partial_lines: Vec<&str> = partial.output.lines().collect();
    assert_eq!(partial_lines[0], format!("[long.txt#{tag}]"));
    assert_eq!(partial_lines[1], "9:ine");
    assert_eq!(partial_lines.len(), 2);
    let partial_unseen = execute(
        &caller,
        vec![call(
            "edit-partial",
            "edit",
            json!({
                "input": format!("{}\nPUT 9.=9:\n+partial\n", partial_lines[0])
            }),
        )],
    )
    .await;
    assert!(partial_unseen[0].is_error, "{}", partial_unseen[0].output);
    assert!(
        partial_unseen[0].output.contains("never displayed"),
        "{}",
        partial_unseen[0].output
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("long.txt")).expect("unchanged file"),
        original
    );

    let selected = read_one(
        &caller,
        json!({ "path": "long.txt", "start_line": 10, "end_line": 12 }),
    )
    .await;
    assert!(!selected.is_error, "{}", selected.output);
    let lines: Vec<&str> = selected.output.lines().collect();
    let expected = [
        format!("[long.txt#{tag}]"),
        "10:line-10-xxxxxxxxxxxxxxxx".to_string(),
        "11:line-11-xxxxxxxxxxxxxxxx".to_string(),
        "12:line-12-xxxxxxxxxxxxxxxx".to_string(),
    ];
    assert_eq!(
        lines,
        expected.iter().map(String::as_str).collect::<Vec<_>>(),
        "selected lines keep absolute numbers and the full preimage tag"
    );
    let header = expected[0].clone();

    // Unselected lines never gain credit from the selected read.
    let unseen = execute(
        &caller,
        vec![call(
            "edit-unselected",
            "edit",
            json!({ "input": format!("{header}\nPUT 5.=5:\n+unseen\n") }),
        )],
    )
    .await;
    assert!(unseen[0].is_error, "{}", unseen[0].output);
    assert!(
        unseen[0].output.contains("never displayed"),
        "{}",
        unseen[0].output
    );
    assert_eq!(
        std::fs::read_to_string(workspace.join("long.txt")).expect("unchanged file"),
        original
    );

    // Complete selected lines are credited.
    let edited = execute(
        &caller,
        vec![call(
            "edit-selected",
            "edit",
            json!({ "input": format!("{header}\nPUT 11.=11:\n+changed\n") }),
        )],
    )
    .await;
    assert!(!edited[0].is_error, "{}", edited[0].output);
    let current = original.replace("line-11-xxxxxxxxxxxxxxxx", "changed");
    assert_eq!(
        std::fs::read_to_string(workspace.join("long.txt")).expect("edited file"),
        current
    );
    let current_tag = file_hash(&current);

    // Empty selections beyond EOF render only the tag header and no phantom numbered row.
    let empty = read_one(&caller, json!({ "path": "long.txt", "start_line": 99 })).await;
    assert!(!empty.is_error, "{}", empty.output);
    assert_eq!(empty.output, format!("[long.txt#{current_tag}]"));
}

fn hundred_char_lines(count: usize) -> String {
    (0..count)
        .map(|line| format!("L{line:03}-{}\n", "x".repeat(94)))
        .collect()
}

#[tokio::test]
async fn default_read_chars_nondefault_zero_explicit_hard_cap_and_replay_suffix() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace(&temp);
    let mid = hundred_char_lines(100); // 10,000 scalars: above 8,000 but below 12,000.
    let big = hundred_char_lines(150); // 15,000 scalars.
    assert_eq!(mid.chars().count(), 10_000);
    assert_eq!(big.chars().count(), 15_000);
    write(&workspace.join("mid.txt"), &mid);
    write(&workspace.join("big.txt"), &big);

    // Captured 12,000: a 10,000-scalar file is whole, and replay/suffix stats compare to 12,000
    // rather than the legacy 8,000 (which would have reported a partial "of 100 lines" suffix).
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "default_read_chars": 12_000, "max_output_chars": 30_000 }),
    ))
    .await;
    let caller_12k = caller(&root);
    let mut completed = caller_12k
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation subscription");
    let whole = read_one(&caller_12k, json!({ "path": "mid.txt" })).await;
    assert!(!whole.is_error && !whole.truncated, "{}", whole.output);
    assert_eq!(whole.output, mid);
    let presentations = drain(&mut completed);
    assert_eq!(presentations.len(), 1);
    let suffix = presentations[0]
        .result_header_suffix
        .as_deref()
        .expect("read suffix");
    assert!(suffix.starts_with("100 lines"), "whole-file suffix: {suffix}");
    assert!(!suffix.contains("of 100 lines"), "must not treat as 8,000-clipped: {suffix}");

    let clipped = read_one(&caller_12k, json!({ "path": "big.txt" })).await;
    assert!(clipped.truncated, "default omission marks truncation");
    let prefix_12000: String = big.chars().take(12_000).collect();
    assert!(clipped.output.starts_with(&prefix_12000));
    assert!(clipped.output.contains("150 lines") && clipped.output.contains("15000 characters"));
    assert!(clipped.output.contains("[omitted content:"));
    assert!(!clipped.output.contains("L120-"));
    assert_eq!(drain(&mut completed).len(), 1);

    let explicit = read_one(
        &caller_12k,
        json!({ "path": "big.txt", "start_char": 12_001, "end_char": 12_500 }),
    )
    .await;
    assert_eq!(explicit.output, big.chars().skip(12_000).take(500).collect::<String>());
    assert!(!explicit.truncated);

    // Captured 0 disables only the default cap; hard max_output_chars still bounds output.
    let (root_zero, _extension) = initialized(section_with(
        &workspace,
        json!({ "default_read_chars": 0, "max_output_chars": 30_000 }),
    ))
    .await;
    let caller_zero = caller(&root_zero);
    let uncapped = read_one(&caller_zero, json!({ "path": "big.txt" })).await;
    assert_eq!(uncapped.output, big);
    assert!(!uncapped.truncated);
    let explicit_zero = read_one(
        &caller_zero,
        json!({ "path": "big.txt", "start_char": 1, "end_char": 13_000 }),
    )
    .await;
    assert_eq!(explicit_zero.output.chars().count(), 13_000);
    assert!(!explicit_zero.truncated);

    let (root_hard, _extension) = initialized(section_with(
        &workspace,
        json!({ "default_read_chars": 0, "max_output_chars": 1_000 }),
    ))
    .await;
    let hard = read_one(&caller(&root_hard), json!({ "path": "big.txt" })).await;
    assert!(hard.truncated, "hard cap still truncates when default cap is 0");
    assert_eq!(hard.output.chars().count(), 1_000);
    assert!(!hard.output.contains("[omitted content:"), "no default hint for zero cap");

    // Hashline reads share the captured selection and full preimage tags.
    let tag = file_hash(&big);
    let (root_hash, _extension) = initialized(section_with(
        &workspace,
        json!({ "edit_mode": "hashline", "default_read_chars": 12_000, "max_output_chars": 30_000 }),
    ))
    .await;
    let hash_clipped = read_one(&caller(&root_hash), json!({ "path": "big.txt" })).await;
    assert!(hash_clipped.truncated);
    assert!(hash_clipped.output.starts_with(&format!("[big.txt#{tag}]\n")));
    assert!(hash_clipped.output.contains("120:L119-"));
    assert!(!hash_clipped.output.contains("121:L120-"));
    assert!(hash_clipped.output.contains("[omitted content: file has 150 lines and 15000 characters"));
    let hash_explicit = read_one(
        &caller(&root_hash),
        json!({ "path": "big.txt", "start_line": 140, "end_line": 150 }),
    )
    .await;
    assert!(!hash_explicit.truncated);
    assert!(hash_explicit.output.contains("140:L139-"));
    assert!(hash_explicit.output.contains("150:L149-"));
    assert!(!hash_explicit.output.contains("[omitted content:"));

    let (root_hash_zero, _extension) = initialized(section_with(
        &workspace,
        json!({ "edit_mode": "hashline", "default_read_chars": 0, "max_output_chars": 30_000 }),
    ))
    .await;
    let hash_zero = read_one(&caller(&root_hash_zero), json!({ "path": "big.txt" })).await;
    assert!(!hash_zero.truncated, "hashline zero default must not default-clip");
    assert!(hash_zero.output.contains("150:L149-"));
    assert!(!hash_zero.output.contains("[omitted content:"));
}

#[tokio::test]
async fn direct_read_tool_execute_samples_live_sampler_once_per_invocation() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace(&temp);
    let big = hundred_char_lines(150);
    write(&workspace.join("big.txt"), &big);

    let (root, authority) = Scope::new_root_with_config_source(config_document(section_with(
        &workspace,
        json!({ "default_read_chars": 12_000, "max_output_chars": 30_000 }),
    )));
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    let mut run = PinnedRun::start(&extension, &root, &authority);
    let tool = common::registry(&root).get("read").expect("read tool");
    let policy = workspace_policy(&root);
    let args = || json!({ "path": "big.txt" }).as_object().unwrap().clone();

    let before = tool
        .execute(&root, &policy, args())
        .await
        .expect("direct read before reload");
    assert!(before.starts_with(&big.chars().take(12_000).collect::<String>()));
    assert!(before.contains("[omitted content:"));

    run.reload(config_document(section_with(
        &workspace,
        json!({ "default_read_chars": 0, "max_output_chars": 30_000 }),
    )))
    .await;
    let after = tool
        .execute(&root, &policy, args())
        .await
        .expect("direct read after reload");
    assert_eq!(after, big, "direct Tool::execute fallback observes live sampler");

    run.stop().await;
}

#[tokio::test]
async fn direct_hashline_read_respects_hard_cap_at_zero_default() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace(&temp);
    let big = hundred_char_lines(100);
    write(&workspace.join("big.txt"), &big);
    let (root, _extension) = initialized(section_with(
        &workspace,
        json!({ "edit_mode": "hashline", "default_read_chars": 0, "max_output_chars": 600 }),
    ))
    .await;
    let tool = common::registry(&root).get("read").expect("read tool");
    let policy = workspace_policy(&root);
    let out = tool
        .execute(
            &root,
            &policy,
            json!({ "path": "big.txt" }).as_object().unwrap().clone(),
        )
        .await
        .expect("direct hashline read");
    assert!(out.starts_with(&format!("[big.txt#{}]", file_hash(&big))));
    assert!(out.chars().count() <= 600, "direct hashline output must honor hard cap: {}", out.chars().count());
    assert!(!out.contains("[omitted content:"), "zero default cap emits no default hint");
}
