//! CLI entrypoint for `cargo rcode-docs` (`DOC-API-01`, `DOC-INV-01..02`).

#![forbid(unsafe_code)]

mod ast;
mod merge;
mod model;
mod runtime;

use std::env;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use tempfile::NamedTempFile;

struct CliArgs {
    check: bool,
    out: PathBuf,
}

fn main() -> ExitCode {
    let real_home = capture_home_dir();
    let repo_root = resolve_repo_root();
    let default_out = repo_root
        .join("docs")
        .join(".vitepress")
        .join("data")
        .join("reference.json");

    let args = match parse_args(env::args().skip(1), default_out) {
        Ok(args) => args,
        Err(message) => {
            eprintln!("cargo-rcode-docs: {message}");
            return ExitCode::FAILURE;
        }
    };

    // Strip user config env vars before building the Tokio runtime (`DOC-INV-01`).
    strip_rcode_env_vars();

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("cargo-rcode-docs: failed to create tokio runtime: {err}");
            return ExitCode::FAILURE;
        }
    };

    let result = runtime.block_on(generate(&repo_root, real_home.as_deref()));
    runtime.shutdown_background();

    let rendered = match result {
        Ok(rendered) => rendered,
        Err(err) => {
            eprintln!("cargo-rcode-docs: {err}");
            return ExitCode::FAILURE;
        }
    };

    match apply_output(&args, &rendered) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("cargo-rcode-docs: {err}");
            ExitCode::FAILURE
        }
    }
}

fn parse_args(
    mut iter: impl Iterator<Item = String>,
    default_out: PathBuf,
) -> Result<CliArgs, String> {
    let mut check = false;
    let mut out = default_out;
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--check" => check = true,
            "--out" => {
                let value = iter
                    .next()
                    .ok_or_else(|| "missing path after --out".to_string())?;
                out = PathBuf::from(value);
            }
            "--help" | "-h" => {
                return Err("usage: cargo rcode-docs [--check] [--out <path>]".to_string());
            }
            other => {
                return Err(format!("unknown argument: {other}"));
            }
        }
    }
    Ok(CliArgs { check, out })
}

fn capture_home_dir() -> Option<PathBuf> {
    #[cfg(unix)]
    {
        env::var_os("HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
    }
    #[cfg(windows)]
    {
        env::var_os("USERPROFILE")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
    }
    #[cfg(not(any(unix, windows)))]
    {
        None
    }
}

fn strip_rcode_env_vars() {
    let keys: Vec<String> = env::vars_os()
        .filter_map(|(k, _)| {
            let name = k.into_string().ok()?;
            if name == "RCODE_CONFIG" || name.starts_with("RCODE__") {
                Some(name)
            } else {
                None
            }
        })
        .collect();
    for key in keys {
        env::remove_var(key);
    }
}

fn resolve_repo_root() -> PathBuf {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    // rcode/docs_support -> rcode -> repo root
    manifest_dir
        .parent()
        .and_then(Path::parent)
        .map(Path::to_path_buf)
        .unwrap_or(manifest_dir)
}

async fn generate(repo_root: &Path, real_home: Option<&Path>) -> Result<String, String> {
    let runtime_snapshot = runtime::introspect_runtime()
        .await
        .map_err(|e| format!("runtime introspection failed: {e}"))?;
    let ast_metadata = ast::collect_ast_metadata(repo_root)?;
    let doc = merge::build_reference_doc(runtime_snapshot, ast_metadata, real_home);
    merge::to_json_string(&doc)
}

fn apply_output(args: &CliArgs, rendered: &str) -> Result<(), String> {
    if args.check {
        let existing = fs::read_to_string(&args.out).map_err(|err| {
            format!(
                "missing or unreadable reference file {}: {err}; run `cargo rcode-docs` to regenerate",
                args.out.display()
            )
        })?;
        if existing != rendered {
            return Err(format!(
                "reference docs drift detected at {}; run `cargo rcode-docs` to regenerate",
                args.out.display()
            ));
        }
        return Ok(());
    }

    let parent = args.out.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)
        .map_err(|e| format!("create output dir {}: {e}", parent.display()))?;
    let mut temp = NamedTempFile::new_in(parent)
        .map_err(|e| format!("create temp file in {}: {e}", parent.display()))?;
    temp.write_all(rendered.as_bytes())
        .map_err(|e| format!("write temp file: {e}"))?;
    temp.flush().map_err(|e| format!("flush temp file: {e}"))?;
    temp.persist(&args.out)
        .map_err(|e| format!("persist {}: {e}", args.out.display()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use tempfile::TempDir;

    #[test]
    fn check_mode_passes_on_match_and_fails_on_drift() {
        let dir = TempDir::new().expect("tempdir");
        let path = dir.path().join("reference.json");
        let write_args = CliArgs {
            check: false,
            out: path.clone(),
        };
        apply_output(&write_args, "{\n  \"ok\": true\n}\n").expect("write");

        let check_args = CliArgs {
            check: true,
            out: path.clone(),
        };
        apply_output(&check_args, "{\n  \"ok\": true\n}\n").expect("check match");
        let err = apply_output(&check_args, "{\n  \"ok\": false\n}\n")
            .expect_err("check should detect drift");
        assert!(err.contains("cargo rcode-docs"));
    }

    #[tokio::test]
    async fn full_introspection_covers_extensions_restart_fields_and_nested_members() {
        strip_rcode_env_vars();
        let repo_root = resolve_repo_root();
        let real_home = capture_home_dir();
        let rendered = generate(&repo_root, real_home.as_deref())
            .await
            .expect("generate reference doc");

        assert!(!rendered.contains("/Users/"), "leaked macOS home path");
        assert!(!rendered.contains("/home/"), "leaked Linux home path");
        assert!(!rendered.contains(r"C:\Users"), "leaked Windows home path");

        let doc: model::ReferenceDoc =
            serde_json::from_str(&rendered).expect("parse generated JSON");
        assert!(doc.extensions.iter().any(|extension| extension.dir == "context_management"));
        assert!(doc.extensions.iter().any(|extension| extension.dir == "data_store"));
        assert!(doc.sections.iter().all(|section| section.name != "data_store"));

        let context_management = doc
            .sections
            .iter()
            .find(|section| section.name == "context_management")
            .expect("context_management section");
        let context_fields: Vec<&str> = context_management
            .fields
            .iter()
            .map(|field| field.path.as_str())
            .collect();
        let expected_context_fields = [
            "context_management.enable_history",
            "context_management.triggers",
            "context_management.strategy_order",
            "context_management.threshold",
            "context_management.threshold_tokens",
            "context_management.output_reserve_ratio",
            "context_management.recovery_target_ratio",
            "context_management.summary_target",
        ];
        assert_eq!(
            context_fields.len(),
            expected_context_fields.len(),
            "context_management must expose only its individual settings: {context_fields:?}"
        );
        for field in expected_context_fields {
            assert!(
                context_fields.contains(&field),
                "missing context_management setting {field}: {context_fields:?}"
            );
        }
        assert!(
            !context_fields.contains(&"context_management"),
            "context_management must not register an object presentation row"
        );
        for field in &context_management.fields {
            assert!(
                field.children.is_empty(),
                "context_management setting {} must not expand a section object: {:?}",
                field.path,
                field.children
            );
            assert_eq!(
                field.apply.as_deref(),
                Some("next_use"),
                "context_management setting {} must apply at next use",
                field.path
            );
        }

        // Spec: DOC-ACC-01 — every official presentation, including TUI, has syntax.
        for field in doc.sections.iter().flat_map(|section| &section.fields) {
            if field.presentation_description.is_some() {
                assert!(field.input_syntax.is_some(), "missing syntax for {}", field.path);
            }
        }

        let restart_paths: Vec<&str> = doc
            .restart_fields
            .iter()
            .map(|r| r.path.as_str())
            .collect();
        assert!(restart_paths.contains(&"config_loader.path"));
        assert!(restart_paths.contains(&"frontend.daemon.transport"));
        assert!(!restart_paths.iter().any(|path| path.starts_with("data_store.")));

        let llm_providers = doc
            .sections
            .iter()
            .find(|s| s.name == "llm_providers")
            .expect("llm_providers section");
        let providers_field = llm_providers
            .fields
            .iter()
            .find(|f| f.path == "llm_providers.providers")
            .expect("llm_providers.providers field");
        assert!(!providers_field.children.is_empty());
        assert_eq!(providers_field.input_syntax.as_ref().unwrap()["kind"], "map");
        assert_eq!(providers_field.input_syntax.as_ref().unwrap()["key_completion"], "configured_ids");
        assert_eq!(providers_field.input_syntax.as_ref().unwrap()["value"]["kind"], "object");

        let llm_balancer = doc
            .sections
            .iter()
            .find(|s| s.name == "llm_balancer")
            .expect("llm_balancer section");
        let groups_field = llm_balancer
            .fields
            .iter()
            .find(|f| f.path == "llm_balancer.providers")
            .expect("llm_balancer.providers field");
        assert!(!groups_field.children.is_empty());
        assert_eq!(groups_field.input_syntax.as_ref().unwrap()["kind"], "map");
        assert_eq!(groups_field.input_syntax.as_ref().unwrap()["key_completion"], "configured_ids");
        assert_eq!(groups_field.input_syntax.as_ref().unwrap()["value"]["kind"], "object");

        assert!(!doc.commands.is_empty());

        // Spec: DOC-ACC-01, PROTO-API-09/11 — status declarations come from the composed registry.
        const REQUIRED_STATUS_KEYS: &[&str] = &[
            "session",
            "role",
            "session_created_at_ms",
            "turn_status",
            "session_state",
            "busy",
            "model",
            "background_busy_count",
            "live_session_count",
            "session_dir",
            "session_dir_name",
            "last_root_turn_status",
            "last_root_turn_completed_at_ms",
            "last_root_turn_duration_ms",
            "recorded_root_turns",
            "recorded_subagent_turns",
            "provider_completed_responses",
            "tool_successes",
            "tool_failures",
            "input_tokens",
            "output_tokens",
            "cache_rate",
            "cache_read_input_tokens",
            "cache_write_input_tokens",
            "subagent_provider_completed_responses",
            "subagent_tool_successes",
            "subagent_tool_failures",
            "subagent_input_tokens",
            "subagent_output_tokens",
            "subagent_cache_read_input_tokens",
            "subagent_cache_write_input_tokens",
            "config_version",
            "context_used_tokens",
            "context_window_tokens",
            "context_input_tokens",
            "context_output_tokens",
            "context_input_budget_tokens",
            "tool_workspace_dir",
            "tool_workspace_dir_name",
        ];
        let declarations: BTreeMap<&str, &model::StatusPlaceholderDoc> = doc
            .status_placeholders
            .iter()
            .map(|declaration| (declaration.key.as_str(), declaration))
            .collect();
        let keys: Vec<&str> = doc
            .status_placeholders
            .iter()
            .map(|declaration| declaration.key.as_str())
            .collect();
        let mut sorted_keys = keys.clone();
        sorted_keys.sort();
        assert_eq!(keys, sorted_keys, "status declarations must be key-sorted");
        for key in REQUIRED_STATUS_KEYS {
            assert!(declarations.contains_key(key), "missing registered status key {key}");
        }
        assert!(!declarations.contains_key("background_busy"), "legacy background_busy has no alias");
        assert!(!declarations.contains_key("context"), "legacy context has no alias");
        for declaration in &doc.status_placeholders {
            assert!(
                !declaration.description.trim().is_empty(),
                "status key {} must expose a public description",
                declaration.key
            );
            assert!(
                matches!(
                    declaration.kind.as_str(),
                    "count" | "duration" | "ratio" | "timestamp" | "text"
                ),
                "status key {} has unknown kind {}",
                declaration.key,
                declaration.kind
            );
            for demand in &declaration.demands {
                assert!(
                    matches!(
                        demand.as_str(),
                        "session_metadata"
                            | "session_activity"
                            | "background_busy_count"
                            | "primary_model"
                            | "config_version"
                            | "live_session_count"
                            | "turn_metrics_summary"
                            | "context"
                            | "paths"
                    ),
                    "status key {} has unknown demand {demand}",
                    declaration.key
                );
            }
        }
        let expected_kinds = [
            ("background_busy_count", "count"),
            ("config_version", "count"),
            ("cache_rate", "ratio"),
            ("last_root_turn_duration_ms", "duration"),
            ("session_created_at_ms", "timestamp"),
            ("session", "text"),
            ("session_dir", "text"),
            ("tool_workspace_dir_name", "text"),
        ];
        for (key, kind) in expected_kinds {
            assert_eq!(declarations[key].kind, kind, "unexpected kind for {key}");
        }
        assert!(declarations["background_busy_count"]
            .demands
            .iter()
            .any(|demand| demand == "background_busy_count"));
        for key in [
            "session_dir",
            "session_dir_name",
            "tool_workspace_dir",
            "tool_workspace_dir_name",
        ] {
            assert!(
                declarations[key].demands.iter().any(|demand| demand == "paths"),
                "path key {key} must demand paths"
            );
        }
        for key in [
            "context_used_tokens",
            "context_window_tokens",
            "context_input_tokens",
            "context_output_tokens",
            "context_input_budget_tokens",
        ] {
            assert!(
                declarations[key].demands.iter().any(|demand| demand == "context"),
                "context key {key} must demand context"
            );
        }

        // Spec: DOC-ACC-01, CQC-API-02 — public guide metadata and inventories without callbacks.
        let guide_paths: Vec<&str> = doc
            .guide_sources
            .iter()
            .map(|entry| entry.path.as_str())
            .collect();
        let sorted_guide_paths = {
            let mut sorted = guide_paths.clone();
            sorted.sort();
            sorted
        };
        assert_eq!(guide_paths, sorted_guide_paths);
        for entry in &doc.guide_sources {
            assert!(!entry.path.is_empty());
            assert!(!entry.sources.is_empty());
            for source in &entry.sources {
                assert!(
                    matches!(
                        source.as_str(),
                        "status_variables" | "tool_names" | "virtual_prefixes"
                    ),
                    "unknown guide source {source}"
                );
            }
        }
        let has_guide_source = |path: &str, source: &str| {
            doc.guide_sources
                .iter()
                .any(|entry| entry.path == path && entry.sources.iter().any(|name| name == source))
        };
        assert!(has_guide_source("frontend.status_bar", "status_variables"));
        assert!(has_guide_source("tool_runtime.virtual_files", "virtual_prefixes"));
        let mut sorted_tools = doc.public_tools.clone();
        sorted_tools.sort();
        assert_eq!(doc.public_tools, sorted_tools);
        assert!(doc.public_tools.iter().any(|name| name == "read"));
        let mut sorted_prefixes = doc.public_virtual_prefixes.clone();
        sorted_prefixes.sort();
        assert_eq!(doc.public_virtual_prefixes, sorted_prefixes);
        assert!(doc.public_virtual_prefixes.iter().any(|prefix| prefix == "config"));
        assert!(doc.public_virtual_prefixes.iter().any(|prefix| prefix == "context"));

        assert!(!doc.operation_message_kinds.is_empty());
    }
}
