//! Targeted integration checks for MCP server instruction modes: config validation, CQC
//! metadata/selection redaction, `Debug`/digest invariants, and live non-reconnecting swaps
//! (`MCP-ACC-15`, `MCP-API-01`).

use rcode_config_contract::{BindingRegistry, InputSyntax, MemberSelection};
use rcode_core::{
    ConfigDocument, ConfigResolutionContext, ConfigSourceAuthority, ConfigValidationPayload,
    CoreError, Extension, HookOutcome, Scope, HOOK_CONFIG_VALIDATE,
};
use rcode_mcp::config::{
    parse_mcp_config, register_config, InstructionMode, McpConfig, McpServerConfig,
};
use rcode_mcp::state::McpShared;
use rcode_mcp::McpExtension;
use serde_json::{json, Value};
use std::sync::Arc;

fn document(value: Value) -> ConfigDocument {
    value.as_object().expect("json object").clone()
}

fn parse_server(entry: Value) -> Result<McpServerConfig, String> {
    let doc = document(json!({"mcp": {"servers": {"srv": entry}}}));
    let cfg = parse_mcp_config(&doc, &ConfigResolutionContext::new(None), None)
        .map_err(|diagnostic| diagnostic.to_string())?;
    Ok(cfg
        .servers
        .values()
        .next()
        .expect("one server parsed")
        .clone())
}

fn stdio_entry(extra: Value) -> Value {
    let mut base = json!({"transport": "stdio", "command": "srv-bin"});
    base.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    base
}

fn shared_config(entry: McpServerConfig) -> (McpConfig, String) {
    let id = rcode_mcp::config::McpServerId::parse("srv").unwrap();
    let key = id.as_str().to_owned();
    let cfg = McpConfig {
        servers: [(id, entry)].into_iter().collect(),
        ..McpConfig::default()
    };
    (cfg, key)
}

async fn set_candidate(
    scope: &Scope,
    authority: &ConfigSourceAuthority,
    value: Value,
) -> Result<(), CoreError> {
    authority
        .replace_initial(scope, document(value))
        .expect("startup-open replace_initial");
    let snapshot = scope.config();
    let mut payload = ConfigValidationPayload {
        current: Arc::clone(&snapshot),
        candidate: snapshot,
        changed_sections: Vec::new(),
        rejection_reason: None,
    };
    match scope
        .hooks()
        .trigger(&HOOK_CONFIG_VALIDATE, scope, &mut payload)
        .await
        .expect("hook trigger")
    {
        HookOutcome::Continue => Ok(()),
        HookOutcome::ShortCircuit => Err(CoreError::ConfigReloadRejected {
            reason: payload.rejection_reason.expect("rejection sets diagnostic"),
        }),
    }
}

#[test]
fn mcp_instr_validation_accepts_modes_and_rejects_invalid_combinations() {
    let default_entry = parse_server(stdio_entry(json!({}))).expect("default disabled");
    assert_eq!(default_entry.instructions, InstructionMode::Disabled);
    assert_eq!(default_entry.custom_instructions, None);

    let explicit_disabled =
        parse_server(stdio_entry(json!({"instructions": "disabled"}))).expect("explicit disabled");
    assert_eq!(explicit_disabled.instructions, InstructionMode::Disabled);

    let server_mode = parse_server(stdio_entry(json!({"instructions": "server"}))).expect("server mode");
    assert_eq!(server_mode.instructions, InstructionMode::Server);
    assert_eq!(server_mode.custom_instructions, None);

    let custom_mode = parse_server(stdio_entry(json!({
        "instructions": "custom",
        "custom_instructions": "Prefer concise tool arguments."
    })))
    .expect("custom mode");
    assert_eq!(custom_mode.instructions, InstructionMode::Custom);
    assert_eq!(
        custom_mode.custom_instructions.as_deref(),
        Some("Prefer concise tool arguments.")
    );

    for bad_mode in [
        json!(true),
        json!(false),
        json!(1),
        json!(null),
        json!(""),
        json!("enabled"),
        json!(["server"]),
        json!({"mode": "server"}),
    ] {
        assert!(
            parse_server(stdio_entry(json!({"instructions": bad_mode}))).is_err(),
            "accepted invalid instructions value {bad_mode}"
        );
    }

    for extra in [
        json!({"instructions": "custom"}),
        json!({"instructions": "custom", "custom_instructions": ""}),
        json!({"instructions": "custom", "custom_instructions": "   "}),
        json!({"instructions": "custom", "custom_instructions": "\n\t"}),
        json!({"instructions": "custom", "custom_instructions": true}),
        json!({"instructions": "custom", "custom_instructions": false}),
        json!({"instructions": "custom", "custom_instructions": 42}),
        json!({"instructions": "custom", "custom_instructions": null}),
        json!({"instructions": "custom", "custom_instructions": ["text"]}),
        json!({"instructions": "server", "custom_instructions": "text"}),
        json!({"instructions": "disabled", "custom_instructions": "text"}),
        json!({"custom_instructions": "text"}),
    ] {
        assert!(
            parse_server(stdio_entry(extra.clone())).is_err(),
            "accepted invalid custom_instructions combination {extra}"
        );
    }
}

#[tokio::test]
async fn mcp_instr_validation_hook_enforces_instruction_rules() {
    let (scope, authority) = Scope::new_root_with_config_source(ConfigDocument::new());
    let extension = McpExtension::with_home(None);
    extension.init(&scope).await.expect("mcp init");

    let rejected = [
        json!({"mcp": {"servers": {"a": {"transport": "stdio", "command": "x", "instructions": true}}}}),
        json!({"mcp": {"servers": {"a": {"transport": "stdio", "command": "x", "instructions": "custom"}}}}),
        json!({"mcp": {"servers": {"a": {"transport": "stdio", "command": "x", "instructions": "custom", "custom_instructions": " "}}}}),
        json!({"mcp": {"servers": {"a": {"transport": "stdio", "command": "x", "instructions": "server", "custom_instructions": "leak"}}}}),
    ];
    for case in rejected {
        assert!(
            set_candidate(&scope, &authority, case.clone()).await.is_err(),
            "hook accepted {case}"
        );
    }

    let accepted = json!({
        "mcp": {
            "servers": {
                "a": {
                    "transport": "streamable_http",
                    "url": "http://127.0.0.1:8080/mcp",
                    "instructions": "custom",
                    "custom_instructions": "Use pagination cursors."
                }
            }
        }
    });
    set_candidate(&scope, &authority, accepted)
        .await
        .expect("hook accepts valid custom instructions");
}

#[tokio::test]
async fn mcp_instr_cqc_syntax_selection_and_guide_cover_instructions_safely() {
    let scope = Scope::new_root(ConfigDocument::new());
    let context = ConfigResolutionContext::new(None);
    register_config(&scope, &context, None).expect("register mcp cqc");
    let bindings = scope.require_service::<BindingRegistry>().unwrap();
    let metadata = bindings.presentation_metadata().expect("verified metadata");
    let servers = metadata
        .iter()
        .find(|item| item.key().name() == "mcp.servers")
        .expect("mcp.servers presentation");

    let Some(InputSyntax::Map(map)) = servers.syntax() else {
        panic!("mcp.servers syntax must be map");
    };
    let InputSyntax::Object(entry) = map.value else {
        panic!("mcp.servers value syntax must be object");
    };
    let field = entry
        .fields
        .iter()
        .find(|field| field.name == "instructions")
        .expect("instructions field in entry syntax");
    assert!(!field.required);
    assert_eq!(
        field.syntax,
        InputSyntax::Enum(&["disabled", "server", "custom"])
    );

    let Some(selection) = servers.member_selection() else {
        panic!("mcp.servers member selection present");
    };
    let MemberSelection::Map(child) = selection else {
        panic!("map selection expected");
    };
    let MemberSelection::Fields(fields) = child else {
        panic!("entry fields selection expected");
    };
    assert!(fields
        .iter()
        .any(|(name, sel)| *name == "instructions" && matches!(sel, MemberSelection::Scalar)));
    for (name, sel) in fields.iter() {
        if *name == "custom_instructions" {
            assert!(sel.is_hidden(), "custom_instructions must be hidden");
        }
    }

    let guide = servers.guide().expect("mcp.servers guide");
    assert!(guide.contains("instructions"));
    assert!(guide.contains("custom_instructions"));
    assert!(guide.chars().count() <= 8000);
}

#[test]
fn mcp_instr_debug_and_identity_digest_ignore_instruction_text() {
    let base = parse_server(stdio_entry(json!({}))).unwrap();
    let server_mode = parse_server(stdio_entry(json!({"instructions": "server"}))).unwrap();
    let secret_text = "CUSTOM-INSTRUCTION-SECRET-MARKER";
    let custom_mode = parse_server(stdio_entry(json!({
        "instructions": "custom",
        "custom_instructions": secret_text
    })))
    .unwrap();

    let id = rcode_mcp::config::McpServerId::parse("srv").unwrap();
    let digest = base.identity_digest(&id);
    assert_eq!(server_mode.identity_digest(&id), digest);
    assert_eq!(custom_mode.identity_digest(&id), digest);

    let (cfg, _) = shared_config(custom_mode.clone());
    let server_debug = format!("{custom_mode:?}");
    let config_debug = format!("{cfg:?}");
    assert!(!server_debug.contains(secret_text));
    assert!(!config_debug.contains(secret_text));
    assert!(server_debug.contains("Custom"));
}

#[tokio::test]
async fn mcp_instr_live_mode_swaps_preserve_digest_and_connection_epoch() {
    let initial = parse_server(stdio_entry(json!({}))).unwrap();
    let (initial_cfg, key) = shared_config(initial);
    let shared = McpShared::new(initial_cfg, 7);
    let initial_generation = shared.config_generation();
    let initial_epoch = shared.server_connection_epoch(&key);
    let initial_digest = shared.server_identity_digest(&key).expect("digest present");

    let swaps = [
        stdio_entry(json!({"instructions": "server"})),
        stdio_entry(json!({"instructions": "custom", "custom_instructions": "first text"})),
        stdio_entry(json!({"instructions": "custom", "custom_instructions": "second text"})),
        stdio_entry(json!({"instructions": "disabled"})),
    ];
    let mut previous_generation = initial_generation;
    for swap in swaps {
        let entry = parse_server(swap).unwrap();
        let (next_cfg, _) = shared_config(entry.clone());
        assert!(shared.apply_config(next_cfg.clone()), "mode swap must apply");
        let next_generation = shared.config_generation();
        assert!(next_generation > previous_generation);
        assert_eq!(shared.server_identity_digest(&key).as_deref(), Some(initial_digest.as_str()));
        assert_eq!(shared.server_connection_epoch(&key), initial_epoch);
        let live = shared.server_config(&key).expect("live server config");
        assert_eq!(live.instructions, entry.instructions);
        assert_eq!(live.custom_instructions, entry.custom_instructions);

        // Re-applying an identical snapshot is a no-op (no generation bump).
        assert!(!shared.apply_config(next_cfg));
        assert_eq!(shared.config_generation(), next_generation);
        previous_generation = next_generation;
    }
}
