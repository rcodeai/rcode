use crate::config::{
    canonical_data_root, resolve_history_file_value, resolve_local_state_dir_value, CliConfig,
    NotificationGrouping, ResolvedFrontendConfig, SharedFrontendTemplates, ToolResultMode,
    CLI_OWNER, SHARED_OWNER,
};
#[cfg(feature = "tui")]
use crate::config::TuiKeybindings;
use rcode_config_contract::{
    ApplyTiming, ArraySyntax, BindingGraph, BindingRegistry, Candidate, ConfigPresentationPayload,
    DeclaredInputs, Disclosure, DisclosurePolicy, FactDeclaration, FactId, FactKey, FieldAbsent,
    FieldDeclaration, FieldKey, FieldNull, FieldPath, InputDeclaration, InputSyntax,
    OwnerDeclaration, OwnerRegistration, PartialSection, PersistenceSensitivity,
    PresentationDeclaration, PresentationKey, PresentationRow, SafeDisplayValue, SectionAbsent,
    SectionNull, SourceFlags, UnknownFields,
};
use rcode_config_contract::CONFIG_CONTRACT_PRESENTATION;
use rcode_core::{
    ConfigDocument, ConfigResolutionContext, ConfigSnapshot, CoreError, CoreResult, HookOutcome,
    Scope,
};
use rcode_protocol::{
    status_template_from_raw, DataRoot, DEFAULT_BOTTOM_STATUS_TEMPLATE,
    DEFAULT_TOP_STATUS_TEMPLATE, DEFAULT_TURN_FOOTER_TEMPLATE,
};
use serde_json::Value;
use std::path::PathBuf;
use std::sync::Arc;

const NOTIFICATION_PATTERNS_SYNTAX: InputSyntax = InputSyntax::Array(&ArraySyntax {
    items: InputSyntax::ConstrainedString("Non-empty notification kind or a prefix with one trailing wildcard"),
    min_items: None,
    max_items: None,
    unique: false,
    rule: None,
});
#[cfg(feature = "tui")]
const KEY_CHORD_SYNTAX: InputSyntax =
    InputSyntax::ConstrainedString("Supported non-empty key chord; bindings in the same priority tier must differ");
const PATH_SYNTAX: InputSyntax = InputSyntax::ConstrainedString("Non-empty path; a leading home marker is expanded");
const COLOR_SYNTAX: InputSyntax =
    InputSyntax::ConstrainedString("Supported named color or #RRGGBB");

const FIELD_TOP_STATUS: FieldKey = FieldKey::new("frontend.shared.top_status_bar");
const FIELD_STATUS: FieldKey = FieldKey::new("frontend.shared.status_bar");
const FIELD_TURN_FOOTER: FieldKey = FieldKey::new("frontend.shared.turn_footer");
const PATH_TOP_STATUS: FieldPath = FieldPath::new(&["frontend", "top_status_bar"]);
const PATH_STATUS: FieldPath = FieldPath::new(&["frontend", "status_bar"]);
const PATH_TURN_FOOTER: FieldPath = FieldPath::new(&["frontend", "turn_footer"]);
const TOP_STATUS_DEFAULT: FactKey<Vec<String>> = FactKey::new("frontend.shared.top_status_bar.default");
const TOP_STATUS_FINAL: FactKey<Vec<String>> = FactKey::new("frontend.shared.top_status_bar.final");
const STATUS_DEFAULT: FactKey<Vec<String>> = FactKey::new("frontend.shared.status_bar.default");
const STATUS_FINAL: FactKey<Vec<String>> = FactKey::new("frontend.shared.status_bar.final");
const TURN_FOOTER_DEFAULT: FactKey<Vec<String>> = FactKey::new("frontend.shared.turn_footer.default");
const TURN_FOOTER_FINAL: FactKey<Vec<String>> = FactKey::new("frontend.shared.turn_footer.final");
const TOP_STATUS_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.top_status_bar", PATH_TOP_STATUS);
const STATUS_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.status_bar", PATH_STATUS);
const TURN_FOOTER_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.turn_footer", PATH_TURN_FOOTER);

const FIELD_PROMPT: FieldKey = FieldKey::new("frontend.cli.prompt");
const PATH_PROMPT: FieldPath = FieldPath::new(&["frontend", "cli", "prompt"]);
const PROMPT_DEFAULT: FactKey<String> = FactKey::new("frontend.cli.prompt.default");
const PROMPT_FINAL: FactKey<String> = FactKey::new("frontend.cli.prompt.final");
const PROMPT_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.cli.prompt", PATH_PROMPT);

const FIELD_HISTORY_FILE: FieldKey = FieldKey::new("frontend.cli.history_file");
const PATH_HISTORY_FILE: FieldPath = FieldPath::new(&["frontend", "cli", "history_file"]);
const HISTORY_FILE_DEFAULT: FactKey<Option<PathBuf>> =
    FactKey::new("frontend.cli.history_file.default");
const HISTORY_FILE_FINAL: FactKey<Option<PathBuf>> =
    FactKey::new("frontend.cli.history_file.final");

const FIELD_LOCAL_STATE_DIR: FieldKey = FieldKey::new("frontend.cli.local_state_dir");
const PATH_LOCAL_STATE_DIR: FieldPath =
    FieldPath::new(&["frontend", "cli", "local_state_dir"]);
const LOCAL_STATE_DIR_DEFAULT: FactKey<PathBuf> =
    FactKey::new("frontend.cli.local_state_dir.default");
const LOCAL_STATE_DIR_FINAL: FactKey<PathBuf> =
    FactKey::new("frontend.cli.local_state_dir.final");

const HISTORY_FILE_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.cli.history_file", PATH_HISTORY_FILE);
const LOCAL_STATE_DIR_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.cli.local_state_dir", PATH_LOCAL_STATE_DIR);

const FIELD_SYNTAX_HIGHLIGHTING: FieldKey =
    FieldKey::new("frontend.cli.enable_syntax_highlighting");
const PATH_SYNTAX_HIGHLIGHTING: FieldPath =
    FieldPath::new(&["frontend", "cli", "enable_syntax_highlighting"]);
const SYNTAX_HIGHLIGHTING_DEFAULT: FactKey<bool> =
    FactKey::new("frontend.cli.enable_syntax_highlighting.default");
const SYNTAX_HIGHLIGHTING_FINAL: FactKey<bool> =
    FactKey::new("frontend.cli.enable_syntax_highlighting.final");
const SYNTAX_HIGHLIGHTING_PRESENTATION: PresentationKey = PresentationKey::new(
    "frontend.cli.enable_syntax_highlighting",
    PATH_SYNTAX_HIGHLIGHTING,
);

const FIELD_MOUSE_SCROLL: FieldKey = FieldKey::new("frontend.cli.enable_mouse_scroll");
const PATH_MOUSE_SCROLL: FieldPath =
    FieldPath::new(&["frontend", "cli", "enable_mouse_scroll"]);
const MOUSE_SCROLL_DEFAULT: FactKey<bool> =
    FactKey::new("frontend.cli.enable_mouse_scroll.default");
const MOUSE_SCROLL_FINAL: FactKey<bool> =
    FactKey::new("frontend.cli.enable_mouse_scroll.final");
const MOUSE_SCROLL_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.cli.enable_mouse_scroll", PATH_MOUSE_SCROLL);

const FIELD_SUBAGENT_TREE: FieldKey = FieldKey::new("frontend.cli.show_subagent_tree");
const PATH_SUBAGENT_TREE: FieldPath =
    FieldPath::new(&["frontend", "cli", "show_subagent_tree"]);
const SUBAGENT_TREE_DEFAULT: FactKey<bool> =
    FactKey::new("frontend.cli.show_subagent_tree.default");
const SUBAGENT_TREE_FINAL: FactKey<bool> =
    FactKey::new("frontend.cli.show_subagent_tree.final");
const SUBAGENT_TREE_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.cli.show_subagent_tree", PATH_SUBAGENT_TREE);

const FIELD_TOOL_OUTPUT: FieldKey = FieldKey::new("frontend.cli.show_tool_output");
const PATH_TOOL_OUTPUT: FieldPath =
    FieldPath::new(&["frontend", "cli", "show_tool_output"]);
const TOOL_OUTPUT_DEFAULT: FactKey<bool> =
    FactKey::new("frontend.cli.show_tool_output.default");
const TOOL_OUTPUT_FINAL: FactKey<bool> =
    FactKey::new("frontend.cli.show_tool_output.final");
const TOOL_OUTPUT_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.cli.show_tool_output", PATH_TOOL_OUTPUT);

const FIELD_TOOL_RESULT_MODE: FieldKey = FieldKey::new("frontend.cli.tool_result_mode");
const PATH_TOOL_RESULT_MODE: FieldPath =
    FieldPath::new(&["frontend", "cli", "tool_result_mode"]);
const TOOL_RESULT_MODE_DEFAULT: FactKey<ToolResultMode> =
    FactKey::new("frontend.cli.tool_result_mode.default");
const TOOL_RESULT_MODE_FINAL: FactKey<ToolResultMode> =
    FactKey::new("frontend.cli.tool_result_mode.final");
const TOOL_RESULT_MODE_PRESENTATION: PresentationKey = PresentationKey::new(
    "frontend.cli.tool_result_mode",
    PATH_TOOL_RESULT_MODE,
);

const FIELD_SHOW_THINKING: FieldKey = FieldKey::new("frontend.cli.show_thinking");
const PATH_SHOW_THINKING: FieldPath =
    FieldPath::new(&["frontend", "cli", "show_thinking"]);
const SHOW_THINKING_DEFAULT: FactKey<bool> =
    FactKey::new("frontend.cli.show_thinking.default");
const SHOW_THINKING_FINAL: FactKey<bool> =
    FactKey::new("frontend.cli.show_thinking.final");
const SHOW_THINKING_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.cli.show_thinking", PATH_SHOW_THINKING);

const FIELD_DIVIDER_COLOR: FieldKey = FieldKey::new("frontend.cli.divider_color");
const PATH_DIVIDER_COLOR: FieldPath =
    FieldPath::new(&["frontend", "cli", "divider_color"]);
const DIVIDER_COLOR_DEFAULT: FactKey<String> =
    FactKey::new("frontend.cli.divider_color.default");
const DIVIDER_COLOR_FINAL: FactKey<String> =
    FactKey::new("frontend.cli.divider_color.final");
const DIVIDER_COLOR_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.cli.divider_color", PATH_DIVIDER_COLOR);
const FIELD_HIDDEN_NOTIFICATIONS: FieldKey = FieldKey::new("frontend.cli.hidden_notifications");
const PATH_HIDDEN_NOTIFICATIONS: FieldPath =
    FieldPath::new(&["frontend", "cli", "hidden_notifications"]);
const HIDDEN_NOTIFICATIONS_DEFAULT: FactKey<Vec<String>> =
    FactKey::new("frontend.cli.hidden_notifications.default");
const HIDDEN_NOTIFICATIONS_FINAL: FactKey<Vec<String>> =
    FactKey::new("frontend.cli.hidden_notifications.final");
const HIDDEN_NOTIFICATIONS_PRESENTATION: PresentationKey = PresentationKey::new(
    "frontend.cli.hidden_notifications",
    PATH_HIDDEN_NOTIFICATIONS,
);
const FIELD_NOTIFICATION_GROUPING: FieldKey =
    FieldKey::new("frontend.cli.notification_grouping");
const PATH_NOTIFICATION_GROUPING: FieldPath =
    FieldPath::new(&["frontend", "cli", "notification_grouping"]);
const NOTIFICATION_GROUPING_DEFAULT: FactKey<NotificationGrouping> =
    FactKey::new("frontend.cli.notification_grouping.default");
const NOTIFICATION_GROUPING_FINAL: FactKey<NotificationGrouping> =
    FactKey::new("frontend.cli.notification_grouping.final");
const NOTIFICATION_GROUPING_PRESENTATION: PresentationKey = PresentationKey::new(
    "frontend.cli.notification_grouping",
    PATH_NOTIFICATION_GROUPING,
);

#[cfg(feature = "tui")]
const FIELD_KEYBINDING_SUBMIT: FieldKey = FieldKey::new("frontend.cli.keybindings.submit");
#[cfg(feature = "tui")]
const PATH_KEYBINDING_SUBMIT: FieldPath =
    FieldPath::new(&["frontend", "cli", "keybindings", "submit"]);
#[cfg(feature = "tui")]
const KEYBINDING_SUBMIT_DEFAULT: FactKey<String> =
    FactKey::new("frontend.cli.keybindings.submit.default");
#[cfg(feature = "tui")]
const KEYBINDING_SUBMIT_FINAL: FactKey<String> =
    FactKey::new("frontend.cli.keybindings.submit.final");
#[cfg(feature = "tui")]
const KEYBINDING_SUBMIT_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.cli.keybindings.submit", PATH_KEYBINDING_SUBMIT);

#[cfg(feature = "tui")]
const FIELD_KEYBINDING_NEWLINE: FieldKey = FieldKey::new("frontend.cli.keybindings.newline");
#[cfg(feature = "tui")]
const PATH_KEYBINDING_NEWLINE: FieldPath =
    FieldPath::new(&["frontend", "cli", "keybindings", "newline"]);
#[cfg(feature = "tui")]
const KEYBINDING_NEWLINE_DEFAULT: FactKey<String> =
    FactKey::new("frontend.cli.keybindings.newline.default");
#[cfg(feature = "tui")]
const KEYBINDING_NEWLINE_FINAL: FactKey<String> =
    FactKey::new("frontend.cli.keybindings.newline.final");
#[cfg(feature = "tui")]
const KEYBINDING_NEWLINE_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.cli.keybindings.newline", PATH_KEYBINDING_NEWLINE);

#[cfg(feature = "tui")]
macro_rules! keybinding_field {
    ($field:ident, $path:ident, $default:ident, $final:ident, $name:literal) => {
        const $field: FieldKey = FieldKey::new(concat!("frontend.cli.keybindings.", $name));
        const $path: FieldPath = FieldPath::new(&[
            "frontend",
            "cli",
            "keybindings",
            $name,
        ]);
        const $default: FactKey<String> =
            FactKey::new(concat!("frontend.cli.keybindings.", $name, ".default"));
        const $final: FactKey<String> =
            FactKey::new(concat!("frontend.cli.keybindings.", $name, ".final"));
    };
}

#[cfg(feature = "tui")]
keybinding_field!(
    FIELD_KEYBINDING_CLEAR_INPUT,
    PATH_KEYBINDING_CLEAR_INPUT,
    KEYBINDING_CLEAR_INPUT_DEFAULT,
    KEYBINDING_CLEAR_INPUT_FINAL,
    "clear_input"
);
#[cfg(feature = "tui")]
keybinding_field!(
    FIELD_KEYBINDING_CANCEL_TURN,
    PATH_KEYBINDING_CANCEL_TURN,
    KEYBINDING_CANCEL_TURN_DEFAULT,
    KEYBINDING_CANCEL_TURN_FINAL,
    "cancel_turn"
);
#[cfg(feature = "tui")]
keybinding_field!(
    FIELD_KEYBINDING_POP_INJECTION,
    PATH_KEYBINDING_POP_INJECTION,
    KEYBINDING_POP_INJECTION_DEFAULT,
    KEYBINDING_POP_INJECTION_FINAL,
    "pop_injection"
);
#[cfg(feature = "tui")]
keybinding_field!(
    FIELD_KEYBINDING_NEXT_SESSION,
    PATH_KEYBINDING_NEXT_SESSION,
    KEYBINDING_NEXT_SESSION_DEFAULT,
    KEYBINDING_NEXT_SESSION_FINAL,
    "next_session"
);
#[cfg(feature = "tui")]
keybinding_field!(
    FIELD_KEYBINDING_SCROLL_UP,
    PATH_KEYBINDING_SCROLL_UP,
    KEYBINDING_SCROLL_UP_DEFAULT,
    KEYBINDING_SCROLL_UP_FINAL,
    "scroll_up"
);
#[cfg(feature = "tui")]
keybinding_field!(
    FIELD_KEYBINDING_SCROLL_DOWN,
    PATH_KEYBINDING_SCROLL_DOWN,
    KEYBINDING_SCROLL_DOWN_DEFAULT,
    KEYBINDING_SCROLL_DOWN_FINAL,
    "scroll_down"
);
#[cfg(feature = "tui")]
keybinding_field!(
    FIELD_KEYBINDING_QUIT,
    PATH_KEYBINDING_QUIT,
    KEYBINDING_QUIT_DEFAULT,
    KEYBINDING_QUIT_FINAL,
    "quit"
);

#[cfg(feature = "tui")]
const KEYBINDING_CLEAR_INPUT_PRESENTATION: PresentationKey = PresentationKey::new(
    "frontend.cli.keybindings.clear_input",
    PATH_KEYBINDING_CLEAR_INPUT,
);
#[cfg(feature = "tui")]
const KEYBINDING_CANCEL_TURN_PRESENTATION: PresentationKey = PresentationKey::new(
    "frontend.cli.keybindings.cancel_turn",
    PATH_KEYBINDING_CANCEL_TURN,
);
#[cfg(feature = "tui")]
const KEYBINDING_POP_INJECTION_PRESENTATION: PresentationKey = PresentationKey::new(
    "frontend.cli.keybindings.pop_injection",
    PATH_KEYBINDING_POP_INJECTION,
);
#[cfg(feature = "tui")]
const KEYBINDING_NEXT_SESSION_PRESENTATION: PresentationKey = PresentationKey::new(
    "frontend.cli.keybindings.next_session",
    PATH_KEYBINDING_NEXT_SESSION,
);
#[cfg(feature = "tui")]
const KEYBINDING_SCROLL_UP_PRESENTATION: PresentationKey = PresentationKey::new(
    "frontend.cli.keybindings.scroll_up",
    PATH_KEYBINDING_SCROLL_UP,
);
#[cfg(feature = "tui")]
const KEYBINDING_SCROLL_DOWN_PRESENTATION: PresentationKey = PresentationKey::new(
    "frontend.cli.keybindings.scroll_down",
    PATH_KEYBINDING_SCROLL_DOWN,
);
#[cfg(feature = "tui")]
const KEYBINDING_QUIT_PRESENTATION: PresentationKey =
    PresentationKey::new("frontend.cli.keybindings.quit", PATH_KEYBINDING_QUIT);

pub(crate) struct CliBindings {
    registry: Arc<BindingRegistry>,
    cli_owner: OwnerRegistration,
    shared_owner: OwnerRegistration,
    data_root: Option<Arc<DataRoot>>,
}

impl CliBindings {
    pub(crate) fn register(
        scope: &Scope,
        resolution: &ConfigResolutionContext,
    ) -> CoreResult<Arc<Self>> {
        let registry = scope.get_or_init_service(|| Arc::new(BindingRegistry::new()));
        let cli_owner = registry.register_owner(cli_declaration());
        let shared_owner = registry.register_owner(shared_declaration());
        let data_root = canonical_data_root(scope, resolution);
        let default_context = ConfigResolutionContext::new(
            data_root.as_ref().map(|root| root.path().to_path_buf()),
        );
        register_cli_facts(&cli_owner, resolution, &default_context)?;
        register_shared_facts(&shared_owner, resolution)?;
        register_cli_presentations(&cli_owner)?;
        register_shared_presentations(&shared_owner)?;

        let cli_presentation_owner = cli_owner.clone();
        let shared_presentation_owner = shared_owner.clone();
        let bindings = Arc::new(Self {
            registry,
            cli_owner,
            shared_owner,
            data_root,
        });
        scope.register_service(Arc::clone(&bindings))?;
        scope.hooks().register(
            &CONFIG_CONTRACT_PRESENTATION,
            0,
            move |_scope, batch| {
                let owner = cli_presentation_owner.clone();
                Box::pin(async move {
                    batch.for_owner(&owner, |payload: &mut ConfigPresentationPayload| {
                        present_cli_config(payload, &owner)
                    })?;
                    Ok(HookOutcome::Continue)
                })
            },
        )?;
        scope.hooks().register(
            &CONFIG_CONTRACT_PRESENTATION,
            1,
            move |_scope, batch| {
                let owner = shared_presentation_owner.clone();
                Box::pin(async move {
                    batch.for_owner(&owner, |payload: &mut ConfigPresentationPayload| {
                        present_shared_config(payload, &owner)
                    })?;
                    Ok(HookOutcome::Continue)
                })
            },
        )?;
        Ok(bindings)
    }

    pub(crate) fn verify(&self) -> Result<BindingGraph, rcode_config_contract::BindingGraphError> {
        self.registry.verify()
    }

    pub(crate) fn data_root(&self) -> Option<&DataRoot> {
        self.data_root.as_deref()
    }

    pub(crate) fn resolve(
        &self,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<ResolvedFrontendConfig> {
        let graph = self
            .verify()
            .map_err(|_| CoreError::Config("frontend configuration bindings are invalid".into()))?;
        self.resolve_with_graph(&graph, snapshot)
    }

    pub(crate) fn resolve_with_graph(
        &self,
        graph: &BindingGraph,
        snapshot: Arc<ConfigSnapshot>,
    ) -> CoreResult<ResolvedFrontendConfig> {
        let cli = self.cli_owner.evaluation(graph, Arc::clone(&snapshot))?;
        let shared = self.shared_owner.evaluation(graph, snapshot)?;
        Ok(ResolvedFrontendConfig {
            cli: CliConfig {
                prompt: (*cli.get(&PROMPT_FINAL)?).clone(),
                history_file: (*cli.get(&HISTORY_FILE_FINAL)?).clone(),
                local_state_dir: (*cli.get(&LOCAL_STATE_DIR_FINAL)?).clone(),
                enable_syntax_highlighting: *cli.get(&SYNTAX_HIGHLIGHTING_FINAL)?,
                enable_mouse_scroll: *cli.get(&MOUSE_SCROLL_FINAL)?,
                show_subagent_tree: *cli.get(&SUBAGENT_TREE_FINAL)?,
                hidden_notifications: (*cli.get(&HIDDEN_NOTIFICATIONS_FINAL)?).clone(),
                notification_grouping: *cli.get(&NOTIFICATION_GROUPING_FINAL)?,
                show_tool_output: *cli.get(&TOOL_OUTPUT_FINAL)?,
                tool_result_mode: *cli.get(&TOOL_RESULT_MODE_FINAL)?,
                show_thinking: *cli.get(&SHOW_THINKING_FINAL)?,
                divider_color: (*cli.get(&DIVIDER_COLOR_FINAL)?).clone(),

                #[cfg(feature = "tui")]
                keybindings: TuiKeybindings {
                    submit: (*cli.get(&KEYBINDING_SUBMIT_FINAL)?).clone(),
                    newline: (*cli.get(&KEYBINDING_NEWLINE_FINAL)?).clone(),
                    clear_input: (*cli.get(&KEYBINDING_CLEAR_INPUT_FINAL)?).clone(),
                    cancel_turn: (*cli.get(&KEYBINDING_CANCEL_TURN_FINAL)?).clone(),
                    pop_injection: (*cli.get(&KEYBINDING_POP_INJECTION_FINAL)?).clone(),
                    next_session: (*cli.get(&KEYBINDING_NEXT_SESSION_FINAL)?).clone(),
                    scroll_up: (*cli.get(&KEYBINDING_SCROLL_UP_FINAL)?).clone(),
                    scroll_down: (*cli.get(&KEYBINDING_SCROLL_DOWN_FINAL)?).clone(),
                    quit: (*cli.get(&KEYBINDING_QUIT_FINAL)?).clone(),
                },
            },
            shared: SharedFrontendTemplates {
                top_status_bar: (*shared.get(&TOP_STATUS_FINAL)?).clone(),
                status_bar: (*shared.get(&STATUS_FINAL)?).clone(),
                turn_footer: (*shared.get(&TURN_FOOTER_FINAL)?).clone(),
            },
        })
    }
}

fn cli_declaration() -> OwnerDeclaration {
    let safe = DisclosurePolicy::OwnerSafeProjection;
    let ordinary = PersistenceSensitivity::Ordinary;
    let sensitive = PersistenceSensitivity::Sensitive;
    let fields = vec![
        declared_field(
            FIELD_PROMPT,
            PATH_PROMPT,
            PROMPT_DEFAULT.id(),
            PROMPT_FINAL.id(),
            FieldNull::Reject,
            safe,
            ordinary,
        ),
        declared_field(
            FIELD_HISTORY_FILE,
            PATH_HISTORY_FILE,
            HISTORY_FILE_DEFAULT.id(),
            HISTORY_FILE_FINAL.id(),
            FieldNull::ExplicitNone,
            safe,
            sensitive,
        ),
        declared_field(
            FIELD_LOCAL_STATE_DIR,
            PATH_LOCAL_STATE_DIR,
            LOCAL_STATE_DIR_DEFAULT.id(),
            LOCAL_STATE_DIR_FINAL.id(),
            FieldNull::Reject,
            safe,
            sensitive,
        ),
        declared_field(
            FIELD_SYNTAX_HIGHLIGHTING,
            PATH_SYNTAX_HIGHLIGHTING,
            SYNTAX_HIGHLIGHTING_DEFAULT.id(),
            SYNTAX_HIGHLIGHTING_FINAL.id(),
            FieldNull::Reject,
            safe,
            ordinary,
        ),
        declared_field(
            FIELD_MOUSE_SCROLL,
            PATH_MOUSE_SCROLL,
            MOUSE_SCROLL_DEFAULT.id(),
            MOUSE_SCROLL_FINAL.id(),
            FieldNull::Reject,
            safe,
            ordinary,
        ),
        declared_field(
            FIELD_SUBAGENT_TREE,
            PATH_SUBAGENT_TREE,
            SUBAGENT_TREE_DEFAULT.id(),
            SUBAGENT_TREE_FINAL.id(),
            FieldNull::Reject,
            safe,
            ordinary,
        ),
        declared_field(
            FIELD_TOOL_OUTPUT,
            PATH_TOOL_OUTPUT,
            TOOL_OUTPUT_DEFAULT.id(),
            TOOL_OUTPUT_FINAL.id(),
            FieldNull::Reject,
            safe,
            ordinary,
        ),
        declared_field(
            FIELD_TOOL_RESULT_MODE,
            PATH_TOOL_RESULT_MODE,
            TOOL_RESULT_MODE_DEFAULT.id(),
            TOOL_RESULT_MODE_FINAL.id(),
            FieldNull::Reject,
            safe,
            ordinary,
        ),
        declared_field(
            FIELD_SHOW_THINKING,
            PATH_SHOW_THINKING,
            SHOW_THINKING_DEFAULT.id(),
            SHOW_THINKING_FINAL.id(),
            FieldNull::Reject,
            safe,
            ordinary,
        ),
        declared_field(
            FIELD_DIVIDER_COLOR,
            PATH_DIVIDER_COLOR,
            DIVIDER_COLOR_DEFAULT.id(),
            DIVIDER_COLOR_FINAL.id(),
            FieldNull::Reject,
            safe,
            ordinary,
        ),
        declared_field(
            FIELD_HIDDEN_NOTIFICATIONS,
            PATH_HIDDEN_NOTIFICATIONS,
            HIDDEN_NOTIFICATIONS_DEFAULT.id(),
            HIDDEN_NOTIFICATIONS_FINAL.id(),
            FieldNull::Reject,
            safe,
            ordinary,
        ),
        declared_field(
            FIELD_NOTIFICATION_GROUPING,
            PATH_NOTIFICATION_GROUPING,
            NOTIFICATION_GROUPING_DEFAULT.id(),
            NOTIFICATION_GROUPING_FINAL.id(),
            FieldNull::Reject,
            safe,
            ordinary,
        ),
    ];

    #[cfg(feature = "tui")]
    let fields = {
        let mut fields = fields;
        fields.extend([
            declared_field(
                FIELD_KEYBINDING_SUBMIT,
                PATH_KEYBINDING_SUBMIT,
                KEYBINDING_SUBMIT_DEFAULT.id(),
                KEYBINDING_SUBMIT_FINAL.id(),
                FieldNull::TreatAsAbsent,
                safe,
                ordinary,
            ),
            declared_field(
                FIELD_KEYBINDING_NEWLINE,
                PATH_KEYBINDING_NEWLINE,
                KEYBINDING_NEWLINE_DEFAULT.id(),
                KEYBINDING_NEWLINE_FINAL.id(),
                FieldNull::TreatAsAbsent,
                safe,
                ordinary,
            ),
            declared_field(
                FIELD_KEYBINDING_CLEAR_INPUT,
                PATH_KEYBINDING_CLEAR_INPUT,
                KEYBINDING_CLEAR_INPUT_DEFAULT.id(),
                KEYBINDING_CLEAR_INPUT_FINAL.id(),
                FieldNull::TreatAsAbsent,
                safe,
                ordinary,
            ),
            declared_field(
                FIELD_KEYBINDING_CANCEL_TURN,
                PATH_KEYBINDING_CANCEL_TURN,
                KEYBINDING_CANCEL_TURN_DEFAULT.id(),
                KEYBINDING_CANCEL_TURN_FINAL.id(),
                FieldNull::TreatAsAbsent,
                safe,
                ordinary,
            ),
            declared_field(
                FIELD_KEYBINDING_POP_INJECTION,
                PATH_KEYBINDING_POP_INJECTION,
                KEYBINDING_POP_INJECTION_DEFAULT.id(),
                KEYBINDING_POP_INJECTION_FINAL.id(),
                FieldNull::TreatAsAbsent,
                safe,
                ordinary,
            ),
            declared_field(
                FIELD_KEYBINDING_NEXT_SESSION,
                PATH_KEYBINDING_NEXT_SESSION,
                KEYBINDING_NEXT_SESSION_DEFAULT.id(),
                KEYBINDING_NEXT_SESSION_FINAL.id(),
                FieldNull::TreatAsAbsent,
                safe,
                ordinary,
            ),
            declared_field(
                FIELD_KEYBINDING_SCROLL_UP,
                PATH_KEYBINDING_SCROLL_UP,
                KEYBINDING_SCROLL_UP_DEFAULT.id(),
                KEYBINDING_SCROLL_UP_FINAL.id(),
                FieldNull::TreatAsAbsent,
                safe,
                ordinary,
            ),
            declared_field(
                FIELD_KEYBINDING_SCROLL_DOWN,
                PATH_KEYBINDING_SCROLL_DOWN,
                KEYBINDING_SCROLL_DOWN_DEFAULT.id(),
                KEYBINDING_SCROLL_DOWN_FINAL.id(),
                FieldNull::TreatAsAbsent,
                safe,
                ordinary,
            ),
            declared_field(
                FIELD_KEYBINDING_QUIT,
                PATH_KEYBINDING_QUIT,
                KEYBINDING_QUIT_DEFAULT.id(),
                KEYBINDING_QUIT_FINAL.id(),
                FieldNull::TreatAsAbsent,
                safe,
                ordinary,
            ),
        ]);
        fields
    };
    OwnerDeclaration::new(
        CLI_OWNER,
        "frontend.cli",
        "frontend_cli.config.validate",
        SectionAbsent::Defaults,
        SectionNull::Reject,
        PartialSection::FillFieldDefaults,
        UnknownFields::Ignore,
        fields,
    )
}

fn shared_declaration() -> OwnerDeclaration {
    OwnerDeclaration::new(
        SHARED_OWNER,
        "frontend",
        "frontend_shared.config.validate",
        SectionAbsent::Defaults,
        SectionNull::Reject,
        PartialSection::FillFieldDefaults,
        UnknownFields::Ignore,
        vec![
            declared_field(
                FIELD_TOP_STATUS,
                PATH_TOP_STATUS,
                TOP_STATUS_DEFAULT.id(),
                TOP_STATUS_FINAL.id(),
                FieldNull::Reject,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            declared_field(
                FIELD_STATUS,
                PATH_STATUS,
                STATUS_DEFAULT.id(),
                STATUS_FINAL.id(),
                FieldNull::Reject,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            declared_field(
                FIELD_TURN_FOOTER,
                PATH_TURN_FOOTER,
                TURN_FOOTER_DEFAULT.id(),
                TURN_FOOTER_FINAL.id(),
                FieldNull::Reject,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
        ],
    )
}

fn declared_field(
    key: FieldKey,
    path: FieldPath,
    default: FactId,
    final_value: FactId,
    null: FieldNull,
    disclosure: DisclosurePolicy,
    sensitivity: PersistenceSensitivity,
) -> FieldDeclaration {
    FieldDeclaration::new(
        key,
        path,
        final_value,
        Some(default),
        FieldAbsent::DefaultFact,
        null,
        ApplyTiming::Immediate,
        None,
        disclosure,
        sensitivity,
    )
}

fn owner_context(context: &ConfigResolutionContext) -> ConfigResolutionContext {
    ConfigResolutionContext::new(context.home_dir().map(|home| home.to_path_buf()))
}

macro_rules! declare_string_facts {
    ($default_fn:ident, $final_fn:ident, $default_key:ident, $field:ident, $path:literal, $value:expr) => {
        fn $default_fn(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<String> {
            Ok($value)
        }

        fn $final_fn(
            candidate: &Candidate<'_>,
            inputs: &DeclaredInputs<'_>,
        ) -> CoreResult<String> {
            resolve_string(candidate, inputs, &$field, &$default_key, $path)
        }
    };
}

macro_rules! declare_bool_facts {
    ($default_fn:ident, $final_fn:ident, $default_key:ident, $field:ident, $path:literal, $value:expr) => {
        fn $default_fn(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<bool> {
            Ok($value)
        }

        fn $final_fn(
            candidate: &Candidate<'_>,
            inputs: &DeclaredInputs<'_>,
        ) -> CoreResult<bool> {
            resolve_bool(candidate, inputs, &$field, &$default_key, $path)
        }
    };
}

macro_rules! register_fact_pair {
    ($owner:ident, $context:ident, $default:ident, $final:ident, $field:ident, $default_fn:ident, $final_fn:ident) => {
        $owner.register_fact(FactDeclaration::new($default, owner_context($context), [], [], $default_fn))?;
        $owner.register_fact(FactDeclaration::new(
            $final,
            owner_context($context),
            [$field],
            [InputDeclaration::required($default)],
            $final_fn,
        ))?;
    };
}

#[cfg(feature = "tui")]
macro_rules! declare_keybinding_facts {
    ($default_fn:ident, $final_fn:ident, $default_key:ident, $field:ident, $path:literal, $member:ident) => {
        fn $default_fn(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<String> {
            Ok(TuiKeybindings::default().$member)
        }

        fn $final_fn(
            candidate: &Candidate<'_>,
            inputs: &DeclaredInputs<'_>,
        ) -> CoreResult<String> {
            resolve_keybinding(candidate, inputs, &$field, &$default_key, $path)
        }
    };
}

fn default_top_status(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<Vec<String>> {
    protocol_template_default(DEFAULT_TOP_STATUS_TEMPLATE)
}

fn final_top_status(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<Vec<String>> {
    resolve_template(
        candidate,
        inputs,
        &FIELD_TOP_STATUS,
        &TOP_STATUS_DEFAULT,
        "frontend.top_status_bar",
        DEFAULT_TOP_STATUS_TEMPLATE,
    )
}

fn default_status(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<Vec<String>> {
    protocol_template_default(DEFAULT_BOTTOM_STATUS_TEMPLATE)
}

fn final_status(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<Vec<String>> {
    resolve_template(
        candidate,
        inputs,
        &FIELD_STATUS,
        &STATUS_DEFAULT,
        "frontend.status_bar",
        DEFAULT_BOTTOM_STATUS_TEMPLATE,
    )
}

fn default_turn_footer(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<Vec<String>> {
    protocol_template_default(DEFAULT_TURN_FOOTER_TEMPLATE)
}

fn final_turn_footer(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<Vec<String>> {
    resolve_template(
        candidate,
        inputs,
        &FIELD_TURN_FOOTER,
        &TURN_FOOTER_DEFAULT,
        "frontend.turn_footer",
        DEFAULT_TURN_FOOTER_TEMPLATE,
    )
}

fn protocol_template_default(default: &[&str]) -> CoreResult<Vec<String>> {
    status_template_from_raw(None, default)
        .map_err(|_| invalid_field("frontend shared template"))
}

fn resolve_template(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
    field: &FieldKey,
    default_key: &FactKey<Vec<String>>,
    path: &'static str,
    protocol_default: &[&str],
) -> CoreResult<Vec<String>> {
    let default = inputs.get(default_key)?;
    with_raw_field(candidate, field, |raw, _| match raw {
        None => Ok((*default).clone()),
        Some(raw) => status_template_from_raw(Some(raw), protocol_default)
            .map_err(|_| invalid_field(path)),
    })
}

fn default_prompt(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<String> {
    Ok(CliConfig::default().prompt)
}

fn final_prompt(candidate: &Candidate<'_>, inputs: &DeclaredInputs<'_>) -> CoreResult<String> {
    resolve_string(candidate, inputs, &FIELD_PROMPT, &PROMPT_DEFAULT, "frontend.cli.prompt")
}

fn default_history_file(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<Option<PathBuf>> {
    Ok(None)
}

fn final_history_file(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<Option<PathBuf>> {
    let default = inputs.get(&HISTORY_FILE_DEFAULT)?;
    with_raw_field(candidate, &FIELD_HISTORY_FILE, |raw, context| match raw {
        None => Ok((*default).clone()),
        Some(Value::Null) => Ok(None),
        Some(value) => resolve_history_file_value(Some(value), context)
            .map_err(|error| CoreError::Config(error.to_string())),
    })
}

fn default_local_state_dir(
    candidate: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<PathBuf> {
    Ok(match candidate.context().home_dir() {
        Some(root) => root.join("local"),
        None => PathBuf::new(),
    })
}

fn final_local_state_dir(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<PathBuf> {
    let default = inputs.get(&LOCAL_STATE_DIR_DEFAULT)?;
    with_raw_field(candidate, &FIELD_LOCAL_STATE_DIR, |raw, context| match raw {
        None if default.as_os_str().is_empty() => {
            resolve_local_state_dir_value(None, context, None)
                .map_err(|error| CoreError::Config(error.to_string()))
        }
        None => Ok(default.as_ref().clone()),
        Some(value) => resolve_local_state_dir_value(Some(value), context, None)
            .map_err(|error| CoreError::Config(error.to_string())),
    })
}

declare_bool_facts!(
    default_syntax_highlighting,
    final_syntax_highlighting,
    SYNTAX_HIGHLIGHTING_DEFAULT,
    FIELD_SYNTAX_HIGHLIGHTING,
    "frontend.cli.enable_syntax_highlighting",
    CliConfig::default().enable_syntax_highlighting
);
declare_bool_facts!(
    default_mouse_scroll,
    final_mouse_scroll,
    MOUSE_SCROLL_DEFAULT,
    FIELD_MOUSE_SCROLL,
    "frontend.cli.enable_mouse_scroll",
    CliConfig::default().enable_mouse_scroll
);
declare_bool_facts!(
    default_subagent_tree,
    final_subagent_tree,
    SUBAGENT_TREE_DEFAULT,
    FIELD_SUBAGENT_TREE,
    "frontend.cli.show_subagent_tree",
    CliConfig::default().show_subagent_tree
);
declare_bool_facts!(
    default_tool_output,
    final_tool_output,
    TOOL_OUTPUT_DEFAULT,
    FIELD_TOOL_OUTPUT,
    "frontend.cli.show_tool_output",
    CliConfig::default().show_tool_output
);
declare_bool_facts!(
    default_show_thinking,
    final_show_thinking,
    SHOW_THINKING_DEFAULT,
    FIELD_SHOW_THINKING,
    "frontend.cli.show_thinking",
    CliConfig::default().show_thinking
);
declare_string_facts!(
    default_divider_color,
    final_divider_color,
    DIVIDER_COLOR_DEFAULT,
    FIELD_DIVIDER_COLOR,
    "frontend.cli.divider_color",
    CliConfig::default().divider_color
);
fn default_notification_grouping(
    _: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<NotificationGrouping> {
    Ok(NotificationGrouping::default())
}

fn final_notification_grouping(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<NotificationGrouping> {
    let default = inputs.get(&NOTIFICATION_GROUPING_DEFAULT)?;
    with_raw_field(candidate, &FIELD_NOTIFICATION_GROUPING, |raw, _| match raw {
        None => Ok(*default),
        Some(Value::String(value)) => match value.as_str() {
            "global" => Ok(NotificationGrouping::Global),
            "normal" => Ok(NotificationGrouping::Normal),
            "all" => Ok(NotificationGrouping::All),
            "none" => Ok(NotificationGrouping::None),
            _ => Err(invalid_field("frontend.cli.notification_grouping")),
        },
        Some(_) => Err(invalid_field("frontend.cli.notification_grouping")),
    })
}

fn default_tool_result_mode(
    _: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<ToolResultMode> {
    Ok(ToolResultMode::default())
}

fn final_tool_result_mode(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<ToolResultMode> {
    let default = inputs.get(&TOOL_RESULT_MODE_DEFAULT)?;
    with_raw_field(candidate, &FIELD_TOOL_RESULT_MODE, |raw, _| match raw {
        None => Ok(*default),
        Some(Value::String(value)) => ToolResultMode::parse(value)
            .ok_or_else(|| invalid_field("frontend.cli.tool_result_mode")),
        Some(_) => Err(invalid_field("frontend.cli.tool_result_mode")),
    })
}

fn default_hidden_notifications(
    _: &Candidate<'_>,
    _: &DeclaredInputs<'_>,
) -> CoreResult<Vec<String>> {
    Ok(CliConfig::default().hidden_notifications)
}
fn final_hidden_notifications(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<Vec<String>> {
    let default = inputs.get(&HIDDEN_NOTIFICATIONS_DEFAULT)?;
    with_raw_field(candidate, &FIELD_HIDDEN_NOTIFICATIONS, |raw, _| match raw {
        None => Ok((*default).clone()),
        Some(Value::Array(values)) => values
            .iter()
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| invalid_field("frontend.cli.hidden_notifications"))
            })
            .collect(),
        Some(_) => Err(invalid_field("frontend.cli.hidden_notifications")),
    })
}


#[cfg(feature = "tui")]
fn default_keybinding_submit(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<String> {
    Ok(TuiKeybindings::default().submit)
}

#[cfg(feature = "tui")]
fn final_keybinding_submit(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<String> {
    resolve_keybinding(
        candidate,
        inputs,
        &FIELD_KEYBINDING_SUBMIT,
        &KEYBINDING_SUBMIT_DEFAULT,
        "frontend.cli.keybindings.submit",
    )
}

#[cfg(feature = "tui")]
fn default_keybinding_newline(
    _: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<String> {
    let submit = inputs.get(&KEYBINDING_SUBMIT_FINAL)?;
    Ok(crate::keys::default_newline_for_submit(&submit).to_string())
}

#[cfg(feature = "tui")]
fn final_keybinding_newline(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
) -> CoreResult<String> {
    resolve_keybinding(
        candidate,
        inputs,
        &FIELD_KEYBINDING_NEWLINE,
        &KEYBINDING_NEWLINE_DEFAULT,
        "frontend.cli.keybindings.newline",
    )
}

#[cfg(feature = "tui")]
declare_keybinding_facts!(
    default_keybinding_clear_input,
    final_keybinding_clear_input,
    KEYBINDING_CLEAR_INPUT_DEFAULT,
    FIELD_KEYBINDING_CLEAR_INPUT,
    "frontend.cli.keybindings.clear_input",
    clear_input
);
#[cfg(feature = "tui")]
declare_keybinding_facts!(
    default_keybinding_cancel_turn,
    final_keybinding_cancel_turn,
    KEYBINDING_CANCEL_TURN_DEFAULT,
    FIELD_KEYBINDING_CANCEL_TURN,
    "frontend.cli.keybindings.cancel_turn",
    cancel_turn
);
#[cfg(feature = "tui")]
declare_keybinding_facts!(
    default_keybinding_pop_injection,
    final_keybinding_pop_injection,
    KEYBINDING_POP_INJECTION_DEFAULT,
    FIELD_KEYBINDING_POP_INJECTION,
    "frontend.cli.keybindings.pop_injection",
    pop_injection
);
#[cfg(feature = "tui")]
declare_keybinding_facts!(
    default_keybinding_next_session,
    final_keybinding_next_session,
    KEYBINDING_NEXT_SESSION_DEFAULT,
    FIELD_KEYBINDING_NEXT_SESSION,
    "frontend.cli.keybindings.next_session",
    next_session
);
#[cfg(feature = "tui")]
declare_keybinding_facts!(
    default_keybinding_scroll_up,
    final_keybinding_scroll_up,
    KEYBINDING_SCROLL_UP_DEFAULT,
    FIELD_KEYBINDING_SCROLL_UP,
    "frontend.cli.keybindings.scroll_up",
    scroll_up
);
#[cfg(feature = "tui")]
declare_keybinding_facts!(
    default_keybinding_scroll_down,
    final_keybinding_scroll_down,
    KEYBINDING_SCROLL_DOWN_DEFAULT,
    FIELD_KEYBINDING_SCROLL_DOWN,
    "frontend.cli.keybindings.scroll_down",
    scroll_down
);
#[cfg(feature = "tui")]
declare_keybinding_facts!(
    default_keybinding_quit,
    final_keybinding_quit,
    KEYBINDING_QUIT_DEFAULT,
    FIELD_KEYBINDING_QUIT,
    "frontend.cli.keybindings.quit",
    quit
);

macro_rules! register_string_or_bool_pair {
    ($owner:ident, $context:ident, $default:ident, $final:ident, $field:ident, $default_fn:ident, $final_fn:ident) => {
        register_fact_pair!(
            $owner,
            $context,
            $default,
            $final,
            $field,
            $default_fn,
            $final_fn
        );
    };
}

fn register_shared_facts(
    owner: &OwnerRegistration,
    context: &ConfigResolutionContext,
) -> CoreResult<()> {
    owner.register_fact(FactDeclaration::new(
        TOP_STATUS_DEFAULT,
        owner_context(context),
        [],
        [],
        default_top_status,
    ))?;
    owner.register_fact(FactDeclaration::new(
        TOP_STATUS_FINAL,
        owner_context(context),
        [FIELD_TOP_STATUS],
        [InputDeclaration::required(TOP_STATUS_DEFAULT)],
        final_top_status,
    ))?;
    owner.register_fact(FactDeclaration::new(
        STATUS_DEFAULT,
        owner_context(context),
        [],
        [],
        default_status,
    ))?;
    owner.register_fact(FactDeclaration::new(
        STATUS_FINAL,
        owner_context(context),
        [FIELD_STATUS],
        [InputDeclaration::required(STATUS_DEFAULT)],
        final_status,
    ))?;
    owner.register_fact(FactDeclaration::new(
        TURN_FOOTER_DEFAULT,
        owner_context(context),
        [],
        [],
        default_turn_footer,
    ))?;
    owner.register_fact(FactDeclaration::new(
        TURN_FOOTER_FINAL,
        owner_context(context),
        [FIELD_TURN_FOOTER],
        [InputDeclaration::required(TURN_FOOTER_DEFAULT)],
        final_turn_footer,
    ))?;
    Ok(())
}

fn register_cli_facts(
    owner: &OwnerRegistration,
    context: &ConfigResolutionContext,
    default_context: &ConfigResolutionContext,
) -> CoreResult<()> {
    register_fact_pair!(owner, context, PROMPT_DEFAULT, PROMPT_FINAL, FIELD_PROMPT, default_prompt, final_prompt);
    register_fact_pair!(
        owner,
        context,
        HIDDEN_NOTIFICATIONS_DEFAULT,
        HIDDEN_NOTIFICATIONS_FINAL,
        FIELD_HIDDEN_NOTIFICATIONS,
        default_hidden_notifications,
        final_hidden_notifications
    );

    owner.register_fact(FactDeclaration::new(
        HISTORY_FILE_DEFAULT,
        owner_context(context),
        [],
        [],
        default_history_file,
    ))?;
    owner.register_fact(FactDeclaration::new(
        HISTORY_FILE_FINAL,
        owner_context(context),
        [FIELD_HISTORY_FILE],
        [InputDeclaration::required(HISTORY_FILE_DEFAULT)],
        final_history_file,
    ))?;
    owner.register_fact(FactDeclaration::new(
        LOCAL_STATE_DIR_DEFAULT,
        owner_context(default_context),
        [],
        [],
        default_local_state_dir,
    ))?;
    owner.register_fact(FactDeclaration::new(
        LOCAL_STATE_DIR_FINAL,
        owner_context(context),
        [FIELD_LOCAL_STATE_DIR],
        [InputDeclaration::required(LOCAL_STATE_DIR_DEFAULT)],
        final_local_state_dir,
    ))?;
    register_string_or_bool_pair!(
        owner,
        context,
        SYNTAX_HIGHLIGHTING_DEFAULT,
        SYNTAX_HIGHLIGHTING_FINAL,
        FIELD_SYNTAX_HIGHLIGHTING,
        default_syntax_highlighting,
        final_syntax_highlighting
    );
    register_string_or_bool_pair!(
        owner,
        context,
        MOUSE_SCROLL_DEFAULT,
        MOUSE_SCROLL_FINAL,
        FIELD_MOUSE_SCROLL,
        default_mouse_scroll,
        final_mouse_scroll
    );
    register_string_or_bool_pair!(
        owner,
        context,
        SUBAGENT_TREE_DEFAULT,
        SUBAGENT_TREE_FINAL,
        FIELD_SUBAGENT_TREE,
        default_subagent_tree,
        final_subagent_tree
    );
    register_string_or_bool_pair!(
        owner,
        context,
        TOOL_OUTPUT_DEFAULT,
        TOOL_OUTPUT_FINAL,
        FIELD_TOOL_OUTPUT,
        default_tool_output,
        final_tool_output
    );
    register_fact_pair!(
        owner,
        context,
        TOOL_RESULT_MODE_DEFAULT,
        TOOL_RESULT_MODE_FINAL,
        FIELD_TOOL_RESULT_MODE,
        default_tool_result_mode,
        final_tool_result_mode
    );
    register_string_or_bool_pair!(
        owner,
        context,
        SHOW_THINKING_DEFAULT,
        SHOW_THINKING_FINAL,
        FIELD_SHOW_THINKING,
        default_show_thinking,
        final_show_thinking
    );
    register_string_or_bool_pair!(
        owner,
        context,
        DIVIDER_COLOR_DEFAULT,
        DIVIDER_COLOR_FINAL,
        FIELD_DIVIDER_COLOR,
        default_divider_color,
        final_divider_color
    );
    register_fact_pair!(
        owner,
        context,
        NOTIFICATION_GROUPING_DEFAULT,
        NOTIFICATION_GROUPING_FINAL,
        FIELD_NOTIFICATION_GROUPING,
        default_notification_grouping,
        final_notification_grouping
    );

    #[cfg(feature = "tui")]
    {
        register_fact_pair!(
            owner,
            context,
            KEYBINDING_SUBMIT_DEFAULT,
            KEYBINDING_SUBMIT_FINAL,
            FIELD_KEYBINDING_SUBMIT,
            default_keybinding_submit,
            final_keybinding_submit
        );
        owner.register_fact(FactDeclaration::new(
            KEYBINDING_NEWLINE_DEFAULT,
            owner_context(context),
            [],
            [InputDeclaration::required(KEYBINDING_SUBMIT_FINAL)],
            default_keybinding_newline,
        ))?;
        owner.register_fact(FactDeclaration::new(
            KEYBINDING_NEWLINE_FINAL,
            owner_context(context),
            [FIELD_KEYBINDING_NEWLINE],
            [InputDeclaration::required(KEYBINDING_NEWLINE_DEFAULT)],
            final_keybinding_newline,
        ))?;
        register_fact_pair!(
            owner,
            context,
            KEYBINDING_CLEAR_INPUT_DEFAULT,
            KEYBINDING_CLEAR_INPUT_FINAL,
            FIELD_KEYBINDING_CLEAR_INPUT,
            default_keybinding_clear_input,
            final_keybinding_clear_input
        );
        register_fact_pair!(
            owner,
            context,
            KEYBINDING_CANCEL_TURN_DEFAULT,
            KEYBINDING_CANCEL_TURN_FINAL,
            FIELD_KEYBINDING_CANCEL_TURN,
            default_keybinding_cancel_turn,
            final_keybinding_cancel_turn
        );
        register_fact_pair!(
            owner,
            context,
            KEYBINDING_POP_INJECTION_DEFAULT,
            KEYBINDING_POP_INJECTION_FINAL,
            FIELD_KEYBINDING_POP_INJECTION,
            default_keybinding_pop_injection,
            final_keybinding_pop_injection
        );
        register_fact_pair!(
            owner,
            context,
            KEYBINDING_NEXT_SESSION_DEFAULT,
            KEYBINDING_NEXT_SESSION_FINAL,
            FIELD_KEYBINDING_NEXT_SESSION,
            default_keybinding_next_session,
            final_keybinding_next_session
        );
        register_fact_pair!(
            owner,
            context,
            KEYBINDING_SCROLL_UP_DEFAULT,
            KEYBINDING_SCROLL_UP_FINAL,
            FIELD_KEYBINDING_SCROLL_UP,
            default_keybinding_scroll_up,
            final_keybinding_scroll_up
        );
        register_fact_pair!(
            owner,
            context,
            KEYBINDING_SCROLL_DOWN_DEFAULT,
            KEYBINDING_SCROLL_DOWN_FINAL,
            FIELD_KEYBINDING_SCROLL_DOWN,
            default_keybinding_scroll_down,
            final_keybinding_scroll_down
        );
        register_fact_pair!(
            owner,
            context,
            KEYBINDING_QUIT_DEFAULT,
            KEYBINDING_QUIT_FINAL,
            FIELD_KEYBINDING_QUIT,
            default_keybinding_quit,
            final_keybinding_quit
        );
    }
    Ok(())
}

macro_rules! register_presentation {
    ($owner:ident, $key:ident, $description:literal, $syntax:expr, $default:ident, $final:ident, $field:ident) => {
        $owner.register_presentation(
            PresentationDeclaration::new(
                $key,
                $description,
                [$default.id(), $final.id()],
                [$field],
            )
            .with_syntax($syntax),
        )?;
    };
}

fn register_shared_presentations(owner: &OwnerRegistration) -> CoreResult<()> {
    register_presentation!(
        owner,
        TOP_STATUS_PRESENTATION,
        "configure TUI top status-bar template items",
        InputSyntax::StringArray,
        TOP_STATUS_DEFAULT,
        TOP_STATUS_FINAL,
        FIELD_TOP_STATUS
    );
    register_presentation!(
        owner,
        STATUS_PRESENTATION,
        "configure TUI bottom status-bar template items",
        InputSyntax::StringArray,
        STATUS_DEFAULT,
        STATUS_FINAL,
        FIELD_STATUS
    );
    register_presentation!(
        owner,
        TURN_FOOTER_PRESENTATION,
        "configure TUI per-turn reply footer template items",
        InputSyntax::StringArray,
        TURN_FOOTER_DEFAULT,
        TURN_FOOTER_FINAL,
        FIELD_TURN_FOOTER
    );
    Ok(())
}

fn register_cli_presentations(owner: &OwnerRegistration) -> CoreResult<()> {
    register_presentation!(
        owner,
        HIDDEN_NOTIFICATIONS_PRESENTATION,
        "hide matching global operation messages from the TUI by kind",
        NOTIFICATION_PATTERNS_SYNTAX,
        HIDDEN_NOTIFICATIONS_DEFAULT,
        HIDDEN_NOTIFICATIONS_FINAL,
        FIELD_HIDDEN_NOTIFICATIONS
    );
    register_presentation!(
        owner,
        NOTIFICATION_GROUPING_PRESENTATION,
        "group adjacent TUI notifications by global, normal, all, or none category",
        InputSyntax::Enum(&["global", "normal", "all", "none"]),
        NOTIFICATION_GROUPING_DEFAULT,
        NOTIFICATION_GROUPING_FINAL,
        FIELD_NOTIFICATION_GROUPING
    );
    register_presentation!(
        owner,
        PROMPT_PRESENTATION,
        "format the CLI input prompt",
        InputSyntax::String,
        PROMPT_DEFAULT,
        PROMPT_FINAL,
        FIELD_PROMPT
    );
    register_presentation!(
        owner,
        SYNTAX_HIGHLIGHTING_PRESENTATION,
        "highlight fenced code in the TUI",
        InputSyntax::Bool,
        SYNTAX_HIGHLIGHTING_DEFAULT,
        SYNTAX_HIGHLIGHTING_FINAL,
        FIELD_SYNTAX_HIGHLIGHTING
    );
    register_presentation!(
        owner,
        MOUSE_SCROLL_PRESENTATION,
        "enable mouse-wheel scrolling",
        InputSyntax::Bool,
        MOUSE_SCROLL_DEFAULT,
        MOUSE_SCROLL_FINAL,
        FIELD_MOUSE_SCROLL
    );
    register_presentation!(
        owner,
        SUBAGENT_TREE_PRESENTATION,
        "show subagent notices for the focused session",
        InputSyntax::Bool,
        SUBAGENT_TREE_DEFAULT,
        SUBAGENT_TREE_FINAL,
        FIELD_SUBAGENT_TREE
    );
    register_presentation!(
        owner,
        TOOL_OUTPUT_PRESENTATION,
        "show tool activity and output",
        InputSyntax::Bool,
        TOOL_OUTPUT_DEFAULT,
        TOOL_OUTPUT_FINAL,
        FIELD_TOOL_OUTPUT
    );
    register_presentation!(
        owner,
        TOOL_RESULT_MODE_PRESENTATION,
        "choose how much tool result detail the TUI shows",
        InputSyntax::Enum(&["hidden", "brief", "full"]),
        TOOL_RESULT_MODE_DEFAULT,
        TOOL_RESULT_MODE_FINAL,
        FIELD_TOOL_RESULT_MODE
    );
    register_presentation!(
        owner,
        SHOW_THINKING_PRESENTATION,
        "display provider thinking text in the TUI",
        InputSyntax::Bool,
        SHOW_THINKING_DEFAULT,
        SHOW_THINKING_FINAL,
        FIELD_SHOW_THINKING
    );
    register_presentation!(
        owner,
        DIVIDER_COLOR_PRESENTATION,
        "set the TUI status-bar divider color",
        COLOR_SYNTAX,
        DIVIDER_COLOR_DEFAULT,
        DIVIDER_COLOR_FINAL,
        FIELD_DIVIDER_COLOR
    );
    register_presentation!(
        owner,
        HISTORY_FILE_PRESENTATION,
        "set the file used to persist CLI input history",
        PATH_SYNTAX,
        HISTORY_FILE_DEFAULT,
        HISTORY_FILE_FINAL,
        FIELD_HISTORY_FILE
    );
    register_presentation!(
        owner,
        LOCAL_STATE_DIR_PRESENTATION,
        "set the directory for frontend-local CLI state",
        PATH_SYNTAX,
        LOCAL_STATE_DIR_DEFAULT,
        LOCAL_STATE_DIR_FINAL,
        FIELD_LOCAL_STATE_DIR
    );
    #[cfg(feature = "tui")]
    {
        register_presentation!(
            owner,
            KEYBINDING_SUBMIT_PRESENTATION,
            "submit the current input",
            KEY_CHORD_SYNTAX,
            KEYBINDING_SUBMIT_DEFAULT,
            KEYBINDING_SUBMIT_FINAL,
            FIELD_KEYBINDING_SUBMIT
        );
        register_presentation!(
            owner,
            KEYBINDING_NEWLINE_PRESENTATION,
            "insert a newline in the prompt",
            KEY_CHORD_SYNTAX,
            KEYBINDING_NEWLINE_DEFAULT,
            KEYBINDING_NEWLINE_FINAL,
            FIELD_KEYBINDING_NEWLINE
        );
        register_presentation!(
            owner,
            KEYBINDING_CLEAR_INPUT_PRESENTATION,
            "clear a non-empty draft input",
            KEY_CHORD_SYNTAX,
            KEYBINDING_CLEAR_INPUT_DEFAULT,
            KEYBINDING_CLEAR_INPUT_FINAL,
            FIELD_KEYBINDING_CLEAR_INPUT
        );
        register_presentation!(
            owner,
            KEYBINDING_CANCEL_TURN_PRESENTATION,
            "cancel the focused session's active turn",
            KEY_CHORD_SYNTAX,
            KEYBINDING_CANCEL_TURN_DEFAULT,
            KEYBINDING_CANCEL_TURN_FINAL,
            FIELD_KEYBINDING_CANCEL_TURN
        );
        register_presentation!(
            owner,
            KEYBINDING_POP_INJECTION_PRESENTATION,
            "restore the latest pending user message into an empty draft",
            KEY_CHORD_SYNTAX,
            KEYBINDING_POP_INJECTION_DEFAULT,
            KEYBINDING_POP_INJECTION_FINAL,
            FIELD_KEYBINDING_POP_INJECTION
        );
        register_presentation!(
            owner,
            KEYBINDING_NEXT_SESSION_PRESENTATION,
            "focus the next session",
            KEY_CHORD_SYNTAX,
            KEYBINDING_NEXT_SESSION_DEFAULT,
            KEYBINDING_NEXT_SESSION_FINAL,
            FIELD_KEYBINDING_NEXT_SESSION
        );
        register_presentation!(
            owner,
            KEYBINDING_SCROLL_UP_PRESENTATION,
            "page the visible scrolling surface up",
            KEY_CHORD_SYNTAX,
            KEYBINDING_SCROLL_UP_DEFAULT,
            KEYBINDING_SCROLL_UP_FINAL,
            FIELD_KEYBINDING_SCROLL_UP
        );
        register_presentation!(
            owner,
            KEYBINDING_SCROLL_DOWN_PRESENTATION,
            "page the visible scrolling surface down",
            KEY_CHORD_SYNTAX,
            KEYBINDING_SCROLL_DOWN_DEFAULT,
            KEYBINDING_SCROLL_DOWN_FINAL,
            FIELD_KEYBINDING_SCROLL_DOWN
        );
        register_presentation!(
            owner,
            KEYBINDING_QUIT_PRESENTATION,
            "request a graceful TUI exit",
            KEY_CHORD_SYNTAX,
            KEYBINDING_QUIT_DEFAULT,
            KEYBINDING_QUIT_FINAL,
            FIELD_KEYBINDING_QUIT
        );
    }
    Ok(())
}


fn resolve_string(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
    field: &FieldKey,
    default_key: &FactKey<String>,
    path: &'static str,
) -> CoreResult<String> {
    let default = inputs.get(default_key)?;
    with_raw_field(candidate, field, |raw, _| match raw {
        None => Ok((*default).clone()),
        Some(Value::String(value)) => Ok(value.clone()),
        Some(_) => Err(invalid_field(path)),
    })
}

fn resolve_bool(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
    field: &FieldKey,
    default_key: &FactKey<bool>,
    path: &'static str,
) -> CoreResult<bool> {
    let default = inputs.get(default_key)?;
    with_raw_field(candidate, field, |raw, _| match raw {
        None => Ok(*default),
        Some(Value::Bool(value)) => Ok(*value),
        Some(_) => Err(invalid_field(path)),
    })
}

#[cfg(feature = "tui")]
fn resolve_keybinding(
    candidate: &Candidate<'_>,
    inputs: &DeclaredInputs<'_>,
    field: &FieldKey,
    default_key: &FactKey<String>,
    path: &'static str,
) -> CoreResult<String> {
    let default = inputs.get(default_key)?;
    with_raw_field(candidate, field, |raw, _| match raw {
        None | Some(Value::Null) => Ok((*default).clone()),
        Some(Value::String(value)) => Ok(value.clone()),
        Some(_) => Err(invalid_field(path)),
    })
}

fn with_raw_field<T>(
    candidate: &Candidate<'_>,
    field: &FieldKey,
    read: impl FnOnce(Option<&Value>, &ConfigResolutionContext) -> CoreResult<T>,
) -> CoreResult<T> {
    let context = candidate.context();
    candidate.with_raw_field(field, |document, path| {
        read(value_at_path(document, path), context)
    })
}

fn value_at_path<'a>(document: &'a ConfigDocument, path: &FieldPath) -> Option<&'a Value> {
    let mut segments = path.segments().iter();
    let mut value = document.get(*segments.next()?)?;
    for segment in segments {
        value = value.as_object()?.get(*segment)?;
    }
    Some(value)
}

fn invalid_field(path: &'static str) -> CoreError {
    CoreError::Config(format!("invalid '{path}' configuration value"))
}

fn register_presentation_row<T: Send + Sync + 'static>(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
    key: PresentationKey,
    default: &FactKey<T>,
    final_value: &FactKey<T>,
    path: FieldPath,
    project: fn(&T) -> SafeDisplayValue,
) -> CoreResult<()> {
    if payload.is_default_only() {
        let Some(default_value) = payload.evaluation(owner, &key, default)? else {
            return Ok(());
        };
        return payload.push(
            owner,
            PresentationRow::default_only(key, Some(project(default_value.as_ref()))),
        );
    }
    let Some(default_value) = payload.evaluation(owner, &key, default)? else {
        return Ok(());
    };
    let Some(final_value) = payload.evaluation(owner, &key, final_value)? else {
        return Ok(());
    };
    let field_closure = payload.request().metadata.field_closure();
    if !field_closure
        .iter()
        .any(|field| field.path().segments() == path.segments())
    {
        return Ok(());
    }
    let Disclosure::Known(source) = complete_source_flags(payload) else {
        return Ok(());
    };
    payload.push(
        owner,
        PresentationRow::new(
            key,
            Disclosure::Known(Some(project(default_value.as_ref()))),
            Disclosure::Known(project(final_value.as_ref())),
            Disclosure::Known(ApplyTiming::Immediate),
            Disclosure::Known(source),
        ),
    )
}

fn render_notification_grouping(value: &NotificationGrouping) -> SafeDisplayValue {
    SafeDisplayValue::string(match value {
        NotificationGrouping::Global => "global",
        NotificationGrouping::Normal => "normal",
        NotificationGrouping::All => "all",
        NotificationGrouping::None => "none",
    })
}

fn render_tool_result_mode(value: &ToolResultMode) -> SafeDisplayValue {
    SafeDisplayValue::string(value.as_str())
}

fn render_string(value: &String) -> SafeDisplayValue {
    SafeDisplayValue::string(value.clone())
}
fn render_bool(value: &bool) -> SafeDisplayValue {
    SafeDisplayValue::boolean(*value)
}
fn render_path(value: &PathBuf) -> SafeDisplayValue {
    SafeDisplayValue::string(value.to_string_lossy().into_owned())
}
fn render_optional_path(value: &Option<PathBuf>) -> SafeDisplayValue {
    value
        .as_ref()
        .map(render_path)
        .unwrap_or_else(SafeDisplayValue::absent)
}

fn render_string_array(value: &Vec<String>) -> SafeDisplayValue {
    SafeDisplayValue::array(
        value
            .iter()
            .map(|item| SafeDisplayValue::string(item.clone()))
            .collect(),
    )
}

fn complete_source_flags(payload: &ConfigPresentationPayload) -> Disclosure<SourceFlags> {
    let mut combined = SourceFlags::default();
    for field in payload.request().metadata.field_closure() {
        let Disclosure::Known(source) = payload.evidence().source(field) else {
            return Disclosure::Withheld;
        };
        combined.built_in_default |= source.built_in_default;
        combined.preset_default |= source.preset_default;
        combined.file |= source.file;
        combined.preset_override |= source.preset_override;
        combined.environment_override |= source.environment_override;
        combined.extension_override |= source.extension_override;
        combined.temporary_overlay |= source.temporary_overlay;
        combined.session_override |= source.session_override;
        combined.agent_override |= source.agent_override;
    }
    Disclosure::Known(combined)
}

fn present_shared_config(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
) -> CoreResult<()> {
    let key = *payload.request().metadata.key();
    if key == TOP_STATUS_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &TOP_STATUS_DEFAULT,
            &TOP_STATUS_FINAL,
            PATH_TOP_STATUS,
            render_string_array,
        )?;
    } else if key == STATUS_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &STATUS_DEFAULT,
            &STATUS_FINAL,
            PATH_STATUS,
            render_string_array,
        )?;
    } else if key == TURN_FOOTER_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &TURN_FOOTER_DEFAULT,
            &TURN_FOOTER_FINAL,
            PATH_TURN_FOOTER,
            render_string_array,
        )?;
    }
    Ok(())
}

fn present_cli_config(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
) -> CoreResult<()> {
    let key = *payload.request().metadata.key();
    if key == PROMPT_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &PROMPT_DEFAULT,
            &PROMPT_FINAL,
            PATH_PROMPT,
            render_string,
        )?;
    } else if key == SYNTAX_HIGHLIGHTING_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &SYNTAX_HIGHLIGHTING_DEFAULT,
            &SYNTAX_HIGHLIGHTING_FINAL,
            PATH_SYNTAX_HIGHLIGHTING,
            render_bool,
        )?;
    } else if key == MOUSE_SCROLL_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &MOUSE_SCROLL_DEFAULT,
            &MOUSE_SCROLL_FINAL,
            PATH_MOUSE_SCROLL,
            render_bool,
        )?;
    } else if key == SUBAGENT_TREE_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &SUBAGENT_TREE_DEFAULT,
            &SUBAGENT_TREE_FINAL,
            PATH_SUBAGENT_TREE,
            render_bool,
        )?;
    } else if key == TOOL_OUTPUT_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &TOOL_OUTPUT_DEFAULT,
            &TOOL_OUTPUT_FINAL,
            PATH_TOOL_OUTPUT,
            render_bool,
        )?;
    } else if key == TOOL_RESULT_MODE_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &TOOL_RESULT_MODE_DEFAULT,
            &TOOL_RESULT_MODE_FINAL,
            PATH_TOOL_RESULT_MODE,
            render_tool_result_mode,
        )?;
    } else if key == SHOW_THINKING_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &SHOW_THINKING_DEFAULT,
            &SHOW_THINKING_FINAL,
            PATH_SHOW_THINKING,
            render_bool,
        )?;
    } else if key == NOTIFICATION_GROUPING_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &NOTIFICATION_GROUPING_DEFAULT,
            &NOTIFICATION_GROUPING_FINAL,
            PATH_NOTIFICATION_GROUPING,
            render_notification_grouping,
        )?;
    } else if key == HIDDEN_NOTIFICATIONS_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &HIDDEN_NOTIFICATIONS_DEFAULT,
            &HIDDEN_NOTIFICATIONS_FINAL,
            PATH_HIDDEN_NOTIFICATIONS,
            render_string_array,
        )?;
    } else if key == DIVIDER_COLOR_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &DIVIDER_COLOR_DEFAULT,
            &DIVIDER_COLOR_FINAL,
            PATH_DIVIDER_COLOR,
            render_string,
        )?;
    } else if key == HISTORY_FILE_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &HISTORY_FILE_DEFAULT,
            &HISTORY_FILE_FINAL,
            PATH_HISTORY_FILE,
            render_optional_path,
        )?;
    } else if key == LOCAL_STATE_DIR_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &LOCAL_STATE_DIR_DEFAULT,
            &LOCAL_STATE_DIR_FINAL,
            PATH_LOCAL_STATE_DIR,
            render_path,
        )?;
    } else {
        #[cfg(feature = "tui")]
        present_keybindings(payload, owner, key)?;
    }
    Ok(())
}

#[cfg(feature = "tui")]
fn present_keybindings(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
    key: PresentationKey,
) -> CoreResult<()> {
    if key == KEYBINDING_SUBMIT_PRESENTATION {
        register_presentation_row(payload, owner, key, &KEYBINDING_SUBMIT_DEFAULT, &KEYBINDING_SUBMIT_FINAL, PATH_KEYBINDING_SUBMIT, render_string)?;
    } else if key == KEYBINDING_NEWLINE_PRESENTATION {
        register_presentation_row(payload, owner, key, &KEYBINDING_NEWLINE_DEFAULT, &KEYBINDING_NEWLINE_FINAL, PATH_KEYBINDING_NEWLINE, render_string)?;
    } else if key == KEYBINDING_CLEAR_INPUT_PRESENTATION {
        register_presentation_row(payload, owner, key, &KEYBINDING_CLEAR_INPUT_DEFAULT, &KEYBINDING_CLEAR_INPUT_FINAL, PATH_KEYBINDING_CLEAR_INPUT, render_string)?;
    } else if key == KEYBINDING_CANCEL_TURN_PRESENTATION {
        register_presentation_row(payload, owner, key, &KEYBINDING_CANCEL_TURN_DEFAULT, &KEYBINDING_CANCEL_TURN_FINAL, PATH_KEYBINDING_CANCEL_TURN, render_string)?;
    } else if key == KEYBINDING_POP_INJECTION_PRESENTATION {
        register_presentation_row(payload, owner, key, &KEYBINDING_POP_INJECTION_DEFAULT, &KEYBINDING_POP_INJECTION_FINAL, PATH_KEYBINDING_POP_INJECTION, render_string)?;
    } else if key == KEYBINDING_NEXT_SESSION_PRESENTATION {
        register_presentation_row(payload, owner, key, &KEYBINDING_NEXT_SESSION_DEFAULT, &KEYBINDING_NEXT_SESSION_FINAL, PATH_KEYBINDING_NEXT_SESSION, render_string)?;
    } else if key == KEYBINDING_SCROLL_UP_PRESENTATION {
        register_presentation_row(payload, owner, key, &KEYBINDING_SCROLL_UP_DEFAULT, &KEYBINDING_SCROLL_UP_FINAL, PATH_KEYBINDING_SCROLL_UP, render_string)?;
    } else if key == KEYBINDING_SCROLL_DOWN_PRESENTATION {
        register_presentation_row(payload, owner, key, &KEYBINDING_SCROLL_DOWN_DEFAULT, &KEYBINDING_SCROLL_DOWN_FINAL, PATH_KEYBINDING_SCROLL_DOWN, render_string)?;
    } else if key == KEYBINDING_QUIT_PRESENTATION {
        register_presentation_row(payload, owner, key, &KEYBINDING_QUIT_DEFAULT, &KEYBINDING_QUIT_FINAL, PATH_KEYBINDING_QUIT, render_string)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_config_contract::{
        EvidenceSet, FieldSourceEvidence, PendingObservation, PresentationBatch,
        PresentationEvidence, PresentationInput, PresentationRequest, PresentationView,
        SourceFlags,
    };
    use serde_json::json;

    fn test_context() -> ConfigResolutionContext {
        ConfigResolutionContext::new(Some(PathBuf::from("/home/cli-bindings-test")))
    }

    fn scope_with_frontend(frontend: Value) -> Scope {
        let mut document = ConfigDocument::new();
        document.insert("frontend".to_string(), frontend);
        Scope::new_root(document)
    }

    // CQC-API-02: all public presentations expose static input syntax.
    #[test]
    fn frontend_presentations_declare_input_syntax() {
        let scope = Scope::new_root(ConfigDocument::new());
        let bindings = CliBindings::register(&scope, &test_context()).expect("register CLI bindings");
        let graph = bindings.verify().expect("verify CLI bindings");
        let metadata: Vec<_> = graph.presentation_metadata_iter().collect();
        assert!(metadata.iter().all(|item| item.syntax().is_some()));
        let find = |name: &str| metadata.iter().find(|item| item.key().name() == name).unwrap();
        assert_eq!(find("frontend.cli.hidden_notifications").syntax(), Some(NOTIFICATION_PATTERNS_SYNTAX));
        assert_eq!(find("frontend.cli.history_file").syntax(), Some(PATH_SYNTAX));
        #[cfg(feature = "tui")]
        assert_eq!(find("frontend.cli.keybindings.submit").syntax(), Some(KEY_CHORD_SYNTAX));
        #[cfg(not(feature = "tui"))]
        assert!(metadata.iter().all(|item| !item.key().name().starts_with("frontend.cli.keybindings.")));
    }

    #[cfg(feature = "tui")]
    #[test]
    fn keybinding_newline_defaults_follow_candidate_submit_including_null() {
        let owner_scope = Scope::new_root(ConfigDocument::new());
        let bindings = CliBindings::register(&owner_scope, &test_context())
            .expect("CLI bindings register");
        let enter_submit = scope_with_frontend(json!({
            "cli": { "keybindings": { "submit": "enter" } }
        }));
        let other_submit = scope_with_frontend(json!({
            "cli": { "keybindings": { "submit": "ctrl+enter", "newline": null } }
        }));

        assert_eq!(enter_submit.config().version(), other_submit.config().version());
        let enter = bindings
            .resolve(enter_submit.config())
            .expect("enter candidate resolves");
        let other = bindings
            .resolve(other_submit.config())
            .expect("alternate candidate resolves");

        assert_eq!(enter.cli.keybindings.submit, "enter");
        assert_eq!(enter.cli.keybindings.newline, "shift+enter");
        assert_eq!(other.cli.keybindings.submit, "ctrl+enter");
        assert_eq!(other.cli.keybindings.newline, "enter");
    }

    #[cfg(feature = "tui")]
    #[tokio::test]
    async fn pinned_presentation_recomputes_keybinding_defaults_for_same_version_candidates() {
        let owner_scope = Scope::new_root(ConfigDocument::new());
        let bindings = CliBindings::register(&owner_scope, &test_context())
            .expect("CLI bindings register");
        let graph = bindings.verify().expect("owner graph verifies");
        let metadata = graph
            .presentation_metadata_iter()
            .find(|metadata| metadata.key() == &KEYBINDING_NEWLINE_PRESENTATION)
            .expect("newline presentation is registered")
            .clone();
        assert_eq!(metadata.description(), "insert a newline in the prompt");
        let enter_submit = scope_with_frontend(json!({
            "cli": { "keybindings": { "submit": "enter", "newline": null } }
        }))
        .config();
        let other_submit = scope_with_frontend(json!({
            "cli": { "keybindings": { "submit": "ctrl+enter", "newline": null } }
        }))
        .config();

        assert_eq!(enter_submit.version(), other_submit.version());
        assert_eq!(
            pinned_newline_value(&owner_scope, &graph, &metadata, enter_submit).await,
            "\"shift+enter\""
        );
        assert_eq!(
            pinned_newline_value(&owner_scope, &graph, &metadata, other_submit).await,
            "\"enter\""
        );
    }

    #[cfg(feature = "tui")]
    async fn pinned_newline_value(
        scope: &Scope,
        graph: &BindingGraph,
        metadata: &rcode_config_contract::PresentationMetadata,
        snapshot: Arc<ConfigSnapshot>,
    ) -> String {
        let field_sources = metadata
            .field_closure()
            .iter()
            .map(|field| FieldSourceEvidence {
                path: *field.path(),
                source: SourceFlags {
                    file: true,
                    ..SourceFlags::default()
                },
            })
            .collect::<Vec<_>>();
        let evidence = PresentationEvidence::from_exact_view(
            Arc::clone(&snapshot),
            EvidenceSet::new(
                field_sources,
                Some(PendingObservation::from_exact_pin(
                    Arc::clone(&snapshot),
                    Vec::new(),
                )),
            ),
        );
        let input = PresentationInput::from_selected_view(
            PresentationView::Pinned,
            Arc::clone(&snapshot),
            evidence,
        );
        let request = PresentationRequest {
            view: PresentationView::Pinned,
            metadata: metadata.clone(),
        };
        let batch = PresentationBatch::new(vec![(request, input)], graph.clone())
            .expect("pinned request binds to graph");
        let rows = batch
            .dispatch(scope)
            .await
            .expect("canonical CLI projection succeeds");
        let row = rows.first().expect("newline row was projected");
        match &row.effective {
            Disclosure::Known(value) => value.as_str().to_string(),
            Disclosure::Withheld => panic!("effective newline should be disclosed"),
        }
    }

    #[tokio::test]
    async fn hidden_notifications_config_editor_path_projects_exact_metadata_and_values() {
        let owner_scope = Scope::new_root(ConfigDocument::new());
        let bindings = CliBindings::register(&owner_scope, &test_context())
            .expect("CLI bindings register");
        let graph = bindings.verify().expect("owner graph verifies");
        let metadata = graph
            .presentation_metadata_iter()
            .find(|metadata| metadata.key() == &HIDDEN_NOTIFICATIONS_PRESENTATION)
            .expect("hidden notifications presentation is registered")
            .clone();

        assert_eq!(
            metadata.key().path().segments(),
            PATH_HIDDEN_NOTIFICATIONS.segments()
        );
        assert_eq!(
            metadata.description(),
            "hide matching global operation messages from the TUI by kind"
        );
        assert_eq!(metadata.syntax(), Some(InputSyntax::StringArray));

        let snapshot = scope_with_frontend(json!({
            "cli": {
                "hidden_notifications": ["session.create", "model.catalog.*"]
            }
        }))
        .config();
        let field_sources = metadata
            .field_closure()
            .iter()
            .map(|field| FieldSourceEvidence {
                path: *field.path(),
                source: SourceFlags {
                    file: true,
                    ..SourceFlags::default()
                },
            })
            .collect::<Vec<_>>();
        let evidence = PresentationEvidence::from_exact_view(
            Arc::clone(&snapshot),
            EvidenceSet::new(
                field_sources,
                Some(PendingObservation::from_core_admission(
                    Arc::clone(&snapshot),
                    Vec::new(),
                )),
            ),
        );
        let input = PresentationInput::from_selected_view(
            PresentationView::Effective,
            Arc::clone(&snapshot),
            evidence,
        );
        let request = PresentationRequest {
            view: PresentationView::Effective,
            metadata,
        };
        let batch = PresentationBatch::new(vec![(request, input)], graph)
            .expect("effective request binds to graph");
        let rows = batch
            .dispatch(&owner_scope)
            .await
            .expect("hidden notification config projects safely");
        let row = rows.first().expect("hidden notification row is projected");

        assert!(matches!(
            &row.default,
            Disclosure::Known(Some(value)) if value.as_str() == "[]"
        ));
        assert!(matches!(
            &row.effective,
            Disclosure::Known(value)
                if value.as_str() == r#"["session.create", "model.catalog.*"]"#
        ));
        assert!(matches!(
            &row.apply,
            Disclosure::Known(ApplyTiming::Immediate)
        ));
        assert!(matches!(&row.pending, Disclosure::Known(None)));
        assert!(matches!(&row.source, Disclosure::Known(source) if source.file));
    }

    #[tokio::test]
    async fn shared_template_presentation_projects_safe_arrays_with_exact_source() {
        let owner_scope = Scope::new_root(ConfigDocument::new());
        let bindings = CliBindings::register(&owner_scope, &test_context())
            .expect("CLI bindings register");
        let graph = bindings.verify().expect("owner graph verifies");
        let metadata = graph
            .presentation_metadata_iter()
            .find(|metadata| metadata.key() == &TOP_STATUS_PRESENTATION)
            .expect("top template presentation is registered")
            .clone();
        assert_eq!(metadata.syntax(), Some(InputSyntax::StringArray));
        let snapshot = scope_with_frontend(json!({ "top_status_bar": ["configured"] })).config();
        let source = SourceFlags {
            file: true,
            extension_override: true,
            ..SourceFlags::default()
        };
        let field_sources = metadata
            .field_closure()
            .iter()
            .map(|field| FieldSourceEvidence {
                path: *field.path(),
                source,
            })
            .collect::<Vec<_>>();
        let evidence = PresentationEvidence::from_exact_view(
            Arc::clone(&snapshot),
            EvidenceSet::new(
                field_sources,
                Some(PendingObservation::from_core_admission(
                    Arc::clone(&snapshot),
                    Vec::new(),
                )),
            ),
        );
        let input = PresentationInput::from_selected_view(
            PresentationView::Effective,
            Arc::clone(&snapshot),
            evidence,
        );
        let request = PresentationRequest {
            view: PresentationView::Effective,
            metadata,
        };
        let batch = PresentationBatch::new(vec![(request, input)], graph)
            .expect("effective request binds to graph");
        let rows = batch
            .dispatch(&owner_scope)
            .await
            .expect("canonical shared projection succeeds");

        let row = rows.first().expect("top template row is projected");
        assert!(matches!(
            &row.effective,
            Disclosure::Known(value) if value.as_str() == "[\"configured\"]"
        ));
        assert!(matches!(
            &row.source,
            Disclosure::Known(flags) if flags.file && flags.extension_override
        ));
        assert!(matches!(&row.pending, Disclosure::Known(None)));
    }

    #[tokio::test]
    async fn presentation_withholds_config_values_when_evidence_is_incomplete() {
        let owner_scope = Scope::new_root(ConfigDocument::new());
        let bindings = CliBindings::register(&owner_scope, &test_context())
            .expect("CLI bindings register");
        let graph = bindings.verify().expect("owner graph verifies");
        let metadata = graph
            .presentation_metadata_iter()
            .find(|metadata| metadata.key() == &TOP_STATUS_PRESENTATION)
            .expect("top template presentation is registered")
            .clone();
        let snapshot = scope_with_frontend(json!({ "top_status_bar": ["configured"] })).config();
        let input = PresentationInput::from_selected_view(
            PresentationView::Effective,
            Arc::clone(&snapshot),
            PresentationEvidence::unknown(),
        );
        let request = PresentationRequest {
            view: PresentationView::Effective,
            metadata,
        };
        let batch = PresentationBatch::new(vec![(request, input)], graph)
            .expect("effective request binds to graph");

        let rows = batch
            .dispatch(&owner_scope)
            .await
            .expect("incomplete evidence withholds projection");

        assert_eq!(
            rows.len(),
            1,
            "incomplete evidence yields only the source-independent default row"
        );
        let row = rows.first().expect("default-only row");
        assert!(matches!(&row.default, Disclosure::Known(Some(_))));
        assert!(matches!(&row.effective, Disclosure::Withheld));
        assert!(matches!(&row.source, Disclosure::Withheld));
    }

    #[test]
    fn canonical_data_root_supplies_default_while_explicit_home_paths_expand_home() {
        let temp = tempfile::tempdir().expect("temporary directory");
        let root_path = temp.path().join("data-root");
        let home = PathBuf::from("/home/cli-bindings-test");
        let owner_scope = Scope::new_root(ConfigDocument::new());
        owner_scope
            .register_service::<DataRoot>(
                Arc::new(DataRoot::new(root_path.clone()).expect("absolute data root")),
            )
            .expect("register data root");
        let context = ConfigResolutionContext::new(Some(home.clone()));
        let bindings = CliBindings::register(&owner_scope, &context)
            .expect("CLI bindings register");

        let default = bindings
            .resolve(owner_scope.config())
            .expect("root-derived default resolves");
        assert_eq!(default.cli.local_state_dir, root_path.join("local"));

        let candidate = scope_with_frontend(json!({
            "cli": { "local_state_dir": "~/custom" }
        }));
        let explicit = bindings
            .resolve(candidate.config())
            .expect("explicit home path resolves");
        assert_eq!(explicit.cli.local_state_dir, home.join("custom"));
    }

    #[test]
    fn explicit_local_state_path_resolves_without_home_and_partial_fields_default() {
        let context = ConfigResolutionContext::new(None);
        let owner_scope = Scope::new_root(ConfigDocument::new());
        let bindings = CliBindings::register(&owner_scope, &context)
            .expect("CLI bindings register");
        let candidate = scope_with_frontend(json!({
            "cli": {
                "prompt": "custom> ",
                "local_state_dir": "/explicit/local-state"
            }
        }));
        let snapshot = candidate.config();
        let typed = bindings
            .resolve(Arc::clone(&snapshot))
            .expect("explicit absolute path resolves without HOME");
        let parsed = crate::config::read_section(
            snapshot.raw_section("frontend"),
            &context,
        )
        .expect("partial CLI section accepts defaults");

        assert_eq!(typed, parsed);
        assert_eq!(typed.cli.prompt, "custom> ");
        assert_eq!(
            typed.cli.local_state_dir,
            PathBuf::from("/explicit/local-state")
        );
        assert_eq!(
            typed.cli.show_thinking,
            CliConfig::default().show_thinking
        );
    }

    #[test]
    fn cli_and_shared_defaults_resolve_from_the_same_candidate() {
        let owner_scope = Scope::new_root(ConfigDocument::new());
        let bindings = CliBindings::register(&owner_scope, &test_context())
            .expect("CLI bindings register");
        let candidate = scope_with_frontend(json!({
            "top_status_bar": ["top"],
            "status_bar": [],
            "cli": { "prompt": "custom> ", "show_thinking": true }
        }));
        let snapshot = candidate.config();
        let graph = bindings.verify().expect("owner graph verifies");
        let typed = bindings
            .resolve_with_graph(&graph, Arc::clone(&snapshot))
            .expect("candidate evaluates");
        let parsed = crate::config::read_section(
            snapshot.raw_section("frontend"),
            &test_context(),
        )
        .expect("existing parser accepts candidate");

        assert_eq!(typed, parsed);
        assert_eq!(typed.cli.prompt, "custom> ");
        assert_eq!(typed.shared.top_status_bar, vec!["top"]);
        assert!(typed.shared.status_bar.is_empty());
        assert_eq!(typed.shared.turn_footer, parsed.shared.turn_footer);
    }
    #[tokio::test]
    async fn notification_grouping_binding_and_config_editor_projection_are_registered() {
        let owner_scope = Scope::new_root(ConfigDocument::new());
        let bindings = CliBindings::register(&owner_scope, &test_context())
            .expect("CLI bindings register");

        let defaults = bindings
            .resolve(owner_scope.config())
            .expect("default CLI config resolves");
        assert_eq!(
            defaults.cli.notification_grouping,
            NotificationGrouping::Global
        );

        let graph = bindings.verify().expect("owner graph verifies");
        let metadata = graph
            .presentation_metadata_iter()
            .find(|metadata| metadata.key() == &NOTIFICATION_GROUPING_PRESENTATION)
            .expect("notification grouping presentation is registered")
            .clone();
        assert_eq!(
            metadata.key().path().segments(),
            PATH_NOTIFICATION_GROUPING.segments()
        );
        assert_eq!(
            metadata.description(),
            "group adjacent TUI notifications by global, normal, all, or none category"
        );
        assert_eq!(
            metadata.syntax(),
            Some(InputSyntax::Enum(&["global", "normal", "all", "none"]))
        );
        let protected = graph.select_protected_entries(&[]);
        assert!(
            protected.is_empty(),
            "history_file and local_state_dir are owner-projected public paths"
        );

        let snapshot = scope_with_frontend(json!({
            "cli": { "notification_grouping": "none" }
        }))
        .config();
        let configured = bindings
            .resolve(Arc::clone(&snapshot))
            .expect("configured notification grouping resolves");
        assert_eq!(
            configured.cli.notification_grouping,
            NotificationGrouping::None
        );

        let field_sources = metadata
            .field_closure()
            .iter()
            .map(|field| FieldSourceEvidence {
                path: *field.path(),
                source: SourceFlags {
                    file: true,
                    ..SourceFlags::default()
                },
            })
            .collect::<Vec<_>>();
        let evidence = PresentationEvidence::from_exact_view(
            Arc::clone(&snapshot),
            EvidenceSet::new(
                field_sources,
                Some(PendingObservation::from_core_admission(
                    Arc::clone(&snapshot),
                    Vec::new(),
                )),
            ),
        );
        let input = PresentationInput::from_selected_view(
            PresentationView::Effective,
            Arc::clone(&snapshot),
            evidence,
        );
        let request = PresentationRequest {
            view: PresentationView::Effective,
            metadata,
        };
        let batch = PresentationBatch::new(vec![(request, input)], graph)
            .expect("effective request binds to graph");
        let rows = batch
            .dispatch(&owner_scope)
            .await
            .expect("notification grouping config projects safely");
        let row = rows
            .first()
            .expect("notification grouping row is projected");

        assert!(matches!(
            &row.default,
            Disclosure::Known(Some(value)) if value.as_str() == "\"global\""
        ));
        assert!(matches!(
            &row.effective,
            Disclosure::Known(value) if value.as_str() == "\"none\""
        ));
        assert!(matches!(
            &row.apply,
            Disclosure::Known(ApplyTiming::Immediate)
        ));
        assert!(matches!(&row.pending, Disclosure::Known(None)));
        assert!(matches!(&row.source, Disclosure::Known(source) if source.file));
    }

    #[tokio::test]
    async fn tool_result_mode_binding_and_config_editor_projection_are_registered() {
        let owner_scope = Scope::new_root(ConfigDocument::new());
        let bindings = CliBindings::register(&owner_scope, &test_context())
            .expect("CLI bindings register");

        let defaults = bindings
            .resolve(owner_scope.config())
            .expect("default CLI config resolves");
        assert_eq!(defaults.cli.tool_result_mode, ToolResultMode::Brief);

        let graph = bindings.verify().expect("owner graph verifies");
        let metadata = graph
            .presentation_metadata_iter()
            .find(|metadata| metadata.key() == &TOOL_RESULT_MODE_PRESENTATION)
            .expect("tool result mode presentation is registered")
            .clone();
        assert_eq!(
            metadata.key().path().segments(),
            PATH_TOOL_RESULT_MODE.segments()
        );
        assert_eq!(
            metadata.description(),
            "choose how much tool result detail the TUI shows"
        );
        assert_eq!(
            metadata.syntax(),
            Some(InputSyntax::Enum(&["hidden", "brief", "full"]))
        );

        let snapshot = scope_with_frontend(json!({
            "cli": { "tool_result_mode": "full" }
        }))
        .config();
        let configured = bindings
            .resolve(Arc::clone(&snapshot))
            .expect("configured tool result mode resolves");
        assert_eq!(configured.cli.tool_result_mode, ToolResultMode::Full);

        let field_sources = metadata
            .field_closure()
            .iter()
            .map(|field| FieldSourceEvidence {
                path: *field.path(),
                source: SourceFlags {
                    file: true,
                    ..SourceFlags::default()
                },
            })
            .collect::<Vec<_>>();
        let evidence = PresentationEvidence::from_exact_view(
            Arc::clone(&snapshot),
            EvidenceSet::new(
                field_sources,
                Some(PendingObservation::from_core_admission(
                    Arc::clone(&snapshot),
                    Vec::new(),
                )),
            ),
        );
        let input = PresentationInput::from_selected_view(
            PresentationView::Effective,
            Arc::clone(&snapshot),
            evidence,
        );
        let request = PresentationRequest {
            view: PresentationView::Effective,
            metadata,
        };
        let batch = PresentationBatch::new(vec![(request, input)], graph)
            .expect("effective request binds to graph");
        let rows = batch
            .dispatch(&owner_scope)
            .await
            .expect("tool result mode config projects safely");
        let row = rows
            .first()
            .expect("tool result mode row is projected");

        assert!(matches!(
            &row.default,
            Disclosure::Known(Some(value)) if value.as_str() == "\"brief\""
        ));
        assert!(matches!(
            &row.effective,
            Disclosure::Known(value) if value.as_str() == "\"full\""
        ));
        assert!(matches!(
            &row.apply,
            Disclosure::Known(ApplyTiming::Immediate)
        ));
        assert!(matches!(&row.pending, Disclosure::Known(None)));
        assert!(matches!(&row.source, Disclosure::Known(source) if source.file));

        let invalid = scope_with_frontend(json!({
            "cli": { "tool_result_mode": "abbreviated" }
        }))
        .config();
        assert!(bindings.resolve(invalid).is_err());
    }

    #[tokio::test]
    async fn history_and_local_state_paths_project_owner_safe_optional_defaults() {
        let owner_scope = Scope::new_root(ConfigDocument::new());
        let bindings = CliBindings::register(&owner_scope, &test_context())
            .expect("CLI bindings register");
        let graph = bindings.verify().expect("owner graph verifies");
        let history_metadata = graph
            .presentation_metadata_iter()
            .find(|metadata| metadata.key() == &HISTORY_FILE_PRESENTATION)
            .expect("history_file presentation is registered")
            .clone();
        let local_state_metadata = graph
            .presentation_metadata_iter()
            .find(|metadata| metadata.key() == &LOCAL_STATE_DIR_PRESENTATION)
            .expect("local_state_dir presentation is registered")
            .clone();
        assert_eq!(
            history_metadata.description(),
            "set the file used to persist CLI input history"
        );
        assert_eq!(
            local_state_metadata.description(),
            "set the directory for frontend-local CLI state"
        );
        assert_eq!(history_metadata.syntax(), Some(InputSyntax::String));
        assert_eq!(local_state_metadata.syntax(), Some(InputSyntax::String));
        assert!(history_metadata.restart_paths().is_empty());
        assert!(local_state_metadata.restart_paths().is_empty());
        assert_eq!(history_metadata.field_closure().len(), 1);
        assert_eq!(
            history_metadata.field_closure()[0].path().segments(),
            PATH_HISTORY_FILE.segments()
        );
        assert_eq!(local_state_metadata.field_closure().len(), 1);
        assert_eq!(
            local_state_metadata.field_closure()[0].path().segments(),
            PATH_LOCAL_STATE_DIR.segments()
        );
        assert_eq!(
            bindings
                .registry
                .persistence_sensitivity(
                    &PATH_HISTORY_FILE.to_core_path().expect("history file path")
                )
                .expect("history sensitivity"),
            Some(PersistenceSensitivity::Sensitive)
        );
        assert_eq!(
            bindings
                .registry
                .persistence_sensitivity(
                    &PATH_LOCAL_STATE_DIR
                        .to_core_path()
                        .expect("local state path")
                )
                .expect("local state sensitivity"),
            Some(PersistenceSensitivity::Sensitive)
        );

        let snapshot = scope_with_frontend(json!({
            "cli": {
                "history_file": "~/state/history",
                "local_state_dir": "/explicit/local"
            }
        }))
        .config();
        let mut entries = Vec::new();
        for metadata in [history_metadata.clone(), local_state_metadata.clone()] {
            let field_sources = metadata
                .field_closure()
                .iter()
                .map(|field| FieldSourceEvidence {
                    path: *field.path(),
                    source: SourceFlags {
                        file: true,
                        ..SourceFlags::default()
                    },
                })
                .collect::<Vec<_>>();
            let evidence = PresentationEvidence::from_exact_view(
                Arc::clone(&snapshot),
                EvidenceSet::new(
                    field_sources,
                    Some(PendingObservation::from_core_admission(
                        Arc::clone(&snapshot),
                        Vec::new(),
                    )),
                ),
            );
            let input = PresentationInput::from_selected_view(
                PresentationView::Effective,
                Arc::clone(&snapshot),
                evidence,
            );
            entries.push((
                PresentationRequest {
                    view: PresentationView::Effective,
                    metadata,
                },
                input,
            ));
        }
        let rows = PresentationBatch::new(entries, graph.clone())
            .expect("path presentation requests bind")
            .dispatch(&owner_scope)
            .await
            .expect("path presentations project");
        let history_row = rows
            .iter()
            .find(|row| row.key == HISTORY_FILE_PRESENTATION)
            .expect("history_file row");
        assert!(matches!(
            &history_row.default,
            Disclosure::Known(Some(value)) if value.as_str() == "absent"
        ));
        assert!(matches!(
            &history_row.effective,
            Disclosure::Known(value)
                if value.as_str() == "\"/home/cli-bindings-test/state/history\""
        ));
        assert_eq!(history_row.apply, Disclosure::Known(ApplyTiming::Immediate));
        assert_eq!(history_row.pending, Disclosure::Known(None));
        assert!(matches!(
            &history_row.source,
            Disclosure::Known(source) if source.file
        ));
        let local_state_row = rows
            .iter()
            .find(|row| row.key == LOCAL_STATE_DIR_PRESENTATION)
            .expect("local_state_dir row");
        assert!(matches!(
            &local_state_row.default,
            Disclosure::Known(Some(value))
                if value.as_str() == "\"/home/cli-bindings-test/.rcode/local\""
        ));
        assert!(matches!(
            &local_state_row.effective,
            Disclosure::Known(value) if value.as_str() == "\"/explicit/local\""
        ));
        assert_eq!(
            local_state_row.apply,
            Disclosure::Known(ApplyTiming::Immediate)
        );
        assert_eq!(local_state_row.pending, Disclosure::Known(None));

        let optional_snapshot = scope_with_frontend(json!({
            "cli": { "history_file": null }
        }))
        .config();
        let mut optional_entries = Vec::new();
        for metadata in [history_metadata.clone(), local_state_metadata.clone()] {
            let field_sources = metadata
                .field_closure()
                .iter()
                .map(|field| FieldSourceEvidence {
                    path: *field.path(),
                    source: SourceFlags {
                        built_in_default: true,
                        ..SourceFlags::default()
                    },
                })
                .collect::<Vec<_>>();
            let evidence = PresentationEvidence::from_exact_view(
                Arc::clone(&optional_snapshot),
                EvidenceSet::new(
                    field_sources,
                    Some(PendingObservation::from_core_admission(
                        Arc::clone(&optional_snapshot),
                        Vec::new(),
                    )),
                ),
            );
            let input = PresentationInput::from_selected_view(
                PresentationView::Effective,
                Arc::clone(&optional_snapshot),
                evidence,
            );
            optional_entries.push((
                PresentationRequest {
                    view: PresentationView::Effective,
                    metadata,
                },
                input,
            ));
        }
        let optional_rows = PresentationBatch::new(optional_entries, graph.clone())
            .expect("optional path presentation requests bind")
            .dispatch(&owner_scope)
            .await
            .expect("optional path presentations project");
        let optional_history = optional_rows
            .iter()
            .find(|row| row.key == HISTORY_FILE_PRESENTATION)
            .expect("optional history_file row");
        assert!(matches!(
            &optional_history.effective,
            Disclosure::Known(value) if value.as_str() == "absent"
        ));
        let default_local_state = optional_rows
            .iter()
            .find(|row| row.key == LOCAL_STATE_DIR_PRESENTATION)
            .expect("default local_state_dir row");
        assert!(matches!(
            &default_local_state.default,
            Disclosure::Known(Some(value))
                if value.as_str() == "\"/home/cli-bindings-test/.rcode/local\""
        ));
        assert!(matches!(
            &default_local_state.effective,
            Disclosure::Known(value)
                if value.as_str() == "\"/home/cli-bindings-test/.rcode/local\""
        ));

        let default_only_snapshot = owner_scope.config();
        let default_only_entries = [history_metadata, local_state_metadata]
            .into_iter()
            .map(|metadata| {
                let input = PresentationInput::from_selected_view(
                    PresentationView::Effective,
                    Arc::clone(&default_only_snapshot),
                    PresentationEvidence::unknown(),
                );
                (
                    PresentationRequest {
                        view: PresentationView::Effective,
                        metadata,
                    },
                    input,
                )
            })
            .collect::<Vec<_>>();
        let default_only_rows = PresentationBatch::new(default_only_entries, graph)
            .expect("default-only path presentation requests bind")
            .dispatch(&owner_scope)
            .await
            .expect("default-only path presentations project");
        assert_eq!(default_only_rows.len(), 2);
        for row in &default_only_rows {
            assert!(matches!(&row.default, Disclosure::Known(Some(_))));
            assert_eq!(row.effective, Disclosure::Withheld);
            assert_eq!(row.source, Disclosure::Withheld);
        }
    }

}
