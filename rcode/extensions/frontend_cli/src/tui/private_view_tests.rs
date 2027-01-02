use super::*;
use rcode_protocol::{ActivityStatus, CommandOutput, Presentation};
use crate::surface::{AnswerOrigin, InputEvent, OutputKind, PrivateNoticeKind, Surface};
use crate::config::NotificationGrouping;
use crossterm::event::{
    Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
};
use ratatui::backend::TestBackend;
use ratatui::buffer::{Buffer, Cell};
use ratatui::style::{Color, Modifier};
use ratatui::text::Span;
use ratatui::Terminal;
use std::future::{poll_fn, Future};
use std::sync::{
    atomic::AtomicBool,
    Arc, Mutex,
};
use tokio::sync::mpsc;

fn test_surface(
    config: &CliConfig,
    width: u16,
    height: u16,
) -> (TuiSurface<TestBackend>, mpsc::UnboundedSender<TerminalInput>) {
    let terminal = Terminal::new(TestBackend::new(width, height)).expect("test terminal");
    let (sender, keys) = mpsc::unbounded_channel();
    (
        TuiSurface {
            terminal,
            model: TuiModel::new_with_templates(config, &SharedFrontendTemplates::default()),
            keys,
            stop: Arc::new(AtomicBool::new(false)),
            input_preview_generation: Arc::new(Mutex::new(None)),
            mouse_capture_enabled: config.enable_mouse_scroll,
            _guard: None,
        },
        sender,
    )
}

fn apply_tui_test_view(
    surface: &mut TuiSurface<TestBackend>,
    config: &CliConfig,
    show_thinking: bool,
) {
    apply_tui_test_view_with_roles(surface, config, show_thinking, &[]);
}

fn apply_tui_test_view_with_roles(
    surface: &mut TuiSurface<TestBackend>,
    config: &CliConfig,
    show_thinking: bool,
    main_roles: &[rcode_protocol::AgentRoleInfo],
) {
    let resolved = crate::config::ResolvedFrontendConfig {
        cli: config.clone(),
        shared: SharedFrontendTemplates::default(),
    };
    let command_specs = crate::commands::completion_specs(None, true);
    let command_inputs = Arc::new(Default::default());
    let active_turns = std::collections::HashMap::new();
    let busy = std::collections::HashSet::new();
    let status_items = std::collections::BTreeMap::new();
    let status_kinds = std::collections::BTreeMap::new();
    let view = crate::surface::UiView {
        provider_registry: None,
        config: &resolved,
        command_specs: &command_specs,
        command_inputs: Arc::clone(&command_inputs),
        command_inputs_key: None,
        registered_caller_spellings: &std::collections::HashSet::new(),
        model_catalog: Arc::new(Default::default()),
        main_roles,
        sessions: &[],
        preferred_session_directory: None,
        history: &[],
        focused: None,
        show_thinking,
        tool_result_mode: resolved.cli.tool_result_mode,
        prompt_explicit: false,
        status_items: &status_items,
        status_kinds,
        tool_summaries: &[],
        active_turns: &active_turns,
        busy: &busy,
    };
    surface.model.apply_view(&view);
    let _ = draw_rows(surface);
}

fn output(text: impl Into<String>) -> StyledText {
    parse_presentation(&text.into())
}

fn long_unicode_output(prefix: &str, rows: usize) -> StyledText {
    let mut text = String::new();
    for row in 0..rows {
        if row > 0 {
            text.push('\n');
        }
        text.push_str(&format!("{prefix}-{row:02} "));
        for _ in 0..20 {
            text.push_str("界🙂");
        }
        text.push_str(&format!(" END-{row:02}"));
    }
    output(text)
}

fn popup_output(text: impl Into<String>) -> CommandOutput {
    CommandOutput::presented(Presentation::popup(text), false)
}

fn quoted_popup_output(text: impl Into<String>) -> CommandOutput {
    let mut presentation = Presentation::popup(text);
    presentation.quote_blocks = true;
    CommandOutput::presented(presentation, false)
}

fn message_output(text: impl Into<String>) -> CommandOutput {
    CommandOutput::presented(Presentation::message(text), false)
}

async fn write_popup(surface: &mut TuiSurface<TestBackend>, text: impl Into<String>) {
    let output = popup_output(text);
    surface
        .write_presentation(None, &output)
        .await
        .expect("writes a typed popup presentation");
}

fn key(code: KeyCode, modifiers: KeyModifiers) -> TerminalInput {
    TerminalInput::Key(KeyEvent::new(code, modifiers))
}

fn key_events(code: KeyCode, modifiers: KeyModifiers, count: usize) -> Vec<TerminalInput> {
    (0..count).map(|_| key(code, modifiers)).collect()
}
fn key_with_kind(code: KeyCode, modifiers: KeyModifiers, kind: KeyEventKind) -> TerminalInput {
    let mut event = KeyEvent::new(code, modifiers);
    event.kind = kind;
    TerminalInput::Key(event)
}

fn event_input(event: Event) -> TerminalInput {
    terminal_input_from_event(event).expect("terminal event converts to TUI input")
}

fn policy_with_handler(
    dismiss: Option<OverlayDismiss>,
) -> (OverlayPolicy, Arc<Mutex<Vec<Event>>>) {
    let events = Arc::new(Mutex::new(Vec::new()));
    let handler_events = Arc::clone(&events);
    let policy = OverlayPolicy::new(
        dismiss,
        Some(Box::new(move |event| {
            handler_events
                .lock()
                .expect("overlay event list is available")
                .push(event);
        })),
    );
    (policy, events)
}

fn private_scroll(surface: &TuiSurface<TestBackend>) -> usize {
    surface
        .model
        .private_feedback
        .as_ref()
        .expect("private overlay is open")
        .scroll
}

fn wheel_events(scroll_up: bool, count: usize) -> Vec<TerminalInput> {
    (0..count)
        .map(|_| TerminalInput::MouseScroll(scroll_up))
        .collect()
}

fn visible_cell_width(symbol: &str, remaining: u16) -> u16 {
    Span::raw(symbol)
        .width()
        .max(1)
        .min(usize::from(remaining)) as u16
}

// TestBackend may retain symbols in wide-glyph continuation cells across frames because
// ratatui skips diff cells covered by the current wide grapheme; terminals do not render them.

fn raw_buffer_rows(buffer: &Buffer) -> Vec<String> {
    (0..buffer.area.height)
        .map(|y| {
            let mut row = String::new();
            let mut x = 0;
            while x < buffer.area.width {
                if let Some(cell) = buffer.cell((x, y)) {
                    let symbol = cell.symbol();
                    row.push_str(symbol);
                    x += visible_cell_width(symbol, buffer.area.width - x);
                } else {
                    x += 1;
                }
            }
            row
        })
        .collect()
}

fn buffer_rows(buffer: &Buffer) -> Vec<String> {
    raw_buffer_rows(buffer)
        .into_iter()
        .map(|row| {
            let content = row.strip_prefix(' ').unwrap_or(&row);
            content.trim_end_matches(' ').to_string()
        })
        .collect()
}

fn draw_rows(surface: &mut TuiSurface<TestBackend>) -> Vec<String> {
    let receipt = *surface
        .model
        .approval_receipt
        .lock()
        .expect("approval receipt lock is not poisoned");
    surface.model.approval_receipt_draws.push(receipt);
    let terminal = &mut surface.terminal;
    let model = &mut surface.model;
    let mut rows = Vec::new();
    terminal
        .draw(|frame| {
            model.render(frame);
            rows = buffer_rows(frame.buffer_mut());
        })
        .expect("draws to TestBackend");
    model.has_rendered = true;
    rows
}

fn assert_selected_item_row(surface: &TuiSurface<TestBackend>, token: &str) {
    let buffer = surface.terminal.backend().buffer();
    let rows = raw_buffer_rows(buffer);
    let y = rows
        .iter()
        .position(|row| row.contains(token))
        .unwrap_or_else(|| panic!("selected row {token:?} is visible: {rows:?}")) as u16;
    let content = crate::tui::transcript_reading::horizontal_content_area(buffer.area);
    for x in content.x..content.x.saturating_add(content.width) {
        let cell = buffer
            .cell((x, y))
            .expect("selected item row cell is in the buffer");
        assert_eq!(cell.bg, COMPLETION_SELECTION_BACKGROUND, "x={x}");
        assert!(!cell.modifier.contains(Modifier::REVERSED), "x={x}");
    }
    let column = rows[usize::from(y)]
        .find(token)
        .expect("selected token column")
        .try_into()
        .expect("token column fits u16");
    let cell = buffer
        .cell((column, y))
        .expect("selected token cell is in the buffer");
    assert_eq!(cell.fg, Color::Yellow);
    assert!(cell.modifier.contains(Modifier::BOLD));
}

fn merged_block_lines(surface: &TuiSurface<TestBackend>) -> Vec<TuiLine> {
    surface
        .model
        .merged_display_lines()
        .unwrap_or_else(|| surface.model.lines.clone())
}

fn notification_transcript_rows(surface: &TuiSurface<TestBackend>, width: usize) -> Vec<String> {
    surface
        .model
        .transcript_visual_lines(width)
        .iter()
        .map(|line| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect()
        })
        .collect()
}

fn projected_fg_at(line: &ratatui::text::Line<'_>, needle: &str) -> Color {
    let text = line
        .spans
        .iter()
        .map(|span| span.content.as_ref())
        .collect::<String>();
    let offset = text
        .find(needle)
        .unwrap_or_else(|| panic!("projected row contains {needle:?}: {text:?}"));
    let mut cursor = 0;
    for span in &line.spans {
        let end = cursor + span.content.len();
        if offset >= cursor && offset < end {
            return span.style.fg.unwrap_or(Color::Reset);
        }
        cursor = end;
    }
    panic!("projected row spans cover {needle:?}");
}

fn rendered(rows: &[String]) -> String {
    rows.join("\n")
}

const RECEIPT_BASE_MS: i64 = 1_700_000_000_000;
const RECEIPT_STEP_MS: i64 = 3_723_000;

fn receipt_ms(step: i64) -> u64 {
    u64::try_from(RECEIPT_BASE_MS + step * RECEIPT_STEP_MS).expect("receipt time is nonnegative")
}

fn receipt_timestamp(step: i64) -> jiff::Timestamp {
    jiff::Timestamp::from_millisecond(receipt_ms(step) as i64).expect("valid receipt timestamp")
}

fn receipt_prefix(step: i64) -> String {
    let ms = receipt_ms(step);
    let hms = super::status_format::format_presentation_timestamp_at(
        rcode_protocol::PresentationTimestamp {
            unix_ms: ms,
            pattern: Some("HH:mm:ss"),
            zone: None,
        },
        receipt_timestamp(step),
    );
    format!("{hms} ")
}

fn set_receipt_time(surface: &mut TuiSurface<TestBackend>, step: i64) {
    surface.model.receipt_time_override = Some(receipt_timestamp(step));
}

async fn write_operation_at(
    surface: &mut TuiSurface<TestBackend>,
    step: i64,
    kind: OutputKind,
    content: &str,
    notification_kind: &'static str,
    status: ActivityStatus,
    prefix_len: usize,
) {
    set_receipt_time(surface, step);
    surface
        .write_operation(kind, content, false, notification_kind, status, prefix_len)
        .await
        .expect("writes typed operation notice");
}

fn colored_separator_rows(buffer: &Buffer, color: Color) -> Vec<usize> {
    (0..usize::from(buffer.area.height))
        .filter(|&row| {
            if buffer.area.width == 0 {
                return false;
            }
            let mut horizontal = 0usize;
            for x in 0..buffer.area.width {
                let Some(cell) = buffer.cell((x, row as u16)) else {
                    return false;
                };
                if cell.fg != color {
                    return false;
                }
                match cell.symbol() {
                    "─" => horizontal += 1,
                    "┌" | "┐" | "└" | "┘" => {}
                    _ => return false,
                }
            }
            horizontal > 0
        })
        .collect()
}

fn is_separator_row_text(row: &str) -> bool {
    !row.is_empty()
        && row.contains('─')
        && row
            .chars()
            .all(|character| matches!(character, '─' | '┌' | '┐' | '└' | '┘'))
}

fn hint_row<'a>(rows: &'a [String], hint: &str) -> &'a str {
    rows.iter()
        .find(|row| row.contains(hint))
        .map(String::as_str)
        .expect("private scroll hint is visible")
}


#[test]
fn unregistered_config_command_has_no_completion() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 20);
    apply_tui_test_view(&mut surface, &config, false);

    assert!(!surface
        .model
        .completion_specs
        .iter()
        .any(|spec| spec.name == "/config"));
    surface.model.input = "/config ".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    assert!(surface
        .model
        .completion_popup()
        .map_or(true, |popup| popup.candidates.is_empty()));
}
#[test]
fn fallback_command_descriptions_render_in_completion_popup() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 20);
    surface.model.completion_specs = crate::commands::completion_specs(None, true);

    surface.model.input = "/model ".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    let model_actions = rendered(&draw_rows(&mut surface));
    for (action, description) in [
        ("ls {--all|[<provider>]}", "List providers or browse their models"),
        ("refresh [<provider>]", "Refresh the model catalog"),
        (
            "fallbacks {clear|reset|<provider/model:level,...>}",
            "Set, clear, or reset fallback models",
        ),
        ("reset", "Copy the current default model and fallbacks"),
    ] {
        assert!(
            model_actions.contains(&format!("{action} — {description}")),
            "the /model {action} purpose is rendered"
        );
    }

    surface.model.input = "/model ls --".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    let all_providers = rendered(&draw_rows(&mut surface));
    assert!(all_providers.contains("--all — Show models from all providers"));

    surface.model.input = "/model fallbacks cl".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    let clear_fallbacks = rendered(&draw_rows(&mut surface));
    assert!(clear_fallbacks.contains("clear — Clear fallback models to an empty list"));

    surface.model.input = "/thinking ".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    let thinking_modes = rendered(&draw_rows(&mut surface));
    assert!(thinking_modes.contains("on — show provider thinking in the TUI"));
    assert!(thinking_modes.contains("off — hide provider thinking in the TUI"));
}

#[test]
fn retry_command_completes_in_tui_with_description() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 20);
    surface.model.completion_specs = crate::commands::completion_specs(None, true);
    surface.model.input = "/ret".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    let popup = surface
        .model
        .completion_popup()
        .expect("retry prefix opens completion");
    let candidate = popup
        .candidates
        .iter()
        .find(|candidate| candidate.label == "/retry")
        .expect("retry is a TUI completion candidate");
    assert_eq!(
        candidate.description,
        "retry the focused session's latest interrupted request"
    );
    let rows = rendered(&draw_rows(&mut surface));
    assert!(
        rows.contains("/retry"),
        "retry completion renders: {rows}"
    );
}

#[test]
fn main_role_completion_uses_configured_roles_without_focus() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 20);
    let roles = vec![
        rcode_protocol::AgentRoleInfo {
            name: "reviewer".to_string(),
            description: "review changes".to_string(),
        },
        rcode_protocol::AgentRoleInfo {
            name: "planner".to_string(),
            description: "plan work".to_string(),
        },
    ];
    apply_tui_test_view_with_roles(&mut surface, &config, false, &roles);
    assert!(surface.model.completion_context.session_id.is_none());
    let candidates = surface
        .model
        .completion_context
        .contextual_candidates
        .get(crate::commands::SESSION_ROLES_COMPLETION_KEY)
        .expect("role candidates are present without focus");
    assert_eq!(
        candidates,
        &vec![
            rcode_protocol::CommandCandidateValue {
                value: "reviewer".to_string(),
                label: "reviewer".to_string(),
                description: "review changes".to_string(),
            },
            rcode_protocol::CommandCandidateValue {
                value: "planner".to_string(),
                label: "planner".to_string(),
                description: "plan work".to_string(),
            },
        ]
    );

    for input in ["/new --role rev", "/new -r rev"] {
        surface.model.input = input.to_string();
        surface.model.cursor = input.chars().count();
        let popup = surface
            .model
            .completion_popup()
            .expect("role option completion opens");
        let candidate = popup
            .candidates
            .iter()
            .find(|candidate| candidate.label == "reviewer")
            .unwrap_or_else(|| panic!("missing role completion for {input:?}"));
        assert_eq!(candidate.description, "review changes");
        assert_eq!(candidate.insert_text, "reviewer");
        assert!(
            rendered(&draw_rows(&mut surface)).contains("reviewer"),
            "role completion renders for {input:?}"
        );
    }

    apply_tui_test_view_with_roles(&mut surface, &config, false, &[]);
    assert!(!surface
        .model
        .completion_context
        .contextual_candidates
        .contains_key(crate::commands::SESSION_ROLES_COMPLETION_KEY));
    surface.model.input = "/new --role rev".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    assert!(surface
        .model
        .completion_popup()
        .map_or(true, |popup| popup.candidates.is_empty()));
}

#[test]
fn tui_model_completion_uses_shared_custom_and_unknown_support_projection() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 20);
    let snapshot = rcode_protocol::ModelCatalogSnapshot {
        providers: vec![rcode_protocol::ProviderModelCatalog {
            provider_id: "acme".to_string(),
            status: rcode_protocol::ModelCatalogStatus::Available,
            generation: Some(1),
            models: vec![
                rcode_protocol::ProviderModelInfo {
                    id: "reasoning".to_string(),
                    display_name: Some("Reasoning".to_string()),
                    context_window: None,
                    max_output_tokens: None,
                    thinking_levels: Some(vec![rcode_protocol::ThinkingLevel::Custom(
                        "extended".to_string(),
                    )]),
                    vision: None,
                    tool_calling: None,
                },
                rcode_protocol::ProviderModelInfo {
                    id: "vision".to_string(),
                    display_name: Some("Vision".to_string()),
                    context_window: None,
                    max_output_tokens: None,
                    thinking_levels: None,
                    vision: None,
                    tool_calling: None,
                },
            ],
            refreshed_at_ms: Some(1),
        }],
    };
    surface.model.model_catalog = Arc::new(
        rcode_protocol::model_catalog_completion_candidates(&snapshot),
    );

    surface.model.input = "/model acme/reasoning:".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    let custom = surface
        .model
        .completion_popup()
        .expect("custom model thinking completion");
    assert!(custom.candidates.iter().any(|candidate| {
        candidate.label == "Reasoning (extended)"
            && candidate.description == "acme/reasoning · thinking level: extended"
    }));
    assert!(rendered(&draw_rows(&mut surface)).contains("Reasoning (extended)"));

    surface.model.input = "/model acme/vision:".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    let unknown = surface
        .model
        .completion_popup()
        .expect("unknown model support completion");
    assert!(unknown.candidates.iter().any(|candidate| {
        candidate.label == "Vision (high)"
            && candidate.description
                == "acme/vision · thinking level: high (support unknown)"
    }));
    let high_index = unknown
        .candidates
        .iter()
        .position(|candidate| candidate.label == "Vision (high)")
        .expect("unknown-support candidate is available");
    surface.model.selected_index = high_index;
    let unknown_rows = draw_rows(&mut surface);
    let visible_candidate_rows = unknown_rows
        .iter()
        .filter(|row| row.contains("Vision (high)") || row.contains("support unknown"))
        .collect::<Vec<_>>();
    assert!(
        !visible_candidate_rows.is_empty(),
        "selected unknown-support candidate is visible: {visible_candidate_rows:?}"
    );
    assert!(
        rendered(&unknown_rows)
            .contains("acme/vision · thinking level: high (support unknown)"),
        "selected candidate cell is present in the popup viewport:\n{}",
        rendered(&unknown_rows)
    );
}

async fn process_inputs(
    surface: &mut TuiSurface<TestBackend>,
    sender: mpsc::UnboundedSender<TerminalInput>,
    inputs: Vec<TerminalInput>,
) -> Option<InputEvent> {
    for input in inputs {
        assert!(sender.send(input).is_ok());
    }
    drop(sender);
    surface.next_input().await.expect("processes TUI input")
}
async fn process_inputs_again(
    surface: &mut TuiSurface<TestBackend>,
    inputs: Vec<TerminalInput>,
) -> Option<InputEvent> {
    let (sender, keys) = mpsc::unbounded_channel();
    surface.keys = keys;
    process_inputs(surface, sender, inputs).await
}


#[tokio::test]
async fn config_overlay_arrows_scroll_without_touching_history() {
    let config = CliConfig::default();
    let (mut surface, sender) = test_surface(&config, 80, 16);
    surface.model.history = vec![Arc::<str>::from("older"), Arc::from("recent")];
    surface.model.input = "draft".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    write_popup(&mut surface, long_unicode_output("CONFIG", 36).text).await;
    let initial = draw_rows(&mut surface);
    assert!(rendered(&initial).contains("CONFIG-00"));
    assert!(hint_row(&initial, "Any other input closes").contains("pageup/pagedown"));

    let mut arrows = vec![key(KeyCode::Up, KeyModifiers::NONE)];
    arrows.extend(key_events(KeyCode::Down, KeyModifiers::NONE, 4));
    arrows.extend(key_events(KeyCode::Up, KeyModifiers::NONE, 2));
    assert_eq!(process_inputs(&mut surface, sender, arrows).await, None);
    assert_eq!(private_scroll(&surface), 2);
    assert_eq!(surface.model.history_index, None);
    assert_eq!(surface.model.input, "draft");
    assert!(surface.model.private_feedback.is_some());

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Esc, KeyModifiers::NONE)]).await,
        None
    );
    assert!(surface.model.private_feedback.is_none());
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Up, KeyModifiers::NONE)]).await,
        None
    );
    assert_eq!(surface.model.history_index, Some(1));
    assert_eq!(surface.model.input, "recent");
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Down, KeyModifiers::NONE)]).await,
        None
    );
    assert_eq!(surface.model.history_index, None);
    assert_eq!(surface.model.input, "draft");
}

#[tokio::test]
async fn page_keys_and_home_end_reach_both_overlay_bounds() {
    let mut config = CliConfig::default();
    config.keybindings.scroll_up = "ctrl+u".to_string();
    config.keybindings.scroll_down = "ctrl+d".to_string();
    let (mut surface, sender) = test_surface(&config, 80, 16);
    surface
        .model
        .set_presentation_feedback(long_unicode_output("PAGE", 36));
    let top = draw_rows(&mut surface);
    assert!(hint_row(&top, "Any other input closes").contains("ctrl+u/ctrl+d"));

    assert_eq!(
        process_inputs(
            &mut surface,
            sender,
            vec![key(KeyCode::PageDown, KeyModifiers::NONE)],
        )
        .await,
        None
    );
    let page_step = {
        let feedback = surface.model.private_feedback.as_ref().expect("overlay remains open");
        feedback.height.saturating_sub(1).max(1)
    };
    assert_eq!(private_scroll(&surface), page_step);
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::PageUp, KeyModifiers::NONE)]).await,
        None
    );
    assert_eq!(top, draw_rows(&mut surface));
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::PageDown, KeyModifiers::NONE)]).await,
        None
    );
    assert_eq!(private_scroll(&surface), page_step);
    assert_eq!(
        process_inputs_again(
            &mut surface,
            key_events(KeyCode::PageDown, KeyModifiers::NONE, 128),
        )
        .await,
        None
    );
    let bottom = draw_rows(&mut surface);
    assert!(rendered(&bottom).contains("END-35"));
    assert!(surface.model.private_feedback.is_some());
    assert_eq!(
        process_inputs_again(
            &mut surface,
            key_events(KeyCode::PageDown, KeyModifiers::NONE, 32),
        )
        .await,
        None
    );
    assert_eq!(bottom, draw_rows(&mut surface));

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Home, KeyModifiers::NONE)]).await,
        None
    );
    assert_eq!(top, draw_rows(&mut surface));
    assert_eq!(
        process_inputs_again(
            &mut surface,
            key_events(KeyCode::PageUp, KeyModifiers::NONE, 128),
        )
        .await,
        None
    );
    assert_eq!(top, draw_rows(&mut surface));

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::End, KeyModifiers::NONE)]).await,
        None
    );
    assert_eq!(bottom, draw_rows(&mut surface));
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::PageDown, KeyModifiers::NONE)]).await,
        None
    );
    assert_eq!(bottom, draw_rows(&mut surface));
}

#[tokio::test]
async fn wheel_is_opt_in_and_moves_one_private_visual_row() {
    let mut config = CliConfig::default();
    config.enable_mouse_scroll = true;
    let (mut enabled, sender) = test_surface(&config, 80, 16);
    enabled
        .model
        .set_presentation_feedback(long_unicode_output("WHEEL", 36));
    let top = draw_rows(&mut enabled);
    assert_eq!(private_scroll(&enabled), 0);

    assert_eq!(
        process_inputs(&mut enabled, sender, wheel_events(false, 1)).await,
        None
    );
    assert_eq!(private_scroll(&enabled), 1);
    assert_eq!(
        process_inputs_again(&mut enabled, wheel_events(false, 1)).await,
        None
    );
    assert_eq!(private_scroll(&enabled), 2);
    assert_eq!(
        process_inputs_again(&mut enabled, wheel_events(true, 1)).await,
        None
    );
    assert_eq!(private_scroll(&enabled), 1);
    assert_eq!(
        process_inputs_again(&mut enabled, wheel_events(false, 128)).await,
        None
    );
    assert!(rendered(&draw_rows(&mut enabled)).contains("END-35"));
    assert_eq!(
        process_inputs_again(&mut enabled, wheel_events(true, 128)).await,
        None
    );
    assert_eq!(top, draw_rows(&mut enabled));

    let config = CliConfig::default();
    let (mut disabled, sender) = test_surface(&config, 80, 16);
    disabled
        .model
        .set_presentation_feedback(long_unicode_output("NO-WHEEL", 36));
    let _ = draw_rows(&mut disabled);
    assert_eq!(
        process_inputs(&mut disabled, sender, wheel_events(false, 8)).await,
        None
    );
    assert_eq!(private_scroll(&disabled), 0);
    assert!(disabled.model.private_feedback.is_some());
}

#[tokio::test]
async fn coalesced_wheel_preserves_order_and_deferred_key_input() {
    let mut config = CliConfig::default();
    config.enable_mouse_scroll = true;
    let build = |surface: &mut TuiSurface<TestBackend>| {
        surface.model.push(
            OutputKind::Content,
            &(0..80)
                .map(|index| format!("WHEEL-ROW-{index:02}"))
                .collect::<Vec<_>>()
                .join("\n"),
            false,
        );
        let _ = draw_rows(surface);
    };
    let (mut reference, sender) = test_surface(&config, 80, 16);
    build(&mut reference);
    assert_eq!(
        process_inputs(
            &mut reference,
            sender,
            vec![key(KeyCode::PageUp, KeyModifiers::NONE)],
        )
        .await,
        None
    );
    assert_eq!(
        process_inputs_again(&mut reference, wheel_events(false, 3)).await,
        None
    );
    let expected_reading = reference.model.reading;

    let (mut mixed, sender) = test_surface(&config, 80, 16);
    build(&mut mixed);
    assert_eq!(
        process_inputs(
            &mut mixed,
            sender,
            vec![key(KeyCode::PageUp, KeyModifiers::NONE)],
        )
        .await,
        None
    );
    let mut inputs = wheel_events(false, 2);
    inputs.push(key(KeyCode::Char('x'), KeyModifiers::NONE));
    inputs.push(TerminalInput::MouseScroll(false));
    assert_eq!(
        process_inputs_again(&mut mixed, inputs).await,
        None,
        "the interleaved character key is consumed without leaving input pending"
    );
    assert_eq!(mixed.model.input, "x");
    assert_eq!(
        mixed.model.reading, expected_reading,
        "all three wheel movements apply in order around the interleaved key"
    );
}

#[tokio::test]
async fn idle_wheel_and_key_ordering_survives_cooperative_yield() {
    let mut config = CliConfig::default();
    config.enable_mouse_scroll = true;
    let (mut surface, _) = test_surface(&config, 80, 16);
    surface
        .model
        .set_presentation_feedback(long_unicode_output("ORDER", 36));
    let _ = draw_rows(&mut surface);

    let (sender, keys) = mpsc::unbounded_channel();
    surface.keys = keys;

    let mut next = Box::pin(surface.next_input());
    let idle = poll_fn(|cx| std::task::Poll::Ready(next.as_mut().poll(cx))).await;
    assert!(
        idle.is_pending(),
        "next_input waits idle while no events are available"
    );

    assert!(sender.send(TerminalInput::MouseScroll(false)).is_ok());
    assert!(sender
        .send(key(KeyCode::PageUp, KeyModifiers::NONE))
        .is_ok());
    assert!(sender.send(TerminalInput::MouseScroll(false)).is_ok());

    let ordered = poll_fn(|cx| std::task::Poll::Ready(next.as_mut().poll(cx))).await;
    assert!(
        ordered.is_pending(),
        "next_input reaches its cooperative yield after the interleaved key"
    );
    drop(next);
    assert_eq!(
        private_scroll(&surface),
        0,
        "the wheel before PageUp applies before the page movement and clamps at the top"
    );

    let mut next = Box::pin(surface.next_input());
    let deferred = poll_fn(|cx| std::task::Poll::Ready(next.as_mut().poll(cx))).await;
    assert!(
        deferred.is_pending(),
        "next_input reaches its cooperative yield after the deferred wheel"
    );
    drop(next);
    assert_eq!(
        private_scroll(&surface),
        1,
        "the deferred wheel remains queued and applies once after the key"
    );
    drop(sender);
}

#[tokio::test]
async fn overlay_scroll_accepts_repeat_and_ignores_release_events() {
    let config = CliConfig::default();
    let (mut surface, sender) = test_surface(&config, 80, 16);
    surface
        .model
        .set_presentation_feedback(long_unicode_output("REPEAT", 36));
    let _ = draw_rows(&mut surface);
    assert_eq!(
        process_inputs(
            &mut surface,
            sender,
            vec![key(KeyCode::PageDown, KeyModifiers::NONE)],
        )
        .await,
        None
    );
    let first_page = private_scroll(&surface);
    assert!(first_page > 1);
    assert_eq!(
        process_inputs_again(
            &mut surface,
            vec![key_with_kind(
                KeyCode::PageDown,
                KeyModifiers::NONE,
                KeyEventKind::Repeat,
            )],
        )
        .await,
        None
    );
    let repeated_page = private_scroll(&surface);
    assert!(repeated_page > first_page, "repeat scrolls one additional page");
    assert_eq!(
        process_inputs_again(
            &mut surface,
            vec![key_with_kind(
                KeyCode::PageDown,
                KeyModifiers::NONE,
                KeyEventKind::Release,
            )],
        )
        .await,
        None
    );
    assert_eq!(private_scroll(&surface), repeated_page);

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Home, KeyModifiers::NONE)]).await,
        None
    );
    assert_eq!(
        process_inputs_again(
            &mut surface,
            vec![
                key(KeyCode::Down, KeyModifiers::NONE),
                key_with_kind(KeyCode::Down, KeyModifiers::NONE, KeyEventKind::Repeat),
            ],
        )
        .await,
        None
    );
    assert_eq!(private_scroll(&surface), 2);
    assert_eq!(
        process_inputs_again(
            &mut surface,
            vec![key_with_kind(
                KeyCode::Down,
                KeyModifiers::NONE,
                KeyEventKind::Release,
            )],
        )
        .await,
        None
    );
    assert_eq!(private_scroll(&surface), 2);
    assert!(surface.model.private_feedback.is_some());
}

#[tokio::test]
async fn configured_scroll_binding_precedes_plain_arrow_navigation() {
    let mut config = CliConfig::default();
    config.keybindings.scroll_down = "up".to_string();
    let (mut surface, sender) = test_surface(&config, 80, 16);
    surface.model.history = vec![Arc::<str>::from("recent")];
    surface.model.input = "draft".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    surface
        .model
        .set_presentation_feedback(long_unicode_output("PRIORITY", 36));
    let initial = draw_rows(&mut surface);
    assert!(hint_row(&initial, "Any other input closes").contains("pageup/up"));

    assert_eq!(
        process_inputs(&mut surface, sender, vec![key(KeyCode::Up, KeyModifiers::NONE)]).await,
        None
    );
    assert!(private_scroll(&surface) > 1);
    assert_eq!(surface.model.history_index, None);
    assert_eq!(surface.model.input, "draft");
    assert!(surface.model.private_feedback.is_some());
}

#[tokio::test]
async fn replacing_private_output_resets_the_visible_result() {
    let config = CliConfig::default();
    let (mut surface, sender) = test_surface(&config, 80, 12);
    surface
        .model
        .set_presentation_feedback(long_unicode_output("OLD-RESULT", 32));
    assert!(rendered(&draw_rows(&mut surface)).contains("OLD-RESULT-00"));
    assert_eq!(
        process_inputs(
            &mut surface,
            sender,
            key_events(KeyCode::PageDown, KeyModifiers::NONE, 128),
        )
        .await,
        None
    );
    assert!(rendered(&draw_rows(&mut surface)).contains("END-31"));

    surface
        .model
        .set_presentation_feedback(output("REPLACED-RESULT"));
    let replaced = rendered(&draw_rows(&mut surface));
    assert!(replaced.contains("REPLACED-RESULT"));
    assert!(!replaced.contains("OLD-RESULT"));
}

#[tokio::test]
async fn resize_reflows_around_the_private_reading_anchor() {
    let config = CliConfig::default();
    let (mut surface, sender) = test_surface(&config, 60, 8);
    surface
        .model
        .set_presentation_feedback(long_unicode_output("RESIZE", 36));
    let _ = draw_rows(&mut surface);
    assert_eq!(
        process_inputs(
            &mut surface,
            sender,
            key_events(KeyCode::Down, KeyModifiers::NONE, 5),
        )
        .await,
        None
    );
    let (anchor, old_row) = {
        let feedback = surface.model.private_feedback.as_ref().expect("overlay is open");
        let row = feedback.rows[feedback.scroll].range.clone();
        (row.start, feedback.output.text[row].to_string())
    };

    surface.terminal.backend_mut().resize(100, 18);
    let resized = draw_rows(&mut surface);
    let feedback = surface.model.private_feedback.as_ref().expect("overlay remains open");
    let new_row = &feedback.rows[feedback.scroll].range;
    assert!(new_row.start <= anchor && anchor < new_row.end);
    assert!(feedback.output.text[new_row.clone()].contains(old_row.as_str()));
    assert!(!rendered(&resized).contains("RESIZE-00"));
    assert!(rendered(&resized).contains("pageup/pagedown"));
}

#[test]
fn one_and_two_row_overlays_show_content_first() {
    for height in [3, 4] {
        let config = CliConfig::default();
        let (mut surface, _sender) = test_surface(&config, 80, height);
        surface.model.set_presentation_feedback(output("TINY-CONTENT"));
        let rows = draw_rows(&mut surface);
        assert!(rendered(&rows).contains("TINY-CONTENT"));
        if height == 4 {
            assert!(rendered(&rows).contains("Any other input closes"));
        }
    }
}

#[tokio::test]
async fn cli_api_06_child_inspector_header_leads_with_registered_title() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 80, 14);
    let summary = subagent_summary("child-header", true);
    let view = rcode_protocol::SubagentView {
        summary,
        messages: vec![subagent_message(
            rcode_protocol::Role::Assistant,
            "CHILD-HEADER-BODY",
        )],
        live: Vec::new(),
        metrics: Vec::new(),
        truncated: false,
    };
    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&view.summary.child_agent_id);
    surface.show_subagent(&view);
    let screen = rendered(&draw_rows(&mut surface));
    let line = screen
        .lines()
        .find(|line| line.contains("child-header"))
        .expect("child header is visible");
    let title = line
        .find("Review inherited context")
        .expect("registered title leads the header");
    let role = line.find("researcher").expect("role follows the title");
    let child = line.find("child-header").expect("child ID follows the role");
    assert!(title < role && role < child, "header order: {line:?}\n{screen}");

    let mut untitled = view.clone();
    untitled.summary.title = Some(" \t ".to_string());
    surface.set_subagents(std::slice::from_ref(&untitled.summary));
    surface.show_subagent(&untitled);
    let untitled_screen = rendered(&draw_rows(&mut surface));
    let untitled_line = untitled_screen
        .lines()
        .find(|line| line.contains("child-header"))
        .expect("untitled child header is visible");
    assert!(
        untitled_line.contains("researcher · child-header"),
        "role and ID remain when the title is absent: {untitled_line:?}"
    );
    assert!(!untitled_line.contains("Review inherited context"));
    assert!(!untitled_line.trim_start().starts_with('·'));
}

#[tokio::test]
async fn popup_separators_follow_configured_color_and_keep_body_usable() {
    const SEPARATOR: Color = Color::Rgb(0x12, 0xAB, 0x34);
    let mut config = CliConfig::default();
    config.divider_color = "#12AB34".to_string();

    // Child inspector: pinned title / separator / scrollable body / separator / footer.
    let (mut surface, _) = test_surface(&config, 80, 18);
    let summary = subagent_summary("child-separator", true);
    let view = rcode_protocol::SubagentView {
        summary,
        messages: (0..40)
            .map(|index| {
                subagent_message(
                    rcode_protocol::Role::System,
                    &format!("CHILD-BODY-{index:02}"),
                )
            })
            .collect(),
        live: Vec::new(),
        metrics: Vec::new(),
        truncated: false,
    };
    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&view.summary.child_agent_id);
    surface.show_subagent(&view);

    let rows = draw_rows(&mut surface);
    let buffer = surface.terminal.backend().buffer();
    let separator_rows = colored_separator_rows(buffer, SEPARATOR);
    let title_row = rows
        .iter()
        .position(|row| row.contains("Review inherited context · researcher · child-separator"))
        .expect("pinned child title is visible");
    let task_row = rows
        .iter()
        .position(|row| row.contains("Task: inspect inherited context"))
        .expect("pinned child task is visible");
    let footer_row = rows
        .iter()
        .position(|row| row.contains("Tab/Shift+Tab"))
        .expect("child footer hint is visible");
    assert!(title_row < task_row && task_row < footer_row);
    let popup_separators = separator_rows
        .iter()
        .copied()
        .filter(|&row| row > task_row && row < footer_row)
        .collect::<Vec<_>>();
    assert_eq!(
        popup_separators.len(),
        2,
        "child inspector renders both themed separators around its body:\n{}",
        rendered(&rows)
    );
    let (top_separator, bottom_separator) = (popup_separators[0], popup_separators[1]);
    assert!(is_separator_row_text(&rows[top_separator]));
    assert!(is_separator_row_text(&rows[bottom_separator]));
    assert!(
        rows[top_separator + 1..bottom_separator]
            .iter()
            .any(|row| row.contains("CHILD-BODY-")),
        "scrollable child body sits between the separators:\n{}",
        rendered(&rows)
    );
    assert!(rows[bottom_separator + 1..]
        .join("")
        .contains("Press Esc to close"));

    let header_before = rows[..top_separator].to_vec();
    let footer_before = rows[bottom_separator..].to_vec();
    let body_before = rows[top_separator + 1..bottom_separator].to_vec();
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::PageUp, KeyModifiers::NONE)]).await,
        None
    );
    let scrolled = draw_rows(&mut surface);
    assert_eq!(scrolled[..top_separator], header_before[..]);
    assert_eq!(scrolled[bottom_separator..], footer_before[..]);
    assert_ne!(scrolled[top_separator + 1..bottom_separator], body_before[..]);
    assert_eq!(
        colored_separator_rows(surface.terminal.backend().buffer(), SEPARATOR),
        separator_rows
    );

    // Titleless popup: scrollable body / separator / footer, without a promoted title separator.
    let (mut titleless, _) = test_surface(&config, 80, 12);
    titleless
        .model
        .set_presentation_feedback(long_unicode_output("TITLELESS", 24));
    let rows = draw_rows(&mut titleless);
    let buffer = titleless.terminal.backend().buffer();
    let separator_rows = colored_separator_rows(buffer, SEPARATOR);
    let body_row = rows
        .iter()
        .position(|row| row.contains("TITLELESS-"))
        .expect("titleless popup begins with body content");
    let footer_row = rows
        .iter()
        .position(|row| row.contains("Any other input closes"))
        .expect("titleless popup renders its footer");
    let body_to_footer = separator_rows
        .iter()
        .copied()
        .filter(|&row| body_row < row && row < footer_row)
        .collect::<Vec<_>>();
    assert_eq!(body_to_footer.len(), 1);
    let bottom_separator = body_to_footer[0];
    assert!(is_separator_row_text(&rows[bottom_separator]));
    assert_eq!(
        body_row,
        separator_rows
            .iter()
            .copied()
            .find(|&row| row < body_row)
            .expect("top layout divider remains visible")
            + 1,
        "titleless popup has no top separator before its body:\n{}",
        rendered(&rows)
    );
    let before_scroll = rows[bottom_separator..].to_vec();
    assert_eq!(
        process_inputs_again(
            &mut titleless,
            vec![key(KeyCode::PageDown, KeyModifiers::NONE)],
        )
        .await,
        None
    );
    let scrolled = draw_rows(&mut titleless);
    assert_eq!(scrolled[bottom_separator..], before_scroll[..]);
    assert_ne!(scrolled[body_row..bottom_separator], rows[body_row..bottom_separator]);

    // Tiny heights keep content usable and retain the bottom separator only when it fits.
    let (mut three_rows, _) = test_surface(&config, 80, 8);
    three_rows
        .model
        .set_presentation_feedback(output("TINY-BODY"));
    let rows = draw_rows(&mut three_rows);
    let separator_rows = colored_separator_rows(
        three_rows.terminal.backend().buffer(),
        SEPARATOR,
    );
    let body_row = rows
        .iter()
        .position(|row| row.contains("TINY-BODY"))
        .expect("tiny popup keeps its body");
    let footer_row = rows
        .iter()
        .position(|row| row.contains("Any other input closes"))
        .expect("three-row popup keeps its footer");
    let tiny_separators = separator_rows
        .iter()
        .copied()
        .filter(|&row| body_row < row && row < footer_row)
        .collect::<Vec<_>>();
    assert_eq!(tiny_separators.len(), 1);
    assert!(is_separator_row_text(&rows[tiny_separators[0]]));

    let (mut two_rows, _) = test_surface(&config, 80, 4);
    two_rows
        .model
        .set_presentation_feedback(output("TINY-BODY-TWO"));
    let rows = draw_rows(&mut two_rows);
    let screen = rendered(&rows);
    assert!(screen.contains("TINY-BODY-TWO"), "{screen}");
    assert!(screen.contains("Any other input closes"), "{screen}");
    assert!(
        colored_separator_rows(two_rows.terminal.backend().buffer(), SEPARATOR).is_empty(),
        "content and footer remain usable without a separator at two rows:\n{screen}"
    );
}

#[tokio::test]
async fn inline_notices_coalesce_by_kind_and_preserve_private_reading_position() {
    let config = CliConfig::default();
    let (mut surface, sender) = test_surface(&config, 80, 16);
    let transcript = (0..24)
        .map(|line| format!("BACKGROUND-NOTICE-{line:02}"))
        .collect::<Vec<_>>()
        .join("\n");
    surface
        .write(OutputKind::Content, &transcript, false)
        .await
        .expect("writes background transcript");
    let baseline = draw_rows(&mut surface);

    write_popup(
        &mut surface,
        long_unicode_output("PRIVATE-NOTICE", 24).text,
    )
    .await;
    assert_eq!(
        process_inputs(
            &mut surface,
            sender,
            key_events(KeyCode::Down, KeyModifiers::NONE, 5),
        )
        .await,
        None
    );
    let before_scroll = private_scroll(&surface);
    let rows_before_notices = draw_rows(&mut surface);

    for _ in 0..8 {
        surface
            .write_private_notice(PrivateNoticeKind::HistoryFailure, "HISTORY-FAILURE")
            .await
            .expect("writes history failure notice");
    }

    let rows_with_notices = draw_rows(&mut surface);
    assert_eq!(rows_before_notices, rows_with_notices);
    assert_eq!(private_scroll(&surface), before_scroll);

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::End, KeyModifiers::NONE)]).await,
        None
    );
    let end_screen = rendered(&draw_rows(&mut surface));
    assert_eq!(end_screen.matches("HISTORY-FAILURE").count(), 1);
    let result_end = end_screen.find("END-23").expect("private result tail remains");
    let notice = end_screen.find("HISTORY-FAILURE").expect("notice is inline below result");
    assert!(result_end < notice);

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Esc, KeyModifiers::NONE)]).await,
        None
    );
    let after_close = draw_rows(&mut surface);
    assert_eq!(baseline, after_close);
    assert!(!rendered(&after_close).contains("HISTORY-FAILURE"));

    surface
        .write_private_notice(PrivateNoticeKind::HistoryFailure, "HISTORY-FAILURE")
        .await
        .expect("history failure keeps the private result viewer");
    assert!(surface.model.private_feedback.is_some());
    assert!(rendered(&draw_rows(&mut surface)).contains("HISTORY-FAILURE"));
    assert!(!surface
        .model
        .lines
        .iter()
        .any(|line| line.text.contains("HISTORY-FAILURE")));

}

#[tokio::test]
async fn typed_messages_and_popups_keep_their_explicit_routes() {
    let config = CliConfig::default();
    let history = vec![Arc::<str>::from("existing prompt")];
    let (mut surface, _sender) = test_surface(&config, 88, 14);
    surface.model.history = history.clone();

    let receipt = message_output(
        "{bold}{#00FF00}SAFE-SET-RECEIPT{reset} {{literal}} {unknown}",
    );
    surface
        .write_presentation(None, &receipt)
        .await
        .expect("writes the classified message presentation");
    let receipt_screen = rendered(&draw_rows(&mut surface));
    assert!(receipt_screen.contains("SAFE-SET-RECEIPT"));
    assert!(receipt_screen.contains("{literal}"));
    assert!(receipt_screen.contains("{unknown}"));
    assert!(!receipt_screen.contains("Any other input closes"));
    assert!(surface.model.private_feedback.is_none());
    assert_eq!(surface.model.history, history);
    let receipt_line = surface
        .model
        .lines
        .iter()
        .find(|line| line.text.contains("SAFE-SET-RECEIPT"))
        .expect("message presentation is retained in the transcript");
    assert!(receipt_line.formatted.is_some());
    assert!(receipt_line.rows.is_none(), "formatted messages bypass Markdown");
    assert!(!receipt_line.answer);
    assert!(receipt_line.turn.is_none());
    let receipt_style = cell_with_symbol(surface.terminal.backend().buffer(), "S");
    assert_eq!(receipt_style.fg, Color::Rgb(0, 255, 0));
    assert!(receipt_style.modifier.contains(Modifier::BOLD));

    let error = message_output("{#FF0000}! SAFE-ERROR-RECEIPT");
    surface
        .write_presentation(None, &error)
        .await
        .expect("writes the error message presentation");
    assert!(surface.model.private_feedback.is_none());
    assert_eq!(
        cell_with_symbol(surface.terminal.backend().buffer(), "!").fg,
        Color::Rgb(255, 0, 0)
    );

    let inspection = popup_output("{#00FFFF}INSPECTION-DETAIL");
    surface
        .write_presentation(None, &inspection)
        .await
        .expect("opens the inspection result view");
    let inspection_screen = rendered(&draw_rows(&mut surface));
    assert!(inspection_screen.contains("INSPECTION-DETAIL"));
    assert!(inspection_screen.contains("Any other input closes"));
    assert!(surface.model.private_feedback.is_some());
    assert!(!surface
        .model
        .lines
        .iter()
        .any(|line| line.text.contains("INSPECTION-DETAIL")));

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Esc, KeyModifiers::NONE)]).await,
        None
    );
    let preview = popup_output("{#FFFF00}SAVE-CONFIRMATION-PREVIEW");
    surface
        .write_presentation(None, &preview)
        .await
        .expect("opens the confirmation preview");
    assert!(rendered(&draw_rows(&mut surface)).contains("Any other input closes"));
    assert!(surface.model.private_feedback.is_some());

    let multiline = message_output("MULTI-LINE-RECEIPT\nPRIVATE-DETAIL");
    surface
        .write_presentation(None, &multiline)
        .await
        .expect("keeps message output in the transcript while a popup is open");
    assert!(surface
        .model
        .lines
        .iter()
        .any(|line| line.text.contains("MULTI-LINE-RECEIPT")));
    assert!(surface.model.private_feedback.is_some());
}

#[tokio::test]
async fn operation_receipts_remain_global_and_distinct_while_private_overlay_is_open() {
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 80, 16);
    surface
        .write(OutputKind::Content, "BACKGROUND-OPERATION-TRANSCRIPT", false)
        .await
        .expect("writes the background transcript");
    write_popup(
        &mut surface,
        long_unicode_output("PRIVATE-OPERATION-OVERLAY", 24).text,
    )
    .await;
    assert_eq!(
        process_inputs_again(
            &mut surface,
            key_events(KeyCode::Down, KeyModifiers::NONE, 5),
        )
        .await,
        None
    );
    let before_scroll = private_scroll(&surface);
    let before_cursor = surface.model.cursor;
    let rows_before_receipts = draw_rows(&mut surface);
    let receipt = "[you · tui] session settings updated";

    for step in 1..=2 {
        write_operation_at(
            &mut surface,
            step,
            OutputKind::Notice,
            receipt,
            "session.model.update",
            ActivityStatus::Succeeded,
            "[you · tui]".len(),
        )
        .await;
    }

    assert!(surface.model.private_feedback.is_some());
    assert_eq!(private_scroll(&surface), before_scroll);
    assert_eq!(surface.model.cursor, before_cursor);
    assert_eq!(draw_rows(&mut surface), rows_before_receipts);
    assert_eq!(
        surface
            .model
            .global_notices
            .entries
            .iter()
            .flat_map(|entry| entry.lines.iter())
            .filter(|line| line.text == receipt)
            .count(),
        2
    );

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::End, KeyModifiers::NONE)]).await,
        None
    );
    let end_screen = rendered(&draw_rows(&mut surface));
    assert!(end_screen.contains("END-23"), "the private result tail remains visible");
    assert!(
        !end_screen.contains(receipt),
        "operation receipts are never copied into the private overlay:\n{end_screen}"
    );
    assert_eq!(end_screen.matches(receipt).count(), 0);
    assert_eq!(surface.model.cursor, before_cursor);

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Esc, KeyModifiers::NONE)]).await,
        None
    );
    assert!(surface.model.private_feedback.is_none());
    let closed_screen = rendered(&draw_rows(&mut surface));
    assert_eq!(closed_screen.matches(receipt).count(), 1);
    assert!(closed_screen.contains(&format!("{}{receipt} (2x)", receipt_prefix(2))));
    assert!(!closed_screen.contains(&receipt_prefix(1)));
}

#[tokio::test]
async fn operation_messages_preserve_manual_reading_and_session_isolation() {
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 80, 16);
    let focused = SessionId::new("private-row-focused");
    let parked = SessionId::new("private-row-parked");
    surface.model.focus_session(Some(&focused));

    let transcript = (0..36)
        .map(|line| format!("SESSION-ROW-{line:02}"))
        .collect::<Vec<_>>()
        .join("\n");
    surface
        .write(OutputKind::Content, &transcript, false)
        .await
        .expect("writes the focused transcript");
    let _ = draw_rows(&mut surface);
    assert_eq!(
        process_inputs_again(
            &mut surface,
            vec![key(KeyCode::PageUp, KeyModifiers::NONE)],
        )
        .await,
        None
    );
    let manually_read = draw_rows(&mut surface);
    let reading = surface.model.reading;
    assert!(matches!(
        reading,
        transcript_reading::TranscriptReading::Manual(_)
    ));

    for (step, (kind, text, notification_kind, status, prefix_len)) in [
        (
            OutputKind::Notice,
            "[you · tui] config reloaded: v1 -> v2",
            "config.reload",
            ActivityStatus::Succeeded,
            "[you · tui]".len(),
        ),
        (
            OutputKind::Notice,
            "[rpc #2] config reloaded: v2 -> v3",
            "config.reload",
            ActivityStatus::Succeeded,
            "[rpc #2]".len(),
        ),
        (
            OutputKind::Error,
            "[file watcher] config reload failed",
            "config.reload",
            ActivityStatus::Failed,
            "[file watcher]".len(),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        write_operation_at(
            &mut surface,
            step as i64 + 1,
            kind,
            text,
            notification_kind,
            status,
            prefix_len,
        )
        .await;
        assert!(surface.model.private_feedback.is_none());
    }
    let operation_lines = surface
        .model
        .global_notices
        .entries
        .iter()
        .flat_map(|entry| entry.lines.iter())
        .filter(|line| line.text.contains("config reload"))
        .collect::<Vec<_>>();
    assert_eq!(operation_lines.len(), 3);
    assert!(operation_lines
        .iter()
        .all(|line| line.notification_kind == Some("config.reload")));
    assert!(surface.model.lines.iter().all(|line| !line.text.contains("config reload")));
    assert_eq!(surface.model.reading, reading);
    assert_eq!(draw_rows(&mut surface), manually_read);

    surface.model.focus_session(Some(&parked));
    let parked_screen = rendered(&draw_rows(&mut surface));
    assert!(parked_screen.contains("[you · tui] config reloaded: v1 -> v2"));
    assert!(parked_screen.contains("[rpc #2] config reloaded: v2 -> v3"));
    assert!(parked_screen.contains("[file watcher] config reload failed"));
    surface.model.focus_session(Some(&focused));
    assert_eq!(surface.model.reading, reading);
    assert_eq!(draw_rows(&mut surface), manually_read);

    assert_eq!(
        process_inputs_again(
            &mut surface,
            key_events(KeyCode::PageDown, KeyModifiers::NONE, 32),
        )
        .await,
        None
    );
    let tail = rendered(&draw_rows(&mut surface));
    for notice in [
        "[you · tui] config reloaded: v1 -> v2",
        "[rpc #2] config reloaded: v2 -> v3",
        "[file watcher] config reload failed",
    ] {
        assert_eq!(tail.matches(notice).count(), 1);
    }
    assert!(!tail.contains("Any other input closes"));
    for notice in [
        "[you · tui] config reloaded: v1 -> v2",
        "[rpc #2] config reloaded: v2 -> v3",
        "[file watcher] config reload failed",
    ] {
        assert!(surface
            .model
            .global_notices
            .entries
            .iter()
            .flat_map(|entry| entry.lines.iter())
            .any(|line| line.text == notice));
    }
    assert!(surface
        .model
        .global_notices
        .entries
        .iter()
        .flat_map(|entry| entry.lines.iter())
        .any(|line| {
            line.text == "[file watcher] config reload failed"
                && line.kind.style().fg == Some(Color::Red)
        }));
}

fn click_event() -> Event {
    Event::Mouse(MouseEvent {
        kind: MouseEventKind::Down(MouseButton::Left),
        column: 1,
        row: 1,
        modifiers: KeyModifiers::NONE,
    })
}

fn click_input() -> TerminalInput {
    event_input(click_event())
}
#[tokio::test]
async fn caller_policies_route_key_paste_and_click_once() {
    let mut config = CliConfig::default();
    config.enable_mouse_scroll = true;

    let (mut other_input, sender) = test_surface(&config, 120, 16);
    other_input
        .model
        .set_presentation_feedback(output("PRIVATE-OTHER-INPUT"));
    let _ = draw_rows(&mut other_input);
    let paste = "α\nβ";
    let click = click_event();
    let printable = KeyEvent::new(KeyCode::Char('x'), KeyModifiers::NONE);
    let submit = KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE);
    assert_eq!(
        process_inputs(
            &mut other_input,
            sender,
            vec![
                event_input(click),
                event_input(Event::Key(printable)),
                event_input(Event::Paste(paste.to_string())),
                event_input(Event::Key(submit)),
            ],
        )
        .await,
        Some(InputEvent::SubmittedLine {
            line: format!("x{paste}"),
            preview_generation: None,
        })
    );
    assert!(other_input.model.private_feedback.is_none());
    assert_eq!(other_input.model.input, "");

    let (mut designated, sender) = test_surface(&config, 120, 16);
    let (policy, designated_events) =
        policy_with_handler(Some(OverlayDismiss::default()));
    let designated_hint = policy.hint();
    designated
        .model
        .show_overlay(output("PRIVATE-DESIGNATED"), policy);
    assert!(rendered(&draw_rows(&mut designated)).contains(&designated_hint));
    let escape = Event::Key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));
    assert_eq!(
        process_inputs(&mut designated, sender, vec![event_input(escape.clone())]).await,
        None
    );
    assert!(designated_events
        .lock()
        .expect("overlay event list is available")
        .is_empty());
    assert!(designated.model.private_feedback.is_none());

    let (policy, routed_events) = policy_with_handler(Some(OverlayDismiss::default()));
    designated
        .model
        .show_overlay(output("PRIVATE-DESIGNATED"), policy);
    let printable = KeyEvent::new(KeyCode::Char('x'), KeyModifiers::NONE);
    let paste = "routed\npaste";
    let click = click_event();
    assert_eq!(
        process_inputs_again(
            &mut designated,
            vec![
                event_input(Event::Key(printable.clone())),
                event_input(Event::Paste(paste.to_string())),
                event_input(click.clone()),
            ],
        )
        .await,
        None
    );
    assert_eq!(
        *routed_events
            .lock()
            .expect("overlay event list is available"),
        vec![
            Event::Key(printable),
            Event::Paste(paste.to_string()),
            click,
        ]
    );
    assert!(designated.model.private_feedback.is_some());
    assert_eq!(designated.model.input, "");

    let (mut disabled, sender) = test_surface(&config, 120, 16);
    let (policy, disabled_events) = policy_with_handler(None);
    let disabled_hint = policy.hint();
    disabled
        .model
        .show_overlay(output("PRIVATE-DISABLED"), policy);
    assert!(rendered(&draw_rows(&mut disabled)).contains(&disabled_hint));
    let escape = KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE);
    let modifier_only = KeyEvent::new(
        KeyCode::Modifier(crossterm::event::ModifierKeyCode::LeftShift),
        KeyModifiers::SHIFT,
    );
    let modified_up = KeyEvent::new(KeyCode::Up, KeyModifiers::SHIFT);
    let paste = "disabled\npaste";
    let click = click_event();
    assert_eq!(
        process_inputs(
            &mut disabled,
            sender,
            vec![
                event_input(Event::Key(modifier_only)),
                event_input(Event::Key(escape.clone())),
                event_input(Event::Key(modified_up.clone())),
                event_input(Event::Paste(paste.to_string())),
                event_input(click.clone()),
            ],
        )
        .await,
        None
    );
    assert_eq!(
        *disabled_events
            .lock()
            .expect("overlay event list is available"),
        vec![
            Event::Key(escape),
            Event::Key(modified_up),
            Event::Paste(paste.to_string()),
            click,
        ]
    );
    assert!(disabled.model.private_feedback.is_some());
    assert_eq!(private_scroll(&disabled), 0);
    assert_eq!(disabled.model.input, "");
    assert_eq!(disabled.model.history_index, None);
}


fn cell_with_symbol<'a>(buffer: &'a Buffer, symbol: &str) -> &'a Cell {
    for y in 0..buffer.area.height {
        let mut x = 0;
        while x < buffer.area.width {
            if let Some(cell) = buffer.cell((x, y)) {
                if cell.symbol() == symbol {
                    return cell;
                }
                x += visible_cell_width(cell.symbol(), buffer.area.width - x);
            } else {
                x += 1;
            }
        }
    }
    panic!("missing rendered cell {symbol:?}");
}

#[tokio::test]
async fn quota_and_balance_popups_stay_private_and_preserve_plain_fallback() {
    let (mut surface, _) = test_surface(&CliConfig::default(), 88, 14);
    let mut usage = Presentation::popup("Provider usage\n");
    usage.push_literal("physical{unsafe}");
    usage.template.push_str(" — ready\n  Requests {#DD3333}[#########-]{reset} used: 90.0%");
    let usage = CommandOutput::presented(usage, false);
    assert!(usage.content.contains("physical{unsafe}"));
    assert!(usage.content.contains("[#########-]"));
    assert!(!usage.content.contains("#DD3333"));
    surface.write_presentation(None, &usage).await.expect("opens quota popup");
    let screen = rendered(&draw_rows(&mut surface));
    assert!(screen.contains("physical{unsafe}"));
    assert!(screen.contains("Requests"));
    assert_eq!(cell_with_symbol(surface.terminal.backend().buffer(), "#").fg, Color::Rgb(0xDD, 0x33, 0x33));
    assert!(surface.model.private_feedback.is_some());
    assert!(!surface.model.lines.iter().any(|line| line.text.contains("physical{unsafe}")));

    process_inputs_again(&mut surface, vec![key(KeyCode::Esc, KeyModifiers::NONE)]).await;
    let balance = CommandOutput::presented(Presentation::popup(
        "Provider balance\ngroup — strategy: least_sessions, sessions: 2\n  member — Cooldown, sessions: 2",
    ), false);
    assert!(balance.content.contains("Cooldown"));
    surface.write_presentation(None, &balance).await.expect("opens balance popup");
    assert!(rendered(&draw_rows(&mut surface)).contains("Cooldown"));
    assert!(surface.model.private_feedback.is_some());
    assert!(!surface.model.lines.iter().any(|line| line.text.contains("Cooldown")));
}

#[tokio::test]
async fn status_styles_wrap_and_literal_values_remain_inert_in_both_routes() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 88, 14);
    let mut popup = Presentation::popup(format!(
        "{{bold}}{{#00FF00}}POPUP-STYLE {}Z{{reset}} {{unknown}}\n",
        "x".repeat(100)
    ));
    popup.push_literal("{red} @界🙂\u{1b}\u{2028}");
    let popup = CommandOutput::presented(popup, false);
    surface
        .write_presentation(None, &popup)
        .await
        .expect("writes a styled popup");
    let popup_screen = rendered(&draw_rows(&mut surface));
    let popup_flat = popup_screen.replace('\n', "");
    assert!(popup_flat.contains("POPUP-STYLE"));
    assert!(popup_flat.contains("{unknown}"));
    assert!(popup_flat.contains("{red} @界🙂"));
    assert!(popup_flat.contains("\\u{1b}"));
    assert!(popup_flat.contains("\\u{2028}"));
    assert!(surface.model.private_feedback.is_some());
    let popup_buffer = surface.terminal.backend().buffer();
    let wrapped_style = cell_with_symbol(popup_buffer, "Z");
    assert_eq!(wrapped_style.fg, Color::Rgb(0, 255, 0));
    assert!(wrapped_style.modifier.contains(Modifier::BOLD));
    let literal = cell_with_symbol(popup_buffer, "@");
    assert_eq!(literal.fg, Color::Reset);
    assert!(!literal.modifier.contains(Modifier::BOLD));

    let focused = SessionId::new("presentation-focused");
    let background = SessionId::new("presentation-background");
    surface.model.focus_session(Some(&focused));
    assert!(
        surface.model.private_feedback.is_none(),
        "a popup is discarded when its focused session changes"
    );
    let mut background_popup = Presentation::popup("BACKGROUND-POPUP");
    background_popup.push_literal(" is not shown");
    let background_popup = CommandOutput::presented(background_popup, false);
    surface
        .write_presentation(Some(&background), &background_popup)
        .await
        .expect("ignores a popup for an unfocused session");
    assert!(surface.model.private_feedback.is_none());

    let mut message = Presentation::message(format!(
        "{{bold}}{{#00FF00}}STREAM-STYLE {}Z{{reset}} {{missing}}",
        "s".repeat(100)
    ));
    message.push_literal(" @{not-a-tag} café");
    let message = CommandOutput::presented(message, false);
    surface
        .write_presentation(Some(&background), &message)
        .await
        .expect("writes to the exact background session transcript");
    assert!(!surface
        .model
        .lines
        .iter()
        .any(|line| line.text.contains("STREAM-STYLE")));
    assert!(surface.model.session_transcripts[&background.0]
        .lines
        .iter()
        .any(|line| line.text.contains("STREAM-STYLE")));
    surface.model.focus_session(Some(&background));
    let stream_screen = rendered(&draw_rows(&mut surface));
    assert!(stream_screen.contains("STREAM-STYLE"));
    assert!(stream_screen.contains("{missing}"));
    assert!(
        stream_screen.contains("{not-a-tag} café"),
        "rendered message stream:\n{stream_screen}"
    );
    let stream_buffer = surface.terminal.backend().buffer();
    let wrapped_style = cell_with_symbol(stream_buffer, "Z");
    assert_eq!(wrapped_style.fg, Color::Rgb(0, 255, 0));
    assert!(wrapped_style.modifier.contains(Modifier::BOLD));
    let literal = cell_with_symbol(stream_buffer, "@");
    assert_eq!(literal.fg, Color::Reset);
    assert!(!literal.modifier.contains(Modifier::BOLD));
    assert!(
        surface
            .model
            .lines
            .iter()
            .all(|line| !line.answer && line.turn.is_none()),
        "message output is not counted as an assistant turn"
    );
}

#[tokio::test]
async fn queued_and_fresh_tui_submissions_keep_receipt_generations() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 80, 14);
    let (sender, keys) = mpsc::unbounded_channel();
    surface.keys = keys;

    surface.model.input = "/config save confirm queued".to_string();
    let queued_generation = *surface
        .input_preview_generation
        .lock()
        .expect("input preview generation lock is not poisoned");
    let queued = terminal_input_from_event_with_generation(
        Event::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
        queued_generation,
    )
    .expect("captures a queued Enter submission");
    assert!(sender.send(queued).is_ok());

    surface.set_input_preview_generation(Some(41));
    assert_eq!(
        surface.next_input().await.expect("pre-preview input event"),
        Some(InputEvent::SubmittedLine {
            line: "/config save confirm queued".to_string(),
            preview_generation: None,
        })
    );

    surface.model.input = "/help".to_string();
    let fresh_generation = *surface
        .input_preview_generation
        .lock()
        .expect("input preview generation lock is not poisoned");
    let fresh = terminal_input_from_event_with_generation(
        Event::Key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
        fresh_generation,
    )
    .expect("captures a post-preview Enter submission");
    assert!(sender.send(fresh).is_ok());
    assert_eq!(
        surface.next_input().await.expect("post-preview input event"),
        Some(InputEvent::SubmittedLine {
            line: "/help".to_string(),
            preview_generation: Some(41),
        })
    );
}

#[tokio::test]
async fn printable_key_and_paste_dismiss_and_submit_once() {
    let config = CliConfig::default();
    let (mut typed_surface, typed_sender) = test_surface(&config, 80, 14);
    typed_surface
        .model
        .set_presentation_feedback(output("PRIVATE-KEY-RESULT"));
    let _ = draw_rows(&mut typed_surface);
    assert_eq!(
        process_inputs(
            &mut typed_surface,
            typed_sender,
            vec![
                key(KeyCode::Char('x'), KeyModifiers::NONE),
                key(KeyCode::Enter, KeyModifiers::NONE),
            ],
        )
        .await,
        Some(InputEvent::SubmittedLine {
            line: "x".to_string(),
            preview_generation: None,
        })
    );
    assert!(!rendered(&draw_rows(&mut typed_surface)).contains("PRIVATE-KEY-RESULT"));
    assert_eq!(typed_surface.next_input().await.expect("closed input"), None);

    let (mut paste_surface, paste_sender) = test_surface(&config, 80, 14);
    paste_surface
        .model
        .set_presentation_feedback(output("PRIVATE-PASTE-RESULT"));
    let _ = draw_rows(&mut paste_surface);
    let pasted = "α\nβ";
    let paste = terminal_input_from_event(Event::Paste(pasted.to_string()))
        .expect("terminal paste event converts");
    assert_eq!(
        process_inputs(
            &mut paste_surface,
            paste_sender,
            vec![paste, key(KeyCode::Enter, KeyModifiers::NONE)],
        )
        .await,
        Some(InputEvent::SubmittedLine {
            line: pasted.to_string(),
            preview_generation: None,
        })
    );
    assert!(!rendered(&draw_rows(&mut paste_surface)).contains("PRIVATE-PASTE-RESULT"));
    assert_eq!(paste_surface.next_input().await.expect("closed input"), None);
}


#[tokio::test]
async fn captured_click_dismisses_then_routes_later_input_once() {
    let mut config = CliConfig::default();
    config.enable_mouse_scroll = true;
    let (mut surface, sender) = test_surface(&config, 80, 14);
    let transcript = (0..36)
        .map(|line| format!("CLICK-BACKGROUND-{line:02}"))
        .collect::<Vec<_>>()
        .join("\n");
    surface
        .write(OutputKind::Content, &transcript, false)
        .await
        .expect("writes background transcript");
    let baseline = draw_rows(&mut surface);

    surface.model.set_presentation_feedback(output("PRIVATE-CLICK-RESULT"));
    let _ = draw_rows(&mut surface);
    let mut inputs = vec![click_input()];
    inputs.extend(wheel_events(true, 1));
    inputs.push(key(KeyCode::Char('q'), KeyModifiers::CONTROL));
    assert_eq!(
        process_inputs(&mut surface, sender, inputs).await,
        Some(InputEvent::Quit)
    );
    let after = draw_rows(&mut surface);
    let screen = rendered(&after);
    assert_ne!(baseline, after);
    assert!(screen.contains("CLICK-BACKGROUND"));
    assert!(!screen.contains("PRIVATE-CLICK-RESULT"));
    assert_eq!(surface.next_input().await.expect("closed input"), None);
}

#[tokio::test]
async fn ignored_key_dismisses_private_view_without_a_synthetic_input() {
    let mut config = CliConfig::default();
    config.enable_mouse_scroll = true;
    let (mut surface, sender) = test_surface(&config, 80, 14);
    surface.model.set_presentation_feedback(output("PRIVATE-IGNORED-RESULT"));
    let _ = draw_rows(&mut surface);
    let result = process_inputs(
        &mut surface,
        sender,
        vec![
            key(KeyCode::F(12), KeyModifiers::NONE),
            TerminalInput::MouseScroll(false),
        ],
    )
    .await;
    assert_eq!(result, None);
    let screen = rendered(&draw_rows(&mut surface));
    assert!(!screen.contains("PRIVATE-IGNORED-RESULT"));
}

#[tokio::test]
async fn private_scrolling_does_not_move_or_record_background_transcript() {
    let config = CliConfig::default();
    let (mut surface, sender) = test_surface(&config, 80, 16);
    let transcript = (0..36)
        .map(|line| format!("BACKGROUND-{line:02}"))
        .collect::<Vec<_>>()
        .join("\n");
    surface
        .write(OutputKind::Content, &transcript, false)
        .await
        .expect("writes transcript content");
    let baseline = draw_rows(&mut surface);

    surface
        .model
        .set_presentation_feedback(long_unicode_output("PRIVATE-ONLY", 36));
    let _ = draw_rows(&mut surface);
    let mut inputs = key_events(KeyCode::PageDown, KeyModifiers::NONE, 16);
    inputs.extend(key_events(KeyCode::PageUp, KeyModifiers::NONE, 16));
    inputs.push(key(KeyCode::Char('q'), KeyModifiers::CONTROL));
    assert_eq!(
        process_inputs(&mut surface, sender, inputs).await,
        Some(InputEvent::Quit)
    );
    let after = draw_rows(&mut surface);
    assert_eq!(baseline, after);
    assert!(!rendered(&after).contains("PRIVATE-ONLY"));
}
#[tokio::test]
async fn notification_filter_hot_reprojects_transcript_and_open_overlay() {
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 80, 16);
    surface
        .write(OutputKind::Content, "BEFORE-NOTIFICATION", false)
        .await
        .expect("writes transcript before notification");
    write_operation_at(
        &mut surface,
        1,
        OutputKind::Notice,
        "HIDDEN-TRANSCRIPT-NOTIFICATION",
        "config.reload",
        ActivityStatus::Succeeded,
        0,
    )
    .await;
    surface
        .write(OutputKind::Content, "AFTER-NOTIFICATION", false)
        .await
        .expect("writes transcript after notification");

    let mut filtered = config.clone();
    filtered.hidden_notifications = vec!["config.*".to_string()];
    surface
        .model
        .set_config(&filtered, &SharedFrontendTemplates::default(), false);
    let transcript = surface
        .model
        .transcript_visual_lines(80)
        .into_iter()
        .map(|line| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        transcript,
        vec!["BEFORE-NOTIFICATION", "AFTER-NOTIFICATION"],
        "filtering removes the notification and its generated spacer"
    );
    assert!(surface.model.global_notices.entries.iter().any(|entry| {
        entry.lines.iter().any(|line| {
            line.text == "HIDDEN-TRANSCRIPT-NOTIFICATION"
                && line.notification_kind == Some("config.reload")
        })
    }));

    let transcript_screen = rendered(&draw_rows(&mut surface));
    assert!(!transcript_screen.contains("HIDDEN-TRANSCRIPT-NOTIFICATION"));
    assert!(transcript_screen.contains("BEFORE-NOTIFICATION"));
    assert!(transcript_screen.contains("AFTER-NOTIFICATION"));
    write_popup(
        &mut surface,
        long_unicode_output("FILTER-OVERLAY", 24).text,
    )
    .await;
    let overlay_before = draw_rows(&mut surface);
    write_operation_at(
        &mut surface,
        2,
        OutputKind::Notice,
        "HIDDEN-OVERLAY-NOTIFICATION",
        "config.set",
        ActivityStatus::Succeeded,
        0,
    )
    .await;
    write_operation_at(
        &mut surface,
        3,
        OutputKind::Notice,
        "VISIBLE-OVERLAY-NOTIFICATION",
        "session.create",
        ActivityStatus::Succeeded,
        0,
    )
    .await;
    let rows = draw_rows(&mut surface);
    assert_eq!(rows, overlay_before, "operation notices never redraw the overlay");
    assert!(rendered(&rows).contains("FILTER-OVERLAY"));
    assert!(!rendered(&rows).contains("HIDDEN-OVERLAY-NOTIFICATION"));
    assert!(!rendered(&rows).contains("VISIBLE-OVERLAY-NOTIFICATION"));
    let feedback = surface.model.private_feedback.as_mut().expect("overlay stays open");
    feedback.navigate(ScrollMotion::First);
    let reading_anchor = feedback.current_anchor();
    let overlay_after_navigation = draw_rows(&mut surface);

    surface
        .model
        .set_config(&config, &SharedFrontendTemplates::default(), false);
    let rows = draw_rows(&mut surface);
    let feedback = surface.model.private_feedback.as_ref().expect("overlay stays open");
    assert!(feedback.pending_anchor.is_none());
    assert!(matches!(
        (feedback.current_anchor(), reading_anchor),
        (Some(current), Some(reading))
            if current.source == reading.source && current.byte == reading.byte
    ));
    assert_eq!(rows, overlay_after_navigation);
    assert!(!rendered(&rows).contains("HIDDEN-OVERLAY-NOTIFICATION"));
    assert!(!rendered(&rows).contains("VISIBLE-OVERLAY-NOTIFICATION"));
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Esc, KeyModifiers::NONE)]).await,
        None
    );
    let chat = rendered(&draw_rows(&mut surface));
    assert!(chat.contains("HIDDEN-OVERLAY-NOTIFICATION"));
    assert!(chat.contains("VISIBLE-OVERLAY-NOTIFICATION"));
    assert!(chat.contains("HIDDEN-TRANSCRIPT-NOTIFICATION"));
}

#[tokio::test]
async fn global_notifications_group_across_severities_at_content_boundaries() {
    let config = CliConfig::default();
    assert_eq!(config.notification_grouping, NotificationGrouping::Global);
    let (mut surface, _sender) = test_surface(&config, 80, 20);
    surface
        .write(OutputKind::Content, "CONTENT-BEFORE", false)
        .await
        .expect("writes content before global notifications");
    write_operation_at(
        &mut surface,
        1,
        OutputKind::Error,
        "R-GLOBAL",
        "test.global",
        ActivityStatus::Failed,
        0,
    )
    .await;
    write_operation_at(
        &mut surface,
        2,
        OutputKind::Notice,
        "Y-GLOBAL-1",
        "test.global",
        ActivityStatus::Succeeded,
        0,
    )
    .await;
    write_operation_at(
        &mut surface,
        3,
        OutputKind::Notice,
        "Y-GLOBAL-2",
        "test.global",
        ActivityStatus::Succeeded,
        0,
    )
    .await;
    surface
        .write(OutputKind::Content, "CONTENT-AFTER", false)
        .await
        .expect("writes content after global notifications");

    assert_eq!(
        notification_transcript_rows(&surface, 80),
        vec![
            "CONTENT-BEFORE".to_string(),
            String::new(),
            format!("{}R-GLOBAL", receipt_prefix(1)),
            format!("{}Y-GLOBAL-1", receipt_prefix(2)),
            format!("{}Y-GLOBAL-2", receipt_prefix(3)),
            String::new(),
            "CONTENT-AFTER".to_string(),
        ]
    );

    let screen = draw_rows(&mut surface);
    let row = |needle: &str| {
        screen
            .iter()
            .position(|row| row.contains(needle))
            .expect("notification content is visible on TestBackend")
    };
    let before = row("CONTENT-BEFORE");
    let red = row("R-GLOBAL");
    let yellow_one = row("Y-GLOBAL-1");
    let yellow_two = row("Y-GLOBAL-2");
    let after = row("CONTENT-AFTER");
    assert_eq!(screen[before + 1], "");
    assert_eq!(red, before + 2);
    assert_eq!(yellow_one, red + 1);
    assert_eq!(yellow_two, yellow_one + 1);
    assert_eq!(screen[yellow_two + 1], "");
    assert_eq!(after, yellow_two + 2);
    let buffer = surface.terminal.backend().buffer();
    let red_x = screen[red]
        .find("R-GLOBAL")
        .expect("red notification text is rendered") as u16
        + 1;
    let red_cell = buffer
        .cell((red_x, red as u16))
        .expect("red notification start is in the TestBackend buffer");
    assert_eq!(red_cell.symbol(), "R");
    assert_eq!(red_cell.fg, Color::Indexed(210));
    let yellow_x = screen[yellow_one]
        .find("Y-GLOBAL-1")
        .expect("yellow notification text is rendered") as u16
        + 1;
    let yellow_cell = buffer
        .cell((yellow_x, yellow_one as u16))
        .expect("yellow notification start is in the TestBackend buffer");
    assert_eq!(yellow_cell.symbol(), "Y");
    assert_eq!(yellow_cell.fg, Color::Indexed(108));
}

#[tokio::test]
async fn notification_grouping_hot_reprojects_filtered_rows_and_preserves_authored_blanks() {
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 80, 20);
    write_operation_at(
        &mut surface,
        1,
        OutputKind::Error,
        "R-GLOBAL-1",
        "global.visible",
        ActivityStatus::Failed,
        0,
    )
    .await;
    write_operation_at(
        &mut surface,
        2,
        OutputKind::Notice,
        "H-HIDDEN-GLOBAL",
        "global.hidden",
        ActivityStatus::Succeeded,
        0,
    )
    .await;
    write_operation_at(
        &mut surface,
        3,
        OutputKind::Notice,
        "Y-GLOBAL-2",
        "global.visible",
        ActivityStatus::Succeeded,
        0,
    )
    .await;
    surface
        .write(
            OutputKind::Notice,
            "N-NORMAL-1\n\nN-NORMAL-MIDDLE",
            false,
        )
        .await
        .expect("writes a normal notification with an authored blank line");
    surface
        .write(OutputKind::Error, "E-NORMAL-2", false)
        .await
        .expect("writes a normal error notification");
    write_operation_at(
        &mut surface,
        4,
        OutputKind::Notice,
        "Y-GLOBAL-3",
        "global.visible",
        ActivityStatus::Succeeded,
        0,
    )
    .await;

    let retained_before = merged_block_lines(&surface)
        .iter()
        .filter(|line| line.block.is_some())
        .map(|line| line.text.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        retained_before,
        vec![
            "R-GLOBAL-1",
            "H-HIDDEN-GLOBAL",
            "Y-GLOBAL-2",
            "N-NORMAL-1",
            "",
            "N-NORMAL-MIDDLE",
            "E-NORMAL-2",
            "Y-GLOBAL-3",
        ]
    );

    let prefixed = |step: i64, text: &str| format!("{}{text}", receipt_prefix(step));
    let cases: [(NotificationGrouping, Vec<String>); 4] = [
        (
            NotificationGrouping::Global,
            vec![
                prefixed(1, "R-GLOBAL-1"),
                prefixed(3, "Y-GLOBAL-2"),
                String::new(),
                "N-NORMAL-1".to_string(),
                String::new(),
                "N-NORMAL-MIDDLE".to_string(),
                String::new(),
                "E-NORMAL-2".to_string(),
                String::new(),
                prefixed(4, "Y-GLOBAL-3"),
                String::new(),
            ],
        ),
        (
            NotificationGrouping::Normal,
            vec![
                prefixed(1, "R-GLOBAL-1"),
                String::new(),
                prefixed(3, "Y-GLOBAL-2"),
                String::new(),
                "N-NORMAL-1".to_string(),
                String::new(),
                "N-NORMAL-MIDDLE".to_string(),
                "E-NORMAL-2".to_string(),
                String::new(),
                prefixed(4, "Y-GLOBAL-3"),
                String::new(),
            ],
        ),
        (
            NotificationGrouping::All,
            vec![
                prefixed(1, "R-GLOBAL-1"),
                prefixed(3, "Y-GLOBAL-2"),
                "N-NORMAL-1".to_string(),
                String::new(),
                "N-NORMAL-MIDDLE".to_string(),
                "E-NORMAL-2".to_string(),
                prefixed(4, "Y-GLOBAL-3"),
                String::new(),
            ],
        ),
        (
            NotificationGrouping::None,
            vec![
                prefixed(1, "R-GLOBAL-1"),
                String::new(),
                prefixed(3, "Y-GLOBAL-2"),
                String::new(),
                "N-NORMAL-1".to_string(),
                String::new(),
                "N-NORMAL-MIDDLE".to_string(),
                String::new(),
                "E-NORMAL-2".to_string(),
                String::new(),
                prefixed(4, "Y-GLOBAL-3"),
                String::new(),
            ],
        ),
    ];
    for (grouping, expected) in cases {
        let mut updated = config.clone();
        updated.hidden_notifications = vec!["global.hidden".to_string()];
        updated.notification_grouping = grouping;
        surface
            .model
            .set_config(&updated, &SharedFrontendTemplates::default(), false);

        assert_eq!(
            notification_transcript_rows(&surface, 80),
            expected,
            "unexpected projection for {grouping:?}"
        );
        let retained_after = merged_block_lines(&surface)
            .iter()
            .filter(|line| line.block.is_some())
            .map(|line| line.text.clone())
            .collect::<Vec<_>>();
        assert_eq!(retained_after, retained_before);
        assert!(
            merged_block_lines(&surface)
                .iter()
                .any(|line| line.text == "H-HIDDEN-GLOBAL"),
            "filtering hides projection without deleting the retained notification"
        );
    }
}

#[tokio::test]
async fn repeated_operation_notices_fold_with_gray_counts_and_preserve_styles() {
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 80, 12);
    let prefix_len = "[you · tui]".len();
    for step in 1..=2 {
        write_operation_at(
            &mut surface,
            step,
            OutputKind::Notice,
            "[you · tui] MODEL-BODY",
            "model.catalog.refresh",
            ActivityStatus::Succeeded,
            prefix_len,
        )
        .await;
    }
    for step in 3..=5 {
        write_operation_at(
            &mut surface,
            step,
            OutputKind::Error,
            "[you · tui] CONFIG-BODY",
            "config.reload",
            ActivityStatus::Failed,
            prefix_len,
        )
        .await;
    }

    let rows = surface.model.transcript_visual_lines(80);
    let texts = rows
        .iter()
        .map(|line| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        texts,
        vec![
            format!("{}[you · tui] MODEL-BODY (2x)", receipt_prefix(2)),
            format!("{}[you · tui] CONFIG-BODY (3x)", receipt_prefix(5)),
            String::new(),
        ]
    );
    let model_prefix = receipt_prefix(2);
    let config_prefix = receipt_prefix(5);
    let hms = model_prefix.trim_end();
    assert_eq!(hms.len(), 8, "the receipt prefix is 24-hour HH:mm:ss");
    assert_eq!(&hms[2..3], ":");
    assert_eq!(&hms[5..6], ":");
    assert!(hms
        .bytes()
        .enumerate()
        .all(|(index, byte)| index == 2 || index == 5 || byte.is_ascii_digit()));
    assert!(hms[..2].parse::<u8>().expect("hour digits") <= 23);
    assert_eq!(projected_fg_at(&rows[0], &model_prefix), Color::DarkGray);
    assert_eq!(projected_fg_at(&rows[0], "[you · tui]"), Color::Yellow);
    assert_eq!(projected_fg_at(&rows[0], "MODEL-BODY"), Color::Indexed(108));
    assert_eq!(projected_fg_at(&rows[0], " (2x)"), Color::DarkGray);
    assert!(rows[0].spans.iter().any(|span| span.content == " (2x)"));
    assert_eq!(projected_fg_at(&rows[1], &config_prefix), Color::DarkGray);
    assert_eq!(projected_fg_at(&rows[1], "[you · tui]"), Color::Red);
    assert_eq!(projected_fg_at(&rows[1], "CONFIG-BODY"), Color::Indexed(210));
    assert_eq!(projected_fg_at(&rows[1], " (3x)"), Color::DarkGray);
    assert!(rows[1].spans.iter().any(|span| span.content == " (3x)"));
    assert_eq!(
        texts.iter().filter(|text| text.contains(&model_prefix)).count(),
        1,
        "the latest model receipt time is prefixed once at the first position"
    );
    assert_eq!(
        texts.iter().filter(|text| text.contains(&config_prefix)).count(),
        1,
        "the latest config receipt time is prefixed once at the first position"
    );
    assert!(texts.iter().all(|text| !text.contains(&receipt_prefix(1))));
    assert!(texts.iter().all(|text| !text.contains(&receipt_prefix(3))));
    assert!(texts.iter().all(|text| !text.contains(&receipt_prefix(4))));

    let first_render = draw_rows(&mut surface);
    let second_render = draw_rows(&mut surface);
    assert_eq!(first_render, second_render, "receipt times are stable on redraw");
    assert!(rendered(&second_render).contains(&format!("{}[you · tui] MODEL-BODY (2x)", receipt_prefix(2))));

    let retained = merged_block_lines(&surface)
        .iter()
        .filter(|line| line.block.is_some())
        .map(|line| line.text.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        retained,
        vec![
            "[you · tui] MODEL-BODY",
            "[you · tui] MODEL-BODY",
            "[you · tui] CONFIG-BODY",
            "[you · tui] CONFIG-BODY",
            "[you · tui] CONFIG-BODY",
        ]
    );
    assert_eq!(
        merged_block_lines(&surface)
            .iter()
            .filter(|line| line.operation.is_some())
            .count(),
        5
    );
}

#[tokio::test]
async fn operation_folding_survives_hidden_members_with_grouping_none() {
    let mut config = CliConfig::default();
    config.notification_grouping = NotificationGrouping::None;
    config.hidden_notifications = vec!["internal.*".to_string()];
    let (mut surface, _sender) = test_surface(&config, 80, 12);
    let prefix_len = "[you · tui]".len();
    for (step, kind, body) in [
        (1, "visible.kind", "[you · tui] REPEATED-FILTERED"),
        (4, "internal.hidden", "[you · tui] HIDDEN-MIDDLE"),
        (3, "visible.kind", "[you · tui] REPEATED-FILTERED"),
    ] {
        write_operation_at(
            &mut surface,
            step,
            OutputKind::Notice,
            body,
            kind,
            ActivityStatus::Succeeded,
            prefix_len,
        )
        .await;
    }
    assert_eq!(
        notification_transcript_rows(&surface, 80),
        vec![
            format!("{}[you · tui] REPEATED-FILTERED (2x)", receipt_prefix(3)),
            String::new(),
        ]
    );
    let filtered = notification_transcript_rows(&surface, 80);
    assert!(!rendered(&filtered).contains(&receipt_prefix(4)));
    assert!(!rendered(&filtered).contains(&receipt_prefix(1)));
    let retained = merged_block_lines(&surface)
        .iter()
        .filter(|line| line.block.is_some())
        .map(|line| line.text.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        retained,
        vec![
            "[you · tui] REPEATED-FILTERED",
            "[you · tui] HIDDEN-MIDDLE",
            "[you · tui] REPEATED-FILTERED",
        ]
    );

    let mut unfiltered = config.clone();
    unfiltered.hidden_notifications.clear();
    surface
        .model
        .set_config(&unfiltered, &SharedFrontendTemplates::default(), false);
    assert_eq!(
        notification_transcript_rows(&surface, 80),
        vec![
            format!("{}[you · tui] REPEATED-FILTERED (2x)", receipt_prefix(3)),
            String::new(),
            format!("{}[you · tui] HIDDEN-MIDDLE", receipt_prefix(4)),
            String::new(),
        ]
    );
    assert_eq!(
        merged_block_lines(&surface)
            .iter()
            .filter(|line| line.block.is_some())
            .count(),
        3
    );
}

#[tokio::test]
async fn operation_folding_stops_at_status_kind_and_content_boundaries() {
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 80, 16);
    let prefix_len = "[you · tui]".len();
    for (step, notification_kind, status, body) in [
        (
            1,
            "kind.one",
            ActivityStatus::Succeeded,
            "[you · tui] SAME-BODY",
        ),
        (
            2,
            "kind.one",
            ActivityStatus::Succeeded,
            "[you · tui] SAME-BODY",
        ),
        (
            3,
            "kind.two",
            ActivityStatus::Succeeded,
            "[you · tui] SAME-BODY",
        ),
        (
            4,
            "kind.two",
            ActivityStatus::Succeeded,
            "[you · tui] SAME-BODY",
        ),
        (
            5,
            "kind.two",
            ActivityStatus::NoOp,
            "[you · tui] SAME-BODY",
        ),
        (
            6,
            "kind.two",
            ActivityStatus::NoOp,
            "[you · tui] OTHER-BODY",
        ),
    ] {
        write_operation_at(
            &mut surface,
            step,
            OutputKind::Notice,
            body,
            notification_kind,
            status,
            prefix_len,
        )
        .await;
    }
    surface
        .write(OutputKind::Content, "BOUNDARY-ROW", false)
        .await
        .expect("writes visible content between regions");
    for step in 7..=8 {
        write_operation_at(
            &mut surface,
            step,
            OutputKind::Notice,
            "[you · tui] SAME-BODY",
            "kind.one",
            ActivityStatus::Succeeded,
            prefix_len,
        )
        .await;
    }

    let rows = surface.model.transcript_visual_lines(80);
    let texts = rows
        .iter()
        .map(|line| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        texts,
        vec![
            format!("{}[you · tui] SAME-BODY (2x)", receipt_prefix(2)),
            format!("{}[you · tui] SAME-BODY (2x)", receipt_prefix(4)),
            format!("{}[you · tui] SAME-BODY", receipt_prefix(5)),
            format!("{}[you · tui] OTHER-BODY", receipt_prefix(6)),
            String::new(),
            "BOUNDARY-ROW".to_string(),
            String::new(),
            format!("{}[you · tui] SAME-BODY (2x)", receipt_prefix(8)),
            String::new(),
        ]
    );
    assert_eq!(projected_fg_at(&rows[2], &receipt_prefix(5)), Color::DarkGray);
    assert_eq!(projected_fg_at(&rows[2], "SAME-BODY"), Color::Indexed(248));
    assert_eq!(
        texts
            .iter()
            .filter(|text| text.contains("(2x)"))
            .count(),
        3,
        "metadata differences and visible content both delimit folded runs"
    );
    assert_eq!(
        texts
            .iter()
            .filter(|text| text.contains("[you · tui] SAME-BODY"))
            .count(),
        4
    );
}

#[tokio::test]
async fn operation_folding_wraps_suffix_and_keeps_folded_anchor() {
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 14, 20);
    let prefix_len = "[you · tui]".len();
    for step in 1..=2 {
        write_operation_at(
            &mut surface,
            step,
            OutputKind::Notice,
            "[you · tui] WRAPBODYWRAP",
            "wrap.kind",
            ActivityStatus::Succeeded,
            prefix_len,
        )
        .await;
    }

    let rows = surface.model.transcript_visual_lines(12);
    let texts = rows
        .iter()
        .map(|line| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        })
        .collect::<Vec<_>>();
    let prefix = receipt_prefix(2);
    assert!(
        texts[0].starts_with(&prefix),
        "the first wrapped visual row carries the gray receipt time: {texts:?}"
    );
    assert_eq!(
        texts
            .iter()
            .filter(|text| text.contains(prefix.trim()))
            .count(),
        1,
        "the receipt time prefixes only the first wrapped row"
    );
    assert_eq!(projected_fg_at(&rows[0], prefix.trim()), Color::DarkGray);
    let compact = texts.concat().replace(' ', "");
    assert_eq!(
        compact.matches("WRAPBODYWRAP").count(),
        1,
        "narrow wrapping keeps the body content intact once: {texts:?}"
    );
    let suffix_row = texts
        .iter()
        .position(|text| text.contains("(2x)"))
        .expect("suffix is visible after narrow wrapping");
    assert_eq!(
        texts
            .iter()
            .filter(|text| text.contains("(2x)"))
            .count(),
        1,
        "the fold suffix appears once after narrow wrapping"
    );
    assert_eq!(projected_fg_at(&rows[suffix_row], "(2x)"), Color::DarkGray);
    assert!(texts.iter().all(|text| text.chars().count() <= 12));
    assert!(texts.iter().all(|text| !text.contains(&receipt_prefix(1))));

    let retained = merged_block_lines(&surface)
        .into_iter()
        .filter(|line| line.operation.is_some())
        .collect::<Vec<_>>();
    assert_eq!(retained.len(), 2);
    let displayed_block = retained[0].block.expect("first folded member block");
    let folded = &retained[1];
    surface.model.reading = transcript_reading::TranscriptReading::Manual(
        transcript_reading::TranscriptAnchor {
            block: folded.block.expect("folded member block"),
            source_line: folded.source_line,
            visual_row: 0,
        },
    );
    let narrow_screen = rendered(&draw_rows(&mut surface));
    let narrow_compact = narrow_screen.replace([' ', '\n'], "");
    assert_eq!(narrow_compact.matches("WRAPBODYWRAP").count(), 1);
    assert!(narrow_screen.contains("(2x)"));
    assert!(narrow_screen.contains(prefix.trim()));
    let anchor = match surface.model.reading {
        transcript_reading::TranscriptReading::Manual(anchor) => anchor,
        reading => panic!("folded anchor maps to the displayed run: {reading:?}"),
    };
    assert_eq!(anchor.block, displayed_block);

    surface.terminal.backend_mut().resize(80, 12);
    let wide_screen = rendered(&draw_rows(&mut surface));
    assert_eq!(wide_screen.matches("WRAPBODYWRAP").count(), 1);
    assert!(wide_screen.contains("(2x)"));
    assert!(wide_screen.contains(&format!("{}[you · tui] WRAPBODYWRAP (2x)", prefix)));
    assert!(matches!(
        surface.model.reading,
        transcript_reading::TranscriptReading::Manual(anchor) if anchor.block == displayed_block
    ));
}

#[tokio::test]
async fn intervening_normal_notices_and_errors_fold_at_first_position_with_latest_time() {
    let mut config = CliConfig::default();
    assert!(
        config.merge_notifications,
        "merge_notifications defaults to true"
    );
    config.notification_grouping = NotificationGrouping::All;
    let (mut surface, _sender) = test_surface(&config, 80, 16);
    let prefix_len = "[you · tui]".len();
    write_operation_at(
        &mut surface,
        1,
        OutputKind::Notice,
        "[you · tui] ALPHA",
        "op.alpha",
        ActivityStatus::Succeeded,
        prefix_len,
    )
    .await;
    for _ in 0..2 {
        surface
            .write(OutputKind::Notice, "ORDINARY-NOTICE", false)
            .await
            .expect("writes an ordinary notice");
    }
    for _ in 0..2 {
        surface
            .write(OutputKind::Error, "ORDINARY-ERROR", false)
            .await
            .expect("writes an ordinary error");
    }
    write_operation_at(
        &mut surface,
        2,
        OutputKind::Notice,
        "[you · tui] BETA",
        "op.beta",
        ActivityStatus::Succeeded,
        prefix_len,
    )
    .await;
    write_operation_at(
        &mut surface,
        3,
        OutputKind::Notice,
        "[you · tui] ALPHA",
        "op.alpha",
        ActivityStatus::Succeeded,
        prefix_len,
    )
    .await;

    let rows = surface.model.transcript_visual_lines(80);
    let texts = rows
        .iter()
        .map(|line| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        texts,
        vec![
            format!("{}[you · tui] ALPHA (2x)", receipt_prefix(3)),
            "ORDINARY-NOTICE".to_string(),
            "ORDINARY-NOTICE".to_string(),
            "ORDINARY-ERROR".to_string(),
            "ORDINARY-ERROR".to_string(),
            format!("{}[you · tui] BETA", receipt_prefix(2)),
            String::new(),
        ],
        "intervening normal notices and errors neither split nor reorder folding"
    );
    assert_eq!(projected_fg_at(&rows[0], &receipt_prefix(3)), Color::DarkGray);
    assert_eq!(projected_fg_at(&rows[0], "[you · tui]"), Color::Yellow);
    assert_eq!(projected_fg_at(&rows[0], "ALPHA"), Color::Indexed(108));
    assert_eq!(projected_fg_at(&rows[1], "ORDINARY-NOTICE"), Color::Yellow);
    assert_eq!(projected_fg_at(&rows[3], "ORDINARY-ERROR"), Color::Red);
    assert!(texts.iter().all(|text| !text.contains(&receipt_prefix(1))));
    assert_eq!(
        texts
            .iter()
            .filter(|text| text.as_str() == "ORDINARY-NOTICE")
            .count(),
        2,
        "ordinary notices are retained and never folded"
    );
    assert_eq!(
        texts
            .iter()
            .filter(|text| text.as_str() == "ORDINARY-ERROR")
            .count(),
        2,
        "ordinary errors are retained and never folded"
    );
    assert!(texts.iter().all(|text| {
        text.as_str() == "ORDINARY-NOTICE"
            || text.as_str() == "ORDINARY-ERROR"
            || text.is_empty()
            || text.contains(&receipt_prefix(3))
            || text.contains(&receipt_prefix(2))
    }));

    let first_render = draw_rows(&mut surface);
    let second_render = draw_rows(&mut surface);
    assert_eq!(first_render, second_render, "receipt times are stable on redraw");
    assert!(rendered(&second_render)
        .contains(&format!("{}[you · tui] ALPHA (2x)", receipt_prefix(3))));

    let retained = merged_block_lines(&surface)
        .iter()
        .filter(|line| line.block.is_some())
        .map(|line| line.text.clone())
        .collect::<Vec<_>>();
    assert_eq!(
        retained,
        vec![
            "[you · tui] ALPHA",
            "ORDINARY-NOTICE",
            "ORDINARY-NOTICE",
            "ORDINARY-ERROR",
            "ORDINARY-ERROR",
            "[you · tui] BETA",
            "[you · tui] ALPHA",
        ]
    );
}

#[tokio::test]
async fn hidden_members_do_not_split_or_donate_times_and_visible_content_splits_regions() {
    let mut config = CliConfig::default();
    config.hidden_notifications = vec!["internal.hidden".to_string()];
    let (mut surface, _sender) = test_surface(&config, 80, 16);
    let prefix_len = "[you · tui]".len();
    for (step, kind, body) in [
        (1, "op.visible", "[you · tui] CROSS"),
        (4, "internal.hidden", "[you · tui] IGNORED"),
        (2, "op.visible", "[you · tui] CROSS"),
    ] {
        write_operation_at(
            &mut surface,
            step,
            OutputKind::Notice,
            body,
            kind,
            ActivityStatus::Succeeded,
            prefix_len,
        )
        .await;
    }
    let first_region = notification_transcript_rows(&surface, 80);
    assert_eq!(
        first_region,
        vec![
            format!("{}[you · tui] CROSS (2x)", receipt_prefix(2)),
            String::new(),
        ],
        "hidden members neither split the region nor supply the displayed time"
    );
    assert!(!rendered(&first_region).contains(&receipt_prefix(4)));
    assert!(!rendered(&first_region).contains(&receipt_prefix(1)));

    surface
        .write(OutputKind::Content, "VISIBLE-BOUNDARY", false)
        .await
        .expect("writes visible content after the first region");
    write_operation_at(
        &mut surface,
        3,
        OutputKind::Notice,
        "[you · tui] CROSS",
        "op.visible",
        ActivityStatus::Succeeded,
        prefix_len,
    )
    .await;
    assert_eq!(
        notification_transcript_rows(&surface, 80),
        vec![
            format!("{}[you · tui] CROSS (2x)", receipt_prefix(2)),
            String::new(),
            "VISIBLE-BOUNDARY".to_string(),
            String::new(),
            format!("{}[you · tui] CROSS", receipt_prefix(3)),
            String::new(),
        ],
        "visible non-notification content starts a fresh fold region"
    );
    assert_eq!(
        merged_block_lines(&surface)
            .iter()
            .filter(|line| line.operation.is_some())
            .count(),
        4
    );
}

#[tokio::test]
async fn merge_notifications_hot_toggles_expand_and_fold_independently_of_grouping() {
    let config = CliConfig::default();
    assert!(config.merge_notifications);
    let (mut surface, _sender) = test_surface(&config, 80, 12);
    let prefix_len = "[you · tui]".len();
    for step in 1..=2 {
        write_operation_at(
            &mut surface,
            step,
            OutputKind::Notice,
            "[you · tui] REPEAT",
            "op.repeat",
            ActivityStatus::Succeeded,
            prefix_len,
        )
        .await;
    }
    assert_eq!(
        notification_transcript_rows(&surface, 80),
        vec![
            format!("{}[you · tui] REPEAT (2x)", receipt_prefix(2)),
            String::new(),
        ]
    );

    let mut disabled = config.clone();
    disabled.merge_notifications = false;
    surface
        .model
        .set_config(&disabled, &SharedFrontendTemplates::default(), false);
    let expanded = notification_transcript_rows(&surface, 80);
    assert_eq!(
        expanded,
        vec![
            format!("{}[you · tui] REPEAT", receipt_prefix(1)),
            format!("{}[you · tui] REPEAT", receipt_prefix(2)),
            String::new(),
        ],
        "disabling merge retains each original receipt time and expands in order"
    );
    assert!(expanded.iter().all(|row| !row.contains("(2x)")));
    assert_eq!(
        notification_transcript_rows(&surface, 80),
        expanded,
        "retained receipt times are stable across reprojection"
    );

    let mut disabled_none = disabled.clone();
    disabled_none.notification_grouping = NotificationGrouping::None;
    surface
        .model
        .set_config(&disabled_none, &SharedFrontendTemplates::default(), false);
    assert_eq!(
        notification_transcript_rows(&surface, 80),
        vec![
            format!("{}[you · tui] REPEAT", receipt_prefix(1)),
            String::new(),
            format!("{}[you · tui] REPEAT", receipt_prefix(2)),
            String::new(),
        ],
        "grouping changes spacing without merging while merge_notifications is off"
    );

    let mut enabled_none = disabled_none.clone();
    enabled_none.merge_notifications = true;
    surface
        .model
        .set_config(&enabled_none, &SharedFrontendTemplates::default(), false);
    assert_eq!(
        notification_transcript_rows(&surface, 80),
        vec![
            format!("{}[you · tui] REPEAT (2x)", receipt_prefix(2)),
            String::new(),
        ],
        "merge_notifications folds independently of grouping none"
    );

    let mut enabled_global = enabled_none.clone();
    enabled_global.notification_grouping = NotificationGrouping::Global;
    surface
        .model
        .set_config(&enabled_global, &SharedFrontendTemplates::default(), false);
    assert_eq!(
        notification_transcript_rows(&surface, 80),
        vec![
            format!("{}[you · tui] REPEAT (2x)", receipt_prefix(2)),
            String::new(),
        ],
        "grouping toggles leave an already folded region unchanged"
    );

    let retained = merged_block_lines(&surface)
        .iter()
        .filter(|line| line.block.is_some())
        .map(|line| line.text.clone())
        .collect::<Vec<_>>();
    assert_eq!(retained, vec!["[you · tui] REPEAT", "[you · tui] REPEAT"]);
    assert_eq!(
        merged_block_lines(&surface)
            .iter()
            .filter(|line| line.operation.is_some())
            .count(),
        2
    );
}

#[tokio::test]
async fn merge_notifications_hot_toggle_preserves_manual_transcript_anchor() {
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 80, 12);
    let prefix_len = "[you · tui]".len();
    for step in 1..=2 {
        write_operation_at(
            &mut surface,
            step,
            OutputKind::Notice,
            "[you · tui] ANCHOR-NOTICE",
            "op.anchor",
            ActivityStatus::Succeeded,
            prefix_len,
        )
        .await;
    }
    let tail = (0..24)
        .map(|index| format!("TAIL-{index:02}"))
        .collect::<Vec<_>>()
        .join("\n");
    surface
        .write(OutputKind::Content, &format!("ANCHOR-ROW\n{tail}"), false)
        .await
        .expect("writes transcript content below the notifications");
    let _ = draw_rows(&mut surface);

    let anchor_line = surface
        .model
        .lines
        .iter()
        .find(|line| line.text == "ANCHOR-ROW")
        .expect("retains the anchor row");
    let anchor = transcript_reading::TranscriptAnchor {
        block: anchor_line.block.expect("anchor has a transcript block"),
        source_line: anchor_line.source_line,
        visual_row: 0,
    };
    let layout = transcript_reading::TranscriptLayout::from_surface_width(80);
    let (_, _, _, target_index, _) = surface
        .model
        .transcript_visual_projection(layout, None, Some(anchor), None);
    let target_index = target_index.expect("anchor appears in the transcript projection");
    assert!(surface.model.scroll_transcript(ScrollMotion::First));
    for _ in 0..target_index {
        assert!(surface.model.scroll_transcript(ScrollMotion::LineDown));
    }
    assert_eq!(
        surface.model.reading,
        transcript_reading::TranscriptReading::Manual(anchor)
    );

    let mut disabled = config.clone();
    disabled.merge_notifications = false;
    surface
        .model
        .set_config(&disabled, &SharedFrontendTemplates::default(), false);
    let expanded = draw_rows(&mut surface);
    assert_eq!(
        surface.model.reading,
        transcript_reading::TranscriptReading::Manual(anchor),
        "disabling merge preserves the manual reading anchor"
    );
    assert!(rendered(&expanded).contains("ANCHOR-ROW"));

    surface
        .model
        .set_config(&config, &SharedFrontendTemplates::default(), false);
    let folded = draw_rows(&mut surface);
    assert_eq!(
        surface.model.reading,
        transcript_reading::TranscriptReading::Manual(anchor),
        "re-enabling merge preserves the manual reading anchor"
    );
    assert!(rendered(&folded).contains("ANCHOR-ROW"));

    surface
        .model
        .set_config(&disabled, &SharedFrontendTemplates::default(), false);
    let _ = draw_rows(&mut surface);
    let (displayed_block, member_anchor) = {
        let retained = merged_block_lines(&surface)
            .into_iter()
            .filter(|line| line.operation.is_some())
            .collect::<Vec<_>>();
        assert_eq!(retained.len(), 2);
        let displayed_block = retained[0].block.expect("first folded member block");
        let folded = &retained[1];
        (
            displayed_block,
            transcript_reading::TranscriptAnchor {
                block: folded.block.expect("folded member block"),
                source_line: folded.source_line,
                visual_row: 0,
            },
        )
    };
    surface.model.reading =
        transcript_reading::TranscriptReading::Manual(member_anchor);
    let _ = draw_rows(&mut surface);
    assert_eq!(
        surface.model.reading,
        transcript_reading::TranscriptReading::Manual(member_anchor),
        "the folded-away member is visible while merge is disabled"
    );

    surface
        .model
        .set_config(&config, &SharedFrontendTemplates::default(), false);
    let _ = draw_rows(&mut surface);
    assert!(
        matches!(
            surface.model.reading,
            transcript_reading::TranscriptReading::Manual(anchor) if anchor.block == displayed_block
        ),
        "a manual anchor on a folded member maps to the displayed run"
    );
}

#[tokio::test]
async fn notification_grouping_reprojection_preserves_manual_transcript_anchor() {
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 80, 12);
    for index in 0..8 {
        write_operation_at(
            &mut surface,
            index as i64 + 1,
            OutputKind::Notice,
            &format!("GLOBAL-{index:02}"),
            "global.visible",
            ActivityStatus::Succeeded,
            0,
        )
        .await;
        surface
            .write(OutputKind::Notice, &format!("NORMAL-{index:02}"), false)
            .await
            .expect("writes normal notification");
    }
    let tail = (0..24)
        .map(|index| format!("TAIL-{index:02}"))
        .collect::<Vec<_>>()
        .join("\n");
    surface
        .write(OutputKind::Content, &format!("ANCHOR-ROW\n{tail}"), false)
        .await
        .expect("writes transcript content below the notifications");
    let _ = draw_rows(&mut surface);

    let anchor_line = surface
        .model
        .lines
        .iter()
        .find(|line| line.text == "ANCHOR-ROW")
        .expect("retains the anchor row");
    let anchor = transcript_reading::TranscriptAnchor {
        block: anchor_line.block.expect("anchor has a transcript block"),
        source_line: anchor_line.source_line,
        visual_row: 0,
    };
    let layout_80 = transcript_reading::TranscriptLayout::from_surface_width(80);
    let (_, _, _, target_index, _) =
        surface
            .model
            .transcript_visual_projection(layout_80, None, Some(anchor), None);
    let target_index = target_index.expect("anchor appears in the transcript projection");
    assert!(surface.model.scroll_transcript(ScrollMotion::First));
    for _ in 0..target_index {
        assert!(surface.model.scroll_transcript(ScrollMotion::LineDown));
    }
    assert_eq!(
        surface.model.reading,
        transcript_reading::TranscriptReading::Manual(anchor)
    );
    let before = notification_transcript_rows(&surface, 80);
    let before_anchor = before
        .iter()
        .position(|row| row == "ANCHOR-ROW")
        .expect("anchor is present before regrouping");

    let mut regrouped = config;
    regrouped.notification_grouping = NotificationGrouping::All;
    surface
        .model
        .set_config(&regrouped, &SharedFrontendTemplates::default(), false);
    let _ = draw_rows(&mut surface);
    let after = notification_transcript_rows(&surface, 80);
    let after_anchor = after
        .iter()
        .position(|row| row == "ANCHOR-ROW")
        .expect("anchor is present after regrouping");
    assert!(after_anchor < before_anchor, "grouping removes separators above the anchor");
    assert_eq!(
        surface.model.reading,
        transcript_reading::TranscriptReading::Manual(anchor),
        "hot regrouping preserves the requested reading anchor"
    );
}

#[tokio::test]
async fn hidden_top_notification_restores_the_requested_transcript_anchor() {
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 80, 16);
    surface
        .write(OutputKind::Content, "TRANSCRIPT-PREFIX", false)
        .await
        .expect("writes transcript prefix");
    write_operation_at(
        &mut surface,
        1,
        OutputKind::Notice,
        "TOP-ANCHOR-NOTIFICATION",
        "config.reload",
        ActivityStatus::Succeeded,
        0,
    )
    .await;
    let transcript = (0..36)
        .map(|line| format!("TRANSCRIPT-ROW-{line:02}"))
        .collect::<Vec<_>>()
        .join("\n");
    surface
        .write(OutputKind::Content, &transcript, false)
        .await
        .expect("writes transcript rows below notification");
    let _ = draw_rows(&mut surface);

    let requested = {
        let merged = merged_block_lines(&surface);
        let notice = merged
            .iter()
            .find(|line| line.text == "TOP-ANCHOR-NOTIFICATION")
            .expect("retains the top notification");
        transcript_reading::TranscriptAnchor {
            block: notice.block.expect("notification has a transcript block"),
            source_line: notice.source_line,
            visual_row: 0,
        }
    };
    let layout_80 = transcript_reading::TranscriptLayout::from_surface_width(80);
    let (_, _, _, target_index, _) = surface.model.transcript_visual_projection(
        layout_80,
        None,
        Some(requested),
        None,
    );
    let target_index = target_index.expect("notification appears in the transcript projection");
    assert!(surface.model.scroll_transcript(ScrollMotion::First));
    for _ in 0..target_index {
        assert!(surface.model.scroll_transcript(ScrollMotion::LineDown));
    }
    assert_eq!(
        surface.model.reading,
        transcript_reading::TranscriptReading::Manual(requested)
    );
    assert!(rendered(&draw_rows(&mut surface)).contains("TOP-ANCHOR-NOTIFICATION"));

    let mut filtered = config.clone();
    filtered.hidden_notifications = vec!["config.*".to_string()];
    surface
        .model
        .set_config(&filtered, &SharedFrontendTemplates::default(), false);
    let hidden = rendered(&draw_rows(&mut surface));
    assert!(!hidden.contains("TOP-ANCHOR-NOTIFICATION"));
    assert_eq!(
        surface.model.reading,
        transcript_reading::TranscriptReading::Manual(requested),
        "hiding the requested top row keeps its anchor pending"
    );

    surface
        .model
        .set_config(&config, &SharedFrontendTemplates::default(), false);
    let restored = rendered(&draw_rows(&mut surface));
    assert!(restored.contains("TOP-ANCHOR-NOTIFICATION"));
    assert_eq!(
        surface.model.reading,
        transcript_reading::TranscriptReading::Manual(requested),
        "unhiding restores the original manual anchor"
    );
}

#[tokio::test]
async fn operation_notices_leave_private_popup_reading_unchanged_across_filtering() {
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 80, 20);
    write_popup(
        &mut surface,
        long_unicode_output("END-CLAMP-RESULT", 40).text,
    )
    .await;
    let _ = draw_rows(&mut surface);
    let requested = {
        let feedback = surface
            .model
            .private_feedback
            .as_mut()
            .expect("private popup is open");
        while feedback.navigate(ScrollMotion::LineDown) {}
        feedback.current_anchor().expect("popup result anchor is visible")
    };
    let baseline = draw_rows(&mut surface);
    for index in 0..24 {
        write_operation_at(
            &mut surface,
            index as i64 + 1,
            OutputKind::Notice,
            &format!("END-CLAMP-NOTIFICATION-{index:02}"),
            "config.reload",
            ActivityStatus::Succeeded,
            0,
        )
        .await;
    }
    let rows = draw_rows(&mut surface);
    assert_eq!(rows, baseline, "chat notices never enter the popup");
    let feedback = surface
        .model
        .private_feedback
        .as_ref()
        .expect("private popup stays open");
    assert!(feedback.pending_anchor.is_none());
    assert_eq!(feedback.current_anchor(), Some(requested));

    let mut filtered = config.clone();
    filtered.hidden_notifications = vec!["config.*".to_string()];
    surface
        .model
        .set_config(&filtered, &SharedFrontendTemplates::default(), false);
    let _ = draw_rows(&mut surface);
    let feedback = surface
        .model
        .private_feedback
        .as_ref()
        .expect("private popup stays open after filtering");
    assert!(feedback.pending_anchor.is_none());
    assert_eq!(feedback.current_anchor(), Some(requested));

    surface
        .model
        .set_config(&config, &SharedFrontendTemplates::default(), false);
    let _ = draw_rows(&mut surface);
    let feedback = surface
        .model
        .private_feedback
        .as_ref()
        .expect("private popup stays open after restoring notifications");
    assert!(feedback.pending_anchor.is_none());
    assert_eq!(feedback.current_anchor(), Some(requested));
}
fn subagent_summary(id: &str, running: bool) -> rcode_protocol::SubagentSummary {
    rcode_protocol::SubagentSummary {
        child_agent_id: rcode_protocol::AgentId(id.to_string()),
        parent_agent_id: rcode_protocol::AgentId("parent-1".to_string()),
        title: Some("Review inherited context".to_string()),
        role: Some("researcher".to_string()),
        context_mode: rcode_protocol::ContextMode::ForkedSnapshot,
        created_at: None,
        resumed_at: None,
        running,
        task_summary: Some("inspect inherited context".to_string()),
        failed: None,
        retryable: None,
    }
}

fn subagent_message(
    role: rcode_protocol::Role,
    content: &str,
) -> rcode_protocol::SubagentMessage {
    rcode_protocol::SubagentMessage {
        role,
        content: content.to_string(),
        tool_call_names: Vec::new(),
        thinking: None,
        presentation: None,
        anchor: None,
    }
}

fn tool_presentation(
    execution_id: &str,
    title: &str,
    mode: ToolPresentationMode,
    status: ToolPresentationStatus,
    summary: &str,
    references: Vec<rcode_protocol::ToolReference>,
    content: Option<&str>,
) -> ToolPresentation {
    ToolPresentation {
        session_id: rcode_protocol::SessionId::new("tools-session"),
        agent_id: rcode_protocol::AgentId::new("root-agent"),
        turn_id: rcode_protocol::TurnId::new("tools-turn"),
        execution_id: execution_id.to_string(),
        call_id: format!("call-{execution_id}"),
        name: "tool".to_string(),
        title: title.to_string(),
        summary: summary.to_string(),
        is_root: true,
        truncated: false,
        revision: 1,
        mode,
        status,
        references,
        parent_execution_id: None,
        content: content.map(str::to_string),
        duration_ms: None,
        turn_interval: None,
        preview: None,
        result_segments: Vec::new(),
        result_header_suffix: None,
        target: None,
        hook_rewritten: false,
        consumed_report_execution_ids: Vec::new(),
    }
}


fn tool_preview(
    title: &str,
    message: &str,
    max_lines: u16,
    kind: rcode_protocol::ToolPreviewKind,
) -> rcode_protocol::ToolPreview {
    rcode_protocol::ToolPreview {
        title: title.to_string(),
        message: message.to_string(),
        max_lines,
        kind,
    }
}

fn child_tool_presentation(
    child_id: &rcode_protocol::AgentId,
    session_id: &rcode_protocol::SessionId,
    execution_id: &str,
    title: &str,
) -> ToolPresentation {
    let mut presentation = tool_presentation(
        execution_id,
        title,
        ToolPresentationMode::Collapsible,
        ToolPresentationStatus::Running,
        "running",
        Vec::new(),
        None,
    );
    presentation.session_id = session_id.clone();
    presentation.agent_id = child_id.clone();
    presentation.turn_id = rcode_protocol::TurnId::new("child-preview-turn");
    presentation.name = "search".to_string();
    presentation.is_root = false;
    presentation.parent_execution_id = Some("root-execution".to_string());
    presentation
}

fn inspector_transcript_lines(surface: &TuiSurface<TestBackend>) -> Vec<String> {
    surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("child inspector is open")
        .transcript
        .transcript_visual_lines(80)
        .into_iter()
        .map(|line| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        })
        .filter(|line| !line.is_empty())
        .collect()
}

#[tokio::test]
async fn cli_api_06_subagent_completion_tracks_live_children_and_preserves_bare_input() {
    let config = CliConfig::default();
    let (mut surface, sender) = test_surface(&config, 100, 20);
    surface.set_subagents(&[
        subagent_summary("child-one", true),
        subagent_summary("child-two", true),
    ]);
    surface.model.input = "/subagent".to_string();
    surface.model.cursor = surface.model.input.chars().count();

    assert_eq!(
        process_inputs(&mut surface, sender, vec![key(KeyCode::Enter, KeyModifiers::NONE)]).await,
        None
    );
    assert_eq!(surface.model.input, "/subagent ");
    let initial = surface
        .model
        .completion_popup()
        .expect("subagent completion remains open");
    let candidate = initial
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "child-one")
        .expect("full child ID is a completion candidate");
    assert_eq!(
        candidate.label,
        rcode_protocol::completion_id_label("child-one", Some("Review inherited context"))
    );
    assert_eq!(candidate.description, "researcher · running");
    let selected_child_index = initial
        .candidates
        .iter()
        .position(|candidate| candidate.insert_text == "child-two")
        .expect("second child is available");
    surface.model.selected_index = selected_child_index;

    let mut replacement = subagent_summary("child-two", false);
    replacement.role = Some("writer".to_string());
    replacement.title = None;
    replacement.task_summary = Some("summarize the result".to_string());
    surface.set_subagents(&[
        subagent_summary("child-zero", true),
        subagent_summary("child-one", true),
        replacement.clone(),
    ]);
    let refreshed = surface
        .model
        .completion_popup()
        .expect("live child updates refresh the candidate list");
    let candidate = refreshed
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "child-two")
        .expect("new full child ID is available without editing");
    assert_eq!(
        candidate.label,
        rcode_protocol::completion_id_label("child-two", Some("summarize the result"))
    );
    assert_eq!(candidate.description, "writer · not running");
    assert_eq!(
        format!("{} — {}", candidate.label, candidate.description),
        "child-two (summarize the result) — writer · not running"
    );
    assert!(rendered(&draw_rows(&mut surface))
        .contains("child-two (summarize the result) — writer · not running"));
    assert_eq!(
        refreshed
            .candidates
            .get(surface.model.selected_index)
            .expect("selected candidate survives refresh")
            .insert_text,
        "child-two"
    );
    assert!(refreshed
        .candidates
        .iter()
        .any(|candidate| candidate.insert_text == "child-zero"));
    surface.set_subagents(&[subagent_summary("child-one", true), replacement]);
    let after_candidate_removal = surface
        .model
        .completion_popup()
        .expect("remaining children stay in completion");
    assert_eq!(
        after_candidate_removal
            .candidates
            .get(surface.model.selected_index)
            .expect("selection remains on an existing child")
            .insert_text,
        "child-two"
    );

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Tab, KeyModifiers::NONE)]).await,
        None
    );
    assert_eq!(surface.model.input.trim_end(), "/subagent child-two");
}
#[tokio::test]
async fn subagent_completion_shows_failed_and_retryable_independently() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 20);
    let mut failed_retryable = subagent_summary("child-failed-retryable", false);
    failed_retryable.failed = Some(true);
    failed_retryable.retryable = Some(true);
    let mut retryable_only = subagent_summary("child-retryable-only", false);
    retryable_only.failed = Some(false);
    retryable_only.retryable = Some(true);
    let mut failed_only = subagent_summary("child-failed-only", false);
    failed_only.failed = Some(true);
    failed_only.retryable = Some(false);
    surface.set_subagents(&[
        failed_retryable,
        retryable_only,
        failed_only,
    ]);
    surface.model.input = "/subagent ".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    let popup = surface
        .model
        .completion_popup()
        .expect("subagent completion remains available");
    let description = |id: &str| {
        popup
            .candidates
            .iter()
            .find(|candidate| candidate.insert_text == id)
            .unwrap_or_else(|| panic!("candidate for {id} is present"))
            .description
            .clone()
    };
    assert_eq!(
        description("child-failed-retryable"),
        "researcher · failed · retryable"
    );
    assert_eq!(
        description("child-retryable-only"),
        "researcher · not running · retryable"
    );
    assert_eq!(description("child-failed-only"), "researcher · failed");
    assert!(!description("child-failed-only").contains("retryable"));
}

#[tokio::test]
async fn cli_api_06_subagent_completion_keeps_children_without_valid_task_summaries() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 20);
    let mut stopped_without_summary = subagent_summary("stopped-no-summary", false);
    stopped_without_summary.title = None;
    stopped_without_summary.task_summary = None;
    let mut blank_summary = subagent_summary("blank-summary", false);
    blank_summary.title = Some(" \t\n ".to_string());
    blank_summary.task_summary = Some(" \t\n ".to_string());
    let mut control_bearing_summary = subagent_summary("control-summary", true);
    control_bearing_summary.title = Some("\n\t".to_string());
    control_bearing_summary.task_summary = Some("inspect inherited\ncontext".to_string());
    surface.set_subagents(&[
        stopped_without_summary,
        blank_summary,
        control_bearing_summary,
    ]);
    surface.model.input = "/subagent ".to_string();
    surface.model.cursor = surface.model.input.chars().count();

    let popup = surface
        .model
        .completion_popup()
        .expect("subagent completion remains available");
    for id in ["stopped-no-summary", "blank-summary"] {
        let candidate = popup
            .candidates
            .iter()
            .find(|candidate| candidate.insert_text == id)
            .unwrap_or_else(|| panic!("candidate for {id} remains available"));
        assert_eq!(candidate.label, rcode_protocol::completion_id_label(id, None));
        assert_eq!(candidate.description, "researcher · not running");
        assert_eq!(candidate.insert_text, id);
    }
    let control_candidate = popup
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "control-summary")
        .expect("control-bearing task summary remains available");
    assert_eq!(
        control_candidate.label,
        rcode_protocol::completion_id_label("control-summary", Some("inspect inherited context"))
    );
    assert_eq!(control_candidate.description, "researcher · running");
    let composed_row = format!(
        "{} — {}",
        control_candidate.label, control_candidate.description
    );
    assert_eq!(
        composed_row,
        "control-summary (inspect inherited context) — researcher · running"
    );
    let fallback_index = popup
        .candidates
        .iter()
        .position(|candidate| candidate.insert_text == "control-summary")
        .expect("fallback candidate index");
    surface.model.selected_index = fallback_index;
    assert!(rendered(&draw_rows(&mut surface)).contains(&composed_row));
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Tab, KeyModifiers::NONE)]).await,
        None
    );
    assert_eq!(surface.model.input.trim_end(), "/subagent control-summary");
}

#[tokio::test]
async fn cli_api_06_subagent_completion_prefers_titles_and_inserts_full_ids() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 20);
    let long_id = format!("child-agent-{}", "0123456789abcdef".repeat(4));
    let mut summary = subagent_summary(&long_id, true);
    summary.role = Some("reviewer".to_string());
    summary.task_summary = Some("inspect inherited context".to_string());
    surface.set_subagents(&[summary]);
    surface.model.input = "/subagent child-agent-".to_string();
    surface.model.cursor = surface.model.input.chars().count();

    let popup = surface
        .model
        .completion_popup()
        .expect("partial child ID opens completion");
    let candidate = popup
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == long_id)
        .expect("full child ID is the completion insertion");
    assert_eq!(
        candidate.label,
        rcode_protocol::completion_id_label(&long_id, Some("Review inherited context"))
    );
    assert_eq!(candidate.description, "reviewer · running");
    assert_eq!(
        format!("{} — {}", candidate.label, candidate.description),
        format!(
            "{} — reviewer · running",
            rcode_protocol::completion_id_label(&long_id, Some("Review inherited context"))
        )
    );
    assert!(rendered(&draw_rows(&mut surface))
        .contains(&format!("{} — reviewer · running", candidate.label)));
    assert_eq!(candidate.insert_text, long_id);
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Tab, KeyModifiers::NONE)]).await,
        None
    );
    assert_eq!(
        surface.model.input.trim_end(),
        format!("/subagent {long_id}")
    );
}


#[tokio::test]
async fn cli_api_06_subagent_completion_keeps_colliding_labels_selectable() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 20);
    let first_id = format!("child-agent-{}-common-tail", "a".repeat(32));
    let second_id = format!("child-agent-{}-common-tail", "b".repeat(32));
    let first_label =
        rcode_protocol::completion_id_label(&first_id, Some("Review inherited context"));
    let second_label =
        rcode_protocol::completion_id_label(&second_id, Some("Review inherited context"));
    assert_eq!(first_label, second_label);
    surface.set_subagents(&[
        subagent_summary(&first_id, true),
        subagent_summary(&second_id, true),
    ]);
    surface.model.input = "/subagent ".to_string();
    surface.model.cursor = surface.model.input.chars().count();

    let popup = surface
        .model
        .completion_popup()
        .expect("subagent completion remains available");
    let matching = popup
        .candidates
        .iter()
        .filter(|candidate| candidate.label == first_label)
        .collect::<Vec<_>>();
    assert_eq!(matching.len(), 2);
    assert_eq!(matching[0].insert_text, first_id);
    assert_eq!(matching[1].insert_text, second_id);
    assert_eq!(matching[0].description, "researcher · running");
    assert_eq!(matching[1].description, "researcher · running");

    let first_index = popup
        .candidates
        .iter()
        .position(|candidate| candidate.insert_text == first_id)
        .expect("first colliding child remains selectable");
    surface.model.selected_index = first_index;
    assert!(rendered(&draw_rows(&mut surface))
        .contains(&format!("{first_label} — researcher · running")));
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Tab, KeyModifiers::NONE)]).await,
        None
    );
    assert_eq!(surface.model.input, format!("/subagent {first_id}"));

    surface.model.input = "/subagent ".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    let second_index = surface
        .model
        .completion_popup()
        .expect("both colliding children remain in completion")
        .candidates
        .iter()
        .position(|candidate| candidate.insert_text == second_id)
        .expect("second colliding child remains selectable");
    surface.model.selected_index = second_index;
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Tab, KeyModifiers::NONE)]).await,
        None
    );
    assert_eq!(surface.model.input, format!("/subagent {second_id}"));
}

#[tokio::test]
async fn cli_api_10_tool_list_overlay_navigates_and_selects_detail() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 22);
    let mut rows = vec![
        tool_presentation(
            "execution-first",
            "Read input",
            ToolPresentationMode::Inline,
            ToolPresentationStatus::Running,
            "reading",
            Vec::new(),
            None,
        ),
        tool_presentation(
            "execution-second",
            "Write result",
            ToolPresentationMode::Inline,
            ToolPresentationStatus::Succeeded,
            "written",
            Vec::new(),
            None,
        ),
    ];
    rows[1].duration_ms = Some(1_234);
    surface.model.show_tool_list(&rows);
    let first = rendered(&draw_rows(&mut surface));
    assert_selected_item_row(&surface, "> execution-first");
    assert!(first.contains("> execution-first"));
    assert!(first.contains("execution-second"));
    assert!(first.contains("1.234 s"));
    assert!(!first.contains("1234 ms"));

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Tab, KeyModifiers::NONE)]).await,
        None
    );
    let second = rendered(&draw_rows(&mut surface));
    assert_selected_item_row(&surface, "> execution-second");
    assert!(second.contains("> execution-second"));
    assert!(!second.contains("> execution-first"));
    assert_eq!(
        process_inputs_again(
            &mut surface,
            vec![key(KeyCode::BackTab, KeyModifiers::SHIFT)],
        )
        .await,
        None
    );
    let first_again = rendered(&draw_rows(&mut surface));
    assert!(first_again.contains("> execution-first"));
    assert!(!first_again.contains("> execution-second"));
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Tab, KeyModifiers::NONE)]).await,
        None
    );
    let second_again = rendered(&draw_rows(&mut surface));
    assert!(second_again.contains("> execution-second"));
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Enter, KeyModifiers::NONE)]).await,
        Some(InputEvent::ToolDetail {
            execution_id: "execution-second".to_string(),
        })
    );
}

#[tokio::test]
async fn cli_api_10_reference_detail_hides_body_and_follows_selected_child() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 110, 24);
    let mut presentation = tool_presentation(
        "execution-reference",
        "Launch child",
        ToolPresentationMode::Reference,
        ToolPresentationStatus::Succeeded,
        "child finished",
        vec![
            rcode_protocol::ToolReference::Subagent {
                child_agent_id: rcode_protocol::AgentId::new("child-one"),
            },
            rcode_protocol::ToolReference::Subagent {
                child_agent_id: rcode_protocol::AgentId::new("child-two"),
            },
        ],
        Some("PRIVATE-REFERENCE-BRIDGE"),
    );
    presentation.duration_ms = Some(1_234);
    surface
        .show_tool_detail(&rcode_protocol::ToolPresentationDetail {
            presentation,
            next_offset_chars: None,
        })
        .await
        .expect("opens reference detail");
    let expanded = rendered(&draw_rows(&mut surface));
    assert_selected_item_row(&surface, "> child child-one");
    assert!(expanded.contains("1.234 s"));
    assert!(!expanded.contains("1234 ms"));
    assert!(expanded.contains("child child-one"));
    assert!(expanded.contains("child child-two"));
    assert!(!expanded.contains("PRIVATE-REFERENCE-BRIDGE"));

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Char(' '), KeyModifiers::NONE)]).await,
        None
    );
    let collapsed = rendered(&draw_rows(&mut surface));
    assert!(collapsed.contains("collapsed"));
    assert!(!collapsed.contains("child-one"));
    assert!(!collapsed.contains("PRIVATE-REFERENCE-BRIDGE"));

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Right, KeyModifiers::NONE)]).await,
        None
    );
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Tab, KeyModifiers::NONE)]).await,
        None
    );
    let second_child = rendered(&draw_rows(&mut surface));
    assert_selected_item_row(&surface, "> child child-two");
    assert!(second_child.contains("> child child-two"));
    assert!(!second_child.contains("PRIVATE-REFERENCE-BRIDGE"));
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Enter, KeyModifiers::NONE)]).await,
        Some(InputEvent::ToolFollowChild {
            child_agent_id: rcode_protocol::AgentId::new("child-two"),
        })
    );
}

#[tokio::test]
async fn cli_api_10_failed_reference_live_terminal_without_start_renders_once_collapsed() {
    let mut config = CliConfig::default();
    config.show_tool_output = false;
    let (mut surface, _) = test_surface(&config, 120, 24);
    let session_id = rcode_protocol::SessionId::new("failed-reference-live-session");
    let mut presentation = tool_presentation(
        "exec-failed-reference-live",
        "Resume subagent",
        ToolPresentationMode::Reference,
        ToolPresentationStatus::Failed,
        "subagent is not registered",
        Vec::new(),
        None,
    );
    presentation.session_id = session_id.clone();
    presentation.agent_id = rcode_protocol::AgentId::new(format!(
        "{}.agent-0",
        session_id.0
    ));
    presentation.name = "resume_subagent".to_string();
    presentation.duration_ms = Some(34);
    surface.model.focus_session(Some(&session_id));

    surface
        .write_tool_presentation(Some(&session_id), &presentation, false)
        .await
        .expect("failed reference terminal writes");
    let frame = rendered(&draw_rows(&mut surface));
    let reason = "subagent is not registered";
    assert!(frame.contains("Resume subagent"), "{frame}");
    assert!(frame.contains("failed"), "{frame}");
    assert!(frame.contains(reason), "{frame}");
    assert_eq!(frame.matches(reason).count(), 1, "{frame}");
    assert!(frame.contains("0.034 s"), "{frame}");
}

#[tokio::test]
async fn cli_api_10_background_report_live_and_replay_frames_match_once() {
    let config = CliConfig::default();
    let session_id = rcode_protocol::SessionId::new("report-frame-session");
    let agent_id = rcode_protocol::AgentId::new(format!("{}.agent-0", session_id.0));
    let mut report = tool_presentation(
        "bgtask-report:task-1@exec-origin",
        "Background task",
        ToolPresentationMode::Collapsible,
        ToolPresentationStatus::Succeeded,
        "succeeded",
        Vec::new(),
        Some("REPORT PRIVATE BODY"),
    );
    report.session_id = session_id.clone();
    report.agent_id = agent_id;
    report.is_root = true;
    report.parent_execution_id = None;
    report.duration_ms = Some(12);
    report.result_segments = vec![rcode_protocol::ToolResultSegment {
        format: rcode_protocol::TextFormat::Markdown,
        text: "**report frame body**".to_string(),
        max_lines: None,
    }];

    let (mut live_surface, _) = test_surface(&config, 100, 24);
    live_surface.model.focus_session(Some(&session_id));
    live_surface
        .write_tool_presentation(Some(&session_id), &report, true)
        .await
        .expect("live report presentation writes");
    let live_frame = rendered(&draw_rows(&mut live_surface));
    assert!(live_frame.contains("Background task"), "{live_frame}");
    assert!(live_frame.contains("report frame body"), "{live_frame}");
    assert_eq!(live_frame.matches("Background task").count(), 1, "{live_frame}");
    assert!(!live_frame.contains("REPORT PRIVATE BODY"), "{live_frame}");
    assert!(!live_frame.contains("[system]"), "{live_frame}");

    let mut report_message = rcode_protocol::DialogMessage {
        id: None,
        role: rcode_protocol::Role::System,
        content: "REPORT MODEL BODY".to_string(),
        tool_calls: Vec::new(),
        tool_call_id: None,
        timestamp_ms: 3,
        extra: serde_json::Map::new(),
    };
    assert!(report.write_report_replay_metadata(&mut report_message));
    let replay = rcode_protocol::SessionReplay {
        root_messages: vec![report_message],
        child_replies: Vec::new(),
        root_retries: Vec::new(),
        tool_results: std::collections::BTreeMap::from([(
            0,
            rcode_protocol::ToolResultDisplay::markdown("**report frame body**".to_string()),
        )]),
    };
    let (mut replay_surface, _) = test_surface(&config, 100, 24);
    replay_surface.model.focus_session(Some(&session_id));
    replay_surface.model.seed_session_replay(&session_id, replay);
    let replay_frame = rendered(&draw_rows(&mut replay_surface));
    assert!(replay_frame.contains("Background task"), "{replay_frame}");
    assert!(replay_frame.contains("report frame body"), "{replay_frame}");
    assert_eq!(
        replay_frame.matches("Background task").count(),
        1,
        "{replay_frame}"
    );
    assert!(
        !replay_frame.contains("[system]"),
        "a report system row renders only as its tool block:\n{replay_frame}"
    );
    assert!(!replay_frame.contains("REPORT MODEL BODY"), "{replay_frame}");
    assert!(!replay_frame.contains("REPORT PRIVATE BODY"), "{replay_frame}");

    let live_rows = live_surface
        .model
        .transcript_visual_lines(100)
        .into_iter()
        .map(|line| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        })
        .filter(|row| !row.trim().is_empty())
        .collect::<Vec<_>>();
    let replay_rows = replay_surface
        .model
        .transcript_visual_lines(100)
        .into_iter()
        .map(|line| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        })
        .filter(|row| !row.trim().is_empty())
        .collect::<Vec<_>>();
    assert_eq!(
        live_rows, replay_rows,
        "live and replayed report tool blocks render identically"
    );
}

#[tokio::test]
async fn cli_api_10_failed_reference_replay_renders_header_reason_once() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 120, 60);
    let session_id = rcode_protocol::SessionId::new("failed-reference-replay-session");
    let agent_id = rcode_protocol::AgentId::new(format!("{}.agent-0", session_id.0));
    let turn_id = rcode_protocol::TurnId::new("failed-reference-replay-turn");
    let call_id = "call-failed-reference-replay";
    let reason = "subagent is not registered";
    let stored_error = format!("{reason} {}RAW-BODY-TAIL", "x".repeat(6000));

    let mut presentation = tool_presentation(
        "exec-failed-reference-replay",
        "Resume subagent",
        ToolPresentationMode::Reference,
        ToolPresentationStatus::Failed,
        "failed",
        Vec::new(),
        None,
    );
    presentation.session_id = session_id.clone();
    presentation.agent_id = agent_id.clone();
    presentation.turn_id = turn_id.clone();
    presentation.call_id = call_id.to_string();
    presentation.name = "resume_subagent".to_string();
    presentation.duration_ms = Some(34);
    presentation.revision = 1;

    let mut tool_message = rcode_protocol::DialogMessage {
        id: None,
        role: rcode_protocol::Role::Tool,
        content: stored_error.clone(),
        tool_calls: Vec::new(),
        tool_call_id: Some(call_id.to_string()),
        timestamp_ms: 3,
        extra: serde_json::Map::new(),
    };
    tool_message.extra.insert(
        rcode_protocol::TOOL_RESULT_IS_ERROR_KEY.to_string(),
        serde_json::Value::Bool(true),
    );
    presentation.write_metadata(&mut tool_message);
    let assistant = rcode_protocol::DialogMessage::assistant(
        "",
        vec![rcode_protocol::ToolCallRequest {
            id: call_id.to_string(),
            name: "resume_subagent".to_string(),
            arguments: serde_json::Map::new(),
        }],
        2,
    );
    let replay = rcode_protocol::SessionReplay {
        root_messages: vec![
            rcode_protocol::DialogMessage::user("resume the child", 1),
            assistant,
            tool_message,
        ],
        child_replies: Vec::new(),
        root_retries: Vec::new(),
        tool_results: std::collections::BTreeMap::new(),
    };
    surface.model.focus_session(Some(&session_id));
    surface.model.seed_session_replay(&session_id, replay);

    let frame = rendered(&draw_rows(&mut surface));
    assert!(frame.contains("✗ Resume subagent"), "{frame}");
    assert!(frame.contains("failed"), "{frame}");
    assert!(frame.contains(reason), "{frame}");
    assert_eq!(frame.matches(reason).count(), 1, "{frame}");
    assert!(frame.contains("0.034 s"), "{frame}");
    assert!(
        !frame.contains("RAW-BODY-TAIL"),
        "full stored error must not enter the transcript frame: {frame}"
    );

    let mut collapsed_config = config.clone();
    collapsed_config.show_tool_output = false;
    let _ = surface.model.set_config(
        &collapsed_config,
        &crate::config::SharedFrontendTemplates::default(),
        false,
    );
    let collapsed_frame = rendered(&draw_rows(&mut surface));
    assert!(collapsed_frame.contains(reason), "{collapsed_frame}");
    assert_eq!(collapsed_frame.matches(reason).count(), 1, "{collapsed_frame}");
    assert!(!collapsed_frame.contains("RAW-BODY-TAIL"), "{collapsed_frame}");
}

#[tokio::test]
async fn cli_api_10_failed_reference_detail_shows_error_and_links_even_when_collapsed() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 120, 24);
    let reason = "subagent is not registered";
    let stored_error = format!("{reason}\nstored failure detail line");

    let mut with_link = tool_presentation(
        "exec-failed-reference-detail",
        "Resume subagent",
        ToolPresentationMode::Reference,
        ToolPresentationStatus::Failed,
        reason,
        vec![rcode_protocol::ToolReference::Subagent {
            child_agent_id: rcode_protocol::AgentId::new("child-one"),
        }],
        Some(stored_error.as_str()),
    );
    with_link.name = "resume_subagent".to_string();
    with_link.duration_ms = Some(34);
    surface
        .show_tool_detail(&rcode_protocol::ToolPresentationDetail {
            presentation: with_link,
            next_offset_chars: None,
        })
        .await
        .expect("opens failed reference detail");
    let expanded = rendered(&draw_rows(&mut surface));
    assert!(expanded.contains("✗ Resume subagent"), "{expanded}");
    assert!(expanded.contains(reason), "{expanded}");
    assert!(expanded.contains("references:"), "{expanded}");
    assert!(expanded.contains("child child-one"), "{expanded}");
    assert!(expanded.contains("content:"), "{expanded}");
    assert!(expanded.contains("stored failure detail line"), "{expanded}");

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Char(' '), KeyModifiers::NONE)]).await,
        None
    );
    let collapsed = rendered(&draw_rows(&mut surface));
    assert!(collapsed.contains("collapsed"), "{collapsed}");
    assert!(collapsed.contains("✗ Resume subagent"), "{collapsed}");
    assert!(collapsed.contains(reason), "{collapsed}");
    assert!(
        !collapsed.contains("stored failure detail line"),
        "{collapsed}"
    );

    let mut without_links = tool_presentation(
        "exec-failed-reference-nolinks",
        "Resume subagent",
        ToolPresentationMode::Reference,
        ToolPresentationStatus::Failed,
        reason,
        Vec::new(),
        Some(stored_error.as_str()),
    );
    without_links.name = "resume_subagent".to_string();
    without_links.duration_ms = Some(34);
    surface
        .show_tool_detail(&rcode_protocol::ToolPresentationDetail {
            presentation: without_links,
            next_offset_chars: None,
        })
        .await
        .expect("opens failed reference detail without links");
    let frame = rendered(&draw_rows(&mut surface));
    assert!(frame.contains("✗ Resume subagent"), "{frame}");
    assert!(frame.contains(reason), "{frame}");
    assert!(frame.contains("references:"), "{frame}");
    assert!(frame.contains("(no child references)"), "{frame}");
    assert!(frame.contains("content:"), "{frame}");
    assert!(frame.contains("stored failure detail line"), "{frame}");

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Char(' '), KeyModifiers::NONE)]).await,
        None
    );
    let no_links_collapsed = rendered(&draw_rows(&mut surface));
    assert!(no_links_collapsed.contains("collapsed"), "{no_links_collapsed}");
    assert!(no_links_collapsed.contains("✗ Resume subagent"), "{no_links_collapsed}");
    assert!(no_links_collapsed.contains(reason), "{no_links_collapsed}");
    assert!(
        !no_links_collapsed.contains("stored failure detail line"),
        "{no_links_collapsed}"
    );
}

#[tokio::test]
async fn cli_api_10_tool_execution_completion_inserts_full_id() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 110, 22);
    let rows = vec![
        tool_presentation(
            "execution-alpha",
            "Read source",
            ToolPresentationMode::Inline,
            ToolPresentationStatus::Succeeded,
            "source text",
            Vec::new(),
            Some("PRIVATE-COMPLETION-BODY"),
        ),
        tool_presentation(
            "execution-beta",
            "Write output",
            ToolPresentationMode::Collapsible,
            ToolPresentationStatus::Failed,
            "permission denied",
            Vec::new(),
            Some("PRIVATE-COMPLETION-BODY"),
        ),
    ];
    surface.model.set_tool_summaries(&rows);
    surface.model.input = "/tools execution-".to_string();
    surface.model.cursor = surface.model.input.chars().count();

    let popup = surface
        .model
        .completion_popup()
        .expect("tool execution completion opens");
    let candidate = popup
        .candidates
        .iter()
        .find(|candidate| candidate.insert_text == "execution-beta")
        .expect("full execution ID is a candidate");
    assert_eq!(
        candidate.label,
        rcode_protocol::completion_id_label("execution-beta", Some("Write output"))
    );
    assert_eq!(
        candidate.description,
        "failed · collapsible · permission denied"
    );
    assert!(!candidate.label.contains("PRIVATE-COMPLETION-BODY"));
    surface.model.selected_index = popup
        .candidates
        .iter()
        .position(|candidate| candidate.insert_text == "execution-beta")
        .expect("execution candidate is selectable");
    assert!(rendered(&draw_rows(&mut surface)).contains(&candidate.label));

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Tab, KeyModifiers::NONE)]).await,
        None
    );
    assert_eq!(surface.model.input.trim_end(), "/tools execution-beta");
}






#[tokio::test]
async fn tool_result_mode_reflows_mounted_child_inspector_from_parent_setting() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 60);
    let summary = subagent_summary("child-mode", true);
    let session_id = rcode_protocol::SessionId::new("session-one");
    let child_turn = rcode_protocol::TurnId::new("child-mode-turn");
    let mut presentation = tool_presentation(
        "exec-child-mode",
        "Read child file",
        ToolPresentationMode::Collapsible,
        ToolPresentationStatus::Succeeded,
        "read a file",
        Vec::new(),
        None,
    );
    presentation.session_id = session_id;
    presentation.agent_id = summary.child_agent_id.clone();
    presentation.turn_id = child_turn;
    presentation.name = "read".to_string();
    presentation.is_root = false;
    presentation.result_segments = vec![rcode_protocol::ToolResultSegment {
        format: rcode_protocol::TextFormat::Markdown,
        text: format!(
            "```\n{}\n```",
            (0..16)
                .map(|index| format!("line {index:02}"))
                .collect::<Vec<_>>()
                .join("\n")
        ),
        max_lines: std::num::NonZeroU16::new(2),
    }];
    presentation.result_header_suffix = Some("16 lines".to_string());
    presentation.target = Some("src/main.rs:10@301-600".to_string());
    presentation.hook_rewritten = true;
    let mut tool_message = subagent_message(rcode_protocol::Role::Tool, "RAW-CHILD-CONTENT");
    tool_message.presentation = Some(presentation);
    let view = rcode_protocol::SubagentView {
        summary: summary.clone(),
        messages: vec![
            subagent_message(rcode_protocol::Role::User, "child prompt"),
            tool_message,
        ],
        live: Vec::new(),
        metrics: Vec::new(),
        truncated: false,
    };
    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&view.summary.child_agent_id);
    surface.show_subagent(&view);

    let notice = crate::display::TOOL_REWRITE_NOTICE;
    let brief = rendered(&draw_rows(&mut surface));
    assert!(brief.contains("Read child file"), "{brief}");
    assert!(brief.contains("line 00"), "{brief}");
    assert!(brief.contains("..."), "{brief}");
    assert!(brief.contains("16 lines"), "{brief}");
    let target = brief
        .find("src/main.rs:10@301-600")
        .expect("child inspector shows target");
    let suffix = brief.find("16 lines").expect("child inspector shows suffix");
    assert!(target < suffix, "{brief}");
    assert_eq!(brief.matches(notice).count(), 1, "{brief}");
    assert!(!brief.contains("line 01"), "{brief}");
    assert!(!brief.contains("RAW-CHILD-CONTENT"), "{brief}");

    let mut full_config = config.clone();
    full_config.tool_result_mode = ToolResultMode::Full;
    apply_tui_test_view(&mut surface, &full_config, false);
    let full = rendered(&draw_rows(&mut surface));
    assert!(full.contains("line 15"), "{full}");
    assert!(!full.contains("..."), "{full}");
    assert!(full.contains("16 lines"), "{full}");
    assert_eq!(full.matches(notice).count(), 1, "{full}");

    let mut hidden_config = config.clone();
    hidden_config.tool_result_mode = ToolResultMode::Hidden;
    apply_tui_test_view(&mut surface, &hidden_config, false);
    let hidden = rendered(&draw_rows(&mut surface));
    assert!(hidden.contains("Read child file"), "{hidden}");
    assert!(hidden.contains("16 lines"), "{hidden}");
    assert!(hidden.contains("src/main.rs:10@301-600"), "{hidden}");
    assert_eq!(hidden.matches(notice).count(), 1, "{hidden}");
    assert!(!hidden.contains("line 00"), "{hidden}");
    assert!(!hidden.contains('┌'), "{hidden}");
    assert!(!hidden.contains("RAW-CHILD-CONTENT"), "{hidden}");

    apply_tui_test_view(&mut surface, &full_config, false);
    let reused = surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("child inspector remains mounted")
        .transcript
        .transcript_visual_lines(80)
        .into_iter()
        .map(|line| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(reused.contains("line 15"), "{reused}");
}

#[tokio::test]
async fn cli_api_07_subagent_inspection_projects_transcript_and_preserves_parent_state() {
    let mut config = CliConfig::default();
    config.show_thinking = true;
    config.show_tool_output = true;
    let (mut surface, _) = test_surface(&config, 100, 26);
    surface.model.turn_footer = vec!["{turn_duration_ms|raw} ms".to_string()];
    surface.model.input = "unchanged parent draft".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    surface
        .write(OutputKind::Content, "PARENT-TRANSCRIPT", false)
        .await
        .expect("writes parent transcript");
    let parent_line_count = surface.model.lines.len();
    let parent_reading = surface.model.reading.clone();

    let summary = subagent_summary("child-one", true);
    let child_id = summary.child_agent_id.clone();
    let parent_id = summary.parent_agent_id.clone();
    let session_id = rcode_protocol::SessionId("session-one".to_string());
    let previous_turn = rcode_protocol::TurnId::new("child-turn-1");
    let anchor = rcode_protocol::TurnDisplayAnchor {
        session_id: session_id.clone(),
        agent_id: child_id.clone(),
        turn_id: previous_turn.clone(),
        record_id: "child-reply-1".to_string(),
        root_record_id: "root-input-1".to_string(),
        parent_record_id: Some("child-input-1".to_string()),
        parent_agent_id: Some(parent_id),
        kind: rcode_protocol::TurnDisplayAnchorKind::FinalReply,
        root_reply_ordinal: Some(1),
        interval_index: None,
    };
    let mut prior_reply = subagent_message(
        rcode_protocol::Role::Assistant,
        "anchored previous child answer",
    );
    prior_reply.anchor = Some(anchor);
    let current_turn = rcode_protocol::TurnId::new("child-turn-2");
    let current_reply = rcode_protocol::SubagentMessage {
        role: rcode_protocol::Role::Assistant,
        content: "current child answer".to_string(),
        tool_call_names: Vec::new(),
        thinking: Some(rcode_protocol::ThinkingDisplay {
            turn_id: current_turn.clone(),
            text: "current thinking text".to_string(),
        }),
        presentation: None,
        anchor: None,
    };
    let metrics = rcode_protocol::TurnMetricsView::from(rcode_protocol::TurnMetricsRecord {
        record_id: "child-reply-1".to_string(),
        parent_record_id: Some("child-input-1".to_string()),
        agent_id: child_id,
        turn_id: previous_turn,
        status: rcode_protocol::TurnCompletionStatus::Completed,
        completed_at_ms: 1,
        duration_ms: 42,
        totals: rcode_protocol::TurnMetricsTotals::default(),
        intervals: Vec::new(),
        response_ledger: false,
    });
    let view = rcode_protocol::SubagentView {
        summary,
        messages: vec![
            subagent_message(rcode_protocol::Role::User, "inherited parent question"),
            subagent_message(rcode_protocol::Role::Assistant, "inherited parent answer"),
            subagent_message(rcode_protocol::Role::System, "child system notice"),
            prior_reply,
        ],
        live: vec![
            rcode_protocol::SubagentActivity::ToolStarted {
                call_id: "call-1".to_string(),
                name: "search".to_string(),
                presentation: None,
            },
            rcode_protocol::SubagentActivity::ToolChunk {
                call_id: "call-1".to_string(),
                stream: "stdout".to_string(),
                text: "live tool output".to_string(),
                presentation: None,
            },
            rcode_protocol::SubagentActivity::ToolCompleted {
                call_id: "call-1".to_string(),
                name: "search".to_string(),
                is_error: false,
                content: String::new(),
                truncated: false,
                duration_ms: 5,
                delegated: false,
                presentation: None,
            },
            rcode_protocol::SubagentActivity::Error("child error notice".to_string()),
            rcode_protocol::SubagentActivity::Message(current_reply),
        ],
        metrics: vec![metrics],
        truncated: false,
    };

    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&view.summary.child_agent_id);
    surface.show_subagent(&view);
    let tail_screen = rendered(&draw_rows(&mut surface));
    for expected in [
        "researcher",
        "child-one",
        "parent-1",
        "forked snapshot",
        "running",
        "inspect inherited context",
        "current thinking text",
        "search",
        "live tool output",
        "child error notice",
        "[session · llm] child error notice",
        "current child answer",
        "Tab/Shift+Tab",
    ] {
        assert!(
            tail_screen.contains(expected),
            "tail viewport includes {expected}:\n{tail_screen}"
        );
    }

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Home, KeyModifiers::NONE)]).await,
        None
    );
    let history_screen = rendered(&draw_rows(&mut surface));
    for expected in [
        "inherited parent question",
        "inherited parent answer",
        "child system notice",
        "anchored previous child answer",
        "42 ms",
    ] {
        assert!(
            history_screen.contains(expected),
            "history viewport includes {expected}:\n{history_screen}"
        );
    }
    apply_tui_test_view(&mut surface, &config, false);
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::End, KeyModifiers::NONE)]).await,
        None
    );
    let no_thinking_screen = rendered(&draw_rows(&mut surface));
    assert!(
        !no_thinking_screen.contains("current thinking text"),
        "thinking is hidden in the tail viewport:\n{no_thinking_screen}"
    );

    let mut no_tool_output_config = config.clone();
    no_tool_output_config.show_tool_output = false;
    apply_tui_test_view(&mut surface, &no_tool_output_config, true);
    assert!(
        !surface
            .model
            .subagent_inspection
            .as_ref()
            .expect("child inspector remains mounted")
            .transcript
            .show_tool_output
    );
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::End, KeyModifiers::NONE)]).await,
        None
    );
    let no_tool_output_screen = rendered(&draw_rows(&mut surface));
    let tool_start_notice = crate::display::tool_started_notice("search");
    assert!(
        !no_tool_output_screen.contains("live tool output"),
        "tool output is hidden in the tail viewport:\n{no_tool_output_screen}"
    );
    assert!(
        !no_tool_output_screen.contains(&tool_start_notice),
        "tool start notice is hidden when tool output is disabled:\n{no_tool_output_screen}"
    );
    assert!(no_tool_output_screen.contains("current child answer"));
    assert!(no_tool_output_screen.contains("child error notice"));
    assert!(no_tool_output_screen.contains("[session · llm] child error notice"));

    apply_tui_test_view(&mut surface, &config, true);
    let restored_screen = rendered(&draw_rows(&mut surface));
    assert!(
        restored_screen.contains("live tool output"),
        "tool output is visible when enabled in the tail viewport:\n{restored_screen}"
    );
    assert!(restored_screen.contains(&tool_start_notice));
    assert_eq!(surface.model.lines.len(), parent_line_count);
    assert_eq!(surface.model.reading, parent_reading);
    assert_eq!(surface.model.input, "unchanged parent draft");

    write_operation_at(
        &mut surface,
        1,
        OutputKind::Notice,
        "INDEPENDENT-NOTIFICATION",
        "config.reload",
        ActivityStatus::Succeeded,
        0,
    )
    .await;
    surface.show_subagent(&view);
    assert!(!rendered(&draw_rows(&mut surface)).contains("INDEPENDENT-NOTIFICATION"));
    let mut stopped_view = view.clone();
    stopped_view.summary.running = false;
    surface.set_subagents(std::slice::from_ref(&stopped_view.summary));
    surface.show_subagent(&stopped_view);
    let stopped_screen = rendered(&draw_rows(&mut surface));
    assert!(stopped_screen.contains("Status: not running"));
    assert!(!stopped_screen.contains("Status: completed"));
}

#[tokio::test]
async fn subagent_inspector_replay_hydrates_child_tool_intervals_by_execution_id() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 26);
    surface.model.turn_footer = vec!["out {turn_output_tokens}".to_string()];
    let summary = subagent_summary("child-interval", false);
    let child_id = summary.child_agent_id.clone();
    let parent_id = summary.parent_agent_id.clone();
    let session_id = rcode_protocol::SessionId("session-one".to_string());
    let child_turn = rcode_protocol::TurnId::new("child-turn-1");
    let final_anchor = rcode_protocol::TurnDisplayAnchor {
        session_id: session_id.clone(),
        agent_id: child_id.clone(),
        turn_id: child_turn.clone(),
        record_id: "child-record".to_string(),
        root_record_id: "root-record".to_string(),
        parent_record_id: Some("root-record".to_string()),
        parent_agent_id: Some(parent_id),
        kind: rcode_protocol::TurnDisplayAnchorKind::FinalReply,
        root_reply_ordinal: Some(1),
        interval_index: None,
    };
    let mut first = tool_presentation(
        "child-exec-1",
        "Tool one",
        ToolPresentationMode::Collapsible,
        ToolPresentationStatus::Succeeded,
        "succeeded",
        Vec::new(),
        None,
    );
    first.session_id = session_id.clone();
    first.agent_id = child_id.clone();
    first.turn_id = child_turn.clone();
    first.name = "tool-one".to_string();
    first.is_root = false;
    first.parent_execution_id = Some("root-execution".to_string());
    let mut second = first.clone();
    second.execution_id = "child-exec-2".to_string();
    second.call_id = "call-child-exec-2".to_string();
    second.title = "Tool two".to_string();
    second.name = "tool-two".to_string();
    let mut first_message = subagent_message(rcode_protocol::Role::Tool, "");
    first_message.presentation = Some(first);
    let mut second_message = subagent_message(rcode_protocol::Role::Tool, "");
    second_message.presentation = Some(second);
    let mut final_message = subagent_message(rcode_protocol::Role::Assistant, "child final");
    final_message.anchor = Some(final_anchor);
    let totals = |output_tokens: u64| {
        let mut totals = rcode_protocol::TurnMetricsTotals {
            completed_responses: 1,
            ..Default::default()
        };
        totals.output_tokens = rcode_protocol::TurnMetricCount {
            known_sum: output_tokens,
            reported_responses: 1,
            overflowed: false,
        };
        totals
    };
    let intervals = vec![
        rcode_protocol::TurnInterval {
            record_id: "child-record".to_string(),
            index: 0,
            tool_execution_id: Some("child-exec-2".to_string()),
            duration_ms: 500,
            completed_at_ms: 1,
            totals: totals(11),
        },
        rcode_protocol::TurnInterval {
            record_id: "child-record".to_string(),
            index: 1,
            tool_execution_id: None,
            duration_ms: 300,
            completed_at_ms: 2,
            totals: totals(22),
        },
    ];
    let view = rcode_protocol::SubagentView {
        summary: summary.clone(),
        messages: vec![first_message, second_message, final_message],
        live: Vec::new(),
        metrics: vec![rcode_protocol::TurnMetricsView::from(
            rcode_protocol::TurnMetricsRecord {
                record_id: "child-record".to_string(),
                parent_record_id: Some("root-record".to_string()),
                agent_id: child_id,
                turn_id: child_turn,
                status: rcode_protocol::TurnCompletionStatus::Completed,
                completed_at_ms: 3,
                duration_ms: 1_000,
                totals: totals(99),
                intervals,
                response_ledger: false,
            },
        )],
        truncated: false,
    };
    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&view.summary.child_agent_id);
    surface.show_subagent(&view);
    let rows = surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("child inspector is mounted")
        .transcript
        .transcript_visual_lines(80)
        .into_iter()
        .map(|line| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        })
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>();
    assert_eq!(
        rows,
        vec![
            "✓ Tool one · tool-one · succeeded",
            "✓ Tool two · tool-two · succeeded",
            "out 11",
            "child final",
            "out 22",
        ]
    );
}

#[tokio::test]
async fn subagent_inspector_event_passed_projects_history_tool_interval() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 26);
    surface.model.turn_footer = vec!["out {turn_output_tokens}".to_string()];
    let summary = subagent_summary("child-event-passed", false);
    let child_id = summary.child_agent_id.clone();
    let session_id = rcode_protocol::SessionId::new("session-event-passed");
    let child_turn = rcode_protocol::TurnId::new("child-event-turn");
    let mut presentation = tool_presentation(
        "child-event-exec",
        "Event passed child tool",
        ToolPresentationMode::Collapsible,
        ToolPresentationStatus::Succeeded,
        "succeeded",
        Vec::new(),
        None,
    );
    presentation.session_id = session_id;
    presentation.agent_id = child_id;
    presentation.turn_id = child_turn;
    presentation.name = "child-event-tool".to_string();
    presentation.is_root = false;
    presentation.parent_execution_id = Some("root-execution".to_string());
    let mut totals = rcode_protocol::TurnMetricsTotals {
        completed_responses: 1,
        ..Default::default()
    };
    totals.output_tokens = rcode_protocol::TurnMetricCount {
        known_sum: 17,
        reported_responses: 1,
        overflowed: false,
    };
    presentation.turn_interval = Some(rcode_protocol::TurnInterval {
        record_id: "child-event-record".to_string(),
        index: 0,
        tool_execution_id: Some("child-event-exec".to_string()),
        duration_ms: 500,
        completed_at_ms: 1,
        totals,
    });
    let mut message = subagent_message(rcode_protocol::Role::Tool, "");
    message.presentation = Some(presentation);
    let view = rcode_protocol::SubagentView {
        summary: summary.clone(),
        messages: vec![message],
        live: Vec::new(),
        metrics: Vec::new(),
        truncated: false,
    };
    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&view.summary.child_agent_id);
    surface.show_subagent(&view);
    let rows = surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("child inspector is mounted")
        .transcript
        .transcript_visual_lines(80)
        .into_iter()
        .map(|line| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        })
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>();
    assert_eq!(
        rows,
        vec![
            "✓ Event passed child tool · child-event-tool · succeeded",
            "out 17",
        ]
    );
}

#[tokio::test]
async fn subagent_inspector_history_first_terminal_merges_exact_supplemental_interval() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 26);
    surface.model.turn_footer = vec!["out {turn_output_tokens}".to_string()];
    let summary = subagent_summary("child-history-first", true);
    let child_id = summary.child_agent_id.clone();
    let session_id = rcode_protocol::SessionId::new("session-history-first");
    let child_turn = rcode_protocol::TurnId::new("child-history-turn");
    let mut persisted = tool_presentation(
        "child-history-exec",
        "Persisted child tool",
        ToolPresentationMode::Collapsible,
        ToolPresentationStatus::Succeeded,
        "succeeded",
        Vec::new(),
        None,
    );
    persisted.session_id = session_id;
    persisted.agent_id = child_id;
    persisted.turn_id = child_turn;
    persisted.name = "child-tool".to_string();
    persisted.is_root = false;
    persisted.parent_execution_id = Some("root-execution".to_string());
    let mut message = subagent_message(rcode_protocol::Role::Tool, "");
    message.presentation = Some(persisted.clone());
    let mut live = persisted.clone();
    live.title = "Live overwrite".to_string();
    live.duration_ms = Some(9);
    let mut totals = rcode_protocol::TurnMetricsTotals {
        completed_responses: 1,
        ..Default::default()
    };
    totals.output_tokens = rcode_protocol::TurnMetricCount {
        known_sum: 13,
        reported_responses: 1,
        overflowed: false,
    };
    live.turn_interval = Some(rcode_protocol::TurnInterval {
        record_id: "child-history-record".to_string(),
        index: 0,
        tool_execution_id: Some("child-history-exec".to_string()),
        duration_ms: 500,
        completed_at_ms: 1,
        totals,
    });
    let view = rcode_protocol::SubagentView {
        summary: summary.clone(),
        messages: vec![message],
        live: vec![rcode_protocol::SubagentActivity::ToolCompleted {
            call_id: "call-child-history-exec".to_string(),
            name: "child-tool".to_string(),
            is_error: false,
            content: String::new(),
            truncated: false,
            duration_ms: 5,
            delegated: false,
            presentation: Some(live),
        }],
        metrics: Vec::new(),
        truncated: false,
    };
    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&view.summary.child_agent_id);
    surface.show_subagent(&view);
    let rows = surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("child inspector is mounted")
        .transcript
        .transcript_visual_lines(80)
        .into_iter()
        .map(|line| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        })
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>();
    assert_eq!(
        rows,
        vec![
            "✓ Persisted child tool · child-tool · succeeded",
            "out 13",
        ]
    );
}

#[tokio::test]
async fn subagent_inspector_renders_report_system_messages_as_tool_rows_once() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 26);
    let summary = subagent_summary("child-report", false);
    let child_id = summary.child_agent_id.clone();
    let session_id = rcode_protocol::SessionId::new("child-report-session");
    let mut persisted = tool_presentation(
        "bgtask-report:task-1@exec-origin",
        "Background task",
        ToolPresentationMode::Collapsible,
        ToolPresentationStatus::Succeeded,
        "succeeded",
        Vec::new(),
        Some("REPORT PRIVATE BODY"),
    );
    persisted.session_id = session_id.clone();
    persisted.agent_id = child_id.clone();
    persisted.is_root = false;
    persisted.parent_execution_id = Some("root-execution".to_string());
    persisted.duration_ms = Some(12);
    let mut message = subagent_message(rcode_protocol::Role::System, "REPORT SYSTEM BODY");
    message.presentation = Some(persisted);
    let mut live = tool_presentation(
        "bgtask-report:task-2@exec-origin",
        "Background live task",
        ToolPresentationMode::Collapsible,
        ToolPresentationStatus::Failed,
        "failed",
        Vec::new(),
        Some("LIVE PRIVATE BODY"),
    );
    live.session_id = session_id;
    live.agent_id = child_id;
    live.is_root = false;
    live.parent_execution_id = Some("root-execution".to_string());
    let mut live_message = subagent_message(rcode_protocol::Role::System, "LIVE SYSTEM BODY");
    live_message.presentation = Some(live);
    let view = rcode_protocol::SubagentView {
        summary: summary.clone(),
        messages: vec![message],
        live: vec![rcode_protocol::SubagentActivity::Message(live_message)],
        metrics: Vec::new(),
        truncated: false,
    };
    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&summary.child_agent_id);
    surface.show_subagent(&view);
    let screen = rendered(&draw_rows(&mut surface));
    assert!(screen.contains("Background task"), "{screen}");
    assert!(screen.contains("Background live task"), "{screen}");
    assert!(!screen.contains("[system]"), "{screen}");
    assert!(!screen.contains("REPORT SYSTEM BODY"), "{screen}");
    assert!(!screen.contains("LIVE SYSTEM BODY"), "{screen}");
    assert!(!screen.contains("REPORT PRIVATE BODY"), "{screen}");
    assert!(!screen.contains("LIVE PRIVATE BODY"), "{screen}");
}

#[tokio::test]
async fn subagent_inspector_live_tool_interval_renders_once() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 26);
    surface.model.turn_footer = vec!["out {turn_output_tokens}".to_string()];
    let summary = subagent_summary("child-live-interval", true);
    let child_id = summary.child_agent_id.clone();
    let session_id = rcode_protocol::SessionId::new("session-live");
    let child_turn = rcode_protocol::TurnId::new("child-live-turn");
    let mut running = tool_presentation(
        "child-live-exec",
        "Tool live",
        ToolPresentationMode::Collapsible,
        ToolPresentationStatus::Running,
        "running",
        Vec::new(),
        None,
    );
    running.session_id = session_id;
    running.agent_id = child_id;
    running.turn_id = child_turn;
    running.name = "tool-live".to_string();
    running.is_root = false;
    running.parent_execution_id = Some("root-execution".to_string());
    let mut done = running.clone();
    done.revision = 2;
    done.status = ToolPresentationStatus::Succeeded;
    done.summary = "succeeded".to_string();
    done.duration_ms = Some(5);
    let mut totals = rcode_protocol::TurnMetricsTotals {
        completed_responses: 1,
        ..Default::default()
    };
    totals.output_tokens = rcode_protocol::TurnMetricCount {
        known_sum: 13,
        reported_responses: 1,
        overflowed: false,
    };
    done.turn_interval = Some(rcode_protocol::TurnInterval {
        record_id: "child-live-record".to_string(),
        index: 0,
        tool_execution_id: Some("child-live-exec".to_string()),
        duration_ms: 500,
        completed_at_ms: 1,
        totals,
    });
    let view = rcode_protocol::SubagentView {
        summary: summary.clone(),
        messages: Vec::new(),
        live: vec![
            rcode_protocol::SubagentActivity::ToolStarted {
                call_id: "call-child-live-exec".to_string(),
                name: "tool-live".to_string(),
                presentation: Some(running),
            },
            rcode_protocol::SubagentActivity::ToolCompleted {
                call_id: "call-child-live-exec".to_string(),
                name: "tool-live".to_string(),
                is_error: false,
                content: String::new(),
                truncated: false,
                duration_ms: 5,
                delegated: false,
                presentation: Some(done),
            },
        ],
        metrics: Vec::new(),
        truncated: false,
    };
    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&view.summary.child_agent_id);
    surface.show_subagent(&view);
    let rows = surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("child inspector is mounted")
        .transcript
        .transcript_visual_lines(80)
        .into_iter()
        .map(|line| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        })
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>();
    assert_eq!(
        rows,
        vec![
            "✓ Tool live · tool-live · succeeded · 0.005 s",
            "out 13",
        ]
    );
}

#[tokio::test]
async fn cli_api_07_child_tool_streams_preserve_call_order_and_truncation() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 26);
    let summary = subagent_summary("child-tool-streams", true);
    let view = rcode_protocol::SubagentView {
        summary,
        messages: Vec::new(),
        live: vec![
            rcode_protocol::SubagentActivity::ToolStarted {
                call_id: "call-search".to_string(),
                name: "search".to_string(),
                presentation: None,
            },
            rcode_protocol::SubagentActivity::ToolChunk {
                call_id: "call-search".to_string(),
                stream: "stdout".to_string(),
                text: "**split ".to_string(),
                presentation: None,
            },
            rcode_protocol::SubagentActivity::ToolStarted {
                call_id: "call-read".to_string(),
                name: "read".to_string(),
                presentation: None,
            },
            rcode_protocol::SubagentActivity::ToolChunk {
                call_id: "call-read".to_string(),
                stream: "stderr".to_string(),
                text: "stderr output".to_string(),
                presentation: None,
            },
            rcode_protocol::SubagentActivity::ToolChunk {
                call_id: "call-search".to_string(),
                stream: "stdout".to_string(),
                text: "result**".to_string(),
                presentation: None,
            },
            rcode_protocol::SubagentActivity::ToolCompleted {
                call_id: "call-search".to_string(),
                name: "search".to_string(),
                is_error: false,
                content: String::new(),
                truncated: true,
                duration_ms: 8,
                delegated: false,
                presentation: None,
            },
            rcode_protocol::SubagentActivity::ToolCompleted {
                call_id: "call-read".to_string(),
                name: "read".to_string(),
                is_error: true,
                content: "read failed".to_string(),
                truncated: true,
                duration_ms: 2,
                delegated: false,
                presentation: None,
            },
        ],
        metrics: Vec::new(),
        truncated: false,
    };

    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&view.summary.child_agent_id);
    surface.show_subagent(&view);

    let transcript = &surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("child inspector is open")
        .transcript;
    let lines = &transcript.lines;
    let search_started = lines
        .iter()
        .position(|line| line.text == "[tool] search started")
        .expect("search start is projected");
    let search_output = lines
        .iter()
        .position(|line| line.text == "**split result**")
        .expect("search chunks for one call are continued together");
    let read_started = lines
        .iter()
        .position(|line| line.text == "[tool] read started")
        .expect("read start is projected");
    let read_output = lines
        .iter()
        .position(|line| line.text == "stderr output")
        .expect("stderr chunk is projected");
    assert!(search_started < search_output);
    assert!(search_output < read_started);
    assert!(read_started < read_output);
    assert_eq!(lines[read_output].kind, LineKind::Error);
    assert!(lines
        .iter()
        .any(|line| line.text == "[tool] search ok (8 ms) (truncated)"));
    assert!(lines
        .iter()
        .any(|line| line.text == "[tool] read error: read failed (truncated)"));

    let screen = rendered(&draw_rows(&mut surface));
    assert!(screen.contains("split result"));
    assert!(screen.contains("[tool] search ok (8 ms) (truncated)"));
    assert!(screen.contains("[tool] read error: read failed (truncated)"));
}

#[tokio::test]
async fn cli_api_10_child_inspector_shows_typed_references_without_bridge_content() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 26);
    let parent_summary = subagent_summary("child-parent", true);
    let child_summary = subagent_summary("child-referenced", false);
    let child_a = parent_summary.child_agent_id.clone();
    let child_b = child_summary.child_agent_id.clone();
    let session_id = rcode_protocol::SessionId::new("nested-session");

    let mut history_reference = tool_presentation(
        "execution-history-child",
        "Nested history child",
        ToolPresentationMode::Reference,
        ToolPresentationStatus::Succeeded,
        "child finished",
        vec![rcode_protocol::ToolReference::Subagent {
            child_agent_id: child_b.clone(),
        }],
        None,
    );
    history_reference.session_id = session_id.clone();
    history_reference.agent_id = child_a.clone();
    history_reference.is_root = false;

    let mut tool_message = subagent_message(
        rcode_protocol::Role::Tool,
        "PRIVATE-HISTORY-BRIDGE child-other",
    );
    tool_message.presentation = Some(history_reference);

    let mut live_started = tool_presentation(
        "execution-live-child",
        "Nested live child",
        ToolPresentationMode::Reference,
        ToolPresentationStatus::Running,
        "running",
        Vec::new(),
        None,
    );
    live_started.session_id = session_id.clone();
    live_started.agent_id = child_a.clone();
    live_started.is_root = false;
    live_started.revision = 1;

    let mut live_chunk = live_started.clone();
    live_chunk.revision = 2;
    live_chunk.summary = "streaming".to_string();

    let mut live_completed = live_started.clone();
    live_completed.revision = 3;
    live_completed.status = ToolPresentationStatus::Succeeded;
    live_completed.summary = "done".to_string();
    live_completed.references = vec![rcode_protocol::ToolReference::Subagent {
        child_agent_id: child_b.clone(),
    }];

    let view_a = rcode_protocol::SubagentView {
        summary: parent_summary.clone(),
        messages: vec![
            subagent_message(rcode_protocol::Role::User, "delegate work"),
            tool_message,
        ],
        live: vec![
            rcode_protocol::SubagentActivity::ToolStarted {
                call_id: "call-live-child".to_string(),
                name: "tool".to_string(),
                presentation: Some(live_started),
            },
            rcode_protocol::SubagentActivity::ToolChunk {
                call_id: "call-live-child".to_string(),
                stream: "stdout".to_string(),
                text: "PRIVATE-LIVE-CHUNK-BRIDGE".to_string(),
                presentation: Some(live_chunk),
            },
            rcode_protocol::SubagentActivity::ToolCompleted {
                call_id: "call-live-child".to_string(),
                name: "tool".to_string(),
                is_error: false,
                content: "PRIVATE-LIVE-RESULT-BRIDGE".to_string(),
                truncated: false,
                duration_ms: 7,
                delegated: true,
                presentation: Some(live_completed),
            },
            rcode_protocol::SubagentActivity::Answer("child A summary".to_string()),
        ],
        metrics: Vec::new(),
        truncated: false,
    };
    let view_b = rcode_protocol::SubagentView {
        summary: child_summary.clone(),
        messages: vec![subagent_message(
            rcode_protocol::Role::Assistant,
            "CHILD-B-ONLY-AFTER-OPEN",
        )],
        live: Vec::new(),
        metrics: Vec::new(),
        truncated: false,
    };

    surface.set_subagents(&[parent_summary, child_summary]);
    surface.begin_subagent(&child_a);
    surface.show_subagent(&view_a);

    let transcript = &surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("child A inspector is open")
        .transcript;
    let lines = &transcript.lines;
    assert!(
        lines.iter().all(|line| !line.text.contains("child-referenced")
            && !line.text.contains("child:")),
        "replay and live tool rows never render an inline child ID"
    );
    let linked = transcript
        .streams
        .tool_executions
        .values()
        .filter(|state| {
            state.presentation.references.iter().any(|reference| {
                matches!(
                    reference,
                    rcode_protocol::ToolReference::Subagent { child_agent_id }
                        if child_agent_id == &child_b
                )
            })
        })
        .count();
    assert_eq!(
        linked, 2,
        "the settled replay and completed live rows retain explicit typed links"
    );
    let live_rows = lines
        .iter()
        .filter(|line| line.text.contains("Nested live child"))
        .collect::<Vec<_>>();
    assert_eq!(live_rows.len(), 1, "live revisions update one row in place");
    assert!(live_rows[0].text.contains("succeeded"));
    assert!(
        lines
            .iter()
            .all(|line| !line.text.contains("PRIVATE-")
                && !line.text.contains("child-other")),
        "no bridge body or untyped name-derived child link is projected"
    );
    assert!(
        inspector_transcript_lines(&surface)
            .iter()
            .all(|line| !line.contains("child-referenced") && !line.contains("child:")),
        "replayed and live visual tool rows hide inline child IDs"
    );

    let inspected_screen = rendered(&draw_rows(&mut surface));
    assert!(inspected_screen.contains("Nested history child"));
    assert!(inspected_screen.contains("Nested live child"));
    assert!(inspected_screen.contains("child A summary"));
    assert!(!inspected_screen.contains("child-referenced"));
    assert!(!inspected_screen.contains("CHILD-B-ONLY-AFTER-OPEN"));

    let mut no_output_config = config.clone();
    no_output_config.show_tool_output = false;
    apply_tui_test_view(&mut surface, &no_output_config, true);
    let hidden_screen = rendered(&draw_rows(&mut surface));
    assert!(!hidden_screen.contains("child-referenced"));
    assert!(!hidden_screen.contains("PRIVATE-LIVE-CHUNK-BRIDGE"));
    assert!(!hidden_screen.contains("PRIVATE-HISTORY-BRIDGE"));

    surface.begin_subagent(&child_b);
    surface.show_subagent(&view_b);
    let opened_screen = rendered(&draw_rows(&mut surface));
    assert!(opened_screen.contains("CHILD-B-ONLY-AFTER-OPEN"));
    assert!(!opened_screen.contains("PRIVATE-HISTORY-BRIDGE"));
}

#[tokio::test]
async fn subagent_inspector_active_preview_visibility_replacement_and_result_markdown() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 96, 28);
    let summary = subagent_summary("child-preview", true);
    let child_id = summary.child_agent_id.clone();
    let session_id = rcode_protocol::SessionId::new("child-preview-session");
    let referenced = rcode_protocol::AgentId::new("child-linked");
    let call_id = "call-child-preview".to_string();
    let mut running = child_tool_presentation(
        &child_id,
        &session_id,
        "child-preview-exec",
        "Inspect preview",
    );
    running.revision = 1;
    running.preview = Some(tool_preview(
        "Searching files",
        "indexing source tree",
        2,
        rcode_protocol::ToolPreviewKind::Status,
    ));
    let mut view = rcode_protocol::SubagentView {
        summary: summary.clone(),
        messages: vec![subagent_message(
            rcode_protocol::Role::User,
            "inspect the child",
        )],
        live: vec![rcode_protocol::SubagentActivity::ToolStarted {
            call_id: call_id.clone(),
            name: "search".to_string(),
            presentation: Some(running.clone()),
        }],
        metrics: Vec::new(),
        truncated: false,
    };
    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&child_id);
    surface.show_subagent(&view);

    let first_screen = rendered(&draw_rows(&mut surface));
    assert!(first_screen.contains("Inspect preview"), "{first_screen}");
    assert!(first_screen.contains("Searching files"), "{first_screen}");
    assert!(
        first_screen.contains("indexing source tree"),
        "{first_screen}"
    );
    assert_eq!(
        first_screen.matches("Inspect preview").count(),
        1,
        "one tool row renders one header:\n{first_screen}"
    );
    assert!(
        !first_screen.contains('│'),
        "a tool without result Markdown stays unframed:\n{first_screen}"
    );

    let mut replaced = running.clone();
    replaced.revision = 2;
    replaced.preview = Some(tool_preview(
        "Searching files",
        "replacement preview tail",
        2,
        rcode_protocol::ToolPreviewKind::Status,
    ));
    view.live = vec![rcode_protocol::SubagentActivity::ToolStarted {
        call_id: call_id.clone(),
        name: "search".to_string(),
        presentation: Some(replaced),
    }];
    let before_replacement = surface.model.render_count;
    surface.show_subagent(&view);
    assert_eq!(
        surface.model.render_count,
        before_replacement + 1,
        "a preview-only replacement redraws once"
    );
    let replaced_screen = rendered(&draw_rows(&mut surface));
    assert!(
        replaced_screen.contains("replacement preview tail"),
        "{replaced_screen}"
    );
    assert!(
        !replaced_screen.contains("indexing source tree"),
        "{replaced_screen}"
    );
    assert_eq!(
        replaced_screen.matches("Inspect preview").count(),
        1,
        "preview replacement updates one tool row:\n{replaced_screen}"
    );

    let mut thinking = running.clone();
    thinking.revision = 3;
    thinking.preview = Some(tool_preview(
        "Thinking",
        "THINKING-PREVIEW-TAIL",
        3,
        rcode_protocol::ToolPreviewKind::Thinking,
    ));
    view.live = vec![rcode_protocol::SubagentActivity::ToolStarted {
        call_id: call_id.clone(),
        name: "search".to_string(),
        presentation: Some(thinking),
    }];
    surface.show_subagent(&view);
    let hidden_thinking_screen = rendered(&draw_rows(&mut surface));
    assert!(
        !hidden_thinking_screen.contains("THINKING-PREVIEW-TAIL"),
        "thinking previews hide while show_thinking is off:\n{hidden_thinking_screen}"
    );

    let mut thinking_config = config.clone();
    thinking_config.show_thinking = true;
    apply_tui_test_view(&mut surface, &thinking_config, true);
    let shown_thinking_screen = rendered(&draw_rows(&mut surface));
    assert!(
        shown_thinking_screen.contains("THINKING-PREVIEW-TAIL"),
        "thinking previews show when thinking visibility is enabled:\n{shown_thinking_screen}"
    );

    let mut hidden_config = thinking_config.clone();
    hidden_config.show_tool_output = false;
    apply_tui_test_view(&mut surface, &hidden_config, true);
    let hidden_tool_screen = rendered(&draw_rows(&mut surface));
    assert!(
        hidden_tool_screen.contains("Inspect preview"),
        "{hidden_tool_screen}"
    );
    assert!(
        !hidden_tool_screen.contains("THINKING-PREVIEW-TAIL"),
        "{hidden_tool_screen}"
    );
    apply_tui_test_view(&mut surface, &thinking_config, true);

    let mut settled = running.clone();
    settled.revision = 4;
    settled.status = ToolPresentationStatus::Succeeded;
    settled.summary = "succeeded".to_string();
    settled.duration_ms = Some(1_500);
    settled.preview = None;
    settled.references = vec![rcode_protocol::ToolReference::Subagent {
        child_agent_id: referenced.clone(),
    }];
    settled.result_segments = vec![rcode_protocol::ToolResultSegment {
        format: rcode_protocol::TextFormat::Markdown,
        text: "## Result summary\n\n**RESULT-DONE**".to_string(),
        max_lines: None,
    }];
    view.live = vec![
        rcode_protocol::SubagentActivity::ToolStarted {
            call_id: call_id.clone(),
            name: "search".to_string(),
            presentation: Some(running.clone()),
        },
        rcode_protocol::SubagentActivity::ToolCompleted {
            call_id: call_id.clone(),
            name: "search".to_string(),
            is_error: false,
            content: "RAW-SETTLED-BODY".to_string(),
            truncated: false,
            duration_ms: 1_500,
            delegated: false,
            presentation: Some(settled),
        },
    ];
    let before_settlement = surface.model.render_count;
    surface.show_subagent(&view);
    assert_eq!(
        surface.model.render_count,
        before_settlement + 1,
        "settlement clears the preview and redraws once"
    );
    let settled_lines = inspector_transcript_lines(&surface);
    assert!(
        settled_lines
            .iter()
            .all(|line| !line.contains("child-linked") && !line.contains("child:")),
        "settled child rows hide inline reference IDs: {settled_lines:?}"
    );
    let explicit_link_retained = surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("child inspector is open")
        .transcript
        .streams
        .tool_executions
        .values()
        .any(|state| {
            state.presentation.references
                == vec![rcode_protocol::ToolReference::Subagent {
                    child_agent_id: referenced.clone(),
                }]
        });
    assert!(
        explicit_link_retained,
        "the explicit typed reference remains available on the model"
    );
    let settled_screen = rendered(&draw_rows(&mut surface));
    assert!(
        !settled_screen.contains("THINKING-PREVIEW-TAIL"),
        "{settled_screen}"
    );
    assert!(settled_screen.contains("Inspect preview"), "{settled_screen}");
    assert!(settled_screen.contains("succeeded"), "{settled_screen}");
    assert!(settled_screen.contains("1.500 s"), "{settled_screen}");
    assert!(settled_screen.contains("Result summary"), "{settled_screen}");
    assert!(settled_screen.contains("RESULT-DONE"), "{settled_screen}");
    assert!(
        !settled_screen.contains("**RESULT-DONE**"),
        "{settled_screen}"
    );
    assert!(
        !settled_screen.contains("RAW-SETTLED-BODY"),
        "{settled_screen}"
    );
    assert!(!settled_screen.contains("child-linked"), "{settled_screen}");
    assert!(
        settled_screen.contains('│'),
        "result Markdown renders inside a frame:\n{settled_screen}"
    );

    let mut settled_no_output = thinking_config.clone();
    settled_no_output.show_tool_output = false;
    apply_tui_test_view(&mut surface, &settled_no_output, true);
    let hidden_result_screen = rendered(&draw_rows(&mut surface));
    assert!(
        hidden_result_screen.contains("Inspect preview"),
        "{hidden_result_screen}"
    );
    assert!(
        !hidden_result_screen.contains("RESULT-DONE"),
        "{hidden_result_screen}"
    );
    assert!(
        !hidden_result_screen.contains('│'),
        "hidden tool output removes the result frame:\n{hidden_result_screen}"
    );
}

#[tokio::test]
async fn subagent_inspector_preview_replacement_preserves_manual_scroll_and_clears() {
    let mut config = CliConfig::default();
    config.show_tool_output = true;
    let (mut surface, _) = test_surface(&config, 80, 24);
    let summary = subagent_summary("child-preview-scroll", true);
    let child_id = summary.child_agent_id.clone();
    let session_id = rcode_protocol::SessionId::new("child-preview-scroll-session");
    let call_id = "call-preview-scroll".to_string();
    let mut running = child_tool_presentation(
        &child_id,
        &session_id,
        "child-preview-scroll-exec",
        "Scroll tool",
    );
    running.revision = 1;
    running.preview = Some(tool_preview(
        "Scroll preview",
        "PREVIEW-BEFORE",
        2,
        rcode_protocol::ToolPreviewKind::Status,
    ));
    let answer = "AFTER-PREVIEW-ROW-01\nAFTER-PREVIEW-ROW-02";
    let mut view = rcode_protocol::SubagentView {
        summary,
        messages: (0..40)
            .map(|index| {
                subagent_message(
                    rcode_protocol::Role::System,
                    &format!("CHILD-SCROLL-ENTRY-{index:02}"),
                )
            })
            .collect(),
        live: vec![
            rcode_protocol::SubagentActivity::ToolStarted {
                call_id: call_id.clone(),
                name: "search".to_string(),
                presentation: Some(running.clone()),
            },
            rcode_protocol::SubagentActivity::Answer(answer.to_string()),
        ],
        metrics: Vec::new(),
        truncated: false,
    };
    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&child_id);
    surface.show_subagent(&view);
    let tail_screen = rendered(&draw_rows(&mut surface));
    assert!(tail_screen.contains("PREVIEW-BEFORE"), "{tail_screen}");

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::PageUp, KeyModifiers::NONE)]).await,
        None
    );
    let manual_rows = draw_rows(&mut surface);
    let manual_screen = rendered(&manual_rows);
    assert!(!manual_screen.contains("PREVIEW-BEFORE"), "{manual_screen}");
    assert!(
        matches!(
            surface
                .model
                .subagent_inspection
                .as_ref()
                .expect("child inspector is open")
                .transcript
                .reading,
            transcript_reading::TranscriptReading::Manual(_)
        ),
        "PageUp establishes a manual child reading anchor"
    );

    let mut replaced = running.clone();
    replaced.revision = 2;
    replaced.preview = Some(tool_preview(
        "Scroll preview",
        "PREVIEW-AFTER-1\nPREVIEW-AFTER-2\nPREVIEW-AFTER-3",
        6,
        rcode_protocol::ToolPreviewKind::Status,
    ));
    view.live = vec![
        rcode_protocol::SubagentActivity::ToolStarted {
            call_id: call_id.clone(),
            name: "search".to_string(),
            presentation: Some(replaced.clone()),
        },
        rcode_protocol::SubagentActivity::Answer(answer.to_string()),
    ];
    let before_replacement = surface.model.render_count;
    surface.show_subagent(&view);
    assert_eq!(
        surface.model.render_count,
        before_replacement + 1,
        "preview replacement redraws once"
    );
    let after_rows = draw_rows(&mut surface);
    assert_eq!(
        after_rows, manual_rows,
        "manual child scroll stays stable across a preview replacement"
    );
    assert!(
        matches!(
            surface
                .model
                .subagent_inspection
                .as_ref()
                .expect("child inspector is open")
                .transcript
                .reading,
            transcript_reading::TranscriptReading::Manual(_)
        ),
        "preview replacement keeps the manual reading anchor"
    );
    assert!(
        !rendered(&after_rows).contains("PREVIEW-AFTER-1"),
        "the replacement preview stays below the manual viewport"
    );

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::End, KeyModifiers::NONE)]).await,
        None
    );
    let tail_replaced_screen = rendered(&draw_rows(&mut surface));
    assert!(
        tail_replaced_screen.contains("PREVIEW-AFTER-1"),
        "{tail_replaced_screen}"
    );
    assert!(
        !tail_replaced_screen.contains("PREVIEW-BEFORE"),
        "{tail_replaced_screen}"
    );
    assert_eq!(
        tail_replaced_screen.matches("Scroll tool").count(),
        1,
        "preview replacement keeps one tool block:\n{tail_replaced_screen}"
    );

    let mut cleared = replaced;
    cleared.revision = 3;
    cleared.preview = None;
    view.live = vec![
        rcode_protocol::SubagentActivity::ToolStarted {
            call_id: call_id.clone(),
            name: "search".to_string(),
            presentation: Some(cleared),
        },
        rcode_protocol::SubagentActivity::Answer(answer.to_string()),
    ];
    surface.show_subagent(&view);
    let cleared_screen = rendered(&draw_rows(&mut surface));
    assert!(
        !cleared_screen.contains("PREVIEW-AFTER-"),
        "clearing replaces the preview without leaving stale rows:\n{cleared_screen}"
    );
    assert!(cleared_screen.contains("Scroll tool"), "{cleared_screen}");
    assert_eq!(
        cleared_screen.matches("Scroll tool").count(),
        1,
        "clearing keeps one tool block:\n{cleared_screen}"
    );
}

#[tokio::test]
async fn subagent_inspector_preview_replacement_keeps_tool_body_anchor() {
    let mut config = CliConfig::default();
    config.show_tool_output = true;
    let (mut surface, _) = test_surface(&config, 80, 18);
    let summary = subagent_summary("child-preview-body-anchor", true);
    let child_id = summary.child_agent_id.clone();
    let session_id = rcode_protocol::SessionId::new("child-preview-body-anchor-session");
    let call_id = "call-preview-body-anchor".to_string();
    let mut running = child_tool_presentation(
        &child_id,
        &session_id,
        "child-preview-body-anchor-exec",
        "Body tool",
    );
    running.revision = 1;
    running.preview = Some(tool_preview(
        "Scroll preview",
        "BODY-PREVIEW-BEFORE",
        2,
        rcode_protocol::ToolPreviewKind::Status,
    ));
    let answer = (0..20)
        .map(|index| format!("BODY-ANSWER-ROW-{index:02}"))
        .collect::<Vec<_>>()
        .join("\n\n");
    let mut view = rcode_protocol::SubagentView {
        summary,
        messages: Vec::new(),
        live: vec![
            rcode_protocol::SubagentActivity::ToolStarted {
                call_id: call_id.clone(),
                name: "search".to_string(),
                presentation: Some(running.clone()),
            },
            rcode_protocol::SubagentActivity::Answer(answer.clone()),
        ],
        metrics: Vec::new(),
        truncated: false,
    };
    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&child_id);
    surface.show_subagent(&view);

    let tool_block = surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("child inspector is open")
        .transcript
        .streams
        .tool_executions
        .values()
        .next()
        .expect("child tool block exists")
        .block;
    {
        let transcript = &mut surface
            .model
            .subagent_inspection
            .as_mut()
            .expect("child inspector is open")
            .transcript;
        transcript.reading = transcript_reading::TranscriptReading::Manual(
            transcript_reading::TranscriptAnchor {
                block: tool_block,
                source_line: 1,
                visual_row: 0,
            },
        );
        transcript.projection.invalidate();
    }
    let before_screen = rendered(&draw_rows(&mut surface));
    assert!(
        before_screen.contains("BODY-PREVIEW-BEFORE"),
        "the manual anchor shows the preview body row:\n{before_screen}"
    );
    assert!(
        matches!(
            surface
                .model
                .subagent_inspection
                .as_ref()
                .expect("child inspector is open")
                .transcript
                .reading,
            transcript_reading::TranscriptReading::Manual(_)
        ),
        "manual preview-body reading stays anchored"
    );

    let mut replaced = running;
    replaced.revision = 2;
    replaced.preview = Some(tool_preview(
        "Scroll preview",
        "BODY-PREVIEW-AFTER",
        2,
        rcode_protocol::ToolPreviewKind::Status,
    ));
    view.live = vec![
        rcode_protocol::SubagentActivity::ToolStarted {
            call_id: call_id.clone(),
            name: "search".to_string(),
            presentation: Some(replaced.clone()),
        },
        rcode_protocol::SubagentActivity::Answer(answer.clone()),
    ];
    surface.show_subagent(&view);
    let after_screen = rendered(&draw_rows(&mut surface));
    assert!(
        after_screen.contains("BODY-PREVIEW-AFTER"),
        "{after_screen}"
    );
    assert!(!after_screen.contains("BODY-PREVIEW-BEFORE"), "{after_screen}");
    assert!(
        matches!(
            surface
                .model
                .subagent_inspection
                .as_ref()
                .expect("child inspector is open")
                .transcript
                .reading,
            transcript_reading::TranscriptReading::Manual(_)
        ),
        "preview replacement stays anchored on the tool body row"
    );

    let mut cleared = replaced;
    cleared.revision = 3;
    cleared.preview = None;
    view.live = vec![
        rcode_protocol::SubagentActivity::ToolStarted {
            call_id,
            name: "search".to_string(),
            presentation: Some(cleared),
        },
        rcode_protocol::SubagentActivity::Answer(answer),
    ];
    surface.show_subagent(&view);
    let cleared_screen = rendered(&draw_rows(&mut surface));
    assert!(
        cleared_screen.contains("Body tool"),
        "clearing the preview keeps the surviving tool header in view instead of the next block:\n{cleared_screen}"
    );
    assert!(
        !cleared_screen.contains("BODY-PREVIEW-AFTER"),
        "{cleared_screen}"
    );
    let transcript = &surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("child inspector is open")
        .transcript;
    let block = transcript
        .streams
        .tool_executions
        .values()
        .next()
        .expect("child tool block exists")
        .block;
    assert_eq!(
        transcript.reading,
        transcript_reading::TranscriptReading::Manual(transcript_reading::TranscriptAnchor {
            block,
            source_line: 0,
            visual_row: 0,
        }),
        "clearing the preview remaps the body anchor to the surviving tool header"
    );
}

#[tokio::test]
async fn child_inspector_summary_refresh_preserves_reading_and_draws_once() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 80, 14);
    let summary = subagent_summary("child-refresh", true);
    let mut view = rcode_protocol::SubagentView {
        summary,
        messages: (0..40)
            .map(|index| {
                subagent_message(
                    rcode_protocol::Role::System,
                    &format!("CHILD-REFRESH-ENTRY-{index:02}"),
                )
            })
            .collect(),
        live: Vec::new(),
        metrics: Vec::new(),
        truncated: false,
    };
    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&view.summary.child_agent_id);
    surface.show_subagent(&view);
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::PageUp, KeyModifiers::NONE)]).await,
        None
    );
    let reading = surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("child inspector is open")
        .transcript
        .reading
        .clone();
    let lines_ptr = surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("child inspector is open")
        .transcript
        .lines
        .as_ptr();

    view.summary.running = false;
    view.summary.failed = Some(true);
    view.summary.retryable = Some(true);
    let before_refresh = surface.model.render_count;
    surface.refresh_subagent(std::slice::from_ref(&view.summary), Some(&view));
    assert_eq!(
        surface.model.render_count,
        before_refresh + 1,
        "combined list and view refresh draws once"
    );
    let inspection = surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("child inspector stays mounted");
    assert_eq!(inspection.transcript.reading, reading);
    assert_eq!(inspection.transcript.lines.as_ptr(), lines_ptr);
    assert_eq!(inspection.summary.as_ref(), Some(&view.summary));
    let screen = rendered(&draw_rows(&mut surface));
    assert!(screen.contains("Status: failed · retryable"), "{screen}");
    assert!(!screen.contains("Status: running"), "{screen}");

    let unchanged_render_count = surface.model.render_count;
    surface.refresh_subagent(std::slice::from_ref(&view.summary), Some(&view));
    assert_eq!(
        surface.model.render_count, unchanged_render_count,
        "unchanged child refresh does not redraw"
    );
    assert_eq!(
        surface
            .model
            .subagent_inspection
            .as_ref()
            .expect("child inspector stays mounted")
            .transcript
            .lines
            .as_ptr(),
        lines_ptr
    );

    view.summary.title = Some("Renamed child".to_string());
    let title_refresh = surface.model.render_count;
    surface.show_subagent(&view);
    assert_eq!(
        surface.model.render_count,
        title_refresh + 1,
        "summary-only direct view refresh draws once"
    );
    let inspection = surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("child inspector stays mounted");
    assert_eq!(inspection.transcript.reading, reading);
    assert_eq!(inspection.transcript.lines.as_ptr(), lines_ptr);
    assert_eq!(inspection.summary.as_ref(), Some(&view.summary));
    let screen = rendered(&draw_rows(&mut surface));
    assert!(screen.contains("Renamed child"), "{screen}");
    assert!(screen.contains("Status: failed · retryable"), "{screen}");
}

#[tokio::test]
async fn cli_api_07_subagent_inspection_preserves_scroll_and_routes_readonly_keys() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 80, 18);
    surface.model.input = "keep this draft".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    let summary = subagent_summary("child-scroll", true);
    let mut view = rcode_protocol::SubagentView {
        summary,
        messages: (0..60)
            .map(|index| {
                subagent_message(
                    rcode_protocol::Role::System,
                    &format!("CHILD-ENTRY-{index:02}"),
                )
            })
            .collect(),
        live: vec![rcode_protocol::SubagentActivity::Message(subagent_message(
            rcode_protocol::Role::System,
            "SETTLED-LIVE",
        ))],
        metrics: Vec::new(),
        truncated: false,
    };

    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&view.summary.child_agent_id);
    surface.show_subagent(&view);
    assert!(rendered(&draw_rows(&mut surface)).contains("SETTLED-LIVE"));
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::PageUp, KeyModifiers::NONE)]).await,
        None
    );
    let page_screen = rendered(&draw_rows(&mut surface));
    assert!(
        page_screen.contains("CHILD-ENTRY-") && !page_screen.contains("SETTLED-LIVE"),
        "PageUp shows an earlier child transcript viewport:\n{page_screen}"
    );
    let reading_before_refresh = surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("child result remains open")
        .transcript
        .reading
        .clone();
    assert!(
        matches!(
            reading_before_refresh.clone(),
            transcript_reading::TranscriptReading::Manual(_)
        ),
        "PageUp records a manual reading anchor; visible viewport:\n{page_screen}"
    );

    let previous_anchor = match reading_before_refresh {
        transcript_reading::TranscriptReading::Manual(anchor) => anchor,
        transcript_reading::TranscriptReading::FollowTail => {
            panic!("PageUp established a manual child reading anchor")
        }
    };
    let anchored_text = surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("child result remains open")
        .transcript
        .lines
        .iter()
        .find(|line| {
            line.block == Some(previous_anchor.block)
                && line.source_line == previous_anchor.source_line
        })
        .map(|line| line.text.clone())
        .expect("manual anchor resolves to a child message");
    let first_retained_entry = anchored_text
        .strip_prefix("[system] CHILD-ENTRY-")
        .and_then(|entry| entry.parse::<usize>().ok())
        .expect("manual anchor identifies the projected child system message");
    assert!(
        first_retained_entry < 59,
        "the manual viewport has a following child entry after {anchored_text}"
    );
    let expected_first_visible_entry =
        format!("[system] CHILD-ENTRY-{:02}", first_retained_entry + 1);
    let assert_layout_blank_anchor =
        |screen: &str, anchor: transcript_reading::TranscriptAnchor| {
            assert_eq!(
                anchor.visual_row, 1,
                "source message {anchored_text} anchors its following layout row; actual anchor block={} source_line={} visual_row={}:\n{screen}",
                anchor.block, anchor.source_line, anchor.visual_row
            );
            let screen_rows = screen.lines().collect::<Vec<_>>();
            let task_row = screen_rows
                .iter()
                .position(|line| line.contains("Task: inspect inherited context"))
                .expect("pinned child task header is visible");
            assert!(
                screen_rows
                    .get(task_row + 1)
                    .is_some_and(|row| is_separator_row_text(row)),
                "a popup separator follows the pinned child task header:\n{screen}"
            );
            assert!(
                screen_rows.get(task_row + 2).is_some_and(|row| row.is_empty()),
                "the top transcript row is the anchored layout blank after {anchored_text}:\n{screen}"
            );
            assert!(
                screen_rows
                    .get(task_row + 3)
                    .is_some_and(|row| row.contains(expected_first_visible_entry.as_str())),
                "the first visible child entry follows the anchored layout blank; expected {expected_first_visible_entry}:\n{screen}"
            );
        };
    assert_layout_blank_anchor(&page_screen, previous_anchor);
    view.messages = (first_retained_entry..60)
        .map(|index| {
            subagent_message(
                rcode_protocol::Role::System,
                &format!("CHILD-ENTRY-{index:02}"),
            )
        })
        .collect();
    view.messages.push(subagent_message(
        rcode_protocol::Role::System,
        "SETTLED-LIVE",
    ));
    view.messages.push(subagent_message(
        rcode_protocol::Role::System,
        "CHILD-ENTRY-60",
    ));
    view.live.clear();
    surface.show_subagent(&view);
    let manual_screen = rendered(&draw_rows(&mut surface));
    let refreshed_reading = &surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("refreshed child result remains open")
        .transcript
        .reading;
    let refreshed_anchor = match refreshed_reading {
        transcript_reading::TranscriptReading::Manual(anchor) => anchor,
        transcript_reading::TranscriptReading::FollowTail => {
            panic!("refresh preserves the manual child reading anchor")
        }
    };
    assert_ne!(
        refreshed_anchor.block, previous_anchor.block,
        "settlement compaction replaces the block ID while retaining the message"
    );
    assert_eq!(
        refreshed_anchor.visual_row, previous_anchor.visual_row,
        "settlement preserves the source message's layout-row offset"
    );
    assert_layout_blank_anchor(&manual_screen, *refreshed_anchor);
    assert!(
        !manual_screen.contains("CHILD-ENTRY-60"),
        "refresh stays away from the new tail:\n{manual_screen}"
    );
    assert!(
        !manual_screen.contains("SETTLED-LIVE"),
        "settled live content remains below the manual viewport:\n{manual_screen}"
    );

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::End, KeyModifiers::NONE)]).await,
        None
    );
    let tail_screen = rendered(&draw_rows(&mut surface));
    assert!(tail_screen.contains("CHILD-ENTRY-60"), "{tail_screen}");
    assert!(tail_screen.contains("SETTLED-LIVE"), "{tail_screen}");
    assert_eq!(
        surface
            .model
            .subagent_inspection
            .as_ref()
            .expect("child result remains open")
            .transcript
            .reading,
        transcript_reading::TranscriptReading::FollowTail
    );
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Tab, KeyModifiers::NONE)]).await,
        Some(InputEvent::SubagentCycle { backwards: false })
    );
    assert_eq!(
        process_inputs_again(
            &mut surface,
            vec![key(KeyCode::BackTab, KeyModifiers::SHIFT)]
        )
        .await,
        Some(InputEvent::SubagentCycle { backwards: true })
    );
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Enter, KeyModifiers::NONE)]).await,
        None
    );
    assert_eq!(surface.model.input, "keep this draft");
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Esc, KeyModifiers::NONE)]).await,
        Some(InputEvent::SubagentClose)
    );
    surface.close_subagent();
    assert_eq!(surface.model.input, "keep this draft");
    assert_eq!(surface.model.lines.len(), 0);
    assert!(surface.model.private_feedback.is_none());
}
#[tokio::test]
async fn cli_api_07_pending_subagent_inspection_stays_modal_and_preserves_shared_notices() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 20);
    surface.model.input = "keep this parent draft".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    let parent_text = (0..48)
        .map(|index| format!("PARENT-ENTRY-{index:02}"))
        .collect::<Vec<_>>()
        .join("\n");
    surface
        .write(OutputKind::Content, &parent_text, false)
        .await
        .expect("writes parent transcript");
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::PageUp, KeyModifiers::NONE)]).await,
        None
    );
    let parent_reading = surface.model.reading.clone();
    assert!(matches!(
        parent_reading,
        transcript_reading::TranscriptReading::Manual(_)
    ));
    let parent_line_count = surface.model.lines.len();

    let first_summary = subagent_summary("pending-child-one", false);
    let second_summary = subagent_summary("pending-child-two", true);
    let first_id = first_summary.child_agent_id.clone();
    let second_id = second_summary.child_agent_id.clone();
    surface.set_subagents(&[first_summary.clone(), second_summary.clone()]);
    let pending_notices = std::iter::once("SHARED-PENDING-NOTICE".to_string())
        .chain((0..12).map(|index| format!("PENDING-NOTICE-{index:02}")))
        .collect::<Vec<_>>()
        .join("\n");
    surface
        .write_private_notice(PrivateNoticeKind::HistoryFailure, &pending_notices)
        .await
        .expect("writes a shared private notice");
    surface.begin_subagent(&first_id);
    let first_screen = rendered(&draw_rows(&mut surface));
    assert!(first_screen.contains("pending-child-one"));
    assert!(first_screen.contains("not running"));
    assert!(first_screen.contains("SHARED-PENDING-NOTICE"));
    assert!(!first_screen.contains("completed"));
    let visible_notices = first_screen
        .lines()
        .filter(|line| line.contains("PENDING-NOTICE-"))
        .count();
    assert!(
        visible_notices <= MAX_SUBAGENT_NOTICE_ROWS,
        "the pending notice region is bounded:\n{first_screen}"
    );
    let feedback_address = surface
        .model
        .private_feedback
        .as_ref()
        .expect("pending inspector keeps private feedback")
        as *const PrivateFeedback;
    let initial_notice_scroll = surface
        .model
        .private_feedback
        .as_ref()
        .expect("pending inspector keeps private feedback")
        .scroll;
    assert_eq!(initial_notice_scroll, 0);

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::End, KeyModifiers::NONE)]).await,
        None
    );
    let notice_tail = rendered(&draw_rows(&mut surface));
    assert!(notice_tail.contains("PENDING-NOTICE-11"), "{notice_tail}");
    assert!(
        notice_tail
            .lines()
            .filter(|line| line.contains("PENDING-NOTICE-"))
            .count()
            <= MAX_SUBAGENT_NOTICE_ROWS,
        "the bounded notice region can scroll to later notices:\n{notice_tail}"
    );
    let feedback_after_end = surface
        .model
        .private_feedback
        .as_ref()
        .expect("pending inspector keeps private feedback");
    let expected_notice_scroll =
        visual_scroll_max(feedback_after_end.rows.len(), feedback_after_end.height);
    assert_eq!(
        feedback_after_end.scroll, expected_notice_scroll,
        "End must reach the final notice page (rows={}, height={}, expected={}, actual={}):\n{notice_tail}",
        feedback_after_end.rows.len(),
        feedback_after_end.height,
        expected_notice_scroll,
        feedback_after_end.scroll
    );
    assert!(
        feedback_after_end.scroll > initial_notice_scroll,
        "End must advance the pending notice offset:\n{notice_tail}"
    );
    let notice_scroll = feedback_after_end.scroll;

    let first_view = rcode_protocol::SubagentView {
        summary: first_summary.clone(),
        messages: vec![subagent_message(
            rcode_protocol::Role::Assistant,
            "LATE-FIRST-RESULT",
        )],
        live: Vec::new(),
        metrics: Vec::new(),
        truncated: false,
    };
    let second_view = rcode_protocol::SubagentView {
        summary: second_summary,
        messages: vec![subagent_message(
            rcode_protocol::Role::Assistant,
            "LATE-SECOND-RESULT",
        )],
        live: Vec::new(),
        metrics: Vec::new(),
        truncated: false,
    };
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Tab, KeyModifiers::NONE)]).await,
        Some(InputEvent::SubagentCycle { backwards: false })
    );
    surface.begin_subagent(&second_id);
    let feedback = surface
        .model
        .private_feedback
        .as_ref()
        .expect("cycling keeps the shared notice buffer");
    assert_eq!(
        feedback.notices.first().map(|notice| notice.output.text.as_str()),
        Some(pending_notices.as_str())
    );
    assert!(feedback.notices.first().is_some_and(|notice| {
        notice.output.text.starts_with("SHARED-PENDING-NOTICE")
    }));
    assert_eq!(
        feedback_address,
        surface
            .model
            .private_feedback
            .as_ref()
            .expect("cycling keeps the mounted feedback buffer")
            as *const PrivateFeedback
    );
    assert_eq!(
        surface
            .model
            .private_feedback
            .as_ref()
            .expect("cycling keeps the mounted feedback buffer")
            .scroll,
        notice_scroll
    );
    surface.show_subagent(&first_view);
    let selected_second = surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("cycle keeps the inspector mounted");
    assert_eq!(selected_second.child_agent_id(), &second_id);
    assert!(selected_second.is_pending());
    assert!(!rendered(&draw_rows(&mut surface)).contains("LATE-FIRST-RESULT"));

    assert_eq!(
        process_inputs_again(
            &mut surface,
            vec![key(KeyCode::BackTab, KeyModifiers::SHIFT)]
        )
        .await,
        Some(InputEvent::SubagentCycle { backwards: true })
    );
    surface.begin_subagent(&first_id);
    surface.show_subagent(&second_view);
    let selected_first = surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("backward cycle keeps the inspector mounted");
    assert_eq!(selected_first.child_agent_id(), &first_id);
    assert!(selected_first.is_pending());

    assert_eq!(
        process_inputs_again(
            &mut surface,
            vec![key(KeyCode::Char('x'), KeyModifiers::NONE)]
        )
        .await,
        None
    );
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Enter, KeyModifiers::NONE)]).await,
        None
    );
    assert_eq!(surface.model.input, "keep this parent draft");
    assert_eq!(surface.model.lines.len(), parent_line_count);
    assert_eq!(surface.model.reading, parent_reading);
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Esc, KeyModifiers::NONE)]).await,
        Some(InputEvent::SubagentClose)
    );
    surface.close_subagent();
    assert_eq!(surface.model.input, "keep this parent draft");
    assert_eq!(surface.model.lines.len(), parent_line_count);
    assert_eq!(surface.model.reading, parent_reading);
    surface.show_subagent(&first_view);
    assert!(surface.model.subagent_inspection.is_none());
    assert!(surface.model.private_feedback.is_none());

    surface.begin_subagent(&first_id);
    surface.show_subagent(&first_view);
    let matched_view = rendered(&draw_rows(&mut surface));
    assert!(matched_view.contains("LATE-FIRST-RESULT"));
    assert!(matched_view.contains("Status: not running"));
    assert!(!matched_view.contains("Status: completed"));
    assert!(
        !surface
            .model
            .subagent_inspection
            .as_ref()
            .expect("matching child result replaces pending state")
            .is_pending()
    );
    surface.close_subagent();
    assert_eq!(surface.model.input, "keep this parent draft");
    assert_eq!(surface.model.lines.len(), parent_line_count);
    assert_eq!(surface.model.reading, parent_reading);
}

#[tokio::test]
async fn quoted_popup_renders_nested_bars_wraps_and_preserves_body_styles_and_literals() {
    let config = CliConfig::default();
    let source = "> > {#FFB86C}界界界界{reset} **literal** \u{1b}[31m\n> single quote\nplain tail > mid";
    let output = quoted_popup_output(source);
    let presentation = output.presentation.as_ref().expect("quoted popup presentation");
    assert!(presentation.quote_blocks);
    assert_eq!(
        presentation.plain_text(),
        "> > 界界界界 **literal** \\u{1b}[31m\n> single quote\nplain tail > mid"
    );
    let (mut surface, _sender) = test_surface(&config, 24, 16);
    surface
        .write_presentation(None, &output)
        .await
        .expect("writes quoted popup presentation");
    let buffer = surface.terminal.backend().buffer();
    let rows = buffer_rows(buffer);
    let nested_rows = rows
        .iter()
        .filter(|row| row.starts_with("│ │ "))
        .collect::<Vec<_>>();
    assert!(
        nested_rows.len() >= 2,
        "nested quote wraps across multiple visual rows: {rows:#?}"
    );
    for row in &nested_rows {
        assert!(
            str_display_width(row.as_str()) <= 24,
            "wrapped quote row overflows: {row:?}"
        );
    }
    let compact = nested_rows
        .iter()
        .flat_map(|row| row.chars())
        .filter(|character| !character.is_whitespace() && *character != '│')
        .collect::<String>();
    assert!(
        compact.contains("界界界界**literal**\\u{1B}[31m"),
        "body keeps text and escaped controls inert: {compact:?}"
    );
    assert!(rows.iter().any(|row| row.starts_with("│ single quote")));
    assert!(rows.iter().any(|row| row.trim() == "plain tail > mid"));

    let nested_row = rows
        .iter()
        .position(|row| row.starts_with("│ │ "))
        .expect("nested quote row in buffer") as u16;
    let bar = buffer.cell((1, nested_row)).expect("quote bar cell");
    assert_eq!(bar.symbol(), "│");
    assert!(bar.modifier.contains(Modifier::DIM));
    assert_eq!(bar.bg, Color::Reset);
    assert!(!bar.modifier.contains(Modifier::REVERSED));

    let mut body_style = None;
    let mut literal_style = None;
    for y in 0..buffer.area.height {
        for x in 0..buffer.area.width {
            let cell = buffer.cell((x, y)).expect("buffer cell");
            if cell.symbol() == "界" && body_style.is_none() {
                body_style = Some((cell.fg, cell.modifier));
            }
            if cell.symbol() == "*" && literal_style.is_none() {
                literal_style = Some((cell.fg, cell.modifier));
            }
        }
    }
    assert_eq!(body_style.expect("quoted body cell").0, Color::Rgb(0xFF, 0xB8, 0x6C));
    assert!(
        !literal_style.expect("literal markdown cell").1.contains(Modifier::BOLD),
        "quoted body Markdown stays inert"
    );
}

#[tokio::test]
async fn quoted_popup_repeats_nested_bars_on_every_wrapped_row_at_narrow_widths() {
    let source = "> > 界界界界🙂 NESTED-BODY";
    for width in [20u16, 12, 5] {
        let config = CliConfig::default();
        let output = quoted_popup_output(source);
        let (mut surface, _sender) = test_surface(&config, width, 40);
        surface
            .write_presentation(None, &output)
            .await
            .expect("writes narrow quoted popup presentation");
        let buffer = surface.terminal.backend().buffer();
        let rows = buffer_rows(buffer);
        let body_rows = rows
            .iter()
            .enumerate()
            .filter(|(_, row)| row.starts_with('│'))
            .collect::<Vec<_>>();
        assert!(body_rows.len() >= 2, "quote wraps at width {width}: {rows:#?}");
        if width > 5 {
            assert!(
                body_rows.iter().all(|(_, row)| row.starts_with("│ │ ")),
                "nested bars repeat at width {width}: {rows:#?}"
            );
        }
        for (y, row) in &body_rows {
            assert!(
                str_display_width(row.as_str()) <= usize::from(width),
                "quote row overflows at width {width}: {row:?}"
            );
            let bar = buffer
                .cell((1, *y as u16))
                .expect("quote bar cell is in the buffer");
            assert!(bar.symbol().starts_with('│'));
            assert!(bar.modifier.contains(Modifier::DIM));
            assert_eq!(bar.bg, Color::Reset);
            assert!(!bar.modifier.contains(Modifier::REVERSED));
        }
        let compact = body_rows
            .iter()
            .flat_map(|(_, row)| row.chars())
            .filter(|character| !character.is_whitespace() && *character != '│')
            .collect::<String>();
        assert_eq!(
            compact, "界界界界🙂NESTED-BODY",
            "body preserved at width {width}"
        );
    }
}

#[tokio::test]
async fn quoted_popup_prefix_only_rows_keep_shared_ancestor_bars() {
    let config = CliConfig::default();
    let source = "> parent = <table>\n> \n> > [parent.child] (effective)\n> > value = 1\n> > \n> > > [parent.child.grand] (effective)\n> > > leaf = true";
    let output = quoted_popup_output(source);
    assert_eq!(
        output
            .presentation
            .as_ref()
            .expect("quoted popup presentation")
            .plain_text(),
        source
    );
    let (mut surface, _sender) = test_surface(&config, 40, 20);
    surface
        .write_presentation(None, &output)
        .await
        .expect("writes quoted popup presentation");
    let rows = draw_rows(&mut surface);
    assert!(rows.iter().any(|row| row == "│ parent = <table>"));
    assert!(
        rows.iter().any(|row| row == "│"),
        "outer prefix-only separator keeps one bar: {rows:#?}"
    );
    assert!(rows.iter().any(|row| row == "│ │ [parent.child] (effective)"));
    assert!(
        rows.iter().any(|row| row == "│ │"),
        "nested prefix-only separator keeps both bars: {rows:#?}"
    );
    assert!(rows
        .iter()
        .any(|row| row == "│ │ │ [parent.child.grand] (effective)"));
}

#[tokio::test]
async fn unmarked_popups_keep_leading_quote_markers_literal() {
    let config = CliConfig::default();
    let output = popup_output("> > literal quote\n> still literal");
    let presentation = output.presentation.as_ref().expect("popup presentation");
    assert!(!presentation.quote_blocks);
    assert_eq!(presentation.plain_text(), "> > literal quote\n> still literal");
    let (mut surface, _sender) = test_surface(&config, 40, 12);
    surface
        .write_presentation(None, &output)
        .await
        .expect("writes unmarked popup presentation");
    let rows = draw_rows(&mut surface);
    assert!(rows.iter().any(|row| row.trim() == "> > literal quote"));
    assert!(rows.iter().any(|row| row.trim() == "> still literal"));
    assert!(!rows.iter().any(|row| row.contains('│')));
}

#[tokio::test]
async fn content_is_inset_once_while_dividers_and_user_gutters_fill_full_width() {
    const SEPARATOR: Color = Color::Rgb(0x12, 0xAB, 0x34);
    let mut config = CliConfig::default();
    config.divider_color = "#12AB34".to_string();
    let (mut surface, _) = test_surface(&config, 30, 14);
    apply_tui_test_view(&mut surface, &config, false);
    surface
        .write(OutputKind::Content, "BODY-INSET", false)
        .await
        .expect("writes transcript content");
    surface
        .echo_submitted("USER-INSET")
        .expect("echoes an ordinary user message");

    let rows = draw_rows(&mut surface);
    let buffer = surface.terminal.backend().buffer();
    let width = buffer.area.width;
    let last_x = width - 1;
    let last_y = buffer.area.height - 1;

    // The top status bar and input prompt reserve one cell on each side.
    assert_eq!(buffer.cell((0, 0)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((last_x, 0)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((0, last_y)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((1, last_y)).unwrap().symbol(), "r");
    assert_eq!(buffer.cell((last_x, last_y)).unwrap().symbol(), " ");

    // Separator rules stay full width beneath the top bar and above the status bar.
    let separators = colored_separator_rows(buffer, SEPARATOR);
    assert_eq!(separators, vec![1, usize::from(buffer.area.height - 3)]);
    for row in separators {
        for x in 0..width {
            assert_eq!(
                buffer.cell((x, row as u16)).unwrap().symbol(),
                "─",
                "divider row {row} x {x}"
            );
        }
    }

    // Ordinary transcript and status content are inset once, not at their margins.
    let body_y = rows
        .iter()
        .position(|row| row.contains("BODY-INSET"))
        .expect("transcript content is visible") as u16;
    assert_eq!(buffer.cell((0, body_y)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((1, body_y)).unwrap().symbol(), "B");
    assert_eq!(buffer.cell((last_x, body_y)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((0, last_y - 1)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((last_x, last_y - 1)).unwrap().symbol(), " ");

    // The ordinary user block is promptless and paints its full row including gutters,
    // plus one background-only row above and below the message.
    let user_y = rows
        .iter()
        .position(|row| row.contains("USER-INSET"))
        .expect("ordinary user message is visible") as u16;
    assert!(!rows[usize::from(user_y)].contains("rcode>"));
    assert!(rows[usize::from(user_y) - 1].is_empty());
    assert!(rows[usize::from(user_y) + 1].is_empty());
    for y in user_y - 1..=user_y + 1 {
        for x in 0..width {
            assert_eq!(
                buffer.cell((x, y)).unwrap().bg,
                USER_MESSAGE_BG,
                "user block row {y} x {x}"
            );
        }
    }
    assert_eq!(buffer.cell((0, user_y)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((1, user_y)).unwrap().symbol(), "U");
    assert_eq!(buffer.cell((last_x, user_y)).unwrap().symbol(), " ");
}

#[tokio::test]
async fn tool_result_frames_span_full_surface_with_inner_padding_and_inset_neighbors() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 40, 24);
    let session = rcode_protocol::SessionId::new("frame-surface-main");
    surface.model.focus_session(Some(&session));

    surface
        .write(OutputKind::Content, "NEIGHBOR-INSET", false)
        .await
        .expect("writes ordinary transcript content");

    let mut running = tool_presentation(
        "exec-frame-preview",
        "Running tool",
        ToolPresentationMode::Collapsible,
        ToolPresentationStatus::Running,
        "running",
        Vec::new(),
        None,
    );
    running.session_id = session.clone();
    running.preview = Some(tool_preview(
        "Working",
        "PREVIEW-INSET",
        1,
        rcode_protocol::ToolPreviewKind::Status,
    ));
    surface
        .write_tool_presentation(Some(&session), &running, true)
        .await
        .expect("writes running preview");

    let mut settled = tool_presentation(
        "exec-frame-result",
        "Frame tool",
        ToolPresentationMode::Collapsible,
        ToolPresentationStatus::Succeeded,
        "succeeded",
        Vec::new(),
        None,
    );
    settled.session_id = session.clone();
    settled.revision = 1;
    settled.result_segments = vec![rcode_protocol::ToolResultSegment {
        format: rcode_protocol::TextFormat::Markdown,
        text: "FRAME-BODY".to_string(),
        max_lines: None,
    }];
    settled.hook_rewritten = true;
    surface
        .write_tool_presentation(Some(&session), &settled, true)
        .await
        .expect("writes framed result");

    let rows = draw_rows(&mut surface);
    let buffer = surface.terminal.backend().buffer();
    let width = buffer.area.width;
    let find = |needle: &str| -> u16 {
        rows.iter()
            .position(|row| row.contains(needle))
            .unwrap_or_else(|| panic!("missing {needle:?}: {rows:#?}")) as u16
    };
    let top = rows
        .iter()
        .position(|row| row.contains('┌'))
        .expect("framed result top edge") as u16;
    let bottom = rows
        .iter()
        .position(|row| row.contains('└'))
        .expect("framed result bottom edge") as u16;
    let body = find("FRAME-BODY");
    assert_eq!(body, top + 1);
    assert_eq!(buffer.cell((0, top)).unwrap().symbol(), "┌");
    assert_eq!(buffer.cell((width - 1, top)).unwrap().symbol(), "┐");
    let top_text = raw_buffer_rows(buffer)[usize::from(top)].clone();
    let expected_top = format!(
        "┌─ Frame tool · tool · succeeded {}┐",
        "─".repeat(usize::from(width) - 34)
    );
    assert_eq!(top_text, expected_top);
    assert_eq!(buffer.cell((1, top)).unwrap().symbol(), "─");
    assert_eq!(buffer.cell((2, top)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((3, top)).unwrap().symbol(), "F");
    assert_eq!(buffer.cell((0, top)).unwrap().fg, Color::DarkGray);
    assert_eq!(buffer.cell((1, top)).unwrap().fg, Color::DarkGray);
    assert_eq!(buffer.cell((width - 1, top)).unwrap().fg, Color::DarkGray);
    assert_eq!(buffer.cell((3, top)).unwrap().fg, Color::Green);
    assert!(buffer.cell((3, top)).unwrap().modifier.contains(Modifier::BOLD));
    assert_eq!(buffer.cell((0, body)).unwrap().symbol(), "│");
    assert_eq!(buffer.cell((1, body)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((2, body)).unwrap().symbol(), "F");
    assert_eq!(buffer.cell((width - 2, body)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((width - 1, body)).unwrap().symbol(), "│");
    assert_eq!(buffer.cell((0, bottom)).unwrap().symbol(), "└");
    assert_eq!(buffer.cell((width - 1, bottom)).unwrap().symbol(), "┘");

    let neighbor = find("NEIGHBOR-INSET");
    assert_eq!(buffer.cell((0, neighbor)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((1, neighbor)).unwrap().symbol(), "N");
    assert_eq!(buffer.cell((width - 1, neighbor)).unwrap().symbol(), " ");

    let preview = find("PREVIEW-INSET");
    assert_eq!(buffer.cell((0, preview)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((1, preview)).unwrap().symbol(), "W");
    assert_eq!(buffer.cell((width - 1, preview)).unwrap().symbol(), " ");

    // An unframed tool header sits at the transcript inset with its glyph and space,
    // so its title shares surface column 3 with the framed title.
    let running_header = find("Running tool");
    assert_eq!(buffer.cell((0, running_header)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((2, running_header)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((3, running_header)).unwrap().symbol(), "R");

    let notice = find("rewritten by hook");
    assert_eq!(buffer.cell((0, notice)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((1, notice)).unwrap().symbol(), "r");
    assert_eq!(buffer.cell((width - 1, notice)).unwrap().symbol(), " ");
}

#[tokio::test]
async fn child_inspector_frames_span_full_surface_with_inner_padding_and_inset_neighbors() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 44, 30);
    let summary = subagent_summary("child-frame-edges", true);
    let child_id = summary.child_agent_id.clone();
    let session_id = rcode_protocol::SessionId::new("child-frame-session");
    let mut presentation = tool_presentation(
        "exec-child-frame-edge",
        "Read child frame",
        ToolPresentationMode::Collapsible,
        ToolPresentationStatus::Succeeded,
        "succeeded",
        Vec::new(),
        None,
    );
    presentation.session_id = session_id.clone();
    presentation.agent_id = child_id.clone();
    presentation.turn_id = rcode_protocol::TurnId::new("child-frame-turn");
    presentation.name = "read".to_string();
    presentation.is_root = false;
    presentation.result_segments = vec![rcode_protocol::ToolResultSegment {
        format: rcode_protocol::TextFormat::Markdown,
        text: "CHILD-FRAME-BODY".to_string(),
        max_lines: None,
    }];
    let mut tool_message = subagent_message(rcode_protocol::Role::Tool, "RAW-CHILD-BODY");
    tool_message.presentation = Some(presentation);
    let view = rcode_protocol::SubagentView {
        summary: summary.clone(),
        messages: vec![
            subagent_message(rcode_protocol::Role::Assistant, "CHILD-NEIGHBOR-INSET"),
            tool_message,
        ],
        live: Vec::new(),
        metrics: Vec::new(),
        truncated: false,
    };
    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&child_id);
    surface.show_subagent(&view);

    let rows = draw_rows(&mut surface);
    let buffer = surface.terminal.backend().buffer();
    let width = buffer.area.width;
    let find = |needle: &str| -> u16 {
        rows.iter()
            .position(|row| row.contains(needle))
            .unwrap_or_else(|| panic!("missing {needle:?}: {rows:#?}")) as u16
    };
    let top = rows
        .iter()
        .position(|row| row.contains('┌'))
        .expect("child framed result top edge") as u16;
    let bottom = rows
        .iter()
        .position(|row| row.contains('└'))
        .expect("child framed result bottom edge") as u16;
    let body = find("CHILD-FRAME-BODY");
    assert_eq!(body, top + 1);
    assert_eq!(buffer.cell((0, top)).unwrap().symbol(), "┌");
    assert_eq!(buffer.cell((width - 1, top)).unwrap().symbol(), "┐");
    assert_eq!(buffer.cell((1, top)).unwrap().symbol(), "─");
    assert_eq!(buffer.cell((2, top)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((3, top)).unwrap().symbol(), "R");
    assert_eq!(buffer.cell((0, top)).unwrap().fg, Color::DarkGray);
    assert_eq!(buffer.cell((1, top)).unwrap().fg, Color::DarkGray);
    assert_eq!(buffer.cell((width - 1, top)).unwrap().fg, Color::DarkGray);
    assert_eq!(buffer.cell((3, top)).unwrap().fg, Color::Green);
    assert!(buffer.cell((3, top)).unwrap().modifier.contains(Modifier::BOLD));
    assert_eq!(buffer.cell((0, body)).unwrap().symbol(), "│");
    assert_eq!(buffer.cell((1, body)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((2, body)).unwrap().symbol(), "C");
    assert_eq!(buffer.cell((width - 2, body)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((width - 1, body)).unwrap().symbol(), "│");
    assert_eq!(buffer.cell((0, bottom)).unwrap().symbol(), "└");
    assert_eq!(buffer.cell((width - 1, bottom)).unwrap().symbol(), "┘");

    let neighbor = find("CHILD-NEIGHBOR-INSET");
    assert_eq!(buffer.cell((0, neighbor)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((1, neighbor)).unwrap().symbol(), "C");
    assert_eq!(buffer.cell((width - 1, neighbor)).unwrap().symbol(), " ");
}

#[tokio::test]
async fn private_overlays_and_completion_popups_inset_content_but_not_dividers() {
    const SEPARATOR: Color = Color::Rgb(0x12, 0xAB, 0x34);
    let mut config = CliConfig::default();
    config.divider_color = "#12AB34".to_string();

    let (mut surface, _) = test_surface(&config, 30, 16);
    let output = popup_output("OVERLAY-INSET-BODY");
    surface
        .write_presentation(None, &output)
        .await
        .expect("writes private overlay");
    let rows = draw_rows(&mut surface);
    let buffer = surface.terminal.backend().buffer();
    let width = buffer.area.width;
    let separators = colored_separator_rows(buffer, SEPARATOR);
    assert!(!separators.is_empty());
    for row in &separators {
        for x in 0..width {
            assert_eq!(
                buffer.cell((x, *row as u16)).unwrap().symbol(),
                "─",
                "overlay divider row {row} x {x}"
            );
        }
    }
    let body_y = rows
        .iter()
        .position(|row| row.contains("OVERLAY-INSET-BODY"))
        .expect("overlay body is visible") as u16;
    assert_eq!(buffer.cell((0, body_y)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((1, body_y)).unwrap().symbol(), "O");
    assert_eq!(buffer.cell((width - 1, body_y)).unwrap().symbol(), " ");
    let hint_y = rows
        .iter()
        .position(|row| row.contains("Any other"))
        .expect("overlay hint is visible") as u16;
    assert_eq!(buffer.cell((0, hint_y)).unwrap().symbol(), " ");
    assert_eq!(buffer.cell((width - 1, hint_y)).unwrap().symbol(), " ");

    let (mut completion, _) = test_surface(&config, 30, 16);
    apply_tui_test_view(&mut completion, &config, false);
    completion.model.input = "/help".to_string();
    completion.model.cursor = 5;
    completion.model.note_input_change();
    let rows = draw_rows(&mut completion);
    let buffer = completion.terminal.backend().buffer();
    let border_y = rows
        .iter()
        .position(|row| row.contains('│'))
        .expect("bordered completion popup is visible") as u16;
    assert_eq!(buffer.cell((0, border_y)).unwrap().symbol(), "│");
    assert_eq!(
        buffer.cell((buffer.area.width - 1, border_y))
            .unwrap()
            .symbol(),
        "│"
    );
}

#[tokio::test]
async fn subagent_inspector_uses_promptless_dark_user_blocks_for_main_agent_messages() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 40, 30);
    let summary = subagent_summary("child-user-block", true);
    let view = rcode_protocol::SubagentView {
        summary,
        messages: vec![
            subagent_message(
                rcode_protocol::Role::User,
                "INHERITED-MAIN-QUESTION",
            ),
            subagent_message(rcode_protocol::Role::Assistant, "child answer"),
        ],
        live: vec![rcode_protocol::SubagentActivity::Message(
            subagent_message(rcode_protocol::Role::User, "LIVE-MAIN-QUESTION"),
        )],
        metrics: Vec::new(),
        truncated: false,
    };
    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&view.summary.child_agent_id);
    surface.show_subagent(&view);

    let rows = draw_rows(&mut surface);
    let buffer = surface.terminal.backend().buffer();
    for needle in ["INHERITED-MAIN-QUESTION", "LIVE-MAIN-QUESTION"] {
        let row = rows
            .iter()
            .position(|row| row.contains(needle))
            .unwrap_or_else(|| panic!("missing inspector message {needle}: {rows:#?}"))
            as u16;
        assert!(
            !rows[usize::from(row)].contains("rcode>"),
            "inspector user block is promptless: {}",
            rows[usize::from(row)]
        );
        assert!(
            rows[usize::from(row) - 1].is_empty(),
            "missing background-only row above {needle}: {rows:#?}"
        );
        assert!(
            rows[usize::from(row) + 1].is_empty(),
            "missing background-only row below {needle}: {rows:#?}"
        );
        for y in row - 1..=row + 1 {
            for x in 0..buffer.area.width {
                assert_eq!(
                    buffer.cell((x, y)).unwrap().bg,
                    USER_MESSAGE_BG,
                    "{needle} row {y} x {x}"
                );
            }
        }
        let first = needle.chars().next().unwrap().to_string();
        assert_eq!(buffer.cell((0, row)).unwrap().symbol(), " ");
        assert_eq!(buffer.cell((1, row)).unwrap().symbol(), first.as_str());
    }
    let input_y = usize::from(buffer.area.height - 1);
    assert!(rows[input_y].contains("rcode>"), "input bar keeps its prompt");
}

#[tokio::test]
async fn narrow_surfaces_reduce_padding_and_keep_content_usable() {
    for width in [1u16, 2, 3] {
        let config = CliConfig::default();
        let (mut surface, _) = test_surface(&config, width, 8);
        surface
            .write(OutputKind::Content, "XY", false)
            .await
            .expect("writes content at a narrow width");
        let rows = draw_rows(&mut surface);
        let buffer = surface.terminal.backend().buffer();
        let text_y = rows
            .iter()
            .position(|row| row.contains('X') || row.contains('Y'))
            .unwrap_or_else(|| panic!("no content survives at width {width}: {rows:#?}")) as u16;
        if width < 3 {
            assert_eq!(
                buffer.cell((0, text_y)).unwrap().symbol(),
                "X",
                "padding is shed at width {width}"
            );
        } else {
            assert_eq!(buffer.cell((0, text_y)).unwrap().symbol(), " ");
            assert!(
                matches!(buffer.cell((1, text_y)).unwrap().symbol(), "X" | "Y"),
                "one-cell inset is preserved at width {width}"
            );
        }
    }
}

fn indexed_scope_id() -> rcode_core::ScopeId {
    rcode_core::Scope::new_root(rcode_core::ConfigDocument::new()).id()
}

fn indexed_output_totals(output_tokens: u64) -> rcode_protocol::TurnMetricsTotals {
    let mut totals = rcode_protocol::TurnMetricsTotals {
        completed_responses: 1,
        ..Default::default()
    };
    totals.output_tokens = rcode_protocol::TurnMetricCount {
        known_sum: output_tokens,
        reported_responses: 1,
        overflowed: false,
    };
    totals
}

fn indexed_interval(
    record_id: &str,
    index: u32,
    tool_execution_id: Option<&str>,
    output_tokens: u64,
) -> rcode_protocol::TurnInterval {
    rcode_protocol::TurnInterval {
        record_id: record_id.to_string(),
        index,
        tool_execution_id: tool_execution_id.map(str::to_string),
        duration_ms: 500 + u64::from(index),
        completed_at_ms: 1_700_000_000_000 + u64::from(index),
        totals: indexed_output_totals(output_tokens),
    }
}

fn indexed_metrics(
    record_id: &str,
    parent_record_id: Option<&str>,
    agent_id: &rcode_protocol::AgentId,
    turn_id: &rcode_protocol::TurnId,
    intervals: Vec<rcode_protocol::TurnInterval>,
    whole_output_tokens: u64,
    status: rcode_protocol::TurnCompletionStatus,
) -> rcode_protocol::TurnMetricsView {
    rcode_protocol::TurnMetricsView::from(rcode_protocol::TurnMetricsRecord {
        record_id: record_id.to_string(),
        parent_record_id: parent_record_id.map(str::to_string),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        status,
        completed_at_ms: 1_700_000_000_999,
        duration_ms: 2_000,
        totals: indexed_output_totals(whole_output_tokens),
        response_ledger: true,
        intervals,
    })
}

fn indexed_selected_status(
    record_id: &str,
    parent_record_id: Option<&str>,
    agent_id: &rcode_protocol::AgentId,
    turn_id: &rcode_protocol::TurnId,
    output_tokens: u64,
) -> rcode_protocol::TurnMetricsView {
    rcode_protocol::TurnMetricsView::from(rcode_protocol::TurnMetricsRecord {
        record_id: record_id.to_string(),
        parent_record_id: parent_record_id.map(str::to_string),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        status: rcode_protocol::TurnCompletionStatus::Completed,
        completed_at_ms: 1_700_000_000_555,
        duration_ms: 777,
        totals: indexed_output_totals(output_tokens),
        response_ledger: true,
        intervals: Vec::new(),
    })
}

fn indexed_final_anchor(
    session_id: &rcode_protocol::SessionId,
    agent_id: &rcode_protocol::AgentId,
    turn_id: &rcode_protocol::TurnId,
    record_id: &str,
    root_record_id: &str,
    parent_record_id: Option<&str>,
    parent_agent_id: Option<&rcode_protocol::AgentId>,
    root_reply_ordinal: Option<u64>,
    interval_index: Option<u32>,
) -> rcode_protocol::TurnDisplayAnchor {
    rcode_protocol::TurnDisplayAnchor {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        record_id: record_id.to_string(),
        root_record_id: root_record_id.to_string(),
        parent_record_id: parent_record_id.map(str::to_string),
        parent_agent_id: parent_agent_id.cloned(),
        kind: rcode_protocol::TurnDisplayAnchorKind::FinalReply,
        root_reply_ordinal,
        interval_index,
    }
}

fn indexed_root_input_anchor(
    session_id: &rcode_protocol::SessionId,
    agent_id: &rcode_protocol::AgentId,
    turn_id: &rcode_protocol::TurnId,
    record_id: &str,
) -> rcode_protocol::TurnDisplayAnchor {
    rcode_protocol::TurnDisplayAnchor {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        record_id: record_id.to_string(),
        root_record_id: record_id.to_string(),
        parent_record_id: None,
        parent_agent_id: None,
        kind: rcode_protocol::TurnDisplayAnchorKind::ExecutionInput,
        root_reply_ordinal: None,
        interval_index: None,
    }
}

fn indexed_model(turn_footer: &[&str]) -> TuiModel {
    let config = CliConfig::default();
    let mut shared = SharedFrontendTemplates::default();
    shared.top_status_bar.clear();
    shared.status_bar.clear();
    shared.turn_footer = turn_footer.iter().map(|item| item.to_string()).collect();
    TuiModel::new_with_templates(&config, &shared)
}

fn indexed_origin(
    session_id: &rcode_protocol::SessionId,
    agent_id: &rcode_protocol::AgentId,
    turn_id: &rcode_protocol::TurnId,
    turn_scope: rcode_core::ScopeId,
    llm_call_id: Option<u64>,
) -> AnswerOrigin {
    AnswerOrigin {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        turn_scope,
        llm_call_id,
    }
}

fn indexed_transcript_lines(model: &TuiModel, width: usize) -> Vec<String> {
    model
        .transcript_visual_lines(width)
        .into_iter()
        .map(|line| {
            line.spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect::<String>()
        })
        .collect()
}

fn indexed_inspector_lines(surface: &TuiSurface<TestBackend>) -> Vec<String> {
    let transcript = &surface
        .model
        .subagent_inspection
        .as_ref()
        .expect("child inspector is mounted")
        .transcript;
    indexed_transcript_lines(transcript, 80)
}

fn indexed_replay_message(
    role: rcode_protocol::Role,
    content: &str,
    anchor: Option<rcode_protocol::TurnDisplayAnchor>,
) -> rcode_protocol::DialogMessage {
    let mut extra = serde_json::Map::new();
    if let Some(anchor) = anchor {
        extra.insert(
            rcode_protocol::TURN_DISPLAY_ANCHOR_KEY.to_string(),
            serde_json::to_value(anchor).expect("serializes display anchor"),
        );
    }
    rcode_protocol::DialogMessage {
        id: None,
        role,
        content: content.to_string(),
        tool_calls: Vec::new(),
        tool_call_id: None,
        timestamp_ms: 1,
        extra,
    }
}

fn indexed_live_answer(
    model: &mut TuiModel,
    session_id: &rcode_protocol::SessionId,
    origin: &AnswerOrigin,
    content: &str,
    anchor: rcode_protocol::TurnDisplayAnchor,
) {
    let (generation, block) = model
        .write_answer(origin, Some(session_id), content, false)
        .expect("writes the indexed answer block");
    assert!(
        model.mark_final_reply(session_id, generation, block, anchor, content),
        "binds the indexed answer anchor"
    );
}

fn indexed_live_model_with_reply(
    session_label: &str,
    record_id: &str,
    interval_index: Option<u32>,
    content: &str,
    footer: &[&str],
) -> (
    TuiModel,
    rcode_protocol::SessionId,
    rcode_protocol::AgentId,
    rcode_protocol::TurnId,
) {
    let session_id = rcode_protocol::SessionId::new(session_label);
    let agent_id = rcode_protocol::AgentId::new(format!("{session_label}-agent"));
    let turn_id = rcode_protocol::TurnId::new(format!("{session_label}-turn"));
    let mut model = indexed_model(footer);
    model.focus_session(Some(&session_id));
    let origin = indexed_origin(
        &session_id,
        &agent_id,
        &turn_id,
        indexed_scope_id(),
        Some(1),
    );
    let anchor = indexed_final_anchor(
        &session_id,
        &agent_id,
        &turn_id,
        record_id,
        record_id,
        None,
        None,
        None,
        interval_index,
    );
    indexed_live_answer(&mut model, &session_id, &origin, content, anchor);
    (model, session_id, agent_id, turn_id)
}

#[test]
fn root_live_indexed_response_footers_bind_exact_intervals_without_latest_fallback() {
    let session_id = rcode_protocol::SessionId::new("indexed-live-session");
    let agent_id = rcode_protocol::AgentId::new("indexed-live-agent");
    let turn_id = rcode_protocol::TurnId::new("indexed-live-turn");
    let turn_scope = indexed_scope_id();
    let mut model = indexed_model(&["out {turn_output_tokens}"]);
    model.focus_session(Some(&session_id));
    let first_anchor = indexed_final_anchor(
        &session_id,
        &agent_id,
        &turn_id,
        "execution-many",
        "execution-many",
        None,
        None,
        None,
        Some(0),
    );
    let second_anchor = indexed_final_anchor(
        &session_id,
        &agent_id,
        &turn_id,
        "execution-many",
        "execution-many",
        None,
        None,
        None,
        Some(2),
    );
    indexed_live_answer(
        &mut model,
        &session_id,
        &indexed_origin(&session_id, &agent_id, &turn_id, turn_scope, Some(1)),
        "first answer",
        first_anchor.clone(),
    );
    let second_origin = indexed_origin(&session_id, &agent_id, &turn_id, turn_scope, Some(2));
    let (generation, block) = model
        .write_answer(&second_origin, Some(&session_id), "second answer", false)
        .expect("writes the second indexed answer block");
    assert!(
        !model.mark_final_reply(
            &session_id,
            generation,
            block,
            first_anchor,
            "second answer"
        ),
        "an exact anchor already bound to another answer block is rejected"
    );
    assert!(model.mark_final_reply(
        &session_id,
        generation,
        block,
        second_anchor.clone(),
        "second answer"
    ));
    assert!(
        model.mark_final_reply(&session_id, generation, block, second_anchor, "second answer"),
        "repeating the same block's exact anchor is idempotent"
    );
    let before_metrics = indexed_transcript_lines(&model, 80);
    assert!(!before_metrics
        .iter()
        .any(|line| line.starts_with("out ")));
    let metrics = indexed_metrics(
        "execution-many",
        None,
        &agent_id,
        &turn_id,
        vec![
            indexed_interval("execution-many", 0, None, 11),
            indexed_interval("execution-many", 1, Some("tool-batch-execution"), 22),
            indexed_interval("execution-many", 2, None, 33),
        ],
        66,
        rcode_protocol::TurnCompletionStatus::Failed,
    );
    model.hydrate_turn_footer_metrics(&session_id, vec![metrics]);
    let lines = indexed_transcript_lines(&model, 80);
    let position = |text: &str| {
        lines
            .iter()
            .position(|line| line == text)
            .unwrap_or_else(|| panic!("missing transcript line {text:?}: {lines:#?}"))
    };
    let first_answer = position("first answer");
    let first_footer = position("out 11");
    let second_answer = position("second answer");
    let second_footer = position("out 33");
    assert!(first_answer < first_footer);
    assert!(first_footer < second_answer);
    assert!(second_answer < second_footer);
    assert_eq!(lines.iter().filter(|line| *line == "out 11").count(), 1);
    assert_eq!(lines.iter().filter(|line| *line == "out 33").count(), 1);
    assert!(!lines.iter().any(|line| line.contains("out 22")));
}

#[test]
fn indexed_response_footer_never_falls_back_and_preserves_legacy_projection() {
    let record = "no-fallback-record";
    let (mut model, session_id, agent_id, turn_id) =
        indexed_live_model_with_reply("no-fallback", record, None, "index-less answer", &["out {turn_output_tokens}"]);
    let legacy_shaped_modern = indexed_metrics(
        record,
        None,
        &agent_id,
        &turn_id,
        vec![indexed_interval(record, 0, None, 11)],
        77,
        rcode_protocol::TurnCompletionStatus::Completed,
    );
    model.hydrate_turn_footer_metrics(&session_id, vec![legacy_shaped_modern]);
    assert!(
        !indexed_transcript_lines(&model, 80)
            .iter()
            .any(|line| line.starts_with("out ")),
        "a response-ledger record with an index-less anchor never falls back to latest"
    );

    let empty_record = "empty-ledger-record";
    let (mut model, session_id, agent_id, turn_id) = indexed_live_model_with_reply(
        "empty-ledger",
        empty_record,
        Some(0),
        "empty ledger answer",
        &["out {turn_output_tokens}"],
    );
    let empty_ledger = indexed_metrics(
        empty_record,
        None,
        &agent_id,
        &turn_id,
        Vec::new(),
        77,
        rcode_protocol::TurnCompletionStatus::Completed,
    );
    model.hydrate_turn_footer_metrics(&session_id, vec![empty_ledger]);
    assert!(
        !indexed_transcript_lines(&model, 80)
            .iter()
            .any(|line| line.starts_with("out ")),
        "a response-ledger record with no intervals never falls back to whole-execution totals"
    );

    let tool_record = "tool-interval-record";
    let (mut model, session_id, agent_id, turn_id) = indexed_live_model_with_reply(
        "tool-interval",
        tool_record,
        Some(0),
        "final answer over tool interval",
        &["out {turn_output_tokens}"],
    );
    let tool_interval = indexed_metrics(
        tool_record,
        None,
        &agent_id,
        &turn_id,
        vec![indexed_interval(tool_record, 0, Some("exec-tool"), 11)],
        77,
        rcode_protocol::TurnCompletionStatus::Completed,
    );
    model.hydrate_turn_footer_metrics(&session_id, vec![tool_interval]);
    assert!(
        !indexed_transcript_lines(&model, 80)
            .iter()
            .any(|line| line.starts_with("out ")),
        "a final reply anchor never selects a tool-batch interval"
    );

    let out_of_range = "out-of-range-record";
    let (mut model, session_id, agent_id, turn_id) = indexed_live_model_with_reply(
        "out-of-range",
        out_of_range,
        Some(1),
        "missing interval answer",
        &["out {turn_output_tokens}"],
    );
    let short_record = indexed_metrics(
        out_of_range,
        None,
        &agent_id,
        &turn_id,
        vec![indexed_interval(out_of_range, 0, None, 11)],
        77,
        rcode_protocol::TurnCompletionStatus::Completed,
    );
    model.hydrate_turn_footer_metrics(&session_id, vec![short_record]);
    assert!(
        !indexed_transcript_lines(&model, 80)
            .iter()
            .any(|line| line.starts_with("out ")),
        "an out-of-range interval index never falls back to another interval"
    );

    let legacy_record = "legacy-record";
    let (mut model, session_id, agent_id, turn_id) = indexed_live_model_with_reply(
        "legacy-projection",
        legacy_record,
        None,
        "legacy answer",
        &["out {turn_output_tokens}"],
    );
    let mut legacy = indexed_metrics(
        legacy_record,
        None,
        &agent_id,
        &turn_id,
        Vec::new(),
        44,
        rcode_protocol::TurnCompletionStatus::Completed,
    );
    legacy.record.response_ledger = false;
    model.hydrate_turn_footer_metrics(&session_id, vec![legacy]);
    let legacy_lines = indexed_transcript_lines(&model, 80);
    assert_eq!(
        legacy_lines
            .iter()
            .filter(|line| line.as_str() == "out 44")
            .count(),
        1,
        "legacy records keep their whole-execution projection: {legacy_lines:#?}"
    );
}

#[test]
fn root_replay_binds_indexed_multi_reply_footers_and_rejects_duplicate_anchors() {
    let session_id = rcode_protocol::SessionId::new("indexed-replay-session");
    let agent_id = rcode_protocol::AgentId::new("indexed-replay-agent");
    let turn_id = rcode_protocol::TurnId::new("indexed-replay-turn");
    let input = indexed_root_input_anchor(
        &session_id,
        &agent_id,
        &turn_id,
        "root-multi-record",
    );
    let first_anchor = indexed_final_anchor(
        &session_id,
        &agent_id,
        &turn_id,
        "root-multi-record",
        "root-multi-record",
        None,
        None,
        None,
        Some(0),
    );
    let second_anchor = indexed_final_anchor(
        &session_id,
        &agent_id,
        &turn_id,
        "root-multi-record",
        "root-multi-record",
        None,
        None,
        None,
        Some(2),
    );
    let metrics = indexed_metrics(
        "root-multi-record",
        None,
        &agent_id,
        &turn_id,
        vec![
            indexed_interval("root-multi-record", 0, None, 11),
            indexed_interval("root-multi-record", 1, Some("root-tool"), 22),
            indexed_interval("root-multi-record", 2, None, 33),
        ],
        66,
        rcode_protocol::TurnCompletionStatus::Completed,
    );
    let mut model = indexed_model(&["out {turn_output_tokens}"]);
    model.focus_session(Some(&session_id));
    let retained = model.seed_session_replay(
        &session_id,
        SessionReplay {
            root_messages: vec![
                indexed_replay_message(
                    rcode_protocol::Role::User,
                    "root prompt",
                    Some(input.clone()),
                ),
                indexed_replay_message(
                    rcode_protocol::Role::Assistant,
                    "first root answer",
                    Some(first_anchor),
                ),
                indexed_replay_message(
                    rcode_protocol::Role::Assistant,
                    "second root answer",
                    Some(second_anchor),
                ),
            ],
            child_replies: Vec::new(),
            root_retries: Vec::new(),
            tool_results: BTreeMap::new(),
        },
    );
    assert_eq!(retained, vec!["root-multi-record".to_string()]);
    model.hydrate_turn_footer_metrics(&session_id, vec![metrics.clone()]);
    let lines = indexed_transcript_lines(&model, 80);
    let position = |text: &str| {
        lines
            .iter()
            .position(|line| line == text)
            .unwrap_or_else(|| panic!("missing replay line {text:?}: {lines:#?}"))
    };
    assert!(position("first root answer") < position("out 11"));
    assert!(position("out 11") < position("second root answer"));
    assert!(position("second root answer") < position("out 33"));
    assert!(!lines.iter().any(|line| line.contains("out 22")));

    let mut duplicate_model = indexed_model(&["out {turn_output_tokens}"]);
    duplicate_model.focus_session(Some(&session_id));
    let duplicate_anchor = indexed_final_anchor(
        &session_id,
        &agent_id,
        &turn_id,
        "root-duplicate-record",
        "root-duplicate-record",
        None,
        None,
        None,
        Some(0),
    );
    let duplicate_metrics = indexed_metrics(
        "root-duplicate-record",
        None,
        &agent_id,
        &turn_id,
        vec![indexed_interval("root-duplicate-record", 0, None, 11)],
        11,
        rcode_protocol::TurnCompletionStatus::Completed,
    );
    let duplicate_input = indexed_root_input_anchor(
        &session_id,
        &agent_id,
        &turn_id,
        "root-duplicate-record",
    );
    let retained = duplicate_model.seed_session_replay(
        &session_id,
        SessionReplay {
            root_messages: vec![
                indexed_replay_message(
                    rcode_protocol::Role::User,
                    "duplicate prompt",
                    Some(duplicate_input),
                ),
                indexed_replay_message(
                    rcode_protocol::Role::Assistant,
                    "duplicate answer one",
                    Some(duplicate_anchor.clone()),
                ),
                indexed_replay_message(
                    rcode_protocol::Role::Assistant,
                    "duplicate answer two",
                    Some(duplicate_anchor),
                ),
            ],
            child_replies: Vec::new(),
            root_retries: Vec::new(),
            tool_results: BTreeMap::new(),
        },
    );
    assert!(retained.is_empty(), "duplicate anchors are ineligible");
    duplicate_model.hydrate_turn_footer_metrics(&session_id, vec![duplicate_metrics]);
    let duplicate_lines = indexed_transcript_lines(&duplicate_model, 80);
    assert!(duplicate_lines.iter().any(|line| line.contains("duplicate answer one")));
    assert!(duplicate_lines.iter().any(|line| line.contains("duplicate answer two")));
    assert!(
        !duplicate_lines.iter().any(|line| line.starts_with("out ")),
        "ambiguous duplicate anchors never receive a footer: {duplicate_lines:#?}"
    );
}

#[tokio::test]
async fn child_inspector_binds_indexed_multi_reply_footers_with_late_metrics() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 26);
    surface.model.turn_footer = vec!["out {turn_output_tokens}".to_string()];
    let summary = subagent_summary("indexed-child", true);
    let child_id = summary.child_agent_id.clone();
    let parent_id = summary.parent_agent_id.clone();
    let session_id = rcode_protocol::SessionId::new("indexed-child-session");
    let child_turn = rcode_protocol::TurnId::new("indexed-child-turn");
    let first_anchor = indexed_final_anchor(
        &session_id,
        &child_id,
        &child_turn,
        "indexed-child-record",
        "indexed-root-record",
        Some("indexed-root-record"),
        Some(&parent_id),
        Some(1),
        Some(0),
    );
    let second_anchor = indexed_final_anchor(
        &session_id,
        &child_id,
        &child_turn,
        "indexed-child-record",
        "indexed-root-record",
        Some("indexed-root-record"),
        Some(&parent_id),
        Some(2),
        Some(2),
    );
    let mut first_message = subagent_message(
        rcode_protocol::Role::Assistant,
        "first child indexed answer",
    );
    first_message.anchor = Some(first_anchor);
    let mut second_message = subagent_message(
        rcode_protocol::Role::Assistant,
        "second child indexed answer",
    );
    second_message.anchor = Some(second_anchor);
    let mut view = rcode_protocol::SubagentView {
        summary: summary.clone(),
        messages: vec![
            subagent_message(rcode_protocol::Role::User, "child prompt"),
            first_message,
            second_message,
        ],
        live: Vec::new(),
        metrics: Vec::new(),
        truncated: false,
    };
    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&child_id);
    surface.show_subagent(&view);
    let before_metrics = indexed_inspector_lines(&surface);
    assert!(!before_metrics
        .iter()
        .any(|line| line.starts_with("out ")));
    view.metrics = vec![indexed_metrics(
        "indexed-child-record",
        Some("indexed-root-record"),
        &child_id,
        &child_turn,
        vec![
            indexed_interval("indexed-child-record", 0, None, 11),
            indexed_interval("indexed-child-record", 1, Some("child-tool"), 22),
            indexed_interval("indexed-child-record", 2, None, 33),
        ],
        66,
        rcode_protocol::TurnCompletionStatus::Completed,
    )];
    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&child_id);
    surface.show_subagent(&view);
    let lines = indexed_inspector_lines(&surface);
    let position = |text: &str| {
        lines
            .iter()
            .position(|line| line == text)
            .unwrap_or_else(|| panic!("missing inspector line {text:?}: {lines:#?}"))
    };
    assert!(position("first child indexed answer") < position("out 11"));
    assert!(position("out 11") < position("second child indexed answer"));
    assert!(position("second child indexed answer") < position("out 33"));
    assert!(!lines.iter().any(|line| line.contains("out 22")));
    assert!(surface.model.lines.is_empty());
}

#[tokio::test]
async fn child_inspector_rejects_duplicate_child_final_anchors() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 26);
    surface.model.turn_footer = vec!["out {turn_output_tokens}".to_string()];
    let summary = subagent_summary("duplicate-child", false);
    let child_id = summary.child_agent_id.clone();
    let parent_id = summary.parent_agent_id.clone();
    let session_id = rcode_protocol::SessionId::new("duplicate-child-session");
    let child_turn = rcode_protocol::TurnId::new("duplicate-child-turn");
    let anchor = indexed_final_anchor(
        &session_id,
        &child_id,
        &child_turn,
        "duplicate-child-record",
        "root-record",
        Some("root-record"),
        Some(&parent_id),
        Some(1),
        Some(0),
    );
    let mut first_message = subagent_message(rcode_protocol::Role::Assistant, "child copy one");
    first_message.anchor = Some(anchor.clone());
    let mut second_message = subagent_message(rcode_protocol::Role::Assistant, "child copy two");
    second_message.anchor = Some(anchor);
    let view = rcode_protocol::SubagentView {
        summary: summary.clone(),
        messages: vec![first_message, second_message],
        live: Vec::new(),
        metrics: vec![indexed_metrics(
            "duplicate-child-record",
            Some("root-record"),
            &child_id,
            &child_turn,
            vec![indexed_interval("duplicate-child-record", 0, None, 11)],
            11,
            rcode_protocol::TurnCompletionStatus::Completed,
        )],
        truncated: false,
    };
    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&child_id);
    surface.show_subagent(&view);
    let lines = indexed_inspector_lines(&surface);
    assert!(lines.iter().any(|line| line.contains("child copy one")));
    assert!(lines.iter().any(|line| line.contains("child copy two")));
    assert!(
        !lines.iter().any(|line| line.starts_with("out ")),
        "duplicate child anchors never receive a footer: {lines:#?}"
    );
}

#[test]
fn merge_dedups_exact_anchors_and_preserves_indexed_footers() {
    let session_id = rcode_protocol::SessionId::new("indexed-merge-session");
    let agent_id = rcode_protocol::AgentId::new("indexed-merge-agent");
    let turn_id = rcode_protocol::TurnId::new("indexed-merge-turn");
    let turn_scope = indexed_scope_id();
    let live_anchor = indexed_final_anchor(
        &session_id,
        &agent_id,
        &turn_id,
        "merge-record",
        "merge-record",
        None,
        None,
        None,
        Some(0),
    );
    let second_anchor = indexed_final_anchor(
        &session_id,
        &agent_id,
        &turn_id,
        "merge-record",
        "merge-record",
        None,
        None,
        None,
        Some(2),
    );
    let metrics = indexed_metrics(
        "merge-record",
        None,
        &agent_id,
        &turn_id,
        vec![
            indexed_interval("merge-record", 0, None, 11),
            indexed_interval("merge-record", 1, Some("merge-tool"), 22),
            indexed_interval("merge-record", 2, None, 33),
        ],
        66,
        rcode_protocol::TurnCompletionStatus::Completed,
    );
    let mut model = indexed_model(&["out {turn_output_tokens}"]);
    model.focus_session(Some(&session_id));
    indexed_live_answer(
        &mut model,
        &session_id,
        &indexed_origin(&session_id, &agent_id, &turn_id, turn_scope, Some(1)),
        "live duplicate answer",
        live_anchor.clone(),
    );
    model.hydrate_turn_footer_metrics(&session_id, vec![metrics.clone()]);
    assert!(indexed_transcript_lines(&model, 80)
        .iter()
        .any(|line| line == "out 11"));
    let retained = model.seed_session_replay(
        &session_id,
        SessionReplay {
            root_messages: vec![
                indexed_replay_message(
                    rcode_protocol::Role::User,
                    "merge prompt",
                    Some(indexed_root_input_anchor(
                        &session_id,
                        &agent_id,
                        &turn_id,
                        "merge-record",
                    )),
                ),
                indexed_replay_message(
                    rcode_protocol::Role::Assistant,
                    "replayed duplicate answer",
                    Some(live_anchor),
                ),
                indexed_replay_message(
                    rcode_protocol::Role::Assistant,
                    "replayed second answer",
                    Some(second_anchor),
                ),
            ],
            child_replies: Vec::new(),
            root_retries: Vec::new(),
            tool_results: BTreeMap::new(),
        },
    );
    assert_eq!(retained, vec!["merge-record".to_string()]);
    model.hydrate_turn_footer_metrics(&session_id, vec![metrics]);
    let lines = indexed_transcript_lines(&model, 80);
    assert!(!lines.iter().any(|line| line.contains("live duplicate answer")));
    let position = |text: &str| {
        lines
            .iter()
            .position(|line| line == text)
            .unwrap_or_else(|| panic!("missing merged line {text:?}: {lines:#?}"))
    };
    assert!(position("replayed duplicate answer") < position("out 11"));
    assert!(position("out 11") < position("replayed second answer"));
    assert!(position("replayed second answer") < position("out 33"));
    assert_eq!(lines.iter().filter(|line| *line == "out 11").count(), 1);
    assert_eq!(lines.iter().filter(|line| *line == "out 33").count(), 1);
    assert!(!lines.iter().any(|line| line.contains("out 22")));
}

#[test]
fn root_live_trusted_active_status_binds_footer_before_terminal_metrics() {
    let session_id = rcode_protocol::SessionId::new("root-active-status-session");
    let agent_id = rcode_protocol::AgentId::new("root-active-status-agent");
    let other_agent = rcode_protocol::AgentId::new("root-active-status-other");
    let turn_id = rcode_protocol::TurnId::new("root-active-status-turn");
    let anchor = indexed_final_anchor(
        &session_id,
        &agent_id,
        &turn_id,
        "root-active-record",
        "root-active-record",
        None,
        None,
        None,
        Some(1),
    );
    let mut model = indexed_model(&["out {turn_output_tokens}"]);
    model.focus_session(Some(&session_id));
    indexed_live_answer(
        &mut model,
        &session_id,
        &indexed_origin(
            &session_id,
            &agent_id,
            &turn_id,
            indexed_scope_id(),
            Some(1),
        ),
        "active root answer",
        anchor.clone(),
    );
    let active = indexed_selected_status("root-active-record", None, &agent_id, &turn_id, 22);
    assert!(
        model.hydrate_turn_footer_status(&session_id, &anchor, active.clone()),
        "trusted active status binds before terminal metrics"
    );
    let lines = indexed_transcript_lines(&model, 80);
    let position = |text: &str| {
        lines
            .iter()
            .position(|line| line == text)
            .unwrap_or_else(|| panic!("missing active footer line {text:?}: {lines:#?}"))
    };
    assert!(position("active root answer") < position("out 22"));
    assert_eq!(lines.iter().filter(|line| *line == "out 22").count(), 1);
    assert!(!lines.iter().any(|line| line.contains("out 11")));
    assert!(!lines.iter().any(|line| line.contains("out 33")));

    let mismatched = indexed_selected_status("root-active-record", None, &other_agent, &turn_id, 99);
    assert!(!model.hydrate_turn_footer_status(&session_id, &anchor, mismatched));
    let unchanged = indexed_transcript_lines(&model, 80);
    assert_eq!(unchanged.iter().filter(|line| *line == "out 22").count(), 1);
    assert!(!unchanged.iter().any(|line| line.contains("out 99")));

    let terminal = indexed_metrics(
        "root-active-record",
        None,
        &agent_id,
        &turn_id,
        vec![
            indexed_interval("root-active-record", 0, Some("root-active-tool"), 11),
            indexed_interval("root-active-record", 1, None, 22),
        ],
        33,
        rcode_protocol::TurnCompletionStatus::Completed,
    );
    model.hydrate_turn_footer_metrics(&session_id, vec![terminal]);
    assert!(
        !model.hydrate_turn_footer_status(&session_id, &anchor, active),
        "full terminal metrics supersede trusted active status"
    );
    let terminal_lines = indexed_transcript_lines(&model, 80);
    let terminal_position = |text: &str| {
        terminal_lines
            .iter()
            .position(|line| line == text)
            .unwrap_or_else(|| panic!("missing terminal footer line {text:?}: {terminal_lines:#?}"))
    };
    assert!(terminal_position("active root answer") < terminal_position("out 22"));
    assert_eq!(
        terminal_lines
            .iter()
            .filter(|line| *line == "out 22")
            .count(),
        1
    );
    assert!(!terminal_lines.iter().any(|line| line.contains("out 11")));
    assert!(!terminal_lines.iter().any(|line| line.contains("out 33")));
    assert!(!terminal_lines.iter().any(|line| line.contains("out 99")));
}

#[tokio::test]
async fn child_inspector_hydrates_active_reply_before_terminal() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 26);
    surface.model.turn_footer = vec!["out {turn_output_tokens}".to_string()];
    let summary = subagent_summary("active-child", true);
    let child_id = summary.child_agent_id.clone();
    let parent_id = summary.parent_agent_id.clone();
    let session_id = rcode_protocol::SessionId::new("active-child-session");
    let child_turn = rcode_protocol::TurnId::new("active-child-turn");
    let anchor = indexed_final_anchor(
        &session_id,
        &child_id,
        &child_turn,
        "active-child-record",
        "active-root-record",
        Some("active-root-record"),
        Some(&parent_id),
        Some(1),
        Some(1),
    );
    let mut message = subagent_message(rcode_protocol::Role::Assistant, "active child answer");
    message.anchor = Some(anchor);
    let view = rcode_protocol::SubagentView {
        summary: summary.clone(),
        messages: Vec::new(),
        live: vec![rcode_protocol::SubagentActivity::Message(message)],
        metrics: vec![indexed_metrics(
            "active-child-record",
            Some("active-root-record"),
            &child_id,
            &child_turn,
            vec![
                indexed_interval("active-child-record", 0, Some("active-child-tool"), 11),
                indexed_interval("active-child-record", 1, None, 22),
            ],
            33,
            rcode_protocol::TurnCompletionStatus::Completed,
        )],
        truncated: false,
    };
    surface.set_subagents(std::slice::from_ref(&view.summary));
    surface.begin_subagent(&child_id);
    surface.show_subagent(&view);
    let lines = indexed_inspector_lines(&surface);
    let position = |text: &str| {
        lines
            .iter()
            .position(|line| line == text)
            .unwrap_or_else(|| panic!("missing active child line {text:?}: {lines:#?}"))
    };
    assert!(position("active child answer") < position("out 22"));
    assert_eq!(lines.iter().filter(|line| *line == "out 22").count(), 1);
    assert!(!lines.iter().any(|line| line.contains("out 11")));
    assert!(!lines.iter().any(|line| line.contains("out 33")));
    assert!(surface.model.lines.is_empty());
}
