use super::*;
use rcode_protocol::{CommandOutput, Presentation};
use crate::surface::{InputEvent, OutputKind, PrivateNoticeKind, Surface};
use crate::config::NotificationGrouping;
use crossterm::event::{
    Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
};
use ratatui::backend::TestBackend;
use ratatui::buffer::{Buffer, Cell};
use ratatui::style::{Color, Modifier};
use ratatui::text::Span;
use ratatui::Terminal;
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

// TestBackend may retain symbols in wide-glyph continuation cells; terminals do not render them.

fn buffer_rows(buffer: &Buffer) -> Vec<String> {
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
            row.trim_end_matches(' ').to_string()
        })
        .collect()
}

fn draw_rows(surface: &mut TuiSurface<TestBackend>) -> Vec<String> {
    surface.draw().expect("draws to TestBackend");
    buffer_rows(surface.terminal.backend().buffer())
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

fn rendered(rows: &[String]) -> String {
    rows.join("\n")
}

fn hint_row<'a>(rows: &'a [String], hint: &str) -> &'a str {
    rows.iter()
        .find(|row| row.contains(hint))
        .map(String::as_str)
        .expect("private scroll hint is visible")
}

#[test]
fn config_completion_actions_confirm_and_safe_description_are_rendered() {
    let config = CliConfig::default();
    let (mut surface, _) = test_surface(&config, 100, 20);
    let config_paths = [(
        rcode_protocol::SegmentedCandidate {
            value: "frontend.cli.enable_mouse_scroll".to_string(),
            boundaries: vec![
                rcode_protocol::SegmentBoundary {
                    end: 9,
                    description: "browse nested settings",
                },
                rcode_protocol::SegmentBoundary {
                    end: 13,
                    description: "browse nested settings",
                },
            ],
            label: "frontend.cli.enable_mouse_scroll".to_string(),
            description: "enable mouse-wheel scrolling".to_string(),
        },
        "enable mouse-wheel scrolling",
    )]
    .into_iter()
    .collect::<rcode_config_command::ConfigCompletionPaths>();
    let resolved = crate::config::ResolvedFrontendConfig {
        cli: config,
        shared: SharedFrontendTemplates::default(),
    };
    let command_specs = crate::commands::completion_specs(None, true);
    let active_turns = std::collections::HashMap::new();
    let busy = std::collections::HashSet::new();
    let status_items = std::collections::BTreeMap::new();
    let view = crate::surface::UiView {
        config: &resolved,
        command_specs: &command_specs,
        config_paths: &config_paths,
        model_catalog: std::sync::Arc::new(Default::default()),
        sessions: &[],
        preferred_session_directory: None,
        history: &[],
        focused: None,
        show_thinking: false,
        prompt_explicit: false,
        status_items: &status_items,
        active_turns: &active_turns,
        busy: &busy,
    };
    surface.model.apply_view(&view);

    surface.model.input = "/config ".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    let actions = rendered(&draw_rows(&mut surface));
    for action in ["show", "status", "set", "unset", "save"] {
        assert!(actions.contains(action), "the /config {action} action is visible");
    }

    surface.model.input = "/config save con".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    let confirmation = rendered(&draw_rows(&mut surface));
    assert!(confirmation.contains("confirm"));

    surface.model.input = "/config show frontend.cli.enable_mouse_scroll".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    let description = rendered(&draw_rows(&mut surface));
    assert!(description.contains("enable mouse-wheel scrolling"));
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
        ("ls", "List providers or browse their models"),
        ("refresh", "Refresh the model catalog"),
        ("fallbacks", "Set or clear fallback models"),
        ("reset", "Restore the default model and fallbacks"),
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
    assert!(clear_fallbacks.contains("clear — Clear fallback model overrides"));

    surface.model.input = "/thinking ".to_string();
    surface.model.cursor = surface.model.input.chars().count();
    let thinking_modes = rendered(&draw_rows(&mut surface));
    assert!(thinking_modes.contains("on — show provider thinking in the TUI"));
    assert!(thinking_modes.contains("off — hide provider thinking in the TUI"));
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
    let receipt = "[you · TUI] session settings updated";

    for _ in 0..2 {
        surface
            .write_operation(
                OutputKind::Notice,
                receipt,
                false,
                "session.model.update",
            )
            .await
            .expect("writes a typed operation receipt");
    }

    assert!(surface.model.private_feedback.is_some());
    assert_eq!(private_scroll(&surface), before_scroll);
    assert_eq!(surface.model.cursor, before_cursor);
    assert_eq!(draw_rows(&mut surface), rows_before_receipts);
    assert_eq!(
        surface
            .model
            .lines
            .iter()
            .filter(|line| line.text == receipt)
            .count(),
        2
    );

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::End, KeyModifiers::NONE)]).await,
        None
    );
    let end_screen = rendered(&draw_rows(&mut surface));
    let result_end = end_screen
        .find("END-23")
        .expect("the private result tail remains visible");
    let first_receipt = end_screen
        .find(receipt)
        .expect("operation receipts appear below the private result");
    assert!(result_end < first_receipt);
    assert_eq!(end_screen.matches(receipt).count(), 2);
    assert_eq!(surface.model.cursor, before_cursor);

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Esc, KeyModifiers::NONE)]).await,
        None
    );
    assert!(surface.model.private_feedback.is_none());
    assert_eq!(rendered(&draw_rows(&mut surface)).matches(receipt).count(), 2);
}

#[tokio::test]
async fn operation_messages_preserve_manual_reading_and_session_isolation() {
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 44, 16);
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

    for (kind, text, notification_kind) in [
        (OutputKind::Notice, "[you · TUI] config reloaded: v1 -> v2", "config.reload"),
        (OutputKind::Notice, "[RPC #2] config reloaded: v2 -> v3", "config.reload"),
        (OutputKind::Error, "[file watcher] config reload failed", "config.reload"),
    ] {
        surface
            .write_operation(kind, text, false, notification_kind)
            .await
            .expect("writes a typed global operation message");
        assert!(surface.model.private_feedback.is_none());
    }
    let operation_lines = surface
        .model
        .lines
        .iter()
        .filter(|line| line.text.contains("config reload"))
        .collect::<Vec<_>>();
    assert_eq!(operation_lines.len(), 3);
    assert!(operation_lines
        .iter()
        .all(|line| line.notification_kind == Some("config.reload")));
    assert_eq!(surface.model.reading, reading);
    assert_eq!(draw_rows(&mut surface), manually_read);

    surface.model.focus_session(Some(&parked));
    let parked_screen = rendered(&draw_rows(&mut surface));
    assert!(!parked_screen.contains("[you · TUI] config reloaded: v1 -> v2"));
    assert!(!parked_screen.contains("[RPC #2] config reloaded: v2 -> v3"));
    assert!(!parked_screen.contains("[file watcher] config reload failed"));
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
        "[you · TUI] config reloaded: v1 -> v2",
        "[RPC #2] config reloaded: v2 -> v3",
        "[file watcher] config reload failed",
    ] {
        assert_eq!(tail.matches(notice).count(), 1);
    }
    assert!(!tail.contains("Any other input closes"));
    for notice in [
        "[you · TUI] config reloaded: v1 -> v2",
        "[RPC #2] config reloaded: v2 -> v3",
        "[file watcher] config reload failed",
    ] {
        assert!(surface.model.lines.iter().any(|line| line.text == notice));
    }
    assert!(surface.model.lines.iter().any(|line| {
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
    surface
        .write_operation(
            OutputKind::Notice,
            "HIDDEN-TRANSCRIPT-NOTIFICATION",
            false,
            "config.reload",
        )
        .await
        .expect("writes typed notification");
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
    assert!(surface.model.lines.iter().any(|line| {
        line.text == "HIDDEN-TRANSCRIPT-NOTIFICATION"
            && line.notification_kind == Some("config.reload")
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
    surface
        .write_operation(
            OutputKind::Notice,
            "HIDDEN-OVERLAY-NOTIFICATION",
            false,
            "config.set",
        )
        .await
        .expect("writes hidden typed notification below overlay");
    surface
        .write_operation(
            OutputKind::Notice,
            "VISIBLE-OVERLAY-NOTIFICATION",
            false,
            "session.create",
        )
        .await
        .expect("writes visible typed notification below overlay");
    let rows = draw_rows(&mut surface);
    assert!(rendered(&rows).contains("FILTER-OVERLAY"));
    assert!(!rendered(&rows).contains("HIDDEN-OVERLAY-NOTIFICATION"));
    assert_eq!(
        surface
            .model
            .private_feedback
            .as_ref()
            .expect("overlay stays open")
            .operation_messages
            .len(),
        2,
        "filtered overlay messages remain retained"
    );
    let feedback = surface.model.private_feedback.as_mut().expect("overlay stays open");
    feedback.navigate(ScrollMotion::First);
    let reading_anchor = feedback.current_anchor();

    surface
        .model
        .set_config(&config, &SharedFrontendTemplates::default(), false);
    let rows = draw_rows(&mut surface);
    let feedback = surface.model.private_feedback.as_ref().expect("overlay stays open");
    assert!(matches!(
        (feedback.current_anchor(), reading_anchor),
        (Some(current), Some(reading))
            if current.source == reading.source && current.byte == reading.byte
    ));
    assert!(rendered(&rows).contains("FILTER-OVERLAY"));
    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::End, KeyModifiers::NONE)]).await,
        None
    );
    let overlay_tail = rendered(&draw_rows(&mut surface));
    assert!(overlay_tail.contains("HIDDEN-OVERLAY-NOTIFICATION"));
    assert!(overlay_tail.contains("VISIBLE-OVERLAY-NOTIFICATION"));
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
    surface
        .write_operation(OutputKind::Error, "R-GLOBAL", false, "test.global")
        .await
        .expect("writes red global notification");
    surface
        .write_operation(OutputKind::Notice, "Y-GLOBAL-1", false, "test.global")
        .await
        .expect("writes first yellow global notification");
    surface
        .write_operation(OutputKind::Notice, "Y-GLOBAL-2", false, "test.global")
        .await
        .expect("writes second yellow global notification");
    surface
        .write(OutputKind::Content, "CONTENT-AFTER", false)
        .await
        .expect("writes content after global notifications");

    assert_eq!(
        notification_transcript_rows(&surface, 80),
        vec![
            "CONTENT-BEFORE",
            "",
            "R-GLOBAL",
            "Y-GLOBAL-1",
            "Y-GLOBAL-2",
            "",
            "CONTENT-AFTER",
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
        .expect("red notification text is rendered") as u16;
    let red_cell = buffer
        .cell((red_x, red as u16))
        .expect("red notification start is in the TestBackend buffer");
    assert_eq!(red_cell.symbol(), "R");
    assert_eq!(red_cell.fg, Color::Red);
    let yellow_x = screen[yellow_one]
        .find("Y-GLOBAL-1")
        .expect("yellow notification text is rendered") as u16;
    let yellow_cell = buffer
        .cell((yellow_x, yellow_one as u16))
        .expect("yellow notification start is in the TestBackend buffer");
    assert_eq!(yellow_cell.symbol(), "Y");
    assert_eq!(yellow_cell.fg, Color::Yellow);
}

#[tokio::test]
async fn notification_grouping_hot_reprojects_filtered_rows_and_preserves_authored_blanks() {
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 80, 20);
    surface
        .write_operation(OutputKind::Error, "R-GLOBAL-1", false, "global.visible")
        .await
        .expect("writes first global notification");
    surface
        .write_operation(OutputKind::Notice, "H-HIDDEN-GLOBAL", false, "global.hidden")
        .await
        .expect("writes a filterable global notification");
    surface
        .write_operation(OutputKind::Notice, "Y-GLOBAL-2", false, "global.visible")
        .await
        .expect("writes second global notification");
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
    surface
        .write_operation(OutputKind::Notice, "Y-GLOBAL-3", false, "global.visible")
        .await
        .expect("writes a final global notification");

    let retained_before = surface
        .model
        .lines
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

    let cases: [(NotificationGrouping, &[&str]); 4] = [
        (
            NotificationGrouping::Global,
            &[
                "R-GLOBAL-1",
                "Y-GLOBAL-2",
                "",
                "N-NORMAL-1",
                "",
                "N-NORMAL-MIDDLE",
                "",
                "E-NORMAL-2",
                "",
                "Y-GLOBAL-3",
                "",
            ],
        ),
        (
            NotificationGrouping::Normal,
            &[
                "R-GLOBAL-1",
                "",
                "Y-GLOBAL-2",
                "",
                "N-NORMAL-1",
                "",
                "N-NORMAL-MIDDLE",
                "E-NORMAL-2",
                "",
                "Y-GLOBAL-3",
                "",
            ],
        ),
        (
            NotificationGrouping::All,
            &[
                "R-GLOBAL-1",
                "Y-GLOBAL-2",
                "N-NORMAL-1",
                "",
                "N-NORMAL-MIDDLE",
                "E-NORMAL-2",
                "Y-GLOBAL-3",
                "",
            ],
        ),
        (
            NotificationGrouping::None,
            &[
                "R-GLOBAL-1",
                "",
                "Y-GLOBAL-2",
                "",
                "N-NORMAL-1",
                "",
                "N-NORMAL-MIDDLE",
                "",
                "E-NORMAL-2",
                "",
                "Y-GLOBAL-3",
                "",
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
            expected.iter().map(|row| (*row).to_string()).collect::<Vec<_>>(),
            "unexpected projection for {grouping:?}"
        );
        let retained_after = surface
            .model
            .lines
            .iter()
            .filter(|line| line.block.is_some())
            .map(|line| line.text.clone())
            .collect::<Vec<_>>();
        assert_eq!(retained_after, retained_before);
        assert!(
            surface
                .model
                .lines
                .iter()
                .any(|line| line.text == "H-HIDDEN-GLOBAL"),
            "filtering hides projection without deleting the retained notification"
        );
    }
}

#[tokio::test]
async fn notification_grouping_reprojection_preserves_manual_transcript_anchor() {
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 80, 12);
    for index in 0..8 {
        surface
            .write_operation(
                OutputKind::Notice,
                &format!("GLOBAL-{index:02}"),
                false,
                "global.visible",
            )
            .await
            .expect("writes global notification");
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
    let (_, _, _, target_index, _) =
        surface
            .model
            .transcript_visual_projection(80, None, Some(anchor), None);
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
    surface
        .write_operation(
            OutputKind::Notice,
            "TOP-ANCHOR-NOTIFICATION",
            false,
            "config.reload",
        )
        .await
        .expect("writes typed top notification");
    let transcript = (0..36)
        .map(|line| format!("TRANSCRIPT-ROW-{line:02}"))
        .collect::<Vec<_>>()
        .join("\n");
    surface
        .write(OutputKind::Content, &transcript, false)
        .await
        .expect("writes transcript rows below notification");
    let _ = draw_rows(&mut surface);

    let notice = surface
        .model
        .lines
        .iter()
        .find(|line| line.text == "TOP-ANCHOR-NOTIFICATION")
        .expect("retains the top notification");
    let requested = transcript_reading::TranscriptAnchor {
        block: notice.block.expect("notification has a transcript block"),
        source_line: notice.source_line,
        visual_row: 0,
    };
    let (_, _, _, target_index, _) = surface.model.transcript_visual_projection(
        80,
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
async fn hidden_notifications_restore_private_popup_anchor_after_end_clamp() {
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 80, 20);
    write_popup(
        &mut surface,
        long_unicode_output("END-CLAMP-RESULT", 40).text,
    )
    .await;
    let _ = draw_rows(&mut surface);
    for index in 0..24 {
        surface
            .write_operation(
                OutputKind::Notice,
                &format!("END-CLAMP-NOTIFICATION-{index:02}"),
                false,
                "config.reload",
            )
            .await
            .expect("writes typed notification below popup result");
    }
    let _ = draw_rows(&mut surface);

    let requested = {
        let feedback = surface
            .model
            .private_feedback
            .as_mut()
            .expect("private popup stays open");
        let result_end = feedback
            .rows
            .iter()
            .rposition(|row| row.source == PrivateFeedbackSource::Result)
            .expect("popup result has projected rows");
        let hidden_max = result_end
            .saturating_add(1)
            .saturating_sub(feedback.height);
        let target = result_end.saturating_sub(1);
        assert!(
            target > hidden_max,
            "selected result anchor will be clamped when notifications are hidden"
        );
        assert!(
            target <= visual_scroll_max(feedback.rows.len(), feedback.height),
            "notifications keep the result anchor within the current scroll range"
        );
        while feedback.scroll < target {
            assert!(feedback.navigate(ScrollMotion::LineDown));
        }
        let anchor = feedback.current_anchor().expect("result anchor is visible");
        assert!(matches!(anchor.source, PrivateFeedbackSource::Result));
        anchor
    };

    surface
        .write_operation(
            OutputKind::Notice,
            "END-CLAMP-NOTIFICATION-LATEST",
            false,
            "config.reload",
        )
        .await
        .expect("captures popup anchor before projection changes");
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
    assert!(feedback.pending_anchor == Some(requested));
    assert!(
        feedback.current_anchor() != Some(requested),
        "hiding below-result rows clamps the visible top without replacing the request"
    );

    surface
        .model
        .set_config(&config, &SharedFrontendTemplates::default(), false);
    let _ = draw_rows(&mut surface);
    let feedback = surface
        .model
        .private_feedback
        .as_ref()
        .expect("private popup stays open after restoring notifications");
    assert!(feedback.current_anchor() == Some(requested));
}
