use super::*;
use crate::config_editor::{PrivateOutput, PrivateRole};
use crate::surface::{InputEvent, OutputKind, PrivateNoticeKind, Surface};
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
            mouse_capture_enabled: config.enable_mouse_scroll,
            _guard: None,
        },
        sender,
    )
}

fn output(text: impl Into<String>) -> PrivateOutput {
    PrivateOutput {
        text: text.into(),
        ..PrivateOutput::default()
    }
}
fn long_unicode_output(prefix: &str, rows: usize) -> PrivateOutput {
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

fn rendered(rows: &[String]) -> String {
    rows.join("\n")
}

fn hint_row<'a>(rows: &'a [String], hint: &str) -> &'a str {
    rows.iter()
        .find(|row| row.contains(hint))
        .map(String::as_str)
        .expect("private scroll hint is visible")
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
    surface
        .write_config(long_unicode_output("CONFIG", 36))
        .await
        .expect("opens /config result");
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
        .set_config_feedback(long_unicode_output("PAGE", 36));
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
        .set_config_feedback(long_unicode_output("WHEEL", 36));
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
        .set_config_feedback(long_unicode_output("NO-WHEEL", 36));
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
        .set_config_feedback(long_unicode_output("REPEAT", 36));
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
        .set_config_feedback(long_unicode_output("PRIORITY", 36));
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
        .set_config_feedback(long_unicode_output("OLD-RESULT", 32));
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
        .set_config_feedback(output("REPLACED-RESULT"));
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
        .set_config_feedback(long_unicode_output("RESIZE", 36));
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
        surface.model.set_config_feedback(output("TINY-CONTENT"));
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

    let private_output = long_unicode_output("PRIVATE-NOTICE", 24);
    surface
        .write_config(private_output)
        .await
        .expect("opens private result");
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
            .write_private_notice(PrivateNoticeKind::ReloadFailure, "RELOAD-FAILURE")
            .await
            .expect("writes reload failure notice");
        surface
            .write_private_notice(PrivateNoticeKind::ReloadSuccess, "RELOAD-SUCCESS")
            .await
            .expect("writes reload success notice");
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
    for notice in ["RELOAD-FAILURE", "RELOAD-SUCCESS", "HISTORY-FAILURE"] {
        assert_eq!(end_screen.matches(notice).count(), 1);
    }
    let result_end = end_screen.find("END-23").expect("private result tail remains");
    let notice = end_screen.find("RELOAD-FAILURE").expect("notice is inline below result");
    assert!(result_end < notice);

    assert_eq!(
        process_inputs_again(&mut surface, vec![key(KeyCode::Esc, KeyModifiers::NONE)]).await,
        None
    );
    let after_close = draw_rows(&mut surface);
    assert_eq!(baseline, after_close);
    assert!(!rendered(&after_close).contains("RELOAD-FAILURE"));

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
async fn classified_receipts_are_literal_chat_rows_but_inspection_and_previews_keep_the_overlay() {
    let config = CliConfig::default();
    let history = vec![Arc::<str>::from("existing prompt")];
    let (mut surface, _sender) = test_surface(&config, 88, 14);
    surface.model.history = history.clone();

    surface
        .write_config(PrivateOutput::receipt(
            "SAFE-SET-RECEIPT",
            PrivateRole::Notice,
        ))
        .await
        .expect("writes the classified receipt");
    let receipt_screen = rendered(&draw_rows(&mut surface));
    assert!(receipt_screen.contains("SAFE-SET-RECEIPT"));
    assert!(!receipt_screen.contains("Any other input closes"));
    assert!(surface.model.private_feedback.is_none());
    assert_eq!(surface.model.history, history);
    let receipt = surface
        .model
        .lines
        .iter()
        .find(|line| line.text.contains("SAFE-SET-RECEIPT"))
        .expect("receipt is retained in the transcript");
    assert!(matches!(receipt.private_role, Some(PrivateRole::Notice)));
    assert!(receipt.rows.is_none(), "private text bypasses Markdown");
    assert_eq!(
        cell_with_symbol(surface.terminal.backend().buffer(), "S").fg,
        Color::Cyan
    );

    surface
        .write_config(PrivateOutput::receipt(
            "! SAFE-ERROR-RECEIPT",
            PrivateRole::Error,
        ))
        .await
        .expect("writes the classified error receipt");
    assert!(surface.model.private_feedback.is_none());
    assert_eq!(
        cell_with_symbol(surface.terminal.backend().buffer(), "!").fg,
        Color::Red
    );

    surface
        .write_config(PrivateOutput::with_role(
            "INSPECTION-DETAIL",
            PrivateRole::Value,
        ))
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
    surface
        .write_config(PrivateOutput::with_role(
            "SAVE-CONFIRMATION-PREVIEW",
            PrivateRole::Warning,
        ))
        .await
        .expect("keeps the confirmation preview in the result view");
    let preview_screen = rendered(&draw_rows(&mut surface));
    assert!(preview_screen.contains("SAVE-CONFIRMATION-PREVIEW"));
    assert!(preview_screen.contains("Any other input closes"));
    assert!(surface.model.private_feedback.is_some());
    assert!(!surface
        .model
        .lines
        .iter()
        .any(|line| line.text.contains("SAVE-CONFIRMATION-PREVIEW")));

    surface
        .write_config(PrivateOutput::receipt(
            "MULTI-LINE-RECEIPT\nPRIVATE-DETAIL",
            PrivateRole::Notice,
        ))
        .await
        .expect("keeps multi-line private material in the result view");
    let multiline_screen = rendered(&draw_rows(&mut surface));
    assert!(multiline_screen.contains("MULTI-LINE-RECEIPT"));
    assert!(multiline_screen.contains("PRIVATE-DETAIL"));
    assert!(surface.model.private_feedback.is_some());
    assert!(!surface
        .model
        .lines
        .iter()
        .any(|line| line.text.contains("MULTI-LINE-RECEIPT")));
}

#[tokio::test]
async fn independent_reload_rows_preserve_manual_reading_and_session_isolation() {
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

    for (kind, text) in [
        (
            PrivateNoticeKind::ReloadSuccess,
            "config reloaded: v1 -> v2; Configuration overrides are present.",
        ),
        (
            PrivateNoticeKind::ReloadSuccess,
            "config reloaded: v2 -> v3",
        ),
        (
            PrivateNoticeKind::ReloadFailure,
            "config reload failed; Configuration overrides are present.",
        ),
    ] {
        surface
            .write_private_notice(kind, text)
            .await
            .expect("writes an independent reload row");
        assert!(surface.model.private_feedback.is_none());
    }
    assert_eq!(surface.model.reading, reading);
    assert_eq!(draw_rows(&mut surface), manually_read);

    surface.model.focus_session(Some(&parked));
    let parked_screen = rendered(&draw_rows(&mut surface));
    assert!(!parked_screen.contains("config reloaded: v1 -> v2"));
    assert!(!parked_screen.contains("config reloaded: v2 -> v3"));
    assert!(!parked_screen.contains("config reload failed"));
    assert!(!parked_screen.contains("Configuration overrides are present."));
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
        "config reloaded: v1 -> v2",
        "config reloaded: v2 -> v3",
        "config reload failed",
    ] {
        assert_eq!(tail.matches(notice).count(), 1);
    }
    let normalized_tail = tail.split_whitespace().collect::<Vec<_>>().join(" ");
    assert_eq!(
        normalized_tail
            .matches("Configuration overrides are present.")
            .count(),
        2
    );
    assert!(!tail.contains("Any other input closes"));
    assert!(surface.model.lines.iter().any(|line| {
        line.text.contains("Configuration overrides are present.")
            && line.private_role == Some(PrivateRole::Notice)
    }));
    assert!(surface.model.lines.iter().any(|line| {
        line.text.contains("config reload failed")
            && line.private_role == Some(PrivateRole::Error)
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
        .set_config_feedback(output("PRIVATE-OTHER-INPUT"));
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
        Some(InputEvent::Line(format!("x{paste}")))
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

fn styled_output(parts: &[(PrivateRole, &str)]) -> PrivateOutput {
    let mut text = String::new();
    let mut styles = Vec::with_capacity(parts.len());
    for (role, fragment) in parts {
        let start = text.len();
        text.push_str(fragment);
        styles.push((start..text.len(), *role));
    }
    PrivateOutput {
        text,
        styles,
        ..PrivateOutput::default()
    }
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

#[test]
fn semantic_styles_render_literally_in_the_private_view() {
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 88, 14);
    surface.model.set_config_feedback(styled_output(&[
        (PrivateRole::Heading, "HEAD: Settings\n"),
        (PrivateRole::Path, "frontend.cli.prompt"),
        (PrivateRole::Label, "\nLABEL:"),
        (PrivateRole::Value, " {red}literal\n"),
        (PrivateRole::Notice, "NOTICE: safe\n"),
        (PrivateRole::Warning, "WARNING: unchanged\n"),
        (PrivateRole::Error, "ERROR!: invalid field"),
    ]));
    let rows = draw_rows(&mut surface);
    let screen = rendered(&rows);
    assert!(screen.contains("frontend.cli.prompt"));
    assert!(screen.contains("{red}literal"));

    let buffer = surface.terminal.backend().buffer();
    let heading = cell_with_symbol(buffer, "H");
    assert_eq!(heading.fg, Color::Cyan);
    assert!(heading.modifier.contains(Modifier::BOLD));
    let path = cell_with_symbol(buffer, "f");
    assert_eq!(path.fg, Color::Cyan);
    assert!(path.modifier.contains(Modifier::BOLD));
    let label = cell_with_symbol(buffer, "L");
    assert_eq!(label.fg, Color::Magenta);
    assert!(label.modifier.contains(Modifier::BOLD));
    let value = cell_with_symbol(buffer, "{");
    assert_eq!(value.fg, Color::Reset);
    assert!(!value.modifier.contains(Modifier::BOLD));
    let notice = cell_with_symbol(buffer, "N");
    assert_eq!(notice.fg, Color::Cyan);
    let warning = cell_with_symbol(buffer, "W");
    assert_eq!(warning.fg, Color::Yellow);
    assert!(warning.modifier.contains(Modifier::BOLD));
    let error = cell_with_symbol(buffer, "!");
    assert_eq!(error.fg, Color::Red);
    assert!(error.modifier.contains(Modifier::BOLD));
    assert_ne!(warning.fg, error.fg);
}

#[tokio::test]
async fn printable_key_and_paste_dismiss_and_submit_once() {
    let config = CliConfig::default();
    let (mut typed_surface, typed_sender) = test_surface(&config, 80, 14);
    typed_surface
        .model
        .set_config_feedback(output("PRIVATE-KEY-RESULT"));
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
        Some(InputEvent::Line("x".to_string()))
    );
    assert!(!rendered(&draw_rows(&mut typed_surface)).contains("PRIVATE-KEY-RESULT"));
    assert_eq!(typed_surface.next_input().await.expect("closed input"), None);

    let (mut paste_surface, paste_sender) = test_surface(&config, 80, 14);
    paste_surface
        .model
        .set_config_feedback(output("PRIVATE-PASTE-RESULT"));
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
        Some(InputEvent::Line(pasted.to_string()))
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

    surface.model.set_config_feedback(output("PRIVATE-CLICK-RESULT"));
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
    surface.model.set_config_feedback(output("PRIVATE-IGNORED-RESULT"));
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
        .set_config_feedback(long_unicode_output("PRIVATE-ONLY", 36));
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
