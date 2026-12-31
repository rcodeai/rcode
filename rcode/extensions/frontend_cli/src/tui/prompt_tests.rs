use super::*;
use crate::config::TuiPromptConfig;
use ratatui::backend::TestBackend;
use ratatui::buffer::Buffer;

fn quiet_shared_templates() -> SharedFrontendTemplates {
    let mut shared = SharedFrontendTemplates::default();
    shared.top_status_bar.clear();
    shared.status_bar.clear();
    shared.turn_footer.clear();
    shared
}

fn set_tui_prompt(
    config: &mut CliConfig,
    configure: impl FnOnce(&mut TuiPromptConfig),
) {
    configure(&mut config.tui_prompt);
}

fn apply_history(
    model: &mut TuiModel,
    config: &CliConfig,
    shared: &SharedFrontendTemplates,
    history: &[Arc<str>],
) {
    let resolved = ResolvedFrontendConfig {
        cli: config.clone(),
        shared: shared.clone(),
    };
    let command_specs = crate::commands::completion_specs(None, true);
    let command_inputs = Arc::new(Default::default());
    let active_turns = HashMap::new();
    let busy = HashSet::new();
    let status_items = BTreeMap::new();
    let status_kinds = BTreeMap::new();
    let registered_caller_spellings = HashSet::new();
    let view = UiView {
        provider_registry: None,
        config: &resolved,
        command_specs: &command_specs,
        command_inputs,
        command_inputs_key: None,
        registered_caller_spellings: &registered_caller_spellings,
        model_catalog: Arc::new(Default::default()),
        main_roles: &[],
        sessions: &[],
        preferred_session_directory: None,
        focused: None,
        history,
        active_turns: &active_turns,
        busy: &busy,
        prompt_explicit: false,
        status_items: &status_items,
        status_kinds,
        tool_summaries: &[],
        show_thinking: false,
        tool_result_mode: resolved.cli.tool_result_mode,
    };
    model.apply_view(&view);
}

fn type_input(model: &mut TuiModel, input: &str) {
    for character in input.chars() {
        assert_eq!(
            model.handle_key(&KeyEvent::new(
                KeyCode::Char(character),
                KeyModifiers::NONE
            )),
            ModelKeyOutcome::Consumed
        );
    }
}

fn render_prompt(model: &mut TuiModel, width: u16, height: u16) -> Buffer {
    let backend = TestBackend::new(width, height);
    let mut terminal = Terminal::new(backend).expect("prompt test terminal");
    terminal
        .draw(|frame| model.render(frame))
        .expect("renders prompt to the test backend");
    terminal.backend().buffer().clone()
}

fn row_text(buffer: &Buffer, y: u16) -> String {
    let mut text = String::new();
    for x in 0..buffer.area.width {
        if let Some(cell) = buffer.cell((x, y)) {
            text.push_str(cell.symbol());
        }
    }
    text
}

fn all_rows(buffer: &Buffer) -> Vec<String> {
    (0..buffer.area.height)
        .map(|y| row_text(buffer, y))
        .collect()
}

fn content_row_text(buffer: &Buffer, y: u16) -> String {
    let inset = if buffer.area.width >= 3 { 1 } else { 0 };
    let end = buffer.area.width.saturating_sub(inset);
    let mut text = String::new();
    for x in inset..end {
        if let Some(cell) = buffer.cell((x, y)) {
            text.push_str(cell.symbol());
        }
    }
    text
}

fn find_row(buffer: &Buffer, needle: &str) -> u16 {
    (0..buffer.area.height)
        .find(|&y| row_text(buffer, y).contains(needle))
        .unwrap_or_else(|| panic!("missing {needle:?} in rows {:?}", all_rows(buffer)))
}

fn contains_text(buffer: &Buffer, needle: &str) -> bool {
    (0..buffer.area.height).any(|y| row_text(buffer, y).contains(needle))
}

fn cell(buffer: &Buffer, x: u16, y: u16) -> &ratatui::buffer::Cell {
    buffer.cell((x, y)).expect("cell inside test backend buffer")
}

fn cursor_position(buffer: &Buffer) -> Option<(u16, u16, String)> {
    for y in 0..buffer.area.height {
        for x in 0..buffer.area.width {
            if let Some(cell) = buffer.cell((x, y)) {
                if cell.modifier.contains(Modifier::REVERSED) {
                    return Some((x, y, cell.symbol().to_string()));
                }
            }
        }
    }
    None
}

fn numbered_prompt_templates() -> TuiPromptConfig {
    let mut prompt = TuiPromptConfig::default();
    prompt.single = Some("S>{input}<E".to_string());
    prompt.first = Some("F>{input}<F".to_string());
    prompt.middle = Some("M>{input}<M".to_string());
    prompt.last = Some("L>{input}<L".to_string());
    prompt
}

#[test]
fn tui_prompt_selects_single_first_middle_last_across_widths() {
    let mut config = CliConfig::default();
    config.prompt = "p> ".to_string();
    config.tui_prompt = numbered_prompt_templates();
    let shared = quiet_shared_templates();
    let draft = "abcdefghijklmnopqr";
    let mut model = TuiModel::new_with_templates(&config, &shared);
    type_input(&mut model, draft);
    model.cursor = 0;

    let wide = render_prompt(&mut model, 40, 10);
    assert!(contains_text(&wide, "S>"), "single template fits: {:?}", all_rows(&wide));
    assert!(contains_text(&wide, "<E"));
    assert!(!contains_text(&wide, "F>"), "first row is not used when single fits");
    assert!(!contains_text(&wide, "M>"));
    assert!(!contains_text(&wide, "L>"));

    let medium = render_prompt(&mut model, 20, 12);
    assert!(contains_text(&medium, "F>"), "two visual rows use first: {:?}", all_rows(&medium));
    assert!(contains_text(&medium, "L>"));
    assert!(!contains_text(&medium, "S>"));
    assert!(!contains_text(&medium, "M>"), "two rows need no middle row");

    let narrow = render_prompt(&mut model, 12, 12);
    assert!(contains_text(&narrow, "F>"), "three visual rows use first/middle/last: {:?}", all_rows(&narrow));
    assert!(contains_text(&narrow, "M>"));
    assert!(contains_text(&narrow, "L>"));
    assert!(!contains_text(&narrow, "S>"));
    let first_row = find_row(&narrow, "F>");
    let middle_row = find_row(&narrow, "M>");
    let last_row = find_row(&narrow, "L>");
    assert!(first_row < middle_row);
    assert!(middle_row < last_row);
}

#[test]
fn tui_prompt_explicit_newlines_use_first_middle_last_at_wide_width() {
    let mut config = CliConfig::default();
    config.tui_prompt = numbered_prompt_templates();
    let shared = quiet_shared_templates();
    let mut model = TuiModel::new_with_templates(&config, &shared);
    model.input = "one\ntwo\nthree".to_string();
    model.cursor = 0;

    let buffer = render_prompt(&mut model, 40, 10);
    assert!(contains_text(&buffer, "F>one"), "{:?}", all_rows(&buffer));
    assert!(contains_text(&buffer, "M>two"));
    assert!(contains_text(&buffer, "L>three"));
    assert!(!contains_text(&buffer, "S>"), "a manual newline is never single-row");
    assert!(find_row(&buffer, "F>one") < find_row(&buffer, "M>two"));
    assert!(find_row(&buffer, "M>two") < find_row(&buffer, "L>three"));
}

#[test]
fn tui_prompt_header_footer_fill_styles_and_style_isolation() {
    let mut config = CliConfig::default();
    set_tui_prompt(&mut config, |prompt| {
        prompt.header = vec![
            "{bold}{#ff0000}H{fill:-}{reset}".to_string(),
            "{dim}W{fill}{reset}".to_string(),
        ];
        prompt.footer = vec!["{#00ff00}F{fill:.}{reset}".to_string()];
        prompt.single = Some("{bold}{#ff0000}S>{input}<E{reset}".to_string());
    });
    let shared = quiet_shared_templates();
    let mut model = TuiModel::new_with_templates(&config, &shared);
    type_input(&mut model, "abc");
    model.cursor = 0;

    let buffer = render_prompt(&mut model, 20, 12);
    let header_y = find_row(&buffer, "H---");
    let space_fill_y = find_row(&buffer, "W");
    let input_y = find_row(&buffer, "S>abc");
    let footer_y = find_row(&buffer, "F...");
    assert_eq!(content_row_text(&buffer, header_y), format!("H{}", "-".repeat(17)));
    assert_eq!(content_row_text(&buffer, space_fill_y), format!("W{}", " ".repeat(17)));
    assert_eq!(content_row_text(&buffer, input_y), format!("S>abc{}<E", " ".repeat(11)));
    assert_eq!(content_row_text(&buffer, footer_y), format!("F{}", ".".repeat(17)));
    assert!(header_y < space_fill_y);
    assert!(space_fill_y < input_y);
    assert!(input_y < footer_y);

    for x in 1..=18 {
        let header_cell = cell(&buffer, x, header_y);
        assert_eq!(
            header_cell.fg,
            Color::Rgb(255, 0, 0),
            "header fill keeps style at x={x}"
        );
        assert!(header_cell.modifier.contains(Modifier::BOLD));
        let space_cell = cell(&buffer, x, space_fill_y);
        assert!(space_cell.modifier.contains(Modifier::DIM), "space fill keeps dim at x={x}");
        let footer_cell = cell(&buffer, x, footer_y);
        assert_eq!(
            footer_cell.fg,
            Color::Rgb(0, 255, 0),
            "footer fill keeps style at x={x}"
        );
    }
    assert_eq!(cell(&buffer, 1, header_y).symbol(), "H");
    for x in 2..=18 {
        assert_eq!(cell(&buffer, x, header_y).symbol(), "-");
    }
    assert_eq!(cell(&buffer, 1, space_fill_y).symbol(), "W");
    for x in 2..=18 {
        assert_eq!(cell(&buffer, x, space_fill_y).symbol(), " ");
    }
    assert_eq!(cell(&buffer, 1, footer_y).symbol(), "F");
    for x in 2..=18 {
        assert_eq!(cell(&buffer, x, footer_y).symbol(), ".");
    }

    let prefix_cell = cell(&buffer, 1, input_y);
    assert_eq!(prefix_cell.fg, Color::Rgb(255, 0, 0));
    assert!(prefix_cell.modifier.contains(Modifier::BOLD));
    for x in 4..=5 {
        let input_cell = cell(&buffer, x, input_y);
        assert_ne!(
            input_cell.fg,
            Color::Rgb(255, 0, 0),
            "decoration style does not bleed into input"
        );
        assert!(!input_cell.modifier.contains(Modifier::BOLD));
    }

    let wider = render_prompt(&mut model, 26, 12);
    let wider_header_y = find_row(&wider, "H---");
    let wider_footer_y = find_row(&wider, "F...");
    assert_eq!(content_row_text(&wider, wider_header_y), format!("H{}", "-".repeat(23)));
    assert_eq!(content_row_text(&wider, wider_footer_y), format!("F{}", ".".repeat(23)));
}

#[test]
fn tui_prompt_escaped_braces_stay_literal() {
    let mut config = CliConfig::default();
    set_tui_prompt(&mut config, |prompt| {
        prompt.header = vec![
            "{dim}{{H}}{reset}".to_string(),
            "{{red}}".to_string(),
        ];
        prompt.single = Some("{bold}{{<}}{input}{{>}}{reset}".to_string());
    });
    let shared = quiet_shared_templates();
    let mut model = TuiModel::new_with_templates(&config, &shared);
    type_input(&mut model, "abc");
    model.cursor = 0;

    let buffer = render_prompt(&mut model, 20, 12);
    let literal_header_y = find_row(&buffer, "{H}");
    let literal_style_y = find_row(&buffer, "{red}");
    let input_y = find_row(&buffer, "abc");
    assert_eq!(content_row_text(&buffer, literal_header_y).trim_end(), "{H}");
    assert_eq!(content_row_text(&buffer, literal_style_y).trim_end(), "{red}");
    assert_eq!(
        content_row_text(&buffer, input_y),
        format!("{{<}}abc{}{{>}}", " ".repeat(9))
    );
    assert!(cell(&buffer, 1, literal_header_y).modifier.contains(Modifier::DIM));
    assert_ne!(
        cell(&buffer, 1, literal_style_y).fg,
        Color::Rgb(255, 0, 0),
        "escaped {{red}} is literal rather than a style tag"
    );
    assert!(cell(&buffer, 1, input_y).modifier.contains(Modifier::BOLD));
    assert_eq!(cell(&buffer, 1, input_y).symbol(), "{");
    for x in 4..=6 {
        assert!(
            !cell(&buffer, x, input_y).modifier.contains(Modifier::BOLD),
            "decoration style does not bleed into escaped input row"
        );
    }
    assert!(!contains_text(&buffer, "{bold}"), "escaped style name stays literal");
}

#[test]
fn tui_prompt_fallback_and_command_echo_use_shared_prompt_parser() {
    let shared = quiet_shared_templates();
    let mut config = CliConfig::default();
    config.prompt = "raw>{{x}}> ".to_string();
    let mut model = TuiModel::new_with_templates(&config, &shared);
    type_input(&mut model, "abc");
    model.cursor = 0;
    let fallback = render_prompt(&mut model, 40, 10);
    let fallback_y = find_row(&fallback, "raw>{x}> abc");
    assert_eq!(
        content_row_text(&fallback, fallback_y).trim_end(),
        "raw>{x}> abc",
        "doubled braces decode while non-style text stays literal"
    );

    let mut echo_config = CliConfig::default();
    echo_config.prompt = "raw>{{x}}> ".to_string();
    set_tui_prompt(&mut echo_config, |prompt| {
        prompt.header = vec!["HDR".to_string()];
        prompt.single = Some("T>{input}<T".to_string());
    });
    let mut echo_model = TuiModel::new_with_templates(&echo_config, &shared);
    echo_model.echo_submitted("/help");
    let echo_buffer = render_prompt(&mut echo_model, 60, 14);
    let echo_y = find_row(&echo_buffer, "/help");
    let echo_row = row_text(&echo_buffer, echo_y);
    assert!(
        echo_row.contains("raw>{x}> /help"),
        "command echo uses the parsed prompt, row: {echo_row:?}"
    );
    assert!(!echo_row.contains("T>"), "command echo never uses TUI decorations");
    assert!(contains_text(&echo_buffer, "HDR"), "editor still uses TUI decorations");
}

#[test]
fn tui_prompt_default_explicit_bases_reset_width_and_input_isolation() {
    let shared = quiet_shared_templates();

    let default_config = CliConfig::default();
    let mut default_model = TuiModel::new_with_templates(&default_config, &shared);
    let default_buffer = render_prompt(&mut default_model, 40, 8);
    let default_y = find_row(&default_buffer, "rcode> ");
    let default_cell = cell(&default_buffer, 1, default_y);
    assert_eq!(default_cell.fg, Color::Rgb(206, 65, 43));
    assert!(default_cell.modifier.contains(Modifier::BOLD));

    let mut explicit_model = TuiModel::new_with_templates(&default_config, &shared);
    explicit_model.set_prompt(crate::config::DEFAULT_PROMPT, true);
    let explicit_buffer = render_prompt(&mut explicit_model, 40, 8);
    let explicit_y = find_row(&explicit_buffer, "rcode> ");
    let explicit_cell = cell(&explicit_buffer, 1, explicit_y);
    assert_ne!(explicit_cell.fg, Color::Rgb(206, 65, 43));
    assert!(explicit_cell.modifier.contains(Modifier::BOLD));

    let mut reset_config = CliConfig::default();
    reset_config.prompt = "{#ff0000}{bold}A{reset}B> ".to_string();
    let mut reset_model = TuiModel::new_with_templates(&reset_config, &shared);
    type_input(&mut reset_model, "xy");
    let reset_buffer = render_prompt(&mut reset_model, 40, 10);
    let reset_y = find_row(&reset_buffer, "AB> xy");
    assert_eq!(reset_model.prompt_text.text, "AB> ");
    assert_eq!(reset_model.prompt_text.display_width(), 4);
    let styled = cell(&reset_buffer, 1, reset_y);
    assert_eq!(styled.fg, Color::Rgb(255, 0, 0));
    assert!(styled.modifier.contains(Modifier::BOLD));
    let after_reset = cell(&reset_buffer, 2, reset_y);
    assert_ne!(after_reset.fg, Color::Rgb(255, 0, 0));
    assert!(!after_reset.modifier.contains(Modifier::BOLD));
    let input = cell(&reset_buffer, 5, reset_y);
    assert_eq!(input.symbol(), "x");
    assert_ne!(input.fg, Color::Rgb(255, 0, 0));
    assert!(!input.modifier.contains(Modifier::BOLD));
}

#[test]
fn tui_prompt_placeholder_literals_and_cursor_follow_rendered_width() {
    let shared = quiet_shared_templates();
    let mut config = CliConfig::default();
    config.prompt =
        "{#ff0000}{{P}}{model} {ts:1798435941000|HH:mm} {x|compact} {reset}> ".to_string();
    let mut model = TuiModel::new_with_templates(&config, &shared);
    type_input(&mut model, "abc");
    model.cursor = 2;

    let rendered_prompt = "{P}{model} {ts:1798435941000|HH:mm} {x|compact} > ";
    let prompt_width = str_display_width(rendered_prompt);
    assert_eq!(model.prompt_text.text, rendered_prompt);
    assert_eq!(model.prompt_text.display_width(), prompt_width);

    let buffer = render_prompt(&mut model, 80, 10);
    let y = find_row(&buffer, &format!("{rendered_prompt}abc"));
    assert_eq!(
        content_row_text(&buffer, y).trim_end(),
        format!("{rendered_prompt}abc")
    );
    let input_x = 1 + prompt_width;
    assert_eq!(cell(&buffer, input_x as u16, y).symbol(), "a");
    let cursor = cursor_position(&buffer).expect("cursor stays visible");
    assert_eq!(
        cursor,
        ((input_x + 2) as u16, y, "c".to_string()),
        "cursor aligns to the rendered prompt width, not markup"
    );
    let placeholder = cell(&buffer, 1, y);
    assert_eq!(placeholder.symbol(), "{");
    assert_eq!(placeholder.fg, Color::Rgb(255, 0, 0));
    assert!(placeholder.modifier.contains(Modifier::BOLD));
    for offset in 0..3 {
        let input = cell(&buffer, (input_x + offset) as u16, y);
        assert_ne!(input.fg, Color::Rgb(255, 0, 0));
        assert!(
            !input.modifier.contains(Modifier::BOLD),
            "prompt style does not bleed into input at offset {offset}"
        );
    }

    let mut echo_config = CliConfig::default();
    echo_config.prompt = "{#ff0000}{{P}}{session}{reset}> ".to_string();
    set_tui_prompt(&mut echo_config, |prompt| {
        prompt.single = Some("T>{input}<T".to_string());
    });
    let mut echo_model = TuiModel::new_with_templates(&echo_config, &shared);
    echo_model.echo_submitted("/help");
    let echo_buffer = render_prompt(&mut echo_model, 60, 12);
    let echo_y = find_row(&echo_buffer, "{P}{session}> /help");
    let echo_row = row_text(&echo_buffer, echo_y);
    assert!(!echo_row.contains("T>"), "command echo never uses editor decorations");
    let echo_prompt = cell(&echo_buffer, 1, echo_y);
    assert_eq!(echo_prompt.symbol(), "{");
    assert_eq!(echo_prompt.fg, Color::Rgb(255, 0, 0));
    let command_x = (1 + str_display_width("{P}{session}> ")) as u16;
    let command = cell(&echo_buffer, command_x, echo_y);
    assert_eq!(command.symbol(), "/");
    assert_ne!(command.fg, Color::Rgb(255, 0, 0));
    assert!(!command.modifier.contains(Modifier::BOLD));
}

#[test]
fn tui_prompt_soft_wrap_vertical_navigation_precedes_history() {
    let mut config = CliConfig::default();
    set_tui_prompt(&mut config, |prompt| {
        prompt.single = Some("S>{input}".to_string());
        prompt.first = Some("F>{input}".to_string());
        prompt.middle = Some("M>{input}".to_string());
        prompt.last = Some("L>{input}".to_string());
    });
    let shared = quiet_shared_templates();
    let history = vec![Arc::<str>::from("older"), Arc::<str>::from("newer")];
    let mut model = TuiModel::new_with_templates(&config, &shared);
    apply_history(&mut model, &config, &shared, &history);
    type_input(&mut model, "alpha beta gamma delta");

    let initial = render_prompt(&mut model, 16, 10);
    assert!(contains_text(&initial, "F>"), "draft soft-wraps: {:?}", all_rows(&initial));
    assert!(contains_text(&initial, "L>"));
    assert_eq!(model.history_index, None);
    let draft = model.input.clone();
    let draft_cursor = model.cursor;

    assert_eq!(
        model.handle_key(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE)),
        ModelKeyOutcome::Consumed
    );
    assert_eq!(model.input, draft, "Up inside a soft-wrapped draft does not recall history");
    assert_eq!(model.history_index, None);
    assert!(model.cursor < draft_cursor, "Up moved to the previous visual row");

    assert_eq!(
        model.handle_key(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE)),
        ModelKeyOutcome::Consumed
    );
    assert_eq!(model.history_index, Some(1), "Up on the first visual row enters history");
    assert_eq!(model.input, "newer");
    let recalled = render_prompt(&mut model, 16, 10);
    assert!(contains_text(&recalled, "newer"));
    assert_ne!(cursor_position(&recalled), None);

    assert_eq!(
        model.handle_key(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE)),
        ModelKeyOutcome::Consumed
    );
    assert_eq!(model.history_index, None);
    assert_eq!(model.input, draft, "Down restores the unsent soft-wrapped draft");
    assert_eq!(model.cursor, draft.chars().count());
}

#[test]
fn tui_prompt_unicode_cursor_alignment_and_narrow_window() {
    let mut config = CliConfig::default();
    set_tui_prompt(&mut config, |prompt| {
        prompt.single = Some("P>{input}<S".to_string());
    });
    let shared = quiet_shared_templates();
    let mut model = TuiModel::new_with_templates(&config, &shared);
    type_input(&mut model, "a界b");
    assert_eq!(
        model.handle_key(&KeyEvent::new(KeyCode::Left, KeyModifiers::NONE)),
        ModelKeyOutcome::Consumed
    );
    assert_eq!(model.cursor, 2);

    let buffer = render_prompt(&mut model, 30, 10);
    let input_y = find_row(&buffer, "P>");
    assert_eq!(cell(&buffer, 3, input_y).symbol(), "a");
    assert_eq!(cell(&buffer, 4, input_y).symbol(), "界");
    let aligned_cursor = cell(&buffer, 6, input_y);
    assert_eq!(aligned_cursor.symbol(), "b");
    assert!(aligned_cursor.modifier.contains(Modifier::REVERSED));

    let mut narrow_config = CliConfig::default();
    set_tui_prompt(&mut narrow_config, |prompt| {
        prompt.single = Some("❯{input}│".to_string());
    });
    let mut narrow_model = TuiModel::new_with_templates(&narrow_config, &shared);
    type_input(&mut narrow_model, "a界");
    let narrow = render_prompt(&mut narrow_model, 6, 8);
    let rows = all_rows(&narrow);
    assert!(rows.iter().any(|row| row.contains('a')), "{rows:?}");
    assert!(rows.iter().any(|row| row.contains('界')), "{rows:?}");
    let cursor = cursor_position(&narrow).expect("narrow window keeps the editable cursor visible");
    assert_eq!(cursor.2, " ", "end cursor is visible instead of decoration");
}

#[test]
fn tui_prompt_scrolling_keeps_cursor_visible_between_fixed_decorations() {
    let mut config = CliConfig::default();
    set_tui_prompt(&mut config, |prompt| {
        prompt.header = vec!["HDR".to_string()];
        prompt.footer = vec!["FTR".to_string()];
        prompt.first = Some("F>{input}".to_string());
        prompt.middle = Some("M>{input}".to_string());
        prompt.last = Some("L>{input}".to_string());
    });
    let shared = quiet_shared_templates();
    let mut model = TuiModel::new_with_templates(&config, &shared);
    let draft = (1..=10)
        .map(|line| format!("line{line:02}"))
        .collect::<Vec<_>>()
        .join("\n");
    model.input = draft;
    model.cursor = model.input.chars().count();

    let initial = render_prompt(&mut model, 30, 14);
    let header_y = find_row(&initial, "HDR");
    let footer_y = find_row(&initial, "FTR");
    assert!(contains_text(&initial, "line10"));
    assert!(!contains_text(&initial, "line01"), "scrolling hides early rows: {:?}", all_rows(&initial));
    let cursor = cursor_position(&initial).expect("cursor is visible at the draft end");
    assert_eq!(cursor.1, find_row(&initial, "line10"));
    assert!(header_y < cursor.1);
    assert!(cursor.1 < footer_y);

    for _ in 0..3 {
        model.handle_key(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE));
    }
    let moved = render_prompt(&mut model, 30, 14);
    let moved_cursor = cursor_position(&moved).expect("cursor remains visible after scrolling");
    assert!(row_text(&moved, moved_cursor.1).contains("line07"));
    assert!(contains_text(&moved, "line08"), "neighboring row stays anchored around cursor");
    assert_eq!(find_row(&moved, "HDR"), header_y);
    assert_eq!(find_row(&moved, "FTR"), footer_y);

    for _ in 0..20 {
        model.handle_key(&KeyEvent::new(KeyCode::Up, KeyModifiers::NONE));
    }
    let top = render_prompt(&mut model, 30, 14);
    let top_cursor = cursor_position(&top).expect("cursor is visible at the draft start");
    assert!(row_text(&top, top_cursor.1).contains("line01"));
    assert!(!contains_text(&top, "line10"));
    assert!(contains_text(&top, "HDR"));
    assert!(contains_text(&top, "FTR"));

    for _ in 0..20 {
        model.handle_key(&KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
    }
    let bottom = render_prompt(&mut model, 30, 14);
    let bottom_cursor = cursor_position(&bottom).expect("cursor returns to the draft end");
    assert!(row_text(&bottom, bottom_cursor.1).contains("line10"));
    assert!(!contains_text(&bottom, "line01"));
    assert!(contains_text(&bottom, "HDR"));
    assert!(contains_text(&bottom, "FTR"));
}

#[test]
fn tui_prompt_reload_preserves_draft_and_cursor() {
    let shared = quiet_shared_templates();
    let mut old_config = CliConfig::default();
    old_config.prompt = "old> ".to_string();
    set_tui_prompt(&mut old_config, |prompt| {
        prompt.header = vec!["OHDR".to_string()];
        prompt.footer = vec!["OFTR".to_string()];
        prompt.single = Some("OSING>{input}".to_string());
        prompt.first = Some("OFIRST>{input}".to_string());
        prompt.middle = Some("OMID>{input}".to_string());
        prompt.last = Some("OLAST>{input}".to_string());
        prompt.line = Some("OLINE>{input}".to_string());
    });
    let mut model = TuiModel::new_with_templates(&old_config, &shared);
    let draft = "alpha\nbeta gamma";
    model.input = draft.to_string();
    model.cursor = "alpha\nbe".chars().count();
    let cursor_before = model.cursor;

    let old = render_prompt(&mut model, 18, 12);
    assert!(contains_text(&old, "OHDR"));
    assert!(contains_text(&old, "OFTR"));
    assert!(contains_text(&old, "OFIRST>alpha"), "{:?}", all_rows(&old));

    let mut new_config = old_config.clone();
    new_config.prompt = "new> ".to_string();
    set_tui_prompt(&mut new_config, |prompt| {
        prompt.header = vec!["NHDR".to_string()];
        prompt.footer = vec!["NFTR".to_string()];
        prompt.single = Some("NSING>{input}".to_string());
        prompt.first = Some("NFIRST>{input}".to_string());
        prompt.middle = Some("NMID>{input}".to_string());
        prompt.last = Some("NLAST>{input}".to_string());
        prompt.line = Some("NLINE>{input}".to_string());
    });
    model.set_config(&new_config, &shared, false);

    assert_eq!(model.input, draft, "reload preserves the raw draft");
    assert_eq!(model.cursor, cursor_before, "reload preserves the cursor");
    let reloaded = render_prompt(&mut model, 18, 12);
    assert!(contains_text(&reloaded, "NHDR"));
    assert!(contains_text(&reloaded, "NFTR"));
    assert!(contains_text(&reloaded, "NFIRST>alpha"), "{:?}", all_rows(&reloaded));
    assert!(contains_text(&reloaded, "beta"));
    assert!(!contains_text(&reloaded, "OHDR"));
    assert!(!contains_text(&reloaded, "OFIRST>"));
    let cursor = cursor_position(&reloaded).expect("cursor remains visible after reload");
    assert_eq!(cursor.2, "t", "cursor stays on the same draft character");
}
