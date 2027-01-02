use super::*;
use ratatui::backend::TestBackend;
use ratatui::buffer::Buffer;
use ratatui::Terminal;
use std::sync::atomic::AtomicBool;

const TEST_RECEIPT_BASE_MS: i64 = 1_700_000_000_000;
const TEST_RECEIPT_STEP_MS: i64 = 3_723_000;

/// CLI-ACC-28, CLI-API-07, CLI-API-09 TUI-side retained notice history tests.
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

fn test_timestamp(step: i64) -> jiff::Timestamp {
    jiff::Timestamp::from_millisecond(TEST_RECEIPT_BASE_MS + step * TEST_RECEIPT_STEP_MS)
        .expect("valid test receipt timestamp")
}

fn hms_prefix(step: i64) -> String {
    format!("{} ", format_receipt_hms(test_timestamp(step)))
}

fn set_receipt_step(surface: &mut TuiSurface<TestBackend>, step: i64) {
    surface.model.receipt_time_override = Some(test_timestamp(step));
}

fn scope_id() -> ScopeId {
    rcode_core::Scope::new_root(rcode_core::ConfigDocument::new()).id()
}

fn notice_delivery(
    root_scope_id: ScopeId,
    origin_scope_id: ScopeId,
    event_id: u64,
    kind: OutputKind,
    body: &str,
    notification_kind: &'static str,
    status: ActivityStatus,
) -> OperationNoticeDelivery {
    let label = "[you · tui]";
    OperationNoticeDelivery {
        root_scope_id,
        origin_scope_id,
        event_id,
        kind,
        content: format!("{label} {body}"),
        prefix_len: label.len(),
        notification_kind,
        status,
    }
}

async fn deliver(
    surface: &mut TuiSurface<TestBackend>,
    step: i64,
    notice: OperationNoticeDelivery,
) {
    set_receipt_step(surface, step);
    surface
        .record_operation_notice(notice)
        .await
        .expect("records accepted operation notice");
}

fn buffer_rows(buffer: &Buffer) -> Vec<String> {
    (0..buffer.area.height)
        .map(|y| {
            let mut row = String::new();
            let mut x = 0;
            while x < buffer.area.width {
                if let Some(cell) = buffer.cell((x, y)) {
                    let symbol = cell.symbol();
                    row.push_str(symbol);
                    let width = u16::try_from(Span::raw(symbol).width().max(1))
                        .unwrap_or(1)
                        .min(buffer.area.width - x);
                    x += width;
                } else {
                    x += 1;
                }
            }
            row.trim_end().to_string()
        })
        .collect()
}

fn draw_screen(surface: &mut TuiSurface<TestBackend>) -> String {
    surface.draw().expect("draws TUI to TestBackend");
    buffer_rows(surface.terminal.backend().buffer()).join("\n")
}

fn row_position(screen: &str, needle: &str) -> usize {
    screen
        .lines()
        .position(|row| row.contains(needle))
        .unwrap_or_else(|| panic!("expected {needle:?} on rendered TestBackend screen:\n{screen}"))
}

fn row_count(screen: &str, needle: &str) -> usize {
    screen
        .lines()
        .filter(|row| row.contains(needle))
        .count()
}

#[tokio::test]
async fn ws_notice_histories_store_once_per_event_dedup_receipt_overlap_and_stay_bounded() {
    // Spec: CLI-ACC-28 (1), CLI-API-07 independent bounded single-copy Global/Workspace histories.
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 100, 16);
    let root_id = scope_id();
    let ws_id = scope_id();
    let session = SessionId::new("ws-notice-once-a1");
    surface.model.focus_session(Some(&session));
    surface
        .write(OutputKind::Content, "SESSION-ROW", false)
        .await
        .expect("writes session content");
    let session_line_count = surface.model.lines.len();

    let global = notice_delivery(
        root_id,
        root_id,
        7,
        OutputKind::Notice,
        "SAME-BODY",
        "test.kind",
        ActivityStatus::Succeeded,
    );
    deliver(&mut surface, 1, global).await;
    // Duplicate overlapping delivery of (root_id, event_id 7) is dropped once.
    deliver(
        &mut surface,
        2,
        notice_delivery(
            root_id,
            root_id,
            7,
            OutputKind::Notice,
            "SAME-BODY",
            "test.kind",
            ActivityStatus::Succeeded,
        ),
    )
    .await;
    // Same envelope event id on a Workspace Scope belongs to W's history, not Global.
    deliver(
        &mut surface,
        3,
        notice_delivery(
            root_id,
            ws_id,
            7,
            OutputKind::Notice,
            "SAME-BODY",
            "test.kind",
            ActivityStatus::Succeeded,
        ),
    )
    .await;
    // Identical content/source is still a distinct event and is retained separately.
    deliver(
        &mut surface,
        4,
        notice_delivery(
            root_id,
            ws_id,
            8,
            OutputKind::Notice,
            "SAME-BODY",
            "test.kind",
            ActivityStatus::Succeeded,
        ),
    )
    .await;

    assert_eq!(surface.model.global_notices.entries.len(), 1);
    assert_eq!(surface.model.workspace_notices[&ws_id].entries.len(), 2);
    assert_eq!(
        surface.model.lines.len(),
        session_line_count,
        "notice storage never appends into per-session transcript lines"
    );
    assert!(surface.model.lines.iter().all(|line| !line.text.contains("SAME-BODY")));

    for index in 0..(MAX_NOTICE_HISTORY_ENTRIES + 5) {
        let event_id = u64::try_from(index + 100).expect("fits u64");
        surface
            .model
            .record_operation_notice(&notice_delivery(
                root_id,
                root_id,
                event_id,
                OutputKind::Notice,
                &format!("BOUND-{event_id}"),
                "test.kind",
                ActivityStatus::Succeeded,
            ));
    }
    assert_eq!(
        surface.model.global_notices.entries.len(),
        MAX_NOTICE_HISTORY_ENTRIES
    );
    assert_eq!(
        surface.model.global_notices.seen_event_ids.len(),
        MAX_NOTICE_HISTORY_ENTRIES,
        "dedup set stays bounded alongside evicted entries"
    );
    assert_eq!(
        surface.model.global_notices.entries[0].event_id,
        Some(105),
        "oldest entries are evicted first"
    );
    assert_eq!(
        surface.model.global_notices.entries.last().and_then(|e| e.event_id),
        Some(u64::try_from(MAX_NOTICE_HISTORY_ENTRIES + 104).expect("fits u64"))
    );
}

#[tokio::test]
async fn ws_notice_inline_merge_audience_original_timestamps_and_late_join_on_testbackend() {
    // Spec: CLI-ACC-28 (2), CLI-API-07 inline local receipt order and focus-scoped audience.
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 110, 24);
    let root_scope = rcode_core::Scope::new_root(rcode_core::ConfigDocument::new());
    let root_id = root_scope.id();
    let w_scope = root_scope.fork();
    let v_scope = root_scope.fork();
    let w_id = w_scope.id();
    let v_id = v_scope.id();
    assert_ne!(w_id, root_id);
    assert_ne!(w_id, v_id);

    let a1 = SessionId::new("ws-notice-a1");
    let a2 = SessionId::new("ws-notice-a2");
    let b = SessionId::new("ws-notice-b");
    let u = SessionId::new("ws-notice-u");
    let s3 = SessionId::new("ws-notice-s3");
    let live = [w_id, v_id];

    surface.model.focus_session(Some(&a1));
    surface
        .sync_workspace_notices(&live, Some(w_id))
        .await
        .expect("syncs W association");
    surface
        .write(OutputKind::Content, "A1-ROW-1", false)
        .await
        .expect("writes A1 row 1");
    deliver(
        &mut surface,
        1,
        notice_delivery(
            root_id,
            w_id,
            11,
            OutputKind::Notice,
            "W-NOTICE-1",
            "cfg.set",
            ActivityStatus::Succeeded,
        ),
    )
    .await;

    // A2 receives its own session content after W-NOTICE-1 and before later notices.
    surface.model.focus_session(Some(&a2));
    surface
        .sync_workspace_notices(&live, Some(w_id))
        .await
        .expect("syncs A2 W association");
    surface
        .write(OutputKind::Content, "A2-OWN-MID", false)
        .await
        .expect("writes A2 own row");

    surface.model.focus_session(Some(&a1));
    surface
        .sync_workspace_notices(&live, Some(w_id))
        .await
        .expect("returns focus to A1");
    deliver(
        &mut surface,
        2,
        notice_delivery(
            root_id,
            root_id,
            12,
            OutputKind::Notice,
            "G-NOTICE-1",
            "config.reload",
            ActivityStatus::Succeeded,
        ),
    )
    .await;
    surface
        .write(OutputKind::Content, "A1-ROW-2", false)
        .await
        .expect("writes A1 row 2");
    deliver(
        &mut surface,
        3,
        notice_delivery(
            root_id,
            w_id,
            13,
            OutputKind::Notice,
            "W-NOTICE-2",
            "cfg.set",
            ActivityStatus::Succeeded,
        ),
    )
    .await;
    deliver(
        &mut surface,
        4,
        notice_delivery(
            root_id,
            v_id,
            14,
            OutputKind::Notice,
            "V-NOTICE-1",
            "cfg.set",
            ActivityStatus::Succeeded,
        ),
    )
    .await;

    // Move the clock far forward: retained notices must never re-stamp on switch/render.
    set_receipt_step(&mut surface, 99);
    let a1_lines_before = surface.model.lines.len();
    let a1_screen = draw_screen(&mut surface);
    let a1_order = [
        row_position(&a1_screen, "A1-ROW-1"),
        row_position(&a1_screen, "W-NOTICE-1"),
        row_position(&a1_screen, "G-NOTICE-1"),
        row_position(&a1_screen, "A1-ROW-2"),
        row_position(&a1_screen, "W-NOTICE-2"),
    ];
    assert!(a1_order.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(a1_screen.contains(&format!("{}[you · tui] W-NOTICE-1", hms_prefix(1))));
    assert!(a1_screen.contains(&format!("{}[you · tui] G-NOTICE-1", hms_prefix(2))));
    assert!(a1_screen.contains(&format!("{}[you · tui] W-NOTICE-2", hms_prefix(3))));
    assert!(!a1_screen.contains(&hms_prefix(99)));
    assert!(!a1_screen.contains("V-NOTICE-1"));
    assert!(!a1_screen.contains("A2-OWN-MID"));
    assert_eq!(surface.model.lines.len(), a1_lines_before);
    assert!(surface
        .model
        .lines
        .iter()
        .all(|line| !line.text.contains("NOTICE")));

    surface.model.focus_session(Some(&a2));
    surface
        .sync_workspace_notices(&live, Some(w_id))
        .await
        .expect("switches to A2");
    let a2_screen = draw_screen(&mut surface);
    let a2_order = [
        row_position(&a2_screen, "W-NOTICE-1"),
        row_position(&a2_screen, "A2-OWN-MID"),
        row_position(&a2_screen, "G-NOTICE-1"),
        row_position(&a2_screen, "W-NOTICE-2"),
    ];
    assert!(a2_order.windows(2).all(|pair| pair[0] < pair[1]));
    assert_eq!(row_count(&a2_screen, "W-NOTICE-1"), 1);
    assert!(a2_screen.contains(&format!("{}[you · tui] W-NOTICE-1", hms_prefix(1))));
    assert!(!a2_screen.contains("A1-ROW"));
    assert!(!a2_screen.contains("V-NOTICE-1"));

    // Late-join S3 in W immediately sees retained Global and W entries on first focus.
    surface.model.focus_session(Some(&s3));
    surface
        .sync_workspace_notices(&live, Some(w_id))
        .await
        .expect("syncs S3 W association");
    surface
        .write(OutputKind::Content, "S3-OWN-ROW", false)
        .await
        .expect("writes S3 own content");
    let s3_screen = draw_screen(&mut surface);
    assert!(row_position(&s3_screen, "W-NOTICE-1") < row_position(&s3_screen, "S3-OWN-ROW"));
    assert!(row_position(&s3_screen, "G-NOTICE-1") < row_position(&s3_screen, "S3-OWN-ROW"));
    assert!(s3_screen.contains(&format!("{}[you · tui] W-NOTICE-2", hms_prefix(3))));
    assert!(!s3_screen.contains("A1-ROW"));

    // B in workspace V sees Global plus V, never W.
    surface.model.focus_session(Some(&b));
    surface
        .sync_workspace_notices(&live, Some(v_id))
        .await
        .expect("syncs B V association");
    let b_screen = draw_screen(&mut surface);
    assert!(b_screen.contains("G-NOTICE-1"));
    assert!(b_screen.contains("V-NOTICE-1"));
    assert!(!b_screen.contains("W-NOTICE-1"));
    assert!(!b_screen.contains("W-NOTICE-2"));

    // Unbound U has no global fallback to any Workspace history; Global entries remain visible.
    surface.model.focus_session(Some(&u));
    surface
        .sync_workspace_notices(&live, None)
        .await
        .expect("syncs U unbound association");
    let u_screen = draw_screen(&mut surface);
    assert!(u_screen.contains("G-NOTICE-1"));
    assert!(!u_screen.contains("W-NOTICE-1"));
    assert!(!u_screen.contains("V-NOTICE-1"));
}

#[tokio::test]
async fn ws_notice_histories_survive_focus_close_delete_and_release_on_workspace_retirement() {
    // Spec: CLI-ACC-28 (3), CLI-API-07 survival and Workspace lifetime rules.
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 100, 18);
    let root = rcode_core::Scope::new_root(rcode_core::ConfigDocument::new());
    let root_id = root.id();
    let w_scope = root.fork();
    let w_id = w_scope.id();
    let w2_scope = root.fork();
    let w2_id = w2_scope.id();
    assert_ne!(w_id, w2_id);

    let a1 = SessionId::new("ws-life-a1");
    let a2 = SessionId::new("ws-life-a2");
    surface.model.focus_session(Some(&a1));
    surface
        .sync_workspace_notices(&[w_id], Some(w_id))
        .await
        .expect("binds W");
    deliver(
        &mut surface,
        1,
        notice_delivery(
            root_id,
            root_id,
            21,
            OutputKind::Notice,
            "KEEP-GLOBAL",
            "cfg.save",
            ActivityStatus::Succeeded,
        ),
    )
    .await;
    deliver(
        &mut surface,
        2,
        notice_delivery(
            root_id,
            w_id,
            22,
            OutputKind::Notice,
            "KEEP-WS",
            "cfg.save",
            ActivityStatus::Succeeded,
        ),
    )
    .await;

    // Delete receiving A1 while A2/W remains live: histories survive.
    surface
        .forget_session(&a1)
        .await
        .expect("deletes receiving A1");
    assert!(!surface.model.session_transcripts.contains_key(&a1.0));
    surface.model.focus_session(Some(&a2));
    surface
        .sync_workspace_notices(&[w_id], Some(w_id))
        .await
        .expect("focuses A2 in W");
    let after_delete = draw_screen(&mut surface);
    assert!(after_delete.contains("KEEP-GLOBAL"));
    assert!(after_delete.contains("KEEP-WS"));

    // Confirmed deletion of the currently focused session also leaves histories intact.
    surface
        .forget_session(&a2)
        .await
        .expect("deletes focused A2");
    assert_eq!(surface.model.global_notices.entries.len(), 1);
    assert_eq!(surface.model.workspace_notices[&w_id].entries.len(), 1);

    // Last live W lease releases and W_scope retires: W history is released; Global stays.
    surface
        .sync_workspace_notices(&[], None)
        .await
        .expect("releases retired W");
    assert!(!surface.model.workspace_notices.contains_key(&w_id));
    assert_eq!(surface.model.global_notices.entries.len(), 1);

    // A fresh Workspace Scope at the same canonical cwd W starts without old W entries.
    let a3 = SessionId::new("ws-life-a3");
    surface.model.focus_session(Some(&a3));
    surface
        .sync_workspace_notices(&[w2_id], Some(w2_id))
        .await
        .expect("binds fresh W2 scope");
    let fresh_w = draw_screen(&mut surface);
    assert!(fresh_w.contains("KEEP-GLOBAL"));
    assert!(!fresh_w.contains("KEEP-WS"));
}

#[tokio::test]
async fn ws_notice_reprojection_preserves_manual_anchor_and_stored_session_lengths() {
    // Spec: CLI-ACC-28 (4), CLI-API-07 stable anchors and non-mutating reprojection.
    let config = CliConfig::default();
    let (mut surface, _sender) = test_surface(&config, 90, 10);
    let root_id = scope_id();
    let w_id = scope_id();
    let a1 = SessionId::new("ws-anchor-a1");
    let a2 = SessionId::new("ws-anchor-a2");
    surface.model.focus_session(Some(&a1));
    surface
        .sync_workspace_notices(&[w_id], Some(w_id))
        .await
        .expect("binds W");
    for index in 0..8 {
        deliver(
            &mut surface,
            i64::try_from(index + 1).expect("step"),
            notice_delivery(
                root_id,
                w_id,
                u64::try_from(index + 500).expect("id"),
                OutputKind::Notice,
                &format!("EARLY-W-{index}"),
                "cfg.early",
                ActivityStatus::Succeeded,
            ),
        )
        .await;
    }
    let rows = (0..60)
        .map(|i| format!("ANCHOR-FILLER-{i:02}"))
        .collect::<Vec<_>>()
        .join("\n");
    surface
        .write(OutputKind::Content, &rows, false)
        .await
        .expect("writes long session transcript");
    deliver(
        &mut surface,
        40,
        notice_delivery(
            root_id,
            w_id,
            999,
            OutputKind::Notice,
            "ANCHOR-TARGET-NOTICE",
            "cfg.anchor",
            ActivityStatus::Succeeded,
        ),
    )
    .await;
    let tail = (0..30)
        .map(|i| format!("TAIL-FILLER-{i:02}"))
        .collect::<Vec<_>>()
        .join("\n");
    surface
        .write(OutputKind::Content, &tail, false)
        .await
        .expect("writes trailing rows");
    let _ = draw_screen(&mut surface);

    // Enter manual reading through a real scroll action from bottom-following.
    assert!(surface.model.scroll_transcript(ScrollMotion::PageUp));
    let transcript_reading::TranscriptReading::Manual(anchor) = surface.model.reading else {
        panic!("PageUp from FollowTail enters manual reading");
    };
    let visible_with_anchor = draw_screen(&mut surface);
    assert!(visible_with_anchor.contains("FILLER"));
    let session_len = surface.model.lines.len();

    // Hot hidden_notifications and merge_notifications reproject without losing the anchor.
    let mut hidden_cfg = config.clone();
    hidden_cfg.hidden_notifications = vec!["cfg.early".to_string()];
    surface
        .model
        .set_config(&hidden_cfg, &SharedFrontendTemplates::default(), false);
    let _ = draw_screen(&mut surface);
    assert_eq!(
        surface.model.reading,
        transcript_reading::TranscriptReading::Manual(anchor)
    );
    assert_eq!(surface.model.lines.len(), session_len);

    let mut folded_cfg = hidden_cfg.clone();
    folded_cfg.merge_notifications = !config.merge_notifications;
    surface
        .model
        .set_config(&folded_cfg, &SharedFrontendTemplates::default(), false);
    let _ = draw_screen(&mut surface);
    assert_eq!(
        surface.model.reading,
        transcript_reading::TranscriptReading::Manual(anchor)
    );

    // Focus switches retain this session's manual anchor and restore it on return.
    surface.model.focus_session(Some(&a2));
    let _ = draw_screen(&mut surface);
    surface.model.focus_session(Some(&a1));
    surface
        .sync_workspace_notices(&[w_id], Some(w_id))
        .await
        .expect("resyncs W on return");
    let returned = draw_screen(&mut surface);
    assert_eq!(
        surface.model.reading,
        transcript_reading::TranscriptReading::Manual(anchor)
    );
    assert!(returned.contains("FILLER"));
    assert_eq!(surface.model.lines.len(), session_len);
}

#[tokio::test]
async fn ws_notice_hidden_entries_stay_stored_and_fold_only_final_visible_regions() {
    // Spec: CLI-ACC-28 (5), CLI-API-07 fold final visible continuous notification regions.
    let mut config = CliConfig::default();
    config.merge_notifications = true;
    config.hidden_notifications = vec!["kind.hidden".to_string()];
    let (mut surface, _sender) = test_surface(&config, 100, 20);
    let root_id = scope_id();
    let w_id = scope_id();
    let session = SessionId::new("ws-fold-s1");
    surface.model.focus_session(Some(&session));

    deliver(
        &mut surface,
        1,
        notice_delivery(
            root_id,
            root_id,
            301,
            OutputKind::Notice,
            "SAME-FOLD",
            "kind.visible",
            ActivityStatus::Succeeded,
        ),
    )
    .await;
    deliver(
        &mut surface,
        2,
        notice_delivery(
            root_id,
            root_id,
            302,
            OutputKind::Notice,
            "HIDDEN-MID",
            "kind.hidden",
            ActivityStatus::Succeeded,
        ),
    )
    .await;
    deliver(
        &mut surface,
        3,
        notice_delivery(
            root_id,
            root_id,
            303,
            OutputKind::Notice,
            "SAME-FOLD",
            "kind.visible",
            ActivityStatus::Succeeded,
        ),
    )
    .await;
    // Unassociated W entry with identical body is outside the audience and never folded in.
    deliver(
        &mut surface,
        4,
        notice_delivery(
            root_id,
            w_id,
            304,
            OutputKind::Notice,
            "SAME-FOLD",
            "kind.visible",
            ActivityStatus::Succeeded,
        ),
    )
    .await;

    let filtered = draw_screen(&mut surface);
    assert!(filtered.contains(&format!("{}[you · tui] SAME-FOLD (2x)", hms_prefix(3))));
    assert_eq!(filtered.matches("(2x)").count(), 1);
    assert!(!filtered.contains("HIDDEN-MID"));
    assert_eq!(
        surface.model.global_notices.entries.len(),
        3,
        "hidden Global entries stay stored and are excluded before folding"
    );

    // Visible non-notification session content breaks the final visible region.
    surface
        .write(OutputKind::Content, "VISIBLE-REGION-BREAK", false)
        .await
        .expect("writes non-notification break");
    deliver(
        &mut surface,
        5,
        notice_delivery(
            root_id,
            root_id,
            305,
            OutputKind::Notice,
            "SAME-FOLD",
            "kind.visible",
            ActivityStatus::Succeeded,
        ),
    )
    .await;
    let split = draw_screen(&mut surface);
    assert_eq!(split.matches("(2x)").count(), 1);
    assert!(split.lines().any(|row| {
        row.contains(&format!("{}[you · tui] SAME-FOLD", hms_prefix(5)))
            && !row.contains("(2x)")
    }));
    assert!(row_position(&split, "SAME-FOLD (2x)") < row_position(&split, "VISIBLE-REGION-BREAK"));
    assert!(
        row_position(&split, "VISIBLE-REGION-BREAK")
            < row_position(&split, &format!("{}[you · tui] SAME-FOLD", hms_prefix(5)))
    );

    // Unhiding reprojects from retained histories without deleting stored entries.
    let mut unhidden = config.clone();
    unhidden.hidden_notifications.clear();
    surface
        .model
        .set_config(&unhidden, &SharedFrontendTemplates::default(), false);
    let restored = draw_screen(&mut surface);
    assert!(restored.contains("HIDDEN-MID"));
    assert_eq!(surface.model.global_notices.entries.len(), 4);
}
