use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

fn canonical_temp(temp: &tempfile::TempDir) -> PathBuf {
    std::fs::canonicalize(temp.path()).expect("canonical tempdir")
}

fn put(path: &Path, body: &str) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("create parent");
    }
    std::fs::write(path, body).expect("write fixture");
}

fn cfg() -> InstructionSettings {
    InstructionSettings {
        enabled: true,
        filenames: vec!["AGENTS.md".to_string()],
        max_depth: 8,
        max_reference_depth: 4,
        max_chars: 32_768,
    }
}

fn expect_loaded(outcome: LoadOutcome) -> LoadedInstructions {
    match outcome {
        LoadOutcome::Loaded(loaded) => loaded,
        other => panic!("expected Loaded, got {other:?}"),
    }
}

fn diag_count(loaded: &LoadedInstructions, code: &str) -> usize {
    loaded
        .diagnostics
        .iter()
        .filter(|d| d.code == code)
        .map(|d| d.count)
        .sum()
}

#[tokio::test]
async fn w06_cwd_boundaries_and_isolation() {
    let temp = tempfile::tempdir().unwrap();
    let parent = canonical_temp(&temp);
    let root_a = parent.join("session_a");
    let root_b = parent.join("session_b");
    put(&root_a.join("AGENTS.md"), "SESSION A RULES");
    put(&root_b.join("AGENTS.md"), "SESSION B RULES");

    let foreign_chain = directory_chain(&root_a, &root_b, 8);
    assert!(foreign_chain.is_empty());

    let chains = vec![
        directory_chain(&root_a, &root_a, 8),
        vec![root_b.clone()],
    ];
    let auth = || LiveAuth { generation: 1, instructions: true, references: false };
    let loaded = expect_loaded(load(&root_a, &chains, &cfg(), &auth).await);
    assert!(loaded.text.contains("SESSION A RULES"));
    assert!(!loaded.text.contains("SESSION B RULES"));
}

#[tokio::test]
async fn w06_discovery_filename_depth_and_root_boundary() {
    let temp = tempfile::tempdir().unwrap();
    let outer = canonical_temp(&temp);
    let root = outer.join("session");
    put(&outer.join("AGENTS.md"), "ABOVE ROOT");
    put(&root.join("AGENTS.md"), "root base");
    put(&root.join("FIRST.md"), "root first");
    put(&root.join("a/AGENTS.md"), "d1 base");
    put(&root.join("a/FIRST.md"), "d1 first");
    put(&root.join("a/b/AGENTS.md"), "d2 pruned");

    let mut settings = cfg();
    settings.filenames = vec!["FIRST.md".to_string(), "AGENTS.md".to_string()];
    settings.max_depth = 1;

    let chain = directory_chain(&root, &root.join("a/b"), settings.max_depth);
    assert_eq!(chain, vec![root.clone(), root.join("a")]);
    assert!(directory_chain(&root, &outer, settings.max_depth).is_empty());

    let auth = || LiveAuth { generation: 1, instructions: true, references: false };
    let loaded = expect_loaded(load(&root, &[chain], &settings, &auth).await);
    let expected = [
        "--- FIRST.md ---\nroot first",
        "--- AGENTS.md ---\nroot base",
        "--- a/FIRST.md ---\nd1 first",
        "--- a/AGENTS.md ---\nd1 base",
    ]
    .join("\n\n");
    assert_eq!(loaded.text, expected);
    assert!(loaded.diagnostics.is_empty());
}

#[tokio::test]
async fn w06_reference_session_cwd_base_and_escape_ignored() {
    let temp = tempfile::tempdir().unwrap();
    let parent = canonical_temp(&temp);
    let root = parent.join("ws");
    put(&parent.join("escape.md"), "OUTSIDE ESCAPE SECRET");
    let outside_file = parent.join("outside_target.md");
    put(&outside_file, "OUTSIDE TARGET SECRET");

    put(&root.join("shared.md"), "ROOT SHARED");
    put(&root.join("sub/shared.md"), "NESTED WRONG BASE");
    put(
        &root.join("sub/AGENTS.md"),
        "@shared.md\n@/abs/path\n@../escape.md\n@https://example.com\n@$HOME/x\n@!cmd\n@*glob*\n@\n@link_out\n",
    );
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside_file, root.join("link_out")).unwrap();

    let chains = vec![directory_chain(&root, &root.join("sub"), 8)];
    let auth = || LiveAuth { generation: 3, instructions: true, references: true };
    let loaded = expect_loaded(load(&root, &chains, &cfg(), &auth).await);
    assert!(loaded.text.contains("ROOT SHARED"));
    assert!(!loaded.text.contains("NESTED WRONG BASE"));
    assert!(!loaded.text.contains("OUTSIDE TARGET SECRET"));
    assert_eq!(diag_count(&loaded, CODE_INVALID_REFERENCE), 7);
    #[cfg(unix)]
    {
        assert_eq!(diag_count(&loaded, CODE_OUTSIDE), 1);
        let outside_str = outside_file.to_string_lossy().into_owned();
        assert!(!loaded.text.contains(&outside_str));
        for d in &loaded.diagnostics {
            assert!(!d.label.contains(&outside_str));
        }
    }
}

#[tokio::test]
async fn w06_reference_grammar_fences_indent_and_quotes() {
    let temp = tempfile::tempdir().unwrap();
    let root = canonical_temp(&temp);
    put(&root.join("space name.md"), "SPACE FILE OK");
    put(&root.join("a b.md"), "A B FILE OK");
    put(&root.join("indented.md"), "INDENTED IGNORED");
    put(&root.join("other.md"), "PROSE IGNORED");
    put(&root.join("inside_fence.md"), "BACKTICK FENCE IGNORED");
    put(&root.join("still_fenced.md"), "SHORT CLOSE IGNORED");
    put(&root.join("tilde.md"), "TILDE FENCE IGNORED");
    put(&root.join("q\"u.md"), "QUOTED ESCAPE OK");

    let body = concat!(
        "   @\"space name.md\"\n",
        "    @indented.md\n",
        "See @other.md for prose\n",
        "````rust\n",
        "@inside_fence.md\n",
        "```\n",
        "@still_fenced.md\n",
        "````   \n",
        "~~~\n",
        "@tilde.md\n",
        "~~~\n",
        "@\"q\\\"u.md\"\n",
        "@\"a b.md\"\n",
        "@\"unclosed\n",
        "@\"a b.md\" junk\n",
    );
    put(&root.join("AGENTS.md"), body);
    let chain = directory_chain(&root, &root, 8);
    let auth = || LiveAuth { generation: 1, instructions: true, references: true };
    let loaded = expect_loaded(load(&root, &[chain], &cfg(), &auth).await);
    for expected in ["SPACE FILE OK", "QUOTED ESCAPE OK", "A B FILE OK"] {
        assert!(loaded.text.contains(expected), "missing {expected}");
    }
    for forbidden in [
        "INDENTED IGNORED",
        "PROSE IGNORED",
        "BACKTICK FENCE IGNORED",
        "SHORT CLOSE IGNORED",
        "TILDE FENCE IGNORED",
    ] {
        assert!(!loaded.text.contains(forbidden), "unexpected {forbidden}");
    }
    assert_eq!(diag_count(&loaded, CODE_INVALID_REFERENCE), 2);
}

#[tokio::test]
async fn w06_reference_grants_depth_cycle_and_dedup() {
    let temp = tempfile::tempdir().unwrap();
    let root = canonical_temp(&temp);
    put(
        &root.join("AGENTS.md"),
        "BASE\n@AGENTS.md\n@b.md\n@b.md\n@missing.md\n@missing.md\n",
    );
    put(&root.join("b.md"), "B FILE\n@deep.md\n");
    put(&root.join("deep.md"), "DEEP CONTENT MUST NOT OPEN");

    let chain = directory_chain(&root, &root, 8);
    let no_r = || LiveAuth { generation: 1, instructions: true, references: false };
    let no_ref = expect_loaded(load(&root, &[chain.clone()], &cfg(), &no_r).await);
    assert!(no_ref.text.contains("BASE"));
    assert!(!no_ref.text.contains("B FILE"));
    assert!(no_ref.diagnostics.is_empty());

    let mut settings = cfg();
    settings.max_reference_depth = 1;
    let with_r = || LiveAuth { generation: 1, instructions: true, references: true };
    let loaded = expect_loaded(load(&root, &[chain], &settings, &with_r).await);
    assert!(loaded.text.contains("B FILE"));
    assert_eq!(loaded.text.matches("B FILE").count(), 1);
    assert!(!loaded.text.contains("DEEP CONTENT MUST NOT OPEN"));
    assert_eq!(diag_count(&loaded, CODE_CYCLE), 1);
    assert_eq!(diag_count(&loaded, CODE_DEPTH), 1);
    assert_eq!(diag_count(&loaded, CODE_MISSING), 2);
    assert_eq!(
        loaded.diagnostics.iter().filter(|d| d.code == CODE_MISSING).count(),
        1
    );
    let base_only = loaded.render_with_refs(false).unwrap();
    assert!(base_only.contains("BASE"));
    assert!(!base_only.contains("B FILE"));
}

#[tokio::test]
async fn w06_revocation_and_generation_cutoff_during_io() {
    let temp = tempfile::tempdir().unwrap();
    let root = canonical_temp(&temp);
    for idx in 0..6 {
        put(&root.join(format!("F{idx}.md")), "secret instruction body");
    }
    let chain = directory_chain(&root, &root, 8);
    let mut settings = cfg();
    settings.filenames = (0..6).map(|i| format!("F{i}.md")).collect();

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_clone = calls.clone();
    let deny = move || {
        calls_clone.fetch_add(1, Ordering::SeqCst);
        LiveAuth { generation: 1, instructions: false, references: false }
    };
    assert_eq!(
        load(&root, &[chain.clone()], &settings, &deny).await,
        LoadOutcome::Unauthorized
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let state = Arc::new(Mutex::new(0usize));
    let state_revoke = state.clone();
    let revoke_mid = move || {
        let mut n = state_revoke.lock().unwrap();
        *n += 1;
        let instructions = *n < 7;
        LiveAuth { generation: 5, instructions, references: true }
    };
    assert_eq!(
        load(&root, &[chain.clone()], &settings, &revoke_mid).await,
        LoadOutcome::Unauthorized
    );

    let count_gen = Arc::new(AtomicUsize::new(0));
    let count_gen_c = count_gen.clone();
    let gen_bump = move || {
        let n = count_gen_c.fetch_add(1, Ordering::SeqCst);
        LiveAuth {
            generation: if n < 6 { 10 } else { 11 },
            instructions: true,
            references: true,
        }
    };
    assert_eq!(
        load(&root, &[chain], &settings, &gen_bump).await,
        LoadOutcome::Stale
    );
}

#[tokio::test]
async fn w06_budget_utf8_bom_and_shared_greedy_packing() {
    let temp = tempfile::tempdir().unwrap();
    let root = canonical_temp(&temp);
    put(&root.join("bom.md"), "\u{feff}BOM BODY");
    std::fs::write(root.join("bad.bin"), [0xff, 0xfe]).unwrap();
    let base_body = "@long.md\n@small.md\n@bom.md\n@huge.md\n@bad.bin\n";
    let long_body = "L".repeat(200);
    put(&root.join("AGENTS.md"), base_body);
    put(&root.join("long.md"), &long_body);
    put(&root.join("small.md"), "S");
    put(&root.join("huge.md"), &"H".repeat(5_000));

    let mut settings = cfg();
    settings.max_chars = format!("--- long.md ---\n{long_body}").chars().count();
    let base_seg = format!("--- AGENTS.md ---\n{base_body}");
    let small_seg = "--- small.md ---\nS";

    let auth = || LiveAuth { generation: 1, instructions: true, references: true };
    let loaded = expect_loaded(load(&root, &[directory_chain(&root, &root, 8)], &settings, &auth).await);
    let text = loaded.render_with_refs(true).unwrap();
    assert!(text.starts_with(&format!("{base_seg}\n\n{small_seg}")), "unexpected text: {text}");
    assert!(!text.contains(&long_body), "oversized budget segment must be skipped");
    assert_eq!(diag_count(&loaded, CODE_BUDGET), 1, "huge file omitted on bounded read");
    assert_eq!(diag_count(&loaded, CODE_INVALID_UTF8), 1);
    assert!(!text.contains('\u{feff}'));

    let base_only = loaded.render_with_refs(false).unwrap();
    assert!(base_only.starts_with(&base_seg));
}
