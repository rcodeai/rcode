use crate::config::{
    canonical_data_root, resolve_history_file_value, resolve_local_state_dir_value, CliConfig,
    NotificationGrouping, ResolvedFrontendConfig, SharedFrontendTemplates, ToolResultMode,
    CLI_OWNER, SHARED_OWNER,
};
#[cfg(feature = "tui")]
use crate::config::{TuiKeybindings, TuiPromptConfig};
use rcode_config_contract::{
    ApplyTiming, ArraySyntax, BindingGraph, BindingRegistry, Candidate, ConfigPresentationPayload,
    DeclaredInputs, Disclosure, DisclosurePolicy, FactDeclaration, FactId, FactKey, FieldAbsent,
    FieldDeclaration, FieldKey, FieldNull, FieldPath, GuideSource, InputDeclaration, InputSyntax,
    ValueCompletion,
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
    status_template_from_raw, turn_status_keys, DataRoot, StatusValueKind,
    DEFAULT_BOTTOM_STATUS_TEMPLATE, DEFAULT_TOP_STATUS_TEMPLATE, DEFAULT_TURN_FOOTER_TEMPLATE,
};
use serde_json::Value;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock};

const NOTIFICATION_PATTERNS_SYNTAX: InputSyntax = InputSyntax::Array(&ArraySyntax {
    items: InputSyntax::SuggestedString {
        rule: "Non-empty notification kind or a prefix with one trailing wildcard",
        completion: ValueCompletion::NotificationKinds,
    },
    min_items: None,
    max_items: None,
    unique: false,
    rule: None,
});
const STATUS_TEMPLATE_ITEMS_SYNTAX: InputSyntax = InputSyntax::Array(&ArraySyntax {
    items: InputSyntax::SuggestedString {
        rule: "Status template segment; use {variable} placeholders",
        completion: ValueCompletion::StatusVariables,
    },
    min_items: None,
    max_items: None,
    unique: false,
    rule: None,
});
#[cfg(feature = "tui")]
const KEY_CHORD_SYNTAX: InputSyntax =
    InputSyntax::ConstrainedString("Supported non-empty key chord; bindings in the same priority tier must differ");
const FILE_PATH_SYNTAX: InputSyntax = InputSyntax::SuggestedString {
    rule: "Non-empty path; a leading home marker is expanded",
    completion: ValueCompletion::FilePaths,
};
const DIR_PATH_SYNTAX: InputSyntax = InputSyntax::SuggestedString {
    rule: "Non-empty path; a leading home marker is expanded",
    completion: ValueCompletion::DirectoryPaths,
};
const COLOR_SYNTAX: InputSyntax =
    InputSyntax::ConstrainedString("Supported named color or #RRGGBB");
#[cfg(feature = "tui")]
const TUI_PROMPT_ROWS_SYNTAX: InputSyntax = InputSyntax::Array(&ArraySyntax {
    items: InputSyntax::ConstrainedString(
        "Single-line row template without {input} and with at most one fill slot",
    ),
    min_items: None,
    max_items: None,
    unique: false,
    rule: None,
});
#[cfg(feature = "tui")]
const TUI_PROMPT_EDITOR_SYNTAX: InputSyntax = InputSyntax::ConstrainedString(
    "Single-line editor template with exactly one {input} slot",
);

pub(crate) const STATUS_BAR_GUIDE_EXAMPLE: [&str; 5] = [
    "{session}",
    "model {model}",
    "cache {cache_rate|percent}",
    "tokens {input_tokens|compact}",
    "{last_root_turn_completed_at_ms|yyyy-MM-dd HH:mm|UTC}",
];
pub(crate) const TURN_FOOTER_GUIDE_EXAMPLE: [&str; 3] = [
    "in {turn_uncached_input_tokens|compact}",
    "cached {turn_cache_read_input_tokens|grouped} ({turn_cache_rate|percent})",
    "took {turn_duration_ms|seconds.2} s at {turn_completed_at_ms|yyyy-MM-dd HH:mm:ss|UTC}",
];
pub(crate) const PROMPT_GUIDE_EXAMPLE: &str =
    "{bold}{rust}λ{reset} {{x}} {session} {x|compact} ";

const TEMPLATE_STYLES_GUIDE: &str = "Styles are `{bold}`, `{italic}`, `{dim}`, `{underline}`, `{rust}` (`#CE412B`), `{reset}`, and RGB tags written inside braces as `#RRGGBB` foreground or `bg:#RRGGBB` background with six ASCII hex digits (for example `{#CE412B}` or `{bg:#202020}`); `{{`/`}}` render literal braces, while an unmatched brace or empty `{}` stays literal. Substitution is single-pass and inert: inserted text is never reparsed, and control characters become spaces. Formats apply only to registered keys according to their declared kinds (Count, Duration, Ratio, Timestamp, Text); unknown expressions stay unavailable, and Text values ignore format directives, so do not append `|format` to text keys. Invalid or unsupported directives fall back to the raw value. The TUI formats client-side; stored templates and raw projections stay unchanged.";

fn build_prompt_guide() -> String {
    let mut guide = String::new();
    guide.push_str(
        r##"### Purpose and scope
`frontend.cli.prompt` is the single-line prompt used by Plain, TUI command echoes, and the TUI editor fallback. Changes are hot-reloadable and require no restart. It uses the shared style tags and doubled brace escapes without status substitutions; CR and LF are rejected.

### Rendering
TUI builds render style tags for the command echo prefix and editor fallback; the unconfigured default retains bold and an implicit `{rust}` foreground, while an explicitly configured prompt never receives that implicit tag. Plain strips style tags and decodes escaped braces, emitting the resulting text without styling. No status registry or interpolation applies: `{model}`, `{session}`, `{x|compact}`, `{ts:...}`, `{input}`, `{fill}`, and unknown expressions remain literal with braces.

### TUI prompt templates
In TUI builds, configure the independent `frontend.cli.tui_prompt` leaves (`header`, `footer`, `line`, `single`, `first`, `middle`, `last`) to render fixed rows and editor rows. When no editor template applies, the editor uses the formatted `prompt` as its fallback.

Both `prompt` and TUI prompt layout templates interpret the shared style tags and doubled brace escapes without status substitutions: `{bold}`, `{italic}`, `{dim}`, `{underline}`, `{rust}` (foreground `#CE412B`), `{reset}`, and RGB tags written inside braces as `#RRGGBB` foreground or `bg:#RRGGBB` background with six ASCII hex digits (for example `{#CE412B}` or `{bg:#202020}`); `{{` and `}}` render one literal brace; an unmatched brace or empty `{}` stays literal. Row templates forbid `{input}` and allow at most one `{fill}`/`{fill:c}`; editor templates require exactly one `{input}` and forbid fill. Follow `config://guides/frontend.cli.tui_prompt.header` and `config://guides/frontend.cli.tui_prompt.line` for the full grammar and resolution order.

Styles start independently on every row; style does not bleed into typed input or command text, and wrapped continuation lines align to the input column.

Synthetic example (illustrative, not a default): `prompt = ""##,
    );
    guide.push_str(PROMPT_GUIDE_EXAMPLE);
    guide.push_str("\"`.\n");
    guide
}
static PROMPT_GUIDE: LazyLock<String> = LazyLock::new(build_prompt_guide);

fn prompt_guide() -> &'static str {
    &PROMPT_GUIDE
}

const HISTORY_FILE_GUIDE: &str = r##"### Purpose
`frontend.cli.history_file` is an optional path to the CLI input-history file. Omitted or `null` disables file persistence; a present string must be non-empty or the candidate is rejected.

### Path expansion and reload
A leading `~` or `~/...` (and `~\...` on Windows) expands against the process home directory; `~user`, relative paths, and `..` are kept literal. The raw spelling stays in configuration snapshots and events while runtime I/O uses the resolved path. Changes are hot-reloadable with no restart requirement: a committed change of resolved path atomically saves eligible entries to the outgoing file, then loads the incoming file (a missing file loads as empty), replacing in-memory history rather than merging. A raw spelling change resolving to the same path is not a switch. Entries accepted while persistence is disabled remain process-local and are never merged into a later file.

An I/O failure emits a fixed, path-free notice, disables persistence, leaves the failed destination untouched, and never aborts the prompt; an explicit `/config reload` can retry the configured path. Shutdown saves eligible entries atomically.

Synthetic example (illustrative, not a default): `history_file = "~/history.txt"`.
"##;

const LOCAL_STATE_DIR_GUIDE: &str = r##"### Purpose
`frontend.cli.local_state_dir` is the directory holding frontend-local TUI state (`frontend-cli-state.json`, currently the last focused session). It is independent of session storage, is read and written only by the TUI (Plain ignores it), and must be a non-empty directory path. Omitted defaults to `<data_root>/local` under the canonical data root.

Explicit paths use the same leading `~` or `~/...` expansion as `history_file`; other spellings stay literal. Changes are hot-reloadable: a committed resolved-directory change reads and validates the new file before use, preserves unrelated keys, does not migrate keys from the old file, and does not change the live focus. Missing, malformed, or unreadable state never blocks startup, focus changes, or input.

Synthetic example (illustrative, not a default): `local_state_dir = "~/.local/state/rcode"`.
"##;

const DIVIDER_COLOR_GUIDE: &str = r##"### Values
`frontend.cli.divider_color` sets the foreground color of the one-row TUI divider immediately below the top status bar; the divider is hidden when `top_status_bar = []`.

Accepted values are the exact lowercase names `dark_gray`, `gray`, `black`, `white`, `red`, `green`, `yellow`, `blue`, `magenta`, `cyan`, and `rust` (`#CE412B`), or a `#RRGGBB` hex color with exactly six hexadecimal digits (hex digits may be upper or lower case). Any other value rejects startup and reload candidates. Changes are hot-reloadable and apply to subsequent TUI renders.

Synthetic example (illustrative, not a default): `divider_color = "#4F8FE6"`.
"##;

fn build_hidden_notifications_guide() -> String {
    let mut guide = String::from(
        r##"### Patterns
TUI-only list of patterns hiding matching global operation-message notices from the transcript. An empty array hides nothing. Each entry must be non-empty: either an exact, case-sensitive operation-message kind ID (for example `config.reload`) or a prefix followed by exactly one trailing `*` (`config.*`; bare `*` matches every kind). Embedded or repeated `*` and empty strings reject startup and reload candidates. Hidden messages remain retained, and subscription, producer delivery, Plain output, and daemon delivery are unchanged. Changes are hot-reloadable and immediately reproject retained TUI chat without deleting or re-emitting messages or moving the reading position.

### Canonical operation-message kinds
"##,
    );
    for kind in rcode_protocol::operation_message_kinds::ALL.iter().copied() {
        guide.push_str("- `");
        guide.push_str(kind);
        guide.push_str("`\n");
    }
    guide.push_str(
        "\nSynthetic example (illustrative, not a default): `hidden_notifications = [\"model.catalog.refresh\", \"config.*\"]`.\n",
    );
    guide
}
static HIDDEN_NOTIFICATIONS_GUIDE: LazyLock<String> = LazyLock::new(build_hidden_notifications_guide);

fn hidden_notifications_guide() -> &'static str {
    &HIDDEN_NOTIFICATIONS_GUIDE
}

const NOTIFICATION_VIEW_GUIDE: &str = r##"### Grouping
`frontend.cli.notification_grouping` is a TUI transcript spacing policy for adjacent notifications after `hidden_notifications` filtering. Each visible `operation.message` is a global notification; other notice and error blocks are normal notifications. `global` groups adjacent global notifications; `normal` groups adjacent normal notifications; `all` groups any adjacent notifications including mixed categories; `none` puts every notification in its own group. Ineligible content breaks a group. Group members have no blank line between them, with one blank at group boundaries and none synthetically before the first content. Any value other than `global`, `normal`, `all`, or `none` rejects the candidate.

### Repetition folding
`frontend.cli.merge_notifications` is a strict boolean (default `true`) that folds repeated visible operation notices within each notification region. TUI operation notices carry a gray local `HH:mm:ss ` receipt timestamp captured once on receipt. After visibility filtering and before spacing and wrapping, each maximal sequence of visible notifications forms one region; only visible non-notification content ends a region, while normal notices and errors neither change nor split it. When enabled, operation notices with identical rendered label, complete body, kind, and status appear once per region at the first occurrence's position with the last occurrence's receipt time; N > 1 appends a separate gray ` (Nx)` count span. Timestamps are excluded from equality. When disabled, each original notice keeps its own time.

Both changes are hot-reloadable and immediately reproject retained TUI chat while preserving reading position. Grouping changes only generated spacing; folding preserves label and body styles, source notices, and folded members' anchors independently of grouping, including `none`. Neither field alters filtering, the other's policy, timestamps, retention, overlay layout, Plain output, or daemon delivery.

Synthetic examples (illustrative, not defaults): `notification_grouping = "all"`, `merge_notifications = false`.
"##;

const TOOL_OUTPUT_GUIDE: &str = r##"### Scope and interaction
Master visibility switch for inline tool details. When `false`, TUI tool rows keep their headers and status but omit previews and final result bodies (including replay and child inspectors), and thinking previews remain governed by `show_thinking`; Plain subagent inspection also omits tool-call notices. Explicit inspection (for example `/tools` detail and result overlays) remains available, and tool execution, hooks, stored results, and events are unchanged.

`frontend.cli.tool_result_mode` chooses how much of a final result body is shown when this switch is enabled; `tool_result_mode = "hidden"` suppresses final result frames while keeping running previews. Changes are hot-reloadable and reproject retained transcript and child-inspector tool views.

Synthetic example (illustrative, not a default): `show_tool_output = false`.
"##;

const TOOL_RESULT_MODE_GUIDE: &str = r##"### Modes
TUI-only final tool-result body detail. `hidden` suppresses the final result frame (running previews are preserved); `brief` (default) keeps leading wrapped result rows within the provider's line hint (default 4 rows, including one visible omission marker when clipped); `full` shows all available rows. Borders and the header are not counted as result rows. Explicit `/tools` detail and running previews remain available, and `show_tool_output` remains the master visibility switch (when it is off, no final result body renders regardless of this mode). Short plain terminal summaries are unchanged.

### Local override and reload
The TUI-local `/toolresult [hidden|brief|full]` command selects a mode or cycles `hidden` → `brief` → `full` → `hidden` without writing configuration; an invalid argument leaves state unchanged. The temporary choice lasts until the next newer effective configuration version, then the effective configured value replaces it; it is never persisted. Changes are hot-reloadable and reproject retained results and open inspectors.

Synthetic example (illustrative, not a default): `tool_result_mode = "full"`.
"##;

const SHOW_THINKING_GUIDE: &str = r##"### Behavior
Controls display of retained provider thinking. When `false` (default), each TUI turn with retained thinking shows one literal hint, ``Thinking... (enter `/thinking` to show content)``, regardless of chunk or model-call count. When `true`, retained thinking expands using the transcript Markdown renderer in live output, replay, and child inspection (Plain child inspection prints thinking lines). Provider thinking remains retained and stored either way.

### Temporary override and reload
The TUI-local `/thinking [on|off]` command toggles the current display without writing configuration; no argument toggles. A temporary choice lasts until the next newer effective configuration version, which replaces it with the effective configured value even if the commit leaves `show_thinking` unchanged or reports an effective `Partial`. Rejected reloads, `Unchanged` or pending-only outcomes, and repeated observations of the same version do not reset it. Changes are hot-reloadable.

Synthetic example (illustrative, not a default): `show_thinking = true`.
"##;

#[cfg(feature = "tui")]
const TUI_PROMPT_ROW_GUIDE: &str = r##"### Fixed rows
`frontend.cli.tui_prompt.header` and `frontend.cli.tui_prompt.footer` are independent arrays of single-line row templates rendered as fixed rows outside the scrolling editor. Omitted arrays are empty. Each row starts with a fresh style and never bleeds into input or command text. Plain output and command echoes never use these rows.

### Row grammar
Rows use the shared status style tags and doubled brace escapes without status substitutions. A row forbids `{input}` and permits at most one unescaped `{fill}` (spaces) or `{fill:c}` (one printable character of display width one), repeating in place with the active style to consume remaining columns. An empty or multi-character `{fill:...}` payload, wide or control characters, a second slot, malformed layout tags, and embedded CR or LF reject startup and reload; escaped braces are literal. Changes are hot-reloadable, and reload reflows without changing the draft or cursor.

Synthetic example (illustrative, not a default): `header = ["{bold}{rust}rcode{reset}"]` and `footer = ["{dim}{fill:#4F8FE6}{reset}"]`.
"##;

#[cfg(feature = "tui")]
const TUI_PROMPT_EDITOR_GUIDE: &str = r##"### Editor templates
`frontend.cli.tui_prompt.line`, `single`, `first`, `middle`, and `last` are independent optional single-line editor templates; an omitted or `null` leaf is absent. Each template requires exactly one unescaped `{input}` slot and forbids `{fill}` or `{fill:c}`. Text before `{input}` is the prefix; text after it is a right-aligned suffix. The slot expands to the editable input area, and each row starts with a fresh style that never bleeds into input or command text.

### Resolution and reload
Resolution by visual row, including soft wraps, is `single` then `first` then `line` then the formatted `frontend.cli.prompt` fallback for one row; `first`, `line`, then fallback for the first row; `middle`, `line`, then indent for middle rows; and `last`, `middle`, `line`, then indent for the last row. Indentation aligns to the first input column. Malformed layout tags, missing or duplicate `{input}` slots, fill slots, and embedded CR or LF reject startup and reload. Changes are hot-reloadable, and reload reflows without changing the draft or cursor.

Synthetic example (illustrative, not a default): `single = "{bold}{rust}> {reset}{input}"` and `first = "{bold}{rust}> {reset}{input}"`.
"##;

#[cfg(feature = "tui")]
const KEYBINDING_GUIDE: &str = r##"### Key chords
A chord string is trimmed and split on `+`: zero or more modifiers `ctrl`/`control`, `alt`/`option`/`opt`, or `shift` before a final key token. Modifier and key names are case-insensitive. Supported keys are `enter`/`return`, `esc`/`escape`, `tab`, `backspace`, `delete`/`del`, `insert`/`ins`, `up`, `down`, `left`, `right`, `home`, `end`, `pageup`/`page-up`, `pagedown`/`page-down`, `space`, `f1` through `f12`, or a single character (ASCII letters normalize to lowercase, or uppercase when `shift` is present). Empty or unsupported chords are rejected; a rejected candidate leaves the active bindings unchanged.

### Priority and collisions
Bindings are TUI-only (the opt-in `tui` build feature) and hot-reloadable. `clear_input` is priority tier 1 and succeeds only when the draft input is non-empty. `cancel_turn`, `quit`, `submit`, `newline`, `pop_injection`, `next_session`, `scroll_up`, and `scroll_down` are tier 2. Higher tiers run first; if an action in a higher tier succeeds, matching lower-tier actions are skipped, while an unsuccessful `clear_input` (empty draft) leaves matching tier-2 actions to run. Actions in the same tier must have distinct chords after normalization (so `enter` and `return` collide); `clear_input` may share a chord with a tier-2 action. When `newline` is omitted or `null`, it defaults to `shift+enter` if the resolved `submit` is plain `enter`/`return` (no modifiers), otherwise `enter`; this is computed from the final `submit` value in the same candidate, including its default.

Synthetic example (illustrative, not a default): `[frontend.cli.keybindings]` with `submit = "ctrl+enter"`, `newline = "enter"`, and `clear_input = "ctrl+u"`.
"##;

/// Canonical footer value kind for one registered per-turn footer key.
pub(crate) fn turn_footer_value_kind(key: &str) -> Option<StatusValueKind> {
    if !turn_status_keys().iter().any(|candidate| *candidate == key) {
        return None;
    }
    Some(match key {
        "turn_cache_rate" => StatusValueKind::Ratio,
        "turn_duration_ms" | "turn_duration_seconds" => StatusValueKind::Duration,
        "turn_completed_at_ms" => StatusValueKind::Timestamp,
        _ => StatusValueKind::Count,
    })
}

fn footer_variable_guide(key: &str) -> &'static str {
    match key {
        "turn_input_tokens" => "paired input tokens for the selected turn interval or legacy execution.",
        "turn_uncached_input_tokens" => {
            "uncached input tokens for the selected turn interval or legacy execution."
        }
        "turn_output_tokens" => "output tokens for the selected turn interval or legacy execution.",
        "turn_cache_rate" => {
            "paired cache-read input tokens over paired input tokens for the selected turn interval or legacy execution; unpaired responses are excluded; unavailable if pairs are missing, paired input is zero, counts are invalid, or overflowed; measured zero with positive input is `0`."
        }
        "turn_cache_read_input_tokens" => {
            "cache-read input tokens for the selected turn interval or legacy execution."
        }
        "turn_cache_write_input_tokens" => {
            "cache-write input tokens for the selected turn interval or legacy execution."
        }
        "turn_total_tokens" => {
            "exact total tokens only when the selected record has an exact total; never a partial sum."
        }
        "turn_completed_at_ms" => "Unix milliseconds when the selected turn record completed.",
        "turn_duration_ms" => "elapsed milliseconds of the selected turn record, with `≥` at saturation.",
        "turn_duration_seconds" => {
            "the same elapsed milliseconds as `turn_duration_ms` (duration formats convert to seconds), with `≥` at saturation."
        }
        "turn_estimated_output_tokens_per_second" => {
            "estimated output tokens per second from paired successful-request output tokens and summed request durations in nanoseconds, rounded to the nearest tenth; available only with complete, non-overflowed, positive pairs; no unit and no format suffix."
        }
        _ => "per-turn metric value.",
    }
}

fn push_template_grammar(guide: &mut String, sample_key: &str) {
    guide.push_str("### Template grammar\nPlaceholders are `{");
    guide.push_str(sample_key);
    guide.push_str("}`, `{");
    guide.push_str(sample_key);
    guide.push_str("|format}`, or `{");
    guide.push_str(sample_key);
    guide.push_str("|format|zone}` (the zone component applies only to timestamps). ");
    guide.push_str(TEMPLATE_STYLES_GUIDE);
    guide.push_str("\n\n");
}

fn push_count_formats(guide: &mut String, sample_key: &str) {
    guide.push_str("### Count formats\nCounts default to raw base-10 with any `≥`. Directives: `{");
    guide.push_str(sample_key);
    guide.push_str("|raw}`, `{");
    guide.push_str(sample_key);
    guide.push_str("|grouped}` (comma groups), `{");
    guide.push_str(sample_key);
    guide.push_str("|compact}` (under 1000 unchanged; else K/M/B/T/P/E with one decimal digit, nearest rounding, ties up, with suffix carry; lower bounds truncate), and `{");
    guide.push_str(sample_key);
    guide.push_str("|hide_zero}` (suppresses only a zero value for that occurrence; the item hides if no other placeholder resolves).\n\n");
}

fn push_ratio_formats(guide: &mut String, sample_key: &str) {
    guide.push_str("### Ratio formats\nRatios default to the raw decimal fraction. Directives: `{");
    guide.push_str(sample_key);
    guide.push_str("|fixed.N}` (N decimal digits), `{");
    guide.push_str(sample_key);
    guide.push_str("|percent}` (= `percent.1`), and `{");
    guide.push_str(sample_key);
    guide.push_str("|percent.N}` (×100 with `%`); N is 0–6. Half-up rounding keeps trailing zeros; invalid directives or non-decimal values fall back raw. Measured zero prints `0.0%` with `percent`, distinct from unavailable.\n\n");
}

fn push_duration_formats(guide: &mut String, sample_key: &str) {
    guide.push_str("### Duration formats\nRaw values are milliseconds. Formats: default/`seconds` (three decimals), `seconds.0`–`seconds.3` (0–3 truncated fractional digits), `ms` and `raw` (raw milliseconds), `HH:mm:ss`, and `HH:mm:ss.SSS` (total hours); for example `{");
    guide.push_str(sample_key);
    guide.push_str("|seconds.2}`. `≥` is preserved; put units like ` s` in template text.\n\n");
}

fn push_timestamp_formats(guide: &mut String, sample_key: &str) {
    guide.push_str("### Timestamp formats\nRaw values are Unix milliseconds. Default renders `yyyy-MM-dd HH:mm:ss` in the local zone. A pattern uses `yyyy`, `MM`, `dd`, `HH`, `mm`, `ss`, `SSS`, and literal separators (`T` allowed; other ASCII letters rejected); an optional third component selects `local` (default), `UTC`, fixed `±HH:mm`, or an IANA zone name such as `Europe/Oslo`, using the offset at that instant. `{");
    guide.push_str(sample_key);
    guide.push_str("|raw}` keeps ms. Invalid or unsupported patterns, dates, zones, or out-of-range values fall back raw.\n\n");
}

fn push_text_format(guide: &mut String) {
    guide.push_str("### Text formats\nText values ignore format and zone suffixes and render as projected; unsupported formats fall back to raw.\n\n");
}

fn push_footer_variables(guide: &mut String, kind: StatusValueKind) {
    for key in turn_status_keys().iter().copied() {
        if turn_footer_value_kind(key) == Some(kind) {
            guide.push_str("- `");
            guide.push_str(key);
            guide.push_str("` — ");
            guide.push_str(footer_variable_guide(key));
            guide.push('\n');
        }
    }
    guide.push('\n');
}

fn toml_string_array(items: &[&str]) -> String {
    let mut rendered = String::from("[");
    for (index, item) in items.iter().enumerate() {
        if index > 0 {
            rendered.push_str(", ");
        }
        rendered.push('"');
        rendered.push_str(item);
        rendered.push('"');
    }
    rendered.push(']');
    rendered
}

fn build_bar_template_guide() -> String {
    let mut guide = String::new();
    guide.push_str("Public usage guide for `frontend.top_status_bar` and `frontend.status_bar`.\n\n");
    guide.push_str("`top_status_bar` renders the top bar and divider (both hide when empty); `status_bar` renders the bottom bar. Both are independent template arrays in `[frontend]`: omitted uses the Protocol default; a present `[]` hides that bar; a non-array or non-string item is rejected. Changes are hot and never require restart.\n\n");
    push_template_grammar(&mut guide, "session");
    guide.push_str("Items render separately and join with ` · `. An item with placeholders is hidden when none resolves to nonempty text; literal-only items stay, and `0` is a value. If a template directly wraps one unavailable registered placeholder in `(...)`, that pair and at most one preceding ASCII space are omitted; measured zero, unknown names, and parentheses around other text stay. Registered keys use their declared kinds for formatting; Count `hide_zero` suppresses only a zero occurrence for that item.\n\n");
    guide.push_str("Every bar key is registered by an extension; the appended public declaration index lists each currently registered key with its kind, demand, and description. Values use the focused session except global `config_version` and `live_session_count`. Summary keys need a focused session and committed summary, fetched on demand when a template names one; `live_session_count` queries independently on demand. Missing summaries, last-root records, child totals, or unreported dimensions are unavailable (empty), never zero; saturated counters show `≥<value>`; token dimensions are exact only with complete non-overflow coverage, else `≥<known_sum>`. Child-only keys use child-only totals, never subtraction. Plain output ignores these templates; the daemon reads the shared fields independently and returns raw templates/values.\n\n");

    guide.push_str("## Count format\n");
    push_count_formats(&mut guide, "input_tokens");
    guide.push_str("## Ratio format\n");
    push_ratio_formats(&mut guide, "cache_rate");
    guide.push_str("## Duration format\n");
    push_duration_formats(&mut guide, "last_root_turn_duration_ms");
    guide.push_str("## Timestamp format\n");
    push_timestamp_formats(&mut guide, "last_root_turn_completed_at_ms");
    guide.push_str("## Text format\n");
    push_text_format(&mut guide);

    guide.push_str("## Synthetic example (illustrative, not a default)\n`status_bar = ");
    guide.push_str(&toml_string_array(&STATUS_BAR_GUIDE_EXAMPLE));
    guide.push_str("`\n");
    guide
}

fn build_turn_footer_guide() -> String {
    let mut guide = String::new();
    guide.push_str("Public usage guide for `frontend.turn_footer`.\n\n");
    guide.push_str("`turn_footer` is an independent array of per-turn footer template strings in `[frontend]`. An omitted field uses its Protocol default; a present `[]` is valid and disables the footer. A present non-array or any non-string item is rejected. Changes are hot-reloadable and never require a restart.\n\n");
    push_template_grammar(&mut guide, "turn_output_tokens");
    guide.push_str("Items are evaluated independently and joined with ` · `. An item containing placeholders is hidden when none resolves to nonempty text; literal-only items are kept, and measured `0` is a value. Count `hide_zero` suppresses only a zero occurrence for that item. If a template directly wraps one unavailable registered placeholder in `(...)`, those parentheses and at most one immediately preceding ASCII space are omitted; measured zero, unknown names, and parentheses around other text are preserved. The TUI hides a footer with no known metric and shows a visible footer with one layout blank row before and after, wrapped across the viewport; unstyled footer text is muted blue-gray (ANSI 103) unless template styles override. Plain output does not render the footer.\n\n");
    guide.push_str("All values come from one exact per-turn metrics record for the selected response interval (or legacy whole-execution record), not from session summaries; missing records, mismatched reply or interval anchors, and unreported dimensions make only the affected placeholder empty. Token dimensions are exact only when every completed response reported them without overflow, otherwise a `≥` lower bound; measured zero is `0`. Retained footers, including parked sessions, reproject on hot changes.\n\n");

    guide.push_str("## Count variables\n");
    push_count_formats(&mut guide, "turn_output_tokens");
    push_footer_variables(&mut guide, StatusValueKind::Count);
    guide.push_str("## Ratio variables\n");
    push_ratio_formats(&mut guide, "turn_cache_rate");
    push_footer_variables(&mut guide, StatusValueKind::Ratio);
    guide.push_str("## Duration variables\n");
    push_duration_formats(&mut guide, "turn_duration_ms");
    push_footer_variables(&mut guide, StatusValueKind::Duration);
    guide.push_str("## Timestamp variables\n");
    push_timestamp_formats(&mut guide, "turn_completed_at_ms");
    push_footer_variables(&mut guide, StatusValueKind::Timestamp);
    guide.push_str("## Text variables\n");
    push_text_format(&mut guide);
    push_footer_variables(&mut guide, StatusValueKind::Text);

    guide.push_str("## Synthetic example (illustrative, not a default)\n`turn_footer = ");
    guide.push_str(&toml_string_array(&TURN_FOOTER_GUIDE_EXAMPLE));
    guide.push_str("`\n");
    guide
}

static BAR_TEMPLATE_GUIDE: LazyLock<String> = LazyLock::new(build_bar_template_guide);
static TURN_FOOTER_TEMPLATE_GUIDE: LazyLock<String> = LazyLock::new(build_turn_footer_guide);
const STATUS_VARIABLE_GUIDE_SOURCES: &[GuideSource] = &[GuideSource::StatusVariables];

fn bar_template_guide() -> &'static str {
    &BAR_TEMPLATE_GUIDE
}

fn turn_footer_template_guide() -> &'static str {
    &TURN_FOOTER_TEMPLATE_GUIDE
}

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
const FIELD_MERGE_NOTIFICATIONS: FieldKey =
    FieldKey::new("frontend.cli.merge_notifications");
const PATH_MERGE_NOTIFICATIONS: FieldPath =
    FieldPath::new(&["frontend", "cli", "merge_notifications"]);
const MERGE_NOTIFICATIONS_DEFAULT: FactKey<bool> =
    FactKey::new("frontend.cli.merge_notifications.default");
const MERGE_NOTIFICATIONS_FINAL: FactKey<bool> =
    FactKey::new("frontend.cli.merge_notifications.final");
const MERGE_NOTIFICATIONS_PRESENTATION: PresentationKey = PresentationKey::new(
    "frontend.cli.merge_notifications",
    PATH_MERGE_NOTIFICATIONS,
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

#[cfg(feature = "tui")]
macro_rules! tui_prompt_field {
    ($field:ident, $path:ident, $default:ident, $final:ident, $presentation:ident, $name:literal, $ty:ty) => {
        const $field: FieldKey = FieldKey::new(concat!("frontend.cli.tui_prompt.", $name));
        const $path: FieldPath = FieldPath::new(&["frontend", "cli", "tui_prompt", $name]);
        const $default: FactKey<$ty> = FactKey::new(concat!(
            "frontend.cli.tui_prompt.",
            $name,
            ".default"
        ));
        const $final: FactKey<$ty> = FactKey::new(concat!(
            "frontend.cli.tui_prompt.",
            $name,
            ".final"
        ));
        const $presentation: PresentationKey = PresentationKey::new(
            concat!("frontend.cli.tui_prompt.", $name),
            $path,
        );
    };
}

#[cfg(feature = "tui")]
tui_prompt_field!(
    FIELD_TUI_PROMPT_HEADER,
    PATH_TUI_PROMPT_HEADER,
    TUI_PROMPT_HEADER_DEFAULT,
    TUI_PROMPT_HEADER_FINAL,
    TUI_PROMPT_HEADER_PRESENTATION,
    "header",
    Vec<String>
);
#[cfg(feature = "tui")]
tui_prompt_field!(
    FIELD_TUI_PROMPT_FOOTER,
    PATH_TUI_PROMPT_FOOTER,
    TUI_PROMPT_FOOTER_DEFAULT,
    TUI_PROMPT_FOOTER_FINAL,
    TUI_PROMPT_FOOTER_PRESENTATION,
    "footer",
    Vec<String>
);
#[cfg(feature = "tui")]
tui_prompt_field!(
    FIELD_TUI_PROMPT_LINE,
    PATH_TUI_PROMPT_LINE,
    TUI_PROMPT_LINE_DEFAULT,
    TUI_PROMPT_LINE_FINAL,
    TUI_PROMPT_LINE_PRESENTATION,
    "line",
    Option<String>
);
#[cfg(feature = "tui")]
tui_prompt_field!(
    FIELD_TUI_PROMPT_SINGLE,
    PATH_TUI_PROMPT_SINGLE,
    TUI_PROMPT_SINGLE_DEFAULT,
    TUI_PROMPT_SINGLE_FINAL,
    TUI_PROMPT_SINGLE_PRESENTATION,
    "single",
    Option<String>
);
#[cfg(feature = "tui")]
tui_prompt_field!(
    FIELD_TUI_PROMPT_FIRST,
    PATH_TUI_PROMPT_FIRST,
    TUI_PROMPT_FIRST_DEFAULT,
    TUI_PROMPT_FIRST_FINAL,
    TUI_PROMPT_FIRST_PRESENTATION,
    "first",
    Option<String>
);
#[cfg(feature = "tui")]
tui_prompt_field!(
    FIELD_TUI_PROMPT_MIDDLE,
    PATH_TUI_PROMPT_MIDDLE,
    TUI_PROMPT_MIDDLE_DEFAULT,
    TUI_PROMPT_MIDDLE_FINAL,
    TUI_PROMPT_MIDDLE_PRESENTATION,
    "middle",
    Option<String>
);
#[cfg(feature = "tui")]
tui_prompt_field!(
    FIELD_TUI_PROMPT_LAST,
    PATH_TUI_PROMPT_LAST,
    TUI_PROMPT_LAST_DEFAULT,
    TUI_PROMPT_LAST_FINAL,
    TUI_PROMPT_LAST_PRESENTATION,
    "last",
    Option<String>
);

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
                #[cfg(feature = "tui")]
                tui_prompt: TuiPromptConfig {
                    header: (*cli.get(&TUI_PROMPT_HEADER_FINAL)?).clone(),
                    footer: (*cli.get(&TUI_PROMPT_FOOTER_FINAL)?).clone(),
                    line: (*cli.get(&TUI_PROMPT_LINE_FINAL)?).clone(),
                    single: (*cli.get(&TUI_PROMPT_SINGLE_FINAL)?).clone(),
                    first: (*cli.get(&TUI_PROMPT_FIRST_FINAL)?).clone(),
                    middle: (*cli.get(&TUI_PROMPT_MIDDLE_FINAL)?).clone(),
                    last: (*cli.get(&TUI_PROMPT_LAST_FINAL)?).clone(),
                },
                history_file: (*cli.get(&HISTORY_FILE_FINAL)?).clone(),
                local_state_dir: (*cli.get(&LOCAL_STATE_DIR_FINAL)?).clone(),
                enable_syntax_highlighting: *cli.get(&SYNTAX_HIGHLIGHTING_FINAL)?,
                enable_mouse_scroll: *cli.get(&MOUSE_SCROLL_FINAL)?,
                show_subagent_tree: *cli.get(&SUBAGENT_TREE_FINAL)?,
                hidden_notifications: (*cli.get(&HIDDEN_NOTIFICATIONS_FINAL)?).clone(),
                notification_grouping: *cli.get(&NOTIFICATION_GROUPING_FINAL)?,
                merge_notifications: *cli.get(&MERGE_NOTIFICATIONS_FINAL)?,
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
        declared_field(
            FIELD_MERGE_NOTIFICATIONS,
            PATH_MERGE_NOTIFICATIONS,
            MERGE_NOTIFICATIONS_DEFAULT.id(),
            MERGE_NOTIFICATIONS_FINAL.id(),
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
                FIELD_TUI_PROMPT_HEADER,
                PATH_TUI_PROMPT_HEADER,
                TUI_PROMPT_HEADER_DEFAULT.id(),
                TUI_PROMPT_HEADER_FINAL.id(),
                FieldNull::Reject,
                safe,
                ordinary,
            ),
            declared_field(
                FIELD_TUI_PROMPT_FOOTER,
                PATH_TUI_PROMPT_FOOTER,
                TUI_PROMPT_FOOTER_DEFAULT.id(),
                TUI_PROMPT_FOOTER_FINAL.id(),
                FieldNull::Reject,
                safe,
                ordinary,
            ),
            declared_field(
                FIELD_TUI_PROMPT_LINE,
                PATH_TUI_PROMPT_LINE,
                TUI_PROMPT_LINE_DEFAULT.id(),
                TUI_PROMPT_LINE_FINAL.id(),
                FieldNull::TreatAsAbsent,
                safe,
                ordinary,
            ),
            declared_field(
                FIELD_TUI_PROMPT_SINGLE,
                PATH_TUI_PROMPT_SINGLE,
                TUI_PROMPT_SINGLE_DEFAULT.id(),
                TUI_PROMPT_SINGLE_FINAL.id(),
                FieldNull::TreatAsAbsent,
                safe,
                ordinary,
            ),
            declared_field(
                FIELD_TUI_PROMPT_FIRST,
                PATH_TUI_PROMPT_FIRST,
                TUI_PROMPT_FIRST_DEFAULT.id(),
                TUI_PROMPT_FIRST_FINAL.id(),
                FieldNull::TreatAsAbsent,
                safe,
                ordinary,
            ),
            declared_field(
                FIELD_TUI_PROMPT_MIDDLE,
                PATH_TUI_PROMPT_MIDDLE,
                TUI_PROMPT_MIDDLE_DEFAULT.id(),
                TUI_PROMPT_MIDDLE_FINAL.id(),
                FieldNull::TreatAsAbsent,
                safe,
                ordinary,
            ),
            declared_field(
                FIELD_TUI_PROMPT_LAST,
                PATH_TUI_PROMPT_LAST,
                TUI_PROMPT_LAST_DEFAULT.id(),
                TUI_PROMPT_LAST_FINAL.id(),
                FieldNull::TreatAsAbsent,
                safe,
                ordinary,
            ),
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

#[cfg(feature = "tui")]
macro_rules! declare_tui_prompt_row_facts {
    ($default_fn:ident, $final_fn:ident, $default_key:ident, $field:ident, $path:literal, $member:ident) => {
        fn $default_fn(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<Vec<String>> {
            Ok(TuiPromptConfig::default().$member)
        }

        fn $final_fn(
            candidate: &Candidate<'_>,
            inputs: &DeclaredInputs<'_>,
        ) -> CoreResult<Vec<String>> {
            let default = inputs.get(&$default_key)?;
            with_raw_field(candidate, &$field, |raw, _| match raw {
                None => Ok((*default).clone()),
                Some(Value::Array(values)) => values
                    .iter()
                    .map(|value| {
                        value
                            .as_str()
                            .map(str::to_owned)
                            .ok_or_else(|| invalid_field($path))
                    })
                    .collect(),
                Some(_) => Err(invalid_field($path)),
            })
        }
    };
}

#[cfg(feature = "tui")]
macro_rules! declare_tui_prompt_editor_facts {
    ($default_fn:ident, $final_fn:ident, $default_key:ident, $field:ident, $path:literal, $member:ident) => {
        fn $default_fn(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<Option<String>> {
            Ok(TuiPromptConfig::default().$member)
        }

        fn $final_fn(
            candidate: &Candidate<'_>,
            inputs: &DeclaredInputs<'_>,
        ) -> CoreResult<Option<String>> {
            let default = inputs.get(&$default_key)?;
            with_raw_field(candidate, &$field, |raw, _| match raw {
                None | Some(Value::Null) => Ok((*default).clone()),
                Some(Value::String(value)) => Ok(Some(value.clone())),
                Some(_) => Err(invalid_field($path)),
            })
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
declare_bool_facts!(
    default_merge_notifications,
    final_merge_notifications,
    MERGE_NOTIFICATIONS_DEFAULT,
    FIELD_MERGE_NOTIFICATIONS,
    "frontend.cli.merge_notifications",
    CliConfig::default().merge_notifications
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

#[cfg(feature = "tui")]
declare_tui_prompt_row_facts!(
    default_tui_prompt_header,
    final_tui_prompt_header,
    TUI_PROMPT_HEADER_DEFAULT,
    FIELD_TUI_PROMPT_HEADER,
    "frontend.cli.tui_prompt.header",
    header
);
#[cfg(feature = "tui")]
declare_tui_prompt_row_facts!(
    default_tui_prompt_footer,
    final_tui_prompt_footer,
    TUI_PROMPT_FOOTER_DEFAULT,
    FIELD_TUI_PROMPT_FOOTER,
    "frontend.cli.tui_prompt.footer",
    footer
);
#[cfg(feature = "tui")]
declare_tui_prompt_editor_facts!(
    default_tui_prompt_line,
    final_tui_prompt_line,
    TUI_PROMPT_LINE_DEFAULT,
    FIELD_TUI_PROMPT_LINE,
    "frontend.cli.tui_prompt.line",
    line
);
#[cfg(feature = "tui")]
declare_tui_prompt_editor_facts!(
    default_tui_prompt_single,
    final_tui_prompt_single,
    TUI_PROMPT_SINGLE_DEFAULT,
    FIELD_TUI_PROMPT_SINGLE,
    "frontend.cli.tui_prompt.single",
    single
);
#[cfg(feature = "tui")]
declare_tui_prompt_editor_facts!(
    default_tui_prompt_first,
    final_tui_prompt_first,
    TUI_PROMPT_FIRST_DEFAULT,
    FIELD_TUI_PROMPT_FIRST,
    "frontend.cli.tui_prompt.first",
    first
);
#[cfg(feature = "tui")]
declare_tui_prompt_editor_facts!(
    default_tui_prompt_middle,
    final_tui_prompt_middle,
    TUI_PROMPT_MIDDLE_DEFAULT,
    FIELD_TUI_PROMPT_MIDDLE,
    "frontend.cli.tui_prompt.middle",
    middle
);
#[cfg(feature = "tui")]
declare_tui_prompt_editor_facts!(
    default_tui_prompt_last,
    final_tui_prompt_last,
    TUI_PROMPT_LAST_DEFAULT,
    FIELD_TUI_PROMPT_LAST,
    "frontend.cli.tui_prompt.last",
    last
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
    register_string_or_bool_pair!(
        owner,
        context,
        MERGE_NOTIFICATIONS_DEFAULT,
        MERGE_NOTIFICATIONS_FINAL,
        FIELD_MERGE_NOTIFICATIONS,
        default_merge_notifications,
        final_merge_notifications
    );

    #[cfg(feature = "tui")]
    {
        register_fact_pair!(
            owner,
            context,
            TUI_PROMPT_HEADER_DEFAULT,
            TUI_PROMPT_HEADER_FINAL,
            FIELD_TUI_PROMPT_HEADER,
            default_tui_prompt_header,
            final_tui_prompt_header
        );
        register_fact_pair!(
            owner,
            context,
            TUI_PROMPT_FOOTER_DEFAULT,
            TUI_PROMPT_FOOTER_FINAL,
            FIELD_TUI_PROMPT_FOOTER,
            default_tui_prompt_footer,
            final_tui_prompt_footer
        );
        register_fact_pair!(
            owner,
            context,
            TUI_PROMPT_LINE_DEFAULT,
            TUI_PROMPT_LINE_FINAL,
            FIELD_TUI_PROMPT_LINE,
            default_tui_prompt_line,
            final_tui_prompt_line
        );
        register_fact_pair!(
            owner,
            context,
            TUI_PROMPT_SINGLE_DEFAULT,
            TUI_PROMPT_SINGLE_FINAL,
            FIELD_TUI_PROMPT_SINGLE,
            default_tui_prompt_single,
            final_tui_prompt_single
        );
        register_fact_pair!(
            owner,
            context,
            TUI_PROMPT_FIRST_DEFAULT,
            TUI_PROMPT_FIRST_FINAL,
            FIELD_TUI_PROMPT_FIRST,
            default_tui_prompt_first,
            final_tui_prompt_first
        );
        register_fact_pair!(
            owner,
            context,
            TUI_PROMPT_MIDDLE_DEFAULT,
            TUI_PROMPT_MIDDLE_FINAL,
            FIELD_TUI_PROMPT_MIDDLE,
            default_tui_prompt_middle,
            final_tui_prompt_middle
        );
        register_fact_pair!(
            owner,
            context,
            TUI_PROMPT_LAST_DEFAULT,
            TUI_PROMPT_LAST_FINAL,
            FIELD_TUI_PROMPT_LAST,
            default_tui_prompt_last,
            final_tui_prompt_last
        );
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
    ($owner:ident, $key:ident, $description:literal, $syntax:expr, $default:ident, $final:ident, $field:ident, $guide:expr) => {
        $owner.register_presentation(
            PresentationDeclaration::new(
                $key,
                $description,
                [$default.id(), $final.id()],
                [$field],
            )
            .with_syntax($syntax)
            .with_guide($guide),
        )?;
    };
    ($owner:ident, $key:ident, $description:literal, $syntax:expr, $default:ident, $final:ident, $field:ident, $guide:expr, $sources:expr) => {
        $owner.register_presentation(
            PresentationDeclaration::new(
                $key,
                $description,
                [$default.id(), $final.id()],
                [$field],
            )
            .with_syntax($syntax)
            .with_guide($guide)
            .with_guide_sources($sources),
        )?;
    };
}

fn register_shared_presentations(owner: &OwnerRegistration) -> CoreResult<()> {
    register_presentation!(
        owner,
        TOP_STATUS_PRESENTATION,
        "configure TUI top status-bar template items",
        STATUS_TEMPLATE_ITEMS_SYNTAX,
        TOP_STATUS_DEFAULT,
        TOP_STATUS_FINAL,
        FIELD_TOP_STATUS,
        bar_template_guide(),
        STATUS_VARIABLE_GUIDE_SOURCES
    );
    register_presentation!(
        owner,
        STATUS_PRESENTATION,
        "configure TUI bottom status-bar template items",
        STATUS_TEMPLATE_ITEMS_SYNTAX,
        STATUS_DEFAULT,
        STATUS_FINAL,
        FIELD_STATUS,
        bar_template_guide(),
        STATUS_VARIABLE_GUIDE_SOURCES
    );
    register_presentation!(
        owner,
        TURN_FOOTER_PRESENTATION,
        "configure TUI per-turn reply footer template items",
        STATUS_TEMPLATE_ITEMS_SYNTAX,
        TURN_FOOTER_DEFAULT,
        TURN_FOOTER_FINAL,
        FIELD_TURN_FOOTER,
        turn_footer_template_guide()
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
        FIELD_HIDDEN_NOTIFICATIONS,
        hidden_notifications_guide()
    );
    register_presentation!(
        owner,
        NOTIFICATION_GROUPING_PRESENTATION,
        "group adjacent TUI notifications by global, normal, all, or none category",
        InputSyntax::Enum(&["global", "normal", "all", "none"]),
        NOTIFICATION_GROUPING_DEFAULT,
        NOTIFICATION_GROUPING_FINAL,
        FIELD_NOTIFICATION_GROUPING,
        NOTIFICATION_VIEW_GUIDE
    );
    register_presentation!(
        owner,
        MERGE_NOTIFICATIONS_PRESENTATION,
        "fold repeated visible TUI operation notifications within each region",
        InputSyntax::Bool,
        MERGE_NOTIFICATIONS_DEFAULT,
        MERGE_NOTIFICATIONS_FINAL,
        FIELD_MERGE_NOTIFICATIONS,
        NOTIFICATION_VIEW_GUIDE
    );
    register_presentation!(
        owner,
        PROMPT_PRESENTATION,
        "format the CLI input prompt",
        InputSyntax::String,
        PROMPT_DEFAULT,
        PROMPT_FINAL,
        FIELD_PROMPT,
        prompt_guide()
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
        FIELD_TOOL_OUTPUT,
        TOOL_OUTPUT_GUIDE
    );
    register_presentation!(
        owner,
        TOOL_RESULT_MODE_PRESENTATION,
        "choose how much tool result detail the TUI shows",
        InputSyntax::Enum(&["hidden", "brief", "full"]),
        TOOL_RESULT_MODE_DEFAULT,
        TOOL_RESULT_MODE_FINAL,
        FIELD_TOOL_RESULT_MODE,
        TOOL_RESULT_MODE_GUIDE
    );
    register_presentation!(
        owner,
        SHOW_THINKING_PRESENTATION,
        "display provider thinking text in the TUI",
        InputSyntax::Bool,
        SHOW_THINKING_DEFAULT,
        SHOW_THINKING_FINAL,
        FIELD_SHOW_THINKING,
        SHOW_THINKING_GUIDE
    );
    register_presentation!(
        owner,
        DIVIDER_COLOR_PRESENTATION,
        "set the TUI status-bar divider color",
        COLOR_SYNTAX,
        DIVIDER_COLOR_DEFAULT,
        DIVIDER_COLOR_FINAL,
        FIELD_DIVIDER_COLOR,
        DIVIDER_COLOR_GUIDE
    );
    register_presentation!(
        owner,
        HISTORY_FILE_PRESENTATION,
        "set the file used to persist CLI input history",
        FILE_PATH_SYNTAX,
        HISTORY_FILE_DEFAULT,
        HISTORY_FILE_FINAL,
        FIELD_HISTORY_FILE,
        HISTORY_FILE_GUIDE
    );
    register_presentation!(
        owner,
        LOCAL_STATE_DIR_PRESENTATION,
        "set the directory for frontend-local CLI state",
        DIR_PATH_SYNTAX,
        LOCAL_STATE_DIR_DEFAULT,
        LOCAL_STATE_DIR_FINAL,
        FIELD_LOCAL_STATE_DIR,
        LOCAL_STATE_DIR_GUIDE
    );
    #[cfg(feature = "tui")]
    {
        register_presentation!(
            owner,
            TUI_PROMPT_HEADER_PRESENTATION,
            "configure fixed TUI prompt header rows",
            TUI_PROMPT_ROWS_SYNTAX,
            TUI_PROMPT_HEADER_DEFAULT,
            TUI_PROMPT_HEADER_FINAL,
            FIELD_TUI_PROMPT_HEADER,
            TUI_PROMPT_ROW_GUIDE
        );
        register_presentation!(
            owner,
            TUI_PROMPT_FOOTER_PRESENTATION,
            "configure fixed TUI prompt footer rows",
            TUI_PROMPT_ROWS_SYNTAX,
            TUI_PROMPT_FOOTER_DEFAULT,
            TUI_PROMPT_FOOTER_FINAL,
            FIELD_TUI_PROMPT_FOOTER,
            TUI_PROMPT_ROW_GUIDE
        );
        register_presentation!(
            owner,
            TUI_PROMPT_LINE_PRESENTATION,
            "format every TUI prompt editor row",
            TUI_PROMPT_EDITOR_SYNTAX,
            TUI_PROMPT_LINE_DEFAULT,
            TUI_PROMPT_LINE_FINAL,
            FIELD_TUI_PROMPT_LINE,
            TUI_PROMPT_EDITOR_GUIDE
        );
        register_presentation!(
            owner,
            TUI_PROMPT_SINGLE_PRESENTATION,
            "format the single-row TUI prompt editor",
            TUI_PROMPT_EDITOR_SYNTAX,
            TUI_PROMPT_SINGLE_DEFAULT,
            TUI_PROMPT_SINGLE_FINAL,
            FIELD_TUI_PROMPT_SINGLE,
            TUI_PROMPT_EDITOR_GUIDE
        );
        register_presentation!(
            owner,
            TUI_PROMPT_FIRST_PRESENTATION,
            "format the first TUI prompt editor row",
            TUI_PROMPT_EDITOR_SYNTAX,
            TUI_PROMPT_FIRST_DEFAULT,
            TUI_PROMPT_FIRST_FINAL,
            FIELD_TUI_PROMPT_FIRST,
            TUI_PROMPT_EDITOR_GUIDE
        );
        register_presentation!(
            owner,
            TUI_PROMPT_MIDDLE_PRESENTATION,
            "format a middle TUI prompt editor row",
            TUI_PROMPT_EDITOR_SYNTAX,
            TUI_PROMPT_MIDDLE_DEFAULT,
            TUI_PROMPT_MIDDLE_FINAL,
            FIELD_TUI_PROMPT_MIDDLE,
            TUI_PROMPT_EDITOR_GUIDE
        );
        register_presentation!(
            owner,
            TUI_PROMPT_LAST_PRESENTATION,
            "format the last TUI prompt editor row",
            TUI_PROMPT_EDITOR_SYNTAX,
            TUI_PROMPT_LAST_DEFAULT,
            TUI_PROMPT_LAST_FINAL,
            FIELD_TUI_PROMPT_LAST,
            TUI_PROMPT_EDITOR_GUIDE
        );
        register_presentation!(
            owner,
            KEYBINDING_SUBMIT_PRESENTATION,
            "submit the current input",
            KEY_CHORD_SYNTAX,
            KEYBINDING_SUBMIT_DEFAULT,
            KEYBINDING_SUBMIT_FINAL,
            FIELD_KEYBINDING_SUBMIT,
            KEYBINDING_GUIDE
        );
        register_presentation!(
            owner,
            KEYBINDING_NEWLINE_PRESENTATION,
            "insert a newline in the prompt",
            KEY_CHORD_SYNTAX,
            KEYBINDING_NEWLINE_DEFAULT,
            KEYBINDING_NEWLINE_FINAL,
            FIELD_KEYBINDING_NEWLINE,
            KEYBINDING_GUIDE
        );
        register_presentation!(
            owner,
            KEYBINDING_CLEAR_INPUT_PRESENTATION,
            "clear a non-empty draft input",
            KEY_CHORD_SYNTAX,
            KEYBINDING_CLEAR_INPUT_DEFAULT,
            KEYBINDING_CLEAR_INPUT_FINAL,
            FIELD_KEYBINDING_CLEAR_INPUT,
            KEYBINDING_GUIDE
        );
        register_presentation!(
            owner,
            KEYBINDING_CANCEL_TURN_PRESENTATION,
            "cancel the focused session's active turn",
            KEY_CHORD_SYNTAX,
            KEYBINDING_CANCEL_TURN_DEFAULT,
            KEYBINDING_CANCEL_TURN_FINAL,
            FIELD_KEYBINDING_CANCEL_TURN,
            KEYBINDING_GUIDE
        );
        register_presentation!(
            owner,
            KEYBINDING_POP_INJECTION_PRESENTATION,
            "restore the latest pending user message into an empty draft",
            KEY_CHORD_SYNTAX,
            KEYBINDING_POP_INJECTION_DEFAULT,
            KEYBINDING_POP_INJECTION_FINAL,
            FIELD_KEYBINDING_POP_INJECTION,
            KEYBINDING_GUIDE
        );
        register_presentation!(
            owner,
            KEYBINDING_NEXT_SESSION_PRESENTATION,
            "focus the next session",
            KEY_CHORD_SYNTAX,
            KEYBINDING_NEXT_SESSION_DEFAULT,
            KEYBINDING_NEXT_SESSION_FINAL,
            FIELD_KEYBINDING_NEXT_SESSION,
            KEYBINDING_GUIDE
        );
        register_presentation!(
            owner,
            KEYBINDING_SCROLL_UP_PRESENTATION,
            "page the visible scrolling surface up",
            KEY_CHORD_SYNTAX,
            KEYBINDING_SCROLL_UP_DEFAULT,
            KEYBINDING_SCROLL_UP_FINAL,
            FIELD_KEYBINDING_SCROLL_UP,
            KEYBINDING_GUIDE
        );
        register_presentation!(
            owner,
            KEYBINDING_SCROLL_DOWN_PRESENTATION,
            "page the visible scrolling surface down",
            KEY_CHORD_SYNTAX,
            KEYBINDING_SCROLL_DOWN_DEFAULT,
            KEYBINDING_SCROLL_DOWN_FINAL,
            FIELD_KEYBINDING_SCROLL_DOWN,
            KEYBINDING_GUIDE
        );
        register_presentation!(
            owner,
            KEYBINDING_QUIT_PRESENTATION,
            "request a graceful TUI exit",
            KEY_CHORD_SYNTAX,
            KEYBINDING_QUIT_DEFAULT,
            KEYBINDING_QUIT_FINAL,
            FIELD_KEYBINDING_QUIT,
            KEYBINDING_GUIDE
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
#[cfg(feature = "tui")]
fn render_optional_string(value: &Option<String>) -> SafeDisplayValue {
    value
        .as_ref()
        .map(render_string)
        .unwrap_or_else(SafeDisplayValue::absent)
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
        combined = combined.union(source);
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
    } else if key == MERGE_NOTIFICATIONS_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &MERGE_NOTIFICATIONS_DEFAULT,
            &MERGE_NOTIFICATIONS_FINAL,
            PATH_MERGE_NOTIFICATIONS,
            render_bool,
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
        {
            present_tui_prompt(payload, owner, key)?;
            present_keybindings(payload, owner, key)?;
        }
    }
    Ok(())
}

#[cfg(feature = "tui")]
fn present_tui_prompt(
    payload: &mut ConfigPresentationPayload,
    owner: &OwnerRegistration,
    key: PresentationKey,
) -> CoreResult<()> {
    if key == TUI_PROMPT_HEADER_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &TUI_PROMPT_HEADER_DEFAULT,
            &TUI_PROMPT_HEADER_FINAL,
            PATH_TUI_PROMPT_HEADER,
            render_string_array,
        )?;
    } else if key == TUI_PROMPT_FOOTER_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &TUI_PROMPT_FOOTER_DEFAULT,
            &TUI_PROMPT_FOOTER_FINAL,
            PATH_TUI_PROMPT_FOOTER,
            render_string_array,
        )?;
    } else if key == TUI_PROMPT_LINE_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &TUI_PROMPT_LINE_DEFAULT,
            &TUI_PROMPT_LINE_FINAL,
            PATH_TUI_PROMPT_LINE,
            render_optional_string,
        )?;
    } else if key == TUI_PROMPT_SINGLE_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &TUI_PROMPT_SINGLE_DEFAULT,
            &TUI_PROMPT_SINGLE_FINAL,
            PATH_TUI_PROMPT_SINGLE,
            render_optional_string,
        )?;
    } else if key == TUI_PROMPT_FIRST_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &TUI_PROMPT_FIRST_DEFAULT,
            &TUI_PROMPT_FIRST_FINAL,
            PATH_TUI_PROMPT_FIRST,
            render_optional_string,
        )?;
    } else if key == TUI_PROMPT_MIDDLE_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &TUI_PROMPT_MIDDLE_DEFAULT,
            &TUI_PROMPT_MIDDLE_FINAL,
            PATH_TUI_PROMPT_MIDDLE,
            render_optional_string,
        )?;
    } else if key == TUI_PROMPT_LAST_PRESENTATION {
        register_presentation_row(
            payload,
            owner,
            key,
            &TUI_PROMPT_LAST_DEFAULT,
            &TUI_PROMPT_LAST_FINAL,
            PATH_TUI_PROMPT_LAST,
            render_optional_string,
        )?;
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
        assert_eq!(find("frontend.cli.history_file").syntax(), Some(FILE_PATH_SYNTAX));
        assert_eq!(find("frontend.cli.local_state_dir").syntax(), Some(DIR_PATH_SYNTAX));
        #[cfg(feature = "tui")]
        assert_eq!(find("frontend.cli.keybindings.submit").syntax(), Some(KEY_CHORD_SYNTAX));
        #[cfg(feature = "tui")]
        {
            assert_eq!(
                find("frontend.cli.tui_prompt.header").syntax(),
                Some(TUI_PROMPT_ROWS_SYNTAX)
            );
            assert_eq!(
                find("frontend.cli.tui_prompt.footer").syntax(),
                Some(TUI_PROMPT_ROWS_SYNTAX)
            );
            for key in [
                "frontend.cli.tui_prompt.line",
                "frontend.cli.tui_prompt.single",
                "frontend.cli.tui_prompt.first",
                "frontend.cli.tui_prompt.middle",
                "frontend.cli.tui_prompt.last",
            ] {
                assert_eq!(find(key).syntax(), Some(TUI_PROMPT_EDITOR_SYNTAX));
            }
        }
        #[cfg(not(feature = "tui"))]
        assert!(metadata.iter().all(|item| !item.key().name().starts_with("frontend.cli.keybindings.")));
        #[cfg(not(feature = "tui"))]
        assert!(metadata
            .iter()
            .all(|item| !item.key().name().starts_with("frontend.cli.tui_prompt.")));
    }

    #[test]
    fn frontend_presentations_declare_public_guides() {
        let scope = Scope::new_root(ConfigDocument::new());
        let bindings = CliBindings::register(&scope, &test_context()).expect("register CLI bindings");
        let graph = bindings.verify().expect("verify CLI bindings");
        let metadata: Vec<_> = graph.presentation_metadata_iter().collect();
        let find = |name: &str| metadata.iter().find(|item| item.key().name() == name).unwrap();

        for item in &metadata {
            if let Some(guide) = item.guide() {
                assert!(!guide.trim().is_empty());
                assert!(
                    guide.chars().count() <= 8_000,
                    "guide for {} exceeds 8000 scalars: {}",
                    item.key().name(),
                    guide.chars().count()
                );
                assert!(
                    !guide
                        .chars()
                        .any(|character| character.is_control()
                            && !matches!(character, '\n' | '\t')),
                    "guide for {} contains unsafe control characters",
                    item.key().name()
                );
            }
        }

        let top = find("frontend.top_status_bar").guide().expect("top bar guide");
        let bottom = find("frontend.status_bar").guide().expect("bottom bar guide");
        assert!(std::ptr::eq(top.as_ptr(), bottom.as_ptr()));
        assert_eq!(
            find("frontend.top_status_bar").guide_sources(),
            STATUS_VARIABLE_GUIDE_SOURCES
        );
        assert_eq!(
            find("frontend.status_bar").guide_sources(),
            STATUS_VARIABLE_GUIDE_SOURCES
        );
        assert!(top.contains("registered"));
        assert!(top.contains("hide_zero"));

        let footer = find("frontend.turn_footer").guide().expect("footer guide");
        assert!(!std::ptr::eq(footer.as_ptr(), top.as_ptr()));
        assert!(find("frontend.turn_footer").guide_sources().is_empty());
        for key in rcode_protocol::turn_status_keys().iter().copied() {
            assert!(rcode_protocol::turn_status_value_needs_metrics(key));
            assert!(footer.contains(&format!("`{key}`")), "footer guide documents {key}");
        }
        for token in rcode_protocol::scan_status_template(footer) {
            if let rcode_protocol::StatusTemplateToken::Placeholder(expression) = token {
                let base = expression
                    .split_once('|')
                    .map(|(base, _)| base)
                    .unwrap_or(expression);
                assert!(
                    rcode_protocol::turn_status_value_needs_metrics(base),
                    "footer guide placeholder {expression} is a valid turn key"
                );
            }
        }

        let hidden = find("frontend.cli.hidden_notifications")
            .guide()
            .expect("hidden notifications guide");
        for kind in rcode_protocol::operation_message_kinds::ALL.iter().copied() {
            assert!(
                hidden.contains(&format!("`{kind}`")),
                "hidden notifications guide documents {kind}"
            );
        }

        let prompt = find("frontend.cli.prompt").guide().expect("prompt guide");
        assert!(prompt.contains("remain literal"));
        assert!(prompt.contains("Plain strips"));
        assert!(prompt.contains("registry"));
        assert!(prompt.contains("{rust}"));
        assert!(prompt.contains("tui_prompt"));
        assert!(!std::ptr::eq(prompt.as_ptr(), top.as_ptr()));

        for key in [
            "frontend.cli.history_file",
            "frontend.cli.local_state_dir",
            "frontend.cli.divider_color",
            "frontend.cli.hidden_notifications",
            "frontend.cli.notification_grouping",
            "frontend.cli.merge_notifications",
            "frontend.cli.show_tool_output",
            "frontend.cli.tool_result_mode",
            "frontend.cli.show_thinking",
        ] {
            assert!(find(key).guide().is_some(), "{key} needs a guide");
        }
        let grouping_guide = find("frontend.cli.notification_grouping")
            .guide()
            .expect("grouping guide");
        let merge_guide = find("frontend.cli.merge_notifications")
            .guide()
            .expect("merge guide");
        assert_eq!(grouping_guide, merge_guide);
        for key in [
            "frontend.cli.enable_syntax_highlighting",
            "frontend.cli.enable_mouse_scroll",
            "frontend.cli.show_subagent_tree",
        ] {
            assert!(find(key).guide().is_none(), "{key} is a plain toggle");
        }
        #[cfg(feature = "tui")]
        for key in [
            "frontend.cli.keybindings.submit",
            "frontend.cli.keybindings.newline",
            "frontend.cli.keybindings.clear_input",
            "frontend.cli.keybindings.cancel_turn",
            "frontend.cli.keybindings.pop_injection",
            "frontend.cli.keybindings.next_session",
            "frontend.cli.keybindings.scroll_up",
            "frontend.cli.keybindings.scroll_down",
            "frontend.cli.keybindings.quit",
        ] {
            let guide = find(key).guide().expect("keybinding guide");
            assert_eq!(guide, KEYBINDING_GUIDE);
        }
        #[cfg(feature = "tui")]
        for key in [
            "frontend.cli.tui_prompt.header",
            "frontend.cli.tui_prompt.footer",
        ] {
            let guide = find(key).guide().expect("row prompt guide");
            assert_eq!(guide, TUI_PROMPT_ROW_GUIDE);
            assert!(guide.contains("Synthetic example"));
        }
        #[cfg(feature = "tui")]
        for key in [
            "frontend.cli.tui_prompt.line",
            "frontend.cli.tui_prompt.single",
            "frontend.cli.tui_prompt.first",
            "frontend.cli.tui_prompt.middle",
            "frontend.cli.tui_prompt.last",
        ] {
            let guide = find(key).guide().expect("editor prompt guide");
            assert_eq!(guide, TUI_PROMPT_EDITOR_GUIDE);
            assert!(guide.contains("Synthetic example"));
        }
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
        assert_eq!(metadata.syntax(), Some(NOTIFICATION_PATTERNS_SYNTAX));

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
        assert_eq!(metadata.syntax(), Some(STATUS_TEMPLATE_ITEMS_SYNTAX));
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
    async fn merge_notifications_binding_and_config_editor_projection_are_registered() {
        let owner_scope = Scope::new_root(ConfigDocument::new());
        let bindings = CliBindings::register(&owner_scope, &test_context())
            .expect("CLI bindings register");

        let defaults = bindings
            .resolve(owner_scope.config())
            .expect("default CLI config resolves");
        assert!(defaults.cli.merge_notifications);
        assert_eq!(
            defaults.cli.notification_grouping,
            NotificationGrouping::Global
        );

        let graph = bindings.verify().expect("owner graph verifies");
        let metadata = graph
            .presentation_metadata_iter()
            .find(|metadata| metadata.key() == &MERGE_NOTIFICATIONS_PRESENTATION)
            .expect("merge notifications presentation is registered")
            .clone();
        assert_eq!(
            metadata.key().path().segments(),
            PATH_MERGE_NOTIFICATIONS.segments()
        );
        assert_eq!(
            metadata.description(),
            "fold repeated visible TUI operation notifications within each region"
        );
        assert_eq!(metadata.syntax(), Some(InputSyntax::Bool));
        assert!(metadata.restart_paths().is_empty());
        let grouping_metadata = graph
            .presentation_metadata_iter()
            .find(|metadata| metadata.key() == &NOTIFICATION_GROUPING_PRESENTATION)
            .expect("notification grouping presentation is registered");
        let merge_guide = metadata.guide().expect("merge guide is registered");
        let grouping_guide = grouping_metadata.guide().expect("grouping guide is registered");
        assert_eq!(merge_guide, grouping_guide);

        let snapshot = scope_with_frontend(json!({
            "cli": { "merge_notifications": false }
        }))
        .config();
        let configured = bindings
            .resolve(Arc::clone(&snapshot))
            .expect("configured merge_notifications resolves");
        assert!(!configured.cli.merge_notifications);
        assert_eq!(
            configured.cli.notification_grouping,
            NotificationGrouping::Global,
            "merge_notifications changes independently of notification_grouping"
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
            .expect("merge notifications config projects safely");
        let row = rows
            .first()
            .expect("merge notifications row is projected");

        assert!(matches!(
            &row.default,
            Disclosure::Known(Some(value)) if value.as_str() == "true"
        ));
        assert!(matches!(
            &row.effective,
            Disclosure::Known(value) if value.as_str() == "false"
        ));
        assert!(matches!(
            &row.apply,
            Disclosure::Known(ApplyTiming::Immediate)
        ));
        assert!(matches!(&row.pending, Disclosure::Known(None)));
        assert!(matches!(&row.source, Disclosure::Known(source) if source.file));

        let invalid = scope_with_frontend(json!({
            "cli": { "merge_notifications": "true" }
        }))
        .config();
        assert!(bindings.resolve(invalid).is_err());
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
        assert_eq!(history_metadata.syntax(), Some(FILE_PATH_SYNTAX));
        assert_eq!(local_state_metadata.syntax(), Some(DIR_PATH_SYNTAX));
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

    #[cfg(feature = "tui")]
    #[test]
    fn tui_prompt_bindings_resolve_independent_defaults_and_overrides() {
        let owner_scope = Scope::new_root(ConfigDocument::new());
        let bindings = CliBindings::register(&owner_scope, &test_context())
            .expect("CLI bindings register");
        let defaults = bindings
            .resolve(owner_scope.config())
            .expect("default TUI prompt resolves");
        assert_eq!(defaults.cli.tui_prompt, TuiPromptConfig::default());

        let candidate = scope_with_frontend(json!({
            "cli": {
                "tui_prompt": {
                    "header": ["{bold}top{reset}"],
                    "line": "{bold}λ {input}{reset}",
                    "middle": null
                }
            }
        }));
        let snapshot = candidate.config();
        let resolved = bindings
            .resolve(Arc::clone(&snapshot))
            .expect("configured TUI prompt resolves");
        let parsed = crate::config::read_section(
            snapshot.raw_section("frontend"),
            &test_context(),
        )
        .expect("existing parser accepts candidate");
        assert_eq!(resolved, parsed);
        assert_eq!(resolved.cli.tui_prompt.header, vec!["{bold}top{reset}"]);
        assert!(resolved.cli.tui_prompt.footer.is_empty());
        assert_eq!(
            resolved.cli.tui_prompt.line.as_deref(),
            Some("{bold}λ {input}{reset}")
        );
        assert_eq!(resolved.cli.tui_prompt.single, None);
        assert_eq!(resolved.cli.tui_prompt.first, None);
        assert_eq!(resolved.cli.tui_prompt.middle, None);
        assert_eq!(resolved.cli.tui_prompt.last, None);

        let invalid = scope_with_frontend(json!({
            "cli": { "tui_prompt": { "header": "not rows" } }
        }))
        .config();
        assert!(bindings.resolve(invalid).is_err());
    }

}
