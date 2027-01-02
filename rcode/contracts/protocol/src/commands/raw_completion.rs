use super::*;
use super::super::{CommandRawRootKey, RawMapKeyCompletion};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind { OpenArray, CloseArray, OpenTable, CloseTable, Comma, Equal, Atom, Quoted(char, bool) }
#[derive(Clone, Copy)]
struct Token { kind: Kind, start: usize, end: usize, depth: usize }

fn tokens(text: &str) -> Option<Vec<Token>> {
    let mut out = Vec::new();
    let mut stack = Vec::new();
    let mut i = 0;
    while i < text.len() {
        let c = text[i..].chars().next()?;
        if c.is_whitespace() { i += c.len_utf8(); continue; }
        let start = i;
        let depth = stack.len();
        let kind = match c {
            '[' | '{' => { stack.push(c); i += 1; if c == '[' { Kind::OpenArray } else { Kind::OpenTable } }
            ']' | '}' => { if stack.pop()? != if c == ']' { '[' } else { '{' } { return None; } i += 1; if c == ']' { Kind::CloseArray } else { Kind::CloseTable } }
            ',' => { i += 1; Kind::Comma }
            '=' => { i += 1; Kind::Equal }
            '"' | '\'' => {
                i += 1;
                let mut closed = false;
                while i < text.len() {
                    let ch = text[i..].chars().next()?;
                    i += ch.len_utf8();
                    if ch == c { closed = true; break; }
                    if c == '"' && ch == '\\' && i < text.len() { i += text[i..].chars().next()?.len_utf8(); }
                }
                Kind::Quoted(c, closed)
            }
            _ => {
                while i < text.len() {
                    let ch = text[i..].chars().next()?;
                    if ch.is_whitespace() || matches!(ch, '[' | ']' | '{' | '}' | ',' | '=' | '"' | '\'') { break; }
                    i += ch.len_utf8();
                }
                if i == start { return None; }
                Kind::Atom
            }
        };
        out.push(Token { kind, start, end: i, depth });
    }
    Some(out)
}

fn key_value(text: &str, token: Token) -> Option<String> {
    match token.kind {
        Kind::Atom => Some(text[token.start..token.end].to_string()),
        Kind::Quoted(q, true) => {
            let s = &text[token.start + 1..token.end - 1];
            if q == '"' { decode_toml_basic_prefix(s) } else { Some(s.to_string()) }
        }
        _ => None,
    }
}

// Parse key segments separately from value atoms: a bare dot is structural,
// while a dot inside a quoted key is part of that single key.
fn key_segments(text: &str, start: usize, end: usize) -> Option<Vec<Token>> {
    let mut result = Vec::new();
    let mut i = start;
    let mut need_key = true;
    while i < end {
        let c = text[i..end].chars().next()?;
        if c.is_whitespace() { i += c.len_utf8(); continue; }
        if !need_key {
            if c != '.' { return None; }
            i += 1;
            need_key = true;
            continue;
        }
        let begin = i;
        let kind = if c == '"' || c == '\'' {
            i += 1;
            let mut closed = false;
            while i < end {
                let ch = text[i..end].chars().next()?;
                i += ch.len_utf8();
                if ch == c { closed = true; break; }
                if c == '"' && ch == '\\' && i < end { i += text[i..end].chars().next()?.len_utf8(); }
            }
            Kind::Quoted(c, closed)
        } else {
            while i < end && text.as_bytes()[i].is_ascii_alphanumeric()
                || i < end && matches!(text.as_bytes()[i], b'_' | b'-')
            { i += 1; }
            if i == begin { return None; }
            Kind::Atom
        };
        result.push(Token { kind, start: begin, end: i, depth: 0 });
        need_key = false;
    }
    if need_key && !result.is_empty() {
        result.push(Token { kind: Kind::Atom, start: end, end, depth: 0 });
    }
    Some(result)
}

fn key_child<'a>(syntax: &'a RawSyntax, key: &str) -> Option<&'a RawSyntax> {
    match syntax {
        RawSyntax::Object(object) => Some(&object.fields.iter().find(|field| field.name == key)?.syntax),
        RawSyntax::Map(map) => Some(map.value.as_ref()),
        _ => None,
    }
}
fn encoded_key(key: &str) -> Option<String> {
    if !key.is_empty() && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-') { Some(key.to_string()) } else { quote_toml_choice(key) }
}
fn suggestion(insert_text: String, label: String, description: &str, cursor_offset: Option<usize>) -> RawSuggestion {
    RawSuggestion { insert_text, label, description: description.to_string(), cursor_offset }
}
fn pair(value: &str, description: &str, out: &mut Vec<RawSuggestion>) {
    out.push(suggestion(value.to_string(), value.to_string(), description, Some(1)));
}
fn empty(syntax: &RawSyntax, out: &mut Vec<RawSuggestion>) {
    match syntax {
        RawSyntax::Bool => push_bool_suggestions("", out),
        RawSyntax::String | RawSyntax::ConstrainedString(_) => push_string_pair_suggestions(out),
        RawSyntax::DynamicString { values, .. } => {
            if values.is_empty() {
                push_string_pair_suggestions(out);
            } else {
                push_quoted_dynamic_suggestions(values, "", out);
            }
        }
        RawSyntax::Enum(c) => push_quoted_enum_suggestions(c, "", out),
        RawSyntax::BoolArray | RawSyntax::StringArray | RawSyntax::EnumArray(_) | RawSyntax::Array(_) => pair("[]", "Empty array", out),
        RawSyntax::Object(_) | RawSyntax::Map(_) => pair("{}", "Empty inline table", out),
        RawSyntax::OneOf(one) => for s in &one.alternatives { empty(s, out); },
        RawSyntax::Integer(_) | RawSyntax::Float(_) => {}
    }
}

fn key_suggestions(text: &str, cursor: usize, segment: &[Token], names: &[&str], manual: bool, has_equal: bool, out: &mut Vec<RawSuggestion>) -> Option<Range<usize>> {
    let key = segment.iter().find(|t| matches!(t.kind, Kind::Atom | Kind::Quoted(..)));
    let (range, prefix, quote, closed) = if let Some(t) = key {
        if cursor < t.start || cursor > t.end { return None; }
        match t.kind {
            Kind::Atom => (t.start..t.end, text[t.start..cursor].to_string(), None, false),
            Kind::Quoted(q, closed) => {
                if cursor <= t.start { return None; }
                let end = if closed { t.end - 1 } else { t.end };
                let raw = text.get(t.start + 1..cursor.min(end))?;
                (t.start + 1..end, if q == '"' { decode_toml_basic_prefix(raw)? } else { raw.to_string() }, Some(q), closed)
            }
            _ => return None,
        }
    } else { (cursor..cursor, String::new(), None, false) };
    if manual && key.is_none() { pair("\"\"", "Quoted map key", out); }
    for name in names {
        if !raw_choice_display_safe(name) || !name.starts_with(&prefix) { continue; }
        let insert = match quote {
            Some('"') => encode_toml_basic_string_content(name),
            Some('\'') => encode_toml_single_quoted_content(name),
            Some(_) => None,
            None => encoded_key(name),
        };
        let Some(mut insert) = insert else { continue; };
        if let Some(q) = quote { if !closed || !has_equal { insert.push(q); } }
        if !has_equal { insert.push_str(" = "); }
        let label = encoded_key(name)?;
        out.push(suggestion(insert, label, "Public key", None));
    }
    if quote.is_some() && closed && !has_equal && !out.is_empty() {
        return Some(range.start..range.end + 1);
    }
    Some(range)
}

fn walk(text: &str, cursor: usize, all: &[Token], start: usize, end: usize, depth: usize, syntax: &RawSyntax, root: bool, configured: &[String], out: &mut Vec<RawSuggestion>) -> Option<Range<usize>> {
    if let RawSyntax::OneOf(one) = syntax {
        let mut chosen = None;
        for alternative in &one.alternatives {
            let mut items = Vec::new();
            if let Some(range) = walk(text, cursor, all, start, end, depth, alternative, false, configured, &mut items) {
                if chosen.as_ref().is_none_or(|r| *r == range) { chosen = Some(range); out.extend(items); }
            }
        }
        return chosen;
    }
    let local: Vec<Token> = all.iter().copied().filter(|t| t.start >= start && t.end <= end && t.depth == depth).collect();
    let Some(first) = local.first().copied() else { empty(syntax, out); return Some(cursor..cursor); };
    let array_item = match syntax {
        RawSyntax::BoolArray => Some(RawSyntax::Bool), RawSyntax::StringArray => Some(RawSyntax::String), RawSyntax::EnumArray(c) => Some(RawSyntax::Enum(c)), RawSyntax::Array(a) => Some((*a.items).clone()), _ => None,
    };
    if first.kind == Kind::OpenArray && array_item.is_some() {
        if cursor <= first.start { return None; }
        let close = all.iter().find(|t| t.kind == Kind::CloseArray && t.depth == depth + 1 && t.start >= first.end).map_or(end, |t| t.start);
        if matches!(syntax, RawSyntax::BoolArray | RawSyntax::StringArray | RawSyntax::EnumArray(_))
            && all.iter().any(|t| t.depth == depth + 1 && t.start >= first.end && t.start < close
                && matches!(t.kind, Kind::OpenArray | Kind::OpenTable))
        { return None; }
        if cursor > close { return None; }
        let (a,b) = segment_bounds(all, first.end, close, cursor, depth + 1);
        return walk(text, cursor, all, a, b, depth + 1, &array_item?, false, configured, out);
    }
    if first.kind == Kind::OpenTable && matches!(syntax, RawSyntax::Object(_) | RawSyntax::Map(_)) {
        if cursor <= first.start { return None; }
        let close = all.iter().find(|t| t.kind == Kind::CloseTable && t.depth == depth + 1 && t.start >= first.end).map_or(end, |t| t.start);
        if cursor > close { return None; }
        let (a,b) = segment_bounds(all, first.end, close, cursor, depth + 1);
        let segment: Vec<Token> = all.iter().copied().filter(|t| t.start >= a && t.end <= b && t.depth == depth + 1).collect();
        let eq = segment.iter().find(|t| t.kind == Kind::Equal);
        let keys = key_segments(text, a, eq.map_or(b, |t| t.start))?;
        if eq.is_none_or(|t| cursor <= t.start) {
            let current = keys.iter().position(|key| key.start <= cursor && cursor <= key.end)
                .or_else(|| keys.is_empty().then_some(0))?;
            let mut current_syntax = syntax;
            for key in keys.iter().take(current) {
                current_syntax = key_child(current_syntax, &key_value(text, *key)?)?;
            }
            let current_key = keys.get(current).map(std::slice::from_ref).unwrap_or(&[]);
            let has_suffix = eq.is_some() || current + 1 < keys.len();
            let mut names = Vec::new();
            match current_syntax {
                RawSyntax::Object(object) => {
                    for field in &object.fields {
                        let used = current == 0 && all.iter().any(|t| t.depth == depth + 1 && (t.start < a || t.start >= b) && key_value(text, *t).as_deref() == Some(field.name) && all.iter().any(|e| e.depth == depth + 1 && e.kind == Kind::Equal && e.start >= t.end && text[t.end..e.start].trim().is_empty()));
                        if !used { names.push(field.name); }
                    }
                    key_suggestions(text, cursor, current_key, &names, false, has_suffix, out)
                }
                RawSyntax::Map(map) => {
                    if root && keys.len() <= 1 && map.key_completion == RawMapKeyCompletion::ConfiguredIds { names.extend(configured.iter().map(String::as_str)); }
                    key_suggestions(text, cursor, current_key, &names, true, has_suffix, out)
                }
                _ => None,
            }
        } else {
            let eq = eq?;
            let mut child = syntax;
            for key in &keys {
                child = key_child(child, &key_value(text, *key)?)?;
            }
            walk(text, cursor, all, eq.end, b, depth + 1, child, false, configured, out)
        }
    } else {
        if local.len() != 1 { return None; }
        let kind = match first.kind { Kind::Atom => RawScanKind::Bare, Kind::Quoted(quote, closed) => RawScanKind::String { quote, closed }, _ => return None };
        if cursor < first.start || cursor > first.end { return None; }
        let atom = RawScanToken { kind, start: first.start, end: first.end };
        let atomic = match syntax { RawSyntax::ConstrainedString(_) => RawSyntax::String, other => other.clone() };
        raw_atom_suggestions(text, cursor, &atom, atomic, out)
    }
}
fn segment_bounds(all: &[Token], start: usize, end: usize, cursor: usize, depth: usize) -> (usize, usize) {
    let mut a = start; let mut b = end;
    for t in all.iter().filter(|t| t.depth == depth && t.kind == Kind::Comma && t.start >= start && t.end <= end) {
        if t.end <= cursor { a = t.end; } else if t.start >= cursor { b = t.start; break; }
    }
    (a,b)
}

pub(super) fn complete(input: &str, cursor: usize, region_start: usize, syntax: &RawSyntax, configured: &[String]) -> Option<(Range<usize>, Vec<CompletionCandidate>)> {
    let text = input.get(region_start..)?;
    let cursor = cursor.checked_sub(region_start)?;
    if !text.is_char_boundary(cursor) || text.chars().any(is_line_terminator) { return None; }
    let all = tokens(text)?;
    let mut out = Vec::new();
    let range = walk(text, cursor, &all, 0, text.len(), 0, syntax, true, configured, &mut out)?;
    let mut candidates: Vec<CompletionCandidate> = Vec::new();
    for item in out {
        if candidates.iter().any(|c| c.insert_text == item.insert_text && c.cursor_offset == item.cursor_offset) { continue; }
        candidates.push(CompletionCandidate { insert_text: item.insert_text, label: item.label, description: item.description, trailing_space: false, cursor_offset: item.cursor_offset });
    }
    if candidates.is_empty() { None } else { Some((region_start + range.start..region_start + range.end, candidates)) }
}

pub(super) fn immediate_raw_root_key_position(input: &str, cursor: usize, region_start: usize) -> bool {
    let Some(text) = input.get(region_start..cursor) else { return false; };
    let Some(all) = tokens(text) else { return false; };
    let Some(first) = all.first() else { return false; };
    if first.kind != Kind::OpenTable || first.depth != 0 { return false; }
    let mut current = first.end;
    for t in &all[1..] {
        if t.depth == 1 && t.kind == Kind::Comma { current = t.end; }
        if t.depth == 1 && t.kind == Kind::CloseTable { return false; }
    }
    let segment: Vec<_> = all.iter().filter(|t| t.start >= current).collect();
    if segment.iter().any(|t| t.depth != 1 || matches!(t.kind, Kind::Equal | Kind::OpenArray | Kind::OpenTable)) { return false; }
    key_segments(text, current, text.len()).is_some_and(|keys| keys.len() <= 1)
}

pub(in crate::commands) fn raw_root_key(input: &str, cursor: usize, spec: &CommandSpec) -> Option<CommandRawRootKey> {
    let cursor = clamp_cursor(input, cursor);
    let prefix = input.get(..cursor)?;
    let start = raw_initial_slash_start(prefix)?;
    let command = next_word(prefix, start, WordMode::Tolerant).ok().flatten()?;
    if command.span.end == cursor || (command.decoded.as_ref() != spec.name && !spec.aliases.iter().any(|a| a == command.decoded.as_ref())) { return None; }
    let arguments_start = command.span.end;
    let mut words = Vec::new(); let mut from = arguments_start;
    while let Some(word) = next_word(prefix, from, WordMode::Tolerant).ok()? {
        if word.span.end <= from { return None; } from = word.span.end; words.push(word);
    }
    let active = if words.last().is_some_and(|w| w.span.end == cursor) {
        let word = words.pop()?;
        Some(ActiveToken { prefix: word.decoded, range: full_token_range(input, cursor, word.span.start) })
    } else { None };
    let slot = active.as_ref().map_or(cursor, |a| a.range.start);
    for (index, alternative) in spec.grammar.alternatives.iter().enumerate() {
        let scan = parser::scan_option_words(prefix, &words, &alternative.options);
        let positional: Vec<_> = if alternative.options.is_empty() { words.clone() } else { scan.positional_indices.iter().map(|i| words[*i].clone()).collect() };
        let empty = ActiveToken { prefix: Cow::Borrowed(""), range: cursor..cursor };
        let states = complete_sequence(input, arguments_start, &input[..slot], active.as_ref().map_or("", |a| a.prefix.as_ref()), spec, index, alternative, &positional, 0, Some(active.as_ref().unwrap_or(&empty)));
        for state in states {
            let CompletionState::Slot { argument_index, word_index } = state else { continue; };
            let argument = alternative.arguments.get(argument_index)?;
            if !matches!(argument.kind, CommandArgKind::RawRemainder) { continue; }
            let raw_spec = argument.raw_syntax.as_ref()?;
            let region = word_index.checked_sub(1).and_then(|i| positional.get(i)).map_or(arguments_start, |w| w.span.end);
            if !immediate_raw_root_key_position(input, cursor, region) { continue; }
            let key_value = raw_syntax_key_value(input, region, spec, index, &raw_spec.key_argument)?;
            return Some(CommandRawRootKey { source_key: raw_spec.source_key.clone(), key_argument: raw_spec.key_argument.clone(), key_value });
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::super::{RawArraySyntax, RawMapKeySyntax, RawMapSyntax, RawObjectFieldSyntax, RawObjectSyntax, RawUnknownFields};

    fn map(value: RawSyntax) -> RawSyntax {
        RawSyntax::Map(RawMapSyntax {
            key: RawMapKeySyntax { non_empty: true, rule: None },
            value: Box::new(value),
            key_completion: RawMapKeyCompletion::ConfiguredIds,
            rule: None,
        })
    }

    // Spec: PROTO-API-08
    #[test]
    fn nested_utf8_atom_replacement_preserves_surrounding_toml() {
        let syntax = map(RawSyntax::Array(RawArraySyntax {
            items: Box::new(RawSyntax::Enum(&["中文", "other"])),
            min_items: None, max_items: None, unique: false, rule: None,
        }));
        let input = "{ foo = [\"中x\", \"other\"] }";
        let cursor = input.find("x").unwrap();
        let (range, candidates) = complete(input, cursor, 0, &syntax, &[]).unwrap();
        assert_eq!(&input[range], "中x");
        assert_eq!(candidates[0].insert_text, "中文");
    }

    // Spec: PROTO-API-08
    #[test]
    fn configured_keys_only_at_immediate_root_map_keys() {
        let syntax = map(map(RawSyntax::Bool));
        let keys = vec!["provider one".to_string()];
        let (_, candidates) = complete("{ ", 2, 0, &syntax, &keys).unwrap();
        assert!(candidates.iter().any(|c| c.insert_text == "\"provider one\" = "));
        let text = "{ foo = { ";
        let (_, nested) = complete(text, text.len(), 0, &syntax, &keys).unwrap();
        assert!(!nested.iter().any(|c| c.insert_text.contains("provider one")));
        assert!(immediate_raw_root_key_position("{ \"pro", 6, 0));
        assert!(!immediate_raw_root_key_position("{ foo = { ", 10, 0));
    }

    // Spec: PROTO-API-08
    #[test]
    fn object_key_replacement_does_not_duplicate_existing_assignment() {
        let syntax = RawSyntax::Object(RawObjectSyntax {
            fields: vec![RawObjectFieldSyntax { name: "enabled", required: false, syntax: RawSyntax::Bool }],
            unknown_fields: RawUnknownFields::Reject, rule: None,
        });
        let text = "{ ena = true }";
        let (range, candidates) = complete(text, 5, 0, &syntax, &[]).unwrap();
        assert_eq!(&text[range], "ena");
        assert_eq!(candidates[0].insert_text, "enabled");
    }
}

#[cfg(test)]
mod key_regressions {
    use super::*;
    use super::super::super::{RawMapKeySyntax, RawMapSyntax, RawObjectFieldSyntax, RawObjectSyntax, RawUnknownFields};

    fn syntax() -> RawSyntax {
        RawSyntax::Map(RawMapSyntax {
            key: RawMapKeySyntax { non_empty: true, rule: None },
            value: Box::new(RawSyntax::Object(RawObjectSyntax {
                fields: vec![RawObjectFieldSyntax {
                    name: "scope", required: false, syntax: RawSyntax::Enum(&["global", "local"]),
                }],
                unknown_fields: RawUnknownFields::Reject, rule: None,
            })),
            key_completion: RawMapKeyCompletion::ConfiguredIds, rule: None,
        })
    }

    // Spec: PROTO-API-08
    #[test]
    fn dotted_keys_are_nested_but_quoted_dots_are_single_root_keys() {
        let keys = vec!["foo.scope".to_string()];
        let input = "{ foo.sco";
        assert!(!immediate_raw_root_key_position(input, input.len(), 0));
        let (range, candidates) = complete(input, input.len(), 0, &syntax(), &keys).unwrap();
        assert_eq!(&input[range], "sco");
        assert!(candidates.iter().any(|c| c.insert_text == "scope = "));
        assert!(!candidates.iter().any(|c| c.label.contains("foo.scope")));

        let input = "{ \"foo.sco";
        assert!(immediate_raw_root_key_position(input, input.len(), 0));
        let (_, candidates) = complete(input, input.len(), 0, &syntax(), &keys).unwrap();
        assert!(candidates.iter().any(|c| c.insert_text == "foo.scope\" = "));
    }

    // Spec: PROTO-API-08
    #[test]
    fn unicode_escape_in_object_key_and_value_prefix() {
        let input = r#"{ foo = { "\u0073cope" = "\u0067l" } }"#;
        let cursor = input.find("l\"").unwrap() + 1;
        let (range, candidates) = complete(input, cursor, 0, &syntax(), &[]).unwrap();
        assert_eq!(&input[range], r"\u0067l");
        assert!(candidates.iter().any(|c| c.insert_text == "global"));
        assert_eq!(decode_toml_basic_prefix(r"\U0001F600").as_deref(), Some("😀"));
        assert!(decode_toml_basic_prefix(r"\uD800").is_none());
    }

    // Spec: PROTO-API-08
    #[test]
    fn legacy_scalar_arrays_reject_nested_shapes_even_in_other_elements() {
        let input = "[{a=1,b=2}, false]";
        let cursor = input.find("false").unwrap();
        assert!(complete(input, cursor, 0, &RawSyntax::BoolArray, &[]).is_none());
        let input = "[\"{a=1,b=2}\", ]";
        let cursor = input.find(']').unwrap();
        assert!(complete(input, cursor, 0, &RawSyntax::StringArray, &[]).is_some());
    }

    // Spec: PROTO-API-08
    #[test]
    fn dynamic_string_completes_empty_bare_and_quoted_values_and_keeps_dir_cursor_inside() {
        let syntax = RawSyntax::DynamicString {
            rule: "model or dir",
            values: vec![
                CommandCandidateValue {
                    value: "gpt-5".into(),
                    label: "GPT-5".into(),
                    description: "Provider: openai".into(),
                },
                CommandCandidateValue {
                    value: "src/".into(),
                    label: "src/".into(),
                    description: "Directory".into(),
                },
            ],
        };
        let (_, empty_candidates) = complete("", 0, 0, &syntax, &[]).unwrap();
        assert_eq!(empty_candidates.len(), 2);
        assert_eq!(empty_candidates[0].insert_text, "\"gpt-5\"");
        assert_eq!(empty_candidates[0].cursor_offset, None);
        assert_eq!(empty_candidates[1].insert_text, "\"src/\"");
        assert_eq!(empty_candidates[1].cursor_offset, Some(5));

        let input = "\"gp";
        let (range, quoted) = complete(input, input.len(), 0, &syntax, &[]).unwrap();
        assert_eq!(&input[range], "gp");
        assert_eq!(quoted.len(), 1);
        assert_eq!(quoted[0].insert_text, "gpt-5\"");
        assert_eq!(quoted[0].label, "GPT-5");
        assert_eq!(quoted[0].description, "Provider: openai");

        let dir_input = "\"sr";
        let (_, dir_quoted) = complete(dir_input, dir_input.len(), 0, &syntax, &[]).unwrap();
        assert_eq!(dir_quoted[0].insert_text, "src/\"");
        assert_eq!(dir_quoted[0].cursor_offset, Some(4));

        let empty_syntax = RawSyntax::DynamicString {
            rule: "none",
            values: Vec::new(),
        };
        let (_, fallback) = complete("", 0, 0, &empty_syntax, &[]).unwrap();
        assert_eq!(fallback[0].insert_text, "\"\"");
        assert_eq!(fallback[0].cursor_offset, Some(1));
    }

    // Spec: PROTO-API-08, CMD-API-01
    #[test]
    fn append_model_preset_candidates_populates_specs_and_csv() {
        let mut catalog = ModelCatalogCompletionCandidates::default();
        crate::append_model_preset_candidates(
            &mut catalog,
            &[("fast".into(), "openai/gpt-5:low".into())],
        );
        assert_eq!(catalog.specs.len(), 1);
        assert_eq!(catalog.specs[0].value, "@fast");
        assert_eq!(catalog.specs[0].label, "@fast");
        assert!(catalog.specs[0].description.contains("openai/gpt-5:low"));
        assert_eq!(catalog.specs_csv, catalog.specs);
    }
}
