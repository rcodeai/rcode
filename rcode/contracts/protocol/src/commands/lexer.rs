use std::borrow::Cow;
use std::ops::Range;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WordMode {
    Strict,
    Tolerant,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Word<'a> {
    pub(super) decoded: Cow<'a, str>,
    pub(super) span: Range<usize>,
    pub(super) ambiguity_start: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LexError {
    InvalidBoundary,
    TrailingEscape,
    UnterminatedSingleQuote,
    UnterminatedDoubleQuote,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Quote {
    None,
    Single,
    Double,
}

pub(super) fn raw_initial_slash_start(input: &str) -> Option<usize> {
    input
        .char_indices()
        .find(|(_, character)| !character.is_whitespace())
        .and_then(|(index, character)| (character == '/').then_some(index))
}

pub(super) fn next_word(
    input: &str,
    from: usize,
    mode: WordMode,
) -> Result<Option<Word<'_>>, LexError> {
    if input.get(from..).is_none() {
        return Err(LexError::InvalidBoundary);
    }

    let mut cursor = from;
    while cursor < input.len() {
        let ch = input[cursor..].chars().next().expect("cursor is in bounds");
        if !ch.is_whitespace() {
            break;
        }
        cursor += ch.len_utf8();
    }
    if cursor == input.len() {
        return Ok(None);
    }

    let start = cursor;
    let mut chunk_start = start;
    let mut quote = Quote::None;
    let mut quote_start = None;
    let mut trailing_escape_start = None;
    let mut decoded: Option<String> = None;

    while cursor < input.len() {
        let ch = input[cursor..].chars().next().expect("cursor is in bounds");
        match quote {
            Quote::None => match ch {
                ch if ch.is_whitespace() => break,
                '\'' => {
                    decoded
                        .get_or_insert_with(String::new)
                        .push_str(&input[chunk_start..cursor]);
                    quote_start = Some(cursor);
                    cursor += ch.len_utf8();
                    chunk_start = cursor;
                    quote = Quote::Single;
                }
                '"' => {
                    decoded
                        .get_or_insert_with(String::new)
                        .push_str(&input[chunk_start..cursor]);
                    quote_start = Some(cursor);
                    cursor += ch.len_utf8();
                    chunk_start = cursor;
                    quote = Quote::Double;
                }
                '\\' => {
                    decoded
                        .get_or_insert_with(String::new)
                        .push_str(&input[chunk_start..cursor]);
                    let escape_start = cursor;
                    cursor += ch.len_utf8();
                    if cursor == input.len() {
                        if mode == WordMode::Strict {
                            return Err(LexError::TrailingEscape);
                        }
                        trailing_escape_start = Some(escape_start);
                        chunk_start = cursor;
                        break;
                    }

                    let escaped = input[cursor..].chars().next().expect("cursor is in bounds");
                    decoded
                        .as_mut()
                        .expect("an escape starts decoded output")
                        .push(escaped);
                    cursor += escaped.len_utf8();
                    chunk_start = cursor;
                }
                _ => cursor += ch.len_utf8(),
            },
            Quote::Single => {
                if ch == '\'' {
                    decoded
                        .as_mut()
                        .expect("opening a quote starts decoded output")
                        .push_str(&input[chunk_start..cursor]);
                    cursor += ch.len_utf8();
                    chunk_start = cursor;
                    quote_start = None;
                    quote = Quote::None;
                } else {
                    cursor += ch.len_utf8();
                }
            }
            Quote::Double => match ch {
                '"' => {
                    decoded
                        .as_mut()
                        .expect("opening a quote starts decoded output")
                        .push_str(&input[chunk_start..cursor]);
                    cursor += ch.len_utf8();
                    chunk_start = cursor;
                    quote_start = None;
                    quote = Quote::None;
                }
                '\\' => {
                    decoded
                        .as_mut()
                        .expect("opening a quote starts decoded output")
                        .push_str(&input[chunk_start..cursor]);
                    let escape_start = cursor;
                    cursor += ch.len_utf8();
                    if cursor == input.len() {
                        if mode == WordMode::Strict {
                            return Err(LexError::TrailingEscape);
                        }
                        trailing_escape_start = Some(escape_start);
                        chunk_start = cursor;
                        break;
                    }

                    let escaped = input[cursor..].chars().next().expect("cursor is in bounds");
                    let output = decoded
                        .as_mut()
                        .expect("opening a quote starts decoded output");
                    if escaped == '"' || escaped == '\\' {
                        output.push(escaped);
                    } else {
                        output.push('\\');
                        output.push(escaped);
                    }
                    cursor += escaped.len_utf8();
                    chunk_start = cursor;
                }
                _ => cursor += ch.len_utf8(),
            },
        }
    }

    if mode == WordMode::Strict {
        match quote {
            Quote::Single => return Err(LexError::UnterminatedSingleQuote),
            Quote::Double => return Err(LexError::UnterminatedDoubleQuote),
            Quote::None => {}
        }
    }

    let ambiguity_start = match quote {
        Quote::None => trailing_escape_start,
        Quote::Single | Quote::Double => quote_start,
    };
    let end = cursor;
    let decoded = match decoded {
        Some(mut value) => {
            value.push_str(&input[chunk_start..end]);
            Cow::Owned(value)
        }
        None => Cow::Borrowed(&input[start..end]),
    };

    Ok(Some(Word {
        decoded,
        span: start..end,
        ambiguity_start,
    }))
}

pub(super) fn encode_word(value: &str) -> Cow<'_, str> {
    if let Ok(Some(word)) = next_word(value, 0, WordMode::Strict) {
        if word.span == (0..value.len()) && word.decoded == value {
            return Cow::Borrowed(value);
        }
    }

    let mut encoded = String::with_capacity(value.len().saturating_add(2));
    encoded.push('"');
    for ch in value.chars() {
        if ch == '"' || ch == '\\' {
            encoded.push('\\');
        }
        encoded.push(ch);
    }
    encoded.push('"');
    Cow::Owned(encoded)
}

#[cfg(test)]
mod tests {
    use super::{encode_word, next_word, LexError, WordMode};
    use std::borrow::Cow;

    #[test]
    fn parses_concatenated_segments_and_unicode_whitespace() {
        let input = "\u{2003}pre'single'\"double\"post '' \"a\\qb\\\\c\\\"d\"";
        let mut from = 0;
        let mut words = Vec::new();
        while let Some(word) = next_word(input, from, WordMode::Strict).unwrap() {
            from = word.span.end;
            words.push((word.decoded.into_owned(), word.span));
        }

        assert_eq!(
            words.iter().map(|(word, _)| word.as_str()).collect::<Vec<_>>(),
            ["presingledoublepost", "", "a\\qb\\c\"d"]
        );
        assert_eq!(words[0].1, 3..26);
        assert_eq!(words[1].1, 27..29);
    }

    #[test]
    fn unchanged_words_are_borrowed_and_spans_are_absolute() {
        let input = "  plain";
        let word = next_word(input, 0, WordMode::Strict).unwrap().unwrap();
        assert!(matches!(word.decoded, Cow::Borrowed("plain")));
        assert_eq!(word.span, 2..7);
        assert!(next_word(input, word.span.end, WordMode::Strict)
            .unwrap()
            .is_none());
    }

    #[test]
    fn lexical_metacharacters_and_expansions_remain_literal() {
        let input = r#"$HOME $(echo x) | ; * # \|"#;
        let mut from = 0;
        let mut words = Vec::new();
        while let Some(word) = next_word(input, from, WordMode::Strict).unwrap() {
            from = word.span.end;
            words.push(word.decoded.into_owned());
        }
        assert_eq!(words, ["$HOME", "$(echo", "x)", "|", ";", "*", "#", "|"]);
    }

    #[test]
    fn strict_mode_rejects_unfinished_quotes_and_escapes_without_input() {
        assert_eq!(
            next_word("'unfinished", 0, WordMode::Strict),
            Err(LexError::UnterminatedSingleQuote)
        );
        assert_eq!(
            next_word("\"unfinished", 0, WordMode::Strict),
            Err(LexError::UnterminatedDoubleQuote)
        );
        assert_eq!(
            next_word("unfinished\\", 0, WordMode::Strict),
            Err(LexError::TrailingEscape)
        );
        assert_eq!(
            next_word("\"unfinished\\", 0, WordMode::Strict),
            Err(LexError::TrailingEscape)
        );
    }

    #[test]
    fn tolerant_mode_reads_prefixes_with_open_quotes_and_escapes() {
        let single = next_word("'prefix", 0, WordMode::Tolerant)
            .unwrap()
            .unwrap();
        assert_eq!(single.decoded, "prefix");
        assert_eq!(single.span, 0..7);

        let double = next_word("\"pre\\q", 0, WordMode::Tolerant)
            .unwrap()
            .unwrap();
        assert_eq!(double.decoded, "pre\\q");
        assert_eq!(double.span, 0..6);

        let trailing_escape = next_word("prefix\\", 0, WordMode::Tolerant)
            .unwrap()
            .unwrap();
        assert_eq!(trailing_escape.decoded, "prefix");
        assert_eq!(trailing_escape.span, 0..7);
    }

    #[test]
    fn rejects_non_boundary_offsets_and_returns_empty_at_end() {
        assert_eq!(
            next_word("é", 1, WordMode::Strict),
            Err(LexError::InvalidBoundary)
        );
        assert_eq!(
            next_word("word", 5, WordMode::Strict),
            Err(LexError::InvalidBoundary)
        );
        assert!(next_word("\u{2003}", 0, WordMode::Strict)
            .unwrap()
            .is_none());
        assert!(next_word("word", 4, WordMode::Strict)
            .unwrap()
            .is_none());
    }

    #[test]
    fn encoding_round_trips_arbitrary_logical_words() {
        let values = [
            "",
            "plain",
            "$HOME|*;#",
            "two words",
            "tab\there",
            "line\nbreak",
            "single'quote",
            "double\"quote",
            "back\\slash",
            "mixed ' \" \\ text",
            "Unicode λ雪",
            "Unicode\u{2003}space",
        ];

        for value in values {
            let encoded = encode_word(value);
            let word = next_word(&encoded, 0, WordMode::Strict)
                .unwrap()
                .unwrap();
            assert_eq!(word.decoded, value);
            assert_eq!(word.span, 0..encoded.len());
            assert!(next_word(&encoded, word.span.end, WordMode::Strict)
                .unwrap()
                .is_none());
        }

        assert!(matches!(encode_word("plain"), Cow::Borrowed("plain")));
        assert!(matches!(encode_word("$HOME|*;#"), Cow::Borrowed("$HOME|*;#")));
    }
}
