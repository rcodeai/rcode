//! TUI-only status display formatting (`PROTO-API-09`, `CLI-API-07`).
//!
//! Raw values are projected by selected registered providers; this module applies the
//! client-side display formats from each selected declaration's kind to individual placeholder
//! occurrences without rescanning substituted text.

use std::borrow::Cow;
use std::fmt::Write as _;

use jiff::tz::{Offset, TimeZone};
use jiff::Timestamp;

const DEFAULT_TIMESTAMP_PATTERN: &str = "yyyy-MM-dd HH:mm:ss";

const COMPACT_UNITS: [(&str, u128); 6] = [
    ("K", 1_000),
    ("M", 1_000_000),
    ("B", 1_000_000_000),
    ("T", 1_000_000_000_000),
    ("P", 1_000_000_000_000_000),
    ("E", 1_000_000_000_000_000_000),
];

/// Formats milliseconds as seconds with three decimals and no unit suffix.
pub(super) fn seconds(ms: u64) -> String {
    format!("{}.{:03}", ms / 1_000, ms % 1_000)
}

/// Applies one placeholder occurrence's display format to its projected raw value.
///
/// `key` is the protocol base key; `expression` is the complete scanned placeholder body,
/// including any `|format` or `|format|zone` suffix.
pub(super) fn format_value<'a>(
    key: &str,
    kind: rcode_protocol::StatusValueKind,
    expression: &str,
    raw: &'a str,
) -> Cow<'a, str> {
    let suffix = expression
        .strip_prefix(key)
        .and_then(|rest| rest.strip_prefix('|'));
    let (format, zone) = match suffix {
        None => (None, None),
        Some(suffix) => {
            let mut parts = suffix.split('|');
            let format = parts.next().unwrap_or("");
            let zone = parts.next();
            if parts.next().is_some() || format.is_empty() {
                return Cow::Borrowed(raw);
            }
            (Some(format), zone)
        }
    };
    if format == Some("raw") {
        return Cow::Borrowed(raw);
    }

    match kind {
        rcode_protocol::StatusValueKind::Count => {
            if zone.is_some() {
                return Cow::Borrowed(raw);
            }
            format_count(raw, format)
        }
        rcode_protocol::StatusValueKind::Duration => {
            if zone.is_some() {
                return Cow::Borrowed(raw);
            }
            format_duration(raw, format)
        }
        rcode_protocol::StatusValueKind::Ratio => {
            if zone.is_some() {
                return Cow::Borrowed(raw);
            }
            format_ratio(raw, format)
        }
        rcode_protocol::StatusValueKind::Timestamp => format_timestamp(raw, format, zone),
        rcode_protocol::StatusValueKind::Text => Cow::Borrowed(raw),
    }
}

fn split_lower_bound(raw: &str) -> (bool, &str) {
    match raw.strip_prefix('≥') {
        Some(rest) => (true, rest),
        None => (false, raw),
    }
}

fn format_count<'a>(raw: &'a str, format: Option<&str>) -> Cow<'a, str> {
    let (lower_bound, digits) = split_lower_bound(raw);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Cow::Borrowed(raw);
    }
    match format.unwrap_or("raw") {
        "raw" => Cow::Borrowed(raw),
        "grouped" => Cow::Owned(group_digits(lower_bound, digits)),
        "compact" => {
            let Ok(value) = digits.parse::<u64>() else {
                return Cow::Borrowed(raw);
            };
            if value < 1_000 {
                return Cow::Borrowed(raw);
            }
            Cow::Owned(compact_count(lower_bound, value))
        }
        "hide_zero" => {
            if !lower_bound && digits.bytes().all(|byte| byte == b'0') {
                Cow::Owned(String::new())
            } else {
                Cow::Borrowed(raw)
            }
        }
        _ => Cow::Borrowed(raw),
    }
}

fn group_digits(lower_bound: bool, digits: &str) -> String {
    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3 + 1);
    if lower_bound {
        grouped.push('≥');
    }
    for (index, character) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index) % 3 == 0 {
            grouped.push(',');
        }
        grouped.push(character);
    }
    grouped
}

fn compact_count(lower_bound: bool, value: u64) -> String {
    let value = u128::from(value);
    let mut index = 0usize;
    for (candidate, (_, unit)) in COMPACT_UNITS.iter().enumerate() {
        if value >= *unit {
            index = candidate;
        }
    }
    let unit = COMPACT_UNITS[index].1;
    let mut tenths = if lower_bound {
        value * 10 / unit
    } else {
        (value * 10 + unit / 2) / unit
    };
    if !lower_bound && tenths >= 10_000 && index + 1 < COMPACT_UNITS.len() {
        index += 1;
        tenths = 10;
    }
    format!(
        "{}{}.{}{}",
        if lower_bound { "≥" } else { "" },
        tenths / 10,
        tenths % 10,
        COMPACT_UNITS[index].0
    )
}

fn format_ratio<'a>(raw: &'a str, format: Option<&str>) -> Cow<'a, str> {
    let Some(format) = format else {
        return Cow::Borrowed(raw);
    };
    let Some((percent, precision)) = parse_ratio_format(format) else {
        return Cow::Borrowed(raw);
    };
    match format_decimal_half_up(raw, precision, percent) {
        Some(formatted) => Cow::Owned(formatted),
        None => Cow::Borrowed(raw),
    }
}

fn parse_ratio_format(format: &str) -> Option<(bool, usize)> {
    if format == "percent" {
        return Some((true, 1));
    }
    if let Some(digits) = format.strip_prefix("fixed.") {
        return parse_ratio_precision(digits).map(|precision| (false, precision));
    }
    if let Some(digits) = format.strip_prefix("percent.") {
        return parse_ratio_precision(digits).map(|precision| (true, precision));
    }
    None
}

fn parse_ratio_precision(digits: &str) -> Option<usize> {
    let bytes = digits.as_bytes();
    if bytes.len() == 1 && matches!(bytes[0], b'0'..=b'6') {
        Some(usize::from(bytes[0] - b'0'))
    } else {
        None
    }
}

fn format_decimal_half_up(raw: &str, precision: usize, percent: bool) -> Option<String> {
    let decimal = parse_decimal_digits(raw)?;
    let scale = i64::try_from(precision).ok()? + if percent { 2 } else { 0 };
    let cut = decimal.decimal_position.checked_add(scale)?;
    let retained_len = usize::try_from(cut.max(0)).ok()?;
    let mut digits = Vec::with_capacity(retained_len.max(1));
    let copied = retained_len.min(decimal.digits.len());
    digits.extend_from_slice(&decimal.digits[..copied]);
    digits.resize(retained_len, 0);
    if cut >= 0 && decimal.digits.get(usize::try_from(cut).ok()?).copied().unwrap_or(0) >= 5 {
        let mut carry = true;
        for digit in digits.iter_mut().rev() {
            if *digit == 9 {
                *digit = 0;
            } else {
                *digit += 1;
                carry = false;
                break;
            }
        }
        if carry {
            digits.insert(0, 1);
        }
    }

    let mut rendered = String::with_capacity(digits.len() + precision + 2);
    if decimal.negative && digits.iter().any(|&digit| digit != 0) {
        rendered.push('-');
    }
    let integer_len = digits.len().saturating_sub(precision);
    let integer = &digits[..integer_len];
    match integer.iter().position(|&digit| digit != 0) {
        Some(start) => {
            for &digit in &integer[start..] {
                rendered.push(char::from(b'0' + digit));
            }
        }
        None => rendered.push('0'),
    }
    if precision > 0 {
        rendered.push('.');
        let fraction_start = digits.len().saturating_sub(precision);
        let fraction = &digits[fraction_start..];
        for _ in 0..precision.saturating_sub(fraction.len()) {
            rendered.push('0');
        }
        for &digit in fraction {
            rendered.push(char::from(b'0' + digit));
        }
    }
    if percent {
        rendered.push('%');
    }
    Some(rendered)
}

struct DecimalDigits {
    negative: bool,
    digits: Vec<u8>,
    decimal_position: i64,
}

fn parse_decimal_digits(raw: &str) -> Option<DecimalDigits> {
    let bytes = raw.as_bytes();
    let mut index = 0;
    let negative = match bytes.first() {
        Some(b'-') => {
            index = 1;
            true
        }
        Some(b'+') => {
            index = 1;
            false
        }
        _ => false,
    };
    let mut digits = Vec::with_capacity(bytes.len().saturating_sub(index));
    let mut decimal_position = 0i64;
    let mut saw_digit = false;
    let mut saw_decimal_point = false;
    while index < bytes.len() {
        match bytes[index] {
            b'0'..=b'9' => {
                digits.push(bytes[index] - b'0');
                if !saw_decimal_point {
                    decimal_position += 1;
                }
                saw_digit = true;
                index += 1;
            }
            b'.' if !saw_decimal_point => {
                saw_decimal_point = true;
                index += 1;
            }
            b'e' | b'E' => break,
            _ => return None,
        }
    }
    if !saw_digit {
        return None;
    }
    if index < bytes.len() {
        index += 1;
        let exponent_negative = match bytes.get(index) {
            Some(b'-') => {
                index += 1;
                true
            }
            Some(b'+') => {
                index += 1;
                false
            }
            _ => false,
        };
        let exponent_start = index;
        let mut exponent = 0i64;
        while index < bytes.len() {
            let byte = bytes[index];
            if !byte.is_ascii_digit() {
                return None;
            }
            exponent = exponent.checked_mul(10)?.checked_add(i64::from(byte - b'0'))?;
            if exponent > 4_096 {
                return None;
            }
            index += 1;
        }
        if index == exponent_start {
            return None;
        }
        if exponent_negative {
            exponent = -exponent;
        }
        decimal_position = decimal_position.checked_add(exponent)?;
    }
    Some(DecimalDigits {
        negative,
        digits,
        decimal_position,
    })
}

fn format_duration<'a>(raw: &'a str, format: Option<&str>) -> Cow<'a, str> {
    let (lower_bound, digits) = split_lower_bound(raw);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Cow::Borrowed(raw);
    }
    let Ok(ms) = digits.parse::<u64>() else {
        return Cow::Borrowed(raw);
    };
    let formatted = match format.unwrap_or("seconds") {
        "raw" | "ms" => return Cow::Borrowed(raw),
        "seconds" => seconds_with_bound(lower_bound, ms, 3),
        "seconds.0" => seconds_with_bound(lower_bound, ms, 0),
        "seconds.1" => seconds_with_bound(lower_bound, ms, 1),
        "seconds.2" => seconds_with_bound(lower_bound, ms, 2),
        "seconds.3" => seconds_with_bound(lower_bound, ms, 3),
        "HH:mm:ss" => format_hms(lower_bound, ms, false),
        "HH:mm:ss.SSS" => format_hms(lower_bound, ms, true),
        _ => return Cow::Borrowed(raw),
    };
    Cow::Owned(formatted)
}

fn seconds_with_bound(lower_bound: bool, ms: u64, precision: u32) -> String {
    let prefix = if lower_bound { "≥" } else { "" };
    if precision == 3 {
        return format!("{prefix}{}", seconds(ms));
    }
    let whole = ms / 1_000;
    if precision == 0 {
        return format!("{prefix}{whole}");
    }
    let divisor = 10u64.pow(3 - precision);
    let fraction = (ms % 1_000) / divisor;
    let width = precision as usize;
    format!("{prefix}{whole}.{fraction:0width$}")
}

fn format_hms(lower_bound: bool, ms: u64, with_milliseconds: bool) -> String {
    let prefix = if lower_bound { "≥" } else { "" };
    let total_seconds = ms / 1_000;
    let hours = total_seconds / 3_600;
    let minutes = (total_seconds % 3_600) / 60;
    let seconds = total_seconds % 60;
    if with_milliseconds {
        format!(
            "{prefix}{hours:02}:{minutes:02}:{seconds:02}.{:03}",
            ms % 1_000
        )
    } else {
        format!("{prefix}{hours:02}:{minutes:02}:{seconds:02}")
    }
}

#[derive(Clone, Copy)]
enum TimestampToken<'a> {
    Literal(&'a str),
    Year,
    Month,
    Day,
    Hour,
    Minute,
    Second,
    Millisecond,
}

fn tokenize_timestamp_pattern(pattern: &str) -> Option<Vec<TimestampToken<'_>>> {
    if pattern.is_empty() {
        return None;
    }
    let mut tokens = Vec::new();
    let mut literal_start = 0usize;
    let mut index = 0usize;
    let mut has_field = false;
    while index < pattern.len() {
        let remaining = &pattern[index..];
        let (token, length) = if remaining.starts_with("yyyy") {
            (Some(TimestampToken::Year), 4)
        } else if remaining.starts_with("SSS") {
            (Some(TimestampToken::Millisecond), 3)
        } else if remaining.starts_with("MM") {
            (Some(TimestampToken::Month), 2)
        } else if remaining.starts_with("dd") {
            (Some(TimestampToken::Day), 2)
        } else if remaining.starts_with("HH") {
            (Some(TimestampToken::Hour), 2)
        } else if remaining.starts_with("mm") {
            (Some(TimestampToken::Minute), 2)
        } else if remaining.starts_with("ss") {
            (Some(TimestampToken::Second), 2)
        } else {
            (None, 0)
        };
        if let Some(token) = token {
            if literal_start < index {
                tokens.push(TimestampToken::Literal(&pattern[literal_start..index]));
            }
            tokens.push(token);
            has_field = true;
            index += length;
            literal_start = index;
            continue;
        }
        let character = remaining.chars().next()?;
        if character.is_ascii_alphabetic() && character != 'T' {
            return None;
        }
        index += character.len_utf8();
    }
    if !has_field {
        return None;
    }
    if literal_start < pattern.len() {
        tokens.push(TimestampToken::Literal(&pattern[literal_start..]));
    }
    Some(tokens)
}

fn format_timestamp<'a>(raw: &'a str, pattern: Option<&str>, zone: Option<&str>) -> Cow<'a, str> {
    let Ok(ms) = raw.parse::<u64>() else {
        return Cow::Borrowed(raw);
    };
    let Ok(ms) = i64::try_from(ms) else {
        return Cow::Borrowed(raw);
    };
    let pattern = pattern.unwrap_or(DEFAULT_TIMESTAMP_PATTERN);
    let Some(tokens) = tokenize_timestamp_pattern(pattern) else {
        return Cow::Borrowed(raw);
    };
    let Ok(timestamp) = Timestamp::from_millisecond(ms) else {
        return Cow::Borrowed(raw);
    };
    let Some(zone) = resolve_zone(zone) else {
        return Cow::Borrowed(raw);
    };
    let zoned = timestamp.to_zoned(zone);
    Cow::Owned(render_zoned_tokens(&zoned, &tokens))
}

fn render_zoned_tokens(zoned: &jiff::Zoned, tokens: &[TimestampToken<'_>]) -> String {
    let mut rendered = String::new();
    for token in tokens {
        match token {
            TimestampToken::Literal(text) => rendered.push_str(text),
            TimestampToken::Year => {
                let year = i32::from(zoned.year());
                if year < 0 {
                    let _ = write!(rendered, "-{:04}", -year);
                } else {
                    let _ = write!(rendered, "{:04}", year);
                }
            }
            TimestampToken::Month => {
                let _ = write!(rendered, "{:02}", zoned.month());
            }
            TimestampToken::Day => {
                let _ = write!(rendered, "{:02}", zoned.day());
            }
            TimestampToken::Hour => {
                let _ = write!(rendered, "{:02}", zoned.hour());
            }
            TimestampToken::Minute => {
                let _ = write!(rendered, "{:02}", zoned.minute());
            }
            TimestampToken::Second => {
                let _ = write!(rendered, "{:02}", zoned.second());
            }
            TimestampToken::Millisecond => {
                let _ = write!(rendered, "{:03}", zoned.millisecond());
            }
        }
    }
    rendered
}

/// Formats an inline presentation timestamp directive using the client's local timezone.
///
/// Spec: PROTO-API-09, CLI-API-07
pub(super) fn format_presentation_timestamp(
    ts: rcode_protocol::PresentationTimestamp<'_>,
) -> String {
    format_presentation_timestamp_at(ts, Timestamp::now())
}

/// Formats an instant as the local 24-hour `HH:mm:ss` receipt clock (`CLI-API-06`).
///
/// Reuses the presentation timestamp local-zone projection so receipt clocks and inline
/// timestamps agree on the client timezone and fallback behavior.
pub(super) fn format_receipt_hms(timestamp: Timestamp) -> String {
    let Ok(unix_ms) = u64::try_from(timestamp.as_millisecond()) else {
        return String::new();
    };
    format_presentation_timestamp_at(
        rcode_protocol::PresentationTimestamp {
            unix_ms,
            pattern: Some("HH:mm:ss"),
            zone: None,
        },
        timestamp,
    )
}

/// Formats an inline presentation timestamp directive relative to `now`.
///
/// Spec: PROTO-API-09, CLI-API-07
pub(super) fn format_presentation_timestamp_at(
    ts: rcode_protocol::PresentationTimestamp<'_>,
    now: Timestamp,
) -> String {
    if ts.pattern == Some("raw") {
        return ts.unix_ms.to_string();
    }
    let Ok(ms) = i64::try_from(ts.unix_ms) else {
        return ts.unix_ms.to_string();
    };
    let Ok(timestamp) = Timestamp::from_millisecond(ms) else {
        return ts.unix_ms.to_string();
    };
    let (zone, append_z) = match ts.zone {
        None | Some("local") => match TimeZone::try_system() {
            Ok(zone) => (zone, false),
            Err(_) => (TimeZone::UTC, true),
        },
        other => match resolve_zone(other) {
            Some(zone) => (zone, false),
            None => return ts.unix_ms.to_string(),
        },
    };
    let zoned = timestamp.to_zoned(zone.clone());
    let pattern = match ts.pattern {
        None => DEFAULT_TIMESTAMP_PATTERN,
        Some("short") => {
            let now_zoned = now.to_zoned(zone);
            if zoned.year() == now_zoned.year()
                && zoned.month() == now_zoned.month()
                && zoned.day() == now_zoned.day()
            {
                "HH:mm"
            } else if timestamp.as_millisecond().abs_diff(now.as_millisecond())
                < 180 * 86_400_000
            {
                "MM-dd HH:mm"
            } else {
                "yyyy-MM-dd HH:mm"
            }
        }
        Some(custom) => custom,
    };
    let Some(tokens) = tokenize_timestamp_pattern(pattern) else {
        return ts.unix_ms.to_string();
    };
    let mut rendered = render_zoned_tokens(&zoned, &tokens);
    if append_z {
        rendered.push('Z');
    }
    rendered
}

fn resolve_zone(zone: Option<&str>) -> Option<TimeZone> {
    match zone {
        None | Some("local") => TimeZone::try_system().ok(),
        Some("UTC") => Some(TimeZone::UTC),
        Some(zone) if zone.starts_with('+') || zone.starts_with('-') => parse_fixed_offset(zone),
        Some(name) => TimeZone::get(name).ok(),
    }
}

fn parse_fixed_offset(zone: &str) -> Option<TimeZone> {
    let bytes = zone.as_bytes();
    if bytes.len() != 6
        || !matches!(bytes[0], b'+' | b'-')
        || bytes[3] != b':'
        || !bytes[1..3].iter().all(u8::is_ascii_digit)
        || !bytes[4..6].iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    let hours = i32::from(bytes[1] - b'0') * 10 + i32::from(bytes[2] - b'0');
    let minutes = i32::from(bytes[4] - b'0') * 10 + i32::from(bytes[5] - b'0');
    if hours > 23 || minutes > 59 {
        return None;
    }
    let mut total_seconds = hours * 3_600 + minutes * 60;
    if bytes[0] == b'-' {
        total_seconds = -total_seconds;
    }
    let offset = Offset::from_seconds(total_seconds).ok()?;
    Some(TimeZone::fixed(offset))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_kind(key: &str) -> Option<rcode_protocol::StatusValueKind> {
        use rcode_protocol::StatusValueKind::{
            Count, Duration, Ratio, Text, Timestamp,
        };
        Some(match key {
            "input_tokens" | "output_tokens" | "live_session_count" => Count,
            "cache_rate" | "turn_cache_rate" => Ratio,
            "turn_duration_ms" | "turn_duration_seconds" => Duration,
            "last_root_turn_completed_at_ms" | "turn_completed_at_ms" => Timestamp,
            "session" => Text,
            _ => return None,
        })
    }

    fn format(key: &str, expression: &str, raw: &str) -> String {
        let Some(kind) = test_kind(key) else {
            return raw.to_string();
        };
        format_value(key, kind, expression, raw).into_owned()
    }

    #[test]
    fn seconds_has_three_decimals_and_no_unit() {
        assert_eq!(seconds(0), "0.000");
        assert_eq!(seconds(42), "0.042");
        assert_eq!(seconds(1_000), "1.000");
        assert_eq!(seconds(1_234_567), "1234.567");
        assert_eq!(seconds(u64::MAX), "18446744073709551.615");
    }

    #[test]
    fn integer_counts_support_raw_grouped_and_compact_rounding() {
        assert_eq!(format("input_tokens", "input_tokens", "1234"), "1234");
        assert_eq!(
            format("input_tokens", "input_tokens|grouped", "1234567"),
            "1,234,567"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|grouped", "≥1234"),
            "≥1,234"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|compact", "0"),
            "0"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|compact", "999"),
            "999"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|compact", "1000"),
            "1.0K"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|compact", "1050"),
            "1.1K"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|compact", "1249"),
            "1.2K"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|compact", "1250"),
            "1.3K"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|compact", "9950"),
            "10.0K"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|compact", "999949"),
            "999.9K"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|compact", "999950"),
            "1.0M"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|compact", "999999999"),
            "1.0B"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|compact", "1500000000000"),
            "1.5T"
        );
        assert_eq!(
            format(
                "input_tokens",
                "input_tokens|compact",
                "2000000000000000"
            ),
            "2.0P"
        );
        assert_eq!(
            format(
                "input_tokens",
                "input_tokens|compact",
                "3000000000000000000"
            ),
            "3.0E"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|raw", "≥1234"),
            "≥1234"
        );
        assert_eq!(format("input_tokens", "input_tokens|hide_zero", "0"), "");
        assert_eq!(
            format("input_tokens", "input_tokens|hide_zero", "000"),
            ""
        );
        assert_eq!(
            format("input_tokens", "input_tokens|hide_zero", "7"),
            "7"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|hide_zero", "≥100"),
            "≥100"
        );
        assert_eq!(format("input_tokens", "input_tokens|hide_zero", "≥0"), "≥0");
        assert_eq!(
            format("input_tokens", "input_tokens|hide_zero", "not-a-count"),
            "not-a-count"
        );
    }

    #[test]
    fn registered_kind_controls_formatting_instead_of_key_spelling() {
        let count = format_value(
            "session",
            rcode_protocol::StatusValueKind::Count,
            "session|grouped",
            "1234",
        );
        assert_eq!(count.as_ref(), "1,234");
        let text = format_value(
            "input_tokens",
            rcode_protocol::StatusValueKind::Text,
            "input_tokens|compact",
            "1234",
        );
        assert_eq!(text.as_ref(), "1234");
        let ratio = format_value(
            "input_tokens",
            rcode_protocol::StatusValueKind::Ratio,
            "input_tokens|percent",
            "0.5",
        );
        assert_eq!(ratio.as_ref(), "50.0%");
    }

    #[test]
    fn compact_counts_preserve_lower_bounds_and_carry_suffixes() {
        assert_eq!(
            format("input_tokens", "input_tokens|compact", "≥999"),
            "≥999"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|compact", "≥1250"),
            "≥1.2K"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|compact", "≥1999"),
            "≥1.9K"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|compact", "≥999999"),
            "≥999.9K"
        );
        assert_eq!(
            format(
                "input_tokens",
                "input_tokens|compact",
                "≥18446744073709551615"
            ),
            "≥18.4E"
        );
        assert_eq!(
            format(
                "input_tokens",
                "input_tokens|grouped",
                "≥18446744073709551615"
            ),
            "≥18,446,744,073,709,551,615"
        );
    }

    #[test]
    fn durations_apply_seconds_precision_ms_and_total_hour_formats() {
        assert_eq!(
            format("turn_duration_seconds", "turn_duration_seconds", "42"),
            "0.042"
        );
        assert_eq!(
            format("turn_duration_ms", "turn_duration_ms", "42"),
            "0.042"
        );
        assert_eq!(
            format("turn_duration_ms", "turn_duration_ms|raw", "42"),
            "42"
        );
        assert_eq!(
            format("turn_duration_ms", "turn_duration_ms|ms", "42"),
            "42"
        );
        assert_eq!(
            format("turn_duration_ms", "turn_duration_ms|ms", "≥42"),
            "≥42"
        );
        assert_eq!(
            format("turn_duration_ms", "turn_duration_ms|seconds.0", "1234"),
            "1"
        );
        assert_eq!(
            format("turn_duration_ms", "turn_duration_ms|seconds.1", "1234"),
            "1.2"
        );
        assert_eq!(
            format("turn_duration_ms", "turn_duration_ms|seconds.2", "1234"),
            "1.23"
        );
        assert_eq!(
            format("turn_duration_ms", "turn_duration_ms|seconds.3", "1234"),
            "1.234"
        );
        assert_eq!(
            format(
                "turn_duration_seconds",
                "turn_duration_seconds",
                "≥18446744073709551615"
            ),
            "≥18446744073709551.615"
        );
        assert_eq!(
            format(
                "turn_duration_ms",
                "turn_duration_ms|seconds.0",
                "≥18446744073709551615"
            ),
            "≥18446744073709551"
        );
        assert_eq!(
            format(
                "turn_duration_ms",
                "turn_duration_ms|HH:mm:ss.SSS",
                "3661001"
            ),
            "01:01:01.001"
        );
        assert_eq!(
            format(
                "turn_duration_ms",
                "turn_duration_ms|HH:mm:ss.SSS",
                "360000000"
            ),
            "100:00:00.000"
        );
        assert_eq!(
            format("turn_duration_ms", "turn_duration_ms|HH:mm:ss", "3661999"),
            "01:01:01"
        );
        assert_eq!(
            format(
                "turn_duration_ms",
                "turn_duration_ms|HH:mm:ss",
                "≥3600000"
            ),
            "≥01:00:00"
        );
        assert_eq!(
            format("turn_duration_ms", "turn_duration_ms|seconds.4", "42"),
            "42"
        );
        assert_eq!(
            format("turn_duration_ms", "turn_duration_ms|HH:mm", "42"),
            "42"
        );
    }

    #[test]
    fn timestamps_render_calendar_patterns_in_utc_and_offsets() {
        assert_eq!(
            format(
                "last_root_turn_completed_at_ms",
                "last_root_turn_completed_at_ms",
                "0"
            ),
            format(
                "last_root_turn_completed_at_ms",
                "last_root_turn_completed_at_ms|yyyy-MM-dd HH:mm:ss|local",
                "0"
            )
        );
        assert_eq!(
            format(
                "last_root_turn_completed_at_ms",
                "last_root_turn_completed_at_ms|yyyy-MM-dd HH:mm:ss|UTC",
                "0"
            ),
            "1970-01-01 00:00:00"
        );
        assert_eq!(
            format(
                "last_root_turn_completed_at_ms",
                "last_root_turn_completed_at_ms|yyyy/MM/dd HH:mm:ss.SSS|UTC",
                "1709210096789"
            ),
            "2024/02/29 12:34:56.789"
        );
        assert_eq!(
            format(
                "turn_completed_at_ms",
                "turn_completed_at_ms|yyyy年MM月dd日 HH:mm:ss|UTC",
                "1709210096789"
            ),
            "2024年02月29日 12:34:56"
        );
        assert_eq!(
            format(
                "turn_completed_at_ms",
                "turn_completed_at_ms|yyyy-MM-ddTHH:mm:ss|UTC",
                "1700000000000"
            ),
            "2023-11-14T22:13:20"
        );
        assert_eq!(
            format(
                "turn_completed_at_ms",
                "turn_completed_at_ms|yyyy-MM-dd HH:mm:ss.SSS|+05:30",
                "1700000000000"
            ),
            "2023-11-15 03:43:20.000"
        );
        assert_eq!(
            format(
                "turn_completed_at_ms",
                "turn_completed_at_ms|yyyy-MM-dd HH:mm:ss.SSS|-08:00",
                "1700000000000"
            ),
            "2023-11-14 14:13:20.000"
        );
        assert_eq!(
            format("turn_completed_at_ms", "turn_completed_at_ms|raw", "1700000000000"),
            "1700000000000"
        );
    }

    #[test]
    fn timestamps_use_instant_offset_across_dst_and_reject_invalid_inputs() {
        assert_eq!(
            format(
                "turn_completed_at_ms",
                "turn_completed_at_ms|yyyy-MM-dd HH:mm:ss|America/New_York",
                "1678604399000"
            ),
            "2023-03-12 01:59:59"
        );
        assert_eq!(
            format(
                "turn_completed_at_ms",
                "turn_completed_at_ms|yyyy-MM-dd HH:mm:ss|America/New_York",
                "1678604400000"
            ),
            "2023-03-12 03:00:00"
        );
        assert_eq!(
            format(
                "turn_completed_at_ms",
                "turn_completed_at_ms|yyyy-MM-dd HH:mm:ss|America/New_York",
                "1699162200000"
            ),
            "2023-11-05 01:30:00"
        );
        assert_eq!(
            format(
                "turn_completed_at_ms",
                "turn_completed_at_ms|yyyy-MM-dd HH:mm:ss|America/New_York",
                "1699165800000"
            ),
            "2023-11-05 01:30:00"
        );
        for expression in [
            "turn_completed_at_ms|yyyy-MM-dd HH:mm:ss|Not/AZone",
            "turn_completed_at_ms|yyyy-MM-dd HH:mm:ss|+24:00",
            "turn_completed_at_ms|yyyy-MM-dd HH:mm:ss|+05:99",
            "turn_completed_at_ms|yyyy-MM-dd HH:mm:ss|UTC",
            "turn_completed_at_ms|bogus|UTC",
            "turn_completed_at_ms|yyyyy|UTC",
            "turn_completed_at_ms|yyyy-MM-dd|junk|UTC",
            "turn_completed_at_ms",
        ] {
            let raw = if expression == "turn_completed_at_ms" {
                "18446744073709551615"
            } else if expression
                == "turn_completed_at_ms|yyyy-MM-dd HH:mm:ss|UTC"
            {
                "253402300800000"
            } else {
                "1709210096789"
            };
            assert_eq!(
                format("turn_completed_at_ms", expression, raw),
                raw,
                "invalid timestamp formatting falls back to raw for {expression}"
            );
        }
    }

    #[test]
    fn ratio_formats_round_exact_decimal_half_up_and_keep_precision() {
        assert_eq!(format("cache_rate", "cache_rate", "0.145"), "0.145");
        assert_eq!(
            format("turn_cache_rate", "turn_cache_rate", "0.125"),
            "0.125"
        );
        assert_eq!(format("cache_rate", "cache_rate|fixed.0", "0.5"), "1");
        assert_eq!(
            format("cache_rate", "cache_rate|fixed.0", "0.49999999999999994"),
            "0"
        );
        assert_eq!(format("cache_rate", "cache_rate|fixed.2", "0.145"), "0.15");
        assert_eq!(
            format("turn_cache_rate", "turn_cache_rate|fixed.2", "0.125"),
            "0.13"
        );
        assert_eq!(format("cache_rate", "cache_rate|fixed.2", "2.675"), "2.68");
        assert_eq!(format("cache_rate", "cache_rate|fixed.2", "0.005"), "0.01");
        assert_eq!(format("cache_rate", "cache_rate|fixed.3", "0.5"), "0.500");
        assert_eq!(
            format("turn_cache_rate", "turn_cache_rate|fixed.6", "0.1234565"),
            "0.123457"
        );
        assert_eq!(
            format("cache_rate", "cache_rate|percent", "0.125"),
            "12.5%"
        );
        assert_eq!(
            format("turn_cache_rate", "turn_cache_rate|percent", "0.125"),
            "12.5%"
        );
        assert_eq!(
            format("turn_cache_rate", "turn_cache_rate|percent.0", "0.125"),
            "13%"
        );
        assert_eq!(
            format("cache_rate", "cache_rate|percent.2", "0.12345"),
            "12.35%"
        );
        assert_eq!(
            format("turn_cache_rate", "turn_cache_rate|percent.2", "0.125"),
            "12.50%"
        );

        let fixed = [
            "0", "0.1", "0.12", "0.123", "0.1235", "0.12346", "0.123457",
        ];
        for (precision, expected) in fixed.iter().enumerate() {
            let expression = format!("cache_rate|fixed.{precision}");
            assert_eq!(format("cache_rate", &expression, "0.1234567"), *expected);
        }
        let percent = [
            "12%",
            "12.3%",
            "12.35%",
            "12.346%",
            "12.3457%",
            "12.34567%",
            "12.345670%",
        ];
        for (precision, expected) in percent.iter().enumerate() {
            let expression = format!("turn_cache_rate|percent.{precision}");
            assert_eq!(
                format("turn_cache_rate", &expression, "0.1234567"),
                *expected
            );
        }

        assert_eq!(format("cache_rate", "cache_rate|fixed.2", "0"), "0.00");
        assert_eq!(
            format("cache_rate", "cache_rate|fixed.0", "1"),
            "1"
        );
        assert_eq!(format("cache_rate", "cache_rate|percent", "0"), "0.0%");
        assert_eq!(
            format("cache_rate", "cache_rate|percent.0", "0"),
            "0%"
        );
        assert_eq!(
            format("turn_cache_rate", "turn_cache_rate|percent", "1"),
            "100.0%"
        );
        assert_eq!(
            format("turn_cache_rate", "turn_cache_rate|percent.0", "1"),
            "100%"
        );
        assert_eq!(
            format("cache_rate", "cache_rate|percent.1", "0.999999"),
            "100.0%"
        );
        assert_eq!(
            format("cache_rate", "cache_rate|percent.0", "0.999999"),
            "100%"
        );

        let raw = "0.145";
        assert_eq!(format("cache_rate", "cache_rate|fixed.2", raw), "0.15");
        assert_eq!(format("cache_rate", "cache_rate|percent", raw), "14.5%");
        assert_eq!(format("cache_rate", "cache_rate|fixed.2", raw), "0.15");
    }

    #[test]
    fn ratio_formats_fall_back_for_invalid_directives_raw_values_and_unknown_keys() {
        for (key, expression) in [
            ("cache_rate", "cache_rate|fixed"),
            ("cache_rate", "cache_rate|fixed."),
            ("cache_rate", "cache_rate|fixed.7"),
            ("cache_rate", "cache_rate|fixed.00"),
            ("cache_rate", "cache_rate|percent."),
            ("cache_rate", "cache_rate|percent.7"),
            ("cache_rate", "cache_rate|percent.00"),
            ("cache_rate", "cache_rate|percent|UTC"),
            ("cache_rate", "cache_rate|bogus"),
            ("turn_cache_rate", "turn_cache_rate|fixed.7"),
            ("turn_cache_rate", "turn_cache_rate|percent|UTC"),
        ] {
            assert_eq!(format(key, expression, "0.125"), "0.125", "{expression}");
        }
        for raw in [
            "",
            ".",
            "-",
            "not-a-rate",
            "NaN",
            "inf",
            "0.5.1",
            "1e",
            "0.5e+3x",
        ] {
            assert_eq!(format("cache_rate", "cache_rate|percent", raw), raw);
        }
        assert_eq!(
            format("custom_rate", "custom_rate|percent", "0.5"),
            "0.5"
        );
        assert_eq!(format("unknown", "unknown|fixed.2", "0.5"), "0.5");
    }

    #[test]
    fn non_builtin_and_unsupported_formats_fall_back_to_raw_text() {
        assert_eq!(
            format("custom_tokens", "custom_tokens|compact", "1234"),
            "1234"
        );
        assert_eq!(
            format("session", "session|compact", "1234"),
            "1234"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|bogus", "1234"),
            "1234"
        );
        assert_eq!(
            format("input_tokens", "input_tokens|grouped|UTC", "1234"),
            "1234"
        );
        assert_eq!(
            format("turn_duration_ms", "turn_duration_ms|seconds|UTC", "42"),
            "42"
        );
        assert_eq!(
            format("turn_duration_ms", "turn_duration_ms|", "42"),
            "42"
        );
        assert_eq!(
            format("turn_duration_ms", "turn_duration_ms|bogus", "not-ms"),
            "not-ms"
        );
    }

    #[test]
    fn presentation_timestamps_format_short_and_explicit_zones_deterministically() {
        let now = Timestamp::from_millisecond(1798433773000).expect("now");
        let ts = |unix_ms, pattern, zone| rcode_protocol::PresentationTimestamp {
            unix_ms,
            pattern,
            zone,
        };

        // Same local day in +08:00: 2026-12-28 13:32:21+08:00 vs 2026-12-28 12:56:13+08:00.
        assert_eq!(
            format_presentation_timestamp_at(ts(1798435941000, Some("short"), Some("+08:00")), now),
            "13:32"
        );
        // Same UTC day (2026-12-28 17:00Z vs 04:56Z), but next local day in +08:00 (2026-12-29 01:00).
        let same_utc_next_local =
            Timestamp::from_millisecond(1798433773000 + 12 * 3_600_000 + 4 * 60_000).unwrap();
        assert_eq!(
            format_presentation_timestamp_at(
                ts(same_utc_next_local.as_millisecond() as u64, Some("short"), Some("+08:00")),
                now
            ),
            "12-29 01:00"
        );
        assert_eq!(
            format_presentation_timestamp_at(
                ts(same_utc_next_local.as_millisecond() as u64, Some("short"), Some("UTC")),
                now
            ),
            "17:00"
        );
        // Cross year within 180 days: 2027-01-04 08:32:21+08:00.
        assert_eq!(
            format_presentation_timestamp_at(ts(1799022741000, Some("short"), Some("+08:00")), now),
            "01-04 08:32"
        );
        // Over 180 days includes year.
        let far_future = (now.as_millisecond() + 200 * 86_400_000) as u64;
        assert_eq!(
            format_presentation_timestamp_at(ts(far_future, Some("short"), Some("UTC")), now),
            "2027-07-16 04:56"
        );
        // IANA zones, raw, invalid pattern/zone, and overflow.
        assert_eq!(
            format_presentation_timestamp_at(
                ts(1798435941000, Some("HH:mm"), Some("Asia/Shanghai")),
                now
            ),
            "13:32"
        );
        assert_eq!(
            format_presentation_timestamp_at(
                ts(1798435941000, Some("HH:mm"), Some("America/New_York")),
                now
            ),
            "00:32"
        );
        assert_eq!(
            format_presentation_timestamp_at(ts(1798435941000, Some("raw"), Some("+08:00")), now),
            "1798435941000"
        );
        assert_eq!(
            format_presentation_timestamp_at(ts(1798435941000, Some("bogus"), Some("UTC")), now),
            "1798435941000"
        );
        assert_eq!(
            format_presentation_timestamp_at(ts(1798435941000, Some("short"), Some("Bad/Zone")), now),
            "1798435941000"
        );
        assert_eq!(
            format_presentation_timestamp_at(ts(u64::MAX, Some("short"), Some("UTC")), now),
            u64::MAX.to_string()
        );
    }
}
