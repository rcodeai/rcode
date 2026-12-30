//! Domain-free, pure configuration value resolution (`CORE-API-11`, `CTR-API-05`).
//! Resolvers receive caller-supplied facts and raw JSON only; they perform no I/O, ambient
//! lookup, canonicalization, or raw-document mutation, and errors are value-free.
use crate::error::CoreError;
use serde_json::Value;
use std::fmt;
use std::path::{Path, PathBuf};
/// Immutable ambient facts injected by the owner for one resolution lifetime.
pub struct ConfigResolutionContext { home_dir: Option<PathBuf> }
impl ConfigResolutionContext {
    pub fn new(home_dir: Option<PathBuf>) -> Self { Self { home_dir } }
    pub fn home_dir(&self) -> Option<&Path> { self.home_dir.as_deref() }
}
/// Never renders the injected home value in diagnostics (`CTR-API-05`).
impl fmt::Debug for ConfigResolutionContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConfigResolutionContext")
            .field("home_dir", &self.home_dir.as_ref().map(|_| "<redacted>")).finish()
    }
}
/// Closed, core-owned failure classes for configuration value resolution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigValueErrorKind {
    InvalidType, InvalidSyntax, UnsupportedUnit, InvalidValue, MissingHome, Overflow,
    InexactConversion,
}
impl ConfigValueErrorKind {
    /// Stable, fixed ASCII code for safe diagnostics.
    pub const fn code(self) -> &'static str {
        match self {
            Self::InvalidType => "invalid_type", Self::InvalidSyntax => "invalid_syntax",
            Self::UnsupportedUnit => "unsupported_unit", Self::InvalidValue => "invalid_value",
            Self::MissingHome => "missing_home", Self::Overflow => "overflow",
            Self::InexactConversion => "inexact_conversion",
        }
    }
}
/// Value-free resolution failure: only a static field label and a fixed kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConfigValueError { field: &'static str, kind: ConfigValueErrorKind }
impl ConfigValueError {
    pub const fn new(field: &'static str, kind: ConfigValueErrorKind) -> Self { Self { field, kind } }
    pub const fn field(&self) -> &'static str { self.field }
    pub const fn kind(&self) -> ConfigValueErrorKind { self.kind }
}
impl fmt::Display for ConfigValueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid value for '{}': {}", self.field, self.kind.code())
    }
}
impl std::error::Error for ConfigValueError {}
impl From<ConfigValueError> for CoreError {
    fn from(error: ConfigValueError) -> Self { CoreError::Config(error.to_string()) }
}
/// Whether a path field expands a leading home reference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathExpansion { Literal, ExpandHome }
/// Pure path resolver over a JSON string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PathResolver { expansion: PathExpansion }
impl PathResolver {
    pub const fn new(expansion: PathExpansion) -> Self { Self { expansion } }
    pub fn resolve(
        &self, raw: &Value, field: &'static str, context: &ConfigResolutionContext,
    ) -> Result<PathBuf, ConfigValueError> {
        let value = raw.as_str().ok_or_else(|| invalid(field, ConfigValueErrorKind::InvalidType))?;
        if self.expansion == PathExpansion::Literal { return Ok(PathBuf::from(value)); }
        if value == "~" {
            return context.home_dir().map(Path::to_path_buf).ok_or_else(|| missing(field));
        }
        let remainder = value.strip_prefix("~/").or_else(|| {
            if cfg!(windows) { value.strip_prefix("~\\") } else { None }
        });
        if let Some(remainder) = remainder {
            // Repeated leading separators would make `join` replace the home with a rooted path.
            let remainder = remainder.trim_start_matches(|c| c == '/' || (cfg!(windows) && c == '\\'));
            return context.home_dir().map(|home| home.join(remainder)).ok_or_else(|| missing(field));
        }
        Ok(PathBuf::from(value))
    }
}
/// Native unit of a duration configuration field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurationUnit { Milliseconds, Seconds, Minutes, Hours, Days }
impl DurationUnit {
    const fn factor_ms(self) -> u64 {
        match self {
            Self::Milliseconds => 1, Self::Seconds => 1_000, Self::Minutes => 60_000,
            Self::Hours => 3_600_000, Self::Days => 86_400_000,
        }
    }
}
/// Pure duration resolver; integers are interpreted in the configured native unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurationResolver { integer_unit: DurationUnit }
impl DurationResolver {
    pub const fn new(integer_unit: DurationUnit) -> Self { Self { integer_unit } }
    /// Returns the resolved nonnegative count in `integer_unit`.
    pub fn resolve(&self, raw: &Value, field: &'static str) -> Result<u64, ConfigValueError> {
        let (amount, source_ms) = match raw {
            Value::Number(number) => return unsigned(number.as_u64(), field),
            Value::String(value) => {
                let (digits, unit) = split_quantity(value, field)?;
                let source = DURATION_UNITS.iter().find(|entry| entry.0 == unit)
                    .ok_or_else(|| invalid(field, ConfigValueErrorKind::UnsupportedUnit))?;
                (parse_amount(digits, field)?, source.1)
            }
            _ => return Err(invalid(field, ConfigValueErrorKind::InvalidType)),
        };
        convert_exact(amount, source_ms, self.integer_unit.factor_ms(), field)
    }
}
const DURATION_UNITS: &[(&str, u64)] = &[
    ("ms", 1), ("s", 1_000), ("m", 60_000), ("h", 3_600_000), ("d", 86_400_000),
];
const BYTE_UNITS: &[(&str, u128)] = &[
    ("B", 1), ("KB", 1_000), ("MB", 1_000_000), ("GB", 1_000_000_000),
    ("TB", 1_000_000_000_000), ("KiB", 1 << 10), ("MiB", 1 << 20), ("GiB", 1 << 30),
    ("TiB", 1 << 40),
];
const COUNT_UNITS: &[(&str, u32)] = &[("k", 3), ("m", 6), ("g", 9), ("t", 12)];
/// Pure byte-size resolver; integers are bytes and unit strings are exact powers of 1000/1024.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ByteSizeResolver;
impl ByteSizeResolver {
    pub const fn new() -> Self { Self }
    /// Returns the resolved nonnegative byte count.
    pub fn resolve(&self, raw: &Value, field: &'static str) -> Result<u64, ConfigValueError> {
        let (digits, unit) = match raw {
            Value::Number(number) => return unsigned(number.as_u64(), field),
            Value::String(value) => split_quantity(value, field)?,
            _ => return Err(invalid(field, ConfigValueErrorKind::InvalidType)),
        };
        let factor = BYTE_UNITS.iter().find(|entry| entry.0 == unit)
            .map(|entry| entry.1)
            .ok_or_else(|| invalid(field, ConfigValueErrorKind::UnsupportedUnit))?;
        let bytes = (parse_amount(digits, field)? as u128).checked_mul(factor)
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or_else(|| invalid(field, ConfigValueErrorKind::Overflow))?;
        Ok(bytes)
    }
    /// As `resolve`, with checked conversion to a platform-native `usize`.
    pub fn resolve_usize(&self, raw: &Value, field: &'static str) -> Result<usize, ConfigValueError> {
        usize::try_from(self.resolve(raw, field)?)
            .map_err(|_| invalid(field, ConfigValueErrorKind::Overflow))
    }
}
/// Pure base-1000 decimal count resolver (`k|m|g|t`, ASCII case-insensitive).
// Spec: CORE-API-11, CTR-API-05
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CountResolver;
impl CountResolver {
    pub const fn new() -> Self { Self }
    /// Returns the resolved nonnegative count.
    pub fn resolve(&self, raw: &Value, field: &'static str) -> Result<u64, ConfigValueError> {
        let (int_part, frac_part, unit) = match raw {
            Value::Number(number) => return unsigned(number.as_u64(), field),
            Value::String(value) => split_decimal_quantity(value, field)?,
            _ => return Err(invalid(field, ConfigValueErrorKind::InvalidType)),
        };
        let exp = COUNT_UNITS.iter()
            .find(|entry| entry.0.eq_ignore_ascii_case(unit))
            .map(|entry| entry.1)
            .ok_or_else(|| invalid(field, ConfigValueErrorKind::UnsupportedUnit))?;
        scale_decimal_exact(int_part, frac_part, exp, field)
    }
    /// As `resolve`, with checked conversion to a platform-native `usize`.
    pub fn resolve_usize(&self, raw: &Value, field: &'static str) -> Result<usize, ConfigValueError> {
        usize::try_from(self.resolve(raw, field)?)
            .map_err(|_| invalid(field, ConfigValueErrorKind::Overflow))
    }
}
fn invalid(field: &'static str, kind: ConfigValueErrorKind) -> ConfigValueError {
    ConfigValueError::new(field, kind)
}
fn missing(field: &'static str) -> ConfigValueError {
    invalid(field, ConfigValueErrorKind::MissingHome)
}
fn unsigned(value: Option<u64>, field: &'static str) -> Result<u64, ConfigValueError> {
    value.ok_or_else(|| invalid(field, ConfigValueErrorKind::InvalidValue))
}
/// Splits `digits + unit` with no whitespace/sign/float/exponent tolerance. The unit is an
/// ASCII alphabetic suffix; the caller decides whether it is supported.
fn split_quantity<'a>(value: &'a str, field: &'static str)
    -> Result<(&'a str, &'a str), ConfigValueError> {
    let digits_end = value.bytes().position(|byte| !byte.is_ascii_digit()).unwrap_or(value.len());
    if digits_end == 0 || digits_end == value.len() {
        return Err(invalid(field, ConfigValueErrorKind::InvalidSyntax));
    }
    let (digits, unit) = value.split_at(digits_end);
    if !unit.bytes().all(|byte| byte.is_ascii_alphabetic()) {
        return Err(invalid(field, ConfigValueErrorKind::InvalidSyntax));
    }
    Ok((digits, unit))
}
fn split_decimal_quantity<'a>(value: &'a str, field: &'static str)
    -> Result<(&'a str, &'a str, &'a str), ConfigValueError> {
    let unit_start = value.bytes().position(|b| !b.is_ascii_digit() && b != b'.').unwrap_or(value.len());
    if unit_start == 0 || unit_start == value.len() {
        return Err(invalid(field, ConfigValueErrorKind::InvalidSyntax));
    }
    let (number, unit) = value.split_at(unit_start);
    if !unit.bytes().all(|b| b.is_ascii_alphabetic()) {
        return Err(invalid(field, ConfigValueErrorKind::InvalidSyntax));
    }
    match number.split_once('.') {
        None => Ok((number, "", unit)),
        Some((int_part, frac_part)) if !int_part.is_empty() && !frac_part.is_empty() && frac_part.bytes().all(|b| b.is_ascii_digit()) => Ok((int_part, frac_part, unit)),
        Some(_) => Err(invalid(field, ConfigValueErrorKind::InvalidSyntax)),
    }
}
fn scale_decimal_exact(int_part: &str, frac_part: &str, exp: u32, field: &'static str) -> Result<u64, ConfigValueError> {
    let sig_frac = frac_part.trim_end_matches('0');
    if sig_frac.len() > exp as usize {
        return Err(invalid(field, ConfigValueErrorKind::InexactConversion));
    }
    let whole: u128 = int_part.parse().map_err(|_| invalid(field, ConfigValueErrorKind::Overflow))?;
    let whole_scaled = whole.checked_mul(10u128.pow(exp)).ok_or_else(|| invalid(field, ConfigValueErrorKind::Overflow))?;
    let frac_scaled = if sig_frac.is_empty() { 0 } else {
        let frac: u128 = sig_frac.parse().map_err(|_| invalid(field, ConfigValueErrorKind::Overflow))?;
        frac.checked_mul(10u128.pow(exp - sig_frac.len() as u32)).ok_or_else(|| invalid(field, ConfigValueErrorKind::Overflow))?
    };
    let total = whole_scaled.checked_add(frac_scaled).ok_or_else(|| invalid(field, ConfigValueErrorKind::Overflow))?;
    u64::try_from(total).map_err(|_| invalid(field, ConfigValueErrorKind::Overflow))
}
fn parse_amount(digits: &str, field: &'static str) -> Result<u64, ConfigValueError> {
    digits.parse().map_err(|_| invalid(field, ConfigValueErrorKind::Overflow))
}
fn convert_exact(amount: u64, source_factor: u64, native_factor: u64, field: &'static str)
    -> Result<u64, ConfigValueError> {
    let scaled = u128::from(amount) * u128::from(source_factor);
    if scaled % u128::from(native_factor) != 0 {
        return Err(invalid(field, ConfigValueErrorKind::InexactConversion));
    }
    u64::try_from(scaled / u128::from(native_factor))
        .map_err(|_| invalid(field, ConfigValueErrorKind::Overflow))
}
/// Capture-free owner function form; the owner supplies a static field label at the call site.
pub type ConfigResolverFn<T> = fn(
    raw: &Value, field: &'static str, context: &ConfigResolutionContext,
) -> Result<T, ConfigValueError>;
/// Owner-defined synchronous resolver. Object-safe for each fixed, owned `T`.
pub trait ConfigResolver<T: 'static>: Send + Sync + 'static {
    fn resolve(
        &self, raw: &Value, field: &'static str, context: &ConfigResolutionContext,
    ) -> Result<T, ConfigValueError>;
}
