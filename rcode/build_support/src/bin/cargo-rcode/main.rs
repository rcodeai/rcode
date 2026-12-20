//! Opt-in local composition launcher for `cargo rcode-preset` (`BLD-API-03`, `BLD-INV-05`).
//!
//! From the repository root, `cargo rcode-preset <command> <preset> [Cargo
//! options] [-- arguments]` selects an immediate authored preset, composes every
//! applicable direct `user_extensions/` crate into a generated project under
//! `presets/.local/<preset>/`, seeds a missing local lock from the authored
//! preset, publishes the generated manifest atomically, and launches the inner
//! Cargo invocation with a fixed manifest while preserving the caller's working
//! directory. `build` and `run` default to `--release`; `--dev` before `--`
//! selects the Cargo dev profile.

mod manifest;

use std::env;
use std::ffi::{OsStr, OsString};
use std::fmt;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::process::{self, Command};

const VARIANT_LOCK_FILE: &str = ".rcode-compose.lock";
const FEATURE_ENV_PREFIX: &str = "CARGO_FEATURE_";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Build,
    Run,
    Check,
    Test,
    Clippy,
    Doc,
    Tree,
    Clean,
}

impl Mode {
    fn parse(raw: &str) -> Option<Self> {
        match raw {
            "build" => Some(Self::Build),
            "run" => Some(Self::Run),
            "check" => Some(Self::Check),
            "test" => Some(Self::Test),
            "clippy" => Some(Self::Clippy),
            "doc" => Some(Self::Doc),
            "tree" => Some(Self::Tree),
            "clean" => Some(Self::Clean),
            _ => None,
        }
    }

    fn command(self) -> &'static str {
        match self {
            Self::Build => "build",
            Self::Run => "run",
            Self::Check => "check",
            Self::Test => "test",
            Self::Clippy => "clippy",
            Self::Doc => "doc",
            Self::Tree => "tree",
            Self::Clean => "clean",
        }
    }
}

#[derive(Debug)]
struct Invocation {
    mode: Mode,
    preset: String,
    cargo_args: Vec<OsString>,
}

#[derive(Debug)]
enum CliError {
    Usage(String),
    Failure(String),
}

impl CliError {
    fn exit_code(&self) -> i32 {
        match self {
            Self::Usage(_) => 2,
            Self::Failure(_) => 1,
        }
    }
}

impl fmt::Display for CliError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Usage(message) | Self::Failure(message) => formatter.write_str(message),
        }
    }
}

#[derive(Debug)]
struct VariantLock {
    _file: File,
}

impl VariantLock {
    fn acquire(variant_dir: &Path) -> Result<Self, CliError> {
        let lock_path = variant_dir.join(VARIANT_LOCK_FILE);
        let file = open_lock_file(&lock_path)?;
        match file.try_lock() {
            Ok(()) => Ok(Self { _file: file }),
            Err(TryLockError::WouldBlock) => Err(CliError::Failure(format!(
                "local variant '{}' is locked by another cargo rcode-preset invocation",
                variant_dir.display()
            ))),
            Err(TryLockError::Error(source)) => Err(CliError::Failure(format!(
                "failed to lock local variant '{}': {source}",
                variant_dir.display()
            ))),
        }
    }
}

fn main() {
    let args: Vec<OsString> = env::args_os().skip(1).collect();
    let outcome = (|| -> Result<i32, CliError> {
        let working_dir = env::current_dir().map_err(|source| {
            CliError::Failure(format!("failed to read current directory: {source}"))
        })?;
        let root = rcode_workspace_root()?;
        execute(&args, &root, &working_dir)
    })();

    match outcome {
        Ok(code) => process::exit(code),
        Err(error) => {
            eprintln!("cargo rcode-preset: {error}");
            process::exit(error.exit_code());
        }
    }
}

fn rcode_workspace_root() -> Result<PathBuf, CliError> {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    manifest_dir.parent().map(Path::to_path_buf).ok_or_else(|| {
        CliError::Failure(format!(
            "build_support manifest directory '{}' has no workspace root parent",
            manifest_dir.display()
        ))
    })
}

fn execute(args: &[OsString], root: &Path, working_dir: &Path) -> Result<i32, CliError> {
    let invocation = parse_args(args)?;
    let root = root.canonicalize().map_err(|source| {
        CliError::Failure(format!(
            "failed to resolve workspace root '{}': {source}",
            root.display()
        ))
    })?;
    let presets_root = resolve_presets_root(&root)?;
    let preset_dir = resolve_preset(&presets_root, &invocation.preset)?;

    let local_root = ensure_real_directory(&presets_root.join(".local"), "local composition root")?;
    if local_root.parent() != Some(presets_root.as_path())
        || local_root.file_name() != Some(OsStr::new(".local"))
    {
        return Err(CliError::Failure(format!(
            "local composition root '{}' escapes the presets directory",
            local_root.display()
        )));
    }

    let variant_dir =
        ensure_real_directory(&local_root.join(&invocation.preset), "local preset variant")?;
    if variant_dir.parent() != Some(local_root.as_path())
        || variant_dir.file_name() != Some(OsStr::new(invocation.preset.as_str()))
    {
        return Err(CliError::Failure(format!(
            "local preset variant '{}' escapes the local composition root",
            variant_dir.display()
        )));
    }

    reject_symlinks_in_variant(&variant_dir)?;
    let _lock = VariantLock::acquire(&variant_dir)?;
    reject_symlinks_in_variant(&variant_dir)?;

    let rendered = manifest::render(&root, &preset_dir).map_err(CliError::Failure)?;
    let manifest_path = publish_manifest(&variant_dir, &rendered)?;
    seed_lockfile(&variant_dir, &preset_dir)?;
    reject_symlinks_in_variant(&variant_dir)?;

    launch_cargo(
        invocation.mode,
        working_dir,
        &manifest_path,
        &invocation.cargo_args,
    )
}

fn parse_args(args: &[OsString]) -> Result<Invocation, CliError> {
    let Some(mode_arg) = args.first() else {
        return Err(usage_error());
    };
    let mode = match mode_arg.to_str().and_then(Mode::parse) {
        Some(mode) => mode,
        None => {
            return Err(CliError::Usage(format!(
                "unknown subcommand '{}'; {}",
                mode_arg.to_string_lossy(),
                usage_text()
            )));
        }
    };
    let Some(preset_arg) = args.get(1) else {
        return Err(usage_error());
    };
    let preset = validate_preset_name(preset_arg)?;
    let cargo_args = args[2..].to_vec();
    reject_path_overrides(&cargo_args)?;
    let cargo_args = resolve_profile_args(mode, cargo_args)?;
    Ok(Invocation {
        mode,
        preset,
        cargo_args,
    })
}

fn usage_text() -> &'static str {
    "usage: cargo rcode-preset <command> <preset> [Cargo options] [-- arguments]\n       commands: build, run, check, test, clippy, doc, tree, clean\n       build and run default to --release; use --dev before '--' for the dev profile"
}

fn usage_error() -> CliError {
    CliError::Usage(usage_text().to_owned())
}

fn validate_preset_name(raw: &OsStr) -> Result<String, CliError> {
    let Some(name) = raw.to_str() else {
        return Err(CliError::Usage(
            "preset name must be valid UTF-8".to_owned(),
        ));
    };
    let invalid = || {
        CliError::Usage(format!(
            "invalid preset name '{name}': expected an immediate authored preset directory name"
        ))
    };
    if name.is_empty()
        || name == "."
        || name == ".."
        || name == ".local"
        || name.contains('/')
        || name.contains('\\')
    {
        return Err(invalid());
    }
    let mut components = Path::new(name).components();
    match (components.next(), components.next()) {
        (Some(Component::Normal(component)), None) if component == OsStr::new(name) => {
            Ok(name.to_owned())
        }
        _ => Err(invalid()),
    }
}

fn reject_path_overrides(cargo_args: &[OsString]) -> Result<(), CliError> {
    let mut before_separator = true;
    for arg in cargo_args {
        if !before_separator {
            continue;
        }
        if arg == OsStr::new("--") {
            before_separator = false;
            continue;
        }
        if let Some(text) = arg.to_str() {
            if text == "--manifest-path" || text.starts_with("--manifest-path=") {
                return Err(CliError::Usage(
                    "--manifest-path is not accepted before '--': cargo rcode-preset always uses the generated local manifest"
                        .to_owned(),
                ));
            }
            if text == "--lockfile-path" || text.starts_with("--lockfile-path=") {
                return Err(CliError::Usage(
                    "--lockfile-path is not accepted before '--': cargo rcode-preset always uses the generated local Cargo.lock"
                        .to_owned(),
                ));
            }
        }
    }
    Ok(())
}

fn resolve_profile_args(mode: Mode, cargo_args: Vec<OsString>) -> Result<Vec<OsString>, CliError> {
    let separator = cargo_args.iter().position(|arg| arg == OsStr::new("--"));
    let prefix_end = separator.unwrap_or(cargo_args.len());
    let mut prefix = Vec::with_capacity(prefix_end + 1);
    let mut dev = false;
    let mut explicit_profile = false;
    let mut index = 0;

    while index < prefix_end {
        let arg = &cargo_args[index];
        if arg == OsStr::new("--dev") {
            dev = true;
            index += 1;
            continue;
        }
        if arg == OsStr::new("-r") || arg == OsStr::new("--release") {
            explicit_profile = true;
            prefix.push(arg.clone());
            index += 1;
            continue;
        }
        if arg == OsStr::new("--profile") {
            explicit_profile = true;
            prefix.push(arg.clone());
            index += 1;
            if index < prefix_end {
                prefix.push(cargo_args[index].clone());
                index += 1;
            }
            continue;
        }
        if arg
            .to_str()
            .is_some_and(|text| text.starts_with("--profile="))
        {
            explicit_profile = true;
        }
        prefix.push(arg.clone());
        index += 1;
    }

    if dev && explicit_profile {
        return Err(CliError::Usage(
            "--dev conflicts with --release, -r, or --profile".to_owned(),
        ));
    }
    if matches!(mode, Mode::Build | Mode::Run) && !dev && !explicit_profile {
        prefix.push(OsString::from("--release"));
    }
    if let Some(separator) = separator {
        prefix.extend(cargo_args[separator..].iter().cloned());
    }
    Ok(prefix)
}

fn resolve_presets_root(root: &Path) -> Result<PathBuf, CliError> {
    let raw = root.join("presets");
    let metadata = fs::symlink_metadata(&raw).map_err(|source| {
        CliError::Failure(format!(
            "failed to read presets directory '{}': {source}",
            raw.display()
        ))
    })?;
    if metadata.file_type().is_symlink() {
        return Err(CliError::Failure(format!(
            "presets directory '{}' must not be a symbolic link",
            raw.display()
        )));
    }
    if !metadata.is_dir() {
        return Err(CliError::Failure(format!(
            "presets path '{}' is not a directory",
            raw.display()
        )));
    }
    let canonical = raw.canonicalize().map_err(|source| {
        CliError::Failure(format!(
            "failed to resolve presets directory '{}': {source}",
            raw.display()
        ))
    })?;
    if !canonical.starts_with(root) {
        return Err(CliError::Failure(format!(
            "presets directory '{}' escapes the workspace root",
            canonical.display()
        )));
    }
    Ok(canonical)
}

fn resolve_preset(presets_root: &Path, name: &str) -> Result<PathBuf, CliError> {
    let candidate = presets_root.join(name);
    let metadata = match fs::symlink_metadata(&candidate) {
        Ok(metadata) => metadata,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
            return Err(CliError::Failure(format!(
                "preset '{name}' was not found in '{}'",
                presets_root.display()
            )));
        }
        Err(source) => {
            return Err(CliError::Failure(format!(
                "failed to inspect preset '{}': {source}",
                candidate.display()
            )));
        }
    };
    if metadata.file_type().is_symlink() {
        return Err(CliError::Failure(format!(
            "preset '{name}' must not be a symbolic link"
        )));
    }
    if !metadata.is_dir() {
        return Err(CliError::Failure(format!(
            "preset '{name}' is not a directory"
        )));
    }
    let canonical = candidate.canonicalize().map_err(|source| {
        CliError::Failure(format!(
            "failed to resolve preset '{}': {source}",
            candidate.display()
        ))
    })?;
    if canonical.parent() != Some(presets_root) || canonical.file_name() != Some(OsStr::new(name)) {
        return Err(CliError::Failure(format!(
            "preset '{name}' escapes the presets directory"
        )));
    }
    let manifest_path = canonical.join("Cargo.toml");
    let manifest_metadata = fs::symlink_metadata(&manifest_path).map_err(|source| {
        CliError::Failure(format!(
            "preset '{name}' has no readable Cargo.toml at '{}': {source}",
            manifest_path.display()
        ))
    })?;
    if manifest_metadata.file_type().is_symlink() || !manifest_metadata.is_file() {
        return Err(CliError::Failure(format!(
            "preset '{name}' Cargo.toml at '{}' must be a regular file",
            manifest_path.display()
        )));
    }
    Ok(canonical)
}

fn ensure_real_directory(path: &Path, label: &str) -> Result<PathBuf, CliError> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
            match fs::create_dir(path) {
                Ok(()) => {}
                Err(source) if source.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(source) => {
                    return Err(CliError::Failure(format!(
                        "failed to create {label} '{}': {source}",
                        path.display()
                    )));
                }
            }
            fs::symlink_metadata(path).map_err(|source| {
                CliError::Failure(format!(
                    "failed to inspect {label} '{}': {source}",
                    path.display()
                ))
            })?
        }
        Err(source) => {
            return Err(CliError::Failure(format!(
                "failed to inspect {label} '{}': {source}",
                path.display()
            )));
        }
    };
    if metadata.file_type().is_symlink() {
        return Err(CliError::Failure(format!(
            "{label} '{}' must not be a symbolic link",
            path.display()
        )));
    }
    if !metadata.is_dir() {
        return Err(CliError::Failure(format!(
            "{label} '{}' is not a directory",
            path.display()
        )));
    }
    path.canonicalize().map_err(|source| {
        CliError::Failure(format!(
            "failed to resolve {label} '{}': {source}",
            path.display()
        ))
    })
}

fn reject_symlinks_in_variant(variant_dir: &Path) -> Result<(), CliError> {
    let entries = fs::read_dir(variant_dir).map_err(|source| {
        CliError::Failure(format!(
            "failed to inspect local variant '{}': {source}",
            variant_dir.display()
        ))
    })?;
    for entry in entries {
        let entry = entry.map_err(|source| {
            CliError::Failure(format!(
                "failed to inspect entry in local variant '{}': {source}",
                variant_dir.display()
            ))
        })?;
        let file_type = entry.file_type().map_err(|source| {
            CliError::Failure(format!(
                "failed to inspect '{}': {source}",
                entry.path().display()
            ))
        })?;
        if file_type.is_symlink() {
            return Err(CliError::Failure(format!(
                "refusing symbolic link '{}' inside local variant '{}'",
                entry.path().display(),
                variant_dir.display()
            )));
        }
    }
    Ok(())
}

fn open_lock_file(path: &Path) -> Result<File, CliError> {
    let file = match OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)
    {
        Ok(file) => file,
        Err(source) if source.kind() == std::io::ErrorKind::AlreadyExists => {
            let metadata = fs::symlink_metadata(path).map_err(|source| {
                CliError::Failure(format!(
                    "failed to inspect variant lock '{}': {source}",
                    path.display()
                ))
            })?;
            if metadata.file_type().is_symlink() {
                return Err(CliError::Failure(format!(
                    "variant lock '{}' must not be a symbolic link",
                    path.display()
                )));
            }
            if !metadata.is_file() {
                return Err(CliError::Failure(format!(
                    "variant lock '{}' is not a regular file",
                    path.display()
                )));
            }
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
                .map_err(|source| {
                    CliError::Failure(format!(
                        "failed to open variant lock '{}': {source}",
                        path.display()
                    ))
                })?
        }
        Err(source) => {
            return Err(CliError::Failure(format!(
                "failed to create variant lock '{}': {source}",
                path.display()
            )));
        }
    };
    let metadata = file.metadata().map_err(|source| {
        CliError::Failure(format!(
            "failed to inspect variant lock '{}': {source}",
            path.display()
        ))
    })?;
    if !metadata.is_file() {
        return Err(CliError::Failure(format!(
            "variant lock '{}' is not a regular file",
            path.display()
        )));
    }
    Ok(file)
}

fn write_temp_file(variant_dir: &Path, prefix: &str, contents: &[u8]) -> Result<PathBuf, CliError> {
    let mut last_collision = None;
    for attempt in 0..1000u32 {
        let temp_path = variant_dir.join(format!("{prefix}-{}-{attempt}", process::id()));
        match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp_path)
        {
            Ok(mut file) => {
                let written = file.write_all(contents).and_then(|()| file.sync_all());
                drop(file);
                if let Err(source) = written {
                    let _ = fs::remove_file(&temp_path);
                    return Err(CliError::Failure(format!(
                        "failed to write temporary file '{}': {source}",
                        temp_path.display()
                    )));
                }
                return Ok(temp_path);
            }
            Err(source) if source.kind() == std::io::ErrorKind::AlreadyExists => {
                last_collision = Some(source);
            }
            Err(source) => {
                return Err(CliError::Failure(format!(
                    "failed to create temporary file '{}': {source}",
                    temp_path.display()
                )));
            }
        }
    }
    let detail = last_collision
        .map(|source| source.to_string())
        .unwrap_or_else(|| "no unique temporary name available".to_owned());
    Err(CliError::Failure(format!(
        "failed to create temporary file in '{}': {detail}",
        variant_dir.display()
    )))
}

fn publish_manifest(variant_dir: &Path, contents: &str) -> Result<PathBuf, CliError> {
    let destination = variant_dir.join("Cargo.toml");
    match fs::symlink_metadata(&destination) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() {
                return Err(CliError::Failure(format!(
                    "generated manifest '{}' must not be a symbolic link",
                    destination.display()
                )));
            }
            if !metadata.is_file() {
                return Err(CliError::Failure(format!(
                    "generated manifest '{}' is not a regular file",
                    destination.display()
                )));
            }
            let existing = fs::read(&destination).map_err(|source| {
                CliError::Failure(format!(
                    "failed to read generated manifest '{}': {source}",
                    destination.display()
                ))
            })?;
            if existing == contents.as_bytes() {
                return Ok(destination);
            }
        }
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(CliError::Failure(format!(
                "failed to inspect generated manifest '{}': {source}",
                destination.display()
            )));
        }
    }

    let temp_path = write_temp_file(variant_dir, ".Cargo.toml.tmp", contents.as_bytes())?;
    if let Err(source) = fs::rename(&temp_path, &destination) {
        let _ = fs::remove_file(&temp_path);
        return Err(CliError::Failure(format!(
            "failed to publish generated manifest '{}': {source}",
            destination.display()
        )));
    }
    Ok(destination)
}

fn seed_lockfile(variant_dir: &Path, preset_dir: &Path) -> Result<(), CliError> {
    let destination = variant_dir.join("Cargo.lock");
    match fs::symlink_metadata(&destination) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() {
                return Err(CliError::Failure(format!(
                    "local Cargo.lock '{}' must not be a symbolic link",
                    destination.display()
                )));
            }
            if !metadata.is_file() {
                return Err(CliError::Failure(format!(
                    "local Cargo.lock '{}' is not a regular file",
                    destination.display()
                )));
            }
            return Ok(());
        }
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(CliError::Failure(format!(
                "failed to inspect local Cargo.lock '{}': {source}",
                destination.display()
            )));
        }
    }

    let source_lock = preset_dir.join("Cargo.lock");
    let source_metadata = match fs::symlink_metadata(&source_lock) {
        Ok(metadata) => metadata,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(source) => {
            return Err(CliError::Failure(format!(
                "failed to inspect source preset Cargo.lock '{}': {source}",
                source_lock.display()
            )));
        }
    };
    if source_metadata.file_type().is_symlink() {
        return Err(CliError::Failure(format!(
            "source preset Cargo.lock '{}' must not be a symbolic link",
            source_lock.display()
        )));
    }
    if !source_metadata.is_file() {
        return Err(CliError::Failure(format!(
            "source preset Cargo.lock '{}' is not a regular file",
            source_lock.display()
        )));
    }
    let contents = fs::read(&source_lock).map_err(|source| {
        CliError::Failure(format!(
            "failed to read source preset Cargo.lock '{}': {source}",
            source_lock.display()
        ))
    })?;

    let temp_path = write_temp_file(variant_dir, ".Cargo.lock.tmp", &contents)?;
    let seeded = match fs::hard_link(&temp_path, &destination) {
        Ok(()) => Ok(()),
        Err(source) if source.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(source) => Err(CliError::Failure(format!(
            "failed to seed local Cargo.lock '{}': {source}",
            destination.display()
        ))),
    };
    let _ = fs::remove_file(&temp_path);
    seeded
}

fn launch_cargo(
    mode: Mode,
    working_dir: &Path,
    manifest_path: &Path,
    cargo_args: &[OsString],
) -> Result<i32, CliError> {
    let cargo = env::var_os("CARGO")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("cargo"));
    let mut command = Command::new(&cargo);
    command.current_dir(working_dir);
    command.arg(mode.command());
    command.arg("--manifest-path");
    command.arg(manifest_path);
    command.args(cargo_args);

    let inherited_feature_vars: Vec<OsString> = env::vars_os()
        .map(|(key, _)| key)
        .filter(|key| key.to_string_lossy().starts_with(FEATURE_ENV_PREFIX))
        .collect();
    for key in inherited_feature_vars {
        command.env_remove(key);
    }

    let status = command.status().map_err(|source| {
        CliError::Failure(format!(
            "failed to launch Cargo '{}': {source}",
            cargo.display()
        ))
    })?;
    Ok(status.code().unwrap_or(1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::TempDir;

    const SOURCE_MANIFEST: &str = r#"[package]
name = "demo"
version = "0.1.0"
edition = "2021"

[dependencies]
base-dep = { path = "../../libs/base" }

[build-dependencies]
rcode-build = { path = "../../build_support" }

[workspace]
"#;

    const SOURCE_LOCK: &str = r#"# This file is automatically @generated by Cargo.
# It is not intended for manual editing.
version = 4

[[package]]
name = "base-dep"
version = "0.1.0"

[[package]]
name = "demo"
version = "0.1.0"
dependencies = [
 "base-dep",
 "rcode-build",
]

[[package]]
name = "rcode-build"
version = "0.1.0"
"#;

    const SOURCE_MAIN: &str = r#"use std::process;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cwd = std::env::current_dir().expect("current directory");
    let profile = if cfg!(debug_assertions) { "debug" } else { "release" };
    let report = format!(
        "cwd={}\nargs={:?}\nbuild={}\nprofile={}\n",
        cwd.display(),
        args,
        env!("FIXTURE_BUILD_SCRIPT"),
        profile
    );
    std::fs::write("fixture-report.txt", report).expect("write fixture report");
    if args.first().map(String::as_str) == Some("exit7") {
        process::exit(7);
    }
}
"#;

    struct Fixture {
        root: TempDir,
    }

    impl Fixture {
        fn new() -> Self {
            let fixture = Self {
                root: TempDir::new().expect("create isolated fixture root"),
            };
            fixture.write("presets/demo/Cargo.toml", SOURCE_MANIFEST);
            fixture.write("presets/demo/Cargo.lock", SOURCE_LOCK);
            fixture.write(
                "presets/demo/build.rs",
                "fn main() {\n    rcode_build::generate_registry();\n}\n",
            );
            fixture.write("presets/demo/src/main.rs", SOURCE_MAIN);
            fixture.write(
                "build_support/Cargo.toml",
                r#"[package]
name = "rcode-build"
version = "0.1.0"
edition = "2021"
"#,
            );
            fixture.write(
                "build_support/src/lib.rs",
                r#"pub fn generate_registry() {
    println!("cargo:rustc-env=FIXTURE_BUILD_SCRIPT=relocated");
}
"#,
            );
            fixture.write(
                "libs/base/Cargo.toml",
                r#"[package]
name = "base-dep"
version = "0.1.0"
edition = "2021"
"#,
            );
            fixture.write(
                "libs/base/src/lib.rs",
                "pub fn value() -> &'static str {\n    \"base\"\n}\n",
            );
            fixture.write_extension("local_ext", "local-ext", true);
            fixture.write_extension("starter_template", "starter-template", true);
            fixture.write_extension("plain_dep", "plain-dep", false);
            fixture
        }

        fn path(&self, relative: &str) -> PathBuf {
            self.root.path().join(relative)
        }

        fn write(&self, relative: &str, contents: &str) {
            let path = self.path(relative);
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent).expect("create fixture directory");
            }
            fs::write(path, contents).expect("write fixture file");
        }

        fn write_extension(&self, directory: &str, package: &str, discoverable: bool) {
            let metadata = if discoverable {
                "\n[package.metadata.rcode]\nentry = \"create_extension\"\n"
            } else {
                ""
            };
            self.write(
                &format!("user_extensions/{directory}/Cargo.toml"),
                &format!(
                    r#"[package]
name = "{package}"
version = "0.1.0"
edition = "2021"
{metadata}
"#
                ),
            );
            self.write(
                &format!("user_extensions/{directory}/src/lib.rs"),
                "pub fn create_extension() {}\n",
            );
        }

        fn run(&self, args: &[&str]) -> Result<i32, CliError> {
            let args: Vec<OsString> = args.iter().map(OsString::from).collect();
            execute(&args, self.root.path(), self.root.path())
        }
    }

    fn os_args(values: &[&str]) -> Vec<OsString> {
        values.iter().map(OsString::from).collect()
    }

    #[test]
    fn parse_args_preserves_separator_and_program_arguments() {
        let invocation = parse_args(&os_args(&[
            "run",
            "demo",
            "--offline",
            "--",
            "--manifest-path",
            "two words",
        ]))
        .expect("parse run invocation");
        assert_eq!(invocation.mode, Mode::Run);
        assert_eq!(invocation.preset, "demo");
        assert_eq!(
            invocation.cargo_args,
            os_args(&[
                "--offline",
                "--release",
                "--",
                "--manifest-path",
                "two words"
            ])
        );
    }

    #[test]
    fn parse_args_rejects_manifest_and_lockfile_overrides_before_separator_only() {
        for (args, flag) in [
            (
                vec!["build", "demo", "--manifest-path", "other.toml"],
                "--manifest-path",
            ),
            (
                vec!["build", "demo", "--manifest-path=other.toml"],
                "--manifest-path",
            ),
            (
                vec!["run", "demo", "--offline", "--manifest-path", "other.toml"],
                "--manifest-path",
            ),
            (
                vec!["run", "demo", "--manifest-path=other.toml", "--", "program"],
                "--manifest-path",
            ),
            (
                vec!["build", "demo", "--lockfile-path", "other.lock"],
                "--lockfile-path",
            ),
            (
                vec!["build", "demo", "--lockfile-path=other.lock"],
                "--lockfile-path",
            ),
            (
                vec!["test", "demo", "--offline", "--lockfile-path", "other.lock"],
                "--lockfile-path",
            ),
        ] {
            let error = parse_args(&os_args(&args)).expect_err("reject path override");
            assert!(error.to_string().contains(flag), "{error}");
        }

        let invocation = parse_args(&os_args(&[
            "run",
            "demo",
            "--",
            "--manifest-path",
            "program-value",
            "--lockfile-path",
            "lock-value",
        ]))
        .expect("program separator permits path flags as program arguments");
        assert_eq!(
            invocation.cargo_args,
            os_args(&[
                "--release",
                "--",
                "--manifest-path",
                "program-value",
                "--lockfile-path",
                "lock-value",
            ])
        );
    }

    #[test]
    fn preset_name_rejects_path_escape_and_reserved_local_directory() {
        for name in [
            "",
            ".",
            "..",
            ".local",
            "../escape",
            "a/b",
            "a\\b",
            "/absolute",
        ] {
            let error =
                validate_preset_name(OsStr::new(name)).expect_err("reject unsafe preset name");
            assert!(error.to_string().contains("invalid preset name"), "{error}");
        }
        for name in ["chatbot", "minimal", "custom-preset", "custom_preset"] {
            assert_eq!(
                validate_preset_name(OsStr::new(name)).expect("accept preset name"),
                name
            );
        }
    }

    #[test]
    fn parse_args_accepts_all_supported_commands_and_help_lists_them() {
        for (raw, expected) in [
            ("build", Mode::Build),
            ("run", Mode::Run),
            ("check", Mode::Check),
            ("test", Mode::Test),
            ("clippy", Mode::Clippy),
            ("doc", Mode::Doc),
            ("tree", Mode::Tree),
            ("clean", Mode::Clean),
        ] {
            let invocation = parse_args(&os_args(&[raw, "demo", "--offline", "--", "extra"]))
                .unwrap_or_else(|error| panic!("parse {raw}: {error}"));
            assert_eq!(invocation.mode, expected);
            let expected_args: &[&str] = if matches!(expected, Mode::Build | Mode::Run) {
                &["--offline", "--release", "--", "extra"]
            } else {
                &["--offline", "--", "extra"]
            };
            assert_eq!(invocation.cargo_args, os_args(expected_args));
        }
        let usage = usage_text();
        assert!(usage.contains("cargo rcode-preset <command> <preset>"));
        assert!(usage.contains("--release"));
        assert!(usage.contains("--dev"));
        for command in [
            "build", "run", "check", "test", "clippy", "doc", "tree", "clean",
        ] {
            assert!(usage.contains(command), "{usage}");
        }
    }

    #[test]
    fn profile_defaults_helper_and_explicit_selection_rules() {
        assert_eq!(
            parse_args(&os_args(&["build", "demo", "--offline"]))
                .expect("build default")
                .cargo_args,
            os_args(&["--offline", "--release"])
        );
        assert_eq!(
            parse_args(&os_args(&["run", "demo", "--dev", "--offline"]))
                .expect("dev helper")
                .cargo_args,
            os_args(&["--offline"])
        );
        assert_eq!(
            parse_args(&os_args(&[
                "run",
                "demo",
                "--dev",
                "--",
                "--release",
                "--profile",
                "dev"
            ]))
            .expect("separator protects profile selectors")
            .cargo_args,
            os_args(&["--", "--release", "--profile", "dev"])
        );
        assert_eq!(
            parse_args(&os_args(&["run", "demo", "--", "--dev", "--release"]))
                .expect("after separator keeps default release")
                .cargo_args,
            os_args(&["--release", "--", "--dev", "--release"])
        );
        for args in [
            vec!["build", "demo", "--release"],
            vec!["build", "demo", "-r"],
            vec!["run", "demo", "--profile", "dev"],
            vec!["run", "demo", "--profile=dev"],
        ] {
            let invocation = parse_args(&os_args(&args)).expect("explicit profile");
            assert_eq!(invocation.cargo_args, os_args(&args[2..]));
        }
        for args in [
            vec!["run", "demo", "--dev", "--release"],
            vec!["build", "demo", "--dev", "-r"],
            vec!["build", "demo", "--dev", "--profile", "dev"],
            vec!["run", "demo", "--dev", "--profile=dev"],
        ] {
            let error = parse_args(&os_args(&args)).expect_err("reject profile conflict");
            assert!(error.to_string().contains("conflicts"), "{error}");
        }
    }

    #[test]
    fn missing_subcommand_or_preset_is_a_usage_error() {
        assert!(matches!(parse_args(&[]), Err(CliError::Usage(_))));
        assert!(matches!(
            parse_args(&os_args(&["build"])),
            Err(CliError::Usage(_))
        ));
        assert!(matches!(
            parse_args(&os_args(&["unknown", "demo"])),
            Err(CliError::Usage(_))
        ));
    }

    #[test]
    fn offline_fixture_composes_builds_runs_and_preserves_sources() {
        let fixture = Fixture::new();
        let source_manifest_path = fixture.path("presets/demo/Cargo.toml");
        let source_manifest = fs::read(&source_manifest_path).expect("read source manifest");
        let source_lock_path = fixture.path("presets/demo/Cargo.lock");
        let source_main_path = fixture.path("presets/demo/src/main.rs");
        let source_build_path = fixture.path("presets/demo/build.rs");
        let source_main = fs::read(&source_main_path).expect("read source main");
        let source_build = fs::read(&source_build_path).expect("read source build script");

        assert_eq!(
            fixture
                .run(&["build", "demo", "--offline", "--quiet"])
                .expect("build generated fixture"),
            0
        );

        let variant_manifest_path = fixture.path("presets/.local/demo/Cargo.toml");
        let variant_manifest =
            fs::read_to_string(&variant_manifest_path).expect("read generated manifest");
        assert!(variant_manifest.contains("local-ext"));
        assert!(variant_manifest.contains("user_extensions/local_ext"));
        assert!(!variant_manifest.contains("starter-template"));
        assert!(!variant_manifest.contains("plain-dep"));
        let canonical_root = fixture
            .root
            .path()
            .canonicalize()
            .expect("canonical fixture root");
        assert!(
            !variant_manifest.contains(&canonical_root.display().to_string()),
            "generated manifest must use relative paths: {variant_manifest}"
        );

        let variant_lock_path = fixture.path("presets/.local/demo/Cargo.lock");
        let variant_lock =
            fs::read_to_string(&variant_lock_path).expect("read independent variant lock");
        assert!(variant_lock.contains("name = \"local-ext\""));
        assert!(!variant_lock.contains("name = \"starter-template\""));
        assert!(!variant_lock.contains("name = \"plain-dep\""));
        assert_ne!(
            variant_lock.as_str(),
            SOURCE_LOCK,
            "Cargo updates the seeded local lock for the composed graph"
        );

        assert_eq!(
            fs::read(&source_manifest_path).expect("read preserved manifest"),
            source_manifest
        );
        assert_eq!(
            fs::read_to_string(&source_lock_path).expect("read preserved source lock"),
            SOURCE_LOCK
        );
        assert_eq!(
            fs::read(&source_main_path).expect("read preserved main"),
            source_main
        );
        assert_eq!(
            fs::read(&source_build_path).expect("read preserved build script"),
            source_build
        );
        assert!(!fixture.path("presets/demo/target").exists());

        assert_eq!(
            fixture
                .run(&["build", "demo", "--offline", "--locked", "--quiet"])
                .expect("rebuild from independent lockfile"),
            0
        );
        assert_eq!(
            fs::read_to_string(&variant_manifest_path).expect("read deterministic manifest"),
            variant_manifest
        );

        fs::remove_dir_all(fixture.path("user_extensions/local_ext"))
            .expect("remove local extension");
        assert_eq!(
            fixture
                .run(&["build", "demo", "--offline", "--quiet"])
                .expect("rebuild after extension removal"),
            0
        );
        let manifest_after_removal =
            fs::read_to_string(&variant_manifest_path).expect("read manifest after removal");
        assert!(!manifest_after_removal.contains("local-ext"));
        assert!(!manifest_after_removal.contains("user_extensions/local_ext"));
        assert_eq!(
            fs::read(&source_manifest_path).expect("read source manifest after removal"),
            source_manifest
        );

        let report_path = fixture.path("fixture-report.txt");
        let _ = fs::remove_file(&report_path);
        assert_eq!(
            fixture
                .run(&[
                    "run",
                    "demo",
                    "--offline",
                    "--quiet",
                    "--",
                    "alpha",
                    "two words",
                    "--manifest-path",
                    "program-value",
                    "--lockfile-path",
                    "program-lock",
                ])
                .expect("run generated fixture"),
            0
        );
        let report = fs::read_to_string(&report_path).expect("read fixture report from cwd");
        assert!(
            report.contains(&format!("cwd={}\n", canonical_root.display())),
            "child must preserve the invoking working directory: {report}"
        );
        assert!(
            report.contains(
                "args=[\"alpha\", \"two words\", \"--manifest-path\", \"program-value\", \"--lockfile-path\", \"program-lock\"]"
            ),
            "program arguments must be forwarded exactly: {report}"
        );
        assert!(
            report.contains("build=relocated"),
            "source build script must run for the generated project: {report}"
        );
        assert!(
            report.contains("profile=release"),
            "run must default to release: {report}"
        );

        assert_eq!(
            fixture
                .run(&["run", "demo", "--offline", "--quiet", "--", "exit7"])
                .expect("run fixture with nonzero exit status"),
            7
        );
    }

    #[test]
    fn fixture_profiles_default_release_dev_helper_and_explicit_selectors() {
        let fixture = Fixture::new();
        let report_path = fixture.path("fixture-report.txt");

        assert_eq!(
            fixture
                .run(&["run", "demo", "--offline", "--quiet"])
                .expect("default release run"),
            0
        );
        let report = fs::read_to_string(&report_path).expect("read release report");
        assert!(report.contains("profile=release"), "{report}");

        assert_eq!(
            fixture
                .run(&["run", "demo", "--offline", "--quiet", "--dev"])
                .expect("dev helper run"),
            0
        );
        let report = fs::read_to_string(&report_path).expect("read dev report");
        assert!(report.contains("profile=debug"), "{report}");

        for (selector, expected) in [
            (vec!["--release"], "profile=release"),
            (vec!["-r"], "profile=release"),
            (vec!["--profile", "dev"], "profile=debug"),
            (vec!["--profile=dev"], "profile=debug"),
        ] {
            let mut args = vec!["run", "demo", "--offline", "--quiet"];
            args.extend(selector);
            assert_eq!(
                fixture.run(&args).expect("explicit profile run"),
                0,
                "selector {args:?}"
            );
            let report = fs::read_to_string(&report_path).expect("read explicit profile report");
            assert!(report.contains(expected), "{report}");
        }

        assert_eq!(
            fixture
                .run(&[
                    "run",
                    "demo",
                    "--offline",
                    "--quiet",
                    "--",
                    "--dev",
                    "--release",
                    "--profile",
                    "dev",
                ])
                .expect("program arguments after separator"),
            0
        );
        let report = fs::read_to_string(&report_path).expect("read separator report");
        assert!(report.contains("profile=release"), "{report}");
        assert!(
            report.contains("args=[\"--dev\", \"--release\", \"--profile\", \"dev\"]"),
            "{report}"
        );
    }

    #[test]
    fn cli_rejects_manifest_override_and_escape_before_creating_variant() {
        let fixture = Fixture::new();
        for args in [
            vec!["build", "demo", "--manifest-path", "other.toml"],
            vec!["build", "demo", "--manifest-path=other.toml"],
            vec!["build", "demo", "--lockfile-path", "other.lock"],
            vec!["build", "demo", "--lockfile-path=other.lock"],
            vec!["build", "../outside"],
            vec!["run", "/absolute"],
        ] {
            let error = fixture.run(&args).expect_err("reject invalid invocation");
            assert!(matches!(error, CliError::Usage(_)), "{error}");
        }
        assert!(!fixture.path("presets/.local").exists());
    }

    #[test]
    fn missing_local_lock_is_seeded_from_source_and_existing_lock_is_never_refreshed() {
        let fixture = Fixture::new();
        let source_lock_path = fixture.path("presets/demo/Cargo.lock");
        let variant_lock_path = fixture.path("presets/.local/demo/Cargo.lock");
        fs::remove_dir_all(fixture.path("user_extensions/local_ext"))
            .expect("remove local extension so source lock matches");

        assert_eq!(
            fixture
                .run(&["build", "demo", "--offline", "--locked", "--quiet"])
                .expect("--locked uses seeded source lock"),
            0
        );
        assert_eq!(
            fs::read_to_string(&variant_lock_path).expect("read seeded lock"),
            SOURCE_LOCK
        );
        assert_eq!(
            fs::read_to_string(&source_lock_path).expect("read source lock"),
            SOURCE_LOCK
        );

        fixture.write("presets/demo/Cargo.lock", "redirected source lock\n");
        assert_eq!(
            fixture
                .run(&["build", "demo", "--offline", "--locked", "--quiet"])
                .expect("existing local lock is not refreshed"),
            0
        );
        assert_eq!(
            fs::read_to_string(&variant_lock_path).expect("read unchanged local lock"),
            SOURCE_LOCK
        );
        assert_eq!(
            fs::read_to_string(&source_lock_path).expect("read untouched source lock"),
            "redirected source lock\n"
        );

        fixture.write("presets/demo/Cargo.lock", SOURCE_LOCK);
        fs::remove_file(&variant_lock_path).expect("remove local lock");
        assert_eq!(
            fixture
                .run(&["build", "demo", "--frozen", "--quiet"])
                .expect("seed and honor --frozen against local copy"),
            0
        );
        assert_eq!(
            fs::read_to_string(&variant_lock_path).expect("read reseeded lock"),
            SOURCE_LOCK
        );
    }

    #[test]
    fn lockfile_seed_copies_once_and_never_refreshes() {
        let root = TempDir::new().expect("create seed root");
        let variant = root.path().join("variant");
        let preset = root.path().join("preset");
        fs::create_dir(&variant).expect("create variant");
        fs::create_dir(&preset).expect("create preset");
        seed_lockfile(&variant, &preset).expect("no source lock means nothing to seed");
        assert!(!variant.join("Cargo.lock").exists());

        fs::write(preset.join("Cargo.lock"), "source-one\n").expect("write source lock one");
        seed_lockfile(&variant, &preset).expect("seed missing local lock");
        assert_eq!(
            fs::read_to_string(variant.join("Cargo.lock")).expect("read seeded lock"),
            "source-one\n"
        );

        fs::write(preset.join("Cargo.lock"), "source-two\n").expect("write source lock two");
        seed_lockfile(&variant, &preset).expect("keep existing local lock");
        assert_eq!(
            fs::read_to_string(variant.join("Cargo.lock")).expect("read retained lock"),
            "source-one\n"
        );
    }

    #[test]
    fn conflicting_user_extension_is_rejected_without_publishing_manifest() {
        let fixture = Fixture::new();
        fixture.write_extension("conflict", "base-dep", true);
        let error = fixture
            .run(&["build", "demo", "--offline"])
            .expect_err("reject conflicting user extension");
        assert!(error.to_string().contains("conflict"), "{error}");
        assert!(!fixture.path("presets/.local/demo/Cargo.toml").exists());
    }

    #[test]
    fn overlapping_writer_is_rejected_by_per_variant_lock() {
        let root = TempDir::new().expect("create lock root");
        let variant = root.path().join("variant");
        fs::create_dir(&variant).expect("create variant directory");

        let first = VariantLock::acquire(&variant).expect("acquire first lock");
        let second = VariantLock::acquire(&variant).expect_err("reject overlapping writer");
        assert!(second.to_string().contains("locked"), "{second}");
        drop(first);

        let third = VariantLock::acquire(&variant).expect("reacquire released lock");
        drop(third);
    }

    #[cfg(unix)]
    #[test]
    fn symlinks_under_local_are_rejected_without_touching_targets() {
        use std::os::unix::fs::symlink;

        let fixture = Fixture::new();
        let outside = TempDir::new().expect("create outside directory");

        symlink(outside.path(), fixture.path("presets/.local")).expect("create local symlink");
        let error = fixture
            .run(&["build", "demo", "--offline"])
            .expect_err("reject symlinked local root");
        assert!(error.to_string().contains("symbolic link"), "{error}");
        assert!(!outside.path().join("demo").exists());
        fs::remove_file(fixture.path("presets/.local")).expect("remove local symlink");

        fs::create_dir(fixture.path("presets/.local")).expect("create local root");
        symlink(outside.path(), fixture.path("presets/.local/demo"))
            .expect("create variant symlink");
        let error = fixture
            .run(&["build", "demo", "--offline"])
            .expect_err("reject symlinked variant");
        assert!(error.to_string().contains("symbolic link"), "{error}");
        fs::remove_file(fixture.path("presets/.local/demo")).expect("remove variant symlink");

        let sentinel = outside.path().join("sentinel.toml");
        fs::write(&sentinel, "untouched").expect("write sentinel");
        fs::create_dir(fixture.path("presets/.local/demo")).expect("create variant directory");
        symlink(&sentinel, fixture.path("presets/.local/demo/Cargo.toml"))
            .expect("create manifest symlink");
        let error = fixture
            .run(&["build", "demo", "--offline"])
            .expect_err("reject symlinked variant entry");
        assert!(error.to_string().contains("symbolic link"), "{error}");
        assert_eq!(
            fs::read_to_string(&sentinel).expect("read sentinel"),
            "untouched"
        );

        fs::remove_file(fixture.path("presets/.local/demo/Cargo.toml"))
            .expect("remove manifest symlink");
        symlink(&sentinel, fixture.path("presets/.local/demo/Cargo.lock"))
            .expect("create lock symlink");
        let error = fixture
            .run(&["build", "demo", "--offline"])
            .expect_err("reject symlinked local lock");
        assert!(error.to_string().contains("symbolic link"), "{error}");
        assert_eq!(
            fs::read_to_string(&sentinel).expect("read sentinel"),
            "untouched"
        );
        fs::remove_file(fixture.path("presets/.local/demo/Cargo.lock"))
            .expect("remove lock symlink");
        fs::remove_dir(fixture.path("presets/.local/demo")).expect("remove empty variant");

        fs::remove_file(fixture.path("presets/demo/Cargo.lock")).expect("remove source lock");
        symlink(&sentinel, fixture.path("presets/demo/Cargo.lock"))
            .expect("create source lock symlink");
        let error = fixture
            .run(&["build", "demo", "--offline"])
            .expect_err("reject symlinked source lock");
        assert!(error.to_string().contains("symbolic link"), "{error}");
        assert_eq!(
            fs::read_to_string(&sentinel).expect("read sentinel"),
            "untouched"
        );
        assert!(!fixture.path("presets/.local/demo/Cargo.lock").exists());
    }
}
