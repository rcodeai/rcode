//! Thin offline integration fixture for `BLD-ACC-03`.
//!
//! Builds a temporary binary crate against local path, renamed, and optional
//! feature-gated mock extension crates. The binary calls
//! `rcode_build::generate_registry()` from its build script and prints the
//! extensions that the generated registry actually registered, proving that
//! discovery follows Cargo's resolved direct dependencies. The mock
//! `rcode-core` stub keeps this test independent of sibling crates
//! (`CTR-INV-07`); it models the required checkpoint participation
//! declaration (`CORE-API-09`) so every generated mock extension explicitly
//! declares `Stateless` participation.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use tempfile::TempDir;

struct Fixture {
    root: TempDir,
}

impl Fixture {
    fn new() -> Self {
        let root = TempDir::new().expect("create isolated fixture directory");
        let fixture = Self { root };
        fixture.write_tree();
        fixture
    }

    fn path(&self, relative: &str) -> PathBuf {
        self.root.path().join(relative)
    }

    fn write(&self, relative: &str, contents: &str) {
        let path = self.path(relative);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).expect("create fixture source directory");
        }
        fs::write(path, contents).expect("write fixture file");
    }

    fn write_tree(&self) {
        let build_support = Path::new(env!("CARGO_MANIFEST_DIR"));
        let build_support_path = toml_path(build_support);

        self.write(
            "Cargo.toml",
            &format!(
                r#"[package]
name = "registry-fixture"
version = "0.0.0"
edition = "2021"

[features]
with_optional = ["dep:mock_optional"]

[dependencies]
rcode_core = {{ path = "stub_core", package = "rcode-core" }}
mock-basic-ext = {{ path = "ext_basic" }}
renamed = {{ package = "mock-renamed-ext", path = "ext_renamed" }}
mock_optional = {{ package = "mock-optional-ext", path = "ext_optional", optional = true }}

[build-dependencies]
rcode-build = {{ path = "{build_support_path}" }}

[workspace]
"#
            ),
        );
        self.write(
            "build.rs",
            r#"fn main() {
    rcode_build::generate_registry().expect("generate extension registry");
}
"#,
        );
        self.write(
            "src/main.rs",
            r#"include!(concat!(env!("OUT_DIR"), "/generated_registry.rs"));

fn main() {
    let registry = build_generated_registry().expect("build generated registry");
    let mut names: Vec<String> = registry
        .iter()
        .map(|extension| extension.name().to_owned())
        .collect();
    names.sort();
    println!("REGISTERED={}", names.join(","));
}
"#,
        );

        self.write("stub_core/Cargo.toml", STUB_CORE_MANIFEST);
        self.write("stub_core/src/lib.rs", STUB_CORE);

        self.write_extension("ext_basic", "mock-basic-ext", "basic");
        self.write_extension("ext_renamed", "mock-renamed-ext", "renamed");
        self.write_extension("ext_optional", "mock-optional-ext", "optional");
    }

    fn write_extension(&self, directory: &str, package: &str, extension_name: &str) {
        self.write(
            &format!("{directory}/Cargo.toml"),
            &format!(
                r#"[package]
name = "{package}"
version = "0.0.0"
edition = "2021"

[package.metadata.rcode]
entry = "create_extension"

[dependencies]
rcode_core = {{ path = "../stub_core", package = "rcode-core" }}
"#
            ),
        );
        self.write(
            &format!("{directory}/src/lib.rs"),
            &format!(
                r#"use std::sync::Arc;

struct MockExtension;

impl rcode_core::Extension for MockExtension {{
    fn name(&self) -> &str {{
        "{extension_name}"
    }}

    fn checkpoint_participation(&self) -> rcode_core::CheckpointParticipation {{
        rcode_core::CheckpointParticipation::Stateless
    }}
}}

pub fn create_extension() -> rcode_core::CoreResult<Arc<dyn rcode_core::Extension>> {{
    Ok(Arc::new(MockExtension))
}}
"#
            ),
        );
    }

    fn generate_lockfile(&self) {
        let mut command = Command::new(cargo_path());
        command
            .current_dir(self.root.path())
            .args(["generate-lockfile", "--offline"]);
        run_cargo(command, "generate-lockfile");
    }

    fn registered_extensions(&self, label: &str, feature_args: &[&str]) -> String {
        let target_dir = self.path(&format!("target-{label}"));
        let mut command = Command::new(cargo_path());
        command
            .current_dir(self.root.path())
            .args([
                "run",
                "--quiet",
                "--offline",
                "--locked",
                "--package",
                "registry-fixture",
                "--target-dir",
            ])
            .arg(&target_dir)
            .args(feature_args);
        let output = run_cargo(command, label);
        let stdout = String::from_utf8(output.stdout).expect("fixture stdout is UTF-8");
        stdout
            .lines()
            .find(|line| line.starts_with("REGISTERED="))
            .unwrap_or_else(|| panic!("fixture did not print REGISTERED line; stdout: {stdout}"))
            .to_owned()
    }
}

#[test]
fn generated_registry_matches_the_active_direct_dependencies() {
    let fixture = Fixture::new();
    fixture.generate_lockfile();

    assert_eq!(
        fixture.registered_extensions("default", &[]),
        "REGISTERED=basic,renamed"
    );
    assert_eq!(
        fixture.registered_extensions("optional", &["--features", "with_optional"]),
        "REGISTERED=basic,optional,renamed"
    );
}

fn cargo_path() -> PathBuf {
    std::env::var_os("CARGO")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("cargo"))
}

fn run_cargo(mut command: Command, context: &str) -> Output {
    // Keep the fixture's feature selection fully owned by the nested Cargo
    // invocation; never let the test process's environment leak feature flags.
    let inherited_feature_vars: Vec<std::ffi::OsString> = std::env::vars_os()
        .map(|(key, _)| key)
        .filter(|key| key.to_string_lossy().starts_with("CARGO_FEATURE_"))
        .collect();
    for key in inherited_feature_vars {
        command.env_remove(key);
    }

    let output = command
        .output()
        .unwrap_or_else(|error| panic!("failed to spawn cargo ({context}): {error}"));
    assert!(
        output.status.success(),
        "cargo {context} failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn toml_path(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

const STUB_CORE_MANIFEST: &str = r#"[package]
name = "rcode-core"
version = "0.0.0"
edition = "2021"
"#;

const STUB_CORE: &str = r#"use std::sync::Arc;

#[derive(Debug)]
pub struct CoreError;

impl std::fmt::Display for CoreError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("core error")
    }
}

impl std::error::Error for CoreError {}

pub type CoreResult<T> = std::result::Result<T, CoreError>;

/// Minimal stand-in for the core checkpoint participation declaration
/// (`CORE-API-09`): every mock extension in this fixture owns no state.
pub enum CheckpointParticipation {
    Stateless,
}

pub trait Extension: Send + Sync {
    fn name(&self) -> &str;
    fn checkpoint_participation(&self) -> CheckpointParticipation;
}

#[derive(Default)]
pub struct ExtensionRegistry {
    extensions: Vec<Arc<dyn Extension>>,
}

impl ExtensionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, extension: Arc<dyn Extension>) -> CoreResult<()> {
        if self
            .extensions
            .iter()
            .any(|existing| existing.name() == extension.name())
        {
            return Err(CoreError);
        }
        self.extensions.push(extension);
        Ok(())
    }

    pub fn iter(&self) -> impl Iterator<Item = &Arc<dyn Extension>> {
        self.extensions.iter()
    }
}
"#;
