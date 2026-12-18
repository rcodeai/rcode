//! Build-time static extension discovery for rcode presets and user binaries.
//!
//! `rcode-build` runs from a binary crate's `build.rs`, inspects only its
//! resolved direct dependencies through offline, locked Cargo metadata, and
//! writes deterministic registration code that the binary `include!`s.
//!
//! Spec: `BLD-API-02`, `BLD-INV-01..04`.

mod env;
mod error;
mod metadata;
mod render;
mod syntax;

#[cfg(test)]
mod test_support;

use std::error::Error;
use std::fs;
use std::path::Path;

use error::BuildError;

/// Configuration for [`generate_registry_with`] (`BLD-API-02`).
#[derive(Debug, Clone)]
pub struct BuildOptions {
    /// Output filename inside `OUT_DIR`. Defaults to `"generated_registry.rs"`.
    pub output_file: String,
    /// Generated function name. Defaults to `"build_generated_registry"`.
    pub fn_name: String,
    /// Exact Cargo package names to omit from registration. Defaults to empty.
    pub excluded_packages: Vec<String>,
}

impl Default for BuildOptions {
    fn default() -> Self {
        Self {
            output_file: "generated_registry.rs".to_owned(),
            fn_name: "build_generated_registry".to_owned(),
            excluded_packages: Vec::new(),
        }
    }
}

/// Convenience entry point for `build.rs` using [`BuildOptions::default()`].
///
/// # Errors
///
/// Returns a descriptive error when required Cargo build-script environment
/// variables are missing, metadata resolution fails, a dependency declares
/// malformed `[package.metadata.rcode]`, or the generated file cannot be written.
pub fn generate_registry() -> Result<(), Box<dyn Error>> {
    let options = BuildOptions::default();
    generate_registry_with(&options)
}

/// Configurable entry point for custom output filenames, function names, or
/// package exclusions.
///
/// # Errors
///
/// See [`generate_registry`].
pub fn generate_registry_with(options: &BuildOptions) -> Result<(), Box<dyn Error>> {
    let build_env = env::BuildEnv::from_process()?;
    run(&build_env, options)?;
    Ok(())
}

fn run(build_env: &env::BuildEnv, options: &BuildOptions) -> Result<(), BuildError> {
    render::validate_options(options)?;

    // Two-phase metadata: the first, dependency-free pass exposes the current
    // package's `[features]` table needed to reconstruct exact feature names;
    // the second pass resolves the graph for that selection (`BLD-INV-02`).
    let manifest_metadata = metadata::load_manifest_metadata(build_env)?;
    let root_package = metadata::find_root_package(&manifest_metadata, &build_env.manifest_dir)?;
    let active_features = env::active_feature_names(root_package, &build_env.feature_vars);

    let resolved_metadata = metadata::load_resolved_metadata(build_env, &active_features)?;
    let discovery = metadata::discover(
        &resolved_metadata,
        &build_env.manifest_dir,
        &options.excluded_packages,
    )?;

    let source = render::render_registry(&options.fn_name, &discovery.extensions);
    let output_path = build_env.out_dir.join(&options.output_file);
    if let Some(parent) = output_path.parent() {
        create_parent_directory(parent)?;
    }
    fs::write(&output_path, source).map_err(|source| BuildError::Write {
        path: output_path,
        source,
    })?;

    // Emit only after successful generation so a failed build never reports a
    // stale rerun set (`BLD-INV-04`).
    for directive in render::rerun_directives(&discovery) {
        println!("{directive}");
    }

    Ok(())
}

fn create_parent_directory(parent: &Path) -> Result<(), BuildError> {
    fs::create_dir_all(parent).map_err(|source| BuildError::Write {
        path: parent.to_path_buf(),
        source,
    })
}
