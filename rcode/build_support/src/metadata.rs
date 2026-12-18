//! Offline Cargo metadata resolution and direct-dependency discovery.
//!
//! Spec: `BLD-API-01`, `BLD-INV-01`, `BLD-INV-02`, `BLD-INV-04`.

use std::path::Path;

use cargo_metadata::{CargoOpt, DependencyKind, Metadata, MetadataCommand, NodeDep, Package, TargetKind};
use serde::Deserialize;

use crate::env::BuildEnv;
use crate::error::BuildError;
use crate::syntax;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ExtensionSpec {
    /// Resolved Rust crate identifier (Cargo rename or library crate name,
    /// normalized from `-` to `_`).
    pub(crate) crate_ident: String,
    /// Validated `::`-separated path to the factory function.
    pub(crate) entry: String,
    pub(crate) package: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Discovery {
    /// Extensions sorted lexicographically by `crate_ident` (`BLD-INV-01`).
    pub(crate) extensions: Vec<ExtensionSpec>,
    pub(crate) root_manifest_path: String,
    pub(crate) lockfile_path: String,
    /// Manifests of every active normal direct dependency, sorted and unique.
    pub(crate) inspected_manifest_paths: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct RcodeMetadata {
    #[serde(default = "default_entry")]
    entry: String,
}

fn default_entry() -> String {
    "create_extension".to_owned()
}

/// Loads unresolved metadata to read the current package's `[features]` table,
/// which is needed to reconstruct hyphenated feature names (`BLD-INV-02`).
pub(crate) fn load_manifest_metadata(build_env: &BuildEnv) -> Result<Metadata, BuildError> {
    let mut command = base_command(build_env);
    command.no_deps();
    command.exec().map_err(|source| BuildError::Metadata {
        context: format!("manifest metadata for '{}'", build_env.manifest_path().display()),
        source,
    })
}

/// Resolves the dependency graph for the active feature selection and target
/// platform using offline, locked Cargo metadata (`BLD-INV-02`).
pub(crate) fn load_resolved_metadata(
    build_env: &BuildEnv,
    features: &[String],
) -> Result<Metadata, BuildError> {
    let mut command = base_command(build_env);
    command.features(CargoOpt::NoDefaultFeatures);
    if !features.is_empty() {
        command.features(CargoOpt::SomeFeatures(features.to_vec()));
    }
    command.other_options(vec![
        "--offline".to_owned(),
        "--locked".to_owned(),
        "--filter-platform".to_owned(),
        build_env.target.clone(),
    ]);
    command.exec().map_err(|source| BuildError::Metadata {
        context: format!("resolved metadata for '{}'", build_env.manifest_path().display()),
        source,
    })
}

fn base_command(build_env: &BuildEnv) -> MetadataCommand {
    let mut command = MetadataCommand::new();
    if let Some(cargo) = &build_env.cargo {
        command.cargo_path(cargo.clone());
    }
    command.manifest_path(build_env.manifest_path());
    command.current_dir(build_env.manifest_dir.clone());
    command.other_options(vec!["--offline".to_owned(), "--locked".to_owned()]);
    command
}

/// Finds the package Cargo is currently compiling, identified by
/// `CARGO_MANIFEST_DIR` rather than by workspace root resolution.
pub(crate) fn find_root_package<'a>(
    metadata: &'a Metadata,
    manifest_dir: &Path,
) -> Result<&'a Package, BuildError> {
    let expected = manifest_dir.join("Cargo.toml");
    metadata
        .packages
        .iter()
        .find(|package| paths_match(package.manifest_path.as_std_path(), &expected))
        .ok_or_else(|| BuildError::RootPackageNotFound {
            manifest_path: expected.display().to_string(),
        })
}

fn paths_match(candidate: &Path, expected: &Path) -> bool {
    if candidate == expected {
        return true;
    }
    match (candidate.canonicalize(), expected.canonicalize()) {
        (Ok(candidate), Ok(expected)) => candidate == expected,
        _ => false,
    }
}

/// Discovers active direct dependencies that declare `[package.metadata.rcode]`
/// (`BLD-API-01`, `BLD-INV-01`, `BLD-INV-02`, `BLD-INV-04`).
pub(crate) fn discover(
    metadata: &Metadata,
    manifest_dir: &Path,
    excluded_packages: &[String],
) -> Result<Discovery, BuildError> {
    let root = find_root_package(metadata, manifest_dir)?;
    let resolve = metadata
        .resolve
        .as_ref()
        .ok_or(BuildError::MissingResolve)?;
    let root_node = resolve
        .nodes
        .iter()
        .find(|node| node.id == root.id)
        .ok_or_else(|| BuildError::MissingRootNode {
            package: root.name.clone(),
        })?;

    let mut inspected_manifest_paths = Vec::new();
    let mut extensions = Vec::new();

    for dependency in &root_node.deps {
        if !is_active_normal_dependency(dependency) {
            continue;
        }

        let package = metadata
            .packages
            .iter()
            .find(|package| package.id == dependency.pkg)
            .ok_or_else(|| BuildError::MissingDependencyPackage {
                dependency: dependency.name.clone(),
                package_id: dependency.pkg.repr.clone(),
            })?;

        inspected_manifest_paths.push(package.manifest_path.to_string());
        if excluded_packages.contains(&package.name) {
            continue;
        }

        let Some(rcode) = parse_rcode_metadata(package)? else {
            continue;
        };

        require_library_target(package)?;
        let crate_ident = resolve_crate_ident(&dependency.name, package)?;

        extensions.push(ExtensionSpec {
            crate_ident,
            entry: rcode.entry,
            package: package.name.clone(),
        });
    }

    inspected_manifest_paths.sort();
    inspected_manifest_paths.dedup();

    extensions.sort_by(|left, right| {
        left.crate_ident
            .cmp(&right.crate_ident)
            .then_with(|| left.package.cmp(&right.package))
    });
    for pair in extensions.windows(2) {
        if pair[0].crate_ident == pair[1].crate_ident {
            return Err(BuildError::DuplicateCrateIdent {
                crate_ident: pair[0].crate_ident.clone(),
                first: pair[0].package.clone(),
                second: pair[1].package.clone(),
            });
        }
    }

    Ok(Discovery {
        extensions,
        root_manifest_path: root.manifest_path.to_string(),
        lockfile_path: metadata.workspace_root.join("Cargo.lock").to_string(),
        inspected_manifest_paths,
    })
}

fn is_active_normal_dependency(dependency: &NodeDep) -> bool {
    dependency.dep_kinds.is_empty()
        || dependency
            .dep_kinds
            .iter()
            .any(|dep_kind| dep_kind.kind == DependencyKind::Normal)
}

fn parse_rcode_metadata(package: &Package) -> Result<Option<RcodeMetadata>, BuildError> {
    let Some(value) = package.metadata.get("rcode") else {
        return Ok(None);
    };
    if value.is_null() {
        return Ok(None);
    }

    let metadata: RcodeMetadata = serde_json::from_value(value.clone()).map_err(|error| {
        BuildError::InvalidPackageMetadata {
            package: package.name.clone(),
            manifest_path: package.manifest_path.to_string(),
            reason: error.to_string(),
        }
    })?;

    if let Some(reason) = syntax::entry_path_error(&metadata.entry) {
        return Err(BuildError::InvalidEntry {
            package: package.name.clone(),
            manifest_path: package.manifest_path.to_string(),
            entry: metadata.entry,
            reason,
        });
    }

    Ok(Some(metadata))
}

fn require_library_target(package: &Package) -> Result<(), BuildError> {
    let has_library = package.targets.iter().any(|target| {
        target
            .kind
            .iter()
            .any(|kind| matches!(kind, TargetKind::Lib | TargetKind::RLib))
    });
    if has_library {
        Ok(())
    } else {
        Err(BuildError::MissingLibraryTarget {
            package: package.name.clone(),
            manifest_path: package.manifest_path.to_string(),
        })
    }
}

fn resolve_crate_ident(raw: &str, package: &Package) -> Result<String, BuildError> {
    let identifier = raw.replace('-', "_");
    if let Some(reason) = syntax::identifier_error(&identifier) {
        return Err(BuildError::InvalidPackageMetadata {
            package: package.name.clone(),
            manifest_path: package.manifest_path.to_string(),
            reason: format!("resolved crate identifier '{raw}' is invalid: {reason}"),
        });
    }
    Ok(identifier)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::discover;
    use crate::render::{render_registry, rerun_directives};
    use crate::test_support;

    fn discovery_for(metadata: &cargo_metadata::Metadata) -> super::Discovery {
        discover(metadata, Path::new(test_support::ROOT_DIR), &[]).expect("fixture discovery")
    }

    fn discovery_with_exclusions(
        metadata: &cargo_metadata::Metadata,
        excluded_packages: &[String],
    ) -> super::Discovery {
        discover(metadata, Path::new(test_support::ROOT_DIR), excluded_packages)
            .expect("fixture discovery")
    }

    #[test]
    fn zero_extensions_emit_valid_empty_registry_without_warnings() {
        let discovery = discovery_for(&test_support::minimal_metadata());
        assert!(discovery.extensions.is_empty());
        assert_eq!(
            discovery.root_manifest_path,
            test_support::ROOT_MANIFEST
        );
        assert_eq!(discovery.lockfile_path, test_support::lockfile_path());

        let source = render_registry("build_generated_registry", &discovery.extensions);
        assert_eq!(
            source,
            concat!(
                "// Generated by rcode-build. Do not edit.\n",
                "pub fn build_generated_registry() -> rcode_core::CoreResult<rcode_core::ExtensionRegistry> {\n",
                "    Ok(rcode_core::ExtensionRegistry::new())\n",
                "}\n",
            )
        );
        assert!(!source.contains("mut registry"));
    }

    #[test]
    fn emits_sorted_extensions_and_skips_non_extensions_and_dev_dependencies() {
        let metadata = test_support::multiple_metadata(false);
        let discovery = discovery_for(&metadata);

        let idents: Vec<&str> = discovery
            .extensions
            .iter()
            .map(|extension| extension.crate_ident.as_str())
            .collect();
        assert_eq!(
            idents,
            vec!["my_user_hook", "rcode_agent_runtime", "rcode_observability"]
        );
        assert!(!idents.iter().any(|ident| *ident == "dev_only_ext"));
        assert!(!idents.iter().any(|ident| *ident == "rcode_core"));
        assert!(!idents.iter().any(|ident| *ident == "transitive_ext"));

        let source = render_registry("build_generated_registry", &discovery.extensions);
        assert_eq!(
            source,
            concat!(
                "// Generated by rcode-build. Do not edit.\n",
                "pub fn build_generated_registry() -> rcode_core::CoreResult<rcode_core::ExtensionRegistry> {\n",
                "    let mut registry = rcode_core::ExtensionRegistry::new();\n",
                "    registry.register(::my_user_hook::extensions::make()?)?;\n",
                "    registry.register(::rcode_agent_runtime::create_extension()?)?;\n",
                "    registry.register(::rcode_observability::create_extension()?)?;\n",
                "    Ok(registry)\n",
                "}\n",
            )
        );
    }

    #[test]
    fn output_is_deterministic_regardless_of_resolution_order() {
        let forward = discovery_for(&test_support::multiple_metadata(false));
        let reversed = discovery_for(&test_support::multiple_metadata(true));
        assert_eq!(forward, reversed);
    }

    #[test]
    fn uses_renamed_dependency_ident_and_accepts_hyphenated_packages() {
        let metadata = test_support::renamed_metadata();
        let discovery = discovery_for(&metadata);

        assert_eq!(discovery.extensions.len(), 2);
        assert_eq!(discovery.extensions[0].crate_ident, "hyphen_ext");
        assert_eq!(discovery.extensions[0].package, "hyphen-ext");
        assert_eq!(discovery.extensions[1].crate_ident, "my_alias");
        assert_eq!(discovery.extensions[1].package, "some-ext");

        let source = render_registry("build_generated_registry", &discovery.extensions);
        assert!(source.contains("registry.register(::my_alias::create_extension()?)?;"));
        assert!(source.contains("registry.register(::hyphen_ext::create_extension()?)?;"));
    }

    #[test]
    fn excludes_exact_package_names_and_tracks_excluded_manifests() {
        let metadata = test_support::renamed_metadata();
        let excluded_packages = vec!["some-ext".to_owned()];
        let discovery = discovery_with_exclusions(&metadata, &excluded_packages);

        assert_eq!(discovery.extensions.len(), 1);
        assert_eq!(discovery.extensions[0].crate_ident, "hyphen_ext");
        assert_eq!(discovery.extensions[0].package, "hyphen-ext");
        assert!(discovery
            .inspected_manifest_paths
            .iter()
            .any(|path| path == "/fixtures/some-ext/Cargo.toml"));
        assert!(rerun_directives(&discovery).iter().any(|directive| {
            directive == "cargo:rerun-if-changed=/fixtures/some-ext/Cargo.toml"
        }));
    }

    #[test]
    fn dependency_alias_and_crate_identifier_do_not_match_package_exclusions() {
        let metadata = test_support::renamed_metadata();
        let excluded_packages = vec!["my_alias".to_owned(), "hyphen_ext".to_owned()];
        let discovery = discovery_with_exclusions(&metadata, &excluded_packages);

        assert_eq!(discovery.extensions.len(), 2);
    }

    #[test]
    fn empty_or_unmatched_exclusions_preserve_all_extensions() {
        let metadata = test_support::renamed_metadata();
        let empty = discovery_with_exclusions(&metadata, &[]);
        let absent = discovery_with_exclusions(&metadata, &["not-a-dependency".to_owned()]);

        assert_eq!(empty, absent);
        assert_eq!(empty.extensions.len(), 2);
    }

    #[test]
    fn excluding_all_extensions_emits_a_valid_empty_registry() {
        let metadata = test_support::renamed_metadata();
        let excluded_packages = vec!["some-ext".to_owned(), "hyphen-ext".to_owned()];
        let discovery = discovery_with_exclusions(&metadata, &excluded_packages);

        assert!(discovery.extensions.is_empty());
        let source = render_registry("build_generated_registry", &discovery.extensions);
        assert!(source.contains("Ok(rcode_core::ExtensionRegistry::new())"));
        assert!(!source.contains("mut registry"));
    }

    #[test]
    fn disabled_optional_extension_is_not_emitted() {
        let metadata = test_support::optional_metadata(false);
        let discovery = discovery_for(&metadata);
        let idents: Vec<&str> = discovery
            .extensions
            .iter()
            .map(|extension| extension.crate_ident.as_str())
            .collect();
        assert_eq!(idents, vec!["base_ext"]);

        let source = render_registry("build_generated_registry", &discovery.extensions);
        assert!(!source.contains("mock_optional"));
    }

    #[test]
    fn enabled_optional_extension_is_emitted() {
        let metadata = test_support::optional_metadata(true);
        let discovery = discovery_for(&metadata);
        let idents: Vec<&str> = discovery
            .extensions
            .iter()
            .map(|extension| extension.crate_ident.as_str())
            .collect();
        assert_eq!(idents, vec!["base_ext", "mock_optional"]);

        let source = render_registry("build_generated_registry", &discovery.extensions);
        assert!(source.contains("registry.register(::mock_optional::create_extension()?)?;"));
    }

    #[test]
    fn custom_entry_paths_are_rendered_verbatim() {
        let metadata = test_support::multiple_metadata(false);
        let discovery = discovery_for(&metadata);
        let source = render_registry("custom_registry", &discovery.extensions);
        assert!(source.contains("pub fn custom_registry()"));
        assert!(source.contains("::my_user_hook::extensions::make()?"));
    }

    #[test]
    fn invalid_entry_fails_naming_package_and_manifest() {
        let metadata = test_support::invalid_entry_metadata("some-ext", "not a path");
        let error = discover(&metadata, Path::new(test_support::ROOT_DIR), &[])
            .expect_err("invalid entry must fail the build");
        let message = error.to_string();
        assert!(message.contains("package 'some-ext'"), "{message}");
        assert!(
            message.contains("/fixtures/some-ext/Cargo.toml"),
            "{message}"
        );
        assert!(message.contains("not a path"), "{message}");
    }

    #[test]
    fn malformed_metadata_fails_naming_package() {
        let metadata = test_support::malformed_metadata("broken-ext");
        let error = discover(&metadata, Path::new(test_support::ROOT_DIR), &[])
            .expect_err("malformed metadata must fail the build");
        let message = error.to_string();
        assert!(message.contains("package 'broken-ext'"), "{message}");
        assert!(message.contains("invalid [package.metadata.rcode]"), "{message}");
    }

    #[test]
    fn metadata_on_binary_only_dependency_is_rejected() {
        let metadata = test_support::missing_library_metadata("bin-only-ext");
        let error = discover(&metadata, Path::new(test_support::ROOT_DIR), &[])
            .expect_err("a binary-only dependency cannot be registered");
        assert!(
            error.to_string().contains("has no library target"),
            "{error}"
        );
    }

    #[test]
    fn rerun_directives_cover_root_lockfile_and_every_inspected_dependency() {
        let metadata = test_support::multiple_metadata(false);
        let discovery = discovery_for(&metadata);
        let directives = rerun_directives(&discovery);

        assert_eq!(
            directives,
            vec![
                format!("cargo:rerun-if-changed={}", test_support::ROOT_MANIFEST),
                format!("cargo:rerun-if-changed={}", test_support::lockfile_path()),
                "cargo:rerun-if-changed=/fixtures/my-user-hook/Cargo.toml".to_owned(),
                "cargo:rerun-if-changed=/fixtures/rcode-agent-runtime/Cargo.toml".to_owned(),
                "cargo:rerun-if-changed=/fixtures/rcode-core/Cargo.toml".to_owned(),
                "cargo:rerun-if-changed=/fixtures/rcode-observability/Cargo.toml".to_owned(),
            ]
        );
    }
}
