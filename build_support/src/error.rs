//! Diagnostics for build-time discovery and code generation (`BLD-INV-04`).

use std::fmt;
use std::io;
use std::path::PathBuf;

/// Error type used internally; the public entry points convert it into
/// `Box<dyn std::error::Error>` as required by `BLD-API-02`.
#[derive(Debug)]
pub(crate) enum BuildError {
    MissingEnv {
        var: &'static str,
    },
    InvalidOption {
        option: &'static str,
        reason: String,
    },
    Metadata {
        context: String,
        source: cargo_metadata::Error,
    },
    RootPackageNotFound {
        manifest_path: String,
    },
    MissingResolve,
    MissingRootNode {
        package: String,
    },
    MissingDependencyPackage {
        dependency: String,
        package_id: String,
    },
    InvalidPackageMetadata {
        package: String,
        manifest_path: String,
        reason: String,
    },
    InvalidEntry {
        package: String,
        manifest_path: String,
        entry: String,
        reason: String,
    },
    MissingLibraryTarget {
        package: String,
        manifest_path: String,
    },
    DuplicateCrateIdent {
        crate_ident: String,
        first: String,
        second: String,
    },
    Write {
        path: PathBuf,
        source: io::Error,
    },
}

impl fmt::Display for BuildError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingEnv { var } => write!(
                formatter,
                "missing required build-script environment variable '{var}'"
            ),
            Self::InvalidOption { option, reason } => {
                write!(formatter, "invalid build option '{option}': {reason}")
            }
            Self::Metadata { context, source } => {
                write!(formatter, "failed to resolve Cargo metadata for {context}: {source}")
            }
            Self::RootPackageNotFound { manifest_path } => write!(
                formatter,
                "cannot locate the package for manifest '{manifest_path}' in Cargo metadata output"
            ),
            Self::MissingResolve => {
                formatter.write_str("Cargo metadata did not return a resolved dependency graph")
            }
            Self::MissingRootNode { package } => write!(
                formatter,
                "Cargo metadata dependency graph is missing the root node for package '{package}'"
            ),
            Self::MissingDependencyPackage {
                dependency,
                package_id,
            } => write!(
                formatter,
                "Cargo metadata dependency '{dependency}' references missing package '{package_id}'"
            ),
            Self::InvalidPackageMetadata {
                package,
                manifest_path,
                reason,
            } => write!(
                formatter,
                "invalid [package.metadata.rcode] for package '{package}' ({manifest_path}): {reason}"
            ),
            Self::InvalidEntry {
                package,
                manifest_path,
                entry,
                reason,
            } => write!(
                formatter,
                "invalid [package.metadata.rcode] entry '{entry}' for package '{package}' \
                 ({manifest_path}): {reason}"
            ),
            Self::MissingLibraryTarget {
                package,
                manifest_path,
            } => write!(
                formatter,
                "package '{package}' ({manifest_path}) declares [package.metadata.rcode] \
                 but has no library target"
            ),
            Self::DuplicateCrateIdent {
                crate_ident,
                first,
                second,
            } => write!(
                formatter,
                "packages '{first}' and '{second}' both resolve to the Rust crate identifier \
                 '{crate_ident}'"
            ),
            Self::Write { path, source } => {
                write!(formatter, "failed to write '{}': {source}", path.display())
            }
        }
    }
}

impl std::error::Error for BuildError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Metadata { source, .. } => Some(source),
            Self::Write { source, .. } => Some(source),
            _ => None,
        }
    }
}
