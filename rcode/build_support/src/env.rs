//! Build-script environment inspection and active feature reconstruction.
//!
//! Spec: `BLD-INV-02`.

use std::collections::BTreeMap;
use std::env;
use std::path::PathBuf;

use cargo_metadata::Package;

use crate::error::BuildError;

pub(crate) const FEATURE_ENV_PREFIX: &str = "CARGO_FEATURE_";

/// Injectable snapshot of the standard Cargo build-script environment
/// (`CTR-INV-07`: tests never mutate process-global environment variables).
pub(crate) struct BuildEnv {
    pub(crate) manifest_dir: PathBuf,
    pub(crate) out_dir: PathBuf,
    pub(crate) cargo: Option<PathBuf>,
    pub(crate) target: String,
    /// Feature environment suffixes (without the `CARGO_FEATURE_` prefix) as
    /// upper-cased by Cargo.
    pub(crate) feature_vars: BTreeMap<String, String>,
}

impl BuildEnv {
    pub(crate) fn from_process() -> Result<Self, BuildError> {
        let manifest_dir = required_path("CARGO_MANIFEST_DIR")?;
        let out_dir = required_path("OUT_DIR")?;
        let target = env::var("TARGET").map_err(|_| BuildError::MissingEnv { var: "TARGET" })?;

        let feature_vars = env::vars_os()
            .filter_map(|(key, value)| {
                let key = key.into_string().ok()?;
                let suffix = key.strip_prefix(FEATURE_ENV_PREFIX)?.to_owned();
                Some((suffix, value.to_string_lossy().into_owned()))
            })
            .collect();

        Ok(Self {
            manifest_dir,
            out_dir,
            cargo: env::var_os("CARGO").map(PathBuf::from),
            target,
            feature_vars,
        })
    }

    pub(crate) fn manifest_path(&self) -> PathBuf {
        self.manifest_dir.join("Cargo.toml")
    }
}

fn required_path(var: &'static str) -> Result<PathBuf, BuildError> {
    env::var_os(var)
        .map(PathBuf::from)
        .ok_or(BuildError::MissingEnv { var })
}

/// Reconstructs the exact feature names selected for the compiling package.
///
/// `CARGO_FEATURE_*` only exposes upper-cased, `-`-normalized names, so the
/// names are mapped back through the package's `[features]` table and its
/// optional dependency keys to preserve hyphens (`BLD-INV-02`).
pub(crate) fn active_feature_names(
    package: &Package,
    feature_vars: &BTreeMap<String, String>,
) -> Vec<String> {
    let mut known_names: Vec<String> = package.features.keys().cloned().collect();
    known_names.extend(
        package
            .dependencies
            .iter()
            .filter(|dependency| dependency.optional)
            .map(|dependency| {
                dependency
                    .rename
                    .clone()
                    .unwrap_or_else(|| dependency.name.clone())
            }),
    );
    known_names.sort();
    known_names.dedup();

    let mut env_to_feature = BTreeMap::new();
    for name in known_names {
        env_to_feature
            .entry(feature_env_name(&name))
            .or_insert(name);
    }

    let mut active: Vec<String> = feature_vars
        .keys()
        .map(|env_name| {
            env_to_feature
                .get(env_name)
                .cloned()
                .unwrap_or_else(|| env_name.to_ascii_lowercase())
        })
        .collect();
    active.sort();
    active.dedup();
    active
}

fn feature_env_name(feature: &str) -> String {
    feature
        .chars()
        .map(|character| {
            if character == '-' {
                '_'
            } else {
                character.to_ascii_uppercase()
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::active_feature_names;
    use crate::test_support;

    fn feature_vars(keys: &[&str]) -> BTreeMap<String, String> {
        keys.iter()
            .map(|key| ((*key).to_owned(), "1".to_owned()))
            .collect()
    }

    #[test]
    fn preserves_hyphens_from_features_table_and_optional_dependencies() {
        let metadata = test_support::feature_metadata();
        let root = test_support::root_package(&metadata);

        let active = active_feature_names(
            root,
            &feature_vars(&[
                "AGENT_RUNTIME",
                "WITH_OPTIONAL",
                "MOCK_OPTIONAL",
                "FANCY_ALIAS",
                "UNKNOWN_FLAG",
            ]),
        );

        assert_eq!(
            active,
            vec![
                "agent-runtime".to_owned(),
                "fancy_alias".to_owned(),
                "mock-optional".to_owned(),
                "unknown_flag".to_owned(),
                "with-optional".to_owned(),
            ]
        );
    }

    #[test]
    fn no_enabled_features_yields_empty_selection() {
        let metadata = test_support::feature_metadata();
        let root = test_support::root_package(&metadata);
        assert!(active_feature_names(root, &BTreeMap::new()).is_empty());
    }

    #[test]
    fn resolves_implicit_optional_dependency_features() {
        let metadata = test_support::feature_metadata();
        let root = test_support::root_package(&metadata);
        assert_eq!(
            active_feature_names(root, &feature_vars(&["MOCK_OPTIONAL"])),
            vec!["mock-optional".to_owned()]
        );
    }
}
