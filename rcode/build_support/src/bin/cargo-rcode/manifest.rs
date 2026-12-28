//! Local composition manifest rendering (`BLD-API-03`, `BLD-INV-05`, `PRE-INV-06`).
//!
//! Reads an authored standalone preset and produces the manifest for its
//! generated `presets/.local/<preset>/` project. The renderer performs no
//! writes; it rebases relative path fields for relocation, points Cargo at the
//! source binary and build script, and composes direct `user_extensions/*`
//! crates declaring `[package.metadata.rcode]`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Component, Path, PathBuf};

use toml_edit::{value, ArrayOfTables, DocumentMut, InlineTable, Item, Table, Value};

const USER_EXTENSIONS_DIR: &str = "user_extensions";
const STARTER_TEMPLATE: &str = "starter-template";
const DEPENDENCY_TABLES: [&str; 3] = ["dependencies", "dev-dependencies", "build-dependencies"];

/// Renders the generated manifest for `preset` under `root/presets/.local/<preset>/`.
///
/// `root` is the repository's `rcode/` directory and `preset` is the original
/// authored preset directory; both must be absolute. Errors are actionable
/// diagnostics; no files are written.
pub fn render(root: &Path, preset: &Path) -> Result<String, String> {
    let manifest_path = preset.join("Cargo.toml");
    let contents = fs::read_to_string(&manifest_path)
        .map_err(|error| format!("failed to read {}: {error}", manifest_path.display()))?;
    let mut doc = contents
        .parse::<DocumentMut>()
        .map_err(|error| format!("failed to parse {}: {error}", manifest_path.display()))?;

    let preset_name = preset
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| {
            format!(
                "preset path {} has no usable directory name",
                preset.display()
            )
        })?;
    let rebase = Rebase {
        source_dir: normalize_path(preset),
        generated_dir: normalize_path(&root.join("presets").join(".local").join(preset_name)),
    };

    let package_name = validate_layout(&doc, preset, &rebase)?;

    let dependencies = collect_dependencies(&doc, &rebase)?;
    let discovered = discover_extensions(root)?;
    let additions = resolve_additions(&discovered, &dependencies)?;

    rebase_dependency_tables(&mut doc, &rebase)?;
    rebase_build_script(&mut doc, &rebase)?;
    rebase_or_add_binary(&mut doc, &rebase, &package_name)?;
    render_test_targets(&mut doc, &rebase)?;
    insert_additions(&mut doc, &rebase, &additions)?;

    Ok(doc.to_string())
}

struct Rebase {
    source_dir: PathBuf,
    generated_dir: PathBuf,
}

impl Rebase {
    fn resolve_source(&self, raw: &str) -> PathBuf {
        let path = Path::new(raw);
        if path.is_absolute() {
            normalize_path(path)
        } else {
            normalize_path(&self.source_dir.join(path))
        }
    }

    fn relative_to_generated(&self, absolute: &Path) -> String {
        relative_path_string(&self.generated_dir, absolute)
    }

    /// Rebases a Cargo path string from the authored preset directory to the
    /// generated `presets/.local/<preset>/` directory.
    fn rebase(&self, raw: &str) -> Result<String, String> {
        if raw.is_empty() {
            return Err("`path` must not be empty".to_owned());
        }
        let path = Path::new(raw);
        if path.is_absolute() {
            return Ok(raw.to_owned());
        }
        let source = self.resolve_source(raw);
        Ok(self.relative_to_generated(&source))
    }
}

struct LocalExtension {
    package: String,
    dir_name: String,
    directory: PathBuf,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DependencyKind {
    Normal,
    Dev,
    Build,
    Patch,
    Workspace,
}

struct Dependency {
    kind: DependencyKind,
    table: String,
    key: String,
    package: String,
    path: Option<PathBuf>,
    workspace: bool,
}

fn validate_layout(doc: &DocumentMut, preset: &Path, rebase: &Rebase) -> Result<String, String> {
    let root = root_table(doc)?;
    let package = match root.get("package") {
        Some(Item::Table(table)) => table,
        Some(_) => return Err("[package] must be a table".to_owned()),
        None => return Err("standalone binary preset is missing [package]".to_owned()),
    };
    let package_name = string_field(package.get("name"), "[package].name")?;
    validate_package_name(&package_name)?;
    if package.contains_key("workspace") {
        return Err(
            "[package].workspace is unsupported; the preset must be a standalone [workspace] package"
                .to_owned(),
        );
    }

    let workspace =
        match root.get("workspace") {
            Some(Item::Table(table)) => table,
            Some(_) => return Err("[workspace] must be a table".to_owned()),
            None => return Err(
                "standalone binary preset must declare [workspace] (not an arbitrary workspace)"
                    .to_owned(),
            ),
        };
    for key in ["members", "default-members"] {
        if !workspace.contains_key(key) {
            continue;
        }
        let empty = matches!(
            workspace.get(key),
            Some(Item::Value(Value::Array(array))) if array.is_empty()
        );
        if !empty {
            return Err(format!(
                "[workspace].{key} is unsupported; only a standalone single-binary preset can be composed"
            ));
        }
    }

    let main_source = rebase.resolve_source("src/main.rs");
    if !main_source.is_file() {
        return Err(format!(
            "standalone binary preset is missing src/main.rs ({})",
            main_source.display()
        ));
    }

    match package.get("build") {
        None => {
            let build_source = rebase.resolve_source("build.rs");
            if !build_source.is_file() {
                return Err(format!(
                    "standalone binary preset is missing build.rs ({})",
                    build_source.display()
                ));
            }
        }
        Some(Item::Value(Value::Boolean(flag))) if !bool_value(flag) => {
            return Err(
                "package.build = false is unsupported; a build script is required".to_owned(),
            )
        }
        Some(Item::Value(Value::String(script))) => {
            let raw = script.value();
            if raw.is_empty() {
                return Err("package.build must not be empty".to_owned());
            }
            let build_source = rebase.resolve_source(raw);
            if !build_source.is_file() {
                return Err(format!(
                    "package.build points to missing script ({})",
                    build_source.display()
                ));
            }
        }
        Some(_) => return Err("package.build must be a relative path string".to_owned()),
    }

    validate_bin_targets(doc, preset, &main_source, &package_name)?;

    Ok(package_name)
}

fn validate_bin_targets(
    doc: &DocumentMut,
    preset: &Path,
    main_source: &Path,
    package_name: &str,
) -> Result<(), String> {
    let root = root_table(doc)?;
    let Some(item) = root.get("bin") else {
        if package_autobins_disabled(doc) {
            return Err("package.autobins = false leaves no src/main.rs binary target".to_owned());
        }
        return Ok(());
    };
    let bins = match item {
        Item::ArrayOfTables(array) => array,
        _ => return Err("explicit [bin] targets must use [[bin]] array-of-tables".to_owned()),
    };
    match bins.len() {
        0 => {
            if package_autobins_disabled(doc) {
                return Err(
                    "package.autobins = false leaves no src/main.rs binary target".to_owned(),
                );
            }
            Ok(())
        }
        1 => {
            let table = bins
                .iter()
                .next()
                .ok_or_else(|| "malformed [[bin]] target".to_owned())?;
            let path = table.get("path");
            if path.is_none() {
                let name = string_field(table.get("name"), "[[bin]].name")?;
                if name != package_name {
                    return Err(format!(
                        "[[bin]] '{name}' without path is unsupported; only the package binary '{package_name}' (src/main.rs) is supported"
                    ));
                }
                return Ok(());
            }
            let raw = string_field(path, "[[bin]].path")?;
            if raw.is_empty() {
                return Err("[[bin]].path must not be empty".to_owned());
            }
            let resolved = if Path::new(&raw).is_absolute() {
                normalize_path(Path::new(&raw))
            } else {
                normalize_path(&preset.join(&raw))
            };
            if resolved != normalize_path(main_source) {
                return Err(format!(
                    "[[bin]].path = {raw:?} is unsupported; the single-entry layout requires src/main.rs"
                ));
            }
            Ok(())
        }
        count => Err(format!(
            "unsupported layout: found {count} [[bin]] targets; only a single src/main.rs binary is supported"
        )),
    }
}

fn package_autobins_disabled(doc: &DocumentMut) -> bool {
    let package = root_table(doc)
        .ok()
        .and_then(|root| root.get("package"))
        .and_then(table_item);
    matches!(
        package.and_then(|table| table.get("autobins")),
        Some(Item::Value(Value::Boolean(flag))) if !bool_value(flag)
    )
}

fn discover_extensions(root: &Path) -> Result<Vec<LocalExtension>, String> {
    let extensions_dir = root.join(USER_EXTENSIONS_DIR);
    let entries = match fs::read_dir(&extensions_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(format!(
                "failed to read {}: {error}",
                extensions_dir.display()
            ))
        }
    };

    let mut child_names = Vec::new();
    for entry in entries {
        let entry = entry
            .map_err(|error| format!("failed to read {}: {error}", extensions_dir.display()))?;
        let path = entry.path();
        if path.is_dir() {
            child_names.push((entry.file_name().to_string_lossy().into_owned(), path));
        }
    }
    child_names.sort_by(|left, right| left.0.cmp(&right.0));

    let mut found: BTreeMap<String, LocalExtension> = BTreeMap::new();
    for (dir_name, directory) in child_names {
        if dir_name == STARTER_TEMPLATE {
            continue;
        }
        let manifest_path = directory.join("Cargo.toml");
        let contents = match fs::read_to_string(&manifest_path) {
            Ok(contents) => contents,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => {
                return Err(format!(
                    "failed to read {}: {error}",
                    manifest_path.display()
                ))
            }
        };
        let Some(package) = extension_package(&contents, &manifest_path)? else {
            continue;
        };
        let directory = normalize_path(&directory);
        if let Some(previous) = found.insert(
            package.clone(),
            LocalExtension {
                package: package.clone(),
                dir_name: dir_name.clone(),
                directory,
            },
        ) {
            return Err(format!(
                "duplicate package '{package}' in user_extensions: '{prev}' and '{dir_name}'",
                prev = previous.dir_name
            ));
        }
    }

    let mut normalized: BTreeMap<String, (String, String)> = BTreeMap::new();
    for extension in found.values() {
        let alias = normalize_alias(&extension.package);
        if let Some((previous_package, previous_dir)) = normalized.insert(
            alias.clone(),
            (extension.package.clone(), extension.dir_name.clone()),
        ) {
            return Err(format!(
                "duplicate normalized alias '{alias}': user extensions '{previous_package}' ({previous_dir}) and '{}' ({}) conflict",
                extension.package, extension.dir_name
            ));
        }
    }

    Ok(found.into_values().collect())
}

/// Returns the package name when the manifest declares `[package.metadata.rcode]`.
fn extension_package(contents: &str, manifest_path: &Path) -> Result<Option<String>, String> {
    let doc = contents
        .parse::<DocumentMut>()
        .map_err(|error| format!("failed to parse {}: {error}", manifest_path.display()))?;
    let root = root_table(&doc)?;
    let package = match root.get("package") {
        Some(Item::Table(table)) => table,
        Some(_) => {
            return Err(format!(
                "{}: [package] must be a table",
                manifest_path.display()
            ))
        }
        None => match root.get("workspace") {
            Some(Item::Table(_)) | Some(Item::Value(Value::InlineTable(_))) => return Ok(None),
            Some(_) => {
                return Err(format!(
                    "{}: [workspace] must be a table",
                    manifest_path.display()
                ))
            }
            None => {
                return Err(format!(
                    "{}: user extension manifest is missing [package]",
                    manifest_path.display()
                ))
            }
        },
    };

    let metadata = match package.get("metadata") {
        None => return Ok(None),
        Some(Item::Table(table)) => MetadataTable::Table(table),
        Some(Item::Value(Value::InlineTable(table))) => MetadataTable::Inline(table),
        Some(_) => {
            return Err(format!(
                "{}: [package.metadata] must be a table",
                manifest_path.display()
            ))
        }
    };
    let rcode = metadata
        .rcode()
        .map_err(|reason| format!("{}: {reason}", manifest_path.display()))?;
    let rcode = match rcode {
        None => return Ok(None),
        Some(rcode) => rcode,
    };
    let entry = match rcode {
        MetadataTable::Table(table) => match table.get("entry") {
            None => None,
            Some(Item::Value(Value::String(entry))) => Some(entry.value().clone()),
            Some(_) => {
                return Err(format!(
                    "{}: [package.metadata.rcode].entry must be a string",
                    manifest_path.display()
                ))
            }
        },
        MetadataTable::Inline(table) => match table.get("entry") {
            None => None,
            Some(Value::String(entry)) => Some(entry.value().clone()),
            Some(_) => {
                return Err(format!(
                    "{}: [package.metadata.rcode].entry must be a string",
                    manifest_path.display()
                ))
            }
        },
    };
    if let Some(entry) = entry {
        validate_entry_path(&entry).map_err(|reason| {
            format!(
                "{}: invalid [package.metadata.rcode].entry: {reason}",
                manifest_path.display()
            )
        })?;
    }

    let name = match package.get("name") {
        Some(Item::Value(Value::String(name))) if !name.value().is_empty() => name.value().clone(),
        _ => {
            return Err(format!(
                "{}: user extension manifest is missing [package].name",
                manifest_path.display()
            ))
        }
    };
    validate_package_name(&name)
        .map_err(|reason| format!("{}: {reason}", manifest_path.display()))?;
    Ok(Some(name))
}

enum MetadataTable<'a> {
    Table(&'a Table),
    Inline(&'a InlineTable),
}

impl<'a> MetadataTable<'a> {
    fn rcode(self) -> Result<Option<MetadataTable<'a>>, &'static str> {
        match self {
            Self::Table(table) => match table.get("rcode") {
                None => Ok(None),
                Some(Item::Table(rcode)) => Ok(Some(MetadataTable::Table(rcode))),
                Some(Item::Value(Value::InlineTable(rcode))) => {
                    Ok(Some(MetadataTable::Inline(rcode)))
                }
                Some(_) => Err("[package.metadata.rcode] must be a table"),
            },
            Self::Inline(table) => match table.get("rcode") {
                None => Ok(None),
                Some(Value::InlineTable(rcode)) => Ok(Some(MetadataTable::Inline(rcode))),
                Some(_) => Err("[package.metadata.rcode] must be a table"),
            },
        }
    }
}

fn resolve_additions<'a>(
    discovered: &'a [LocalExtension],
    dependencies: &[Dependency],
) -> Result<Vec<&'a LocalExtension>, String> {
    let mut additions = Vec::new();
    for extension in discovered {
        let mut equivalent = false;
        for dependency in dependencies {
            if dependency.kind != DependencyKind::Normal {
                continue;
            }
            if dependency.package == extension.package {
                if dependency.path.as_deref() == Some(extension.directory.as_path()) {
                    equivalent = true;
                } else {
                    return Err(format!(
                        "package conflict: user extension '{}' at {} conflicts with existing dependency '{}' in [{}]",
                        extension.package,
                        extension.directory.display(),
                        dependency.key,
                        dependency.table
                    ));
                }
            } else if normalize_alias(&dependency.key) == normalize_alias(&extension.package) {
                return Err(format!(
                    "duplicate normalized alias '{}': existing dependency '{}' in [{}] conflicts with user extension package '{}'",
                    normalize_alias(&extension.package),
                    dependency.key,
                    dependency.table,
                    extension.package
                ));
            }
        }
        if equivalent {
            continue;
        }

        for dependency in dependencies {
            if !matches!(dependency.kind, DependencyKind::Dev | DependencyKind::Build) {
                continue;
            }
            if normalize_alias(&dependency.key) != normalize_alias(&extension.package) {
                continue;
            }
            let same_provider = dependency.package == extension.package
                && dependency.path.as_deref() == Some(extension.directory.as_path());
            if same_provider {
                continue;
            }
            if dependency.package == extension.package {
                return Err(format!(
                    "package conflict: user extension '{}' at {} conflicts with existing dependency '{}' in [{}]",
                    extension.package,
                    extension.directory.display(),
                    dependency.key,
                    dependency.table
                ));
            }
            return Err(format!(
                "duplicate normalized alias '{}': existing dependency '{}' in [{}] conflicts with user extension package '{}'",
                normalize_alias(&extension.package),
                dependency.key,
                dependency.table,
                extension.package
            ));
        }
        additions.push(extension);
    }
    Ok(additions)
}

fn collect_dependencies(doc: &DocumentMut, rebase: &Rebase) -> Result<Vec<Dependency>, String> {
    let root = root_table(doc)?;
    let mut dependencies = Vec::new();

    for name in DEPENDENCY_TABLES {
        if let Some(item) = root.get(name) {
            let table = table_item(item).ok_or_else(|| format!("[{name}] must be a table"))?;
            collect_dependency_table(
                table,
                name,
                dependency_kind(name),
                rebase,
                &mut dependencies,
            )?;
        }
    }

    if let Some(item) = root.get("workspace") {
        let workspace = table_item(item).ok_or_else(|| "[workspace] must be a table".to_owned())?;
        if let Some(item) = workspace.get("dependencies") {
            let table = table_item(item)
                .ok_or_else(|| "[workspace.dependencies] must be a table".to_owned())?;
            collect_dependency_table(
                table,
                "workspace.dependencies",
                DependencyKind::Workspace,
                rebase,
                &mut dependencies,
            )?;
        }
    }

    if let Some(item) = root.get("patch") {
        let patch = table_item(item).ok_or_else(|| "[patch] must be a table".to_owned())?;
        for (source, item) in patch.iter() {
            let table =
                table_item(item).ok_or_else(|| format!("[patch.{source}] must be a table"))?;
            collect_dependency_table(
                table,
                &format!("patch.{source}"),
                DependencyKind::Patch,
                rebase,
                &mut dependencies,
            )?;
        }
    }

    if let Some(item) = root.get("target") {
        let targets = table_item(item).ok_or_else(|| "[target] must be a table".to_owned())?;
        for (target_name, item) in targets.iter() {
            let target = table_item(item)
                .ok_or_else(|| format!("[target.{target_name}] must be a table"))?;
            for name in DEPENDENCY_TABLES {
                if let Some(item) = target.get(name) {
                    let table = table_item(item)
                        .ok_or_else(|| format!("[target.{target_name}.{name}] must be a table"))?;
                    collect_dependency_table(
                        table,
                        &format!("target.{target_name}.{name}"),
                        dependency_kind(name),
                        rebase,
                        &mut dependencies,
                    )?;
                }
            }
        }
    }

    let workspace_dependencies: BTreeMap<String, (String, Option<PathBuf>)> = dependencies
        .iter()
        .filter(|dependency| dependency.kind == DependencyKind::Workspace)
        .map(|dependency| {
            (
                dependency.key.clone(),
                (dependency.package.clone(), dependency.path.clone()),
            )
        })
        .collect();
    for dependency in &mut dependencies {
        if dependency.kind == DependencyKind::Workspace || !dependency.workspace {
            continue;
        }
        if let Some((package, path)) = workspace_dependencies.get(&dependency.key) {
            if dependency.package == dependency.key {
                dependency.package = package.clone();
            }
            if dependency.path.is_none() {
                dependency.path = path.clone();
            }
        }
    }

    Ok(dependencies)
}

fn collect_dependency_table(
    table: &Table,
    label: &str,
    kind: DependencyKind,
    rebase: &Rebase,
    dependencies: &mut Vec<Dependency>,
) -> Result<(), String> {
    let mut seen: BTreeMap<String, String> = BTreeMap::new();
    for (key, item) in table.iter() {
        if key.is_empty() {
            return Err(format!("[{label}] contains an empty dependency name"));
        }
        let alias = normalize_alias(key);
        if let Some(previous) = seen.insert(alias.clone(), key.to_owned()) {
            return Err(format!(
                "duplicate normalized alias '{alias}': [{label}] entries '{}' and '{}' conflict",
                previous, key
            ));
        }

        let (package, path, workspace) = dependency_source(item, label, key, rebase)?;
        dependencies.push(Dependency {
            kind,
            table: label.to_owned(),
            key: key.to_owned(),
            package,
            path,
            workspace,
        });
    }
    Ok(())
}

fn dependency_source(
    item: &Item,
    label: &str,
    key: &str,
    rebase: &Rebase,
) -> Result<(String, Option<PathBuf>, bool), String> {
    let context = format!("[{label}].{key}");
    match item {
        Item::None => Ok((key.to_owned(), None, false)),
        Item::Value(Value::String(_)) => Ok((key.to_owned(), None, false)),
        Item::Value(Value::InlineTable(table)) => {
            let package = match table.get("package") {
                None => key.to_owned(),
                Some(Value::String(value)) if !value.value().is_empty() => value.value().clone(),
                Some(_) => return Err(format!("{context}: `package` must be a non-empty string")),
            };
            let path = match table.get("path") {
                None => None,
                Some(Value::String(value)) => {
                    let raw = value.value();
                    if raw.is_empty() {
                        return Err(format!("{context}: `path` must not be empty"));
                    }
                    Some(rebase.resolve_source(raw))
                }
                Some(_) => return Err(format!("{context}: `path` must be a string")),
            };
            let workspace = match table.get("workspace") {
                None => false,
                Some(Value::Boolean(flag)) => bool_value(flag),
                Some(_) => return Err(format!("{context}: `workspace` must be a boolean")),
            };
            Ok((package, path, workspace))
        }
        Item::Table(table) => {
            let package = match table.get("package") {
                None => key.to_owned(),
                Some(item) => match string_value(item) {
                    Some(value) if !value.is_empty() => value.to_owned(),
                    _ => return Err(format!("{context}: `package` must be a non-empty string")),
                },
            };
            let path = match table.get("path") {
                None => None,
                Some(item) => match string_value(item) {
                    Some(raw) if !raw.is_empty() => Some(rebase.resolve_source(raw)),
                    Some(_) => return Err(format!("{context}: `path` must not be empty")),
                    None => return Err(format!("{context}: `path` must be a string")),
                },
            };
            let workspace = match table.get("workspace") {
                None => false,
                Some(Item::Value(Value::Boolean(flag))) => bool_value(flag),
                Some(_) => return Err(format!("{context}: `workspace` must be a boolean")),
            };
            Ok((package, path, workspace))
        }
        _ => Err(format!("{context}: malformed dependency entry")),
    }
}

fn rebase_dependency_tables(doc: &mut DocumentMut, rebase: &Rebase) -> Result<(), String> {
    let root = root_table_mut(doc)?;
    for name in DEPENDENCY_TABLES {
        if let Some(item) = root.get_mut(name) {
            let table = table_item_mut(item).ok_or_else(|| format!("[{name}] must be a table"))?;
            rebase_dependency_table(table, name, rebase)?;
        }
    }

    if let Some(item) = root.get_mut("workspace") {
        let workspace =
            table_item_mut(item).ok_or_else(|| "[workspace] must be a table".to_owned())?;
        if let Some(item) = workspace.get_mut("dependencies") {
            let table = table_item_mut(item)
                .ok_or_else(|| "[workspace.dependencies] must be a table".to_owned())?;
            rebase_dependency_table(table, "workspace.dependencies", rebase)?;
        }
    }

    if let Some(item) = root.get_mut("patch") {
        let patch = table_item_mut(item).ok_or_else(|| "[patch] must be a table".to_owned())?;
        for (source, item) in patch.iter_mut() {
            let table =
                table_item_mut(item).ok_or_else(|| format!("[patch.{source}] must be a table"))?;
            rebase_dependency_table(table, &format!("patch.{source}"), rebase)?;
        }
    }

    if let Some(item) = root.get_mut("target") {
        let targets = table_item_mut(item).ok_or_else(|| "[target] must be a table".to_owned())?;
        for (target_name, item) in targets.iter_mut() {
            let target = table_item_mut(item)
                .ok_or_else(|| format!("[target.{target_name}] must be a table"))?;
            for name in DEPENDENCY_TABLES {
                if let Some(item) = target.get_mut(name) {
                    let table = table_item_mut(item)
                        .ok_or_else(|| format!("[target.{target_name}.{name}] must be a table"))?;
                    rebase_dependency_table(
                        table,
                        &format!("target.{target_name}.{name}"),
                        rebase,
                    )?;
                }
            }
        }
    }

    Ok(())
}

fn rebase_dependency_table(table: &mut Table, label: &str, rebase: &Rebase) -> Result<(), String> {
    for (key, item) in table.iter_mut() {
        let context = format!("[{label}].{key}.path");
        match item {
            Item::None => {}
            Item::Value(Value::String(_)) => {}
            Item::Value(Value::InlineTable(inline)) => {
                if let Some(path) = inline.get_mut("path") {
                    rebase_value_path(path, rebase, &context)?;
                }
            }
            Item::Table(subtable) => {
                if let Some(path_item) = subtable.get_mut("path") {
                    match path_item {
                        Item::Value(path) => rebase_value_path(path, rebase, &context)?,
                        _ => return Err(format!("{context}: `path` must be a string")),
                    }
                }
            }
            _ => return Err(format!("[{label}].{key}: malformed dependency entry")),
        }
    }
    Ok(())
}

fn rebase_value_path(value: &mut Value, rebase: &Rebase, context: &str) -> Result<(), String> {
    let raw = value
        .as_str()
        .ok_or_else(|| format!("{context}: `path` must be a string"))?
        .to_owned();
    let rebased = rebase
        .rebase(&raw)
        .map_err(|reason| format!("{context}: {reason}"))?;
    set_value_string(value, rebased, context)
}

fn set_value_string(value: &mut Value, replacement: String, context: &str) -> Result<(), String> {
    if !matches!(value, Value::String(_)) {
        return Err(format!("{context}: must be a string"));
    }
    let decor = value.decor().clone();
    let mut new_value = Value::from(replacement.as_str());
    *new_value.decor_mut() = decor;
    *value = new_value;
    Ok(())
}

fn rebase_build_script(doc: &mut DocumentMut, rebase: &Rebase) -> Result<(), String> {
    let package = root_table_mut(doc)?
        .get_mut("package")
        .and_then(table_item_mut)
        .ok_or_else(|| "[package] must be a table".to_owned())?;

    let current = match package.get("build") {
        None => BuildSpec::Default,
        Some(Item::Value(Value::Boolean(flag))) if !bool_value(flag) => {
            return Err(
                "package.build = false is unsupported; a build script is required".to_owned(),
            )
        }
        Some(Item::Value(Value::String(script))) => BuildSpec::Custom(script.value().clone()),
        Some(_) => return Err("package.build must be a relative path string".to_owned()),
    };

    match current {
        BuildSpec::Default => {
            let rebased = rebase.rebase("build.rs")?;
            package.insert("build", value(rebased));
        }
        BuildSpec::Custom(raw) => {
            let rebased = rebase.rebase(&raw)?;
            match package.get_mut("build") {
                Some(Item::Value(value)) => set_value_string(value, rebased, "package.build")?,
                _ => return Err("package.build must be a relative path string".to_owned()),
            }
        }
    }
    Ok(())
}

enum BuildSpec {
    Default,
    Custom(String),
}

fn rebase_or_add_binary(
    doc: &mut DocumentMut,
    rebase: &Rebase,
    package_name: &str,
) -> Result<(), String> {
    let has_explicit = match root_table(doc)?.get("bin") {
        None => false,
        Some(Item::ArrayOfTables(array)) => match array.len() {
            0 => false,
            1 => true,
            count => {
                return Err(format!(
                    "unsupported layout: found {count} [[bin]] targets; only a single src/main.rs binary is supported"
                ))
            }
        },
        Some(_) => {
            return Err("explicit [bin] targets must use [[bin]] array-of-tables".to_owned())
        }
    };

    if has_explicit {
        let array = match root_table_mut(doc)?.get_mut("bin") {
            Some(Item::ArrayOfTables(array)) => array,
            _ => return Err("malformed [[bin]] target".to_owned()),
        };
        let table = array
            .iter_mut()
            .next()
            .ok_or_else(|| "malformed [[bin]] target".to_owned())?;
        let context = "[[bin]].path";
        if table.get("path").is_some() {
            match table.get_mut("path") {
                Some(Item::Value(path)) => rebase_value_path(path, rebase, context)?,
                _ => return Err("[[bin]].path must be a relative path string".to_owned()),
            }
        } else {
            let name = string_field(table.get("name"), "[[bin]].name")?;
            if name != package_name {
                return Err(format!(
                    "[[bin]] '{name}' without path is unsupported; only the package binary '{package_name}' (src/main.rs) is supported"
                ));
            }
            table.insert("path", value(rebase.rebase("src/main.rs")?));
        }
        return Ok(());
    }

    let rebased_main = rebase.rebase("src/main.rs")?;
    let mut bin = Table::new();
    bin.insert("name", value(package_name));
    bin.insert("path", value(rebased_main));
    let mut array = ArrayOfTables::new();
    array.push(bin);
    root_table_mut(doc)?.insert("bin", Item::ArrayOfTables(array));
    Ok(())
}

struct IntegrationTest {
    name: String,
    path: PathBuf,
}

fn render_test_targets(doc: &mut DocumentMut, rebase: &Rebase) -> Result<(), String> {
    let autotests = package_autotests_enabled(doc)?;
    let discovered = discover_integration_tests(&rebase.source_dir)?;
    let mut explicit_names = BTreeSet::new();

    {
        let root = root_table_mut(doc)?;
        match root.get_mut("test") {
            None => {}
            Some(Item::ArrayOfTables(array)) => {
                for table in array.iter_mut() {
                    let name = string_field(table.get("name"), "[[test]].name")?;
                    if !explicit_names.insert(name.clone()) {
                        return Err(format!("duplicate explicit [[test]] name '{name}'"));
                    }
                    match table.get_mut("path") {
                        Some(Item::Value(path)) => {
                            rebase_value_path(path, rebase, &format!("[[test]] '{name}'.path"))?
                        }
                        Some(_) => {
                            return Err(format!(
                                "[[test]] '{name}'.path must be a relative path string"
                            ))
                        }
                        None => {
                            let mut matches = discovered.iter().filter(|test| test.name == name);
                            let source = matches.next().ok_or_else(|| {
                                format!(
                                    "[[test]] '{name}' is missing path and no matching tests/{name}.rs or tests/{name}/main.rs exists"
                                )
                            })?;
                            if let Some(other) = matches.next() {
                                return Err(format!(
                                    "ambiguous integration test target '{name}': {} and {}",
                                    source.path.display(),
                                    other.path.display()
                                ));
                            }
                            table.insert("path", value(rebase.relative_to_generated(&source.path)));
                        }
                    }
                }
            }
            Some(_) => {
                return Err("explicit [test] targets must use [[test]] array-of-tables".to_owned())
            }
        }
    }

    if !autotests {
        return Ok(());
    }

    let mut auto_tests: BTreeMap<String, &IntegrationTest> = BTreeMap::new();
    for test in &discovered {
        if explicit_names.contains(&test.name) {
            continue;
        }
        if let Some(previous) = auto_tests.insert(test.name.clone(), test) {
            return Err(format!(
                "ambiguous integration test target '{}': {} and {}",
                test.name,
                previous.path.display(),
                test.path.display()
            ));
        }
    }
    if auto_tests.is_empty() {
        return Ok(());
    }

    let root = root_table_mut(doc)?;
    if !root.contains_key("test") {
        root.insert("test", Item::ArrayOfTables(ArrayOfTables::new()));
    }
    let array = match root.get_mut("test") {
        Some(Item::ArrayOfTables(array)) => array,
        _ => return Err("explicit [test] targets must use [[test]] array-of-tables".to_owned()),
    };
    for test in auto_tests.into_values() {
        let mut table = Table::new();
        table.insert("name", value(test.name.as_str()));
        table.insert("path", value(rebase.relative_to_generated(&test.path)));
        array.push(table);
    }
    Ok(())
}

fn package_autotests_enabled(doc: &DocumentMut) -> Result<bool, String> {
    let package = root_table(doc)?
        .get("package")
        .and_then(table_item)
        .ok_or_else(|| "[package] must be a table".to_owned())?;
    match package.get("autotests") {
        None => Ok(true),
        Some(Item::Value(Value::Boolean(flag))) => Ok(bool_value(flag)),
        Some(_) => Err("package.autotests must be a boolean".to_owned()),
    }
}

fn discover_integration_tests(source_dir: &Path) -> Result<Vec<IntegrationTest>, String> {
    let tests_dir = source_dir.join("tests");
    let entries = match fs::read_dir(&tests_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(format!("failed to read {}: {error}", tests_dir.display())),
    };

    let mut discovered = Vec::new();
    for entry in entries {
        let entry =
            entry.map_err(|error| format!("failed to read {}: {error}", tests_dir.display()))?;
        let file_name = entry.file_name().to_string_lossy().into_owned();
        if file_name.starts_with('.') {
            continue;
        }
        let path = entry.path();
        if path.is_file() {
            if path.extension().and_then(|extension| extension.to_str()) != Some("rs") {
                continue;
            }
            let Some(name) = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .filter(|stem| !stem.is_empty())
            else {
                continue;
            };
            discovered.push(IntegrationTest {
                name: name.to_owned(),
                path: normalize_path(&path),
            });
        } else if path.is_dir() {
            let main = path.join("main.rs");
            if main.is_file() {
                discovered.push(IntegrationTest {
                    name: file_name,
                    path: normalize_path(&main),
                });
            }
        }
    }
    discovered.sort_by(|left, right| {
        left.name
            .cmp(&right.name)
            .then_with(|| left.path.cmp(&right.path))
    });
    Ok(discovered)
}

fn insert_additions(
    doc: &mut DocumentMut,
    rebase: &Rebase,
    additions: &[&LocalExtension],
) -> Result<(), String> {
    if additions.is_empty() {
        return Ok(());
    }

    let root = root_table_mut(doc)?;
    if !root.contains_key("dependencies") {
        root.insert("dependencies", Item::Table(Table::new()));
    }
    let dependencies = root
        .get_mut("dependencies")
        .and_then(table_item_mut)
        .ok_or_else(|| "[dependencies] must be a table".to_owned())?;

    for extension in additions {
        let path = rebase.relative_to_generated(&extension.directory);
        let mut inline = InlineTable::new();
        inline.insert("path", Value::from(path.as_str()));
        dependencies.insert(&extension.package, Item::Value(Value::InlineTable(inline)));
    }
    Ok(())
}

fn dependency_kind(table: &str) -> DependencyKind {
    match table {
        "dependencies" => DependencyKind::Normal,
        "dev-dependencies" => DependencyKind::Dev,
        _ => DependencyKind::Build,
    }
}

fn root_table(doc: &DocumentMut) -> Result<&Table, String> {
    match doc.as_item() {
        Item::Table(table) => Ok(table),
        _ => Err("Cargo manifest root must be a table".to_owned()),
    }
}

fn root_table_mut(doc: &mut DocumentMut) -> Result<&mut Table, String> {
    match doc.as_item_mut() {
        Item::Table(table) => Ok(table),
        _ => Err("Cargo manifest root must be a table".to_owned()),
    }
}

fn table_item(item: &Item) -> Option<&Table> {
    match item {
        Item::Table(table) => Some(table),
        _ => None,
    }
}

fn table_item_mut(item: &mut Item) -> Option<&mut Table> {
    match item {
        Item::Table(table) => Some(table),
        _ => None,
    }
}

fn string_value(item: &Item) -> Option<&str> {
    match item {
        Item::Value(Value::String(value)) => Some(value.value().as_str()),
        _ => None,
    }
}

fn string_field(item: Option<&Item>, label: &str) -> Result<String, String> {
    match item {
        Some(Item::Value(Value::String(value))) if !value.value().is_empty() => {
            Ok(value.value().clone())
        }
        _ => Err(format!("{label} must be a non-empty string")),
    }
}

fn bool_value(value: &toml_edit::Formatted<bool>) -> bool {
    *value.value()
}

fn validate_package_name(name: &str) -> Result<(), String> {
    if name.is_empty() {
        return Err("package name must not be empty".to_owned());
    }
    if !name
        .chars()
        .all(|character| character.is_ascii_alphanumeric() || character == '-' || character == '_')
    {
        return Err(format!(
            "package name '{name}' contains unsupported characters"
        ));
    }
    Ok(())
}

fn normalize_alias(key: &str) -> String {
    key.replace('-', "_")
}

fn validate_entry_path(path: &str) -> Result<(), String> {
    if path.is_empty() {
        return Err("the entry path must not be empty".to_owned());
    }
    for segment in path.split("::") {
        identifier_error(segment)
            .map_err(|reason| format!("invalid entry segment '{segment}': {reason}"))?;
    }
    Ok(())
}

fn identifier_error(identifier: &str) -> Result<(), &'static str> {
    const KEYWORDS: &[&str] = &[
        "as", "break", "const", "continue", "crate", "else", "enum", "extern", "false", "fn",
        "for", "if", "impl", "in", "let", "loop", "match", "mod", "move", "mut", "pub", "ref",
        "return", "self", "Self", "static", "struct", "super", "trait", "true", "type", "unsafe",
        "use", "where", "while", "async", "await", "dyn", "abstract", "become", "box", "do",
        "final", "macro", "override", "priv", "typeof", "unsized", "virtual", "yield", "try",
    ];
    if identifier.is_empty() {
        return Err("must not be empty");
    }
    let is_raw = identifier.starts_with("r#");
    let bare = identifier.strip_prefix("r#").unwrap_or(identifier);
    if bare.is_empty() {
        return Err("is missing an identifier after 'r#'");
    }
    if bare == "_" {
        return Err("cannot use '_' as an identifier");
    }
    let mut characters = bare.chars();
    let first = characters.next().expect("`bare` is non-empty");
    if first != '_' && !first.is_alphabetic() {
        return Err("must start with a letter or underscore");
    }
    if !characters.all(|character| character == '_' || character.is_alphanumeric()) {
        return Err("contains characters that are not valid in a Rust identifier");
    }
    if is_raw {
        if bare == "crate" || bare == "self" || bare == "super" || bare == "Self" {
            return Err("raw identifiers cannot be these path keywords");
        }
    } else if KEYWORDS.contains(&bare) {
        return Err("is a reserved Rust keyword");
    }
    Ok(())
}

fn normalize_path(path: &Path) -> PathBuf {
    let mut components: Vec<Component<'_>> = Vec::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => match components.last() {
                Some(Component::Normal(_)) => {
                    components.pop();
                }
                Some(Component::RootDir) | Some(Component::Prefix(_)) => {}
                _ => components.push(component),
            },
            _ => components.push(component),
        }
    }
    components
        .iter()
        .map(|component| component.as_os_str())
        .collect()
}

fn relative_path_string(from_dir: &Path, target: &Path) -> String {
    let from = normalize_path(from_dir);
    let target = normalize_path(target);
    let from_components: Vec<_> = from.components().collect();
    let target_components: Vec<_> = target.components().collect();

    let mut common = 0;
    while common < from_components.len()
        && common < target_components.len()
        && from_components[common] == target_components[common]
    {
        common += 1;
    }

    if from_components.first() != target_components.first()
        && (from_components
            .first()
            .is_some_and(|component| !component.as_os_str().is_empty())
            || target_components
                .first()
                .is_some_and(|component| !component.as_os_str().is_empty()))
    {
        return normalized_string(&target);
    }

    let mut parts = Vec::new();
    for _ in common..from_components.len() {
        parts.push("..".to_owned());
    }
    for component in &target_components[common..] {
        parts.push(component.as_os_str().to_string_lossy().into_owned());
    }
    if parts.is_empty() {
        ".".to_owned()
    } else {
        parts.join("/")
    }
}

fn normalized_string(path: &Path) -> String {
    path.components()
        .map(|component| component.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_TEMP_ID: AtomicU64 = AtomicU64::new(0);

    struct TempTree {
        path: PathBuf,
    }

    impl TempTree {
        fn new(label: &str) -> Self {
            let id = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "rcode-manifest-{label}-{}-{id}",
                std::process::id()
            ));
            fs::create_dir_all(&path).expect("create temp tree");
            Self { path }
        }

        fn write(&self, relative: &str, contents: &str) {
            let path = self.path.join(relative);
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent).expect("create fixture parent");
            }
            fs::write(path, contents).expect("write fixture file");
        }

        fn write_extension(&self, directory: &str, package: &str) {
            self.write(
                &format!("user_extensions/{directory}/Cargo.toml"),
                &format!(
                    "[package]\nname = \"{package}\"\nversion = \"0.1.0\"\n\n[package.metadata.rcode]\nentry = \"create_extension\"\n"
                ),
            );
        }

        fn preset_fixture(label: &str, preset_name: &str, manifest: &str) -> (Self, PathBuf) {
            let tree = Self::new(label);
            let preset = tree.path.join("presets").join(preset_name);
            tree.write(&format!("presets/{preset_name}/Cargo.toml"), manifest);
            tree.write(&format!("presets/{preset_name}/build.rs"), "fn main() {}\n");
            tree.write(
                &format!("presets/{preset_name}/src/main.rs"),
                "fn main() {}\n",
            );
            fs::create_dir_all(tree.path.join("user_extensions")).expect("create user_extensions");
            (tree, preset)
        }

        fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for TempTree {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn minimal_manifest() -> &'static str {
        r#"# fixture preset
[package]
name = "rcode-minimal"
version = "0.1.0"
edition = "2021"

[features]
default = []

[dependencies]
rcode-core = { path = "../../core" }
tokio = { version = "1", features = ["rt"] }

[build-dependencies]
rcode-build = { path = "../../build_support" }

[dev-dependencies]
tempfile = "3"

[workspace]
"#
    }

    fn target_tables<'a>(doc: &'a DocumentMut, key: &str) -> Vec<&'a Table> {
        match root_table(doc).expect("root").get(key) {
            Some(Item::ArrayOfTables(array)) => array.iter().collect(),
            None => Vec::new(),
            _ => panic!("{key} is not an array of tables"),
        }
    }

    fn find_target<'a>(tables: &[&'a Table], name: &str) -> &'a Table {
        tables
            .iter()
            .copied()
            .find(|table| (*table)["name"].as_str() == Some(name))
            .unwrap_or_else(|| panic!("missing target '{name}'"))
    }

    fn dep_path(doc: &DocumentMut, table: &str, key: &str) -> String {
        doc[table][key]["path"]
            .as_str()
            .unwrap_or_else(|| panic!("missing {table}.{key}.path"))
            .to_owned()
    }

    #[test]
    fn rebases_stock_preset_build_script_binary_and_dependency_paths() {
        let (tree, preset) = TempTree::preset_fixture("stock", "minimal", minimal_manifest());
        let rendered = render(tree.path(), &preset).expect("render");
        assert_eq!(
            rendered,
            render(tree.path(), &preset).expect("render again")
        );

        let doc = rendered.parse::<DocumentMut>().expect("parse rendered");
        assert_eq!(
            doc["package"]["build"].as_str(),
            Some("../../minimal/build.rs")
        );
        assert_eq!(
            dep_path(&doc, "dependencies", "rcode-core"),
            "../../../core"
        );
        assert_eq!(
            dep_path(&doc, "build-dependencies", "rcode-build"),
            "../../../build_support"
        );
        assert_eq!(doc["dependencies"]["tokio"]["version"].as_str(), Some("1"));
        assert_eq!(doc["dev-dependencies"]["tempfile"].as_str(), Some("3"));

        let bins = target_tables(&doc, "bin");
        assert_eq!(bins.len(), 1);
        assert_eq!(bins[0]["name"].as_str(), Some("rcode-minimal"));
        assert_eq!(bins[0]["path"].as_str(), Some("../../minimal/src/main.rs"));
        assert!(root_table(&doc).expect("root").get("workspace").is_some());
    }

    #[test]
    fn excludes_only_the_exact_starter_template_directory() {
        let (tree, preset) =
            TempTree::preset_fixture("starter-directory", "minimal", minimal_manifest());
        tree.write(
            "user_extensions/starter-template/Cargo.toml",
            "[package]\nname = \"excluded-template\"\nversion = \"0.1.0\"\n\n[package.metadata.rcode]\nentry = \"create_extension\"\n\n[workspace]\n",
        );
        tree.write_extension("starter_template", "starter-template");

        let rendered = render(tree.path(), &preset).expect("render");
        let doc = rendered.parse::<DocumentMut>().expect("parse rendered");
        let dependencies = root_table(&doc)
            .expect("root")
            .get("dependencies")
            .and_then(table_item)
            .expect("dependencies");
        assert!(dependencies.get("excluded-template").is_none());
        assert_eq!(
            dep_path(&doc, "dependencies", "starter-template"),
            "../../../user_extensions/starter_template"
        );
    }

    #[test]
    fn rescans_add_and_remove_user_extensions_while_skipping_template_and_non_extensions() {
        let manifest = minimal_manifest();
        let (tree, preset) = TempTree::preset_fixture("rescan", "minimal", manifest);
        tree.write_extension("zeta", "zeta-ext");
        tree.write_extension("alpha", "alpha-ext");
        tree.write(
            "user_extensions/starter-template/Cargo.toml",
            "[package]\nname = \"starter-pkg\"\nversion = \"0.1.0\"\n\n[package.metadata.rcode]\nentry = \"create_extension\"\n",
        );
        tree.write(
            "user_extensions/not-an-extension/Cargo.toml",
            "[package]\nname = \"helper-pkg\"\nversion = \"0.1.0\"\n",
        );
        tree.write("user_extensions/notes.txt", "not a crate\n");

        let first = render(tree.path(), &preset).expect("render");
        let doc = first.parse::<DocumentMut>().expect("parse rendered");
        assert_eq!(
            dep_path(&doc, "dependencies", "alpha-ext"),
            "../../../user_extensions/alpha"
        );
        assert_eq!(
            dep_path(&doc, "dependencies", "zeta-ext"),
            "../../../user_extensions/zeta"
        );
        let dependencies = root_table(&doc)
            .expect("root")
            .get("dependencies")
            .and_then(table_item)
            .expect("dependencies");
        let names: Vec<&str> = dependencies.iter().map(|(name, _)| name).collect();
        assert_eq!(names[0], "rcode-core");
        assert!(!names.contains(&"starter-pkg"));
        assert!(!names.contains(&"helper-pkg"));
        assert!(
            names.iter().position(|name| *name == "alpha-ext")
                < names.iter().position(|name| *name == "zeta-ext")
        );

        assert_eq!(
            fs::read_to_string(preset.join("Cargo.toml")).expect("source manifest"),
            manifest
        );

        fs::remove_dir_all(tree.path().join("user_extensions/alpha")).expect("remove alpha");
        let second = render(tree.path(), &preset).expect("render after removal");
        let doc = second
            .parse::<DocumentMut>()
            .expect("parse second rendered");
        let dependencies = root_table(&doc)
            .expect("root")
            .get("dependencies")
            .and_then(table_item)
            .expect("dependencies");
        let names: Vec<&str> = dependencies.iter().map(|(name, _)| name).collect();
        assert!(!names.contains(&"alpha-ext"));
        assert!(names.contains(&"zeta-ext"));
        assert_eq!(
            fs::read_to_string(preset.join("Cargo.toml")).expect("source manifest"),
            manifest
        );
    }

    #[test]
    fn preserves_equivalent_aliases_and_rebases_every_dependency_table() {
        let manifest = r#"[package]
name = "rcode-custom"
version = "0.1.0"
edition = "2021"

[dependencies]
rcode-core = { path = "../../core" }
alpha_alias = { package = "alpha-ext", path = "../../user_extensions/alpha", features = ["one"], optional = true }
omega_alias = { workspace = true, features = ["w"] }

[dev-dependencies]
dev-beta = { package = "beta-ext", path = "../../user_extensions/beta" }
dev-tool = { path = "../../tools/dev_tool" }

[build-dependencies]
build-epsilon = { package = "epsilon-ext", path = "../../user_extensions/epsilon" }

[target.'cfg(unix)'.dependencies]
gamma_alias = { package = "gamma-ext", path = "../../user_extensions/gamma" }

[target.'cfg(unix)'.dev-dependencies]
unix-dev = { path = "../../tools/unix_dev" }

[target.'cfg(unix)'.build-dependencies]
unix-build = { path = "../../tools/unix_build" }

[target.'cfg(windows)'.dependencies]
win-dep = { path = "../../tools/windows_dep" }

[patch.crates-io]
patched = { path = "../../patches/patched" }

[workspace]

[workspace.dependencies]
shared = { path = "../../shared" }
omega_alias = { package = "omega-ext", path = "../../user_extensions/omega" }
"#;
        let (tree, preset) = TempTree::preset_fixture("preserve", "custom", manifest);
        tree.write_extension("alpha", "alpha-ext");
        tree.write_extension("beta", "beta-ext");
        tree.write_extension("gamma", "gamma-ext");
        tree.write_extension("epsilon", "epsilon-ext");
        tree.write_extension("delta", "delta-ext");
        tree.write_extension("omega", "omega-ext");

        let rendered = render(tree.path(), &preset).expect("render");
        let doc = rendered.parse::<DocumentMut>().expect("parse rendered");
        let dependencies = root_table(&doc)
            .expect("root")
            .get("dependencies")
            .and_then(table_item)
            .expect("dependencies");

        let alpha = dependencies
            .get("alpha_alias")
            .expect("alpha alias preserved");
        assert_eq!(alpha["package"].as_str(), Some("alpha-ext"));
        assert_eq!(
            alpha["path"].as_str(),
            Some("../../../user_extensions/alpha")
        );
        assert_eq!(alpha["optional"].as_bool(), Some(true));
        assert_eq!(
            alpha["features"]
                .as_array()
                .and_then(|array| array.get(0))
                .and_then(|value| value.as_str()),
            Some("one")
        );
        assert!(dependencies.get("alpha-ext").is_none());
        assert!(dependencies.get("gamma-ext").is_none());
        assert!(dependencies.get("omega-ext").is_none());
        assert_eq!(
            dependencies["omega_alias"]["workspace"].as_bool(),
            Some(true)
        );
        assert_eq!(
            doc["workspace"]["dependencies"]["omega_alias"]["path"].as_str(),
            Some("../../../user_extensions/omega")
        );
        assert_eq!(
            doc["target"]["cfg(unix)"]["dependencies"]["gamma_alias"]["path"].as_str(),
            Some("../../../user_extensions/gamma")
        );

        // Dev/build dependencies are not equivalent normal providers: each is
        // preserved where it was, and a normal dependency is added.
        assert_eq!(
            dep_path(&doc, "dependencies", "beta-ext"),
            "../../../user_extensions/beta"
        );
        assert_eq!(
            doc["dev-dependencies"]["dev-beta"]["path"].as_str(),
            Some("../../../user_extensions/beta")
        );
        assert_eq!(
            dep_path(&doc, "dependencies", "epsilon-ext"),
            "../../../user_extensions/epsilon"
        );
        assert_eq!(
            doc["build-dependencies"]["build-epsilon"]["path"].as_str(),
            Some("../../../user_extensions/epsilon")
        );
        assert_eq!(
            dep_path(&doc, "dependencies", "delta-ext"),
            "../../../user_extensions/delta"
        );

        assert_eq!(
            doc["target"]["cfg(unix)"]["dev-dependencies"]["unix-dev"]["path"].as_str(),
            Some("../../../tools/unix_dev")
        );
        assert_eq!(
            doc["target"]["cfg(unix)"]["build-dependencies"]["unix-build"]["path"].as_str(),
            Some("../../../tools/unix_build")
        );
        assert_eq!(
            doc["target"]["cfg(windows)"]["dependencies"]["win-dep"]["path"].as_str(),
            Some("../../../tools/windows_dep")
        );
        assert_eq!(
            doc["patch"]["crates-io"]["patched"]["path"].as_str(),
            Some("../../../patches/patched")
        );
        assert_eq!(
            doc["workspace"]["dependencies"]["shared"]["path"].as_str(),
            Some("../../../shared")
        );
        assert_eq!(
            doc["dev-dependencies"]["dev-tool"]["path"].as_str(),
            Some("../../../tools/dev_tool")
        );
    }

    #[test]
    fn respects_explicit_src_main_bin_target_options_without_extra_targets() {
        let manifest = r#"[package]
name = "rcode-custom"
version = "0.1.0"
edition = "2021"

[features]
cli = []

[[bin]]
name = "custom-entry"
path = "src/main.rs"
required-features = ["cli"]
test = false

[dependencies]
rcode-core = { path = "../../core" }

[workspace]
"#;
        let (tree, preset) = TempTree::preset_fixture("explicit-bin", "custom", manifest);
        let rendered = render(tree.path(), &preset).expect("render");
        let doc = rendered.parse::<DocumentMut>().expect("parse rendered");
        let bins = target_tables(&doc, "bin");
        assert_eq!(bins.len(), 1);
        assert_eq!(bins[0]["name"].as_str(), Some("custom-entry"));
        assert_eq!(bins[0]["path"].as_str(), Some("../../custom/src/main.rs"));
        assert_eq!(
            bins[0]["required-features"]
                .as_array()
                .and_then(|array| array.get(0))
                .and_then(|value| value.as_str()),
            Some("cli")
        );
        assert_eq!(bins[0]["test"].as_bool(), Some(false));
    }

    #[test]
    fn rejects_package_and_normalized_alias_conflicts() {
        let (tree, preset) = TempTree::preset_fixture("dup-pkg", "minimal", minimal_manifest());
        tree.write_extension("one", "same-ext");
        tree.write_extension("two", "same-ext");
        let error = render(tree.path(), &preset).expect_err("duplicate package");
        assert!(error.contains("duplicate package 'same-ext'"), "{error}");

        let (tree, preset) = TempTree::preset_fixture("norm-alias", "minimal", minimal_manifest());
        tree.write_extension("one", "foo-bar");
        tree.write_extension("two", "foo_bar");
        let error = render(tree.path(), &preset).expect_err("duplicate normalized alias");
        assert!(
            error.contains("duplicate normalized alias 'foo_bar'"),
            "{error}"
        );

        let manifest = r#"[package]
name = "rcode-custom"
version = "0.1.0"
edition = "2021"

[dependencies]
alpha-ext = { path = "../../somewhere/else" }

[workspace]
"#;
        let (tree, preset) = TempTree::preset_fixture("pkg-conflict", "custom", manifest);
        tree.write_extension("alpha", "alpha-ext");
        let error = render(tree.path(), &preset).expect_err("package conflict");
        assert!(error.contains("package conflict"), "{error}");

        let manifest = r#"[package]
name = "rcode-custom"
version = "0.1.0"
edition = "2021"

[dependencies]
alpha_ext = { path = "../../somewhere/else" }

[workspace]
"#;
        let (tree, preset) = TempTree::preset_fixture("alias-conflict", "custom", manifest);
        tree.write_extension("alpha", "alpha-ext");
        let error = render(tree.path(), &preset).expect_err("normalized alias conflict");
        assert!(error.contains("duplicate normalized alias"), "{error}");

        let manifest = r#"[package]
name = "rcode-custom"
version = "0.1.0"
edition = "2021"

[dependencies]
foo-bar = { path = "../../a" }
foo_bar = { path = "../../b" }

[workspace]
"#;
        let (tree, preset) = TempTree::preset_fixture("table-alias", "custom", manifest);
        let error = render(tree.path(), &preset).expect_err("table duplicate alias");
        assert!(error.contains("duplicate normalized alias"), "{error}");
    }

    #[test]
    fn rejects_malformed_inputs_and_unsupported_layouts() {
        for (label, manifest, expected) in [
            (
                "no-workspace",
                "[package]\nname = \"p\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
                "[workspace]",
            ),
            (
                "workspace-members",
                "[package]\nname = \"p\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[workspace]\nmembers = [\"member\"]\n",
                "[workspace].members",
            ),
            (
                "no-build-script",
                "[package]\nname = \"p\"\nversion = \"0.1.0\"\nedition = \"2021\"\nbuild = false\n\n[workspace]\n",
                "build script",
            ),
            (
                "two-bins",
                "[package]\nname = \"p\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[[bin]]\nname = \"a\"\npath = \"src/main.rs\"\n\n[[bin]]\nname = \"b\"\npath = \"src/main.rs\"\n\n[workspace]\n",
                "2 [[bin]] targets",
            ),
            (
                "other-bin",
                "[package]\nname = \"p\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[[bin]]\nname = \"a\"\npath = \"src/other.rs\"\n\n[workspace]\n",
                "src/main.rs",
            ),
        ] {
            let (tree, preset) = TempTree::preset_fixture(label, "custom", manifest);
            let error = render(tree.path(), &preset).expect_err(label);
            assert!(error.contains(expected), "{label}: {error}");
        }

        let (tree, preset) = TempTree::preset_fixture("no-main", "custom", minimal_manifest());
        fs::remove_file(preset.join("src/main.rs")).expect("remove main");
        let error = render(tree.path(), &preset).expect_err("missing main");
        assert!(error.contains("src/main.rs"), "{error}");

        let (tree, preset) =
            TempTree::preset_fixture("no-build-file", "custom", minimal_manifest());
        fs::remove_file(preset.join("build.rs")).expect("remove build");
        let error = render(tree.path(), &preset).expect_err("missing build.rs");
        assert!(error.contains("build.rs"), "{error}");

        let (tree, preset) =
            TempTree::preset_fixture("bad-rcode-meta", "custom", minimal_manifest());
        tree.write(
            "user_extensions/broken/Cargo.toml",
            "[package]\nname = \"broken\"\nversion = \"0.1.0\"\n\n[package.metadata]\nrcode = \"not-a-table\"\n",
        );
        let error = render(tree.path(), &preset).expect_err("malformed metadata");
        assert!(error.contains("[package.metadata.rcode]"), "{error}");

        let (tree, preset) = TempTree::preset_fixture("bad-entry", "custom", minimal_manifest());
        tree.write(
            "user_extensions/bad-entry/Cargo.toml",
            "[package]\nname = \"bad-entry\"\nversion = \"0.1.0\"\n\n[package.metadata.rcode]\nentry = \"not valid\"\n",
        );
        let error = render(tree.path(), &preset).expect_err("malformed entry");
        assert!(
            error.contains("invalid [package.metadata.rcode].entry"),
            "{error}"
        );

        let manifest = r#"[package]
name = "p"
version = "0.1.0"
edition = "2021"

[dependencies]
bad = { path = 42 }

[workspace]
"#;
        let (tree, preset) = TempTree::preset_fixture("bad-path-type", "custom", manifest);
        let error = render(tree.path(), &preset).expect_err("non-string path");
        assert!(error.contains("`path` must be a string"), "{error}");
    }

    #[test]
    fn creates_dependencies_table_and_rebases_explicit_build_script_path() {
        let manifest = r#"[package]
name = "rcode-bare"
version = "0.1.0"
edition = "2021"
build = "custom_build.rs"

[workspace]
"#;
        let (tree, preset) = TempTree::preset_fixture("bare", "bare", manifest);
        tree.write("presets/bare/custom_build.rs", "fn main() {}\n");
        tree.write_extension("solo", "solo-ext");

        let rendered = render(tree.path(), &preset).expect("render");
        let doc = rendered.parse::<DocumentMut>().expect("parse rendered");
        assert_eq!(
            doc["package"]["build"].as_str(),
            Some("../../bare/custom_build.rs")
        );
        assert_eq!(
            dep_path(&doc, "dependencies", "solo-ext"),
            "../../../user_extensions/solo"
        );
        let dependencies = root_table(&doc)
            .expect("root")
            .get("dependencies")
            .and_then(table_item)
            .expect("created dependencies table");
        assert!(dependencies.get("solo-ext").is_some());
    }

    #[test]
    fn preserves_explicit_and_discovered_integration_tests() {
        let manifest = r#"[package]
name = "demo"
version = "0.1.0"
edition = "2021"

[features]
cli = []

[[test]]
name = "auto_file"
path = "tests/auto_file.rs"
harness = false

[[test]]
name = "auto_dir"
harness = false

[[test]]
name = "custom"
path = "integration/custom.rs"
required-features = ["cli"]
harness = false

[workspace]
"#;
        let (tree, preset) = TempTree::preset_fixture("tests", "demo", manifest);
        for path in [
            "presets/demo/tests/auto_file.rs",
            "presets/demo/tests/auto_dir/main.rs",
            "presets/demo/tests/auto_dir/helper.rs",
            "presets/demo/tests/auto_only.rs",
            "presets/demo/tests/ignored.txt",
            "presets/demo/tests/.hidden.rs",
            "presets/demo/tests/common/mod.rs",
            "presets/demo/tests/no_main/helper.rs",
            "presets/demo/integration/custom.rs",
        ] {
            tree.write(path, "fn main() {}\n");
        }

        let rendered = render(tree.path(), &preset).expect("render");
        let doc = rendered.parse::<DocumentMut>().expect("parse rendered");
        let tests = target_tables(&doc, "test");
        assert_eq!(tests.len(), 4);

        let auto_file = find_target(&tests, "auto_file");
        assert_eq!(
            auto_file["path"].as_str(),
            Some("../../demo/tests/auto_file.rs")
        );
        assert_eq!(auto_file["harness"].as_bool(), Some(false));

        // Explicit name override with an omitted path resolves the source default.
        let auto_dir = find_target(&tests, "auto_dir");
        assert_eq!(
            auto_dir["path"].as_str(),
            Some("../../demo/tests/auto_dir/main.rs")
        );
        assert_eq!(auto_dir["harness"].as_bool(), Some(false));

        let custom = find_target(&tests, "custom");
        assert_eq!(
            custom["path"].as_str(),
            Some("../../demo/integration/custom.rs")
        );
        assert_eq!(custom["harness"].as_bool(), Some(false));
        assert_eq!(
            custom["required-features"]
                .as_array()
                .and_then(|array| array.get(0))
                .and_then(|value| value.as_str()),
            Some("cli")
        );

        let auto_only = find_target(&tests, "auto_only");
        assert_eq!(
            auto_only["path"].as_str(),
            Some("../../demo/tests/auto_only.rs")
        );
        assert!(!tests.iter().any(|table| {
            matches!(
                (*table)["name"].as_str(),
                Some(".hidden" | "common" | "no_main" | "helper")
            )
        }));
    }

    #[test]
    fn autotests_false_preserves_only_explicit_test_targets() {
        let manifest = r#"[package]
name = "demo"
version = "0.1.0"
edition = "2021"
autotests = false

[[test]]
name = "kept"
path = "tests/kept.rs"
harness = false

[workspace]
"#;
        let (tree, preset) = TempTree::preset_fixture("autotests-off", "demo", manifest);
        tree.write("presets/demo/tests/kept.rs", "fn main() {}\n");
        tree.write("presets/demo/tests/auto.rs", "fn main() {}\n");
        tree.write("presets/demo/tests/auto_dir/main.rs", "fn main() {}\n");

        let rendered = render(tree.path(), &preset).expect("render");
        let doc = rendered.parse::<DocumentMut>().expect("parse rendered");
        let tests = target_tables(&doc, "test");
        assert_eq!(tests.len(), 1);
        let kept = find_target(&tests, "kept");
        assert_eq!(kept["path"].as_str(), Some("../../demo/tests/kept.rs"));
        assert_eq!(kept["harness"].as_bool(), Some(false));
    }

    #[test]
    fn preserves_repeated_authored_dependency_keys_across_target_scopes() {
        let manifest = r#"[package]
name = "rcode-custom"
version = "0.1.0"
edition = "2021"

[dependencies]
tokio = { version = "1", features = ["rt"] }

[target.'cfg(unix)'.dependencies]
tokio = { version = "1", features = ["rt", "signal"] }

[target.'cfg(windows)'.dependencies]
tokio = { version = "1", features = ["rt", "time"] }

[workspace]
"#;
        let (tree, preset) = TempTree::preset_fixture("repeated-deps", "custom", manifest);
        tree.write_extension("local-ext", "local-ext");

        let rendered = render(tree.path(), &preset).expect("render");
        let doc = rendered.parse::<DocumentMut>().expect("parse rendered");
        assert_eq!(
            dep_path(&doc, "dependencies", "local-ext"),
            "../../../user_extensions/local-ext"
        );
        let base_features = doc["dependencies"]["tokio"]["features"]
            .as_array()
            .expect("base tokio features");
        assert_eq!(base_features.len(), 1);
        assert_eq!(
            base_features.get(0).and_then(|value| value.as_str()),
            Some("rt")
        );
        let unix_features = doc["target"]["cfg(unix)"]["dependencies"]["tokio"]["features"]
            .as_array()
            .expect("unix tokio features");
        assert_eq!(unix_features.len(), 2);
        assert_eq!(
            unix_features.get(0).and_then(|value| value.as_str()),
            Some("rt")
        );
        assert_eq!(
            unix_features.get(1).and_then(|value| value.as_str()),
            Some("signal")
        );
        let windows_features = doc["target"]["cfg(windows)"]["dependencies"]["tokio"]["features"]
            .as_array()
            .expect("windows tokio features");
        assert_eq!(windows_features.len(), 2);
        assert_eq!(
            windows_features.get(1).and_then(|value| value.as_str()),
            Some("time")
        );
    }

    #[test]
    fn supports_package_named_bin_without_path_and_rejects_other_missing_paths() {
        let manifest = r#"[package]
name = "rcode-custom"
version = "0.1.0"
edition = "2021"

[features]
cli = []

[[bin]]
name = "rcode-custom"
required-features = ["cli"]
test = false

[workspace]
"#;
        let (tree, preset) = TempTree::preset_fixture("bin-no-path", "custom", manifest);
        let rendered = render(tree.path(), &preset).expect("render");
        let doc = rendered.parse::<DocumentMut>().expect("parse rendered");
        let bins = target_tables(&doc, "bin");
        assert_eq!(bins.len(), 1);
        assert_eq!(bins[0]["name"].as_str(), Some("rcode-custom"));
        assert_eq!(bins[0]["path"].as_str(), Some("../../custom/src/main.rs"));
        assert_eq!(bins[0]["test"].as_bool(), Some(false));
        assert_eq!(
            bins[0]["required-features"]
                .as_array()
                .and_then(|array| array.get(0))
                .and_then(|value| value.as_str()),
            Some("cli")
        );

        let invalid = r#"[package]
name = "rcode-custom"
version = "0.1.0"
edition = "2021"

[[bin]]
name = "other-entry"

[workspace]
"#;
        let (tree, preset) = TempTree::preset_fixture("bin-no-path-bad", "custom", invalid);
        let error = render(tree.path(), &preset).expect_err("other missing path");
        assert!(error.contains("without path is unsupported"), "{error}");
    }

    #[test]
    fn skips_virtual_workspace_user_extension_manifests_and_rejects_malformed_ones() {
        let (tree, preset) = TempTree::preset_fixture("virtual-ws", "minimal", minimal_manifest());
        tree.write(
            "user_extensions/bundle/Cargo.toml",
            "[workspace]\nmembers = [\"nested\"]\n",
        );
        tree.write(
            "user_extensions/bundle/nested/Cargo.toml",
            "[package]\nname = \"nested-ext\"\nversion = \"0.1.0\"\n\n[package.metadata.rcode]\nentry = \"create_extension\"\n",
        );
        tree.write_extension("local-ext", "local-ext");

        let rendered = render(tree.path(), &preset).expect("skip virtual workspace child");
        let doc = rendered.parse::<DocumentMut>().expect("parse rendered");
        let dependencies = root_table(&doc)
            .expect("root")
            .get("dependencies")
            .and_then(table_item)
            .expect("dependencies");
        assert!(dependencies.get("local-ext").is_some());
        assert!(dependencies.get("nested-ext").is_none());

        tree.write("user_extensions/broken/Cargo.toml", "version = \"0.1.0\"\n");
        let error = render(tree.path(), &preset).expect_err("missing package and workspace");
        assert!(error.contains("missing [package]"), "{error}");

        let (tree, preset) = TempTree::preset_fixture("bad-ws", "minimal", minimal_manifest());
        tree.write(
            "user_extensions/broken/Cargo.toml",
            "workspace = \"not-a-table\"\n",
        );
        let error = render(tree.path(), &preset).expect_err("malformed workspace type");
        assert!(error.contains("[workspace] must be a table"), "{error}");
    }
}
