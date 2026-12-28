//! Static `syn` AST, Cargo manifest, and preset defaults extraction (`DOC-API-01`).

#![forbid(unsafe_code)]

use crate::model::{ExtensionDoc, OperationMessageKindDoc, PresetDefaultDoc};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use syn::{
    Attribute, Expr, ExprCall, ExprMacro, ExprPath, ExprReference, Fields, GenericArgument, Item,
    ItemConst, ItemEnum, ItemImpl, ItemMod, ItemStruct, ItemUse, Lit, Meta, PathArguments, Type,
    UseTree,
};

/// Static metadata harvested across `rcode/extensions/*`, `contracts/protocol/`, and `presets/*`.
#[derive(Default)]
pub struct AstMetadata {
    pub extensions: Vec<ExtensionDoc>,
    pub extension_by_dir: BTreeMap<String, ExtensionAst>,
    pub shared_structs: BTreeMap<String, StructAst>,
    pub shared_enums: BTreeMap<String, EnumAst>,
    pub preset_defaults: Vec<PresetDefaultDoc>,
    pub operation_message_kinds: Vec<OperationMessageKindDoc>,
}

/// Static AST data extracted from one official extension crate.
#[derive(Default)]
pub struct ExtensionAst {
    pub owners: BTreeMap<String, OwnerAst>,
    pub field_meta: BTreeMap<String, FieldMetaAst>,
    pub structs: BTreeMap<String, StructAst>,
    pub enums: BTreeMap<String, EnumAst>,
}

/// Static policy harvested from `OwnerDeclaration::new(...)`.
#[derive(Debug, Clone, Default)]
pub struct OwnerAst {
    pub owner: String,
    pub validator_id: String,
    pub section_absent: String,
    pub section_null: String,
    pub partial_section: String,
    pub unknown_fields: String,
}

/// Static fallback field metadata harvested from `FieldDeclaration::new(...)`.
#[derive(Debug, Clone, Default)]
pub struct FieldMetaAst {
    pub apply: Option<String>,
    pub absent_policy: Option<String>,
    pub null_policy: Option<String>,
    pub disclosure: Option<String>,
    pub sensitivity: Option<String>,
}

/// Parsed Rust struct definition relevant to configuration docs.
#[derive(Debug, Clone, Default)]
pub struct StructAst {
    pub name: String,
    pub fields: BTreeMap<String, StructFieldAst>,
}

/// Parsed struct field with serde-normalized key name and doc prose.
#[derive(Debug, Clone)]
pub struct StructFieldAst {
    pub rust_type: String,
    pub doc: Option<String>,
}

/// Parsed enum definition with serde-renamed variant strings.
#[derive(Debug, Clone, Default)]
pub struct EnumAst {
    pub variants: Vec<String>,
}

/// Per-file constant resolution context (handles `const` strings, `FieldPath`, `ApplyTiming`, and `use` imports).
struct ConstScope<'a> {
    file_mod: &'a str,
    file_strs: &'a BTreeMap<String, String>,
    imports: &'a BTreeMap<String, String>,
    mod_strs: &'a BTreeMap<String, BTreeMap<String, String>>,
    unique_strs: &'a BTreeMap<String, String>,
    const_paths: &'a BTreeMap<String, Vec<String>>,
    const_timings: &'a BTreeMap<String, String>,
}

impl<'a> ConstScope<'a> {
    fn resolve_str(&self, expr: &Expr) -> Option<String> {
        match expr {
            Expr::Lit(expr_lit) => match &expr_lit.lit {
                Lit::Str(s) => Some(s.value()),
                _ => None,
            },
            Expr::Path(ExprPath { path, .. }) => self.resolve_str_path(path),
            Expr::Group(g) => self.resolve_str(&g.expr),
            Expr::Paren(p) => self.resolve_str(&p.expr),
            _ => None,
        }
    }

    fn resolve_str_path(&self, path: &syn::Path) -> Option<String> {
        let segs: Vec<String> = path.segments.iter().map(|s| s.ident.to_string()).collect();
        if segs.is_empty() {
            return None;
        }
        if segs.len() == 1 {
            let ident = &segs[0];
            if let Some(val) = self.file_strs.get(ident) {
                return Some(val.clone());
            }
            if let Some(target) = self.imports.get(ident) {
                if let Some(val) = self.lookup_qualified(target) {
                    return Some(val);
                }
            }
            if let Some(val) = self.unique_strs.get(ident) {
                return Some(val.clone());
            }
            return None;
        }
        let joined = segs.join("::");
        if let Some(val) = self.lookup_qualified(&joined) {
            return Some(val);
        }
        // Fallback: check last two segments as `<module>::<CONST>` or bare unique const.
        let last = segs.last()?;
        let prev = &segs[segs.len() - 2];
        if let Some(map) = self.mod_strs.get(prev) {
            if let Some(val) = map.get(last) {
                return Some(val.clone());
            }
        }
        // Handle `use crate::foo as bar;` or `super::CONST` where `super` resolves to parent mod.
        if prev == "super" {
            let parent = self.file_mod.rsplit_once("::").map(|(p, _)| p).unwrap_or("lib");
            if let Some(map) = self.mod_strs.get(parent) {
                if let Some(val) = map.get(last) {
                    return Some(val.clone());
                }
            }
        }
        self.unique_strs.get(last).cloned()
    }

    fn lookup_qualified(&self, qualified: &str) -> Option<String> {
        let stripped = qualified
            .strip_prefix("crate::")
            .or_else(|| qualified.strip_prefix("self::"))
            .unwrap_or(qualified);
        let (mod_path, const_name) = stripped.rsplit_once("::")?;
        if let Some(map) = self.mod_strs.get(mod_path) {
            if let Some(val) = map.get(const_name) {
                return Some(val.clone());
            }
        }
        let normalized = if mod_path == "super" {
            self.file_mod
                .rsplit_once("::")
                .map(|(p, _)| p)
                .unwrap_or("lib")
                .to_string()
        } else if let Some(rest) = mod_path.strip_prefix("super::") {
            let parent = self.file_mod.rsplit_once("::").map(|(p, _)| p).unwrap_or("");
            if parent.is_empty() || parent == "lib" {
                rest.to_string()
            } else {
                format!("{parent}::{rest}")
            }
        } else {
            mod_path.to_string()
        };
        if let Some(map) = self.mod_strs.get(&normalized) {
            if let Some(val) = map.get(const_name) {
                return Some(val.clone());
            }
        }
        let leaf_mod = normalized.rsplit("::").next().unwrap_or(&normalized);
        self.mod_strs.get(leaf_mod).and_then(|m| m.get(const_name).cloned())
    }

    fn resolve_field_path(&self, expr: &Expr) -> Option<Vec<String>> {
        if let Some(direct) = self.extract_field_path_expr(expr) {
            return Some(direct);
        }
        match expr {
            Expr::Path(ExprPath { path, .. }) => {
                let ident = path.segments.last()?.ident.to_string();
                self.const_paths.get(&ident).cloned()
            }
            Expr::Group(g) => self.resolve_field_path(&g.expr),
            Expr::Paren(p) => self.resolve_field_path(&p.expr),
            _ => None,
        }
    }

    fn extract_field_path_expr(&self, expr: &Expr) -> Option<Vec<String>> {
        match expr {
            Expr::Call(call) if is_named_call(call, "FieldPath", "new") && call.args.len() == 1 => {
                self.extract_str_slice(&call.args[0])
            }
            Expr::Group(g) => self.extract_field_path_expr(&g.expr),
            Expr::Paren(p) => self.extract_field_path_expr(&p.expr),
            _ => None,
        }
    }

    fn extract_str_slice(&self, expr: &Expr) -> Option<Vec<String>> {
        match expr {
            Expr::Reference(ExprReference { expr, .. }) => self.extract_str_slice(expr),
            Expr::Array(arr) => arr.elems.iter().map(|e| self.resolve_str(e)).collect(),
            Expr::Group(g) => self.extract_str_slice(&g.expr),
            Expr::Paren(p) => self.extract_str_slice(&p.expr),
            _ => None,
        }
    }
}

/// Scans `repo_root/rcode/` for extensions, shared protocol types, message kinds, and preset defaults.
pub fn collect_ast_metadata(repo_root: &Path) -> Result<AstMetadata, String> {
    let mut meta = AstMetadata::default();
    let rcode_dir = repo_root.join("rcode");
    let ext_root = rcode_dir.join("extensions");

    let mut ext_dirs = Vec::new();
    for entry in fs::read_dir(&ext_root).map_err(|e| format!("read {}: {e}", ext_root.display()))? {
        let entry = entry.map_err(|e| e.to_string())?;
        let path = entry.path();
        if path.is_dir() && path.join("Cargo.toml").is_file() {
            ext_dirs.push(path);
        }
    }
    ext_dirs.sort();

    for ext_dir in ext_dirs {
        let dir_name = ext_dir
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| format!("invalid extension dir name: {}", ext_dir.display()))?
            .to_string();
        meta.extensions
            .push(parse_extension_manifest(&dir_name, &ext_dir.join("Cargo.toml"))?);
        let ext_ast = parse_extension_sources(&ext_dir.join("src"))?;
        meta.extension_by_dir.insert(dir_name, ext_ast);
    }

    let protocol_src = rcode_dir.join("contracts").join("protocol").join("src");
    if protocol_src.is_dir() {
        let protocol_ast = parse_extension_sources(&protocol_src)?;
        meta.shared_structs = protocol_ast.structs;
        meta.shared_enums = protocol_ast.enums;
    }

    let op_rs = protocol_src.join("operation.rs");
    if op_rs.is_file() {
        meta.operation_message_kinds = parse_operation_message_kinds(&op_rs)?;
    }

    let presets_root = rcode_dir.join("presets");
    if presets_root.is_dir() {
        let mut preset_names = Vec::new();
        for entry in fs::read_dir(&presets_root).map_err(|e| e.to_string())? {
            let entry = entry.map_err(|e| e.to_string())?;
            let path = entry.path();
            if path.is_dir() && path.join("src").join("main.rs").is_file() {
                if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                    preset_names.push((name.to_string(), path.join("src").join("main.rs")));
                }
            }
        }
        preset_names.sort();
        for (preset, main_rs) in preset_names {
            meta.preset_defaults
                .extend(parse_preset_defaults(&preset, &main_rs)?);
        }
    }

    meta.extensions.sort_by(|a, b| a.dir.cmp(&b.dir));
    meta.preset_defaults
        .sort_by(|a, b| (&a.preset, &a.section, &a.key).cmp(&(&b.preset, &b.section, &b.key)));
    meta.operation_message_kinds
        .sort_by(|a, b| a.kind.cmp(&b.kind));

    Ok(meta)
}

fn parse_extension_manifest(dir_name: &str, path: &Path) -> Result<ExtensionDoc, String> {
    let raw = fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    let value: toml::Value =
        toml::from_str(&raw).map_err(|e| format!("parse {}: {e}", path.display()))?;
    let package = value
        .get("package")
        .and_then(|v| v.as_table())
        .ok_or_else(|| format!("missing [package] in {}", path.display()))?;
    let pkg_name = package
        .get("name")
        .and_then(|v| v.as_str())
        .unwrap_or(dir_name)
        .to_string();
    let description = package
        .get("description")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let auto_discoverable = package
        .get("metadata")
        .and_then(|v| v.get("rcode"))
        .is_some();
    let mut features: Vec<String> = value
        .get("features")
        .and_then(|v| v.as_table())
        .map(|table| {
            table
                .keys()
                .filter(|k| k.as_str() != "default")
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    features.sort();

    Ok(ExtensionDoc {
        dir: dir_name.to_string(),
        package: pkg_name,
        description,
        auto_discoverable,
        features,
    })
}

struct ParsedSourceFile {
    mod_path: String,
    file_strs: BTreeMap<String, String>,
    imports: BTreeMap<String, String>,
    file: syn::File,
}

fn module_path_for_file(src_dir: &Path, path: &Path) -> String {
    let rel = path.strip_prefix(src_dir).unwrap_or(path);
    let mut parts: Vec<String> = rel
        .components()
        .filter_map(|c| c.as_os_str().to_str().map(str::to_string))
        .collect();
    if let Some(last) = parts.last_mut() {
        if let Some(stem) = last.strip_suffix(".rs") {
            *last = stem.to_string();
        }
    }
    if parts.len() > 1 && parts.last().is_some_and(|p| p == "mod") {
        parts.pop();
    }
    parts.join("::")
}

fn parse_extension_sources(src_dir: &Path) -> Result<ExtensionAst, String> {
    let mut ast = ExtensionAst::default();
    let mut rs_files = Vec::new();
    collect_rs_files(src_dir, &mut rs_files)?;
    rs_files.sort();

    let mut mod_strs: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    let mut str_candidates: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut raw_const_paths: Vec<(String, BTreeMap<String, String>, BTreeMap<String, String>, String, Expr)> = Vec::new();
    let mut const_timings: BTreeMap<String, String> = BTreeMap::new();
    let mut parsed_files = Vec::new();

    for path in rs_files {
        let raw = fs::read_to_string(&path).map_err(|e| format!("read {}: {e}", path.display()))?;
        let file = syn::parse_file(&raw)
            .map_err(|e| format!("parse {}: {e}", path.display()))?;
        let mod_path = module_path_for_file(src_dir, &path);
        let mut file_strs = BTreeMap::new();
        let mut imports = BTreeMap::new();
        collect_consts_and_imports(
            &file.items,
            &mod_path,
            &mut file_strs,
            &mut imports,
            &mut raw_const_paths,
            &mut const_timings,
        );
        for (k, v) in &file_strs {
            str_candidates.entry(k.clone()).or_default().insert(v.clone());
        }
        mod_strs
            .entry(mod_path.clone())
            .or_default()
            .extend(file_strs.clone());
        if let Some(leaf) = mod_path.rsplit("::").next() {
            mod_strs
                .entry(leaf.to_string())
                .or_default()
                .extend(file_strs.clone());
        }
        parsed_files.push(ParsedSourceFile {
            mod_path,
            file_strs,
            imports,
            file,
        });
    }

    // Build unambiguous crate-wide string const lookup.
    let mut unique_strs = BTreeMap::new();
    for (k, vals) in str_candidates {
        if vals.len() == 1 {
            if let Some(val) = vals.into_iter().next() {
                unique_strs.insert(k, val);
            }
        }
    }

    // Resolve FieldPath consts using the full string-const maps.
    let mut const_paths: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (file_mod, file_strs, imports, name, expr) in &raw_const_paths {
        let scope = ConstScope {
            file_mod,
            file_strs,
            imports,
            mod_strs: &mod_strs,
            unique_strs: &unique_strs,
            const_paths: &const_paths,
            const_timings: &const_timings,
        };
        if let Some(segments) = scope.extract_field_path_expr(expr) {
            const_paths.insert(name.clone(), segments);
        }
    }

    // Extract structs, enums, OwnerDeclaration::new, and FieldDeclaration::new.
    for pf in &parsed_files {
        let scope = ConstScope {
            file_mod: &pf.mod_path,
            file_strs: &pf.file_strs,
            imports: &pf.imports,
            mod_strs: &mod_strs,
            unique_strs: &unique_strs,
            const_paths: &const_paths,
            const_timings: &const_timings,
        };
        collect_types_and_decls(&pf.file.items, &scope, &mut ast);
    }

    Ok(ast)
}

fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
    if !dir.is_dir() {
        return Ok(());
    }
    for entry in fs::read_dir(dir).map_err(|e| format!("read {}: {e}", dir.display()))? {
        let entry = entry.map_err(|e| e.to_string())?;
        let path = entry.path();
        if path.is_dir() {
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if name == "tests" {
                continue;
            }
            collect_rs_files(&path, out)?;
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if name == "tests.rs" || name.ends_with("_tests.rs") || name.starts_with("test_") {
                continue;
            }
            out.push(path);
        }
    }
    Ok(())
}

fn is_cfg_test(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|attr| {
        if !attr.path().is_ident("cfg") {
            return false;
        }
        let mut found = false;
        let _ = attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("test") {
                found = true;
            }
            Ok(())
        });
        found
    })
}

fn collect_consts_and_imports(
    items: &[Item],
    mod_path: &str,
    file_strs: &mut BTreeMap<String, String>,
    imports: &mut BTreeMap<String, String>,
    raw_const_paths: &mut Vec<(String, BTreeMap<String, String>, BTreeMap<String, String>, String, Expr)>,
    const_timings: &mut BTreeMap<String, String>,
) {
    for item in items {
        if let Item::Use(ItemUse { attrs, tree, .. }) = item {
            if !is_cfg_test(attrs) {
                collect_use_tree(tree, "", imports);
            }
        }
    }
    for item in items {
        match item {
            Item::Const(item_const) if !is_cfg_test(&item_const.attrs) => {
                parse_const_binding(
                    item_const,
                    mod_path,
                    file_strs,
                    imports,
                    raw_const_paths,
                    const_timings,
                );
            }
            Item::Mod(ItemMod {
                attrs,
                ident,
                content: Some((_, inner)),
                ..
            }) if !is_cfg_test(attrs) => {
                let child_mod = format!("{mod_path}::{ident}");
                collect_consts_and_imports(
                    inner,
                    &child_mod,
                    file_strs,
                    imports,
                    raw_const_paths,
                    const_timings,
                );
            }
            _ => {}
        }
    }
}

fn collect_use_tree(tree: &UseTree, prefix: &str, out: &mut BTreeMap<String, String>) {
    match tree {
        UseTree::Path(p) => {
            let next = if prefix.is_empty() {
                p.ident.to_string()
            } else {
                format!("{prefix}::{}", p.ident)
            };
            collect_use_tree(&p.tree, &next, out);
        }
        UseTree::Name(n) => {
            let target = if prefix.is_empty() {
                n.ident.to_string()
            } else {
                format!("{prefix}::{}", n.ident)
            };
            out.insert(n.ident.to_string(), target);
        }
        UseTree::Rename(r) => {
            let target = if prefix.is_empty() {
                r.ident.to_string()
            } else {
                format!("{prefix}::{}", r.ident)
            };
            out.insert(r.rename.to_string(), target);
        }
        UseTree::Group(g) => {
            for item in &g.items {
                collect_use_tree(item, prefix, out);
            }
        }
        UseTree::Glob(_) => {}
    }
}

fn parse_const_binding(
    item: &ItemConst,
    mod_path: &str,
    file_strs: &mut BTreeMap<String, String>,
    imports: &BTreeMap<String, String>,
    raw_const_paths: &mut Vec<(String, BTreeMap<String, String>, BTreeMap<String, String>, String, Expr)>,
    const_timings: &mut BTreeMap<String, String>,
) {
    let name = item.ident.to_string();
    if let Some(val) = lit_str(&item.expr) {
        file_strs.insert(name, val);
    } else if matches_field_path_expr(&item.expr) {
        raw_const_paths.push((
            mod_path.to_string(),
            file_strs.clone(),
            imports.clone(),
            name,
            (*item.expr).clone(),
        ));
    } else if let Some(timing) = extract_apply_timing_expr(&item.expr, const_timings) {
        const_timings.insert(name, timing);
    }
}

fn matches_field_path_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Call(call) => is_named_call(call, "FieldPath", "new") && call.args.len() == 1,
        Expr::Group(g) => matches_field_path_expr(&g.expr),
        Expr::Paren(p) => matches_field_path_expr(&p.expr),
        _ => false,
    }
}

fn collect_types_and_decls(items: &[Item], scope: &ConstScope<'_>, ast: &mut ExtensionAst) {
    for item in items {
        match item {
            Item::Struct(item_struct) if !is_cfg_test(&item_struct.attrs) => {
                let s = parse_struct(item_struct);
                ast.structs.insert(s.name.clone(), s);
            }
            Item::Enum(item_enum) if !is_cfg_test(&item_enum.attrs) => {
                let e = parse_enum(item_enum);
                ast.enums.insert(item_enum.ident.to_string(), e);
            }
            Item::Fn(item_fn) if !is_cfg_test(&item_fn.attrs) => {
                scan_block_for_decls(&item_fn.block.stmts, scope, ast);
            }
            Item::Impl(ItemImpl { attrs, items, .. }) if !is_cfg_test(attrs) => {
                for impl_item in items {
                    if let syn::ImplItem::Fn(method) = impl_item {
                        if !is_cfg_test(&method.attrs) {
                            scan_block_for_decls(&method.block.stmts, scope, ast);
                        }
                    }
                }
            }
            Item::Mod(ItemMod {
                attrs,
                content: Some((_, inner)),
                ..
            }) if !is_cfg_test(attrs) => {
                collect_types_and_decls(inner, scope, ast);
            }
            _ => {}
        }
    }
}

fn scan_block_for_decls(stmts: &[syn::Stmt], scope: &ConstScope<'_>, ast: &mut ExtensionAst) {
    for stmt in stmts {
        match stmt {
            syn::Stmt::Local(local) => {
                if let Some(init) = &local.init {
                    scan_expr_for_decls(&init.expr, scope, ast);
                    if let Some((_, diverge)) = &init.diverge {
                        scan_expr_for_decls(diverge, scope, ast);
                    }
                }
            }
            syn::Stmt::Expr(expr, _) => {
                scan_expr_for_decls(expr, scope, ast);
            }
            _ => {}
        }
    }
}

fn scan_expr_for_decls(expr: &Expr, scope: &ConstScope<'_>, ast: &mut ExtensionAst) {
    match expr {
        Expr::Call(call) => {
            if is_named_call(call, "OwnerDeclaration", "new") && call.args.len() >= 7 {
                if let (
                    Some(owner),
                    Some(namespace),
                    Some(validator_id),
                    Some(section_absent),
                    Some(section_null),
                    Some(partial_section),
                    Some(unknown_fields),
                ) = (
                    scope.resolve_str(&call.args[0]),
                    scope.resolve_str(&call.args[1]),
                    scope.resolve_str(&call.args[2]),
                    format_policy_expr(&call.args[3]),
                    format_policy_expr(&call.args[4]),
                    format_policy_expr(&call.args[5]),
                    format_policy_expr(&call.args[6]),
                ) {
                    ast.owners.insert(
                        namespace,
                        OwnerAst {
                            owner,
                            validator_id,
                            section_absent,
                            section_null,
                            partial_section,
                            unknown_fields,
                        },
                    );
                }
            } else if is_named_call(call, "FieldDeclaration", "new") && call.args.len() >= 10 {
                if let Some(segments) = scope.resolve_field_path(&call.args[1]) {
                    let path = segments.join(".");
                    ast.field_meta.insert(
                        path,
                        FieldMetaAst {
                            absent_policy: format_policy_expr(&call.args[4]),
                            null_policy: format_policy_expr(&call.args[5]),
                            apply: extract_apply_timing_expr(&call.args[6], scope.const_timings),
                            disclosure: format_policy_expr(&call.args[8]),
                            sensitivity: format_policy_expr(&call.args[9]),
                        },
                    );
                }
            }
            for arg in &call.args {
                scan_expr_for_decls(arg, scope, ast);
            }
            scan_expr_for_decls(&call.func, scope, ast);
        }
        Expr::MethodCall(mc) => {
            scan_expr_for_decls(&mc.receiver, scope, ast);
            for arg in &mc.args {
                scan_expr_for_decls(arg, scope, ast);
            }
        }
        Expr::Block(b) => scan_block_for_decls(&b.block.stmts, scope, ast),
        Expr::Array(arr) => {
            for elem in &arr.elems {
                scan_expr_for_decls(elem, scope, ast);
            }
        }
        Expr::Macro(ExprMacro { mac, .. }) => {
            if mac.path.segments.last().is_some_and(|s| s.ident == "vec") {
                if let Ok(parsed) = syn::parse2::<ExprList>(mac.tokens.clone()) {
                    for elem in parsed.elems {
                        scan_expr_for_decls(&elem, scope, ast);
                    }
                }
            }
        }
        Expr::If(e) => {
            scan_expr_for_decls(&e.cond, scope, ast);
            scan_block_for_decls(&e.then_branch.stmts, scope, ast);
            if let Some((_, else_branch)) = &e.else_branch {
                scan_expr_for_decls(else_branch, scope, ast);
            }
        }
        Expr::Match(e) => {
            scan_expr_for_decls(&e.expr, scope, ast);
            for arm in &e.arms {
                scan_expr_for_decls(&arm.body, scope, ast);
            }
        }
        Expr::Return(e) => {
            if let Some(inner) = &e.expr {
                scan_expr_for_decls(inner, scope, ast);
            }
        }
        Expr::Try(e) => scan_expr_for_decls(&e.expr, scope, ast),
        Expr::Reference(e) => scan_expr_for_decls(&e.expr, scope, ast),
        Expr::Paren(e) => scan_expr_for_decls(&e.expr, scope, ast),
        Expr::Group(e) => scan_expr_for_decls(&e.expr, scope, ast),
        Expr::Let(e) => scan_expr_for_decls(&e.expr, scope, ast),
        Expr::Closure(e) => scan_expr_for_decls(&e.body, scope, ast),
        _ => {}
    }
}

struct ExprList {
    elems: syn::punctuated::Punctuated<Expr, syn::Token![,]>,
}

impl syn::parse::Parse for ExprList {
    fn parse(input: syn::parse::ParseStream<'_>) -> syn::Result<Self> {
        Ok(Self {
            elems: syn::punctuated::Punctuated::parse_terminated(input)?,
        })
    }
}

fn is_named_call(call: &ExprCall, type_name: &str, fn_name: &str) -> bool {
    let Expr::Path(ExprPath { path, .. }) = call.func.as_ref() else {
        return false;
    };
    let len = path.segments.len();
    len >= 2
        && path.segments[len - 2].ident == type_name
        && path.segments[len - 1].ident == fn_name
}

fn lit_str(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Lit(expr_lit) => match &expr_lit.lit {
            Lit::Str(s) => Some(s.value()),
            _ => None,
        },
        Expr::Group(g) => lit_str(&g.expr),
        Expr::Paren(p) => lit_str(&p.expr),
        _ => None,
    }
}

fn extract_apply_timing_expr(
    expr: &Expr,
    const_timings: &BTreeMap<String, String>,
) -> Option<String> {
    match expr {
        Expr::Path(ExprPath { path, .. }) => {
            let last = path.segments.last()?.ident.to_string();
            if path.segments.len() >= 2
                && path.segments[path.segments.len() - 2].ident == "ApplyTiming"
            {
                return Some(apply_variant_name(&last));
            }
            const_timings.get(&last).cloned()
        }
        Expr::Call(call) => {
            let Expr::Path(ExprPath { path, .. }) = call.func.as_ref() else {
                return None;
            };
            let last = path.segments.last()?.ident.to_string();
            if last == "OwnerDefined" && call.args.len() == 1 {
                return lit_str(&call.args[0]);
            }
            None
        }
        Expr::Group(g) => extract_apply_timing_expr(&g.expr, const_timings),
        Expr::Paren(p) => extract_apply_timing_expr(&p.expr, const_timings),
        _ => None,
    }
}

fn apply_variant_name(variant: &str) -> String {
    match variant {
        "Immediate" => "immediate".to_string(),
        "NextUse" => "next_use".to_string(),
        "NextTurn" => "next_turn".to_string(),
        "NewSession" => "new_session".to_string(),
        "Restart" => "restart".to_string(),
        other => other.to_string(),
    }
}

fn format_policy_expr(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Path(ExprPath { path, .. }) => {
            let last = path.segments.last()?.ident.to_string();
            Some(to_snake_case(&last))
        }
        Expr::Call(call) => {
            let Expr::Path(ExprPath { path, .. }) = call.func.as_ref() else {
                return None;
            };
            let last = path.segments.last()?.ident.to_string();
            if last == "OwnerSpecific" && call.args.len() == 1 {
                return lit_str(&call.args[0]);
            }
            Some(to_snake_case(&last))
        }
        Expr::Group(g) => format_policy_expr(&g.expr),
        Expr::Paren(p) => format_policy_expr(&p.expr),
        _ => None,
    }
}

fn parse_struct(item: &ItemStruct) -> StructAst {
    let rename_all = serde_rename_all(&item.attrs);
    let mut fields = BTreeMap::new();
    if let Fields::Named(named) = &item.fields {
        for field in &named.named {
            let Some(ident) = &field.ident else {
                continue;
            };
            let raw_name = ident.to_string();
            let key = serde_rename(&field.attrs)
                .unwrap_or_else(|| apply_rename_all(&raw_name, rename_all.as_deref()));
            fields.insert(
                key,
                StructFieldAst {
                    rust_type: format_type(&field.ty),
                    doc: extract_doc_comments(&field.attrs),
                },
            );
        }
    }
    StructAst {
        name: item.ident.to_string(),
        fields,
    }
}

fn parse_enum(item: &ItemEnum) -> EnumAst {
    let rename_all = serde_rename_all(&item.attrs);
    let variants = item
        .variants
        .iter()
        .map(|variant| {
            serde_rename(&variant.attrs).unwrap_or_else(|| {
                apply_rename_all(&variant.ident.to_string(), rename_all.as_deref())
            })
        })
        .collect();
    EnumAst { variants }
}

pub fn extract_doc_comments(attrs: &[Attribute]) -> Option<String> {
    let mut lines = Vec::new();
    for attr in attrs {
        if !attr.path().is_ident("doc") {
            continue;
        }
        if let Meta::NameValue(nv) = &attr.meta {
            if let Expr::Lit(expr_lit) = &nv.value {
                if let Lit::Str(lit) = &expr_lit.lit {
                    let trimmed = lit.value().trim().to_string();
                    if !trimmed.is_empty() {
                        lines.push(trimmed);
                    }
                }
            }
        }
    }
    if lines.is_empty() {
        None
    } else {
        Some(lines.join(" "))
    }
}

fn serde_rename(attrs: &[Attribute]) -> Option<String> {
    let mut rename = None;
    for attr in attrs {
        if !attr.path().is_ident("serde") {
            continue;
        }
        let _ = attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("rename") {
                if let Ok(value) = meta.value() {
                    if let Ok(lit) = value.parse::<syn::LitStr>() {
                        rename = Some(lit.value());
                    }
                }
            } else if meta.input.peek(syn::Token![=]) {
                let _ = meta.value().and_then(|v| v.parse::<syn::Expr>());
            }
            Ok(())
        });
    }
    rename
}

fn serde_rename_all(attrs: &[Attribute]) -> Option<String> {
    let mut rename_all = None;
    for attr in attrs {
        if !attr.path().is_ident("serde") {
            continue;
        }
        let _ = attr.parse_nested_meta(|meta| {
            if meta.path.is_ident("rename_all") {
                if let Ok(value) = meta.value() {
                    if let Ok(lit) = value.parse::<syn::LitStr>() {
                        rename_all = Some(lit.value());
                    }
                }
            } else if meta.input.peek(syn::Token![=]) {
                let _ = meta.value().and_then(|v| v.parse::<syn::Expr>());
            }
            Ok(())
        });
    }
    rename_all
}

fn apply_rename_all(name: &str, rule: Option<&str>) -> String {
    match rule {
        Some("snake_case") => to_snake_case(name),
        Some("kebab-case") => to_snake_case(name).replace('_', "-"),
        Some("lowercase") => name.to_ascii_lowercase(),
        _ => name.to_string(),
    }
}

pub fn to_snake_case(input: &str) -> String {
    let mut out = String::new();
    let chars: Vec<char> = input.chars().collect();
    for (idx, ch) in chars.iter().enumerate() {
        if ch.is_ascii_uppercase() {
            if idx > 0 {
                let prev = chars[idx - 1];
                let next_is_lower = chars.get(idx + 1).is_some_and(|c| c.is_ascii_lowercase());
                if prev.is_ascii_lowercase()
                    || prev.is_ascii_digit()
                    || (prev.is_ascii_uppercase() && next_is_lower)
                {
                    out.push('_');
                }
            }
            out.push(ch.to_ascii_lowercase());
        } else {
            out.push(*ch);
        }
    }
    out
}

pub fn format_type(ty: &Type) -> String {
    match ty {
        Type::Path(tp) => tp
            .path
            .segments
            .iter()
            .map(|seg| {
                let ident = seg.ident.to_string();
                match &seg.arguments {
                    PathArguments::None => ident,
                    PathArguments::AngleBracketed(ab) => {
                        let args: Vec<String> = ab
                            .args
                            .iter()
                            .filter_map(|arg| match arg {
                                GenericArgument::Type(inner) => Some(format_type(inner)),
                                _ => None,
                            })
                            .collect();
                        if args.is_empty() {
                            ident
                        } else {
                            format!("{ident}<{}>", args.join(", "))
                        }
                    }
                    PathArguments::Parenthesized(_) => ident,
                }
            })
            .collect::<Vec<_>>()
            .join("::"),
        Type::Reference(tr) => format!("&{}", format_type(&tr.elem)),
        Type::Slice(ts) => format!("[{}]", format_type(&ts.elem)),
        Type::Array(ta) => format!("[{}]", format_type(&ta.elem)),
        Type::Tuple(tt) => {
            let elems: Vec<String> = tt.elems.iter().map(format_type).collect();
            format!("({})", elems.join(", "))
        }
        _ => String::new(),
    }
}

fn parse_operation_message_kinds(path: &Path) -> Result<Vec<OperationMessageKindDoc>, String> {
    let raw = fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    let file = syn::parse_file(&raw).map_err(|e| format!("parse {}: {e}", path.display()))?;
    let mut kinds = Vec::new();
    for item in file.items {
        if let Item::Mod(ItemMod {
            ident,
            content: Some((_, inner)),
            ..
        }) = item
        {
            if ident == "operation_message_kinds" {
                for mod_item in inner {
                    if let Item::Const(c) = mod_item {
                        if let Some(kind) = lit_str(&c.expr) {
                            kinds.push(OperationMessageKindDoc {
                                constant: c.ident.to_string(),
                                kind,
                            });
                        }
                    }
                }
            }
        }
    }
    Ok(kinds)
}

fn parse_preset_defaults(preset: &str, path: &Path) -> Result<Vec<PresetDefaultDoc>, String> {
    let raw = fs::read_to_string(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    let file = syn::parse_file(&raw).map_err(|e| format!("parse {}: {e}", path.display()))?;
    let mut defaults = Vec::new();
    for item in &file.items {
        if let Item::Fn(item_fn) = item {
            if !is_cfg_test(&item_fn.attrs) {
                scan_block_for_preset_defaults(preset, &item_fn.block.stmts, &mut defaults);
            }
        }
    }
    Ok(defaults)
}

fn scan_block_for_preset_defaults(
    preset: &str,
    stmts: &[syn::Stmt],
    out: &mut Vec<PresetDefaultDoc>,
) {
    for stmt in stmts {
        if let syn::Stmt::Expr(expr, _) = stmt {
            scan_expr_for_preset_defaults(preset, expr, out);
        }
    }
}

fn scan_expr_for_preset_defaults(preset: &str, expr: &Expr, out: &mut Vec<PresetDefaultDoc>) {
    if let Expr::MethodCall(mc) = expr {
        if mc.method == "insert" && mc.args.len() == 2 {
            let section = extract_to_string_arg(&mc.args[0]);
            if let (Some(section), Some(value)) = (section, extract_json_macro(&mc.args[1])) {
                if let serde_json::Value::Object(map) = value {
                    for (key, val) in map {
                        out.push(PresetDefaultDoc {
                            preset: preset.to_string(),
                            section: section.clone(),
                            key,
                            value: format_json_value(&val),
                        });
                    }
                }
            }
        }
    }
}

fn extract_to_string_arg(expr: &Expr) -> Option<String> {
    match expr {
        Expr::MethodCall(mc) if mc.method == "to_string" || mc.method == "into" => {
            lit_str(&mc.receiver)
        }
        _ => lit_str(expr),
    }
}

fn extract_json_macro(expr: &Expr) -> Option<serde_json::Value> {
    let Expr::Macro(ExprMacro { mac, .. }) = expr else {
        return None;
    };
    if mac.path.segments.last()?.ident != "json" {
        return None;
    }
    let cleaned = strip_trailing_commas(&mac.tokens.to_string());
    serde_json::from_str(&cleaned).ok()
}

fn strip_trailing_commas(input: &str) -> String {
    let chars: Vec<char> = input.chars().collect();
    let mut out = String::with_capacity(input.len());
    let mut in_string = false;
    let mut escape = false;
    for (i, ch) in chars.iter().enumerate() {
        if in_string {
            out.push(*ch);
            if escape {
                escape = false;
            } else if *ch == '\\' {
                escape = true;
            } else if *ch == '"' {
                in_string = false;
            }
            continue;
        }
        if *ch == '"' {
            in_string = true;
            out.push(*ch);
            continue;
        }
        if *ch == ',' {
            let next = chars[i + 1..].iter().find(|c| !c.is_whitespace());
            if matches!(next, Some('}') | Some(']')) {
                continue;
            }
        }
        out.push(*ch);
    }
    out
}

fn format_json_value(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(s) => format!("\"{s}\""),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_struct_docs_and_serde_enum_variants() {
        let source = r#"
            /// Sample config section.
            #[serde(default)]
            pub struct SampleConfig {
                /// Active storage mode.
                #[serde(rename = "storage_mode")]
                pub mode: StorageMode,
                /// Optional timeout in seconds.
                pub timeout_secs: Option<u64>,
            }

            #[serde(rename_all = "snake_case")]
            pub enum StorageMode {
                InMemory,
                #[serde(rename = "jsonl_v2")]
                Jsonl,
            }
        "#;
        let file = syn::parse_file(source).expect("parse sample");
        let empty_strs = BTreeMap::new();
        let empty_mod_strs = BTreeMap::new();
        let empty_paths = BTreeMap::new();
        let empty_timings = BTreeMap::new();
        let scope = ConstScope {
            file_mod: "sample",
            file_strs: &empty_strs,
            imports: &empty_strs,
            mod_strs: &empty_mod_strs,
            unique_strs: &empty_strs,
            const_paths: &empty_paths,
            const_timings: &empty_timings,
        };
        let mut ast = ExtensionAst::default();
        collect_types_and_decls(&file.items, &scope, &mut ast);

        let s = ast.structs.get("SampleConfig").expect("struct found");
        let mode = s.fields.get("storage_mode").expect("renamed field found");
        assert_eq!(mode.doc.as_deref(), Some("Active storage mode."));
        assert_eq!(mode.rust_type, "StorageMode");
        let timeout = s.fields.get("timeout_secs").expect("timeout field found");
        assert_eq!(timeout.rust_type, "Option<u64>");

        let e = ast.enums.get("StorageMode").expect("enum found");
        assert_eq!(e.variants, vec!["in_memory", "jsonl_v2"]);
    }
}
