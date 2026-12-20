//! Generic name-only protected inventory over an admitted effective snapshot (`CQC-API-02`).
use crate::graph::{
    BindingGraph, DisclosurePolicy, FieldDeclaration, FieldPath, MemberSelection,
    PresentationMetadata,
};
use rcode_core::{ConfigDocument, ConfigPath, ConfigValue};
use std::collections::{BTreeMap, BTreeSet};

/// One name path step: a literal TOML key or an unnumbered array boundary.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ProtectedPathSegment {
    Key(String),
    Array,
}

/// A deterministic name-only protected path; array elements carry no numeric keys.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ProtectedPath {
    segments: Vec<ProtectedPathSegment>,
}

impl ProtectedPath {
    pub fn new(segments: impl IntoIterator<Item = ProtectedPathSegment>) -> Self {
        Self { segments: segments.into_iter().collect() }
    }

    pub fn segments(&self) -> &[ProtectedPathSegment] {
        &self.segments
    }

    pub fn keys(&self) -> impl Iterator<Item = &str> + '_ {
        self.segments.iter().filter_map(|segment| match segment {
            ProtectedPathSegment::Key(key) => Some(key.as_str()),
            ProtectedPathSegment::Array => None,
        })
    }

    /// Selector match by decoded literal-key prefix; array boundaries are transparent.
    pub fn matches_selector(&self, selector: &[String]) -> bool {
        if selector.is_empty() {
            return true;
        }
        let mut matched = 0;
        for segment in &self.segments {
            let ProtectedPathSegment::Key(key) = segment else {
                continue;
            };
            if matched >= selector.len() {
                break;
            }
            if key.as_str() != selector[matched].as_str() {
                return false;
            }
            matched += 1;
        }
        matched == selector.len()
    }

    pub(crate) fn from_field_path(path: FieldPath) -> Self {
        Self::new(
            path.segments()
                .iter()
                .map(|segment| ProtectedPathSegment::Key((*segment).to_string())),
        )
    }

    pub(crate) fn push_key(&mut self, key: impl Into<String>) {
        self.segments.push(ProtectedPathSegment::Key(key.into()));
    }

    pub(crate) fn push_array(&mut self) {
        self.segments.push(ProtectedPathSegment::Array);
    }

    pub(crate) fn pop(&mut self) {
        self.segments.pop();
    }

    pub(crate) fn matches_core_path(&self, path: &ConfigPath) -> bool {
        self.exact_keys(path.segments().iter().map(String::as_str))
    }

    fn exact_keys<'a>(&self, mut keys: impl Iterator<Item = &'a str>) -> bool {
        let mut segments = self.segments.iter();
        loop {
            match (segments.next(), keys.next()) {
                (Some(ProtectedPathSegment::Key(left)), Some(right))
                    if left.as_str() == right => {}
                (None, None) => return true,
                _ => return false,
            }
        }
    }
}

/// One protected or unrecognized setting name shown without its value.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ProtectedEntry {
    pub path: ProtectedPath,
    pub subtree: bool,
}

impl ProtectedEntry {
    pub fn new(path: impl IntoIterator<Item = ProtectedPathSegment>, subtree: bool) -> Self {
        Self { path: ProtectedPath::new(path), subtree }
    }
}

pub(crate) fn static_hidden_entries(
    selection: MemberSelection,
    base: FieldPath,
    out: &mut Vec<ProtectedEntry>,
) {
    let mut path = ProtectedPath::from_field_path(base);
    collect_static_hidden(selection, &mut path, out);
}

fn collect_static_hidden(
    selection: MemberSelection,
    path: &mut ProtectedPath,
    out: &mut Vec<ProtectedEntry>,
) {
    if selection.is_hidden() {
        out.push(ProtectedEntry { path: path.clone(), subtree: false });
        return;
    }
    match selection {
        MemberSelection::Scalar => {}
        MemberSelection::Fields(fields) => {
            for (name, child) in fields {
                path.push_key(*name);
                collect_static_hidden(*child, path, out);
                path.pop();
            }
        }
        MemberSelection::Hidden | MemberSelection::Map(_) | MemberSelection::Array(_) => {}
    }
}

impl BindingGraph {
    /// Returns the full static and snapshot-derived protected name inventory.
    pub fn inventory_entries(&self, document: Option<&ConfigDocument>) -> Vec<ProtectedEntry> {
        self.select_inventory(document, &[])
    }

    /// Selects static and snapshot-derived protected entries by decoded key prefix.
    pub fn select_inventory(
        &self,
        document: Option<&ConfigDocument>,
        selector: &[String],
    ) -> Vec<ProtectedEntry> {
        self.select_inventory_filtered(document, selector, |_| true)
    }

    /// Selects inventory entries while withholding disallowed snapshot-derived names.
    ///
    /// Static schema protections remain fixed; the filter applies only to names derived from
    /// the admitted snapshot, such as unknown structural keys and dynamic hidden labels.
    pub fn select_inventory_filtered(
        &self,
        document: Option<&ConfigDocument>,
        selector: &[String],
        mut allowed: impl FnMut(&ProtectedPath) -> bool,
    ) -> Vec<ProtectedEntry> {
        let mut entries: BTreeSet<ProtectedEntry> =
            self.protected_entries().into_iter().collect();
        if let Some(document) = document {
            let context = InventoryContext::new(self);
            context.collect(document, &mut entries, &mut allowed);
        }
        entries
            .into_iter()
            .filter(|entry| entry.path.matches_selector(selector))
            .collect()
    }
}

struct InventoryContext<'a> {
    fields: BTreeMap<Vec<String>, &'a FieldDeclaration>,
    containers: BTreeSet<Vec<String>>,
    schemas: BTreeMap<Vec<String>, MemberSelection>,
    presentations: Vec<&'a PresentationMetadata>,
    hidden_paths: BTreeSet<Vec<String>>,
    authorized_targets: BTreeSet<Vec<String>>,
}

impl<'a> InventoryContext<'a> {
    fn new(graph: &'a BindingGraph) -> Self {
        let mut fields = BTreeMap::new();
        let mut containers = BTreeSet::new();
        let mut schemas = BTreeMap::new();
        let mut presentations = Vec::new();
        let mut hidden_paths = BTreeSet::new();
        let mut authorized_targets = BTreeSet::new();
        for field in graph.declared_fields() {
            let segments: Vec<String> =
                field.path.segments().iter().map(|s| (*s).to_string()).collect();
            for length in 1..segments.len() {
                containers.insert(segments[..length].to_vec());
            }
            fields.insert(segments, field);
        }
        for metadata in graph.presentation_metadata_iter() {
            presentations.push(metadata);
            let segments: Vec<String> = metadata
                .key()
                .path()
                .segments()
                .iter()
                .map(|s| (*s).to_string())
                .collect();
            authorized_targets.insert(segments.clone());
            if let Some(selection) = metadata.member_selection() {
                let mut hidden_path = segments.clone();
                collect_declared_hidden_paths(*selection, &mut hidden_path, &mut hidden_paths);
            }
            if let Some(schema) = metadata
                .member_selection()
                .or_else(|| metadata.member_schema())
            {
                schemas.insert(segments, *schema);
            }
        }
        Self {
            fields,
            containers,
            schemas,
            presentations,
            hidden_paths,
            authorized_targets,
        }
    }

    fn path_is_independently_hidden(&self, keys: &[String]) -> bool {
        if keys.is_empty() {
            return false;
        }
        if self
            .hidden_paths
            .iter()
            .any(|hidden| keys.starts_with(hidden))
        {
            return true;
        }
        for length in 1..=keys.len() {
            if let Some(field) = self.fields.get(&keys[..length]) {
                if field.is_protected_name() || field.is_protected_subtree() {
                    return true;
                }
                if field.disclosure == DisclosurePolicy::Withhold {
                    let withhold_path = &keys[..length];
                    let on_route = self.authorized_targets.iter().any(|target| {
                        target.as_slice().starts_with(withhold_path)
                            && (keys.starts_with(target.as_slice())
                                || target.as_slice().starts_with(keys))
                    });
                    if keys.len() > length + 1 && !on_route {
                        return true;
                    }
                }
            }
        }
        false
    }

    fn path_is_withhold_authorized(&self, keys: &[String]) -> bool {
        for length in 1..=keys.len() {
            if let Some(field) = self.fields.get(&keys[..length]) {
                if field.disclosure != DisclosurePolicy::Withhold {
                    continue;
                }
                let withhold_path = &keys[..length];
                if keys.len() == length {
                    continue;
                }
                let on_route = self.authorized_targets.iter().any(|target| {
                    target.as_slice().starts_with(withhold_path)
                        && (keys.starts_with(target.as_slice())
                            || target.as_slice().starts_with(keys))
                });
                if !on_route {
                    return false;
                }
            }
        }
        true
    }

    fn collect(
        &self,
        document: &ConfigDocument,
        entries: &mut BTreeSet<ProtectedEntry>,
        allowed: &mut dyn FnMut(&ProtectedPath) -> bool,
    ) {
        self.collect_hidden(document, entries, allowed);
        let keys = Vec::new();
        let mut path = ProtectedPath::default();
        self.walk_object(document, &keys, &mut path, entries, allowed);
    }

    fn collect_hidden(
        &self,
        document: &ConfigDocument,
        entries: &mut BTreeSet<ProtectedEntry>,
        allowed: &mut dyn FnMut(&ProtectedPath) -> bool,
    ) {
        for metadata in &self.presentations {
            let Some(selection) = metadata.member_selection() else {
                continue;
            };
            let target = metadata.key().path();
            let mut path = ProtectedPath::from_field_path(target);
            let mut keys: Vec<String> =
                target.segments().iter().map(|s| (*s).to_string()).collect();
            let raw = value_at_path(document, target.segments());
            self.collect_dynamic_hidden(
                *selection,
                raw,
                &mut path,
                &mut keys,
                entries,
                allowed,
            );
        }
    }

    fn walk_object(
        &self,
        object: &ConfigDocument,
        keys: &[String],
        path: &mut ProtectedPath,
        entries: &mut BTreeSet<ProtectedEntry>,
        allowed: &mut dyn FnMut(&ProtectedPath) -> bool,
    ) {
        let mut raw_keys: Vec<&str> = object.keys().map(String::as_str).collect();
        raw_keys.sort_unstable();
        for key in raw_keys {
            let Some(value) = object.get(key) else {
                continue;
            };
            let mut child_keys = keys.to_vec();
            child_keys.push(key.to_string());
            path.push_key(key);
            if !allowed(path) {
                path.pop();
                continue;
            }
            if self.path_is_independently_hidden(&child_keys) {
                path.pop();
                continue;
            }
            if let Some(schema) = self.schemas.get(&child_keys).copied() {
                if !schema.is_hidden() && self.path_is_withhold_authorized(&child_keys) {
                    self.walk_schema(
                        schema,
                        Some(value),
                        path,
                        entries,
                        allowed,
                        &mut child_keys,
                    );
                }
            } else if self.containers.contains(&child_keys) {
                if self.path_is_withhold_authorized(&child_keys)
                    && (value.is_object() || value.is_array())
                {
                    self.walk_known_value(value, &child_keys, path, entries, allowed);
                }
            } else if self.fields.contains_key(&child_keys) {
                // Declared leaf or protected name: never classify it as unrecognized.
            } else {
                entries.insert(ProtectedEntry { path: path.clone(), subtree: false });
                if self.path_is_withhold_authorized(&child_keys)
                    && (value.is_object() || value.is_array())
                {
                    self.walk_unrecognized_value(value, path, entries, allowed);
                }
            }
            path.pop();
        }
    }

    fn walk_unrecognized_value(
        &self,
        value: &ConfigValue,
        path: &mut ProtectedPath,
        entries: &mut BTreeSet<ProtectedEntry>,
        allowed: &mut dyn FnMut(&ProtectedPath) -> bool,
    ) {
        match value {
            ConfigValue::Object(object) => {
                let mut keys: Vec<&str> = object.keys().map(String::as_str).collect();
                keys.sort_unstable();
                for key in keys {
                    let Some(child) = object.get(key) else {
                        continue;
                    };
                    path.push_key(key);
                    if allowed(path) {
                        entries.insert(ProtectedEntry { path: path.clone(), subtree: false });
                        if child.is_object() || child.is_array() {
                            self.walk_unrecognized_value(child, path, entries, allowed);
                        }
                    }
                    path.pop();
                }
            }
            ConfigValue::Array(items) => {
                for item in items {
                    path.push_array();
                    if item.is_object() || item.is_array() {
                        self.walk_unrecognized_value(item, path, entries, allowed);
                    }
                    path.pop();
                }
            }
            _ => {}
        }
    }

    fn walk_known_value(
        &self,
        value: &ConfigValue,
        keys: &[String],
        path: &mut ProtectedPath,
        entries: &mut BTreeSet<ProtectedEntry>,
        allowed: &mut dyn FnMut(&ProtectedPath) -> bool,
    ) {
        match value {
            ConfigValue::Object(object) => {
                self.walk_object(object, keys, path, entries, allowed)
            }
            ConfigValue::Array(items) => {
                for item in items {
                    path.push_array();
                    if item.is_object() || item.is_array() {
                        self.walk_known_value(item, keys, path, entries, allowed);
                    }
                    path.pop();
                }
            }
            _ => {}
        }
    }

    fn walk_schema(
        &self,
        selection: MemberSelection,
        raw: Option<&ConfigValue>,
        path: &mut ProtectedPath,
        entries: &mut BTreeSet<ProtectedEntry>,
        allowed: &mut dyn FnMut(&ProtectedPath) -> bool,
        keys: &mut Vec<String>,
    ) {
        if selection.is_hidden() || self.path_is_independently_hidden(keys) {
            return;
        }
        match selection {
            MemberSelection::Hidden | MemberSelection::Scalar => {}
            MemberSelection::Fields(fields) => {
                let Some(ConfigValue::Object(object)) = raw else {
                    return;
                };
                let mut raw_keys: Vec<&str> = object.keys().map(String::as_str).collect();
                raw_keys.sort_unstable();
                for key in raw_keys {
                    let Some(value) = object.get(key) else {
                        continue;
                    };
                    path.push_key(key);
                    keys.push(key.to_string());
                    if !allowed(path) || self.path_is_independently_hidden(keys) {
                        keys.pop();
                        path.pop();
                        continue;
                    }
                    if let Some((_, child)) = fields.iter().find(|(name, _)| *name == key) {
                        if !child.is_hidden() {
                            self.walk_schema(
                                *child,
                                Some(value),
                                path,
                                entries,
                                allowed,
                                keys,
                            );
                        }
                    } else {
                        self.walk_schema_unknown_key(value, path, entries, allowed, keys);
                    }
                    keys.pop();
                    path.pop();
                }
            }
            MemberSelection::Map(child) => {
                let Some(ConfigValue::Object(object)) = raw else {
                    return;
                };
                let mut raw_keys: Vec<&str> = object.keys().map(String::as_str).collect();
                raw_keys.sort_unstable();
                for key in raw_keys {
                    path.push_key(key);
                    keys.push(key.to_string());
                    if allowed(path) && !self.path_is_independently_hidden(keys) {
                        self.walk_schema(
                            *child,
                            object.get(key),
                            path,
                            entries,
                            allowed,
                            keys,
                        );
                    }
                    keys.pop();
                    path.pop();
                }
            }
            MemberSelection::Array(child) => {
                let Some(ConfigValue::Array(items)) = raw else {
                    return;
                };
                for item in items {
                    path.push_array();
                    self.walk_schema(*child, Some(item), path, entries, allowed, keys);
                    path.pop();
                }
            }
        }
    }

    fn walk_schema_unknown_key(
        &self,
        value: &ConfigValue,
        path: &mut ProtectedPath,
        entries: &mut BTreeSet<ProtectedEntry>,
        allowed: &mut dyn FnMut(&ProtectedPath) -> bool,
        keys: &mut Vec<String>,
    ) {
        if self.path_is_independently_hidden(keys) {
            return;
        }
        if let Some(schema) = self.schemas.get(keys).copied() {
            if !schema.is_hidden() {
                self.walk_schema(schema, Some(value), path, entries, allowed, keys);
            }
            return;
        }
        if self.containers.contains(keys) {
            self.walk_known_value(value, keys, path, entries, allowed);
            return;
        }
        if self.fields.contains_key(keys) {
            return;
        }
        entries.insert(ProtectedEntry { path: path.clone(), subtree: false });
        if value.is_object() || value.is_array() {
            self.walk_unrecognized_value(value, path, entries, allowed);
        }
    }

    fn collect_dynamic_hidden(
        &self,
        selection: MemberSelection,
        raw: Option<&ConfigValue>,
        path: &mut ProtectedPath,
        keys: &mut Vec<String>,
        entries: &mut BTreeSet<ProtectedEntry>,
        allowed: &mut dyn FnMut(&ProtectedPath) -> bool,
    ) {
        if self.path_is_independently_hidden(keys) {
            return;
        }
        if selection.is_hidden() {
            entries.insert(ProtectedEntry { path: path.clone(), subtree: false });
            return;
        }
        match selection {
            MemberSelection::Hidden | MemberSelection::Scalar => {}
            MemberSelection::Fields(fields) => {
                let object = raw.and_then(|value| value.as_object());
                for (name, child) in fields {
                    path.push_key(*name);
                    keys.push((*name).to_string());
                    let child_raw = object.and_then(|object| object.get(*name));
                    self.collect_dynamic_hidden(
                        *child,
                        child_raw,
                        path,
                        keys,
                        entries,
                        allowed,
                    );
                    keys.pop();
                    path.pop();
                }
            }
            MemberSelection::Map(child) => {
                let Some(object) = raw.and_then(|value| value.as_object()) else {
                    return;
                };
                let mut raw_keys: Vec<&str> = object.keys().map(String::as_str).collect();
                raw_keys.sort_unstable();
                for key in raw_keys {
                    path.push_key(key);
                    keys.push(key.to_string());
                    if allowed(path) {
                        let child_raw = object.get(key);
                        self.collect_dynamic_hidden(
                            *child,
                            child_raw,
                            path,
                            keys,
                            entries,
                            allowed,
                        );
                    }
                    keys.pop();
                    path.pop();
                }
            }
            MemberSelection::Array(child) => {
                let Some(items) = raw.and_then(|value| value.as_array()) else {
                    return;
                };
                for item in items {
                    path.push_array();
                    self.collect_dynamic_hidden(
                        *child,
                        Some(item),
                        path,
                        keys,
                        entries,
                        allowed,
                    );
                    path.pop();
                }
            }
        }
    }
}

fn collect_declared_hidden_paths(
    selection: MemberSelection,
    path: &mut Vec<String>,
    out: &mut BTreeSet<Vec<String>>,
) {
    if selection.is_hidden() {
        out.insert(path.clone());
        return;
    }
    match selection {
        MemberSelection::Scalar | MemberSelection::Hidden => {}
        MemberSelection::Fields(fields) => {
            for (name, child) in fields {
                path.push((*name).to_string());
                collect_declared_hidden_paths(*child, path, out);
                path.pop();
            }
        }
        MemberSelection::Map(_) | MemberSelection::Array(_) => {}
    }
}

fn value_at_path<'a>(
    document: &'a ConfigDocument,
    segments: &[&str],
) -> Option<&'a ConfigValue> {
    let mut iter = segments.iter().copied();
    let first = iter.next()?;
    let mut value = document.get(first)?;
    for segment in iter {
        value = value.as_object()?.get(segment)?;
    }
    Some(value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::{
        ApplyTiming, BindingRegistry, Candidate, DeclaredInputs, FactDeclaration, FactId, FactKey,
        FieldAbsent, FieldKey, FieldNull, OwnerDeclaration, OwnerRegistration, PartialSection,
        PersistenceSensitivity, PresentationDeclaration, PresentationKey, SectionAbsent,
        SectionNull, UnknownFields,
    };
    use rcode_core::{ConfigResolutionContext, CoreResult};

    fn owner(fields: Vec<FieldDeclaration>) -> OwnerDeclaration {
        OwnerDeclaration::new(
            "inventory",
            "inventory",
            "validate.inventory",
            SectionAbsent::Reject,
            SectionNull::Reject,
            PartialSection::RequireComplete,
            UnknownFields::Reject,
            fields,
        )
    }

    fn declared_field(
        key: FieldKey,
        path: FieldPath,
        fact: FactId,
        disclosure: DisclosurePolicy,
    ) -> FieldDeclaration {
        FieldDeclaration::new(
            key,
            path,
            fact,
            None,
            FieldAbsent::Required,
            FieldNull::Reject,
            ApplyTiming::Immediate,
            None,
            disclosure,
            PersistenceSensitivity::Ordinary,
        )
    }

    fn pure_compute(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<usize> {
        Ok(1)
    }

    fn register_fact(registration: &OwnerRegistration, fact: FactKey<usize>) {
        registration
            .register_fact(FactDeclaration::new(
                fact,
                ConfigResolutionContext::new(None),
                [],
                [],
                pure_compute,
            ))
            .unwrap();
    }

    fn map(entries: Vec<(&str, ConfigValue)>) -> ConfigDocument {
        let mut document = ConfigDocument::new();
        for (key, value) in entries {
            document.insert(key.to_string(), value);
        }
        document
    }

    fn has(entries: &[ProtectedEntry], keys: &[&str]) -> bool {
        entries.iter().any(|entry| {
            entry.path.keys().eq(keys.iter().copied())
        })
    }

    fn starts_with(entry: &ProtectedEntry, prefix: &[&str]) -> bool {
        let keys: Vec<&str> = entry.path.keys().collect();
        keys.starts_with(prefix)
    }

    #[test]
    fn schema_dispatch_stops_at_independently_opaque_and_hidden_paths() {
        const INTERNAL_KEY: FieldKey = FieldKey::new("internal");
        const INTERNAL_PATH: FieldPath = FieldPath::new(&["inventory", "internal"]);
        const INTERNAL_FACT: FactKey<usize> = FactKey::new("test.inventory.internal");
        const PARENT_KEY: FieldKey = FieldKey::new("parent");
        const PARENT_PATH: FieldPath = FieldPath::new(&["inventory", "internal", "parent"]);
        const PARENT_FACT: FactKey<usize> = FactKey::new("test.inventory.parent");
        const CHILD_KEY: FieldKey = FieldKey::new("child");
        const CHILD_PATH: FieldPath = FieldPath::new(&["inventory", "internal", "parent", "child"]);
        const CHILD_FACT: FactKey<usize> = FactKey::new("test.inventory.parent.child");
        const OPAQUE_KEY: FieldKey = FieldKey::new("opaque");
        const OPAQUE_PATH: FieldPath = FieldPath::new(&["inventory", "internal", "parent", "opaque"]);
        const OPAQUE_FACT: FactKey<usize> = FactKey::new("test.inventory.parent.opaque");
        const FOREIGN_KEY: FieldKey = FieldKey::new("foreign");
        const FOREIGN_PATH: FieldPath = FieldPath::new(&["inventory", "internal", "foreign"]);
        const FOREIGN_FACT: FactKey<usize> = FactKey::new("test.inventory.internal.foreign");

        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner(vec![
            declared_field(
                INTERNAL_KEY,
                INTERNAL_PATH,
                INTERNAL_FACT.id(),
                DisclosurePolicy::Withhold,
            ),
            declared_field(
                PARENT_KEY,
                PARENT_PATH,
                PARENT_FACT.id(),
                DisclosurePolicy::OwnerSafeProjection,
            ),
            declared_field(
                CHILD_KEY,
                CHILD_PATH,
                CHILD_FACT.id(),
                DisclosurePolicy::OwnerSafeProjection,
            ),
            declared_field(
                OPAQUE_KEY,
                OPAQUE_PATH,
                OPAQUE_FACT.id(),
                DisclosurePolicy::OwnerSafeProjection,
            )
            .with_protected_subtree(),
            declared_field(
                FOREIGN_KEY,
                FOREIGN_PATH,
                FOREIGN_FACT.id(),
                DisclosurePolicy::OwnerSafeProjection,
            ),
        ]));
        for fact in [INTERNAL_FACT, PARENT_FACT, CHILD_FACT, OPAQUE_FACT, FOREIGN_FACT] {
            register_fact(&registration, fact);
        }
        registration
            .register_presentation(
                PresentationDeclaration::new(
                    PresentationKey::new("inventory.parent", PARENT_PATH),
                    "show parent schema",
                    [],
                    [],
                )
                .with_member_selection(MemberSelection::Fields(&[(
                    "child",
                    MemberSelection::Fields(&[("leaf", MemberSelection::Scalar)]),
                )])),
            )
            .unwrap();
        registration
            .register_presentation(
                PresentationDeclaration::new(
                    PresentationKey::new("inventory.parent.child", CHILD_PATH),
                    "hide independent field",
                    [],
                    [],
                )
                .with_member_selection(MemberSelection::Hidden),
            )
            .unwrap();
        let graph = registry.verify().unwrap();
        let document = map(vec![(
            "inventory",
            ConfigValue::Object(map(vec![(
                "internal",
                ConfigValue::Object(map(vec![
                    (
                        "parent",
                        ConfigValue::Object(map(vec![
                            (
                                "child",
                                ConfigValue::Object(map(vec![
                                    (
                                        "leaf",
                                        ConfigValue::String("HIDDEN-SECRET".to_string()),
                                    ),
                                    (
                                        "leaked_child",
                                        ConfigValue::String(
                                            "HIDDEN-CHILD-SECRET".to_string(),
                                        ),
                                    ),
                                ])),
                            ),
                            (
                                "opaque",
                                ConfigValue::Object(map(vec![
                                    (
                                        "descendant",
                                        ConfigValue::String(
                                            "OPAQUE-DESCENDANT-SECRET".to_string(),
                                        ),
                                    ),
                                    (
                                        "nested",
                                        ConfigValue::Object(map(vec![(
                                            "deep",
                                            ConfigValue::String(
                                                "OPAQUE-DEEP-SECRET".to_string(),
                                            ),
                                        )])),
                                    ),
                                ])),
                            ),
                            (
                                "unknown_sibling",
                                ConfigValue::Object(map(vec![(
                                    "child",
                                    ConfigValue::String("UNKNOWN-SECRET".to_string()),
                                )])),
                            ),
                        ])),
                    ),
                    (
                        "foreign",
                        ConfigValue::Object(map(vec![
                            (
                                "secret",
                                ConfigValue::String("FOREIGN-SECRET".to_string()),
                            ),
                            (
                                "nested",
                                ConfigValue::Object(map(vec![(
                                    "deep",
                                    ConfigValue::String("FOREIGN-DEEP-SECRET".to_string()),
                                )])),
                            ),
                        ])),
                    ),
                ])),
            )])),
        )]);

        let entries = graph.select_inventory(Some(&document), &[]);
        assert!(entries.iter().any(|entry| {
            entry.subtree
                && entry
                    .path
                    .keys()
                    .eq(["inventory", "internal", "parent", "opaque"])
        }));
        assert!(has(
            &entries,
            &["inventory", "internal", "parent", "child"],
        ));
        assert!(!entries.iter().any(|entry| {
            starts_with(
                entry,
                &["inventory", "internal", "foreign"],
            ) || starts_with(
                entry,
                &["inventory", "internal", "parent", "opaque", "descendant"],
            ) || starts_with(
                entry,
                &["inventory", "internal", "parent", "opaque", "nested"],
            ) || starts_with(
                entry,
                &["inventory", "internal", "parent", "child", "leaf"],
            ) || starts_with(
                entry,
                &["inventory", "internal", "parent", "child", "leaked_child"],
            )
        }));
        assert!(has(
            &entries,
            &["inventory", "internal", "parent", "unknown_sibling"],
        ));
        assert!(has(
            &entries,
            &["inventory", "internal", "parent", "unknown_sibling", "child"],
        ));
        let debug = format!("{:?}", entries);
        for sentinel in [
            "OPAQUE-DESCENDANT-SECRET",
            "OPAQUE-DEEP-SECRET",
            "HIDDEN-SECRET",
            "HIDDEN-CHILD-SECRET",
            "leaked_child",
            "FOREIGN-SECRET",
            "FOREIGN-DEEP-SECRET",
            "UNKNOWN-SECRET",
        ] {
            assert!(!debug.contains(sentinel));
        }
    }

    #[test]
    fn whole_masked_collections_emit_container_labels_only() {
        const CONTAINER_KEY: FieldKey = FieldKey::new("container");
        const CONTAINER_PATH: FieldPath = FieldPath::new(&["inventory", "container"]);
        const CONTAINER_FACT: FactKey<usize> = FactKey::new("test.inventory.container");
        const ROOT_MASK_KEY: FieldKey = FieldKey::new("root_mask");
        const ROOT_MASK_PATH: FieldPath = FieldPath::new(&["inventory", "root_mask"]);
        const ROOT_MASK_FACT: FactKey<usize> = FactKey::new("test.inventory.root_mask");

        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner(vec![
            declared_field(
                CONTAINER_KEY,
                CONTAINER_PATH,
                CONTAINER_FACT.id(),
                DisclosurePolicy::OwnerSafeProjection,
            ),
            declared_field(
                ROOT_MASK_KEY,
                ROOT_MASK_PATH,
                ROOT_MASK_FACT.id(),
                DisclosurePolicy::OwnerSafeProjection,
            ),
        ]));
        register_fact(&registration, CONTAINER_FACT);
        register_fact(&registration, ROOT_MASK_FACT);
        registration
            .register_presentation(
                PresentationDeclaration::new(
                    PresentationKey::new("inventory.container", CONTAINER_PATH),
                    "show container members",
                    [],
                    [],
                )
                .with_member_selection(MemberSelection::Fields(&[
                    (
                        "masked_map",
                        MemberSelection::Map(&MemberSelection::Hidden),
                    ),
                    (
                        "masked_array",
                        MemberSelection::Array(&MemberSelection::Hidden),
                    ),
                    (
                        "missing_masked",
                        MemberSelection::Map(&MemberSelection::Hidden),
                    ),
                    ("visible", MemberSelection::Scalar),
                ])),
            )
            .unwrap();
        registration
            .register_presentation(
                PresentationDeclaration::new(
                    PresentationKey::new("inventory.root_mask", ROOT_MASK_PATH),
                    "show root masked map",
                    [],
                    [],
                )
                .with_member_selection(MemberSelection::Map(&MemberSelection::Hidden)),
            )
            .unwrap();
        let graph = registry.verify().unwrap();
        let document = map(vec![(
            "inventory",
            ConfigValue::Object(map(vec![
                (
                    "container",
                    ConfigValue::Object(map(vec![
                        (
                            "masked_map",
                            ConfigValue::Object(map(vec![
                                (
                                    "LEAK_MAP_KEY",
                                    ConfigValue::String("MAP-SENTINEL".to_string()),
                                ),
                                (
                                    "LEAK_MAP_KEY_TWO",
                                    ConfigValue::String("MAP-SENTINEL-TWO".to_string()),
                                ),
                            ])),
                        ),
                        (
                            "masked_array",
                            ConfigValue::Array(vec![ConfigValue::Object(map(vec![(
                                "LEAK_ARRAY_KEY",
                                ConfigValue::String("ARRAY-SENTINEL".to_string()),
                            )]))]),
                        ),
                        ("visible", ConfigValue::String("visible".to_string())),
                    ])),
                ),
                (
                    "root_mask",
                    ConfigValue::String("!command-derived-masked-string".to_string()),
                ),
            ])),
        )]);

        let entries = graph.select_inventory(Some(&document), &[]);
        for keys in [
            vec!["inventory", "container", "masked_map"],
            vec!["inventory", "container", "masked_array"],
            vec!["inventory", "container", "missing_masked"],
            vec!["inventory", "root_mask"],
        ] {
            assert!(entries.iter().any(|entry| {
                !entry.subtree && entry.path.keys().eq(keys.iter().copied())
            }));
        }
        assert!(!entries.iter().any(|entry| {
            starts_with(entry, &["inventory", "container", "masked_map", "LEAK_MAP_KEY"])
                || starts_with(
                    entry,
                    &["inventory", "container", "masked_map", "LEAK_MAP_KEY_TWO"],
                )
                || starts_with(
                    entry,
                    &["inventory", "container", "masked_array", "LEAK_ARRAY_KEY"],
                )
                || entry
                    .path
                    .keys()
                    .collect::<Vec<_>>()
                    .starts_with(&["inventory", "root_mask", "ROOT_KEY"])
        }));
        let debug = format!("{:?}", entries);
        for sentinel in [
            "LEAK_MAP_KEY",
            "LEAK_MAP_KEY_TWO",
            "LEAK_ARRAY_KEY",
            "MAP-SENTINEL",
            "ARRAY-SENTINEL",
            "command-derived-masked-string",
        ] {
            assert!(!debug.contains(sentinel));
        }

        let static_entries = graph.select_inventory(None, &[]);
        for keys in [
            vec!["inventory", "container", "masked_map"],
            vec!["inventory", "container", "masked_array"],
            vec!["inventory", "container", "missing_masked"],
            vec!["inventory", "root_mask"],
        ] {
            assert!(static_entries.iter().any(|entry| {
                !entry.subtree && entry.path.keys().eq(keys.iter().copied())
            }));
        }
    }

    #[test]
    fn dynamic_hidden_labels_are_filtered_only_at_map_identifiers() {
        const CONFIG_KEY: FieldKey = FieldKey::new("config");
        const CONFIG_PATH: FieldPath = FieldPath::new(&["inventory", "config"]);
        const CONFIG_FACT: FactKey<usize> = FactKey::new("test.inventory.config");
        const SELECTION: MemberSelection = MemberSelection::Map(&MemberSelection::Fields(&[
            ("kind", MemberSelection::Scalar),
            ("api_key", MemberSelection::Hidden),
            (
                "prompt_cache",
                MemberSelection::Fields(&[
                    ("scope", MemberSelection::Hidden),
                    ("explicit_writes", MemberSelection::Scalar),
                ]),
            ),
            (
                "extra_headers",
                MemberSelection::Map(&MemberSelection::Hidden),
            ),
            (
                "hidden_array",
                MemberSelection::Array(&MemberSelection::Hidden),
            ),
        ]));

        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner(vec![declared_field(
            CONFIG_KEY,
            CONFIG_PATH,
            CONFIG_FACT.id(),
            DisclosurePolicy::OwnerSafeProjection,
        )]));
        register_fact(&registration, CONFIG_FACT);
        registration
            .register_presentation(
                PresentationDeclaration::new(
                    PresentationKey::new("inventory.config", CONFIG_PATH),
                    "show configured providers",
                    [],
                    [],
                )
                .with_member_selection(SELECTION),
            )
            .unwrap();
        let graph = registry.verify().unwrap();
        let document = map(vec![(
            "inventory",
            ConfigValue::Object(map(vec![(
                "config",
                ConfigValue::Object(map(vec![
                    (
                        "alpha",
                        ConfigValue::Object(map(vec![
                            ("kind", ConfigValue::String("openai".to_string())),
                            (
                                "api_key",
                                ConfigValue::String("ALPHA-API-KEY-SENTINEL".to_string()),
                            ),
                            (
                                "extra_headers",
                                ConfigValue::Object(map(vec![(
                                    "X-SECRET-HEADER",
                                    ConfigValue::String("HEADER-VALUE-SENTINEL".to_string()),
                                )])),
                            ),
                            (
                                "hidden_array",
                                ConfigValue::Array(vec![ConfigValue::Object(map(vec![(
                                    "ARRAY-SECRET-KEY",
                                    ConfigValue::String("ARRAY-SECRET-VALUE".to_string()),
                                )]))]),
                            ),
                        ])),
                    ),
                    (
                        "env_provider",
                        ConfigValue::Object(map(vec![
                            ("kind", ConfigValue::String("env".to_string())),
                            (
                                "api_key",
                                ConfigValue::String("ENV-API-KEY-SENTINEL".to_string()),
                            ),
                            (
                                "prompt_cache",
                                ConfigValue::Object(map(vec![(
                                    "scope",
                                    ConfigValue::String("ENV-SCOPE-SENTINEL".to_string()),
                                )])),
                            ),
                        ])),
                    ),
                ])),
            )])),
        )]);

        let allowed = |path: &ProtectedPath| {
            path.keys().collect::<Vec<_>>() == vec!["inventory", "config", "alpha"]
        };
        let entries = graph.select_inventory_filtered(Some(&document), &[], allowed);
        assert_eq!(entries.len(), 4);
        for keys in [
            vec!["inventory", "config", "alpha", "api_key"],
            vec!["inventory", "config", "alpha", "prompt_cache", "scope"],
            vec!["inventory", "config", "alpha", "extra_headers"],
            vec!["inventory", "config", "alpha", "hidden_array"],
        ] {
            assert!(entries.iter().any(|entry| {
                !entry.subtree && entry.path.keys().eq(keys.iter().copied())
            }));
        }
        assert!(entries.iter().all(|entry| {
            !entry
                .path
                .keys()
                .collect::<Vec<_>>()
                .starts_with(&["inventory", "config", "env_provider"])
        }));
        assert!(!entries.iter().any(|entry| {
            starts_with(entry, &["inventory", "config", "alpha", "extra_headers"])
                && entry.path.keys().count() > 4
        }));
        assert!(!entries.iter().any(|entry| {
            starts_with(entry, &["inventory", "config", "alpha", "hidden_array"])
                && entry.path.keys().count() > 4
        }));
        let debug = format!("{:?}", entries);
        for sentinel in [
            "env_provider",
            "X-SECRET-HEADER",
            "ARRAY-SECRET-KEY",
            "ALPHA-API-KEY-SENTINEL",
            "HEADER-VALUE-SENTINEL",
            "ARRAY-SECRET-VALUE",
            "ENV-API-KEY-SENTINEL",
            "ENV-SCOPE-SENTINEL",
        ] {
            assert!(!debug.contains(sentinel));
        }
    }

    #[test]
    fn withheld_namespace_lists_direct_unknown_siblings_and_protects_headers_and_opaque_subtrees() {
        const SECTION_KEY: FieldKey = FieldKey::new("llm_providers");
        const SECTION_PATH: FieldPath = FieldPath::new(&["llm_providers"]);
        const SECTION_FACT: FactKey<usize> = FactKey::new("test.llm_providers");
        const PROVIDERS_KEY: FieldKey = FieldKey::new("providers");
        const PROVIDERS_PATH: FieldPath = FieldPath::new(&["llm_providers", "providers"]);
        const PROVIDERS_FACT: FactKey<usize> = FactKey::new("test.llm_providers.providers");
        const OPAQUE_KEY: FieldKey = FieldKey::new("opaque");
        const OPAQUE_PATH: FieldPath = FieldPath::new(&["llm_providers", "opaque"]);
        const OPAQUE_FACT: FactKey<usize> = FactKey::new("test.llm_providers.opaque");
        const SELECTION: MemberSelection = MemberSelection::Map(&MemberSelection::Fields(&[
            ("kind", MemberSelection::Scalar),
            ("api_key", MemberSelection::Hidden),
            ("extra_headers", MemberSelection::Hidden),
        ]));

        let registry = BindingRegistry::new();
        let registration = registry.register_owner(OwnerDeclaration::new(
            "llm_providers",
            "llm_providers",
            "validate.llm_providers",
            SectionAbsent::Reject,
            SectionNull::Reject,
            PartialSection::RequireComplete,
            UnknownFields::Ignore,
            vec![
                declared_field(
                    SECTION_KEY,
                    SECTION_PATH,
                    SECTION_FACT.id(),
                    DisclosurePolicy::Withhold,
                ),
                declared_field(
                    PROVIDERS_KEY,
                    PROVIDERS_PATH,
                    PROVIDERS_FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                ),
                declared_field(
                    OPAQUE_KEY,
                    OPAQUE_PATH,
                    OPAQUE_FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                )
                .with_protected_subtree(),
            ],
        ));
        for fact in [SECTION_FACT, PROVIDERS_FACT, OPAQUE_FACT] {
            register_fact(&registration, fact);
        }
        registration
            .register_presentation(
                PresentationDeclaration::new(
                    PresentationKey::new("llm_providers.providers", PROVIDERS_PATH),
                    "show configured providers",
                    [],
                    [],
                )
                .with_member_selection(SELECTION),
            )
            .unwrap();
        let graph = registry.verify().unwrap();
        let document = map(vec![(
            "llm_providers",
            ConfigValue::Object(map(vec![
                (
                    "providers",
                    ConfigValue::Object(map(vec![(
                        "preset-command",
                        ConfigValue::Object(map(vec![
                            ("kind", ConfigValue::String("openai_compat".to_string())),
                            (
                                "api_key",
                                ConfigValue::String("API-KEY-SENTINEL".to_string()),
                            ),
                            (
                                "extra_headers",
                                ConfigValue::Object(map(vec![(
                                    "X-Preset-Secret-Header",
                                    ConfigValue::String("HEADER-VALUE-SENTINEL".to_string()),
                                )])),
                            ),
                        ])),
                    )])),
                ),
                (
                    "unexpected_setting",
                    ConfigValue::String("UNKNOWN-SETTING-SENTINEL".to_string()),
                ),
                (
                    "unexpected_table",
                    ConfigValue::Object(map(vec![(
                        "nested_name",
                        ConfigValue::String("NESTED-TABLE-SENTINEL".to_string()),
                    )])),
                ),
                (
                    "opaque",
                    ConfigValue::Object(map(vec![
                        (
                            "subtree_child",
                            ConfigValue::String("OPAQUE-SUBTREE-SENTINEL".to_string()),
                        ),
                        (
                            "nested",
                            ConfigValue::Object(map(vec![(
                                "deep",
                                ConfigValue::String("OPAQUE-DEEP-SENTINEL".to_string()),
                            )])),
                        ),
                    ])),
                ),
            ])),
        )]);

        let selector = vec!["llm_providers".to_string()];
        let entries = graph.select_inventory(Some(&document), &selector);
        assert!(has(
            &entries,
            &["llm_providers", "unexpected_setting"],
        ));
        assert!(entries.iter().any(|entry| {
            !entry.subtree
                && entry
                    .path
                    .keys()
                    .eq(["llm_providers", "unexpected_setting"])
        }));
        assert!(has(
            &entries,
            &["llm_providers", "unexpected_table"],
        ));
        assert!(!entries.iter().any(|entry| {
            starts_with(entry, &["llm_providers", "unexpected_table", "nested_name"])
        }));
        assert!(entries.iter().any(|entry| {
            !entry.subtree
                && entry
                    .path
                    .keys()
                    .eq(["llm_providers", "providers", "preset-command", "api_key"])
        }));
        assert!(entries.iter().any(|entry| {
            !entry.subtree
                && entry
                    .path
                    .keys()
                    .eq(["llm_providers", "providers", "preset-command", "extra_headers"])
        }));
        assert!(!entries.iter().any(|entry| {
            starts_with(
                entry,
                &["llm_providers", "providers", "preset-command", "extra_headers"],
            ) && entry.path.keys().count() > 5
        }));
        assert!(entries.iter().any(|entry| {
            entry.subtree && entry.path.keys().eq(["llm_providers", "opaque"])
        }));
        assert!(!entries.iter().any(|entry| {
            starts_with(entry, &["llm_providers", "opaque", "subtree_child"])
                || starts_with(entry, &["llm_providers", "opaque", "nested"])
        }));
        assert!(entries.iter().all(|entry| {
            entry
                .path
                .keys()
                .collect::<Vec<_>>()
                .starts_with(&["llm_providers"])
        }));
        let debug = format!("{:?}", entries);
        for sentinel in [
            "X-Preset-Secret-Header",
            "API-KEY-SENTINEL",
            "HEADER-VALUE-SENTINEL",
            "UNKNOWN-SETTING-SENTINEL",
            "nested_name",
            "NESTED-TABLE-SENTINEL",
            "subtree_child",
            "OPAQUE-SUBTREE-SENTINEL",
            "OPAQUE-DEEP-SENTINEL",
        ] {
            assert!(!debug.contains(sentinel));
        }
    }
}
