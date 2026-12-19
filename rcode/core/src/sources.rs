//! Owner-bound typed source preparation for the engine lifecycle (`CORE-API-01/02`).

use crate::engine::Extension;
use crate::error::{CoreError, CoreResult};
use crate::scope::Scope;
use crate::util::lock_or_recover;
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};

/// Typed values captured before source writers run.
#[derive(Default)]
pub struct SourceInputs {
    values: Mutex<HashMap<TypeId, Arc<dyn Any + Send + Sync>>>,
    failure: Option<SourceInputFailure>,
}

struct SourceInputFailure {
    field: Option<String>,
    reason: &'static str,
}

impl SourceInputs {
    /// Records a caller-only, value-free diagnostic for this input hook's failure.
    pub fn report_failure(&mut self, field: Option<&str>, reason: &'static str) {
        self.failure = Some(SourceInputFailure {
            field: field.map(str::to_owned),
            reason,
        });
    }

    pub(crate) fn clear_failure(&mut self) {
        self.failure = None;
    }

    pub(crate) fn clear_values(&self) {
        let values = {
            let mut values = lock_or_recover(&self.values);
            std::mem::take(&mut *values)
        };
        drop(values);
    }


    pub(crate) fn take_failure_error(&mut self, owner: &str) -> Option<CoreError> {
        self.failure.take().map(|failure| {
            let message = match failure.field {
                Some(field) => {
                    let escaped_field = field
                        .chars()
                        .flat_map(|character| character.escape_default())
                        .collect::<String>();
                    format!(
                        "configuration source input preparation failed for owner '{owner}' at field '{escaped_field}': {}",
                        failure.reason
                    )
                }
                None => format!(
                    "configuration source input preparation failed for owner '{owner}': {}",
                    failure.reason
                ),
            };
            CoreError::Config(message)
        })
    }

    /// Inserts one value for its concrete type.
    pub fn insert<T: Send + Sync + 'static>(&mut self, value: Arc<T>) -> CoreResult<()> {
        let mut values = lock_or_recover(&self.values);
        match values.entry(TypeId::of::<T>()) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(value);
                Ok(())
            }
            std::collections::hash_map::Entry::Occupied(_) => Err(CoreError::Config(
                "a source input of this type is already present".to_string(),
            )),
        }
    }

    /// Returns a shared value of exactly `T`, if one was inserted.
    pub fn get<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        lock_or_recover(&self.values)
            .get(&TypeId::of::<T>())
            .and_then(|value| Arc::clone(value).downcast::<T>().ok())
    }
}

struct SourceEntry {
    owner: String,
    type_id: TypeId,
    value: Option<Box<dyn Any + Send + Sync>>,
}

/// Typed writes staged by one source preparation pass.
pub struct PreparedSources {
    inputs: SourceInputs,
    entries: Mutex<Vec<SourceEntry>>,
}

impl PreparedSources {
    fn new(inputs: SourceInputs) -> Self {
        Self {
            inputs,
            entries: Mutex::new(Vec::new()),
        }
    }

    fn push<T: Send + Sync + 'static>(&self, owner: &str, value: T) {
        lock_or_recover(&self.entries).push(SourceEntry {
            owner: owner.to_string(),
            type_id: TypeId::of::<T>(),
            value: Some(Box::new(value)),
        });
    }

    /// Returns the immutable inputs shared with every writer in this pass.
    pub fn inputs(&self) -> &SourceInputs {
        &self.inputs
    }

    /// Drains values of exactly `T`, preserving their insertion order and owner tags.
    pub fn take<T: Send + Sync + 'static>(&self) -> Vec<(String, T)> {
        let mut values = Vec::new();
        lock_or_recover(&self.entries).retain_mut(|entry| {
            if entry.type_id != TypeId::of::<T>() {
                return true;
            }
            let value = entry.value.take().expect("source entry value is present");
            match value.downcast::<T>() {
                Ok(value) => {
                    values.push((std::mem::take(&mut entry.owner), *value));
                    false
                }
                Err(value) => {
                    entry.value = Some(value);
                    true
                }
            }
        });
        values
    }
}

/// Core-created, owner-bound capability passed to one extension during preparation.
pub struct SourceContext<'a> {
    scope: &'a Scope,
    owner: &'a str,
    prepared: &'a PreparedSources,
}

impl SourceContext<'_> {
    pub fn scope(&self) -> &Scope {
        self.scope
    }

    pub fn owner(&self) -> &str {
        self.owner
    }

    /// Returns the inputs shared with every writer in this pass.
    pub fn inputs(&self) -> &SourceInputs {
        &self.prepared.inputs
    }

    /// Stages one typed item under this context's non-forgeable owner identity.
    pub fn push<T: Send + Sync + 'static>(&mut self, value: T) {
        self.prepared.push(self.owner, value);
    }
}

struct SourceExtension {
    owner: String,
    extension: Weak<dyn Extension>,
}

/// Repeatable, topologically ordered source preparation using weak extension references.
pub struct SourcePass {
    extensions: Vec<SourceExtension>,
}

impl SourcePass {
    pub(crate) fn new(extensions: Vec<(String, Weak<dyn Extension>)>) -> Self {
        Self {
            extensions: extensions
                .into_iter()
                .map(|(owner, extension)| SourceExtension { owner, extension })
                .collect(),
        }
    }

    /// Runs every source hook in order into fresh, isolated staged storage.
    pub async fn collect(
        &self,
        scope: &Scope,
        mut inputs: SourceInputs,
    ) -> CoreResult<PreparedSources> {
        inputs.clear_failure();
        let prepared = PreparedSources::new(inputs);
        for source in &self.extensions {
            let Some(extension) = source.extension.upgrade() else {
                return Err(CoreError::ExtensionNotFound(source.owner.clone()));
            };
            let mut context = SourceContext {
                scope,
                owner: &source.owner,
                prepared: &prepared,
            };
            extension.prepare_sources(&mut context).await.map_err(|_| {
                CoreError::Config(format!(
                    "configuration source preparation failed for owner '{}'; inspect this extension's source setup",
                    source.owner
                ))
            })?;
        }
        Ok(prepared)
    }
}
