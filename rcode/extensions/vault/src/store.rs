use crate::config::VaultSettings;
use rcode_vault_contract::{VaultError, VaultKey, VaultValue};

mod crypto;
mod engine;
mod format;
mod migration;
#[cfg(test)]
mod tests;

pub(crate) enum Operation {
    Get,
    Put(VaultValue),
    Delete,
    GetOrCreate(VaultValue),
}

pub(crate) enum Output {
    Value(Option<VaultValue>),
    Deleted(bool),
    Written,
}

pub(crate) fn execute(
    settings: &VaultSettings,
    system: &dyn crate::system::SystemStore,
    key: &VaultKey,
    op: Operation,
    notice: &dyn Fn(crate::warning::Notice),
) -> Result<Output, VaultError> {
    engine::execute(settings, system, key, op, notice)
}
