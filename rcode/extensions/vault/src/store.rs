use rcode_vault_contract::{VaultError, VaultKey, VaultValue};
use std::path::Path;

mod crypto;
mod engine;
mod format;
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
    home: &Path,
    system: &dyn crate::system::SystemStore,
    key: &VaultKey,
    op: Operation,
    file_warning: &dyn Fn(),
) -> Result<Output, VaultError> {
    engine::execute(home, system, key, op, file_warning)
}
