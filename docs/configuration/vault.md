---
title: Vault Configuration
description: Configure encrypted local vault storage paths and custody selection.
---

# Vault configuration

`[vault]` configures the optional `rcode-vault` extension used for encrypted local key-value storage.

Startup registers the typed `Vault` service without opening files, creating keys, or prompting the OS credential store. Storage opens lazily on the first vault operation.

All fields are optional and require a process restart to change. Unknown keys and invalid types are rejected.

<ConfigSectionTable section="vault" />

## Custody modes

`system_storage` controls master-key custody:

- Omit `system_storage` for automatic custody: prefer the OS credential service and fall back to the private key file only when the OS backend is confirmed unavailable.
- Set `system_storage = true` to require OS credential-store custody and fail closed if unavailable.
- Set `system_storage = false` to select private key-file custody silently without probing the OS service.

See the [chatbot vault guide](/presets/chatbot#local-encrypted-vault-and-macos-keychain) and [daemon vault guide](/presets/daemon#vault-and-macos-keychain) for migration behavior, macOS Keychain authorization notes, and warning events.

## Defaults and paths

When omitted, `store_path` defaults to `<DataRoot>/local/vault.db` and `key_path` to `<DataRoot>/local/vault.key` (`~/.rcode/local/vault.db` and `~/.rcode/local/vault.key` under the default data root `~/.rcode`). The bootstrap-selected root is resolved before configuration sources and requires a restart to change.

Explicit values accept only absolute paths or `~/` paths resolved against the process home. They are validated lexically before use, never probed on disk, and `store_path` and `key_path` must differ.

Default Vault paths under `DataRoot` rely on the composition-held lifetime root lock; Vault itself never acquires or releases it. Explicit `store_path` and `key_path` values outside `DataRoot` remain supported, but that lock does not cover them. Concurrent sharing of the same Vault database or key target across processes or across distinct `DataRoot` owners is unsupported; only sequential reopen after the previous owner closes its handles and releases ownership is supported.

## Example

```toml
[vault]
system_storage = true
store_path = "~/.rcode/local/vault.db"
key_path = "~/.rcode/local/vault.key"
```

These explicit `~/` paths resolve from the home directory, not the data root. Omit either field to follow the selected data root instead.
