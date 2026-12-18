use hmac::{Hmac, Mac};
use reqwest::header::HeaderMap;
use rcode_core::CoreResult;
use rcode_protocol::{NativeContinuationCapability, NativeContinuationDialect};
use rcode_vault_contract::{Vault, VaultError, VaultKey, VaultValue};
use sha2::Sha256;
use std::sync::Arc;
use zeroize::Zeroize;

const NATIVE_KEY_BYTES: usize = 32;
const NATIVE_SCOPE_DOMAIN: &[u8] = b"rcode-llm-providers/native-context-scope/v1\0";
const NATIVE_SCOPE_PREFIX: &str = "ncs1_";
const VAULT_NAMESPACE: &str = "llm_providers";
const VAULT_KEY: &str = "native_scope_v1";

type HmacSha256 = Hmac<Sha256>;

/// Installation-local secret used only to derive opaque native continuation labels.
pub(crate) struct NativeKey(VaultValue);

impl NativeKey {
    /// Generates an in-memory key for standalone adapters and compositions without Vault.
    pub(crate) fn ephemeral() -> CoreResult<Arc<Self>> {
        Self::from_value(Self::random_value()?)
    }

    /// Atomically loads the installation key from Vault or inserts a fresh random candidate.
    pub(crate) async fn load_or_create(vault: &dyn Vault) -> CoreResult<Arc<Self>> {
        let key = VaultKey::new(VAULT_NAMESPACE, VAULT_KEY).map_err(|_| key_unavailable())?;
        let value = match vault.get_or_create(&key, Self::random_value()?).await {
            Ok(value) => value,
            Err(VaultError::OutcomeUnknown) => match vault.get(&key).await {
                Ok(Some(value)) => value,
                Ok(None) => match vault.get_or_create(&key, Self::random_value()?).await {
                    Ok(value) => value,
                    Err(VaultError::OutcomeUnknown) => match vault.get(&key).await {
                        Ok(Some(value)) => value,
                        _ => return Err(key_unavailable()),
                    },
                    Err(_) => return Err(key_unavailable()),
                },
                Err(_) => return Err(key_unavailable()),
            },
            Err(_) => return Err(key_unavailable()),
        };
        Self::from_value(value)
    }

    fn random_value() -> CoreResult<VaultValue> {
        let mut bytes = vec![0; NATIVE_KEY_BYTES];
        if getrandom::fill(&mut bytes).is_err() {
            bytes.zeroize();
            return Err(key_unavailable());
        }
        VaultValue::new(bytes).map_err(|_| key_unavailable())
    }

    fn from_value(value: VaultValue) -> CoreResult<Arc<Self>> {
        if value.expose().len() != NATIVE_KEY_BYTES {
            return Err(key_unavailable());
        }
        Ok(Arc::new(Self(value)))
    }

    /// Produces a versioned, domain-separated HMAC label for an observed request identity.
    pub(crate) fn derive(
        &self,
        provider: &str,
        dialect: NativeContinuationDialect,
        endpoint: &str,
        auth_style: &str,
        headers: &HeaderMap,
        credential: Option<&str>,
    ) -> String {
        let mut mac = <HmacSha256 as Mac>::new_from_slice(self.0.expose())
            .expect("HMAC-SHA-256 accepts keys of any length");
        mac.update(NATIVE_SCOPE_DOMAIN);
        update_field(&mut mac, provider.as_bytes());
        update_field(&mut mac, dialect_name(dialect).as_bytes());
        update_field(&mut mac, endpoint.as_bytes());
        update_field(&mut mac, auth_style.as_bytes());
        update_headers(&mut mac, headers);
        match credential {
            None => mac.update(&[0]),
            Some(credential) => {
                mac.update(&[1]);
                update_field(&mut mac, credential.as_bytes());
            }
        }

        let digest = mac.finalize().into_bytes();
        let mut label = String::with_capacity(NATIVE_SCOPE_PREFIX.len() + digest.len() * 2);
        label.push_str(NATIVE_SCOPE_PREFIX);
        const HEX: &[u8; 16] = b"0123456789abcdef";
        for byte in digest {
            label.push(HEX[(byte >> 4) as usize] as char);
            label.push(HEX[(byte & 0x0f) as usize] as char);
        }
        label
    }
}

/// Immutable explicit-or-automatic native continuation identity policy for one adapter.
pub(crate) struct NativeBinding {
    dialect: NativeContinuationDialect,
    explicit: Option<String>,
    key: Option<Arc<NativeKey>>,
}

impl NativeBinding {
    pub(crate) fn new(
        dialect: NativeContinuationDialect,
        explicit: Option<String>,
        key: Option<Arc<NativeKey>>,
    ) -> CoreResult<Self> {
        if explicit
            .as_deref()
            .is_some_and(|scope| scope.trim().is_empty())
        {
            return Err(crate::external("native_context_scope must be nonempty"));
        }

        let key = if explicit.is_none() {
            Some(match key {
                Some(key) => key,
                None => NativeKey::ephemeral()?,
            })
        } else {
            None
        };

        Ok(Self {
            dialect,
            explicit,
            key,
        })
    }

    pub(crate) fn automatic(&self) -> bool {
        self.explicit.is_none()
    }

    pub(crate) fn capability(
        &self,
        wire: &crate::transport::WireClient,
        credential: &crate::transport::DispatchCredential,
    ) -> NativeContinuationCapability {
        let scope = match self.explicit.as_ref() {
            Some(scope) => scope.clone(),
            None => wire.native_scope(
                self.key
                    .as_deref()
                    .expect("automatic native binding has a key"),
                self.dialect,
                credential,
            ),
        };
        NativeContinuationCapability {
            dialect: self.dialect,
            scope,
        }
    }

    /// Resolves the current synchronous credential snapshot without network or Vault I/O.
    pub(crate) fn current(
        &self,
        wire: &crate::transport::WireClient,
    ) -> Option<NativeContinuationCapability> {
        if let Some(scope) = self.explicit.as_ref() {
            return Some(NativeContinuationCapability {
                dialect: self.dialect,
                scope: scope.clone(),
            });
        }
        let credential = wire.resolve_dispatch().ok()?;
        Some(self.capability(wire, &credential))
    }
}

fn key_unavailable() -> rcode_core::CoreError {
    crate::external("native continuation identity key is unavailable")
}

fn dialect_name(dialect: NativeContinuationDialect) -> &'static str {
    match dialect {
        NativeContinuationDialect::AnthropicMessages => "anthropic_messages",
        NativeContinuationDialect::DeepseekChat => "deepseek_chat",
        NativeContinuationDialect::KimiChat => "kimi_chat",
        NativeContinuationDialect::OpenaiResponses => "openai_responses",
        NativeContinuationDialect::DeepseekResponses => "deepseek_responses",
    }
}

fn update_field(mac: &mut HmacSha256, value: &[u8]) {
    mac.update(&(value.len() as u64).to_be_bytes());
    mac.update(value);
}

fn update_headers(mac: &mut HmacSha256, headers: &HeaderMap) {
    let mut entries: Vec<(&[u8], &[u8])> = headers
        .iter()
        .map(|(name, value)| (name.as_str().as_bytes(), value.as_bytes()))
        .collect();
    entries.sort_unstable();
    mac.update(&(entries.len() as u64).to_be_bytes());
    for (name, value) in entries {
        update_field(mac, name);
        update_field(mac, value);
    }
}

#[cfg(test)]
mod tests {
    use super::{NativeBinding, NativeKey, NATIVE_SCOPE_PREFIX};
    use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
    use rcode_protocol::NativeContinuationDialect;

    fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in pairs {
            headers.insert(
                HeaderName::from_static(name),
                HeaderValue::from_static(value),
            );
        }
        headers
    }

    fn scope(
        key: &NativeKey,
        provider: &str,
        dialect: NativeContinuationDialect,
        endpoint: &str,
        auth_style: &str,
        headers: &HeaderMap,
        credential: Option<&str>,
    ) -> String {
        key.derive(provider, dialect, endpoint, auth_style, headers, credential)
    }

    #[test]
    fn native_scope_is_opaque_and_binds_each_observed_identity_input() {
        let key = NativeKey::ephemeral().expect("random key");
        let headers = headers(&[("x-route", "primary")]);
        let base = scope(
            &key,
            "provider-a",
            NativeContinuationDialect::OpenaiResponses,
            "https://example.test/v1/responses",
            "bearer",
            &headers,
            Some("credential-a"),
        );
        assert!(base.starts_with(NATIVE_SCOPE_PREFIX));
        assert_eq!(base.len(), NATIVE_SCOPE_PREFIX.len() + 64);
        assert!(base[NATIVE_SCOPE_PREFIX.len()..]
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)));
        assert_eq!(
            base,
            scope(
                &key,
                "provider-a",
                NativeContinuationDialect::OpenaiResponses,
                "https://example.test/v1/responses",
                "bearer",
                &headers,
                Some("credential-a"),
            )
        );
        assert_ne!(
            base,
            scope(
                &key,
                "provider-b",
                NativeContinuationDialect::OpenaiResponses,
                "https://example.test/v1/responses",
                "bearer",
                &headers,
                Some("credential-a"),
            )
        );
        assert_ne!(
            base,
            scope(
                &key,
                "provider-a",
                NativeContinuationDialect::DeepseekResponses,
                "https://example.test/v1/responses",
                "bearer",
                &headers,
                Some("credential-a"),
            )
        );
        assert_ne!(
            base,
            scope(
                &key,
                "provider-a",
                NativeContinuationDialect::OpenaiResponses,
                "https://example.test/v2/responses",
                "bearer",
                &headers,
                Some("credential-a"),
            )
        );
        assert_ne!(
            base,
            scope(
                &key,
                "provider-a",
                NativeContinuationDialect::OpenaiResponses,
                "https://example.test/v1/responses",
                "x-api-key",
                &headers,
                Some("credential-a"),
            )
        );
        assert_ne!(
            base,
            scope(
                &key,
                "provider-a",
                NativeContinuationDialect::OpenaiResponses,
                "https://example.test/v1/responses",
                "bearer",
                &headers,
                Some("credential-b"),
            )
        );
        assert_ne!(
            base,
            scope(
                &key,
                "provider-a",
                NativeContinuationDialect::OpenaiResponses,
                "https://example.test/v1/responses",
                "bearer",
                &headers,
                None,
            )
        );
    }

    #[test]
    fn headers_are_canonicalized_independently_of_insertion_order() {
        let key = NativeKey::ephemeral().expect("random key");
        let first = headers(&[("x-region", "west"), ("x-account", "one")]);
        let reversed = headers(&[("x-account", "one"), ("x-region", "west")]);
        let changed = headers(&[("x-region", "east"), ("x-account", "one")]);
        let derive = |headers: &HeaderMap| {
            scope(
                &key,
                "provider",
                NativeContinuationDialect::AnthropicMessages,
                "https://example.test/v1/messages",
                "x-api-key",
                headers,
                Some("credential"),
            )
        };
        assert_eq!(derive(&first), derive(&reversed));
        assert_ne!(derive(&first), derive(&changed));
    }

    #[test]
    fn binding_preserves_explicit_labels_and_uses_ephemeral_keys_for_automatic_mode() {
        let explicit = NativeBinding::new(
            NativeContinuationDialect::OpenaiResponses,
            Some("operator-label".to_string()),
            None,
        )
        .expect("explicit binding");
        assert!(!explicit.automatic());
        assert_eq!(explicit.explicit.as_deref(), Some("operator-label"));

        let automatic = NativeBinding::new(
            NativeContinuationDialect::OpenaiResponses,
            None,
            None,
        )
        .expect("automatic binding");
        assert!(automatic.automatic());
        assert!(automatic.key.is_some());
    }

    #[test]
    fn invalid_stored_key_length_and_explicit_empty_scope_fail_closed() {
        let short = rcode_vault_contract::VaultValue::new(vec![0; 31]).unwrap();
        assert!(NativeKey::from_value(short).is_err());
        assert!(NativeBinding::new(
            NativeContinuationDialect::OpenaiResponses,
            Some(" \t".to_string()),
            None,
        )
        .is_err());
    }
}
