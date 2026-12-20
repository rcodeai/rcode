//! macOS Keychain adapter. Authentication UI is selected per query only.
//!
//! The safe `security-framework` item builders do not expose Apple's per-query
//! authentication-UI key or the item-reference lookup needed for a unique read,
//! so the Security.framework calls are confined to this adapter.
//!
//! Spec: VEX-API-03

use std::ptr;

use core_foundation::array::{CFArray, CFArrayRef};
use core_foundation::base::{CFType, CFTypeRef, TCFType};
use core_foundation::boolean::CFBoolean;
use core_foundation::data::CFData;
use core_foundation::dictionary::{CFDictionary, CFDictionaryRef};
use core_foundation::string::CFString;
use security_framework_sys::base::{
    errSecAuthFailed as ERR_SEC_AUTH_FAILED,
    errSecDuplicateItem as ERR_SEC_DUPLICATE_ITEM,
    errSecItemNotFound as ERR_SEC_ITEM_NOT_FOUND,
    errSecSuccess as ERR_SEC_SUCCESS,
    errSecUnimplemented as ERR_SEC_UNIMPLEMENTED,
};
use security_framework_sys::item::{
    kSecAttrAccount, kSecAttrService, kSecClass, kSecClassGenericPassword, kSecMatchLimit,
    kSecMatchLimitAll, kSecReturnRef, kSecValueData, kSecValueRef,
};
use zeroize::Zeroizing;

use rcode_vault_contract::VaultError;

use super::{InteractivePlatform, Platform, SystemStore};

const SERVICE: &str = "rcode-vault";
const PROBE_ACCOUNT: &str = "availability-probe";
const ERR_SEC_INTERACTION_NOT_ALLOWED: i32 = -25308;
const ERR_SEC_USER_CANCELED: i32 = -128;

#[link(name = "Security", kind = "framework")]
extern "C" {
    fn SecItemAdd(attributes: CFDictionaryRef, result: *mut CFTypeRef) -> i32;
    fn SecItemCopyMatching(query: CFDictionaryRef, result: *mut CFTypeRef) -> i32;
    fn SecItemDelete(query: CFDictionaryRef) -> i32;
    #[link_name = "kSecUseAuthenticationUI"]
    static AUTHENTICATION_UI_KEY: core_foundation::string::CFStringRef;
    #[link_name = "kSecUseAuthenticationUIFail"]
    static AUTHENTICATION_UI_FAIL: core_foundation::string::CFStringRef;
    #[link_name = "kSecUseAuthenticationUIAllow"]
    static AUTHENTICATION_UI_ALLOW: core_foundation::string::CFStringRef;
    #[link_name = "kSecMatchItemList"]
    static MATCH_ITEM_LIST_KEY: core_foundation::string::CFStringRef;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AuthenticationUi {
    Fail,
    Allow,
}

const PLATFORM_AUTHENTICATION_UI: AuthenticationUi = AuthenticationUi::Fail;
const INTERACTIVE_AUTHENTICATION_UI: AuthenticationUi = AuthenticationUi::Allow;

impl SystemStore for Platform {
    fn available(&self) -> Result<bool, VaultError> {
        available(PLATFORM_AUTHENTICATION_UI)
    }

    fn create(&self, id: &[u8; 32], key: &[u8; 32]) -> Result<(), VaultError> {
        create(PLATFORM_AUTHENTICATION_UI, id, key)
    }

    fn load(&self, id: &[u8; 32]) -> Result<Zeroizing<[u8; 32]>, VaultError> {
        load(PLATFORM_AUTHENTICATION_UI, id)
    }

    fn load_optional(
        &self,
        id: &[u8; 32],
    ) -> Result<Option<Zeroizing<[u8; 32]>>, VaultError> {
        load_optional(PLATFORM_AUTHENTICATION_UI, id)
    }

    fn delete_if_matches(
        &self,
        id: &[u8; 32],
        expected: &[u8; 32],
    ) -> Result<(), VaultError> {
        delete_if_matches(PLATFORM_AUTHENTICATION_UI, id, expected)
    }
}

impl SystemStore for InteractivePlatform {
    fn available(&self) -> Result<bool, VaultError> {
        available(INTERACTIVE_AUTHENTICATION_UI)
    }

    fn create(&self, id: &[u8; 32], key: &[u8; 32]) -> Result<(), VaultError> {
        create(INTERACTIVE_AUTHENTICATION_UI, id, key)
    }

    fn load(&self, id: &[u8; 32]) -> Result<Zeroizing<[u8; 32]>, VaultError> {
        load(INTERACTIVE_AUTHENTICATION_UI, id)
    }

    fn load_optional(
        &self,
        id: &[u8; 32],
    ) -> Result<Option<Zeroizing<[u8; 32]>>, VaultError> {
        load_optional(INTERACTIVE_AUTHENTICATION_UI, id)
    }

    fn delete_if_matches(
        &self,
        id: &[u8; 32],
        expected: &[u8; 32],
    ) -> Result<(), VaultError> {
        delete_if_matches(INTERACTIVE_AUTHENTICATION_UI, id, expected)
    }
}

fn available(ui: AuthenticationUi) -> Result<bool, VaultError> {
    match matching_references(PROBE_ACCOUNT, ui) {
        Ok(_) => Ok(true),
        Err(VaultError::Unavailable) => Ok(false),
        Err(error) => Err(error),
    }
}

fn create(ui: AuthenticationUi, id: &[u8; 32], key: &[u8; 32]) -> Result<(), VaultError> {
    let locator = encode_id(id);
    let existing = matching_references(&locator, ui)?;
    let count = existing.as_ref().map_or(0, CFArray::len);
    if !ensure_absent(count)? {
        return Err(VaultError::UnsafeStorage);
    }

    let attributes = add_query(&locator, key, ui);
    let status = unsafe { SecItemAdd(attributes.as_concrete_TypeRef(), ptr::null_mut()) };
    if status == ERR_SEC_SUCCESS {
        Ok(())
    } else {
        Err(map_status(status))
    }
}

fn load(ui: AuthenticationUi, id: &[u8; 32]) -> Result<Zeroizing<[u8; 32]>, VaultError> {
    load_optional(ui, id)?.ok_or(VaultError::Corrupt)
}

fn load_optional(
    ui: AuthenticationUi,
    id: &[u8; 32],
) -> Result<Option<Zeroizing<[u8; 32]>>, VaultError> {
    let locator = encode_id(id);
    let references = match matching_references(&locator, ui)? {
        Some(references) => references,
        None => return Ok(None),
    };
    let count = references.len();
    if references.is_empty() {
        return Ok(None);
    }
    require_one_reference(count)?;
    let reference = references.get(0).ok_or(VaultError::Corrupt)?;
    // SAFETY: the successful reference-only query returned a live Core Foundation item reference.
    let reference = unsafe { CFType::wrap_under_get_rule(reference.as_CFTypeRef()) };

    let data = match copy_matching(&data_query(&reference, ui))? {
        Some(data) => data,
        None => return Ok(None),
    };
    if data.type_of() != CFData::type_id() {
        return Err(VaultError::Corrupt);
    }
    // SAFETY: the query requested kSecReturnData for the retained generic-password item reference.
    let data = unsafe { CFData::wrap_under_get_rule(data.as_CFTypeRef() as _) };
    if data.bytes().len() != 32 {
        return Err(VaultError::Corrupt);
    }

    let mut key = Zeroizing::new([0_u8; 32]);
    key.copy_from_slice(data.bytes());
    Ok(Some(key))
}

fn delete_if_matches(
    ui: AuthenticationUi,
    id: &[u8; 32],
    expected: &[u8; 32],
) -> Result<(), VaultError> {
    let locator = encode_id(id);
    let references = match matching_references(&locator, ui)? {
        Some(references) => references,
        None => return Ok(()),
    };
    if references.is_empty() {
        return Ok(());
    }
    require_one_reference(references.len())?;
    let reference = references.get(0).ok_or(VaultError::Corrupt)?;
    // SAFETY: the successful reference-only query returned a live Core Foundation item reference.
    let reference = unsafe { CFType::wrap_under_get_rule(reference.as_CFTypeRef()) };

    let data = match copy_matching(&data_query(&reference, ui))? {
        Some(data) => data,
        None => return confirm_slot_unchanged_or_absent(&locator, ui),
    };
    if data.type_of() != CFData::type_id() {
        return Err(VaultError::Corrupt);
    }
    // SAFETY: the query requested kSecReturnData for the retained generic-password item reference.
    let data = unsafe { CFData::wrap_under_get_rule(data.as_CFTypeRef() as _) };
    if data.bytes().len() != 32 {
        return Err(VaultError::Corrupt);
    }
    if data.bytes() != &expected[..] {
        return Err(VaultError::UnsafeStorage);
    }

    // Delete only the verified transient item reference so a concurrent replacement at the
    // same slot identity cannot be removed by an attribute-only query.
    let status = unsafe {
        SecItemDelete(delete_query(&reference, &locator, ui).as_concrete_TypeRef())
    };
    match status {
        ERR_SEC_SUCCESS | ERR_SEC_ITEM_NOT_FOUND => verify_removed(&locator, ui, expected),
        ERR_SEC_INTERACTION_NOT_ALLOWED | ERR_SEC_AUTH_FAILED | ERR_SEC_USER_CANCELED
        | ERR_SEC_UNIMPLEMENTED => Err(map_status(status)),
        _ => match verify_removed(&locator, ui, expected) {
            Ok(()) => Ok(()),
            Err(VaultError::UnsafeStorage) => Err(VaultError::UnsafeStorage),
            Err(_) => Err(VaultError::OutcomeUnknown),
        },
    }
}

fn confirm_slot_unchanged_or_absent(
    locator: &str,
    ui: AuthenticationUi,
) -> Result<(), VaultError> {
    match matching_references(locator, ui) {
        Ok(None) => Ok(()),
        Ok(Some(references)) if references.is_empty() => Ok(()),
        Ok(Some(_)) => Err(VaultError::OutcomeUnknown),
        Err(_) => Err(VaultError::OutcomeUnknown),
    }
}

fn verify_removed(
    locator: &str,
    ui: AuthenticationUi,
    expected: &[u8; 32],
) -> Result<(), VaultError> {
    let references = match matching_references(locator, ui) {
        Ok(None) => return Ok(()),
        Ok(Some(references)) => references,
        Err(_) => return Err(VaultError::OutcomeUnknown),
    };
    if references.is_empty() {
        return Ok(());
    }
    if references.len() != 1 {
        return Err(VaultError::OutcomeUnknown);
    }
    let reference = references.get(0).ok_or(VaultError::OutcomeUnknown)?;
    // SAFETY: the successful reference-only query returned a live Core Foundation item reference.
    let reference = unsafe { CFType::wrap_under_get_rule(reference.as_CFTypeRef()) };
    match copy_matching(&data_query(&reference, ui)) {
        Ok(Some(data)) => {
            if data.type_of() != CFData::type_id() {
                return Err(VaultError::UnsafeStorage);
            }
            // SAFETY: the query requested kSecReturnData for the retained generic-password reference.
            let data = unsafe { CFData::wrap_under_get_rule(data.as_CFTypeRef() as _) };
            if data.bytes() == &expected[..] {
                Err(VaultError::OutcomeUnknown)
            } else {
                Err(VaultError::UnsafeStorage)
            }
        }
        Ok(None) | Err(_) => Err(VaultError::OutcomeUnknown),
    }
}

fn matching_references(
    locator: &str,
    ui: AuthenticationUi,
) -> Result<Option<CFArray<CFType>>, VaultError> {
    let Some(result) = copy_matching(&reference_query(locator, ui))? else {
        return Ok(None);
    };
    if result.type_of() != CFArray::<CFType>::type_id() {
        return Err(VaultError::Corrupt);
    }

    // SAFETY: kSecReturnRef with kSecMatchLimitAll returns a retained CFArray of item references.
    Ok(Some(unsafe {
        CFArray::<CFType>::wrap_under_get_rule(result.as_CFTypeRef() as CFArrayRef)
    }))
}

fn require_one_reference(count: isize) -> Result<(), VaultError> {
    if count == 1 {
        Ok(())
    } else {
        Err(VaultError::Corrupt)
    }
}

fn ensure_absent(count: isize) -> Result<bool, VaultError> {
    Ok(count == 0)
}

fn reference_query(locator: &str, ui: AuthenticationUi) -> CFDictionary<CFString, CFType> {
    // SAFETY: Security.framework exports the referenced kSec* values as process-lifetime CFStrings.
    unsafe {
        CFDictionary::from_CFType_pairs(&[
            (string_for(kSecClass), string_for(kSecClassGenericPassword).into_CFType()),
            (string_for(kSecAttrService), CFString::from(SERVICE).into_CFType()),
            (string_for(kSecAttrAccount), CFString::from(locator).into_CFType()),
            authentication_ui_entry(ui),
            (string_for(kSecMatchLimit), string_for(kSecMatchLimitAll).into_CFType()),
            (string_for(kSecReturnRef), CFBoolean::true_value().into_CFType()),
        ])
    }
}

fn data_query(reference: &CFType, ui: AuthenticationUi) -> CFDictionary<CFString, CFType> {
    // SAFETY: Security.framework exports kSecValueRef and kSecReturnData as process-lifetime CFStrings.
    unsafe {
        let reference = CFType::wrap_under_get_rule(reference.as_CFTypeRef());
        CFDictionary::from_CFType_pairs(&[
            (string_for(kSecValueRef), reference),
            authentication_ui_entry(ui),
            (
                string_for(security_framework_return_data_key()),
                CFBoolean::true_value().into_CFType(),
            ),
        ])
    }
}

fn delete_query(
    reference: &CFType,
    locator: &str,
    ui: AuthenticationUi,
) -> CFDictionary<CFString, CFType> {
    let item_list = CFArray::from_CFTypes(std::slice::from_ref(reference));
    // SAFETY: Security.framework exports the referenced kSec* values as process-lifetime CFStrings.
    unsafe {
        let item_list = CFType::wrap_under_get_rule(item_list.as_CFTypeRef());
        CFDictionary::from_CFType_pairs(&[
            (
                string_for(kSecClass),
                string_for(kSecClassGenericPassword).into_CFType(),
            ),
            (
                string_for(kSecAttrService),
                CFString::from(SERVICE).into_CFType(),
            ),
            (
                string_for(kSecAttrAccount),
                CFString::from(locator).into_CFType(),
            ),
            (string_for(match_item_list_key()), item_list),
            authentication_ui_entry(ui),
        ])
    }
}

fn add_query(
    locator: &str,
    key: &[u8; 32],
    ui: AuthenticationUi,
) -> CFDictionary<CFString, CFType> {
    // SAFETY: Security.framework exports the referenced kSec* values as process-lifetime CFStrings.
    unsafe {
        CFDictionary::from_CFType_pairs(&[
            (string_for(kSecClass), string_for(kSecClassGenericPassword).into_CFType()),
            (string_for(kSecAttrService), CFString::from(SERVICE).into_CFType()),
            (string_for(kSecAttrAccount), CFString::from(locator).into_CFType()),
            authentication_ui_entry(ui),
            (string_for(kSecValueData), CFData::from_buffer(key).into_CFType()),
        ])
    }
}

fn authentication_ui_entry(ui: AuthenticationUi) -> (CFString, CFType) {
    // SAFETY: Security.framework exports these process-lifetime CFString constants.
    unsafe {
        let value = match ui {
            AuthenticationUi::Fail => AUTHENTICATION_UI_FAIL,
            AuthenticationUi::Allow => AUTHENTICATION_UI_ALLOW,
        };
        (
            CFString::wrap_under_get_rule(AUTHENTICATION_UI_KEY),
            CFString::wrap_under_get_rule(value).into_CFType(),
        )
    }
}

fn security_framework_return_data_key() -> core_foundation::string::CFStringRef {
    // SAFETY: kSecReturnData is a process-lifetime Security.framework CFString constant.
    unsafe { security_framework_sys::item::kSecReturnData }
}

fn match_item_list_key() -> core_foundation::string::CFStringRef {
    // SAFETY: kSecMatchItemList is a process-lifetime Security.framework CFString constant.
    unsafe { MATCH_ITEM_LIST_KEY }
}

fn string_for(reference: core_foundation::string::CFStringRef) -> CFString {
    // SAFETY: all callers pass process-lifetime Security.framework CFString constants.
    unsafe { CFString::wrap_under_get_rule(reference) }
}

fn copy_matching(query: &CFDictionary<CFString, CFType>) -> Result<Option<CFType>, VaultError> {
    let mut result = ptr::null();
    let status = unsafe { SecItemCopyMatching(query.as_concrete_TypeRef(), &mut result) };
    let value = if result.is_null() {
        None
    } else {
        Some(unsafe { CFType::wrap_under_create_rule(result) })
    };

    match status {
        ERR_SEC_SUCCESS => value.map(Some).ok_or(VaultError::Corrupt),
        ERR_SEC_ITEM_NOT_FOUND => {
            drop(value);
            Ok(None)
        }
        _ => {
            drop(value);
            Err(map_status(status))
        }
    }
}

fn encode_id(id: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(id.len() * 2);
    for byte in id {
        encoded.push(HEX[(byte >> 4) as usize] as char);
        encoded.push(HEX[(byte & 0x0f) as usize] as char);
    }
    encoded
}

fn map_status(status: i32) -> VaultError {
    match status {
        ERR_SEC_INTERACTION_NOT_ALLOWED => VaultError::Locked,
        ERR_SEC_AUTH_FAILED | ERR_SEC_USER_CANCELED => VaultError::Denied,
        ERR_SEC_DUPLICATE_ITEM => VaultError::UnsafeStorage,
        ERR_SEC_UNIMPLEMENTED => VaultError::Unavailable,
        _ => VaultError::Io,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ensure_absent, require_one_reference, AuthenticationUi, INTERACTIVE_AUTHENTICATION_UI,
        PLATFORM_AUTHENTICATION_UI,
    };
    use rcode_vault_contract::VaultError;

    #[test]
    fn keychain_load_requires_exactly_one_item_reference() {
        assert_eq!(require_one_reference(1), Ok(()));
        assert_eq!(require_one_reference(0), Err(VaultError::Corrupt));
        assert_eq!(require_one_reference(2), Err(VaultError::Corrupt));
    }

    #[test]
    fn keychain_create_requires_an_absent_item_reference() {
        assert_eq!(ensure_absent(0), Ok(true));
        assert_eq!(ensure_absent(1), Ok(false));
        assert_eq!(ensure_absent(2), Ok(false));
    }

    #[test]
    fn interactive_policy_is_distinct_from_daemon_policy() {
        assert_eq!(PLATFORM_AUTHENTICATION_UI, AuthenticationUi::Fail);
        assert_eq!(INTERACTIVE_AUTHENTICATION_UI, AuthenticationUi::Allow);
    }
}
