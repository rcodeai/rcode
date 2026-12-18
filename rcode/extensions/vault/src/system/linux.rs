//! Linux Secret Service adapter.
//!
//! oo7 owns encrypted-session negotiation and secret encoding. Item creation is
//! still issued directly on the same zbus connection so a returned prompt is
//! rejected without invoking it.
//!
//! Spec: VEX-API-03

use std::{
    collections::HashMap,
    future::Future,
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use oo7::{
    Key, Secret,
    dbus::{
        self,
        api::{DBusSecret, Properties, Service, Session},
    },
    zbus::{Error as ZbusError, Proxy, wire::OwnedObjectPath},
};
use zeroize::Zeroizing;

use rcode_vault_contract::VaultError;

use super::{Platform, SystemStore};

const SECRET_SERVICE_NAME: &str = "org.freedesktop.secrets";
const COLLECTION_INTERFACE: &str = "org.freedesktop.Secret.Collection";
const DBUS_NAME: &str = "org.freedesktop.DBus";
const DBUS_PATH: &str = "/org/freedesktop/DBus";
const DBUS_INTERFACE: &str = "org.freedesktop.DBus";
const APPLICATION: &str = "rcode-vault";
const SERVICE_ITEM_LABEL: &str = "RCode vault master key";
const ATTRIBUTE_APPLICATION: &str = "application";
const ATTRIBUTE_DATABASE: &str = "database";
const SECRET_ERROR_LOCKED: &str = "org.freedesktop.Secret.Error.IsLocked";
const SECRET_ERROR_ALREADY_EXISTS: &str = "org.freedesktop.Secret.Error.AlreadyExists";
const DEFAULT_COLLECTION_ALIAS: &str = "default";
const OPERATION_TIMEOUT: Duration = Duration::from_secs(30);

impl SystemStore for Platform {
    fn available(&self) -> Result<bool, VaultError> {
        let connection = match session_connection() {
            Ok(connection) => connection,
            Err(VaultError::Unavailable) => return Ok(false),
            Err(error) => return Err(error),
        };
        block_on_bounded(OPERATION_TIMEOUT, async {
            if !service_registered_or_activatable(&connection).await? {
                return Ok(false);
            }

            let service = Service::new(&connection).await.map_err(map_error)?;
            let collection = service
                .read_alias(DEFAULT_COLLECTION_ALIAS)
                .await
                .map_err(map_error)?
                .ok_or(VaultError::Corrupt)?;
            if collection.is_locked().await.map_err(map_error)? {
                return Err(VaultError::Locked);
            }
            Ok(true)
        })
        .map_err(|_| VaultError::Io)?
    }

    fn create(&self, id: &[u8; 32], key: &[u8; 32]) -> Result<(), VaultError> {
        let connection = session_connection()?;
        let create_started = AtomicBool::new(false);
        match block_on_bounded(OPERATION_TIMEOUT, async {
            let service = Service::new(&connection).await.map_err(map_error)?;
            let collection = service
                .read_alias(DEFAULT_COLLECTION_ALIAS)
                .await
                .map_err(map_error)?
                .ok_or(VaultError::Corrupt)?;
            if collection.is_locked().await.map_err(map_error)? {
                return Err(VaultError::Locked);
            }

            let locator = encode_id(id);
            let attributes = attributes(&locator);
            let (unlocked, locked) = service
                .search_items(&attributes)
                .await
                .map_err(map_error)?;
            if !locked.is_empty() {
                return Err(VaultError::Locked);
            }
            if !unlocked.is_empty() {
                return Err(VaultError::UnsafeStorage);
            }

            create_item_without_prompt(
                &connection,
                &service,
                &collection,
                &attributes,
                &create_started,
                key,
            )
            .await
        }) {
            Ok(result) => result,
            Err(_) => Err(map_timeout(create_started.load(Ordering::Relaxed))),
        }
    }

    fn load(&self, id: &[u8; 32]) -> Result<Zeroizing<[u8; 32]>, VaultError> {
        let connection = session_connection()?;
        block_on_bounded(OPERATION_TIMEOUT, async {
            let service = Service::new(&connection).await.map_err(map_error)?;
            let collection = service
                .read_alias(DEFAULT_COLLECTION_ALIAS)
                .await
                .map_err(map_error)?
                .ok_or(VaultError::Corrupt)?;
            if collection.is_locked().await.map_err(map_error)? {
                return Err(VaultError::Locked);
            }

            let locator = encode_id(id);
            let (unlocked, locked) = service
                .search_items(&attributes(&locator))
                .await
                .map_err(map_error)?;
            if !locked.is_empty() {
                return Err(VaultError::Locked);
            }
            if unlocked.len() != 1 {
                return Err(VaultError::Corrupt);
            }

            let (session, aes_key) = open_encrypted_session(&service).await?;
            let encrypted = unlocked[0].secret(&session).await.map_err(map_error)?;
            let secret = encrypted.decrypt(Some(&aes_key)).map_err(map_error)?;
            if secret.as_bytes().len() != 32 {
                return Err(VaultError::Corrupt);
            }

            let mut key = Zeroizing::new([0_u8; 32]);
            key.copy_from_slice(secret.as_bytes());
            Ok(key)
        })
        .map_err(|_| VaultError::Io)?
    }
}

fn session_connection() -> Result<oo7::zbus::Connection, VaultError> {
    block_on_bounded(OPERATION_TIMEOUT, oo7::zbus::Connection::session())
        .map_err(|_| VaultError::Io)?
        .map_err(map_connection_error)
}

#[derive(Debug, PartialEq, Eq)]
enum BoundedError {
    Runtime,
    Timeout,
}

fn block_on_bounded<F>(duration: Duration, future: F) -> Result<F::Output, BoundedError>
where
    F: Future + Send,
    F::Output: Send,
{
    let runtime = zruntime::SharedRuntime::current().map_err(|_| BoundedError::Runtime)?;
    runtime
        .block_on(runtime.timeout(duration, future))
        .map_err(|_| BoundedError::Timeout)
}




async fn service_registered_or_activatable(
    connection: &oo7::zbus::Connection,
) -> Result<bool, VaultError> {
    let proxy = Proxy::new(connection, DBUS_NAME, DBUS_PATH, DBUS_INTERFACE)
        .await
        .map_err(map_zbus_error)?;
    let has_owner: bool = proxy
        .call("NameHasOwner", &(SECRET_SERVICE_NAME,))
        .await
        .map_err(map_zbus_error)?;
    if service_is_present(has_owner, false) {
        return Ok(true);
    }

    let names: Vec<String> = proxy
        .call("ListActivatableNames", &())
        .await
        .map_err(map_zbus_error)?;
    Ok(service_is_present(
        false,
        names.iter().any(|name| name == SECRET_SERVICE_NAME),
    ))
}

async fn create_item_without_prompt(
    connection: &oo7::zbus::Connection,
    service: &Service,
    collection: &oo7::dbus::api::Collection,
    attributes: &HashMap<&'static str, String>,
    create_started: &AtomicBool,
    key: &[u8; 32],
) -> Result<(), VaultError> {
    let (session, aes_key) = open_encrypted_session(service).await?;
    let secret = DBusSecret::new_encrypted(
        session,
        Secret::blob(key),
        aes_key.as_ref(),
    )
    .map_err(map_error)?;
    let properties = Properties::for_item(SERVICE_ITEM_LABEL, attributes);

    let proxy = Proxy::new(
        connection,
        SECRET_SERVICE_NAME,
        collection.inner().path().as_str(),
        COLLECTION_INTERFACE,
    )
    .await
    .map_err(map_zbus_error)?;
    create_started.store(true, Ordering::Relaxed);
    let (item_path, prompt_path): (OwnedObjectPath, OwnedObjectPath) = proxy
        .call("CreateItem", &(properties, secret, false))
        .await
        .map_err(map_create_error)?;

    classify_create_reply(item_path.as_str(), prompt_path.as_str())
}

async fn open_encrypted_session(service: &Service) -> Result<(Arc<Session>, Arc<Key>), VaultError> {
    let private_key = Key::generate_private_key().map_err(|_| VaultError::Io)?;
    let public_key = Key::generate_public_key(&private_key).map_err(|_| VaultError::Io)?;
    let (service_key, session) = service
        .open_session(Some(public_key))
        .await
        .map_err(map_error)?;
    let service_key = service_key.ok_or(VaultError::Corrupt)?;
    let aes_key = Key::generate_aes_key(&private_key, &service_key).map_err(|_| VaultError::Io)?;

    Ok((Arc::new(session), Arc::new(aes_key)))
}

fn map_timeout(create_started: bool) -> VaultError {
    if create_started {
        VaultError::OutcomeUnknown
    } else {
        VaultError::Io
    }
}

fn classify_create_reply(item_path: &str, prompt_path: &str) -> Result<(), VaultError> {
    if item_path != "/" && prompt_path == "/" {
        Ok(())
    } else {
        Err(VaultError::OutcomeUnknown)
    }
}

fn service_is_present(registered: bool, activatable: bool) -> bool {
    registered || activatable
}

fn attributes(locator: &str) -> HashMap<&'static str, String> {
    HashMap::from([
        (ATTRIBUTE_APPLICATION, APPLICATION.to_owned()),
        (ATTRIBUTE_DATABASE, locator.to_owned()),
    ])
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

fn confirmed_bus_absence(error: &ZbusError) -> bool {
    match error {
        ZbusError::InputOutput(error) | ZbusError::Connection(error, _) => {
            error.kind() == io::ErrorKind::NotFound
        }
        _ => false,
    }
}

fn map_connection_error(error: ZbusError) -> VaultError {
    if confirmed_bus_absence(&error) {
        VaultError::Unavailable
    } else {
        map_zbus_error(error)
    }
}

fn map_zbus_error(_error: ZbusError) -> VaultError {
    VaultError::Io
}

fn map_create_error(error: ZbusError) -> VaultError {
    match error {
        ZbusError::MethodError(name, _, _) if name.as_str() == SECRET_ERROR_LOCKED => {
            VaultError::Locked
        }
        ZbusError::MethodError(name, _, _) if name.as_str() == SECRET_ERROR_ALREADY_EXISTS => {
            VaultError::UnsafeStorage
        }
        _ => VaultError::OutcomeUnknown,
    }
}

fn map_error(error: dbus::Error) -> VaultError {
    match error {
        dbus::Error::Service(dbus::ServiceError::IsLocked(_)) => VaultError::Locked,
        dbus::Error::Service(dbus::ServiceError::NoSuchObject(_))
        | dbus::Error::NotFound(_)
        | dbus::Error::Deleted => VaultError::Corrupt,
        dbus::Error::Dismissed => VaultError::Denied,
        dbus::Error::ZBus(_)
        | dbus::Error::Service(dbus::ServiceError::ZBus(_))
        | dbus::Error::IO(_)
        | dbus::Error::Crypto(_) => VaultError::Io,
        _ => VaultError::Io,
    }
}

#[cfg(test)]
mod tests {
    use std::{io, sync::Arc};

    use super::{
        block_on_bounded, classify_create_reply, confirmed_bus_absence, map_timeout,
        service_is_present, BoundedError, ZbusError,
    };
    use rcode_vault_contract::VaultError;

    #[test]
    fn absence_requires_a_missing_bus_or_unregistered_unactivatable_service() {
        let missing_socket = ZbusError::InputOutput(Arc::new(io::Error::from(
            io::ErrorKind::NotFound,
        )));
        let malformed_address = ZbusError::Address("unix:path=%bad".to_owned());

        assert!(confirmed_bus_absence(&missing_socket));
        assert!(!confirmed_bus_absence(&malformed_address));
        assert!(!service_is_present(false, false));
        assert!(service_is_present(true, false));
        assert!(service_is_present(false, true));
    }

    #[test]
    fn a_dbus_prompt_is_never_completed_by_the_adapter() {
        assert_eq!(classify_create_reply("/item/1", "/"), Ok(()));
        assert_eq!(
            classify_create_reply("/", "/prompt/1"),
            Err(VaultError::OutcomeUnknown)
        );
        assert_eq!(
            classify_create_reply("/item/1", "/prompt/1"),
            Err(VaultError::OutcomeUnknown)
        );
    }
    #[test]
    fn timeout_cancels_stalled_work_and_preserves_ambiguous_create_outcomes() {
        use std::{
            future,
            sync::{
                atomic::{AtomicBool, Ordering},
                Arc,
            },
            time::Duration,
        };

        struct DropFlag(Arc<AtomicBool>);

        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }

        let dropped = Arc::new(AtomicBool::new(false));
        let marker = DropFlag(Arc::clone(&dropped));
        assert!(matches!(
            block_on_bounded(Duration::from_millis(10), async move {
                let _marker = marker;
                future::pending::<()>().await
            }),
            Err(BoundedError::Timeout)
        ));
        assert!(dropped.load(Ordering::Relaxed));
        assert_eq!(map_timeout(false), VaultError::Io);
        assert_eq!(map_timeout(true), VaultError::OutcomeUnknown);
    }

}
