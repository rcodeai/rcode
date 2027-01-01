#![forbid(unsafe_code)]

use rcode_config_loader::PresetDefaults;
use rcode_core::{
    ConfigDocument, CoreError, CoreResult, EngineBuilder, HookOutcome, InterruptSignalPayload,
    Scope, HOOK_SIGNAL_INTERRUPT,
};
use rcode_data_store::DataRootOwnership;
use std::error::Error;
use std::ffi::{OsStr, OsString};
use std::io;
#[cfg(target_os = "macos")]
use std::io::IsTerminal;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::task::JoinSet;

include!(concat!(env!("OUT_DIR"), "/generated_registry.rs"));

type AppResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

fn main() -> ExitCode {
    rcode_tool_runtime::dispatch_shell_worker();
    let mut data_root_ownership = None;
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("rcode-chatbot: {error}");
            return ExitCode::FAILURE;
        }
    };
    let result = runtime.block_on(run(&mut data_root_ownership));
    // Runtime drop joins worker and surviving blocking root I/O threads before guard release.
    drop(runtime);
    drop(data_root_ownership);
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("rcode-chatbot: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run(data_root_ownership: &mut Option<DataRootOwnership>) -> AppResult<()> {
    let data_dir_argument = parse_data_dir_argument(std::env::args_os())?;
    let data_dir_environment = std::env::var_os("RCODE_DATA_DIR").map(PathBuf::from);
    let signals = SignalStreams::new()?;

    let mut preset_defaults = ConfigDocument::new();
    preset_defaults.insert(
        "session_store".to_string(),
        serde_json::json!({
            "backend": "jsonl",
            "fsync_on_append": true
        }),
    );

    let home = process_home_dir();
    let vault = rcode_vault::VaultExtension::new(home.clone());
    #[cfg(target_os = "macos")]
    let vault = if io::stdin().is_terminal() && io::stdout().is_terminal() {
        vault.with_interactive_keychain()
    } else {
        vault
    };
    let engine = EngineBuilder::new()
        .with_registry(build_generated_registry()?)?
        .replace(vault)
        .with_config_source_coordinator("config_loader")
        .with_drain_timeout(Duration::from_secs(30))
        .with_shutdown_timeout(Duration::from_secs(5))
        .build()?;
    let root_scope = engine.root_scope();
    *data_root_ownership = rcode_data_store::bootstrap_data_root(
        &root_scope,
        data_dir_argument.as_deref(),
        data_dir_environment.as_deref(),
        home.as_deref(),
    )?;
    root_scope.register_service::<PresetDefaults>(Arc::new(PresetDefaults::new(
        preset_defaults,
    )))?;

    let (stop_tx, stop_rx) = oneshot::channel();
    let signal_task = tokio::spawn(run_signal_handler(root_scope.clone(), signals, stop_rx));
    let lifecycle_result = engine.run_lifecycle().await;
    let _ = stop_tx.send(());
    let signal_result = signal_task.await;

    match (lifecycle_result, signal_result) {
        (Err(error), _) => Err(Box::new(error)),
        (Ok(()), Ok(Ok(()))) => Ok(()),
        (Ok(()), Ok(Err(error))) => Err(error),
        (Ok(()), Err(error)) => Err(Box::new(error)),
    }
}
fn process_home_dir() -> Option<std::path::PathBuf> {
    #[cfg(unix)]
    {
        std::env::var_os("HOME")
            .filter(|value| !value.is_empty())
            .map(std::path::PathBuf::from)
    }
    #[cfg(windows)]
    {
        std::env::var_os("USERPROFILE")
            .filter(|value| !value.is_empty())
            .map(std::path::PathBuf::from)
    }
    #[cfg(not(any(unix, windows)))]
    {
        None
    }
}

fn parse_data_dir_argument<I>(arguments: I) -> CoreResult<Option<PathBuf>>
where
    I: IntoIterator<Item = OsString>,
{
    let mut arguments = arguments.into_iter();
    let _program = arguments.next();
    let mut selected = None;
    while let Some(argument) = arguments.next() {
        if argument.as_os_str() == OsStr::new("--data-dir") {
            let value = arguments
                .next()
                .ok_or_else(|| CoreError::Config("missing value for --data-dir".to_string()))?;
            selected = Some(PathBuf::from(value));
        } else if let Some(value) = attached_data_dir_value(&argument) {
            selected = Some(value);
        }
    }
    Ok(selected)
}

#[cfg(unix)]
fn attached_data_dir_value(argument: &OsStr) -> Option<PathBuf> {
    use std::os::unix::ffi::{OsStrExt, OsStringExt};
    const PREFIX: &[u8] = b"--data-dir=";
    let bytes = argument.as_bytes();
    if !bytes.starts_with(PREFIX) {
        return None;
    }
    Some(PathBuf::from(OsString::from_vec(bytes[PREFIX.len()..].to_vec())))
}

#[cfg(windows)]
fn attached_data_dir_value(argument: &OsStr) -> Option<PathBuf> {
    use std::os::windows::ffi::{OsStrExt, OsStringExt};
    const PREFIX: &[u16] = &[
        b'-' as u16,
        b'-' as u16,
        b'd' as u16,
        b'a' as u16,
        b't' as u16,
        b'a' as u16,
        b'-' as u16,
        b'd' as u16,
        b'i' as u16,
        b'r' as u16,
        b'=' as u16,
    ];
    let wide: Vec<u16> = argument.encode_wide().collect();
    if !wide.starts_with(PREFIX) {
        return None;
    }
    Some(PathBuf::from(OsString::from_wide(&wide[PREFIX.len()..])))
}

#[cfg(not(any(unix, windows)))]
fn attached_data_dir_value(argument: &OsStr) -> Option<PathBuf> {
    argument
        .to_str()
        .and_then(|argument| argument.strip_prefix("--data-dir="))
        .map(PathBuf::from)
}

enum OsSignal {
    Interrupt,
    #[cfg(unix)]
    Terminate,
}

struct SignalStreams {
    #[cfg(unix)]
    interrupt: tokio::signal::unix::Signal,
    #[cfg(unix)]
    terminate: tokio::signal::unix::Signal,
    #[cfg(windows)]
    interrupt: tokio::signal::windows::CtrlC,
}

impl SignalStreams {
    fn new() -> io::Result<Self> {
        Ok(Self {
            #[cfg(unix)]
            interrupt: tokio::signal::unix::signal(
                tokio::signal::unix::SignalKind::interrupt(),
            )?,
            #[cfg(unix)]
            terminate: tokio::signal::unix::signal(
                tokio::signal::unix::SignalKind::terminate(),
            )?,
            #[cfg(windows)]
            interrupt: tokio::signal::windows::ctrl_c()?,
        })
    }

    async fn next(&mut self) -> io::Result<OsSignal> {
        #[cfg(unix)]
        {
            tokio::select! {
                signal = self.interrupt.recv() => signal
                    .map(|_| OsSignal::Interrupt)
                    .ok_or_else(|| io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "SIGINT signal stream closed",
                    )),
                signal = self.terminate.recv() => signal
                    .map(|_| OsSignal::Terminate)
                    .ok_or_else(|| io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "SIGTERM signal stream closed",
                    )),
            }
        }
        #[cfg(windows)]
        {
            self.interrupt
                .recv()
                .await
                .map(|_| OsSignal::Interrupt)
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::BrokenPipe, "Ctrl+C signal stream closed")
                })
        }
        #[cfg(all(not(unix), not(windows)))]
        {
            tokio::signal::ctrl_c().await?;
            Ok(OsSignal::Interrupt)
        }
    }
}

async fn run_signal_handler(
    root_scope: Scope,
    mut signals: SignalStreams,
    mut stop: oneshot::Receiver<()>,
) -> AppResult<()> {
    let cancellation = root_scope.cancellation();
    let mut interrupt_count = 0_u64;
    let mut interrupt_tasks = JoinSet::<CoreResult<()>>::new();

    loop {
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => break,
            _ = &mut stop => break,
            joined = interrupt_tasks.join_next(), if !interrupt_tasks.is_empty() => {
                match joined {
                    Some(Ok(Err(error))) => {
                        root_scope.request_forced_shutdown();
                        return Err(Box::new(error));
                    }
                    Some(Err(error)) => {
                        root_scope.request_forced_shutdown();
                        return Err(Box::new(error));
                    }
                    _ => {}
                }
            }
            signal = signals.next() => {
                match signal {
                    Ok(OsSignal::Interrupt) => {
                        interrupt_count = interrupt_count.saturating_add(1);
                        interrupt_tasks.spawn(handle_interrupt(
                            root_scope.clone(),
                            interrupt_count,
                        ));
                    }
                    #[cfg(unix)]
                    Ok(OsSignal::Terminate) => root_scope.request_shutdown(),
                    Err(error) => {
                        root_scope.request_forced_shutdown();
                        return Err(Box::new(error));
                    }
                }
            }
        }
    }
    interrupt_tasks.abort_all();
    Ok(())
}

async fn handle_interrupt(root_scope: Scope, count: u64) -> CoreResult<()> {
    let mut payload = InterruptSignalPayload {
        count,
        handled_by: None,
    };
    if root_scope
        .hooks()
        .trigger(&HOOK_SIGNAL_INTERRUPT, &root_scope, &mut payload)
        .await?
        == HookOutcome::Continue
    {
        root_scope.request_shutdown();
    }
    Ok(())
}
#[cfg(test)]
mod data_root_bootstrap_tests {
    use super::parse_data_dir_argument;
    use rcode_core::{ConfigDocument, CoreResult, Scope};
    use rcode_data_store::{bootstrap_data_root, DataRoot};
    use std::ffi::OsString;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;

    fn bootstrap_root(
        scope: &Scope,
        argument: Option<&Path>,
        environment: Option<&Path>,
        home: Option<&Path>,
    ) -> CoreResult<()> {
        bootstrap_data_root(scope, argument, environment, home).map(|_| ())
    }

    fn arguments(values: &[&str]) -> Vec<OsString> {
        values.iter().map(OsString::from).collect()
    }

    fn assert_registered(scope: &Scope, expected: &Path) {
        let root = scope
            .service::<DataRoot>()
            .expect("data root service is registered");
        assert_eq!(root.path(), expected);
    }

    #[test]
    fn parses_standard_data_dir_forms() {
        let attached = PathBuf::from("/absolute/from-attached");
        let mut attached_argument = OsString::from("--data-dir=");
        attached_argument.push(attached.as_os_str());
        assert_eq!(
            parse_data_dir_argument([
                OsString::from("rcode-chatbot"),
                OsString::from("--data-dir"),
                PathBuf::from("/absolute/from-separated").into_os_string(),
            ])
            .expect("parse separated form"),
            Some(PathBuf::from("/absolute/from-separated"))
        );
        assert_eq!(
            parse_data_dir_argument([OsString::from("rcode-chatbot"), attached_argument])
                .expect("parse attached form"),
            Some(attached)
        );
        assert_eq!(
            parse_data_dir_argument(arguments(&["rcode-chatbot"])).expect("parse absent selector"),
            None
        );
        assert!(
            parse_data_dir_argument(arguments(&["rcode-chatbot", "--data-dir"])).is_err(),
            "a missing --data-dir value fails startup"
        );
    }

    #[cfg(unix)]
    #[test]
    fn preserves_non_utf8_attached_data_dir_path() {
        use std::os::unix::ffi::{OsStrExt, OsStringExt};
        let temporary = tempfile::tempdir().expect("create isolated data roots");
        let home = temporary.path();
        let fallback = home.join("fallback-root");
        let mut raw_path = home.as_os_str().as_bytes().to_vec();
        raw_path.extend_from_slice(b"/non-unicode-\xFF-root");
        let expected = PathBuf::from(OsString::from_vec(raw_path.clone()));
        let mut argument_bytes = b"--data-dir=".to_vec();
        argument_bytes.extend_from_slice(&raw_path);
        let attached = OsString::from_vec(argument_bytes);
        let parsed = parse_data_dir_argument([OsString::from("rcode-chatbot"), attached])
            .expect("parse non-UTF8 attached form")
            .expect("attached --data-dir value is preserved");
        assert_eq!(parsed.as_os_str().as_bytes(), expected.as_os_str().as_bytes());
        let scope = Scope::new_root(ConfigDocument::new());
        bootstrap_root(
            &scope,
            Some(parsed.as_path()),
            Some(fallback.as_path()),
            Some(home),
        )
        .expect("register non-UTF8 root");
        assert_registered(&scope, &expected);
    }

    #[cfg(windows)]
    #[test]
    fn preserves_non_utf8_attached_data_dir_path() {
        use std::os::windows::ffi::{OsStrExt, OsStringExt};
        let temporary = tempfile::tempdir().expect("create isolated data roots");
        let home = temporary.path();
        let fallback = home.join("fallback-root");
        let mut raw_path: Vec<u16> = home.as_os_str().encode_wide().collect();
        raw_path.extend("\\non-unicode-".encode_utf16());
        raw_path.push(0xD800);
        raw_path.extend("root".encode_utf16());
        let expected = PathBuf::from(OsString::from_wide(&raw_path));
        let mut argument_wide: Vec<u16> = "--data-dir=".encode_utf16().collect();
        argument_wide.extend_from_slice(&raw_path);
        let attached = OsString::from_wide(&argument_wide);
        let parsed = parse_data_dir_argument([OsString::from("rcode-chatbot"), attached])
            .expect("parse non-UTF8 attached form")
            .expect("attached --data-dir value is preserved");
        assert_eq!(
            parsed.as_os_str().encode_wide().collect::<Vec<_>>(),
            expected.as_os_str().encode_wide().collect::<Vec<_>>()
        );
        let scope = Scope::new_root(ConfigDocument::new());
        bootstrap_root(
            &scope,
            Some(parsed.as_path()),
            Some(fallback.as_path()),
            Some(home),
        )
        .expect("register non-UTF8 root");
        assert_registered(&scope, &expected);
    }

    #[test]
    fn selects_argument_then_environment_then_home_and_expands_tilde() {
        let temporary = tempfile::tempdir().expect("create isolated data roots");
        let home = temporary.path();
        let argument = home.join("argument-root");
        let environment = home.join("environment-root");
        let expanded = home.join("expanded-root");

        let scope = Scope::new_root(ConfigDocument::new());
        bootstrap_root(
            &scope,
            Some(argument.as_path()),
            Some(environment.as_path()),
            Some(home),
        )
        .expect("register argument root");
        assert_registered(&scope, &argument);

        let scope = Scope::new_root(ConfigDocument::new());
        bootstrap_root(&scope, None, Some(environment.as_path()), Some(home))
            .expect("register environment root");
        assert_registered(&scope, &environment);

        let scope = Scope::new_root(ConfigDocument::new());
        bootstrap_root(&scope, None, None, Some(home)).expect("register home root");
        assert_registered(&scope, &home.join(".rcode"));

        let scope = Scope::new_root(ConfigDocument::new());
        bootstrap_root(
            &scope,
            Some(Path::new("~/expanded-root")),
            None,
            Some(home),
        )
        .expect("register expanded root");
        assert_registered(&scope, &expanded);

        let scope = Scope::new_root(ConfigDocument::new());
        bootstrap_root(&scope, None, Some(Path::new("")), Some(home))
            .expect("empty environment is absent");
        assert_registered(&scope, &home.join(".rcode"));
    }

    #[test]
    fn rejects_invalid_explicit_inputs_without_fallback_or_registration() {
        let temporary = tempfile::tempdir().expect("create isolated home");
        let home = temporary.path();
        let scope = Scope::new_root(ConfigDocument::new());
        assert!(
            bootstrap_root(&scope, Some(Path::new("relative-root")), None, Some(home)).is_err()
        );
        assert!(scope.service::<DataRoot>().is_none());
        assert!(
            bootstrap_root(&scope, Some(Path::new("")), None, Some(home)).is_err()
        );
        assert!(scope.service::<DataRoot>().is_none());
        assert!(bootstrap_root(
            &scope,
            None,
            Some(Path::new("relative-environment")),
            Some(home)
        )
        .is_err());
        assert!(scope.service::<DataRoot>().is_none());
    }

    #[test]
    fn preserves_injected_root_and_rejects_conflicting_explicit_selection() {
        let temporary = tempfile::tempdir().expect("create isolated data roots");
        let home = temporary.path();
        let injected_path = home.join("injected-root");
        let scope = Scope::new_root(ConfigDocument::new());
        let injected = Arc::new(DataRoot::new(injected_path.clone()).expect("validate root"));
        scope
            .register_service::<DataRoot>(Arc::clone(&injected))
            .expect("register injected root");

        bootstrap_root(&scope, None, None, Some(home)).expect("preserve injected root");
        assert_registered(&scope, &injected_path);
        let registered = scope
            .service::<DataRoot>()
            .expect("injected root remains registered");
        assert!(Arc::ptr_eq(&injected, &registered));

        assert!(bootstrap_root(
            &scope,
            Some(home.join("conflicting-root").as_path()),
            None,
            Some(home)
        )
        .is_err());
        let registered = scope
            .service::<DataRoot>()
            .expect("conflicting selection does not replace injected root");
        assert!(Arc::ptr_eq(&injected, &registered));

        bootstrap_root(&scope, Some(injected_path.as_path()), None, Some(home))
            .expect("same explicit root is idempotent");
        let registered = scope
            .service::<DataRoot>()
            .expect("same explicit root keeps injected service");
        assert!(Arc::ptr_eq(&injected, &registered));
    }

    #[test]
    fn skips_registration_when_no_source_or_home_exists() {
        let scope = Scope::new_root(ConfigDocument::new());
        bootstrap_root(&scope, None, None, None).expect("no root is available");
        assert!(scope.service::<DataRoot>().is_none());
    }

    #[test]
    fn lock_contention_aborts_before_config_or_template_io() {
        let temporary = tempfile::tempdir().expect("create isolated data roots");
        let home = temporary.path();
        let root_path = home.join("contended-root");
        let first_scope = Scope::new_root(ConfigDocument::new());
        let guard = bootstrap_data_root(&first_scope, Some(root_path.as_path()), None, Some(home))
            .expect("first bootstrap succeeds")
            .expect("root ownership guard returned");
        assert!(root_path.join(".rcode-data-root.lock").is_file());

        let second_scope = Scope::new_root(ConfigDocument::new());
        let error = bootstrap_data_root(&second_scope, Some(root_path.as_path()), None, Some(home))
            .err()
            .expect("second bootstrap fails on lock contention");
        assert!(matches!(
            error,
            rcode_core::CoreError::External { ref extension, ref message }
                if extension == "data_store"
                    && message == "data root ownership is unavailable"
        ));
        assert!(!root_path.join("shared").exists());
        assert!(!root_path.join("shared/config.toml").exists());
        assert!(second_scope.service::<DataRoot>().is_none());

        drop(guard);
        bootstrap_root(&second_scope, Some(root_path.as_path()), None, Some(home))
            .expect("root is reacquirable after first host drops guard");
    }
}

#[cfg(test)]
mod vault_composition_tests {
    use super::EngineBuilder;
    use rcode_core::ExtensionRegistry;
    use rcode_vault_contract::Vault;

    #[tokio::test]
    async fn replaces_discovered_vault_with_injected_home_without_opening_storage() {
        let home = tempfile::tempdir().expect("create isolated vault home");
        let mut registry = ExtensionRegistry::new();
        registry
            .register(rcode_vault::create_extension().expect("vault discovery factory"))
            .expect("register discovered vault");

        let engine = EngineBuilder::new()
            .with_registry(registry)
            .expect("install discovered registry")
            .replace(rcode_vault::VaultExtension::new(Some(
                home.path().to_path_buf(),
            )))
            .build()
            .expect("build engine with replaced vault");
        let root = engine.root_scope();

        engine.init().await.expect("initialize composed vault");
        let _vault = root
            .require_service::<dyn Vault>()
            .expect("vault service is registered");
        assert!(
            !home.path().join(".rcode/local").exists(),
            "vault initialization must not access local storage"
        );
    }
}
