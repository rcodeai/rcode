#![forbid(unsafe_code)]

use rcode_checkpoint_support::{CheckpointNamespace, CheckpointSupport};
use rcode_config_loader::PresetDefaults;
use rcode_core::{
    CheckpointParticipation, ConfigDocument, CoreResult, EngineBuilder, HookOutcome,
    InterruptSignalPayload, Scope, HOOK_SIGNAL_INTERRUPT,
};
use std::error::Error;
use std::io;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::task::JoinSet;

include!(concat!(env!("OUT_DIR"), "/generated_registry.rs"));

type AppResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

fn main() -> ExitCode {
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
    let result = runtime.block_on(run());
    // A pending stdin read must not block process exit after the lifecycle ends.
    runtime.shutdown_background();
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("rcode-chatbot: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> AppResult<()> {
    let signals = SignalStreams::new()?;

    let mut preset_defaults = ConfigDocument::new();
    preset_defaults.insert(
        "session_store".to_string(),
        serde_json::json!({
            "backend": "jsonl",
            "fsync_on_append": true
        }),
    );

    let engine = EngineBuilder::new()
        .with_registry(build_generated_registry()?)?
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .with_checkpoint_preparation_timeout(Duration::from_secs(30))
        .with_shutdown_timeout(Duration::from_secs(5))
        .register(CheckpointSupport::new(CheckpointNamespace::new("chatbot")?)?)?
        .build()?;
    let root_scope = engine.root_scope();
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
