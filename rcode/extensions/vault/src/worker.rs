//! Bounded asynchronous admission around synchronous vault storage (`VEX-API-01`, `EXT-INV-07`).

use crate::store::{self, Operation, Output};
use crate::system::SystemStore;
use crate::{warning, worker_error};
use rcode_vault_contract::{VaultError, VaultKey};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot, OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinHandle, JoinSet};

const MAX_WORKERS: usize = 4;
const MAX_ADMITTED: usize = 8;

pub(crate) struct Pool {
    home: Option<Arc<PathBuf>>,
    system: Arc<dyn SystemStore>,
    warning: Arc<warning::State>,
    capacity: Arc<Semaphore>,
    state: tokio::sync::Mutex<State>,
    drain_lock: tokio::sync::Mutex<()>,
}

struct State {
    accepting: bool,
    requests: Option<mpsc::Sender<Request>>,
    drain: Option<oneshot::Sender<()>>,
    supervisor: Option<Arc<Supervisor>>,
}

struct Supervisor {
    join: tokio::sync::Mutex<Option<JoinHandle<()>>>,
    failed: std::sync::atomic::AtomicBool,
}

struct Request {
    key: VaultKey,
    operation: Operation,
    response: oneshot::Sender<Result<Output, VaultError>>,
    _permit: OwnedSemaphorePermit,
}

impl Pool {
    pub(crate) fn new(
        home: Option<PathBuf>,
        system: Arc<dyn SystemStore>,
        warning: Arc<warning::State>,
    ) -> Self {
        Self {
            home: home.map(Arc::new),
            system,
            warning,
            capacity: Arc::new(Semaphore::new(MAX_ADMITTED)),
            state: tokio::sync::Mutex::new(State {
                accepting: true,
                requests: None,
                drain: None,
                supervisor: None,
            }),
            drain_lock: tokio::sync::Mutex::new(()),
        }
    }

    pub(crate) async fn execute(
        &self,
        key: VaultKey,
        operation: Operation,
    ) -> Result<Output, VaultError> {
        let mutating = !matches!(&operation, Operation::Get);
        if self.home.is_none() {
            return Err(VaultError::Unavailable);
        }
        let permit = Arc::clone(&self.capacity)
            .try_acquire_owned()
            .map_err(|_| VaultError::Busy)?;
        let (response, receiver) = oneshot::channel();
        {
            let mut state = self.state.lock().await;
            if !state.accepting {
                return Err(VaultError::Unavailable);
            }
            self.start_supervisor(&mut state)?;
            let request = Request {
                key,
                operation,
                response,
                _permit: permit,
            };
            match state
                .requests
                .as_ref()
                .expect("started vault supervisor has a request sender")
                .try_send(request)
            {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => return Err(VaultError::Busy),
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    return Err(VaultError::Unavailable)
                }
            }
        }
        receiver.await.unwrap_or_else(|_| {
            if mutating {
                Err(VaultError::OutcomeUnknown)
            } else {
                Err(VaultError::Unavailable)
            }
        })
    }

    pub(crate) async fn seal_and_drain(&self) -> rcode_core::CoreResult<()> {
        let _drain = self.drain_lock.lock().await;
        let supervisor = {
            let mut state = self.state.lock().await;
            if state.accepting {
                state.accepting = false;
                if let Some(drain) = state.drain.take() {
                    let _ = drain.send(());
                }
            }
            state.supervisor.clone()
        };
        let Some(supervisor) = supervisor else {
            return Ok(());
        };

        let mut join = supervisor.join.lock().await;
        if supervisor.failed.load(std::sync::atomic::Ordering::Acquire) {
            return Err(worker_error("vault worker supervisor failed"));
        }
        if let Some(handle) = join.as_mut() {
            match handle.await {
                Ok(()) => *join = None,
                Err(_) => {
                    *join = None;
                    supervisor
                        .failed
                        .store(true, std::sync::atomic::Ordering::Release);
                    return Err(worker_error("vault worker supervisor failed"));
                }
            }
        }
        Ok(())
    }

    fn start_supervisor(&self, state: &mut State) -> Result<(), VaultError> {
        if state.supervisor.is_some() {
            return Ok(());
        }
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| VaultError::Unavailable)?;
        let (request_sender, request_receiver) = mpsc::channel(MAX_ADMITTED);
        let (drain_sender, drain_receiver) = oneshot::channel();
        let home = self.home.clone();
        let system = Arc::clone(&self.system);
        let warning = Arc::clone(&self.warning);
        let join = runtime.spawn(supervise(
            request_receiver,
            drain_receiver,
            home,
            system,
            warning,
        ));
        state.requests = Some(request_sender);
        state.drain = Some(drain_sender);
        state.supervisor = Some(Arc::new(Supervisor {
            join: tokio::sync::Mutex::new(Some(join)),
            failed: std::sync::atomic::AtomicBool::new(false),
        }));
        Ok(())
    }
}

async fn supervise(
    mut requests: mpsc::Receiver<Request>,
    mut drain: oneshot::Receiver<()>,
    home: Option<Arc<PathBuf>>,
    system: Arc<dyn SystemStore>,
    warning: Arc<warning::State>,
) {
    let mut workers = JoinSet::new();
    let mut draining = false;

    loop {
        if draining {
            if workers.len() < MAX_WORKERS {
                match requests.try_recv() {
                    Ok(request) => {
                        workers.spawn(run_request(
                            request,
                            home.clone(),
                            Arc::clone(&system),
                            Arc::clone(&warning),
                        ));
                        continue;
                    }
                    Err(mpsc::error::TryRecvError::Disconnected) => {
                        if workers.is_empty() {
                            break;
                        }
                    }
                    Err(mpsc::error::TryRecvError::Empty) => {}
                }
            }
            if let Some(result) = workers.join_next().await {
                report_worker_result(result);
                continue;
            }
            if requests.is_empty() {
                break;
            }
            continue;
        }

        tokio::select! {
            _ = &mut drain => draining = true,
            result = workers.join_next(), if !workers.is_empty() => {
                report_worker_result(result.expect("JoinSet returned a completed task"));
            }
            request = requests.recv(), if workers.len() < MAX_WORKERS => {
                match request {
                    Some(request) => {
                        workers.spawn(run_request(
                            request,
                            home.clone(),
                            Arc::clone(&system),
                            Arc::clone(&warning),
                        ));
                    }
                    None => draining = true,
                }
            }
        }
    }
}

async fn run_request(
    request: Request,
    home: Option<Arc<PathBuf>>,
    system: Arc<dyn SystemStore>,
    warning: Arc<warning::State>,
) {
    let Request {
        key,
        operation,
        response,
        _permit,
    } = request;
    let mutating = !matches!(&operation, Operation::Get);
    let result = match home {
        Some(home) => {
            let outcome = tokio::task::spawn_blocking(move || {
                let file_warning = || warning::record_file_fallback(&warning);
                store::execute(home.as_path(), system.as_ref(), &key, operation, &file_warning)
            })
            .await;
            match outcome {
                Ok(result) => result,
                Err(_) if mutating => Err(VaultError::OutcomeUnknown),
                Err(_) => Err(VaultError::Io),
            }
        }
        None => Err(VaultError::Unavailable),
    };
    let _ = response.send(result);
}

fn report_worker_result(result: Result<(), tokio::task::JoinError>) {
    if result.is_err() {
        tracing::error!(target: "rcode_vault", "vault worker task failed");
    }
}

