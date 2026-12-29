//! Hot-reloadable periodic trigger runner (`DMN-ACC-03`).
//!
//! Each configuration generation owns a child `Scope`; reloading cancels the previous
//! generation and awaits its timers before starting the next one, so a retired trigger can
//! never submit with a stale prompt after the reload is committed.

use crate::{next_turn_id, DaemonConfig, DaemonInner, SOURCE_FRONTEND};
use rcode_core::Scope;
use rcode_protocol::{topics, OperationIdIssuer, OperationSource, SessionId, TurnSubmittedEvent};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{interval, MissedTickBehavior};

const TICK_CHANNEL_CAPACITY: usize = 64;

struct Tick {
    generation: u64,
    trigger_id: String,
}

struct Generation {
    scope: Scope,
    tasks: Vec<JoinHandle<()>>,
}

impl Generation {
    async fn stop(self) {
        self.scope.cancel();
        for task in self.tasks {
            if let Err(error) = task.await {
                tracing::warn!(%error, "scheduled trigger task did not stop cleanly");
            }
        }
    }
}

/// Watches `config.reloaded` and restarts trigger timers when the effective `schedules` change.
///
/// The effective-config cache is written only by the synchronous commit observer and by
/// startup initialization (`DMN-API-04`); this consumer merely reads the committed list. The
/// durable ingress latch (`DMN-API-05`) stops every trigger timer and prevents a hot reload
/// from reopening admission.
pub(crate) async fn run_scheduler(inner: Arc<DaemonInner>, scope: Scope, publish_scope: Scope) {
    let Some(mut reload_rx) = inner.take_reload_receiver() else {
        return;
    };
    let ingress = inner.ingress();
    let (tick_tx, mut tick_rx) = mpsc::channel::<Tick>(TICK_CHANNEL_CAPACITY);
    let mut generation: u64 = 0;
    let mut active: Option<Generation> = None;
    let mut generation_config = inner.config();
    // A latch sealed before the scheduler task was polled means no timer may ever start.
    if ingress.is_closed() {
        return;
    }
    restart_generation(
        &scope,
        Arc::clone(&generation_config),
        &mut active,
        &mut generation,
        &tick_tx,
    )
    .await;

    let mut watch_reloads = true;
    loop {
        tokio::select! {
            biased;
            _ = scope.cancellation().cancelled() => break,
            _ = ingress.wait_closed() => break,
            reload = reload_rx.recv(), if watch_reloads => match reload {
                Some(_) => {
                    if ingress.is_closed() {
                        break;
                    }
                    let next = inner.config();
                    if generation_config.schedules != next.schedules {
                        restart_generation(
                            &scope,
                            Arc::clone(&next),
                            &mut active,
                            &mut generation,
                            &tick_tx,
                        )
                        .await;
                        generation_config = next;
                    }
                }
                None => watch_reloads = false,
            },
            tick = tick_rx.recv() => {
                let Some(tick) = tick else { break; };
                if tick.generation != generation {
                    continue;
                }
                // Admission is checked against the latch, so a tick that raced `StopIngress`
                // publishes nothing. The permit keeps `DrainProducers` behind an already
                // admitted publication.
                let Some(_work) = ingress.try_admit() else { continue; };
                let config = inner.config();
                let Some(trigger) = config
                    .schedules
                    .iter()
                    .find(|trigger| trigger.id == tick.trigger_id && trigger.enabled)
                else {
                    continue;
                };
                // Spec: DMN-ACC-11. Test-only gate strictly after admission (the permit is
                // held) and before the publication future is created; it is per daemon
                // instance and the gate clone is read without holding a lock across an await.
                #[cfg(test)]
                if let Some(gate) = inner.schedule_dispatch_gate() {
                    gate.park().await;
                }
                let Some(issuer) = publish_scope.service::<OperationIdIssuer>() else {
                    tracing::warn!("scheduled trigger cannot run without the operation ID issuer");
                    continue;
                };
                let operation_id = match issuer.issue() {
                    Ok(operation_id) => operation_id,
                    Err(error) => {
                        tracing::warn!(error = %error.diagnostic(), "scheduled trigger could not issue an operation ID");
                        continue;
                    }
                };
                let event = TurnSubmittedEvent {
                    session_id: SessionId::new(trigger.session_id.clone()),
                    turn_id: next_turn_id(),
                    input: trigger.prompt.clone(),
                    images: Vec::new(),
                    source_frontend: SOURCE_FRONTEND.to_string(),
                    source: OperationSource::Internal,
                    operation_id: Some(operation_id),
                };
                let correlation_id = Some(trigger.id.clone());
                let published = tokio::select! {
                    biased;
                    _ = scope.cancellation().cancelled() => break,
                    result = publish_scope.event_bus().publish(
                        &topics::SESSION_TURN_SUBMITTED,
                        &publish_scope,
                        SOURCE_FRONTEND,
                        correlation_id,
                        event,
                    ) => result,
                };
                if let Err(error) = published {
                    tracing::warn!(error = %error.diagnostic(), "scheduled turn submission failed");
                }
            }
        }
    }
    if let Some(active) = active.take() {
        active.stop().await;
    }
}

async fn restart_generation(
    scope: &Scope,
    config: Arc<DaemonConfig>,
    active: &mut Option<Generation>,
    generation: &mut u64,
    tick_tx: &mpsc::Sender<Tick>,
) {
    if let Some(previous) = active.take() {
        previous.stop().await;
    }
    *generation = (*generation).wrapping_add(1);
    let current_generation = *generation;
    let generation_scope = scope.fork();
    let mut tasks = Vec::new();
    for trigger in &config.schedules {
        if !trigger.enabled {
            continue;
        }
        let interval_secs = trigger.interval_secs.max(1);
        tasks.push(tokio::spawn(trigger_loop(
            generation_scope.clone(),
            trigger.id.clone(),
            current_generation,
            interval_secs,
            tick_tx.clone(),
        )));
    }
    *active = Some(Generation { scope: generation_scope, tasks });
}

async fn trigger_loop(
    scope: Scope,
    trigger_id: String,
    generation: u64,
    interval_secs: u64,
    tick_tx: mpsc::Sender<Tick>,
) {
    let mut timer = interval(Duration::from_secs(interval_secs));
    timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // `interval` yields one immediate tick; the first submission happens after `interval_secs`.
    timer.tick().await;
    loop {
        tokio::select! {
            biased;
            _ = scope.cancellation().cancelled() => break,
            _ = timer.tick() => {
                let tick = Tick { generation, trigger_id: trigger_id.clone() };
                tokio::select! {
                    biased;
                    _ = scope.cancellation().cancelled() => break,
                    sent = tick_tx.send(tick) => {
                        if sent.is_err() {
                            break;
                        }
                    }
                }
            }
        }
    }
}
