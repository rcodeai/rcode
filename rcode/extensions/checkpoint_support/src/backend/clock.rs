//! Injectable clock seam for deadlines and informational manifest timestamps.
//!
//! Spec: CSP-API-04, CSP-API-08

use std::time::{SystemTime, UNIX_EPOCH};
use tokio::time::Instant;

/// Clock used for the preparation deadline and the informational manifest timestamp.
///
/// It deliberately has no sleep method; tests advance a manual clock instead.
pub trait CheckpointClock: Send + Sync {
    fn now(&self) -> Instant;
    fn unix_ms(&self) -> u64;
}

/// Production clock: Tokio time for deadlines and `SystemTime` for the manifest timestamp.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemCheckpointClock;

impl CheckpointClock for SystemCheckpointClock {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn unix_ms(&self) -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
            .unwrap_or(0)
    }
}
