//! The reeflow engine: the SDK allows one per process, so every
//! [`crate::MediaManager`] (and every test) shares it.

use std::sync::{Mutex, OnceLock};

use reeflow::{Engine, EngineConfig, LogLevel};
use vms_core::VmsError;

/// Engine threads that run streams and servers, unless configured.
pub const DEFAULT_WORKER_THREADS: usize = 1;

static ENGINE: OnceLock<Engine> = OnceLock::new();
/// Held while the engine starts, so two first callers don't both start one.
static STARTING: Mutex<()> = Mutex::new(());

/// The engine, started on first use with `worker_threads` (1 to 64). Later
/// calls get the running engine and their `worker_threads` is ignored.
pub(crate) fn engine(worker_threads: usize) -> Result<&'static Engine, VmsError> {
    if let Some(engine) = ENGINE.get() {
        return Ok(engine);
    }
    let _starting = STARTING.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(engine) = ENGINE.get() {
        return Ok(engine);
    }
    if !(1..=64).contains(&worker_threads) {
        return Err(VmsError::Media(format!(
            "reeflow worker threads must be 1 to 64, not {worker_threads}"
        )));
    }
    let engine = Engine::new(EngineConfig {
        worker_threads: worker_threads as u32,
        log_level: LogLevel::Info,
        log: Some(Box::new(log)),
        ..EngineConfig::default()
    })
    .map_err(|e| VmsError::Media(format!("cannot start the reeflow engine: {e}")))?;
    Ok(ENGINE.get_or_init(|| engine))
}

/// The running engine, started with the default threads if nothing started
/// it yet.
pub fn running() -> Result<&'static Engine, VmsError> {
    engine(DEFAULT_WORKER_THREADS)
}

fn log(level: LogLevel, target: &str, message: &str) {
    match level {
        LogLevel::Error => tracing::error!(target: "reeflow", from = target, "{message}"),
        LogLevel::Warn => tracing::warn!(target: "reeflow", from = target, "{message}"),
        LogLevel::Info => tracing::info!(target: "reeflow", from = target, "{message}"),
        LogLevel::Debug => tracing::debug!(target: "reeflow", from = target, "{message}"),
        LogLevel::Trace => tracing::trace!(target: "reeflow", from = target, "{message}"),
        LogLevel::Off => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_caller_shares_one_engine() {
        let a = engine(1).unwrap() as *const Engine;
        let b = engine(4).unwrap() as *const Engine;
        assert_eq!(a, b);
        assert_eq!(running().unwrap() as *const Engine, a);
    }
}
