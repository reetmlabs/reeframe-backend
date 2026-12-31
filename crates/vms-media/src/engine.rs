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

/// A tracing event at the engine line's level, under a fixed target.
macro_rules! emit {
    ($target:literal, $level:expr, $from:expr, $message:expr) => {
        match $level {
            LogLevel::Error => tracing::error!(target: $target, from = $from, "{}", $message),
            LogLevel::Warn => tracing::warn!(target: $target, from = $from, "{}", $message),
            LogLevel::Info => tracing::info!(target: $target, from = $from, "{}", $message),
            LogLevel::Debug => tracing::debug!(target: $target, from = $from, "{}", $message),
            LogLevel::Trace => tracing::trace!(target: $target, from = $from, "{}", $message),
            LogLevel::Off => {}
        }
    };
}

/// Engine lines go out under `reeflow`, or under `reeflow::deps` when they
/// come from one of the engine's dependencies (such as its TURN client), so
/// the daemon's filter can hold those back; `from` keeps where they came from.
fn log(level: LogLevel, target: &str, message: &str) {
    if target.starts_with("reeflow") {
        emit!("reeflow", level, target, message);
    } else {
        emit!("reeflow::deps", level, target, message);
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

    #[test]
    fn engine_dependency_lines_go_under_their_own_target() {
        use std::sync::{Arc, Mutex};
        use tracing_subscriber::layer::{Context, SubscriberExt};

        #[derive(Clone, Default)]
        struct Seen(Arc<Mutex<Vec<String>>>);
        impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Seen {
            fn on_event(&self, e: &tracing::Event<'_>, _: Context<'_, S>) {
                self.0
                    .lock()
                    .unwrap()
                    .push(e.metadata().target().to_owned());
            }
        }
        let seen = Seen::default();
        let subscriber = tracing_subscriber::registry().with(seen.clone());
        tracing::subscriber::with_default(subscriber, || {
            log(
                LogLevel::Info,
                "turn_client_proto::protocol",
                " return=None",
            );
            log(LogLevel::Info, "str0m::ice", "x");
            log(LogLevel::Info, "reeflow_webrtc::site", "x");
            log(LogLevel::Off, "reeflow_webrtc::site", "x");
        });
        assert_eq!(
            *seen.0.lock().unwrap(),
            ["reeflow::deps", "reeflow::deps", "reeflow"]
        );
    }
}
