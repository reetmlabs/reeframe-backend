//! The daemon's recent log lines, kept in memory for `GET /system/logs`.
//!
//! [`layer`] is added to the daemon's tracing subscriber behind the log
//! filter, so it keeps what the daemon logs. Log lines never hold passwords,
//! tokens or secrets, so they can be shown as they are.

use std::collections::VecDeque;
use std::sync::{LazyLock, Mutex};

use serde::Serialize;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::layer::Context;
use tracing_subscriber::Layer;

/// How many lines are kept; older ones are dropped.
pub const CAPACITY: usize = 2000;

/// One log line.
#[derive(Debug, Clone, Serialize, salvo::oapi::ToSchema)]
pub struct LogLine {
    /// Increases by one per line, for `after`.
    pub seq: u64,
    pub at: chrono::DateTime<chrono::Utc>,
    /// `error`, `warn`, `info`, `debug` or `trace`.
    pub level: &'static str,
    /// The module that logged it, such as `vms_media::manager`.
    pub target: String,
    pub message: String,
    /// The line's other fields, such as `camera_id`.
    pub fields: serde_json::Map<String, serde_json::Value>,
}

/// The recent lines, oldest first.
pub struct LogBuffer {
    lines: Mutex<(u64, VecDeque<LogLine>)>,
    capacity: usize,
}

impl LogBuffer {
    pub fn new(capacity: usize) -> Self {
        Self {
            lines: Mutex::new((0, VecDeque::with_capacity(capacity))),
            capacity,
        }
    }

    fn push(&self, mut line: LogLine) {
        let mut guard = self.lines.lock().unwrap_or_else(|e| e.into_inner());
        let (seq, lines) = &mut *guard;
        *seq += 1;
        line.seq = *seq;
        if lines.len() == self.capacity {
            lines.pop_front();
        }
        lines.push_back(line);
    }

    /// Up to `limit` lines at `min_level` or more severe, newer than `after`,
    /// newest first.
    pub fn recent(&self, min_level: Level, after: Option<u64>, limit: usize) -> Vec<LogLine> {
        let guard = self.lines.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .1
            .iter()
            .rev()
            .take_while(|l| after.is_none_or(|a| l.seq > a))
            .filter(|l| level_of(l.level) <= min_level)
            .take(limit)
            .cloned()
            .collect()
    }
}

/// The daemon's buffer.
pub static RECENT: LazyLock<LogBuffer> = LazyLock::new(|| LogBuffer::new(CAPACITY));

/// A tracing layer that keeps every event it sees in [`RECENT`].
pub fn layer() -> BufferLayer {
    BufferLayer(&RECENT)
}

pub struct BufferLayer(&'static LogBuffer);

impl<S: Subscriber> Layer<S> for BufferLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        self.0.push(line(event));
    }
}

fn line(event: &Event<'_>) -> LogLine {
    let mut visitor = Fields::default();
    event.record(&mut visitor);
    let meta = event.metadata();
    LogLine {
        seq: 0,
        at: chrono::Utc::now(),
        level: level_name(*meta.level()),
        target: meta.target().to_owned(),
        message: visitor.message,
        fields: visitor.fields,
    }
}

#[derive(Default)]
struct Fields {
    message: String,
    fields: serde_json::Map<String, serde_json::Value>,
}

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.put(field, format!("{value:?}").into());
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.put(field, value.into());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.put(field, value.into());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.put(field, value.into());
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.put(field, value.into());
    }
}

impl Fields {
    fn put(&mut self, field: &Field, value: serde_json::Value) {
        if field.name() == "message" {
            self.message = match value {
                serde_json::Value::String(s) => s,
                other => other.to_string(),
            };
        } else {
            self.fields.insert(field.name().to_owned(), value);
        }
    }
}

fn level_name(level: Level) -> &'static str {
    match level {
        Level::ERROR => "error",
        Level::WARN => "warn",
        Level::INFO => "info",
        Level::DEBUG => "debug",
        Level::TRACE => "trace",
    }
}

fn level_of(name: &str) -> Level {
    parse_level(name).unwrap_or(Level::TRACE)
}

/// The level named `name`, ignoring case.
pub fn parse_level(name: &str) -> Option<Level> {
    match name.trim().to_ascii_lowercase().as_str() {
        "error" => Some(Level::ERROR),
        "warn" | "warning" => Some(Level::WARN),
        "info" => Some(Level::INFO),
        "debug" => Some(Level::DEBUG),
        "trace" => Some(Level::TRACE),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing_subscriber::layer::SubscriberExt;

    #[test]
    fn the_buffer_keeps_recent_lines_newest_first_by_level() {
        static BUFFER: LazyLock<LogBuffer> = LazyLock::new(|| LogBuffer::new(3));
        let subscriber = tracing_subscriber::registry().with(BufferLayer(&BUFFER));
        tracing::subscriber::with_default(subscriber, || {
            tracing::info!(camera = "door", "one");
            tracing::warn!("two");
            tracing::info!(count = 3, "three");
            tracing::error!("four");
        });
        let all = BUFFER.recent(Level::TRACE, None, 10);
        let messages: Vec<_> = all.iter().map(|l| l.message.as_str()).collect();
        assert_eq!(messages, ["four", "three", "two"]);
        assert_eq!(all[1].fields["count"], 3);
        assert_eq!(all[0].level, "error");

        let warnings = BUFFER.recent(Level::WARN, None, 10);
        assert_eq!(warnings.len(), 2);
        let newer = BUFFER.recent(Level::TRACE, Some(all[1].seq), 10);
        assert_eq!(newer.len(), 1);
        assert_eq!(BUFFER.recent(Level::TRACE, None, 1).len(), 1);
    }
}
