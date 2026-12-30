//! Captures `tracing` events on the current thread, for tests that assert on a
//! log line.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;

use parking_lot::Mutex;
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, SubscriberExt};

/// One event's fields by name, its message under `message`.
pub(crate) type Fields = BTreeMap<String, String>;

#[derive(Clone, Default)]
pub(crate) struct EventCapture {
    events: Arc<Mutex<Vec<(tracing::Level, Fields)>>>,
}

impl EventCapture {
    /// A capture installed as this thread's default subscriber until the guard
    /// is dropped. A process-wide default goes in first: with thread-local
    /// subscribers alone, one that another test drops can leave a callsite
    /// disabled for this thread.
    pub(crate) fn install() -> (Self, tracing::subscriber::DefaultGuard) {
        static GLOBAL: std::sync::Once = std::sync::Once::new();
        GLOBAL.call_once(|| {
            let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
        });
        let capture = Self::default();
        let guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
        (capture, guard)
    }

    /// The fields of every event at `level` with `message`, in order.
    pub(crate) fn events(&self, level: tracing::Level, message: &str) -> Vec<Fields> {
        self.events
            .lock()
            .iter()
            .filter(|(at, fields)| {
                *at == level && fields.get("message").is_some_and(|m| m == message)
            })
            .map(|(_, fields)| fields.clone())
            .collect()
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for EventCapture {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let mut visitor = FieldVisitor::default();
        event.record(&mut visitor);
        self.events
            .lock()
            .push((*event.metadata().level(), visitor.0));
    }
}

#[derive(Default)]
struct FieldVisitor(Fields);

impl Visit for FieldVisitor {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }
}
