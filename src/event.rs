//! Events, the blackboard, logging and the hand-off hook (spec core.md,
//! trunk.md#events, trunk.md#the-blackboard).

use std::any::Any;
use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::trunk::Trunk;

/// The spec version this crate implements (major.minor).
pub const SPEC_VERSION: &str = "0.3";

/// Errors returned by events, deserializers and dispatches.
pub type Error = Box<dyn std::error::Error + Send + Sync + 'static>;

/// `Result` with [`Error`].
pub type Result<T> = std::result::Result<T, Error>;

/// A queue item: `[name, arg1, ...]`, as decoded from JSON. Build one with [`item!`](crate::item).
pub type Item = Vec<Value>;

/// The notes a preempted recording event adds to its record.
pub type Notes = serde_json::Map<String, Value>;

/// An event (spec core.md#lifecycle, trunk.md#events).
///
/// `dispatch` does the work on the event's own thread; `finish` runs when
/// it returns, and is the only place that decides what is dispatched
/// next. `ed` is the dispatch running the event. An error (or panic) in
/// `dispatch` releases the event without `finish`; one in `finish` is
/// logged and the dispatch carries on.
///
/// On the sim clock `dispatch` only quotes: it returns `Some(duration)`
/// and keeps the arguments, and `finish` is the completion step. On any
/// other dispatch it returns `None`.
pub trait Event: Send + 'static {
    /// The id this dispatch knows the event by.
    fn get_id(&self) -> u32;

    fn dispatch(&mut self, ed: &dyn Trunk, args: &[Value]) -> Result<Option<f64>>;

    fn finish(&mut self, ed: &dyn Trunk, args: &[Value]) -> Result<()>;

    /// `Some(self)` for an event that also implements [`RecordingEvent`].
    fn as_recording(&mut self) -> Option<&mut dyn RecordingEvent> {
        None
    }

    /// The name the event's type is registered under (set by the dispatch).
    #[doc(hidden)]
    fn registry_name(&self) -> Option<&str> {
        None
    }
}

/// An event constructed from the blackboard, with the name it was registered under.
pub(crate) struct Named {
    pub(crate) name: String,
    pub(crate) inner: Box<dyn Event>,
}

impl Event for Named {
    fn get_id(&self) -> u32 {
        self.inner.get_id()
    }

    fn dispatch(&mut self, ed: &dyn Trunk, args: &[Value]) -> Result<Option<f64>> {
        self.inner.dispatch(ed, args)
    }

    fn finish(&mut self, ed: &dyn Trunk, args: &[Value]) -> Result<()> {
        self.inner.finish(ed, args)
    }

    fn as_recording(&mut self) -> Option<&mut dyn RecordingEvent> {
        self.inner.as_recording()
    }

    fn registry_name(&self) -> Option<&str> {
        Some(&self.name)
    }
}

/// An event type: how a queue item becomes an event. The reference's
/// constructor `(event_id, blackboard)` and static `deserialize`.
pub trait EventType: Event + Sized {
    /// The constructor.
    fn new(event_id: u32, blackboard: Arc<Blackboard>) -> Self;

    /// Turns an item's tokens into the constructor's event id and the
    /// dispatch arguments, or rejects the item. The default reserves an
    /// id and rejects an item with no arguments.
    fn deserialize(
        ed: &dyn Trunk,
        _blackboard: &Blackboard,
        tokens: &[Value],
    ) -> Result<(u32, Vec<Value>)> {
        if tokens.is_empty() {
            return Err("item has no arguments".into());
        }
        Ok((ed.reserve_event_id(), tokens.to_vec()))
    }
}

/// An event that opts in to recording (spec recording.md#recording-protocol).
///
/// Implement [`Event`] too: `dispatch` returns the quote (on the sim
/// clock), `finish` calls `run_outcome` (it is only reached on a dispatch
/// that does not record), and `as_recording` returns `Some(self)`.
/// A recording event type's `deserialize` accepts items with no
/// arguments: use [`recording_deserialize`].
pub trait RecordingEvent: Event {
    /// Produces and applies the outcome, and returns it.
    fn run_outcome(&mut self, ed: &dyn Trunk, args: &[Value]) -> Result<Value>;

    /// Called when the event is preempted; may change `wake` and return
    /// notes. Must not change world state.
    fn on_preempt(&mut self, _ed: &dyn Trunk) -> Option<Notes> {
        None
    }

    /// Whether this record requests the consumer's attention.
    fn wake(&self) -> bool {
        true
    }

    /// Set when the outcome took less than the quote (sim clock).
    fn actual_duration(&self) -> Option<f64> {
        None
    }

    /// The event's preempt flag (keep one `Arc<Preempt>` per event).
    fn preempt(&self) -> Arc<Preempt>;
}

/// The recording `deserialize`: any tokens, including none.
pub fn recording_deserialize(
    ed: &dyn Trunk,
    _bb: &Blackboard,
    tokens: &[Value],
) -> Result<(u32, Vec<Value>)> {
    Ok((ed.reserve_event_id(), tokens.to_vec()))
}

/// A preempt request for a running wall-clock recording event.
#[derive(Default)]
pub struct Preempt {
    requested: Mutex<bool>,
    cv: Condvar,
}

impl Preempt {
    pub(crate) fn request(&self) {
        *self.requested.lock().unwrap() = true;
        self.cv.notify_all();
    }

    /// True once the dispatch has asked the event to stop.
    pub fn preempt_requested(&self) -> bool {
        *self.requested.lock().unwrap()
    }

    /// Blocks until a preempt is requested (true) or the timeout passes (false).
    pub fn wait_preempt(&self, timeout: Option<Duration>) -> bool {
        let deadline = timeout.map(|t| Instant::now() + t);
        let mut r = self.requested.lock().unwrap();
        while !*r {
            match deadline {
                None => r = self.cv.wait(r).unwrap(),
                Some(d) => {
                    let now = Instant::now();
                    if now >= d {
                        return false;
                    }
                    r = self.cv.wait_timeout(r, d - now).unwrap().0;
                }
            }
        }
        true
    }
}

type Construct = fn(u32, Arc<Blackboard>) -> Box<dyn Event>;
type Deserialize = fn(&dyn Trunk, &Blackboard, &[Value]) -> Result<(u32, Vec<Value>)>;

/// A registered event type: its constructor and its `deserialize`. The
/// blackboard holds one under the event's name (it is the registry).
#[derive(Clone, Copy)]
pub struct EventTypeEntry {
    pub construct: Construct,
    pub deserialize: Deserialize,
}

fn construct<T: EventType>(id: u32, bb: Arc<Blackboard>) -> Box<dyn Event> {
    Box::new(T::new(id, bb))
}

impl EventTypeEntry {
    /// The entry for `T`.
    pub fn of<T: EventType>() -> Self {
        EventTypeEntry {
            construct: construct::<T>,
            deserialize: T::deserialize,
        }
    }

    /// Constructs the event, remembering the name it is registered under.
    pub(crate) fn make(
        &self,
        name: &str,
        event_id: u32,
        blackboard: Arc<Blackboard>,
    ) -> Box<dyn Event> {
        Box::new(Named {
            name: name.to_string(),
            inner: (self.construct)(event_id, blackboard),
        })
    }
}

/// The key/value store a dispatch and its events share (spec
/// trunk.md#the-blackboard). Values are any `Send + Sync` type, read back
/// as `Arc<T>`. Event types are registered on it by name.
#[derive(Default)]
pub struct Blackboard {
    map: RwLock<HashMap<String, Arc<dyn Any + Send + Sync>>>,
}

impl Blackboard {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// The value at `key`, if there is one of type `T`.
    pub fn get<T: Any + Send + Sync>(&self, key: &str) -> Option<Arc<T>> {
        let v = self.map.read().unwrap().get(key).cloned()?;
        v.downcast::<T>().ok()
    }

    pub fn set<T: Any + Send + Sync>(&self, key: impl Into<String>, value: T) {
        self.set_arc(key, Arc::new(value));
    }

    /// Stores a value that is already shared, so later `get`s return this same `Arc`.
    pub fn set_arc<T: Any + Send + Sync>(&self, key: impl Into<String>, value: Arc<T>) {
        self.map.write().unwrap().insert(key.into(), value);
    }

    /// The value at `key`, creating it with `make` if absent (one step).
    pub fn get_or_insert<T: Any + Send + Sync>(
        &self,
        key: &str,
        make: impl FnOnce() -> T,
    ) -> Arc<T> {
        let mut map = self.map.write().unwrap();
        if let Some(v) = map.get(key).cloned().and_then(|v| v.downcast::<T>().ok()) {
            return v;
        }
        let v = Arc::new(make());
        map.insert(key.to_string(), v.clone());
        v
    }

    pub fn contains(&self, key: &str) -> bool {
        self.map.read().unwrap().contains_key(key)
    }

    pub fn remove(&self, key: &str) -> bool {
        self.map.write().unwrap().remove(key).is_some()
    }

    /// Registers event type `T` under `name`.
    pub fn register<T: EventType>(&self, name: &str) {
        self.set(name, EventTypeEntry::of::<T>());
    }

    /// The event type registered under `name`.
    pub fn event_type(&self, name: &str) -> Option<EventTypeEntry> {
        self.get::<EventTypeEntry>(name).map(|e| *e)
    }
}

/// How serious a log message is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Level {
    Debug,
    Warn,
    Error,
}

/// Where a dispatch reports failures.
pub type Logger = Arc<dyn Fn(Level, &str) + Send + Sync>;

/// The provided loggers.
pub mod loggers {
    use super::*;

    /// Warnings and errors to stderr.
    pub fn stderr() -> Logger {
        Arc::new(|level, msg| {
            if level != Level::Debug {
                eprintln!("eventdispatch {level:?}: {msg}");
            }
        })
    }

    /// Logs nothing.
    pub fn discard() -> Logger {
        Arc::new(|_, _| {})
    }
}

/// The seam stress tests use: the hook is called wherever work moves
/// between threads (spec conformance/README.md#stress-mode). Random delays
/// there must never change an outcome. Unset in production.
pub mod handoff {
    use super::*;

    /// A hand-off hook, given the site's name.
    pub type Hook = Arc<dyn Fn(&str) + Send + Sync>;

    static HOOK: RwLock<Option<Hook>> = RwLock::new(None);

    /// Sets (or, with `None`, clears) the process-wide hook.
    pub fn set_hook(hook: Option<Hook>) {
        *HOOK.write().unwrap() = hook;
    }

    pub(crate) fn at(site: &str) {
        let hook = HOOK.read().unwrap().clone();
        if let Some(h) = hook {
            h(site);
        }
    }
}
