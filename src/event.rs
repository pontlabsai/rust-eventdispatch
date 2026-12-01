//! Core types: items, events, the registry, the blackboard, logging and
//! the hand-off hook.

use std::any::Any;
use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::dispatcher::Dispatcher;

/// The spec version this crate implements (major.minor).
pub const SPEC_VERSION: &str = "0.3";

/// Errors returned by events and deserializers.
pub type Error = Box<dyn std::error::Error + Send + Sync + 'static>;

/// `Result` with [`Error`].
pub type Result<T> = std::result::Result<T, Error>;

/// A queue item: `[name, arg1, ...]`, as decoded from JSON. Build one with [`item!`](crate::item).
pub type Item = Vec<Value>;

/// The notes a preempted recording event adds to its record.
pub type Notes = serde_json::Map<String, Value>;

/// An event (spec core.md#lifecycle).
///
/// `dispatch` does the work on the event's own thread; `finish` runs when
/// it returns, and is the only place that decides what is dispatched next.
/// An error (or panic) in `dispatch` releases the event without `finish`;
/// one in `finish` is logged and the dispatcher carries on.
pub trait Event: Send {
    /// Does the work.
    fn dispatch(&mut self, env: &Env, args: &[Value]) -> Result<()>;

    /// Runs after `dispatch` returns; enqueues what comes next.
    fn finish(&mut self, env: &Env, args: &[Value]) -> Result<()>;

    /// On the sim clock, called instead of `dispatch`: keeps the arguments
    /// and returns the event's duration, a number `>= 0`. `finish` then runs
    /// at completion time. Events that never run on the sim clock leave this
    /// as it is.
    fn quote(&mut self, _env: &Env, _args: &[Value]) -> Result<f64> {
        Err("this event has no quote, so it cannot run on the sim clock".into())
    }
}

/// An event that opts in to recording (spec recording.md#recording-protocol).
///
/// On a recording dispatcher, `run_outcome` does the work and its result is
/// written as a record. On any other dispatcher it simply runs in place of
/// `finish`. Register with [`Dispatcher::register_recording`], which accepts
/// items with no arguments.
pub trait RecordingEvent: Send {
    /// On the sim clock: keeps the arguments, returns the quote. Ignored on the wall clock.
    fn quote(&mut self, _env: &Env, _args: &[Value]) -> Result<f64> {
        Err("this recording event has no quote, so it cannot run on the sim clock".into())
    }

    /// Produces and applies the outcome, and returns it.
    fn run_outcome(&mut self, env: &Env, args: &[Value]) -> Result<Value>;

    /// Whether this record requests the consumer's attention.
    fn wake(&self) -> bool {
        true
    }

    /// Set when the outcome took less than the quote (sim clock).
    fn actual_duration(&self) -> Option<f64> {
        None
    }

    /// Called when the event is preempted; may change `wake` and return
    /// notes. Must not change world state.
    fn on_preempt(&mut self, _env: &Env) -> Option<Notes> {
        None
    }
}

pub(crate) enum EventBox {
    Plain(Box<dyn Event>),
    Recording(Box<dyn RecordingEvent>),
}

/// A preempt request for a running wall-clock recording event.
#[derive(Default)]
pub(crate) struct Preempt {
    requested: Mutex<bool>,
    cv: Condvar,
}

impl Preempt {
    pub(crate) fn request(&self) {
        *self.requested.lock().unwrap() = true;
        self.cv.notify_all();
    }

    fn requested(&self) -> bool {
        *self.requested.lock().unwrap()
    }

    fn wait(&self, timeout: Option<Duration>) -> bool {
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

/// What an event sees: its id, its registry name and its dispatcher.
pub struct Env {
    pub(crate) id: u32,
    pub(crate) name: String,
    pub(crate) dispatcher: Dispatcher,
    pub(crate) preempt: Option<Arc<Preempt>>,
}

impl Env {
    /// The event id (spec queue.md#event-ids).
    pub fn id(&self) -> u32 {
        self.id
    }

    /// The name the event was registered under.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The dispatcher running this event.
    pub fn dispatcher(&self) -> &Dispatcher {
        &self.dispatcher
    }

    /// The dispatcher's blackboard.
    pub fn blackboard(&self) -> &Blackboard {
        self.dispatcher.blackboard()
    }

    /// Appends items to the dispatcher's queue in one batch.
    pub fn enqueue<I: IntoIterator<Item = Item>>(&self, items: I) {
        self.dispatcher.enqueue(items);
    }

    /// The dispatcher's clock: simulated seconds on the sim clock, monotonic
    /// seconds on the wall clock; `None` on a clockless queue dispatcher.
    pub fn now(&self) -> Option<f64> {
        self.dispatcher.now()
    }

    /// Whether the dispatcher has asked this (wall-clock recording) event to stop.
    pub fn preempt_requested(&self) -> bool {
        self.preempt.as_ref().is_some_and(|p| p.requested())
    }

    /// Blocks until a preempt is requested (true) or the timeout passes
    /// (false). Without a preempt channel (any event but a wall-clock
    /// recording event) it returns false at once.
    pub fn wait_preempt(&self, timeout: Option<Duration>) -> bool {
        match &self.preempt {
            Some(p) => p.wait(timeout),
            None => false,
        }
    }
}

/// Turns an item's arguments into dispatch arguments, or rejects the item.
pub type Deserializer = fn(&[Value]) -> Result<Vec<Value>>;

/// The provided deserializers.
pub mod deserializers {
    use super::*;

    /// The default (spec queue.md#deserialize): arguments unchanged; rejects an item with none.
    pub fn default(args: &[Value]) -> Result<Vec<Value>> {
        if args.is_empty() {
            return Err("item has no arguments".into());
        }
        Ok(args.to_vec())
    }

    /// Accepts any arguments, including none.
    pub fn any_arguments(args: &[Value]) -> Result<Vec<Value>> {
        Ok(args.to_vec())
    }
}

type Factory = Arc<dyn Fn() -> EventBox + Send + Sync>;

struct Entry {
    deserialize: Deserializer,
    factory: Factory,
}

/// Maps names to event factories.
#[derive(Default)]
pub struct Registry {
    map: RwLock<HashMap<String, Entry>>,
}

impl Registry {
    pub(crate) fn insert(&self, name: &str, deserialize: Deserializer, factory: Factory) {
        self.map.write().unwrap().insert(
            name.to_string(),
            Entry {
                deserialize,
                factory,
            },
        );
    }

    /// Whether `name` is registered.
    pub fn contains(&self, name: &str) -> bool {
        self.map.read().unwrap().contains_key(name)
    }

    /// Deserializes (rejecting before constructing), then constructs.
    pub(crate) fn create(&self, name: &str, args: &[Value]) -> Result<(EventBox, Vec<Value>)> {
        let (deserialize, factory) = {
            let map = self.map.read().unwrap();
            let e = map
                .get(name)
                .ok_or_else(|| format!("no event registered as \"{name}\""))?;
            (e.deserialize, e.factory.clone())
        };
        let args = deserialize(args)?;
        Ok((factory(), args))
    }
}

/// The key/value store shared by events and dispatchers (spec core.md#blackboard).
/// Values are any `Send + Sync` type, read back as `Arc<T>`.
#[derive(Default)]
pub struct Blackboard {
    map: Mutex<HashMap<String, Arc<dyn Any + Send + Sync>>>,
}

impl Blackboard {
    pub fn new() -> Self {
        Self::default()
    }

    /// The value at `key`, if there is one of type `T`.
    pub fn get<T: Any + Send + Sync>(&self, key: &str) -> Option<Arc<T>> {
        let v = self.map.lock().unwrap().get(key).cloned()?;
        v.downcast::<T>().ok()
    }

    pub fn set<T: Any + Send + Sync>(&self, key: impl Into<String>, value: T) {
        self.map.lock().unwrap().insert(key.into(), Arc::new(value));
    }

    /// Stores a value that is already shared, so later `get`s return this same `Arc`.
    pub fn set_arc<T: Any + Send + Sync>(&self, key: impl Into<String>, value: Arc<T>) {
        self.map.lock().unwrap().insert(key.into(), value);
    }

    pub fn contains(&self, key: &str) -> bool {
        self.map.lock().unwrap().contains_key(key)
    }

    pub fn remove(&self, key: &str) -> bool {
        self.map.lock().unwrap().remove(key).is_some()
    }

    /// Replaces the value with `f(old)` in one step, and returns it.
    pub fn update<T, F>(&self, key: &str, f: F) -> T
    where
        T: Any + Send + Sync + Clone,
        F: FnOnce(Option<&T>) -> T,
    {
        let mut map = self.map.lock().unwrap();
        let old = map.get(key).and_then(|v| v.downcast_ref::<T>());
        let new = f(old);
        map.insert(key.to_string(), Arc::new(new.clone()));
        new
    }
}

/// How serious a log message is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Level {
    Debug,
    Warn,
    Error,
}

/// Where a dispatcher reports failures.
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
