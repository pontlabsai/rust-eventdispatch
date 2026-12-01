#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

mod cs;
mod dispatcher;
mod event;
mod recording;
mod semaphore;

pub use cs::{parse_lefts, CLEARED_STATUS};
pub use dispatcher::{Builder, Dispatcher, DispatcherRef, StepWorld, MAX_EVENT_ID};
pub use event::{
    deserializers, handoff, loggers, Blackboard, Deserializer, Env, Error, Event, Item, Level,
    Logger, Notes, RecordingEvent, Registry, Result, SPEC_VERSION,
};
pub use recording::{RecordingLog, PREEMPTED, RECORDINGS_KEY};
pub use semaphore::{CompositeSemaphore, RightWaitingError, ROLLOVER};

/// Re-exported so items can be built without a direct dependency.
pub use serde_json;
pub use serde_json::Value;

/// Builds an [`Item`]: `item!("Name", arg1, arg2, ...)`. Each argument is
/// anything `serde_json::json!` accepts, including another item.
#[macro_export]
macro_rules! item {
    ($name:expr $(, $arg:expr)* $(,)?) => {
        vec![$crate::serde_json::json!($name) $(, $crate::serde_json::json!($arg))*]
    };
}
