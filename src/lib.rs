#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]

mod cs;
mod event;
mod recording;
mod semaphore;
mod sim;
mod trunk;

pub use cs::{parse_lefts, CSRelease, CSWait, CsState, CLEARED_STATUS, CSBQCVED, VOLATILE_KEY};
pub use event::{
    handoff, loggers, recording_deserialize, Blackboard, Error, Event, EventType, EventTypeEntry,
    Item, Level, Logger, Notes, Preempt, RecordingEvent, Result, SPEC_VERSION,
};
pub use recording::{
    RecordingLog, SimClockRecordingDispatch, WallClockRecordingDispatch, PREEMPTED, RECORDINGS_KEY,
};
pub use semaphore::{CompositeSemaphore, RightWaitingError, ROLLOVER};
pub use sim::{Scheduled, SimClockCSBQCVED};
pub use trunk::{
    bind, queue_do_dispatch, BlackboardQueueCVED, DispatchRef, EventDispatch, Trunk, TrunkExt,
    MAX_EVENT_ID,
};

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
