//! The recordings field (spec recording.md#the-recordings-field).

use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use serde_json::Value;

/// The blackboard key of the recordings field (spec recording.md#blackboard-keys).
pub const RECORDINGS_KEY: &str = "recordings";

/// The outcome of a preempted event's record.
pub const PREEMPTED: &str = "PREEMPTED";

/// A buffer of records (JSON objects, spec schemas/record.schema.json)
/// with exactly one consumer.
#[derive(Default)]
pub struct RecordingLog {
    records: Mutex<Vec<Value>>,
    arrived: Condvar,
}

impl RecordingLog {
    pub(crate) fn append(&self, record: Value) {
        self.records.lock().unwrap().push(record);
        self.arrived.notify_all();
    }

    /// Blocks until at least one record is buffered, then returns
    /// everything buffered, in order, and removes it.
    pub fn take(&self) -> Vec<Value> {
        let mut r = self.records.lock().unwrap();
        while r.is_empty() {
            r = self.arrived.wait(r).unwrap();
        }
        std::mem::take(&mut *r)
    }

    /// Like [`take`](Self::take), but returns an empty list after `timeout`.
    pub fn take_timeout(&self, timeout: Duration) -> Vec<Value> {
        let deadline = Instant::now() + timeout;
        let mut r = self.records.lock().unwrap();
        while r.is_empty() {
            let now = Instant::now();
            if now >= deadline {
                return Vec::new();
            }
            r = self.arrived.wait_timeout(r, deadline - now).unwrap().0;
        }
        std::mem::take(&mut *r)
    }

    /// Records buffered now (not yet taken).
    pub fn pending(&self) -> usize {
        self.records.lock().unwrap().len()
    }

    /// A copy of everything buffered; does not consume. For tests and diagnostics.
    pub fn snapshot(&self) -> Vec<Value> {
        self.records.lock().unwrap().clone()
    }
}
