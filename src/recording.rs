//! The recording levels (spec trunk.md#the-recording-levels, recording.md):
//! `SimClockRecordingDispatch`, `WallClockRecordingDispatch`, and the
//! recordings field.

use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use serde_json::{json, Map, Value};

use crate::cs::CSBQCVED;
use crate::event::{handoff, Blackboard, Event, Level, Preempt, RecordingEvent, Result};
use crate::sim::SimClockCSBQCVED;
use crate::trunk::{LiveGuard, Trunk};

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

    /// Blocks until at least one record is buffered (or `timeout` passes),
    /// then returns everything buffered, in order, and removes it.
    pub fn take(&self, timeout: Option<Duration>) -> Vec<Value> {
        let deadline = timeout.map(|t| Instant::now() + t);
        let mut r = self.records.lock().unwrap();
        while r.is_empty() {
            match deadline {
                None => r = self.arrived.wait(r).unwrap(),
                Some(d) => {
                    let now = Instant::now();
                    if now >= d {
                        return Vec::new();
                    }
                    r = self.arrived.wait_timeout(r, d - now).unwrap().0;
                }
            }
        }
        std::mem::take(&mut *r)
    }

    /// Records buffered now (not yet taken).
    pub fn pending(&self) -> usize {
        self.records.lock().unwrap().len()
    }

    /// A copy of everything buffered; does not consume.
    pub fn snapshot(&self) -> Vec<Value> {
        self.records.lock().unwrap().clone()
    }
}

#[allow(clippy::too_many_arguments)]
fn write_record(
    log: &RecordingLog,
    event: &dyn RecordingEvent,
    name: &str,
    args: &[Value],
    started_at: f64,
    t: f64,
    outcome: Value,
    fields: Map<String, Value>,
) {
    let mut r = Map::new();
    r.insert("event_id".into(), json!(event.get_id()));
    r.insert("event".into(), json!(name));
    r.insert("args".into(), Value::Array(args.to_vec()));
    r.insert("started_at".into(), json!(started_at));
    r.insert("t".into(), json!(t));
    r.insert("wake".into(), json!(event.wake()));
    r.insert("outcome".into(), outcome);
    if let Some(a) = event.actual_duration() {
        r.insert("actual_duration".into(), json!(a));
    }
    r.extend(fields);
    log.append(Value::Object(r));
}

/// on_preempt's notes, then the elapsed (and progress) fields.
fn preempt_fields(
    ed: &dyn Trunk,
    event: &mut dyn RecordingEvent,
    elapsed: f64,
    duration: Option<f64>,
) -> Map<String, Value> {
    let mut f = Map::new();
    if let Some(notes) = event.on_preempt(ed) {
        if !notes.is_empty() {
            f.insert("notes".into(), Value::Object(notes));
        }
    }
    f.insert("elapsed".into(), json!(elapsed));
    if let Some(d) = duration.filter(|d| *d > 0.0) {
        f.insert("progress".into(), json!(elapsed / d));
    }
    f
}

fn recordings_of(blackboard: &Blackboard) -> Arc<RecordingLog> {
    blackboard.get_or_insert(RECORDINGS_KEY, RecordingLog::default)
}

// ---------------------------------------------------------------------------
// SimClockRecordingDispatch

/// Recording on the sim clock: the reference's
/// `SimClockRecordingDispatch(blackboard, name)`. A recording event's
/// `run_outcome` runs at completion time, and its record carries the quote.
pub struct SimClockRecordingDispatch {
    sim: SimClockCSBQCVED,
    log: Arc<RecordingLog>,
}

impl SimClockRecordingDispatch {
    pub fn new(blackboard: Arc<Blackboard>, name: &str) -> Self {
        let log = recordings_of(&blackboard);
        SimClockRecordingDispatch {
            sim: SimClockCSBQCVED::new(blackboard, name),
            log,
        }
    }

    /// The recordings field.
    pub fn recordings(&self) -> Arc<RecordingLog> {
        self.log.clone()
    }

    /// Settles the clock back to started_at + actual_duration (spec recording.md#settling).
    fn settle(&self, event: &dyn RecordingEvent, started_at: f64) {
        let Some(actual) = event.actual_duration() else {
            return;
        };
        let settled = started_at + actual;
        let now = self.sim.now().unwrap_or(0.0);
        if settled >= now {
            return; // at or beyond the quote: recorded, never settled
        }
        let this = self.core().this();
        if this.engine_attached() {
            self.core().log(
                Level::Error,
                &format!(
                    "cannot settle the clock for event {} back from {now} to {settled}: an engine is \
                     attached, and has already stepped to the quote",
                    event.get_id()
                ),
            );
            return;
        }
        if self
            .sim
            .next_completion()
            .is_some_and(|next| next < settled)
        {
            return;
        }
        self.sim.set_now(settled);
    }
}

impl Trunk for SimClockRecordingDispatch {
    fn base(&self) -> &dyn Trunk {
        &self.sim
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    /// A recording event's completion: run the outcome, write its record,
    /// settle the clock. Any other event finishes as at the sim level.
    fn dispatch_finish(&self, mut event: Box<dyn Event>, args: Vec<Value>, dispatched: bool) {
        let id = event.get_id();
        let name = event.registry_name().unwrap_or_default().to_string();
        if event.as_recording().is_none() {
            return self.sim.dispatch_finish(event, args, dispatched);
        }
        let this = self.core().this();
        let (started_at, duration) = self.sim.firing().unwrap_or((0.0, 0.0));
        let rec = event.as_recording().unwrap();
        let outcome = self.core().guard(&format!("event {id} run_outcome"), || {
            rec.run_outcome(&*this, &args)
        });
        if let Some(outcome) = outcome {
            let now = self.sim.now().unwrap_or(0.0);
            let mut f = Map::new();
            f.insert("duration".into(), json!(duration));
            write_record(&self.log, rec, &name, &args, started_at, now, outcome, f);
            self.settle(rec, started_at);
        } // a failed run_outcome writes no record; the event is released
        this.release_event_id(id);
    }

    /// A cancelled recording event's PREEMPTED record is written now.
    fn cancel(&self, event_id: u32) -> bool {
        let Some(mut s) = self.sim.take_scheduled(event_id) else {
            return false;
        };
        let name = s.event.registry_name().unwrap_or_default().to_string();
        if let Some(rec) = s.event.as_recording() {
            let this = self.core().this();
            let now = self.sim.now().unwrap_or(0.0);
            let mut f = preempt_fields(&*this, rec, now - s.started_at, Some(s.duration));
            f.insert("duration".into(), json!(s.duration));
            write_record(
                &self.log,
                rec,
                &name,
                &s.args,
                s.started_at,
                now,
                json!(PREEMPTED),
                f,
            );
        }
        true
    }
}

// ---------------------------------------------------------------------------
// WallClockRecordingDispatch

struct Active {
    preempt: Arc<Preempt>,
    cancelled: AtomicBool,
}

/// Recording on the wall clock: the reference's
/// `WallClockRecordingDispatch(blackboard, name)`. A recording event's
/// `run_outcome` runs on its own thread, and the record is written when it
/// returns; `now` is monotonic seconds.
pub struct WallClockRecordingDispatch {
    cs: CSBQCVED,
    log: Arc<RecordingLog>,
    epoch: Instant,
    active: Mutex<HashMap<u32, Arc<Active>>>,
}

impl WallClockRecordingDispatch {
    pub fn new(blackboard: Arc<Blackboard>, name: &str) -> Self {
        let log = recordings_of(&blackboard);
        WallClockRecordingDispatch {
            cs: CSBQCVED::new(blackboard, name),
            log,
            epoch: Instant::now(),
            active: Mutex::default(),
        }
    }

    /// The recordings field.
    pub fn recordings(&self) -> Arc<RecordingLog> {
        self.log.clone()
    }

    /// Recording events running now.
    pub fn running_recordings(&self) -> Vec<u32> {
        self.active.lock().unwrap().keys().copied().collect()
    }

    fn run_recording(
        this: Arc<dyn Trunk>,
        mut event: Box<dyn Event>,
        args: Vec<Value>,
        started_at: f64,
    ) {
        let core = this.core();
        let _live = LiveGuard(&core.live);
        handoff::at("dispatch");
        let id = event.get_id();
        let name = event.registry_name().unwrap_or_default().to_string();
        let rec = event.as_recording().expect("a recording event");
        let outcome = core.guard(&format!("event {id} run_outcome"), || {
            rec.run_outcome(&*this, &args)
        });
        handoff::at("finish");
        let wall = find_wall(&*this);
        let active = wall.and_then(|w| w.active.lock().unwrap().remove(&id));
        this.release_event_id(id);
        let (Some(wall), Some(outcome)) = (wall, outcome) else {
            return;
        };
        let t = wall.epoch.elapsed().as_secs_f64();
        if active.is_some_and(|a| a.cancelled.load(Ordering::SeqCst)) {
            let mut f = preempt_fields(&*this, rec, t - started_at, None);
            f.insert("partial_outcome".into(), outcome);
            write_record(
                &wall.log,
                rec,
                &name,
                &args,
                started_at,
                t,
                json!(PREEMPTED),
                f,
            );
        } else {
            write_record(
                &wall.log,
                rec,
                &name,
                &args,
                started_at,
                t,
                outcome,
                Map::new(),
            );
        }
    }
}

/// The wall-clock level under `this` (a branch, or the level itself).
fn find_wall(this: &dyn Trunk) -> Option<&WallClockRecordingDispatch> {
    let mut t: &dyn Trunk = this;
    loop {
        if let Some(w) = t.as_any().downcast_ref::<WallClockRecordingDispatch>() {
            return Some(w);
        }
        let b = t.base();
        if std::ptr::eq(
            b as *const dyn Trunk as *const (),
            t as *const dyn Trunk as *const (),
        ) {
            return None;
        }
        t = b;
    }
}

impl Trunk for WallClockRecordingDispatch {
    fn base(&self) -> &dyn Trunk {
        &self.cs
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    /// A recording event's outcome runs on its own thread; any other event
    /// dispatches as at the CS level.
    fn dispatch(&self, mut event: Box<dyn Event>, args: Vec<Value>) -> Result<()> {
        if event.as_recording().is_none() {
            return self.cs.dispatch(event, args);
        }
        if !self.core().switch_on() {
            return Err("dispatch switch is off".into());
        }
        let id = event.get_id();
        let rec = event.as_recording().unwrap();
        rec.dispatch(&*self.core().this(), &args).ok(); // keeps the arguments; the quote is ignored
        let preempt = rec.preempt();
        let started_at = self.epoch.elapsed().as_secs_f64();
        self.active.lock().unwrap().insert(
            id,
            Arc::new(Active {
                preempt,
                cancelled: AtomicBool::new(false),
            }),
        );
        let core = self.core();
        core.live.fetch_add(1, Ordering::SeqCst);
        let this = core.this();
        let spawned = std::thread::Builder::new()
            .name(format!("{}-{id}", core.ed_id()))
            .spawn(move || Self::run_recording(this, event, args, started_at));
        if let Err(e) = spawned {
            core.live.fetch_sub(1, Ordering::SeqCst);
            self.active.lock().unwrap().remove(&id);
            return Err(format!("could not start a thread: {e}").into());
        }
        Ok(())
    }

    fn now(&self) -> Option<f64> {
        Some(self.epoch.elapsed().as_secs_f64())
    }

    /// Asks a running recording event to stop; its PREEMPTED record is
    /// written when it returns.
    fn cancel(&self, event_id: u32) -> bool {
        let a = self.active.lock().unwrap().get(&event_id).cloned();
        let Some(a) = a else { return false };
        a.cancelled.store(true, Ordering::SeqCst);
        a.preempt.request();
        true
    }
}
