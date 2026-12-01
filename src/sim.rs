//! The sim level (spec trunk.md#simclockcsbqcved, sim.md): `SimClockCSBQCVED`.

use std::any::Any;
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::atomic::Ordering as AtOrd;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;

use crate::cs::{CsState, CSBQCVED};
use crate::event::{handoff, Blackboard, Event, Item, Level, Result};
use crate::trunk::{queue_do_dispatch, LiveGuard, Trunk, TrunkExt};

/// A scheduled completion.
pub struct Scheduled {
    pub event: Box<dyn Event>,
    pub args: Vec<Value>,
    pub started_at: f64,
    pub duration: f64,
    pub complete_at: f64,
    seq: u64,
}

struct HeapEntry {
    at: f64,
    seq: u64,
    id: u32,
}

impl PartialEq for HeapEntry {
    fn eq(&self, o: &Self) -> bool {
        self.cmp(o) == Ordering::Equal
    }
}
impl Eq for HeapEntry {}
impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for HeapEntry {
    // reversed: BinaryHeap is a max-heap; the soonest completion, then the first quote, wins
    fn cmp(&self, o: &Self) -> Ordering {
        o.at.total_cmp(&self.at).then(o.seq.cmp(&self.seq))
    }
}

#[derive(Default)]
struct SimState {
    now: f64,
    heap: BinaryHeap<HeapEntry>,
    scheduled: HashMap<u32, Scheduled>,
    seq: u64,
    outstanding: HashSet<String>, // accepted CSWaits not yet waiting (_cs_outstanding)
}

fn is_cs(item: &Item) -> bool {
    matches!(
        item.first().and_then(Value::as_str),
        Some("CSWait" | "CSRelease")
    )
}

/// The sim level: the reference's `SimClockCSBQCVED(blackboard, name)`.
/// Its clock, `now`, starts at 0 and moves only when an event completes;
/// `run` fires one completion per cycle, soonest first, ties in quote order.
pub struct SimClockCSBQCVED {
    cs: CSBQCVED,
    state: Arc<CsState>,
    sim: Mutex<SimState>,
    firing: Mutex<Option<(f64, f64)>>, // the completion being fired: (started_at, duration)
}

impl SimClockCSBQCVED {
    pub fn new(blackboard: Arc<Blackboard>, name: &str) -> Self {
        let cs = CSBQCVED::new(blackboard, name);
        let state = cs.cs_state().expect("CSBQCVED has CS");
        SimClockCSBQCVED {
            cs,
            state,
            sim: Mutex::new(SimState::default()),
            firing: Mutex::new(None),
        }
    }

    /// Fires the soonest scheduled completion; its event id, or `None`.
    pub fn advance_one(&self) -> Option<u32> {
        let this = self.core().this();
        let s = {
            let mut sim = self.sim.lock().unwrap();
            loop {
                let top = sim.heap.pop()?;
                // taking it is one step: a cancel from now on is a no-op
                if sim.scheduled.get(&top.id).is_some_and(|s| s.seq == top.seq) {
                    break sim.scheduled.remove(&top.id).unwrap();
                }
            }
        };
        let from = self.sim.lock().unwrap().now;
        this.step_world(from, s.complete_at);
        self.sim.lock().unwrap().now = s.complete_at;
        let id = s.event.get_id();
        let core = self.core();
        core.live.fetch_add(1, AtOrd::SeqCst);
        let _live = LiveGuard(&core.live);
        handoff::at("finish");
        *self.firing.lock().unwrap() = Some((s.started_at, s.duration));
        this.dispatch_finish(s.event, s.args, true);
        *self.firing.lock().unwrap() = None;
        Some(id)
    }

    /// Clock time until the next scheduled completion.
    pub fn time_to_next(&self) -> Option<f64> {
        let sim = self.sim.lock().unwrap();
        next_at(&sim).map(|at| at - sim.now)
    }

    /// The (started_at, duration) of the completion being fired.
    pub fn firing(&self) -> Option<(f64, f64)> {
        *self.firing.lock().unwrap()
    }

    /// Removes a scheduled completion (cancel's first step).
    pub fn take_scheduled(&self, event_id: u32) -> Option<Scheduled> {
        self.sim.lock().unwrap().scheduled.remove(&event_id)
    }

    /// The earliest live completion time.
    pub fn next_completion(&self) -> Option<f64> {
        next_at(&self.sim.lock().unwrap())
    }

    pub(crate) fn set_now(&self, t: f64) {
        self.sim.lock().unwrap().now = t;
    }

    fn schedule(&self, this: &dyn Trunk, blackboard: &Blackboard, item: &Item) -> Result<()> {
        let name = item
            .first()
            .ok_or("empty item")?
            .as_str()
            .ok_or("item name is not a string")?;
        let entry = blackboard
            .event_type(name)
            .ok_or_else(|| format!("no event type registered as \"{name}\""))?;
        let (event_id, args) = (entry.deserialize)(this, blackboard, &item[1..])?;
        let mut event = entry.make(name, event_id, this.core().blackboard().clone());
        if !this.core().switch_on() {
            return Err("dispatch switch is off".into());
        }
        // dispatch's return is the duration: it quotes and keeps the arguments
        let quote = this
            .core()
            .guard(&format!("event {event_id} dispatch (quote)"), || {
                event.dispatch(this, &args)
            })
            .ok_or("dispatch failed")?;
        let duration = match quote {
            Some(d) if d.is_finite() && d >= 0.0 => d,
            other => {
                return Err(format!(
                    "sim-time protocol: dispatch must return a duration >= 0, got {other:?}"
                )
                .into())
            }
        };
        let mut sim = self.sim.lock().unwrap();
        let seq = sim.seq;
        sim.seq += 1;
        let started_at = sim.now;
        sim.heap.push(HeapEntry {
            at: started_at + duration,
            seq,
            id: event_id,
        });
        sim.scheduled.insert(
            event_id,
            Scheduled {
                event,
                args,
                started_at,
                duration,
                complete_at: started_at + duration,
                seq,
            },
        );
        Ok(())
    }
}

fn next_at(sim: &SimState) -> Option<f64> {
    sim.scheduled
        .values()
        .map(|s| s.complete_at)
        .min_by(f64::total_cmp)
}

impl Trunk for SimClockCSBQCVED {
    fn base(&self) -> &dyn Trunk {
        &self.cs
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    /// Quotes the event and schedules its completion. The CS pair is
    /// dispatched threaded, as at the queue level.
    fn do_dispatch(&self, blackboard: &Blackboard, item: Item) -> bool {
        let this = self.core().this();
        let res = if is_cs(&item) {
            queue_do_dispatch(&*this, blackboard, &item)
        } else {
            self.schedule(&*this, blackboard, &item)
        };
        match res {
            Ok(()) => true,
            Err(e) => {
                self.core().log(
                    Level::Warn,
                    &format!("failed dispatch {}: {e}", Value::Array(item)),
                );
                false
            }
        }
    }

    /// The CS gate as a verdict: false while an accepted CSWait is not yet
    /// waiting; never blocks. Once open, CSReleases dispatch threaded.
    fn prior_cb(&self, blackboard: &Blackboard, queue: &mut Vec<Item>) -> bool {
        handoff::at("gate");
        let this = self.core().this();
        let ids = self.state.dispatch_cs_waits(&*this, blackboard, queue);
        let closed = {
            let mut sim = self.sim.lock().unwrap();
            sim.outstanding.extend(ids);
            let state = &self.state;
            sim.outstanding
                .retain(|id| state.outstanding(std::slice::from_ref(id)));
            !sim.outstanding.is_empty()
        };
        if closed {
            return false;
        }
        let (releases, rest): (Vec<Item>, Vec<Item>) = std::mem::take(queue)
            .into_iter()
            .partition(|it| it.first().and_then(Value::as_str) == Some("CSRelease"));
        *queue = rest;
        for r in releases {
            if let Err(e) = queue_do_dispatch(&*this, blackboard, &r) {
                self.core().log(
                    Level::Warn,
                    &format!("failed dispatch {}: {e}", Value::Array(r)),
                );
            }
        }
        true
    }

    /// Idle only when nothing is queued and nothing is scheduled.
    fn idle(&self, _: &Blackboard, queue: &[Item]) -> bool {
        queue.is_empty() && self.sim.lock().unwrap().scheduled.is_empty()
    }

    /// Fires one completion per cycle; gated with nothing scheduled, waits
    /// for a registration (the timeout backstops shutdown).
    fn after_drain(&self, _: &Blackboard, gate_open: bool) {
        if !self.sim.lock().unwrap().scheduled.is_empty() {
            self.advance_one();
        } else if !gate_open {
            self.state.wait_changed(Duration::from_millis(100));
        }
    }

    /// No world: the clock alone is the mechanism. Engine adapters override.
    fn step_world(&self, _: f64, _: f64) {}

    fn now(&self) -> Option<f64> {
        Some(self.sim.lock().unwrap().now)
    }

    fn cancel(&self, event_id: u32) -> bool {
        self.take_scheduled(event_id).is_some()
    }

    fn scheduled_events(&self) -> usize {
        self.sim.lock().unwrap().scheduled.len()
    }
}
