//! The dispatcher: queue (spec queue.md), sim clock (spec sim.md) and
//! recording (spec recording.md).

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering as AtOrd};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde_json::{json, Map, Value};

use crate::cs::{CSRelease, CSWait, CsState};
use crate::event::{
    deserializers, handoff, Blackboard, Deserializer, Env, Event, EventBox, Item, Level, Logger,
    Preempt, RecordingEvent, Registry, Result,
};
use crate::recording::{RecordingLog, PREEMPTED, RECORDINGS_KEY};
use crate::semaphore::CompositeSemaphore;

/// Event ids are taken modulo this (spec queue.md#event-ids).
pub const MAX_EVENT_ID: u32 = 30000;

/// Steps an engine's world from one clock time to the next (spec sim.md#world-stepping).
pub type StepWorld = Arc<dyn Fn(f64, f64) + Send + Sync>;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Kind {
    Queue,
    Sim,
    SimRecording,
    WallRecording,
}

/// Configures a [`Dispatcher`].
pub struct Builder {
    name: String,
    kind: Kind,
    cs: bool,
    blackboard: Option<Arc<Blackboard>>,
    logger: Option<Logger>,
    step_world: Option<StepWorld>,
}

impl Builder {
    /// Enables the composite semaphore: registers CSWait and CSRelease and runs the CS gate.
    pub fn cs(mut self) -> Self {
        self.cs = true;
        self
    }

    /// The sim clock (spec sim.md). Implies CS.
    pub fn sim(mut self) -> Self {
        self.kind = Kind::Sim;
        self
    }

    /// The sim clock with recording (spec recording.md). Implies CS.
    pub fn sim_recording(mut self) -> Self {
        self.kind = Kind::SimRecording;
        self
    }

    /// The wall clock with recording (spec recording.md#wall-clock). Implies CS.
    pub fn wall_recording(mut self) -> Self {
        self.kind = Kind::WallRecording;
        self
    }

    /// Shares a blackboard (a new one otherwise).
    pub fn blackboard(mut self, bb: Arc<Blackboard>) -> Self {
        self.blackboard = Some(bb);
        self
    }

    /// Where failures are reported (stderr otherwise).
    pub fn logger(mut self, logger: Logger) -> Self {
        self.logger = Some(logger);
        self
    }

    /// Attaches an engine to the sim clock: `f(from, to)` runs before each completion fires.
    pub fn step_world(mut self, f: impl Fn(f64, f64) + Send + Sync + 'static) -> Self {
        self.step_world = Some(Arc::new(f));
        self
    }

    pub fn build(self) -> Dispatcher {
        let cs = self.cs || self.kind != Kind::Queue;
        let recordings = matches!(self.kind, Kind::SimRecording | Kind::WallRecording);
        let blackboard = self.blackboard.unwrap_or_default();
        let recordings = recordings.then(|| {
            blackboard
                .get::<RecordingLog>(RECORDINGS_KEY)
                .unwrap_or_else(|| {
                    let log = Arc::new(RecordingLog::default());
                    blackboard.set_arc(RECORDINGS_KEY, log.clone());
                    log
                })
        });
        let d = Dispatcher {
            inner: Arc::new(Inner {
                name: self.name.clone(),
                kind: self.kind,
                blackboard,
                registry: Registry::default(),
                logger: self.logger.unwrap_or_else(crate::event::loggers::stderr),
                q: Mutex::new(QState {
                    items: Vec::new(),
                    running: false,
                }),
                wake: Condvar::new(),
                switch: AtomicBool::new(true),
                live: AtomicUsize::new(0),
                next_id: AtomicU32::new(0),
                cs: cs.then(|| Arc::new(CsState::default())),
                sim: Mutex::new(SimState::default()),
                step_world: self.step_world,
                recordings,
                epoch: Instant::now(),
                active: Mutex::new(HashMap::new()),
                handle: Mutex::new(None),
            }),
        };
        if cs {
            d.register_with("CSWait", deserializers::any_arguments, CSWait::default);
            d.register_with("CSRelease", deserializers::any_arguments, || CSRelease);
        }
        d.inner.blackboard.set(
            format!("{}_dispatch", self.name),
            DispatcherRef(Arc::downgrade(&d.inner)),
        );
        d
    }
}

/// How a dispatcher registers itself on its blackboard, under `<name>_dispatch`.
pub struct DispatcherRef(Weak<Inner>);

impl DispatcherRef {
    /// The dispatcher, if it still exists.
    pub fn get(&self) -> Option<Dispatcher> {
        self.0.upgrade().map(|inner| Dispatcher { inner })
    }
}

struct QState {
    items: Vec<Item>,
    running: bool,
}

struct Scheduled {
    event: EventBox,
    env: Env,
    args: Vec<Value>,
    started_at: f64,
    duration: f64,
    complete_at: f64,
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
    outstanding: HashSet<String>,
}

struct Active {
    preempt: Arc<Preempt>,
    cancelled: AtomicBool,
}

#[doc(hidden)]
pub struct Inner {
    name: String,
    kind: Kind,
    blackboard: Arc<Blackboard>,
    registry: Registry,
    logger: Logger,
    q: Mutex<QState>,
    wake: Condvar,
    switch: AtomicBool,
    live: AtomicUsize,
    next_id: AtomicU32,
    cs: Option<Arc<CsState>>,
    sim: Mutex<SimState>,
    step_world: Option<StepWorld>,
    recordings: Option<Arc<RecordingLog>>,
    epoch: Instant,
    active: Mutex<HashMap<u32, Arc<Active>>>,
    handle: Mutex<Option<JoinHandle<()>>>,
}

/// Dispatches events from its queue (spec queue.md), each on its own thread.
///
/// Cheap to clone: clones share one dispatcher. Call [`stop`](Self::stop)
/// when done; the drain thread holds a reference until then.
#[derive(Clone)]
pub struct Dispatcher {
    inner: Arc<Inner>,
}

/// Decrements the live count when an event's thread ends, however it ends.
struct LiveGuard<'a>(&'a AtomicUsize);

impl Drop for LiveGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, AtOrd::SeqCst);
    }
}

fn is_cs(name: &str) -> bool {
    name == "CSWait" || name == "CSRelease"
}

fn panic_message(p: &(dyn std::any::Any + Send)) -> String {
    p.downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| p.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "panic".to_string())
}

impl Dispatcher {
    /// A queue dispatcher. Use [`builder`](Self::builder) for CS, the sim clock or recording.
    pub fn new(name: impl Into<String>) -> Self {
        Self::builder(name).build()
    }

    pub fn builder(name: impl Into<String>) -> Builder {
        Builder {
            name: name.into(),
            kind: Kind::Queue,
            cs: false,
            blackboard: None,
            logger: None,
            step_world: None,
        }
    }

    pub fn name(&self) -> &str {
        &self.inner.name
    }

    pub fn blackboard(&self) -> &Blackboard {
        &self.inner.blackboard
    }

    /// Registers an event type under `name`, with the default deserializer.
    pub fn register<E, F>(&self, name: &str, factory: F)
    where
        E: Event + 'static,
        F: Fn() -> E + Send + Sync + 'static,
    {
        self.register_with(name, deserializers::default, factory);
    }

    /// Registers an event type with its own deserializer.
    pub fn register_with<E, F>(&self, name: &str, deserialize: Deserializer, factory: F)
    where
        E: Event + 'static,
        F: Fn() -> E + Send + Sync + 'static,
    {
        self.inner.registry.insert(
            name,
            deserialize,
            Arc::new(move || EventBox::Plain(Box::new(factory()))),
        );
    }

    /// Registers a recording event type; it accepts items with no arguments.
    pub fn register_recording<E, F>(&self, name: &str, factory: F)
    where
        E: RecordingEvent + 'static,
        F: Fn() -> E + Send + Sync + 'static,
    {
        self.inner.registry.insert(
            name,
            deserializers::any_arguments,
            Arc::new(move || EventBox::Recording(Box::new(factory()))),
        );
    }

    /// Appends items to the queue in one batch, and wakes the dispatcher.
    pub fn enqueue<I: IntoIterator<Item = Item>>(&self, items: I) {
        let mut q = self.inner.q.lock().unwrap();
        let before = q.items.len();
        q.items.extend(items);
        if q.items.len() != before {
            self.inner.wake.notify_all();
        }
    }

    /// Starts the drain thread (once).
    pub fn start(&self) {
        let mut h = self.inner.handle.lock().unwrap();
        if h.is_some() {
            return;
        }
        self.inner.q.lock().unwrap().running = true;
        let d = self.clone();
        let sim = matches!(self.inner.kind, Kind::Sim | Kind::SimRecording);
        *h = Some(
            std::thread::Builder::new()
                .name(format!("{}-drain", self.inner.name))
                .spawn(move || if sim { d.run_sim() } else { d.run_queue() })
                .expect("spawn the drain thread"),
        );
    }

    /// Stops after the current drain. Events already dispatched are not interrupted.
    pub fn stop(&self) {
        self.inner.q.lock().unwrap().running = false;
        self.inner.wake.notify_all();
    }

    /// Blocks until the drain thread has ended.
    pub fn join(&self) {
        let h = self.inner.handle.lock().unwrap().take();
        if let Some(h) = h {
            let _ = h.join();
        }
    }

    /// Whether the drain thread has ended (or never started).
    pub fn is_stopped(&self) -> bool {
        self.inner
            .handle
            .lock()
            .unwrap()
            .as_ref()
            .map_or(true, JoinHandle::is_finished)
    }

    /// The dispatch switch (spec core.md#dispatch-switch): while off, items are dropped.
    pub fn switch(&self) -> bool {
        self.inner.switch.load(AtOrd::SeqCst)
    }

    pub fn set_switch(&self, on: bool) {
        self.inner.switch.store(on, AtOrd::SeqCst);
    }

    /// Items queued and not yet taken by a drain.
    pub fn queue_len(&self) -> usize {
        self.inner.q.lock().unwrap().items.len()
    }

    /// Events dispatched whose finish (or completion) has not returned.
    pub fn live_events(&self) -> usize {
        self.inner.live.load(AtOrd::SeqCst)
    }

    /// Completions scheduled on the sim clock, not yet fired or cancelled.
    pub fn scheduled_events(&self) -> usize {
        self.inner.sim.lock().unwrap().scheduled.len()
    }

    /// Simulated seconds on the sim clock, monotonic seconds on the wall
    /// clock, `None` on a clockless queue dispatcher.
    pub fn now(&self) -> Option<f64> {
        match self.inner.kind {
            Kind::Queue => None,
            Kind::Sim | Kind::SimRecording => Some(self.inner.sim.lock().unwrap().now),
            Kind::WallRecording => Some(self.inner.epoch.elapsed().as_secs_f64()),
        }
    }

    /// Clock time until the next scheduled completion (sim clock).
    pub fn time_to_next(&self) -> Option<f64> {
        let sim = self.inner.sim.lock().unwrap();
        Self::next_at(&sim).map(|at| at - sim.now)
    }

    /// Whether an engine is attached (a `step_world` was given).
    pub fn engine_attached(&self) -> bool {
        self.inner.step_world.is_some()
    }

    /// The recordings field (recording dispatchers).
    pub fn recordings(&self) -> Option<Arc<RecordingLog>> {
        self.inner.recordings.clone()
    }

    /// Recording events running now (wall clock).
    pub fn running_recordings(&self) -> Vec<u32> {
        self.inner.active.lock().unwrap().keys().copied().collect()
    }

    /// Releases waiting CSWaits without their pending items (spec cs.md#clear):
    /// all, or those on left `key`.
    pub fn clear_cs_waits(&self, key: Option<&str>) {
        if let Some(cs) = &self.inner.cs {
            cs.clear(key);
        }
    }

    /// The composite semaphore registered for `left`, if any.
    pub fn semaphore(&self, left: &str) -> Option<Arc<CompositeSemaphore>> {
        self.inner.cs.as_ref()?.semaphore(left)
    }

    /// Cancels an event (spec sim.md#cancel, recording.md#preemption).
    ///
    /// On the sim clock it removes a scheduled completion (a recording
    /// event's PREEMPTED record is written now). On the wall clock it asks
    /// a running recording event to stop; its record is written when it
    /// returns. An id that is not scheduled or running does nothing.
    /// Returns whether it cancelled.
    pub fn cancel(&self, event_id: u32) -> bool {
        match self.inner.kind {
            Kind::Sim | Kind::SimRecording => {
                let s = self.inner.sim.lock().unwrap().scheduled.remove(&event_id);
                let Some(mut s) = s else { return false };
                if self.inner.kind == Kind::SimRecording {
                    if let EventBox::Recording(ev) = &mut s.event {
                        let now = self.now().unwrap_or(0.0);
                        let elapsed = now - s.started_at;
                        let mut f = preempt_fields(&s.env, ev.as_mut(), elapsed, Some(s.duration));
                        f.insert("duration".into(), json!(s.duration));
                        self.write_record(
                            &s.env,
                            ev.as_ref(),
                            &s.args,
                            s.started_at,
                            now,
                            json!(PREEMPTED),
                            f,
                        );
                    }
                }
                true
            }
            Kind::WallRecording => {
                let a = self.inner.active.lock().unwrap().get(&event_id).cloned();
                let Some(a) = a else { return false };
                a.cancelled.store(true, AtOrd::SeqCst);
                a.preempt.request();
                true
            }
            Kind::Queue => false,
        }
    }

    pub(crate) fn cs_state(&self) -> Option<Arc<CsState>> {
        self.inner.cs.clone()
    }

    pub(crate) fn wake(&self) {
        let _q = self.inner.q.lock().unwrap();
        self.inner.wake.notify_all();
    }

    pub(crate) fn warn(&self, msg: &str) {
        (self.inner.logger)(Level::Warn, &format!("{}: {msg}", self.inner.name));
    }

    fn error(&self, msg: &str) {
        (self.inner.logger)(Level::Error, &format!("{}: {msg}", self.inner.name));
    }

    // -- the queue drain ------------------------------------------------

    fn run_queue(&self) {
        loop {
            let batch = {
                let mut q = self.inner.q.lock().unwrap();
                loop {
                    if !q.running {
                        return;
                    }
                    if !q.items.is_empty() {
                        break;
                    }
                    q = self.inner.wake.wait(q).unwrap();
                }
                std::mem::take(&mut q.items)
            };
            let rest = match &self.inner.cs {
                Some(cs) => cs.gate(self, batch),
                None => batch,
            };
            for it in rest {
                self.dispatch_item(it);
            }
        }
    }

    /// Looks up, deserializes, constructs and dispatches one item; false
    /// (logged) if it fails (spec queue.md#failed-items).
    pub(crate) fn dispatch_item(&self, it: Item) -> bool {
        let res = self.prepare(&it).and_then(|(event, env, args)| {
            let sim = matches!(self.inner.kind, Kind::Sim | Kind::SimRecording);
            if sim && !is_cs(&env.name) {
                self.schedule(event, env, args)
            } else {
                self.start_event(event, env, args)
            }
        });
        match res {
            Ok(()) => true,
            Err(e) => {
                self.warn(&format!("item failed: {}: {e}", Value::Array(it)));
                false
            }
        }
    }

    fn prepare(&self, it: &Item) -> Result<(EventBox, Env, Vec<Value>)> {
        let name = it
            .first()
            .ok_or("empty item")?
            .as_str()
            .ok_or("item name is not a string")?;
        let (event, args) = self.inner.registry.create(name, &it[1..])?;
        let id = self.next_event_id();
        if !self.switch() {
            return Err("dispatch switch is off".into());
        }
        let env = Env {
            id,
            name: name.to_string(),
            dispatcher: self.clone(),
            preempt: None,
        };
        Ok((event, env, args))
    }

    /// Reserves the next event id, modulo MAX_EVENT_ID.
    fn next_event_id(&self) -> u32 {
        let next = &self.inner.next_id;
        let mut cur = next.load(AtOrd::SeqCst);
        loop {
            match next.compare_exchange_weak(
                cur,
                (cur + 1) % MAX_EVENT_ID,
                AtOrd::SeqCst,
                AtOrd::SeqCst,
            ) {
                Ok(id) => return id,
                Err(actual) => cur = actual,
            }
        }
    }

    fn spawn(&self, id: u32, f: impl FnOnce() + Send + 'static) -> Result<()> {
        std::thread::Builder::new()
            .name(format!("{}-{id}", self.inner.name))
            .spawn(f)
            .map(|_| ())
            .map_err(|e| format!("could not start a thread: {e}").into())
    }

    /// Runs an event on its own thread.
    fn start_event(&self, event: EventBox, mut env: Env, args: Vec<Value>) -> Result<()> {
        let id = env.id;
        self.inner.live.fetch_add(1, AtOrd::SeqCst);
        let d = self.clone();
        let res = match event {
            EventBox::Plain(ev) => self.spawn(id, move || d.run_plain(ev, env, args)),
            EventBox::Recording(ev) if self.inner.kind == Kind::WallRecording => {
                let started_at = self.now().unwrap_or(0.0);
                let active = Arc::new(Active {
                    preempt: Arc::default(),
                    cancelled: AtomicBool::new(false),
                });
                env.preempt = Some(active.preempt.clone());
                self.inner.active.lock().unwrap().insert(id, active.clone());
                self.spawn(id, move || {
                    d.run_wall_recording(ev, env, args, started_at, active)
                })
            }
            EventBox::Recording(ev) => self.spawn(id, move || d.run_unrecorded(ev, env, args)),
        };
        if res.is_err() {
            self.inner.live.fetch_sub(1, AtOrd::SeqCst);
            self.inner.active.lock().unwrap().remove(&id);
        }
        res
    }

    /// Runs `f`; logs and returns `None` if it errs or panics.
    fn guard<T>(&self, stage: &str, env: &Env, f: impl FnOnce() -> Result<T>) -> Option<T> {
        match catch_unwind(AssertUnwindSafe(f)) {
            Ok(Ok(v)) => Some(v),
            Ok(Err(e)) => {
                self.error(&format!("{}@{} {stage} failed: {e}", env.name, env.id));
                None
            }
            Err(p) => {
                self.error(&format!(
                    "{}@{} {stage} panicked: {}",
                    env.name,
                    env.id,
                    panic_message(p.as_ref())
                ));
                None
            }
        }
    }

    /// Dispatch, then finish unless dispatch failed; released either way.
    fn run_plain(self, mut ev: Box<dyn Event>, env: Env, args: Vec<Value>) {
        let _live = LiveGuard(&self.inner.live);
        handoff::at("dispatch");
        let dispatched = self
            .guard("dispatch", &env, || ev.dispatch(&env, &args))
            .is_some();
        handoff::at("finish");
        if dispatched {
            self.guard("finish", &env, || ev.finish(&env, &args));
        }
    }

    /// A recording event on a dispatcher that does not record: the outcome runs as its finish.
    fn run_unrecorded(self, mut ev: Box<dyn RecordingEvent>, env: Env, args: Vec<Value>) {
        let _live = LiveGuard(&self.inner.live);
        handoff::at("dispatch");
        handoff::at("finish");
        self.guard("run_outcome", &env, || ev.run_outcome(&env, &args));
    }

    // -- the sim driver ---------------------------------------------------

    fn next_at(sim: &SimState) -> Option<f64> {
        sim.scheduled
            .values()
            .map(|s| s.complete_at)
            .min_by(f64::total_cmp)
    }

    fn run_sim(&self) {
        loop {
            {
                let mut q = self.inner.q.lock().unwrap();
                loop {
                    if !q.running {
                        return;
                    }
                    if !q.items.is_empty() || !self.inner.sim.lock().unwrap().scheduled.is_empty() {
                        break;
                    }
                    q = self.inner.wake.wait(q).unwrap();
                }
            }
            let open = self.drain_cycle();
            if self.advance_one() {
                continue;
            }
            if !open {
                // a CSWait registering, an enqueue or a stop wakes this
                let q = self.inner.q.lock().unwrap();
                if q.running {
                    let _ = self
                        .inner
                        .wake
                        .wait_timeout(q, Duration::from_millis(50))
                        .unwrap();
                }
            }
        }
    }

    /// One drain, with the CS gate as a verdict (spec sim.md#cs): while an
    /// accepted CSWait is not yet waiting, the rest of the queue stays
    /// queued and the driver keeps firing completions.
    fn drain_cycle(&self) -> bool {
        handoff::at("gate");
        let cs = self.inner.cs.as_ref().expect("the sim clock has CS");
        let batch = std::mem::take(&mut self.inner.q.lock().unwrap().items);
        let (expected, rest) = cs.dispatch_waits(self, batch);
        let closed = {
            let mut sim = self.inner.sim.lock().unwrap();
            sim.outstanding.extend(expected);
            sim.outstanding
                .retain(|id| cs.outstanding(std::slice::from_ref(id)));
            !sim.outstanding.is_empty()
        };
        if closed {
            let mut q = self.inner.q.lock().unwrap();
            let newer = std::mem::replace(&mut q.items, rest);
            q.items.extend(newer);
            return false;
        }
        let (cs_items, others): (Vec<Item>, Vec<Item>) = rest
            .into_iter()
            .partition(|it| it.first().and_then(Value::as_str).is_some_and(is_cs));
        // releases complete by condition, not duration: never quoted
        for it in cs_items.into_iter().chain(others) {
            self.dispatch_item(it);
        }
        true
    }

    /// Quotes an event and schedules its completion.
    fn schedule(&self, mut event: EventBox, env: Env, args: Vec<Value>) -> Result<()> {
        let quote = catch_unwind(AssertUnwindSafe(|| match &mut event {
            EventBox::Plain(ev) => ev.quote(&env, &args),
            EventBox::Recording(ev) => ev.quote(&env, &args),
        }))
        .map_err(|p| format!("quote panicked: {}", panic_message(p.as_ref())))??;
        if !quote.is_finite() || quote < 0.0 {
            return Err(format!("a quote must be a number >= 0, got {quote}").into());
        }
        let mut sim = self.inner.sim.lock().unwrap();
        let seq = sim.seq;
        sim.seq += 1;
        let started_at = sim.now;
        let id = env.id;
        let s = Scheduled {
            event,
            env,
            args,
            started_at,
            duration: quote,
            complete_at: started_at + quote,
            seq,
        };
        sim.heap.push(HeapEntry {
            at: s.complete_at,
            seq,
            id,
        });
        sim.scheduled.insert(id, s);
        Ok(())
    }

    /// Fires the soonest scheduled completion; false if there is none.
    fn advance_one(&self) -> bool {
        let s = {
            let mut sim = self.inner.sim.lock().unwrap();
            loop {
                let Some(top) = sim.heap.pop() else {
                    return false;
                };
                // taking it is one step: a cancel from now on is a no-op
                if sim.scheduled.get(&top.id).is_some_and(|s| s.seq == top.seq) {
                    break sim.scheduled.remove(&top.id).unwrap();
                }
            }
        };
        if let Some(step) = &self.inner.step_world {
            let from = self.inner.sim.lock().unwrap().now;
            step(from, s.complete_at);
        }
        self.inner.sim.lock().unwrap().now = s.complete_at;
        self.inner.live.fetch_add(1, AtOrd::SeqCst);
        let _live = LiveGuard(&self.inner.live);
        handoff::at("finish");
        self.complete(s);
        true
    }

    /// The completion step: finish, or a recording event's outcome and record.
    fn complete(&self, s: Scheduled) {
        let Scheduled {
            event,
            env,
            args,
            started_at,
            duration,
            ..
        } = s;
        match event {
            EventBox::Plain(mut ev) => {
                self.guard("finish", &env, || ev.finish(&env, &args));
            }
            EventBox::Recording(mut ev) => {
                let outcome = self.guard("run_outcome", &env, || ev.run_outcome(&env, &args));
                let Some(outcome) = outcome else { return }; // no record; the event is released
                if self.inner.kind != Kind::SimRecording {
                    return;
                }
                let now = self.now().unwrap_or(0.0);
                let mut f = Map::new();
                f.insert("duration".into(), json!(duration));
                self.write_record(&env, ev.as_ref(), &args, started_at, now, outcome, f);
                self.settle(&env, ev.as_ref(), started_at);
            }
        }
    }

    /// Settles the clock back to started_at + actual_duration (spec recording.md#settling).
    fn settle(&self, env: &Env, ev: &dyn RecordingEvent, started_at: f64) {
        let Some(actual) = ev.actual_duration() else {
            return;
        };
        let settled = started_at + actual;
        let mut sim = self.inner.sim.lock().unwrap();
        if settled >= sim.now {
            return; // at or beyond the quote: recorded, never settled
        }
        if self.inner.step_world.is_some() {
            let now = sim.now;
            drop(sim);
            self.error(&format!(
                "cannot settle the clock for {}@{} back from {now} to {settled}: an engine is attached, \
                 and has already stepped to the quote",
                env.name, env.id
            ));
            return;
        }
        if Self::next_at(&sim).is_some_and(|next| next < settled) {
            return;
        }
        sim.now = settled;
    }

    // -- recording ------------------------------------------------------------

    #[allow(clippy::too_many_arguments)]
    fn write_record(
        &self,
        env: &Env,
        ev: &dyn RecordingEvent,
        args: &[Value],
        started_at: f64,
        t: f64,
        outcome: Value,
        fields: Map<String, Value>,
    ) {
        let Some(log) = &self.inner.recordings else {
            return;
        };
        let mut r = Map::new();
        r.insert("event_id".into(), json!(env.id));
        r.insert("event".into(), json!(env.name));
        r.insert("args".into(), Value::Array(args.to_vec()));
        r.insert("started_at".into(), json!(started_at));
        r.insert("t".into(), json!(t));
        r.insert("wake".into(), json!(ev.wake()));
        r.insert("outcome".into(), outcome);
        if let Some(a) = ev.actual_duration() {
            r.insert("actual_duration".into(), json!(a));
        }
        r.extend(fields);
        log.append(Value::Object(r));
    }

    /// A recording event on the wall clock: its outcome runs on its own
    /// thread, and the record is written when it returns.
    fn run_wall_recording(
        self,
        mut ev: Box<dyn RecordingEvent>,
        env: Env,
        args: Vec<Value>,
        started_at: f64,
        active: Arc<Active>,
    ) {
        let _live = LiveGuard(&self.inner.live);
        handoff::at("dispatch");
        let outcome = self.guard("run_outcome", &env, || ev.run_outcome(&env, &args));
        handoff::at("finish");
        self.inner.active.lock().unwrap().remove(&env.id);
        let Some(outcome) = outcome else { return };
        let t = self.now().unwrap_or(0.0);
        if active.cancelled.load(AtOrd::SeqCst) {
            let mut f = preempt_fields(&env, ev.as_mut(), t - started_at, None);
            f.insert("partial_outcome".into(), outcome);
            self.write_record(&env, ev.as_ref(), &args, started_at, t, json!(PREEMPTED), f);
        } else {
            self.write_record(&env, ev.as_ref(), &args, started_at, t, outcome, Map::new());
        }
    }
}

/// on_preempt's notes, then the elapsed (and progress) fields.
fn preempt_fields(
    env: &Env,
    ev: &mut dyn RecordingEvent,
    elapsed: f64,
    duration: Option<f64>,
) -> Map<String, Value> {
    let mut f = Map::new();
    if let Some(notes) = ev.on_preempt(env) {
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
