//! The trunk (spec trunk.md): `EventDispatch` and `BlackboardQueueCVED`,
//! and the [`Trunk`] trait every level and every branch implements.

use std::any::Any;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock, Weak};
use std::thread::JoinHandle;

use serde_json::Value;

use crate::cs::CsState;
use crate::event::{handoff, loggers, Blackboard, Event, Item, Level, Logger, Result};

/// Event ids are taken modulo this at the queue level (spec queue.md#event-ids).
pub const MAX_EVENT_ID: u32 = 30000;

/// The hooks of every trunk level (spec trunk.md), with the reference's
/// names. `ed` in an event's `dispatch` / `finish` is a `&dyn Trunk`.
///
/// Each level implements this trait. A hook a level does not define
/// falls through to the level it extends ([`base`](Self::base)), as
/// inheritance does in the reference. A **branch** is a struct holding a
/// level, implementing `Trunk` with `base` returning that level and
/// overriding only the hooks it needs; the level's own version of a hook
/// is `self.base().hook(...)` (the reference's `super()`). Build any
/// level or branch with [`bind`].
pub trait Trunk: Send + Sync + 'static {
    /// The level this one extends.
    fn base(&self) -> &dyn Trunk;

    /// For downcasting to a concrete level or branch.
    fn as_any(&self) -> &dyn Any;

    // -- EventDispatch ----------------------------------------------------

    /// The root level, which every level contains.
    fn core(&self) -> &EventDispatch {
        self.base().core()
    }

    /// Starts an event on its own thread; `dispatch_finish` follows.
    /// Refused (an error) while the dispatch switch is off.
    fn dispatch(&self, event: Box<dyn Event>, args: Vec<Value>) -> Result<()> {
        self.base().dispatch(event, args)
    }

    /// After an event's dispatch returns: `finish` unless dispatch failed;
    /// the event is released either way.
    fn dispatch_finish(&self, event: Box<dyn Event>, args: Vec<Value>, dispatched: bool) {
        self.base().dispatch_finish(event, args, dispatched)
    }

    fn reserve_event_id(&self) -> u32 {
        self.base().reserve_event_id()
    }

    fn release_event_id(&self, event_id: u32) {
        self.base().release_event_id(event_id)
    }

    // -- BlackboardQueueCVED ------------------------------------------------
    //
    // `idle`, `prior_cb`, `drain` and `post_cb` run with the queue locked
    // (the reference holds `<name>_mutex`); they get the queue itself.

    /// The queue level, if this dispatch has one.
    fn queue_level(&self) -> Option<&BlackboardQueueCVED> {
        self.base().queue_level()
    }

    /// True when there is no work, so `run` may wait.
    fn idle(&self, blackboard: &Blackboard, queue: &[Item]) -> bool {
        self.base().idle(blackboard, queue)
    }

    /// Before each drain; false closes the gate for this cycle.
    fn prior_cb(&self, blackboard: &Blackboard, queue: &mut Vec<Item>) -> bool {
        self.base().prior_cb(blackboard, queue)
    }

    /// Takes every queued item and passes each to `do_dispatch`.
    fn drain(&self, blackboard: &Blackboard, queue: &mut Vec<Item>) {
        self.base().drain(blackboard, queue)
    }

    /// Deserializes, constructs and dispatches one item; false if it failed.
    fn do_dispatch(&self, blackboard: &Blackboard, item: Item) -> bool {
        self.base().do_dispatch(blackboard, item)
    }

    /// After the drain, in the same cycle (only when the gate was open).
    fn post_cb(&self, blackboard: &Blackboard, queue: &mut Vec<Item>) {
        self.base().post_cb(blackboard, queue)
    }

    /// Once per cycle, after the drain, with the queue unlocked.
    fn after_drain(&self, blackboard: &Blackboard, gate_open: bool) {
        self.base().after_drain(blackboard, gate_open)
    }

    // -- CSBQCVED -------------------------------------------------------------

    /// The CS state (the reference's `blackboard["volatile"]`), if this dispatch has CS.
    fn cs_state(&self) -> Option<Arc<CsState>> {
        self.base().cs_state()
    }

    /// Releases waiting CSWaits without their pending items: all, or those on left `key`.
    fn clear_cs_waits(&self, blackboard: &Blackboard, key: Option<&str>) {
        self.base().clear_cs_waits(blackboard, key)
    }

    // -- SimClockCSBQCVED and the recording levels --------------------------

    /// Steps an engine's world before a completion fires (sim clock).
    fn step_world(&self, from: f64, to: f64) {
        self.base().step_world(from, to)
    }

    /// Whether an engine is attached: true for a branch whose `step_world`
    /// steps an engine. Settling the clock is refused when it is.
    fn engine_attached(&self) -> bool {
        self.base().engine_attached()
    }

    /// The clock: simulated seconds, or monotonic seconds on the wall
    /// clock; `None` for a clockless dispatch.
    fn now(&self) -> Option<f64> {
        self.base().now()
    }

    /// Cancels a scheduled or running event; false if there is none.
    fn cancel(&self, event_id: u32) -> bool {
        self.base().cancel(event_id)
    }

    /// Completions scheduled on the sim clock.
    fn scheduled_events(&self) -> usize {
        self.base().scheduled_events()
    }
}

/// Builds a level or a branch: wraps it in an `Arc` and points its hooks
/// at it (the reference's `self`), then registers it on its blackboard.
/// The reference's dynamic dispatch, made explicit: every hook the loop
/// calls is the outermost one.
pub fn bind<T: Trunk>(level: T) -> Arc<T> {
    let arc = Arc::new(level);
    let weak: Weak<dyn Trunk> = Arc::downgrade(&arc) as Weak<dyn Trunk>;
    let core = arc.core();
    assert!(core.this.set(weak).is_ok(), "a level can be bound once");
    core.blackboard.set(
        core.ed_id.clone(),
        DispatchRef(Arc::downgrade(&arc) as Weak<dyn Trunk>),
    );
    arc
}

/// How a dispatch registers itself on the blackboard, under `<ed_id>`
/// (`<name>_dispatch` at the queue level).
pub struct DispatchRef(Weak<dyn Trunk>);

impl DispatchRef {
    /// The dispatch, if it still exists.
    pub fn get(&self) -> Option<Arc<dyn Trunk>> {
        self.0.upgrade()
    }
}

/// Conveniences on every level, not overridable.
pub trait TrunkExt: Trunk {
    fn blackboard(&self) -> &Arc<Blackboard> {
        &self.core().blackboard
    }

    /// The dispatch switch (spec core.md#dispatch-switch).
    fn switch(&self) -> bool {
        self.core().switch.load(Ordering::SeqCst)
    }

    fn set_switch(&self, on: bool) {
        self.core().switch.store(on, Ordering::SeqCst);
    }

    /// Events dispatched whose finish has not returned.
    fn live_events(&self) -> usize {
        self.core().live.load(Ordering::SeqCst)
    }

    fn set_logger(&self, logger: Logger) {
        *self.core().logger.write().unwrap() = logger;
    }

    /// Appends items to `<name>_queue` under its lock and notifies `<name>_cv`.
    fn enqueue<I: IntoIterator<Item = Item>>(&self, items: I) {
        if let Some(q) = self.queue_level() {
            q.enqueue(items);
        }
    }

    /// Items queued and not yet drained.
    fn queue_len(&self) -> usize {
        self.queue_level()
            .map_or(0, |q| q.queue.lock().unwrap().len())
    }

    /// The drain loop (spec trunk.md#blackboardqueuecved): blocks until
    /// `<name>_hb` goes false. A thread's entry point, as in the reference.
    fn run(&self, blackboard: &Blackboard) {
        let this = self.core().this();
        let q = this
            .queue_level()
            .expect("run needs a BlackboardQueueCVED level");
        while q.hb.load(Ordering::SeqCst) {
            let gate_open = {
                let mut queue = q.queue.lock().unwrap();
                while q.hb.load(Ordering::SeqCst) && this.idle(blackboard, &queue) {
                    queue = q.cv.wait(queue).unwrap();
                }
                if this.idle(blackboard, &queue) {
                    break; // woken by the shutdown, with no work left
                }
                let gate_open = this.prior_cb(blackboard, &mut queue);
                if gate_open {
                    this.drain(blackboard, &mut queue);
                    this.post_cb(blackboard, &mut queue);
                }
                gate_open
            };
            this.after_drain(blackboard, gate_open);
        }
    }

    /// Runs [`run`](Self::run) on a new thread.
    fn start(&self) -> JoinHandle<()> {
        let this = self.core().this();
        std::thread::Builder::new()
            .name(format!("{}-run", self.core().ed_id))
            .spawn(move || {
                let bb = this.core().blackboard.clone();
                this.run(&bb)
            })
            .expect("spawn the run thread")
    }

    /// Sets `<name>_hb` false and wakes the loop, which returns once idle.
    fn stop(&self) {
        if let Some(q) = self.queue_level() {
            q.hb.store(false, Ordering::SeqCst);
            q.notify();
        }
    }
}

impl<T: Trunk + ?Sized> TrunkExt for T {}

/// Decrements the live count when an event's thread ends, however it ends.
pub(crate) struct LiveGuard<'a>(pub(crate) &'a AtomicUsize);

impl Drop for LiveGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

pub(crate) fn panic_message(p: &(dyn Any + Send)) -> String {
    p.downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| p.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "panic".to_string())
}

// ---------------------------------------------------------------------------
// EventDispatch

/// The root level (spec trunk.md#eventdispatch): dispatch and finish,
/// event ids, the dispatch switch. No queue.
pub struct EventDispatch {
    blackboard: Arc<Blackboard>,
    ed_id: String,
    switch: AtomicBool,
    pub(crate) live: AtomicUsize,
    ids: Mutex<(Vec<u32>, u32)>, // free ids, next new id
    this: OnceLock<Weak<dyn Trunk>>,
    logger: RwLock<Logger>,
}

impl EventDispatch {
    /// The reference's `EventDispatch(blackboard, ed_id)`.
    pub fn new(blackboard: Arc<Blackboard>, ed_id: &str) -> Self {
        EventDispatch {
            blackboard,
            ed_id: ed_id.to_string(),
            switch: AtomicBool::new(true),
            live: AtomicUsize::new(0),
            ids: Mutex::new((Vec::new(), 0)),
            this: OnceLock::new(),
            logger: RwLock::new(loggers::stderr()),
        }
    }

    /// The outermost level or branch this core belongs to.
    pub fn this(&self) -> Arc<dyn Trunk> {
        self.this
            .get()
            .and_then(Weak::upgrade)
            .expect("build levels with eventdispatch::bind")
    }

    pub fn ed_id(&self) -> &str {
        &self.ed_id
    }

    pub(crate) fn switch_on(&self) -> bool {
        self.switch.load(Ordering::SeqCst)
    }

    pub(crate) fn log(&self, level: Level, msg: &str) {
        let logger = self.logger.read().unwrap().clone();
        logger(level, &format!("{}: {msg}", self.ed_id));
    }

    /// Runs `f`; logs and returns `None` if it errs or panics.
    pub(crate) fn guard<T>(&self, what: &str, f: impl FnOnce() -> Result<T>) -> Option<T> {
        match catch_unwind(AssertUnwindSafe(f)) {
            Ok(Ok(v)) => Some(v),
            Ok(Err(e)) => {
                self.log(Level::Error, &format!("{what} failed: {e}"));
                None
            }
            Err(p) => {
                self.log(
                    Level::Error,
                    &format!("{what} panicked: {}", panic_message(p.as_ref())),
                );
                None
            }
        }
    }
}

impl Trunk for EventDispatch {
    fn base(&self) -> &dyn Trunk {
        self
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn core(&self) -> &EventDispatch {
        self
    }

    fn dispatch(&self, mut event: Box<dyn Event>, args: Vec<Value>) -> Result<()> {
        if !self.switch.load(Ordering::SeqCst) {
            return Err("dispatch switch is off".into());
        }
        let this = self.this();
        let id = event.get_id();
        self.live.fetch_add(1, Ordering::SeqCst);
        let spawned = std::thread::Builder::new()
            .name(format!("{}-{id}", self.ed_id))
            .spawn(move || {
                let core = this.core();
                let _live = LiveGuard(&core.live);
                handoff::at("dispatch");
                let what = format!("event {id} dispatch");
                let dispatched = core
                    .guard(&what, || event.dispatch(&*this, &args))
                    .is_some();
                handoff::at("finish");
                this.dispatch_finish(event, args, dispatched);
            });
        if let Err(e) = spawned {
            self.live.fetch_sub(1, Ordering::SeqCst);
            return Err(format!("could not start a thread: {e}").into());
        }
        Ok(())
    }

    fn dispatch_finish(&self, mut event: Box<dyn Event>, args: Vec<Value>, dispatched: bool) {
        let this = self.this();
        let id = event.get_id();
        if dispatched {
            self.guard(&format!("event {id} finish"), || {
                event.finish(&*this, &args)
            });
        }
        this.release_event_id(id);
    }

    /// Unique among live events; recycled.
    fn reserve_event_id(&self) -> u32 {
        let mut ids = self.ids.lock().unwrap();
        if let Some(id) = ids.0.pop() {
            return id;
        }
        ids.1 += 1;
        ids.1 - 1
    }

    fn release_event_id(&self, event_id: u32) {
        self.ids.lock().unwrap().0.push(event_id);
    }

    fn queue_level(&self) -> Option<&BlackboardQueueCVED> {
        None
    }

    fn idle(&self, _: &Blackboard, queue: &[Item]) -> bool {
        queue.is_empty()
    }

    fn prior_cb(&self, _: &Blackboard, _: &mut Vec<Item>) -> bool {
        true
    }

    fn drain(&self, _: &Blackboard, _: &mut Vec<Item>) {}

    fn do_dispatch(&self, _: &Blackboard, _: Item) -> bool {
        false
    }

    fn post_cb(&self, _: &Blackboard, _: &mut Vec<Item>) {}

    fn after_drain(&self, _: &Blackboard, _: bool) {}

    fn cs_state(&self) -> Option<Arc<CsState>> {
        None
    }

    fn clear_cs_waits(&self, _: &Blackboard, _: Option<&str>) {}

    fn step_world(&self, _: f64, _: f64) {}

    fn engine_attached(&self) -> bool {
        false
    }

    fn now(&self) -> Option<f64> {
        None
    }

    fn cancel(&self, _: u32) -> bool {
        false
    }

    fn scheduled_events(&self) -> usize {
        0
    }
}

// ---------------------------------------------------------------------------
// BlackboardQueueCVED

/// The queue level (spec trunk.md#blackboardqueuecved): the reference's
/// `BlackboardQueueCVED(blackboard, name)`. Keeps `<name>_queue` (the
/// items, behind their lock), `<name>_cv` and `<name>_hb` on the
/// blackboard, and registers itself as `<name>_dispatch`.
pub struct BlackboardQueueCVED {
    core: EventDispatch,
    name: String,
    pub(crate) queue: Arc<Mutex<Vec<Item>>>,
    pub(crate) cv: Arc<Condvar>,
    pub(crate) hb: Arc<AtomicBool>,
    event_id_max: AtomicU32,
}

impl BlackboardQueueCVED {
    pub fn new(blackboard: Arc<Blackboard>, name: &str) -> Self {
        let queue = blackboard.get_or_insert(&format!("{name}_queue"), || Mutex::new(Vec::new()));
        let cv = blackboard.get_or_insert(&format!("{name}_cv"), Condvar::new);
        let hb = blackboard.get_or_insert(&format!("{name}_hb"), || AtomicBool::new(true));
        BlackboardQueueCVED {
            core: EventDispatch::new(blackboard, &format!("{name}_dispatch")),
            name: name.to_string(),
            queue,
            cv,
            hb,
            event_id_max: AtomicU32::new(0),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn enqueue<I: IntoIterator<Item = Item>>(&self, items: I) {
        let mut q = self.queue.lock().unwrap();
        let before = q.len();
        q.extend(items);
        if q.len() != before {
            self.cv.notify_all();
        }
    }

    /// Wakes the loop to look at `idle` and the gate again.
    pub fn notify(&self) {
        let _q = self.queue.lock().unwrap();
        self.cv.notify_all();
    }
}

/// The queue level's `do_dispatch`, for any `this`: look the item's name
/// up on the blackboard, deserialize, construct, dispatch.
pub fn queue_do_dispatch(this: &dyn Trunk, blackboard: &Blackboard, item: &Item) -> Result<()> {
    let name = item
        .first()
        .ok_or("empty item")?
        .as_str()
        .ok_or("item name is not a string")?;
    let entry = blackboard
        .event_type(name)
        .ok_or_else(|| format!("no event type registered as \"{name}\""))?;
    let (event_id, args) = (entry.deserialize)(this, blackboard, &item[1..])?;
    let event = entry.make(name, event_id, this.core().blackboard.clone());
    this.dispatch(event, args)
}

impl Trunk for BlackboardQueueCVED {
    fn base(&self) -> &dyn Trunk {
        &self.core
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn queue_level(&self) -> Option<&BlackboardQueueCVED> {
        Some(self)
    }

    fn drain(&self, blackboard: &Blackboard, queue: &mut Vec<Item>) {
        let this = self.core.this();
        while !queue.is_empty() {
            for item in std::mem::take(queue) {
                this.do_dispatch(blackboard, item);
            }
        }
    }

    fn do_dispatch(&self, blackboard: &Blackboard, item: Item) -> bool {
        match queue_do_dispatch(&*self.core.this(), blackboard, &item) {
            Ok(()) => true,
            Err(e) => {
                self.core.log(
                    Level::Warn,
                    &format!("failed dispatch {}: {e}", Value::Array(item)),
                );
                false
            }
        }
    }

    /// Ids cycle modulo [`MAX_EVENT_ID`].
    fn reserve_event_id(&self) -> u32 {
        let mut cur = self.event_id_max.load(Ordering::SeqCst);
        loop {
            let next = (cur + 1) % MAX_EVENT_ID;
            match self.event_id_max.compare_exchange_weak(
                cur,
                next,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(id) => return id,
                Err(actual) => cur = actual,
            }
        }
    }

    fn release_event_id(&self, _: u32) {}
}
