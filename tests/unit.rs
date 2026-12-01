//! Unit tests. The hand-off hook is process-wide, so every test holds SERIAL.

use std::any::Any;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{sleep, JoinHandle};
use std::time::{Duration, Instant};

use eventdispatch::{
    bind, handoff, item, loggers, recording_deserialize, Blackboard, BlackboardQueueCVED,
    CompositeSemaphore, DispatchRef, Event, EventDispatch, EventType, Item, Level, Preempt,
    RecordingEvent, RecordingLog, Result, SimClockCSBQCVED, SimClockRecordingDispatch, Trunk,
    TrunkExt, Value, WallClockRecordingDispatch, CSBQCVED, MAX_EVENT_ID,
};
use serde_json::json;

static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> MutexGuard<'static, ()> {
    let g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    handoff::set_hook(None);
    g
}

fn until(what: &str, ms: u64, cond: impl Fn() -> bool) {
    let end = Instant::now() + Duration::from_millis(ms);
    while !cond() {
        assert!(Instant::now() < end, "timed out waiting for {what}");
        sleep(Duration::from_millis(2));
    }
}

/// The test's log, kept on the blackboard (events read it from there).
type Log = Mutex<Vec<String>>;

fn log_of(bb: &Blackboard) -> Arc<Log> {
    bb.get::<Log>("log").expect("log on the blackboard")
}

fn has(bb: &Blackboard, s: &str) -> bool {
    log_of(bb).lock().unwrap().iter().any(|x| x == s)
}

fn entries(bb: &Blackboard) -> Vec<String> {
    log_of(bb).lock().unwrap().clone()
}

/// Defines an event type that logs d:<arg0> and f:<arg0>, with optional
/// extra steps after each log line.
macro_rules! logging_event {
    ($t:ident, dispatch: $d:expr, finish: $f:expr) => {
        struct $t {
            id: u32,
        }
        impl EventType for $t {
            fn new(id: u32, _: Arc<Blackboard>) -> Self {
                $t { id }
            }
        }
        impl Event for $t {
            fn get_id(&self) -> u32 {
                self.id
            }
            fn dispatch(&mut self, ed: &dyn Trunk, a: &[Value]) -> Result<Option<f64>> {
                log_of(ed.blackboard())
                    .lock()
                    .unwrap()
                    .push(format!("d:{}", a[0]));
                let step: fn(&dyn Trunk) -> Result<()> = $d;
                step(ed).map(|_| None)
            }
            fn finish(&mut self, ed: &dyn Trunk, a: &[Value]) -> Result<()> {
                log_of(ed.blackboard())
                    .lock()
                    .unwrap()
                    .push(format!("f:{}", a[0]));
                let step: fn(&dyn Trunk) -> Result<()> = $f;
                step(ed)
            }
        }
    };
}

logging_event!(Ok_, dispatch: |_| Ok(()), finish: |_| Ok(()));
logging_event!(Then, dispatch: |_| Ok(()), finish: |ed| { ed.enqueue([item!("Ok", 2)]); Ok(()) });
logging_event!(Bad, dispatch: |_| Err("boom".into()), finish: |_| Ok(()));
logging_event!(Panics, dispatch: |_| panic!("panic in dispatch (expected)"), finish: |_| Ok(()));
logging_event!(BadFinish, dispatch: |_| Ok(()), finish: |_| Err("boom".into()));
logging_event!(Off, dispatch: |ed| { ed.set_switch(false); Ok(()) }, finish: |_| Ok(()));

fn blackboard() -> Arc<Blackboard> {
    let bb = Blackboard::new();
    bb.set("log", Log::default());
    bb.register::<Ok_>("Ok");
    bb.register::<Then>("Then");
    bb.register::<Bad>("Bad");
    bb.register::<Panics>("Panics");
    bb.register::<BadFinish>("BadFinish");
    bb.register::<Off>("Off");
    bb
}

struct Running {
    ed: Arc<dyn Trunk>,
    handle: Option<JoinHandle<()>>,
}

impl Running {
    fn new(ed: Arc<dyn Trunk>) -> Self {
        ed.set_logger(loggers::discard());
        let handle = Some(ed.start());
        Running { ed, handle }
    }
    fn bb(&self) -> &Blackboard {
        self.ed.blackboard()
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        handoff::set_hook(None);
        let bb = self.ed.blackboard().clone();
        self.ed.clear_cs_waits(&bb, None);
        self.ed.stop();
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn queue() -> Running {
    Running::new(bind(BlackboardQueueCVED::new(blackboard(), "t")))
}

// -- queue -------------------------------------------------------------

#[test]
fn finish_enqueues_the_next_event() {
    let _s = serial();
    let r = queue();
    r.ed.enqueue([item!("Then", 1)]);
    until("f:2", 3000, || has(r.bb(), "f:2"));
    assert_eq!(entries(r.bb()), ["d:1", "f:1", "d:2", "f:2"]);
}

#[test]
fn a_producer_can_append_to_the_queue_on_the_blackboard() {
    let _s = serial();
    let r = queue();
    let q = r.bb().get::<Mutex<Vec<Item>>>("t_queue").unwrap();
    let cv = r.bb().get::<std::sync::Condvar>("t_cv").unwrap();
    q.lock().unwrap().push(item!("Ok", 7));
    cv.notify_all();
    until("f:7", 3000, || has(r.bb(), "f:7"));
}

#[test]
fn an_event_turning_the_switch_off_cannot_drop_its_own_batch() {
    let _s = serial();
    let r = queue();
    r.ed.enqueue([item!("Off", 1), item!("Ok", 2)]);
    until("f:2", 3000, || has(r.bb(), "f:2"));
}

#[test]
fn a_dispatch_error_skips_finish_and_releases_the_event() {
    let _s = serial();
    let r = queue();
    r.ed.enqueue([item!("Bad", 1), item!("Ok", 2)]);
    until("f:2 and no live events", 3000, || {
        has(r.bb(), "f:2") && r.ed.live_events() == 0
    });
    assert!(!has(r.bb(), "f:1"));
}

#[test]
fn a_panic_in_dispatch_is_caught_too() {
    let _s = serial();
    let r = queue();
    r.ed.enqueue([item!("Panics", 1), item!("Ok", 2)]);
    until("f:2 and no live events", 3000, || {
        has(r.bb(), "f:2") && r.ed.live_events() == 0
    });
    assert!(!has(r.bb(), "f:1"));
}

#[test]
fn a_finish_error_is_logged_and_the_dispatch_carries_on() {
    let _s = serial();
    let r = queue();
    let errors = Arc::new(AtomicUsize::new(0));
    let e = errors.clone();
    r.ed.set_logger(Arc::new(move |l, _| {
        if l == Level::Error {
            e.fetch_add(1, Ordering::SeqCst);
        }
    }));
    r.ed.enqueue([item!("BadFinish", 1)]);
    until("released", 3000, || {
        r.ed.live_events() == 0 && has(r.bb(), "f:1")
    });
    r.ed.enqueue([item!("Ok", 2)]);
    until("f:2", 3000, || has(r.bb(), "f:2"));
    assert_eq!(errors.load(Ordering::SeqCst), 1);
}

#[test]
fn unknown_empty_and_argumentless_items_are_dropped() {
    let _s = serial();
    let r = queue();
    r.ed.enqueue([
        item!("Nope", 1),
        vec![],
        vec![json!(42)],
        item!("Ok"),
        item!("Ok", 3),
    ]);
    until("f:3", 3000, || has(r.bb(), "f:3"));
    assert_eq!(entries(r.bb()), ["d:3", "f:3"]);
}

#[test]
fn the_switch_drops_items_while_off() {
    let _s = serial();
    let r = queue();
    r.ed.set_switch(false);
    r.ed.enqueue([item!("Ok", 1)]);
    sleep(Duration::from_millis(50));
    assert!(entries(r.bb()).is_empty());
    r.ed.set_switch(true);
    r.ed.enqueue([item!("Ok", 2)]);
    until("f:2", 3000, || has(r.bb(), "f:2"));
    assert!(!has(r.bb(), "d:1"));
}

#[test]
fn queue_event_ids_wrap_at_30000() {
    let _s = serial();
    struct Id(u32);
    impl EventType for Id {
        fn new(id: u32, _: Arc<Blackboard>) -> Self {
            Id(id)
        }
        fn deserialize(ed: &dyn Trunk, bb: &Blackboard, t: &[Value]) -> Result<(u32, Vec<Value>)> {
            recording_deserialize(ed, bb, t) // any arguments
        }
    }
    impl Event for Id {
        fn get_id(&self) -> u32 {
            self.0
        }
        fn dispatch(&mut self, _: &dyn Trunk, _: &[Value]) -> Result<Option<f64>> {
            Ok(None)
        }
        fn finish(&mut self, ed: &dyn Trunk, _: &[Value]) -> Result<()> {
            ed.blackboard()
                .get::<Mutex<Vec<u32>>>("ids")
                .unwrap()
                .lock()
                .unwrap()
                .push(self.0);
            Ok(())
        }
    }
    let bb = blackboard();
    bb.set("ids", Mutex::new(Vec::<u32>::new()));
    bb.register::<Id>("Id");
    let r = Running::new(bind(BlackboardQueueCVED::new(bb.clone(), "t")));
    let n = MAX_EVENT_ID as usize + 2;
    r.ed.enqueue((0..n).map(|_| item!("Id")));
    let ids = bb.get::<Mutex<Vec<u32>>>("ids").unwrap();
    until("all ids", 60000, || ids.lock().unwrap().len() == n);
    let ids = ids.lock().unwrap();
    let distinct: std::collections::HashSet<_> = ids.iter().collect();
    assert_eq!(distinct.len(), MAX_EVENT_ID as usize);
    assert_eq!(ids.iter().filter(|&&i| i < 2).count(), 4);
}

#[test]
fn core_ids_are_recycled() {
    let _s = serial();
    let bb = blackboard();
    let ed = bind(EventDispatch::new(bb, "core"));
    let a = ed.reserve_event_id();
    let b = ed.reserve_event_id();
    ed.release_event_id(a);
    assert_eq!(ed.reserve_event_id(), a);
    assert_ne!(a, b);
}

#[test]
fn enqueue_from_many_threads() {
    let _s = serial();
    let r = queue();
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let ed = r.ed.clone();
            std::thread::spawn(move || (0..500).for_each(|i| ed.enqueue([item!("Ok", i)])))
        })
        .collect();
    threads.into_iter().for_each(|t| t.join().unwrap());
    until("4000 finishes", 20000, || {
        entries(r.bb())
            .iter()
            .filter(|e| e.starts_with("f:"))
            .count()
            == 4000
    });
}

#[test]
fn the_dispatch_registers_itself_on_the_blackboard() {
    let _s = serial();
    let bb = blackboard();
    let _ed = bind(CSBQCVED::new(bb.clone(), "t"));
    let r = bb.get::<DispatchRef>("t_dispatch").expect("registered");
    assert!(r.get().unwrap().cs_state().is_some());
    assert!(bb.event_type("CSWait").is_some());
}

#[test]
fn stop_ends_run() {
    let _s = serial();
    let ed = bind(BlackboardQueueCVED::new(blackboard(), "t"));
    let h = ed.start();
    ed.stop();
    until("run returned", 2000, || h.is_finished());
    assert!(!ed
        .blackboard()
        .get::<AtomicBool>("t_hb")
        .unwrap()
        .load(Ordering::SeqCst));
}

// -- branches ------------------------------------------------------------------

/// A branch of the queue level that counts its cycles.
struct Counted {
    inner: BlackboardQueueCVED,
    cycles: AtomicUsize,
}

impl Trunk for Counted {
    fn base(&self) -> &dyn Trunk {
        &self.inner
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn after_drain(&self, bb: &Blackboard, gate_open: bool) {
        self.cycles.fetch_add(1, Ordering::SeqCst);
        self.base().after_drain(bb, gate_open)
    }
}

#[test]
fn a_branch_keeps_its_levels_behavior_and_adds_its_own() {
    let _s = serial();
    let ed = bind(Counted {
        inner: BlackboardQueueCVED::new(blackboard(), "t"),
        cycles: AtomicUsize::new(0),
    });
    let r = Running::new(ed.clone());
    r.ed.enqueue([item!("Then", 1)]);
    until("f:2", 3000, || has(r.bb(), "f:2"));
    assert!(ed.cycles.load(Ordering::SeqCst) >= 2);
}

/// A branch of the queue level that idles while "hold" is set: the
/// reference's way to pause a dispatch from outside.
struct Held {
    inner: BlackboardQueueCVED,
}

impl Trunk for Held {
    fn base(&self) -> &dyn Trunk {
        &self.inner
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn idle(&self, bb: &Blackboard, queue: &[Item]) -> bool {
        bb.get::<AtomicBool>("hold")
            .is_some_and(|h| h.load(Ordering::SeqCst))
            || self.base().idle(bb, queue)
    }
}

#[test]
fn an_idle_override_holds_the_queue() {
    let _s = serial();
    let bb = blackboard();
    bb.set("hold", AtomicBool::new(true));
    let r = Running::new(bind(Held {
        inner: BlackboardQueueCVED::new(bb.clone(), "t"),
    }));
    r.ed.enqueue([item!("Ok", 1)]);
    sleep(Duration::from_millis(50));
    assert!(entries(&bb).is_empty());
    assert_eq!(r.ed.queue_len(), 1);
    bb.get::<AtomicBool>("hold")
        .unwrap()
        .store(false, Ordering::SeqCst);
    r.ed.queue_level().unwrap().notify();
    until("f:1", 3000, || has(&bb, "f:1"));
}

// -- composite semaphore ----------------------------------------------------

fn acquire_bg(cs: &Arc<CompositeSemaphore>, id: &str) -> JoinHandle<Value> {
    let (cs, id) = (cs.clone(), id.to_string());
    std::thread::spawn(move || cs.acquire(&id, || {}).unwrap())
}

#[test]
fn a_round_needs_every_left() {
    let _s = serial();
    let cs = Arc::new(CompositeSemaphore::new(["a", "b"]));
    let t = acquire_bg(&cs, "r");
    until("r waiting", 2000, || cs.waiting("r"));
    cs.release("a", Some(json!(7)));
    sleep(Duration::from_millis(20));
    assert!(!t.is_finished());
    cs.release("b", Some(json!(7)));
    assert_eq!(t.join().unwrap(), json!(7));
}

#[test]
fn reacquire_across_the_rollover() {
    let _s = serial();
    let cs = Arc::new(CompositeSemaphore::new(["a"]));
    for i in 0..250 {
        let t = acquire_bg(&cs, "r");
        until("r waiting", 2000, || cs.waiting("r"));
        cs.release("a", Some(json!(i)));
        assert_eq!(t.join().unwrap(), json!(i));
    }
}

#[test]
fn a_round_releases_exactly_the_rights_waiting_at_the_cut() {
    let _s = serial();
    let cs = Arc::new(CompositeSemaphore::new(["a"]));
    for round in 0..100 {
        let ts: Vec<_> = (0..20).map(|i| acquire_bg(&cs, &format!("r{i}"))).collect();
        until("all waiting", 2000, || {
            (0..20).all(|i| cs.waiting(&format!("r{i}")))
        });
        cs.release("a", Some(json!(round)));
        for t in ts {
            assert_eq!(t.join().unwrap(), json!(round));
        }
    }
}

#[test]
fn add_left_waits_for_the_round_in_progress() {
    let _s = serial();
    let cs = Arc::new(CompositeSemaphore::new(["a", "b"]));
    let first = acquire_bg(&cs, "r");
    until("r waiting", 2000, || cs.waiting("r"));
    cs.release("a", None);
    let added = Arc::new(AtomicBool::new(false));
    let adding = {
        let (cs, added) = (cs.clone(), added.clone());
        std::thread::spawn(move || {
            cs.add_left("c");
            added.store(true, Ordering::SeqCst);
        })
    };
    sleep(Duration::from_millis(30));
    assert!(!added.load(Ordering::SeqCst), "added mid-round");
    cs.release("b", None);
    first.join().unwrap();
    adding.join().unwrap();
    let next = acquire_bg(&cs, "r");
    until("r waiting", 2000, || cs.waiting("r"));
    cs.release("a", None);
    cs.release("b", None);
    sleep(Duration::from_millis(30));
    assert!(!next.is_finished(), "c is now a left");
    cs.release("c", None);
    next.join().unwrap();
}

// -- CS gate under forced timing ---------------------------------------------

fn cs() -> Running {
    Running::new(bind(CSBQCVED::new(blackboard(), "t")))
}

fn waiting(r: &Running, id: &str) -> bool {
    r.ed.cs_state()
        .and_then(|s| s.semaphore("a"))
        .is_some_and(|s| s.waiting(id))
}

#[test]
fn the_gate_waits_for_a_cswait_slow_to_reach_its_semaphore_7b() {
    let _s = serial();
    let r = cs();
    handoff::set_hook(Some(Arc::new(|site| {
        if site == "semaphore.acquire" {
            sleep(Duration::from_millis(150));
        }
    })));
    r.ed.enqueue([
        item!("CSWait", "a", "w1", "Ok", 1),
        item!("CSRelease", "a", 0, 0),
    ]);
    until("f:1", 3000, || has(r.bb(), "f:1"));
}

#[test]
fn a_late_joiner_keeps_the_registration_6() {
    let _s = serial();
    let r = cs();
    let first = Arc::new(AtomicBool::new(true));
    handoff::set_hook(Some(Arc::new(move |site| {
        if site == "cswait.cleanup" && first.swap(false, Ordering::SeqCst) {
            sleep(Duration::from_millis(300));
        }
    })));
    r.ed.enqueue([item!("CSWait", "a", "w1", "Ok", 1)]);
    until("w1 waiting", 3000, || waiting(&r, "w1"));
    r.ed.enqueue([item!("CSRelease", "a", 0, 0)]);
    until("w1 released", 3000, || !waiting(&r, "w1"));
    r.ed.enqueue([item!("CSWait", "a", "w2", "Ok", 2)]);
    until("w2 waiting", 3000, || waiting(&r, "w2"));
    until("f:1", 3000, || has(r.bb(), "f:1"));
    r.ed.enqueue([item!("CSRelease", "a", 0, 0)]);
    until("f:2", 3000, || has(r.bb(), "f:2"));
}

#[test]
fn gate_signals_are_not_lost_7a() {
    let _s = serial();
    let r = cs();
    handoff::set_hook(Some(Arc::new(|site| {
        if site == "gate.wait" {
            sleep(Duration::from_millis(50));
        }
    })));
    r.ed.enqueue((0..20).map(|i| item!("CSWait", format!("k{i}"), format!("w{i}"), "Ok", i)));
    until("20 waits", 3000, || r.ed.live_events() == 20);
    r.ed.enqueue((0..20).map(|i| item!("CSRelease", format!("k{i}"), 0, 0)));
    until("all finished", 3000, || {
        (0..20).all(|i| has(r.bb(), &format!("f:{i}")))
    });
}

#[test]
fn clear_releases_waits_without_their_pending_items() {
    let _s = serial();
    let r = cs();
    r.ed.enqueue([item!("CSWait", "a", "w1", "Ok", 1)]);
    until("w1 waiting", 3000, || waiting(&r, "w1"));
    let bb = r.ed.blackboard().clone();
    r.ed.clear_cs_waits(&bb, None);
    until("cleared", 3000, || r.ed.live_events() == 0);
    sleep(Duration::from_millis(30));
    assert!(entries(r.bb()).is_empty());
}

// -- sim ---------------------------------------------------------------------

/// Quotes args[1]; at completion logs "<tag>@<now>" and enqueues args[2..].
struct S(u32);

impl EventType for S {
    fn new(id: u32, _: Arc<Blackboard>) -> Self {
        S(id)
    }
}

impl Event for S {
    fn get_id(&self) -> u32 {
        self.0
    }
    fn dispatch(&mut self, _: &dyn Trunk, a: &[Value]) -> Result<Option<f64>> {
        Ok(a[1].as_f64())
    }
    fn finish(&mut self, ed: &dyn Trunk, a: &[Value]) -> Result<()> {
        log_of(ed.blackboard()).lock().unwrap().push(format!(
            "{}@{}",
            a[0].as_str().unwrap(),
            ed.now().unwrap()
        ));
        ed.enqueue(a[2..].iter().map(|i| i.as_array().unwrap().clone()));
        Ok(())
    }
}

fn sim_bb() -> Arc<Blackboard> {
    let bb = blackboard();
    bb.register::<S>("S");
    bb
}

fn quiet(r: &Running) {
    until("sim quiet", 5000, || {
        r.ed.queue_len() == 0 && r.ed.scheduled_events() == 0 && r.ed.live_events() == 0
    });
}

#[test]
fn a_sim_run_is_deterministic_whatever_the_timing() {
    let _s = serial();
    let mut runs = Vec::new();
    for k in 0..3 {
        let r = Running::new(bind(SimClockCSBQCVED::new(sim_bb(), "s")));
        if k > 0 {
            handoff::set_hook(Some(Arc::new(|_| sleep(Duration::from_micros(300)))));
        }
        r.ed.enqueue([
            item!("S", "a", 3, item!("S", "c", 1)),
            item!("S", "b", 2, item!("S", "d", 2)),
            item!("S", "e", 4),
        ]);
        quiet(&r);
        handoff::set_hook(None);
        runs.push(entries(r.bb()));
    }
    assert_eq!(
        runs[0],
        ["b@2", "a@3", "e@4", "d@4", "c@4"],
        "ties fire in quote order"
    );
    assert_eq!(runs[1], runs[0]);
    assert_eq!(runs[2], runs[0]);
}

#[test]
fn an_event_without_a_duration_fails_on_the_sim_clock() {
    let _s = serial();
    let r = Running::new(bind(SimClockCSBQCVED::new(sim_bb(), "s")));
    r.ed.enqueue([item!("Ok", 1), item!("S", "b", 1)]);
    quiet(&r);
    assert_eq!(entries(r.bb()), ["d:1", "b@1"]); // Ok's dispatch ran (its quote is None), then it was refused
}

#[test]
fn a_stale_cancel_does_nothing() {
    let _s = serial();
    let r = Running::new(bind(SimClockCSBQCVED::new(sim_bb(), "s")));
    r.ed.enqueue([item!("S", "a", 1)]);
    quiet(&r);
    assert!(!r.ed.cancel(0));
    assert!(!r.ed.cancel(12345));
    r.ed.enqueue([item!("S", "b", 1)]);
    quiet(&r);
    assert_eq!(entries(r.bb()), ["a@1", "b@2"]);
}

/// A branch of the sim level that steps a "world" (an engine adapter).
struct Engine {
    inner: SimClockCSBQCVED,
    steps: Mutex<Vec<(f64, f64)>>,
}

impl Trunk for Engine {
    fn base(&self) -> &dyn Trunk {
        &self.inner
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn step_world(&self, from: f64, to: f64) {
        self.steps.lock().unwrap().push((from, to));
    }
    fn engine_attached(&self) -> bool {
        true
    }
}

#[test]
fn step_world_sees_each_interval() {
    let _s = serial();
    let ed = bind(Engine {
        inner: SimClockCSBQCVED::new(sim_bb(), "s"),
        steps: Mutex::default(),
    });
    let r = Running::new(ed.clone());
    r.ed.enqueue([item!("S", "a", 2, item!("S", "b", 3))]);
    quiet(&r);
    assert_eq!(*ed.steps.lock().unwrap(), [(0.0, 2.0), (2.0, 5.0)]);
}

#[test]
fn sim_a_csrelease_in_the_cswaits_batch_waits_for_it() {
    let _s = serial();
    let r = Running::new(bind(SimClockCSBQCVED::new(sim_bb(), "s")));
    handoff::set_hook(Some(Arc::new(|site| {
        if site == "semaphore.acquire" {
            sleep(Duration::from_millis(100));
        }
    })));
    r.ed.enqueue([
        item!("CSWait", "k", "r1", "S", "x", 1),
        item!("CSRelease", "k", 0, 0),
    ]);
    until("x fired", 3000, || !entries(r.bb()).is_empty());
    handoff::set_hook(None);
    assert_eq!(entries(r.bb()), ["x@1"]);
}

// -- recording ---------------------------------------------------------------

/// Quotes args[0]; its outcome sets actual_duration to args[1], if given.
struct Quick {
    id: u32,
    actual: Option<f64>,
    preempt: Arc<Preempt>,
}

impl EventType for Quick {
    fn new(id: u32, _: Arc<Blackboard>) -> Self {
        Quick {
            id,
            actual: None,
            preempt: Arc::default(),
        }
    }
}

impl Event for Quick {
    fn get_id(&self) -> u32 {
        self.id
    }
    fn dispatch(&mut self, _: &dyn Trunk, a: &[Value]) -> Result<Option<f64>> {
        Ok(a[0].as_f64())
    }
    fn finish(&mut self, ed: &dyn Trunk, a: &[Value]) -> Result<()> {
        self.run_outcome(ed, a).map(|_| ())
    }
    fn as_recording(&mut self) -> Option<&mut dyn RecordingEvent> {
        Some(self)
    }
}

impl RecordingEvent for Quick {
    fn run_outcome(&mut self, ed: &dyn Trunk, a: &[Value]) -> Result<Value> {
        self.actual = a.get(1).and_then(Value::as_f64);
        log_of(ed.blackboard())
            .lock()
            .unwrap()
            .push("outcome".into());
        Ok(json!("DONE"))
    }
    fn actual_duration(&self) -> Option<f64> {
        self.actual
    }
    fn preempt(&self) -> Arc<Preempt> {
        self.preempt.clone()
    }
}

fn rec_bb() -> Arc<Blackboard> {
    let bb = sim_bb();
    bb.register::<Quick>("Q");
    bb
}

#[test]
fn settling_moves_the_clock_back() {
    let _s = serial();
    let r = Running::new(bind(SimClockRecordingDispatch::new(rec_bb(), "s")));
    r.ed.enqueue([item!("Q", 4, 1)]);
    quiet(&r);
    let recs = r.bb().get::<RecordingLog>("recordings").unwrap().snapshot();
    assert_eq!(recs[0]["t"], json!(4.0));
    assert_eq!(recs[0]["event"], json!("Q"));
    assert_eq!(r.ed.now(), Some(1.0));
    r.ed.enqueue([item!("S", "next", 1)]); // quoted at the settled clock
    quiet(&r);
    assert!(entries(r.bb()).contains(&"next@2".to_string()));
}

/// A recording dispatch with an engine attached.
struct RecEngine {
    inner: SimClockRecordingDispatch,
}

impl Trunk for RecEngine {
    fn base(&self) -> &dyn Trunk {
        &self.inner
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn engine_attached(&self) -> bool {
        true
    }
}

#[test]
fn settling_is_refused_with_an_engine_attached() {
    let _s = serial();
    let errors: Arc<Mutex<Vec<String>>> = Arc::default();
    let e = errors.clone();
    let ed = bind(RecEngine {
        inner: SimClockRecordingDispatch::new(rec_bb(), "s"),
    });
    let r = Running::new(ed);
    r.ed.set_logger(Arc::new(move |l, m| {
        if l == Level::Error {
            e.lock().unwrap().push(m.to_string());
        }
    }));
    r.ed.enqueue([item!("Q", 4, 1)]);
    quiet(&r);
    assert_eq!(r.ed.now(), Some(4.0));
    assert!(errors
        .lock()
        .unwrap()
        .iter()
        .any(|m| m.contains("cannot settle")));
}

#[test]
fn take_blocks_for_a_record_then_drains_everything() {
    let _s = serial();
    let r = Running::new(bind(SimClockRecordingDispatch::new(rec_bb(), "s")));
    let log = r.bb().get::<RecordingLog>("recordings").unwrap();
    let taker = {
        let log = log.clone();
        std::thread::spawn(move || log.take(None))
    };
    r.ed.enqueue([item!("Q", 1), item!("Q", 2)]);
    let first = taker.join().unwrap();
    assert!(!first.is_empty());
    quiet(&r);
    let rest = log.take(Some(Duration::from_millis(100)));
    assert_eq!(first.len() + rest.len(), 2);
    assert_eq!(log.pending(), 0);
}

#[test]
fn a_recording_event_on_a_plain_dispatch_runs_its_outcome() {
    let _s = serial();
    let r = Running::new(bind(BlackboardQueueCVED::new(rec_bb(), "t")));
    r.ed.enqueue([item!("Q", 1)]);
    until("outcome", 3000, || has(r.bb(), "outcome"));
}

/// Waits for a preempt, then returns what it saw.
struct Slow {
    id: u32,
    preempt: Arc<Preempt>,
}

impl EventType for Slow {
    fn new(id: u32, _: Arc<Blackboard>) -> Self {
        Slow {
            id,
            preempt: Arc::default(),
        }
    }
    fn deserialize(ed: &dyn Trunk, bb: &Blackboard, t: &[Value]) -> Result<(u32, Vec<Value>)> {
        recording_deserialize(ed, bb, t)
    }
}

impl Event for Slow {
    fn get_id(&self) -> u32 {
        self.id
    }
    fn dispatch(&mut self, _: &dyn Trunk, _: &[Value]) -> Result<Option<f64>> {
        Ok(None)
    }
    fn finish(&mut self, ed: &dyn Trunk, a: &[Value]) -> Result<()> {
        self.run_outcome(ed, a).map(|_| ())
    }
    fn as_recording(&mut self) -> Option<&mut dyn RecordingEvent> {
        Some(self)
    }
}

impl RecordingEvent for Slow {
    fn run_outcome(&mut self, _: &dyn Trunk, _: &[Value]) -> Result<Value> {
        self.preempt.wait_preempt(Some(Duration::from_secs(5)));
        Ok(json!(if self.preempt.preempt_requested() {
            "STOPPED"
        } else {
            "?"
        }))
    }
    fn preempt(&self) -> Arc<Preempt> {
        self.preempt.clone()
    }
}

#[test]
fn wall_clock_preempt_records_the_partial_outcome() {
    let _s = serial();
    let bb = blackboard();
    bb.register::<Slow>("Slow");
    let wall = bind(WallClockRecordingDispatch::new(bb.clone(), "w"));
    let r = Running::new(wall.clone());
    r.ed.enqueue([item!("Slow")]);
    until("running", 3000, || wall.running_recordings().len() == 1);
    assert!(r.ed.cancel(0));
    let log = bb.get::<RecordingLog>("recordings").unwrap();
    until("record", 3000, || log.pending() == 1);
    let rec = &log.snapshot()[0];
    assert_eq!(
        (&rec["outcome"], &rec["partial_outcome"]),
        (&json!("PREEMPTED"), &json!("STOPPED"))
    );
    assert!(!r.ed.cancel(0), "a cancel after it returned does nothing");
}
