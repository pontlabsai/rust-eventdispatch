//! Unit tests. The hand-off hook is process-wide, so every test holds SERIAL.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::sleep;
use std::time::{Duration, Instant};

use eventdispatch::{
    deserializers, handoff, item, loggers, CompositeSemaphore, Dispatcher, DispatcherRef, Env,
    Event, Level, RecordingEvent, Result, Value, MAX_EVENT_ID,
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

type Log = Arc<Mutex<Vec<String>>>;

fn has(log: &Log, s: &str) -> bool {
    log.lock().unwrap().iter().any(|x| x == s)
}

/// Logs d:<tag> and f:<tag>; optional hooks run after the log line.
struct Rec {
    log: Log,
    on_dispatch: Option<fn(&Env) -> Result<()>>,
    on_finish: Option<fn(&Env) -> Result<()>>,
}

impl Event for Rec {
    fn dispatch(&mut self, env: &Env, a: &[Value]) -> Result<()> {
        self.log.lock().unwrap().push(format!("d:{}", a[0]));
        self.on_dispatch.map_or(Ok(()), |f| f(env))
    }
    fn finish(&mut self, env: &Env, a: &[Value]) -> Result<()> {
        self.log.lock().unwrap().push(format!("f:{}", a[0]));
        self.on_finish.map_or(Ok(()), |f| f(env))
    }
}

fn rec(
    d: &Dispatcher,
    name: &str,
    log: &Log,
    on_dispatch: Option<fn(&Env) -> Result<()>>,
    on_finish: Option<fn(&Env) -> Result<()>>,
) {
    let log = log.clone();
    d.register(name, move || Rec {
        log: log.clone(),
        on_dispatch,
        on_finish,
    });
}

fn quiet() -> eventdispatch::Logger {
    loggers::discard()
}

fn done(d: &Dispatcher) {
    handoff::set_hook(None);
    d.clear_cs_waits(None);
    d.stop();
    d.join();
}

// -- queue -------------------------------------------------------------

#[test]
fn finish_enqueues_the_next_event() {
    let _s = serial();
    let d = Dispatcher::builder("t").logger(quiet()).build();
    let log: Log = Arc::default();
    rec(
        &d,
        "A",
        &log,
        None,
        Some(|env| {
            env.enqueue([item!("B", 2)]);
            Ok(())
        }),
    );
    rec(&d, "B", &log, None, None);
    d.start();
    d.enqueue([item!("A", 1)]);
    until("f:2", 3000, || has(&log, "f:2"));
    assert_eq!(*log.lock().unwrap(), ["d:1", "f:1", "d:2", "f:2"]);
    done(&d);
}

#[test]
fn an_event_turning_the_switch_off_cannot_drop_its_own_batch() {
    let _s = serial();
    let d = Dispatcher::builder("t").logger(quiet()).build();
    let log: Log = Arc::default();
    rec(
        &d,
        "Off",
        &log,
        Some(|env| {
            env.dispatcher().set_switch(false);
            Ok(())
        }),
        None,
    );
    rec(&d, "Ok", &log, None, None);
    d.start();
    d.enqueue([item!("Off", 1), item!("Ok", 2)]);
    until("f:2", 3000, || has(&log, "f:2"));
    done(&d);
}

#[test]
fn a_dispatch_error_skips_finish_and_releases_the_event() {
    let _s = serial();
    let d = Dispatcher::builder("t").logger(quiet()).build();
    let log: Log = Arc::default();
    rec(&d, "Bad", &log, Some(|_| Err("boom".into())), None);
    rec(&d, "Ok", &log, None, None);
    d.start();
    d.enqueue([item!("Bad", 1), item!("Ok", 2)]);
    until("f:2 and no live events", 3000, || {
        has(&log, "f:2") && d.live_events() == 0
    });
    assert!(!has(&log, "f:1"));
    done(&d);
}

#[test]
fn a_panic_in_dispatch_is_caught_too() {
    let _s = serial();
    let d = Dispatcher::builder("t").logger(quiet()).build();
    let log: Log = Arc::default();
    rec(
        &d,
        "Bad",
        &log,
        Some(|_| panic!("panic in dispatch (expected)")),
        None,
    );
    rec(&d, "Ok", &log, None, None);
    d.start();
    d.enqueue([item!("Bad", 1), item!("Ok", 2)]);
    until("f:2 and no live events", 3000, || {
        has(&log, "f:2") && d.live_events() == 0
    });
    assert!(!has(&log, "f:1"));
    done(&d);
}

#[test]
fn a_finish_error_is_logged_and_the_dispatcher_carries_on() {
    let _s = serial();
    let errors = Arc::new(AtomicUsize::new(0));
    let e = errors.clone();
    let d = Dispatcher::builder("t")
        .logger(Arc::new(move |l, _| {
            if l == Level::Error {
                e.fetch_add(1, Ordering::SeqCst);
            }
        }))
        .build();
    let log: Log = Arc::default();
    rec(&d, "Bad", &log, None, Some(|_| Err("boom".into())));
    rec(&d, "Ok", &log, None, None);
    d.start();
    d.enqueue([item!("Bad", 1)]);
    until("Bad released", 3000, || {
        d.live_events() == 0 && has(&log, "f:1")
    });
    d.enqueue([item!("Ok", 2)]);
    until("f:2", 3000, || has(&log, "f:2"));
    assert_eq!(errors.load(Ordering::SeqCst), 1);
    done(&d);
}

#[test]
fn unknown_empty_and_argumentless_items_are_dropped() {
    let _s = serial();
    let d = Dispatcher::builder("t").logger(quiet()).build();
    let log: Log = Arc::default();
    rec(&d, "Ok", &log, None, None);
    d.start();
    d.enqueue([
        item!("Nope", 1),
        vec![],
        vec![json!(42)],
        item!("Ok"),
        item!("Ok", 3),
    ]);
    until("f:3", 3000, || has(&log, "f:3"));
    assert_eq!(*log.lock().unwrap(), ["d:3", "f:3"]);
    done(&d);
}

#[test]
fn the_switch_drops_items_while_off() {
    let _s = serial();
    let d = Dispatcher::builder("t").logger(quiet()).build();
    let log: Log = Arc::default();
    rec(&d, "Ok", &log, None, None);
    d.start();
    d.set_switch(false);
    d.enqueue([item!("Ok", 1)]);
    sleep(Duration::from_millis(50));
    assert!(log.lock().unwrap().is_empty());
    d.set_switch(true);
    d.enqueue([item!("Ok", 2)]);
    until("f:2", 3000, || has(&log, "f:2"));
    assert!(!has(&log, "d:1"));
    done(&d);
}

#[test]
fn event_ids_wrap_at_30000() {
    let _s = serial();
    struct Id(Arc<Mutex<Vec<u32>>>);
    impl Event for Id {
        fn dispatch(&mut self, _: &Env, _: &[Value]) -> Result<()> {
            Ok(())
        }
        fn finish(&mut self, env: &Env, _: &[Value]) -> Result<()> {
            self.0.lock().unwrap().push(env.id());
            Ok(())
        }
    }
    let d = Dispatcher::builder("t").logger(quiet()).build();
    let ids: Arc<Mutex<Vec<u32>>> = Arc::default();
    let i = ids.clone();
    d.register_with("Id", deserializers::any_arguments, move || Id(i.clone()));
    d.start();
    let n = MAX_EVENT_ID as usize + 2;
    d.enqueue((0..n).map(|_| item!("Id")));
    until("all ids", 60000, || ids.lock().unwrap().len() == n);
    let ids = ids.lock().unwrap();
    let distinct: std::collections::HashSet<_> = ids.iter().collect();
    assert_eq!(distinct.len(), MAX_EVENT_ID as usize);
    assert_eq!(ids.iter().filter(|&&i| i < 2).count(), 4);
    drop(ids);
    done(&d);
}

#[test]
fn enqueue_from_many_threads() {
    let _s = serial();
    struct N(Arc<AtomicUsize>);
    impl Event for N {
        fn dispatch(&mut self, _: &Env, _: &[Value]) -> Result<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn finish(&mut self, _: &Env, _: &[Value]) -> Result<()> {
            Ok(())
        }
    }
    let d = Dispatcher::builder("t").logger(quiet()).build();
    let n = Arc::new(AtomicUsize::new(0));
    let c = n.clone();
    d.register_with("N", deserializers::any_arguments, move || N(c.clone()));
    d.start();
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let d = d.clone();
            std::thread::spawn(move || (0..500).for_each(|_| d.enqueue([item!("N")])))
        })
        .collect();
    threads.into_iter().for_each(|t| t.join().unwrap());
    until("4000 dispatches", 20000, || {
        n.load(Ordering::SeqCst) == 4000
    });
    done(&d);
}

#[test]
fn the_dispatcher_registers_itself_on_the_blackboard() {
    let _s = serial();
    let d = Dispatcher::new("t");
    let r = d
        .blackboard()
        .get::<DispatcherRef>("t_dispatch")
        .expect("registered");
    assert_eq!(r.get().unwrap().name(), "t");
}

#[test]
fn stop_ends_the_drain_thread() {
    let _s = serial();
    let d = Dispatcher::new("t");
    d.start();
    d.stop();
    until("stopped", 2000, || d.is_stopped());
}

// -- composite semaphore ----------------------------------------------------

fn acquire_bg(cs: &Arc<CompositeSemaphore>, id: &str) -> std::thread::JoinHandle<Value> {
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
fn status_defaults_to_1() {
    let _s = serial();
    let cs = Arc::new(CompositeSemaphore::new(["a"]));
    let t = acquire_bg(&cs, "r");
    until("r waiting", 2000, || cs.waiting("r"));
    cs.release("a", None);
    assert_eq!(t.join().unwrap(), json!(1));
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

#[test]
fn a_waiting_right_cannot_acquire_twice() {
    let _s = serial();
    let cs = Arc::new(CompositeSemaphore::new(["a"]));
    let first = acquire_bg(&cs, "r");
    until("r waiting", 2000, || cs.waiting("r"));
    assert!(cs.acquire("r", || {}).is_err());
    cs.release("a", None);
    first.join().unwrap();
}

// -- CS gate under forced timing ---------------------------------------------

fn cs_dispatcher() -> (Dispatcher, Log) {
    let d = Dispatcher::builder("t").cs().logger(quiet()).build();
    let log: Log = Arc::default();
    rec(&d, "Ok", &log, None, None);
    d.start();
    (d, log)
}

#[test]
fn the_gate_waits_for_a_cswait_slow_to_reach_its_semaphore_7b() {
    let _s = serial();
    let (d, log) = cs_dispatcher();
    handoff::set_hook(Some(Arc::new(|site| {
        if site == "semaphore.acquire" {
            sleep(Duration::from_millis(150));
        }
    })));
    d.enqueue([
        item!("CSWait", "a", "w1", "Ok", 1),
        item!("CSRelease", "a", 0, 0),
    ]);
    until("f:1", 3000, || has(&log, "f:1"));
    done(&d);
}

#[test]
fn a_late_joiner_keeps_the_registration_6() {
    let _s = serial();
    let (d, log) = cs_dispatcher();
    let first = Arc::new(AtomicBool::new(true));
    handoff::set_hook(Some(Arc::new(move |site| {
        if site == "cswait.cleanup" && first.swap(false, Ordering::SeqCst) {
            sleep(Duration::from_millis(300));
        }
    })));
    let waiting = |id: &str| d.semaphore("a").is_some_and(|s| s.waiting(id));
    d.enqueue([item!("CSWait", "a", "w1", "Ok", 1)]);
    until("w1 waiting", 3000, || waiting("w1"));
    d.enqueue([item!("CSRelease", "a", 0, 0)]); // w1 released; its cleanup is slow
    until("w1 released", 3000, || !waiting("w1"));
    d.enqueue([item!("CSWait", "a", "w2", "Ok", 2)]); // joins the same semaphore
    until("w2 waiting", 3000, || waiting("w2"));
    until("f:1", 3000, || has(&log, "f:1")); // w1's cleanup has run
    d.enqueue([item!("CSRelease", "a", 0, 0)]);
    until("f:2", 3000, || has(&log, "f:2"));
    done(&d);
}

#[test]
fn gate_signals_are_not_lost_7a() {
    let _s = serial();
    let (d, log) = cs_dispatcher();
    handoff::set_hook(Some(Arc::new(|site| {
        if site == "gate.wait" {
            sleep(Duration::from_millis(50));
        }
    })));
    d.enqueue((0..20).map(|i| item!("CSWait", format!("k{i}"), format!("w{i}"), "Ok", i)));
    until("20 waits", 3000, || d.live_events() == 20);
    d.enqueue((0..20).map(|i| item!("CSRelease", format!("k{i}"), 0, 0)));
    until("all finished", 3000, || {
        (0..20).all(|i| has(&log, &format!("f:{i}")))
    });
    done(&d);
}

#[test]
fn clear_releases_waits_without_their_pending_items() {
    let _s = serial();
    let (d, log) = cs_dispatcher();
    d.enqueue([item!("CSWait", "a", "w1", "Ok", 1)]);
    until("w1 waiting", 3000, || {
        d.semaphore("a").is_some_and(|s| s.waiting("w1"))
    });
    d.clear_cs_waits(None);
    until("cleared", 3000, || {
        d.live_events() == 0 && d.semaphore("a").is_none()
    });
    sleep(Duration::from_millis(30));
    assert!(log.lock().unwrap().is_empty());
    done(&d);
}

// -- sim ---------------------------------------------------------------------

type SimLog = Arc<Mutex<Vec<(String, f64)>>>;

struct S(SimLog);

impl Event for S {
    fn dispatch(&mut self, _: &Env, _: &[Value]) -> Result<()> {
        Err("sim only".into())
    }
    fn quote(&mut self, _: &Env, a: &[Value]) -> Result<f64> {
        a[1].as_f64().ok_or_else(|| "no duration".into())
    }
    fn finish(&mut self, env: &Env, a: &[Value]) -> Result<()> {
        self.0
            .lock()
            .unwrap()
            .push((a[0].as_str().unwrap().into(), env.now().unwrap()));
        env.enqueue(a[2..].iter().map(|i| i.as_array().unwrap().clone()));
        Ok(())
    }
}

fn sim_with(b: eventdispatch::Builder) -> (Dispatcher, SimLog) {
    let d = b.logger(quiet()).build();
    let log: SimLog = Arc::default();
    let l = log.clone();
    d.register("S", move || S(l.clone()));
    d.start();
    (d, log)
}

fn sim_quiet(d: &Dispatcher) {
    until("sim quiet", 5000, || {
        d.queue_len() == 0 && d.scheduled_events() == 0 && d.live_events() == 0
    });
}

fn names(log: &SimLog) -> Vec<(String, f64)> {
    log.lock().unwrap().clone()
}

#[test]
fn a_sim_run_is_deterministic_whatever_the_timing() {
    let _s = serial();
    let mut runs = Vec::new();
    for k in 0..3 {
        let (d, log) = sim_with(Dispatcher::builder("s").sim());
        if k > 0 {
            handoff::set_hook(Some(Arc::new(|_| sleep(Duration::from_micros(300)))));
        }
        d.enqueue([
            item!("S", "a", 3, item!("S", "c", 1)),
            item!("S", "b", 2, item!("S", "d", 2)),
            item!("S", "e", 4),
        ]);
        sim_quiet(&d);
        handoff::set_hook(None);
        runs.push(names(&log));
        done(&d);
    }
    let want: Vec<(String, f64)> = [("b", 2.0), ("a", 3.0), ("e", 4.0), ("d", 4.0), ("c", 4.0)]
        .iter()
        .map(|(n, t)| (n.to_string(), *t))
        .collect();
    assert_eq!(runs[0], want, "ties fire in quote order");
    assert_eq!(runs[1], runs[0]);
    assert_eq!(runs[2], runs[0]);
}

#[test]
fn an_event_without_a_quote_fails_on_the_sim_clock() {
    let _s = serial();
    let (d, log) = sim_with(Dispatcher::builder("s").sim());
    let plain: Log = Arc::default();
    rec(&d, "Plain", &plain, None, None);
    d.enqueue([item!("Plain", 1), item!("S", "b", 1)]);
    sim_quiet(&d);
    assert_eq!(names(&log), [("b".to_string(), 1.0)]);
    assert!(plain.lock().unwrap().is_empty());
    done(&d);
}

#[test]
fn a_stale_cancel_does_nothing() {
    let _s = serial();
    let (d, log) = sim_with(Dispatcher::builder("s").sim());
    d.enqueue([item!("S", "a", 1)]);
    sim_quiet(&d);
    assert!(!d.cancel(0)); // already fired
    assert!(!d.cancel(12345)); // never used
    d.enqueue([item!("S", "b", 1)]);
    sim_quiet(&d);
    assert_eq!(
        names(&log),
        [("a".to_string(), 1.0), ("b".to_string(), 2.0)]
    );
    done(&d);
}

#[test]
fn step_world_sees_each_interval() {
    let _s = serial();
    let steps: Arc<Mutex<Vec<(f64, f64)>>> = Arc::default();
    let st = steps.clone();
    let (d, _log) = sim_with(
        Dispatcher::builder("s")
            .sim()
            .step_world(move |from, to| st.lock().unwrap().push((from, to))),
    );
    assert!(d.engine_attached());
    assert!(!Dispatcher::builder("p").sim().build().engine_attached());
    d.enqueue([item!("S", "a", 2, item!("S", "b", 3))]);
    sim_quiet(&d);
    assert_eq!(*steps.lock().unwrap(), [(0.0, 2.0), (2.0, 5.0)]);
    done(&d);
}

#[test]
fn sim_a_csrelease_in_the_cswaits_batch_waits_for_it() {
    let _s = serial();
    let (d, log) = sim_with(Dispatcher::builder("s").sim());
    handoff::set_hook(Some(Arc::new(|site| {
        if site == "semaphore.acquire" {
            sleep(Duration::from_millis(100));
        }
    })));
    d.enqueue([
        item!("CSWait", "k", "r1", "S", "x", 1),
        item!("CSRelease", "k", 0, 0),
    ]);
    until("x fired", 3000, || !names(&log).is_empty());
    handoff::set_hook(None);
    assert_eq!(names(&log), [("x".to_string(), 1.0)]);
    done(&d);
}

// -- recording ---------------------------------------------------------------

struct Quick {
    actual: Option<f64>,
}

impl RecordingEvent for Quick {
    fn quote(&mut self, _: &Env, a: &[Value]) -> Result<f64> {
        Ok(a[0].as_f64().unwrap())
    }
    fn run_outcome(&mut self, _: &Env, a: &[Value]) -> Result<Value> {
        self.actual = a.get(1).and_then(Value::as_f64);
        Ok(json!("DONE"))
    }
    fn actual_duration(&self) -> Option<f64> {
        self.actual
    }
}

#[test]
fn settling_moves_the_clock_back() {
    let _s = serial();
    let (d, log) = sim_with(Dispatcher::builder("s").sim_recording());
    d.register_recording("Q", || Quick { actual: None });
    d.enqueue([item!("Q", 4, 1)]);
    sim_quiet(&d);
    let recs = d.recordings().unwrap().snapshot();
    assert_eq!(recs[0]["t"], json!(4.0));
    assert_eq!(d.now(), Some(1.0));
    d.enqueue([item!("S", "next", 1)]); // quoted at the settled clock
    sim_quiet(&d);
    assert_eq!(names(&log), [("next".to_string(), 2.0)]);
    done(&d);
}

#[test]
fn settling_is_refused_with_an_engine_attached() {
    let _s = serial();
    let errors: Arc<Mutex<Vec<String>>> = Arc::default();
    let e = errors.clone();
    let d = Dispatcher::builder("s")
        .sim_recording()
        .step_world(|_, _| {})
        .logger(Arc::new(move |l, m| {
            if l == Level::Error {
                e.lock().unwrap().push(m.to_string());
            }
        }))
        .build();
    d.register_recording("Q", || Quick { actual: None });
    d.start();
    d.enqueue([item!("Q", 4, 1)]);
    sim_quiet(&d);
    assert_eq!(d.now(), Some(4.0));
    assert!(errors
        .lock()
        .unwrap()
        .iter()
        .any(|m| m.contains("cannot settle")));
    done(&d);
}

#[test]
fn take_blocks_for_a_record_then_drains_everything() {
    let _s = serial();
    let (d, _log) = sim_with(Dispatcher::builder("s").sim_recording());
    d.register_recording("Q", || Quick { actual: None });
    let log = d.recordings().unwrap();
    let taker = {
        let log = log.clone();
        std::thread::spawn(move || log.take())
    };
    d.enqueue([item!("Q", 1), item!("Q", 2)]);
    let first = taker.join().unwrap();
    assert!(!first.is_empty());
    sim_quiet(&d);
    let rest = log.take_timeout(Duration::from_millis(100));
    assert_eq!(first.len() + rest.len(), 2);
    assert_eq!(log.pending(), 0);
    done(&d);
}

#[test]
fn a_recording_event_on_a_plain_dispatcher_runs_its_outcome() {
    let _s = serial();
    struct Plain(Arc<AtomicUsize>);
    impl RecordingEvent for Plain {
        fn run_outcome(&mut self, _: &Env, _: &[Value]) -> Result<Value> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(json!("X"))
        }
    }
    let d = Dispatcher::builder("t").logger(quiet()).build();
    let n = Arc::new(AtomicUsize::new(0));
    let c = n.clone();
    d.register_recording("P", move || Plain(c.clone()));
    d.start();
    d.enqueue([item!("P")]);
    until("ran", 3000, || n.load(Ordering::SeqCst) == 1);
    done(&d);
}

#[test]
fn wall_clock_preempt_records_the_partial_outcome() {
    let _s = serial();
    struct Slow;
    impl RecordingEvent for Slow {
        fn run_outcome(&mut self, env: &Env, _: &[Value]) -> Result<Value> {
            env.wait_preempt(Some(Duration::from_secs(5)));
            Ok(json!(if env.preempt_requested() {
                "STOPPED"
            } else {
                "?"
            }))
        }
    }
    let d = Dispatcher::builder("w")
        .wall_recording()
        .logger(quiet())
        .build();
    d.register_recording("S", || Slow);
    d.start();
    d.enqueue([item!("S")]);
    until("running", 3000, || d.running_recordings().len() == 1);
    assert!(d.cancel(0));
    let log = d.recordings().unwrap();
    until("record", 3000, || log.pending() == 1);
    let r = &log.snapshot()[0];
    assert_eq!(
        (&r["outcome"], &r["partial_outcome"]),
        (&json!("PREEMPTED"), &json!("STOPPED"))
    );
    assert!(!d.cancel(0), "a cancel after it returned does nothing");
    done(&d);
}
