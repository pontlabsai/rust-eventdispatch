//! Runs the eventdispatch-spec conformance scenarios (spec/ submodule,
//! conformance/README.md). Profiles: queue, cs, sim, recording.
//!
//! Environment: ED_SPEC (spec checkout, default ./spec), ED_STRESS (runs per
//! scenario with random delays at every hand-off), ED_SEED, ED_MAXDELAY
//! (ms, default 5), ED_ONLY (scenario id prefix), ED_VERBOSE.
//!
//!   cargo test --test conformance -- --nocapture
//!   ED_STRESS=10 ED_SEED=1 cargo test --release --test conformance -- --nocapture

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use eventdispatch::{
    handoff, loggers, Dispatcher, Env, Event, Notes, RecordingEvent, Result, Value,
};
use serde_json::json;

const ME: &str = "rust-eventdispatch";
const IMPLEMENTED: [&str; 4] = ["queue", "cs", "sim", "recording"];

// -- randomness and delays (stress mode) ------------------------------

static RNG: Mutex<u64> = Mutex::new(1);
static STRESS: Mutex<(u32, u64)> = Mutex::new((0, 5)); // (reps, max delay ms)

fn fnv(s: &str) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in s.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h | 1
}

fn rand_below(n: u64) -> u64 {
    let mut s = RNG.lock().unwrap();
    // xorshift64*
    *s ^= *s >> 12;
    *s ^= *s << 25;
    *s ^= *s >> 27;
    (s.wrapping_mul(0x2545F4914F6CDD1D) >> 33) % n.max(1)
}

fn jitter() {
    let (reps, max) = *STRESS.lock().unwrap();
    if reps == 0 {
        return;
    }
    let d = rand_below(max + 1);
    if d > 0 {
        std::thread::sleep(Duration::from_millis(d));
    }
}

// -- comparison --------------------------------------------------------

fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => {
            (x.as_f64().unwrap() - y.as_f64().unwrap()).abs() <= 1e-9
        }
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| same(p, q))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| same(v, w)))
        }
        _ => a == b,
    }
}

// -- fixtures (spec conformance/fixtures.md) ----------------------------

#[derive(Default)]
struct Latch {
    open: Mutex<bool>,
    cv: Condvar,
}

#[derive(Default)]
struct World {
    trace: Mutex<Vec<Value>>,
    latches: Mutex<HashMap<String, Arc<Latch>>>,
}

impl World {
    fn add(&self, entry: Value) {
        self.trace.lock().unwrap().push(entry);
    }
    fn snapshot(&self) -> Vec<Value> {
        self.trace.lock().unwrap().clone()
    }
    fn latch(&self, key: &str) -> Arc<Latch> {
        self.latches
            .lock()
            .unwrap()
            .entry(key.to_string())
            .or_default()
            .clone()
    }
    fn open(&self, key: &str) {
        let l = self.latch(key);
        *l.open.lock().unwrap() = true;
        l.cv.notify_all();
    }
    fn open_all(&self) {
        let keys: Vec<String> = self.latches.lock().unwrap().keys().cloned().collect();
        for k in keys {
            self.open(&k);
        }
    }
}

fn key_of(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn items(args: &[Value]) -> Vec<Vec<Value>> {
    args.iter().filter_map(|v| v.as_array().cloned()).collect()
}

fn fail(msg: &str) -> eventdispatch::Error {
    msg.to_string().into()
}

struct Fx {
    w: Arc<World>,
    kind: &'static str,
}

impl Event for Fx {
    fn dispatch(&mut self, env: &Env, a: &[Value]) -> Result<()> {
        jitter();
        match self.kind {
            "FxId" => {}
            "FxFail" => {
                self.w.add(json!(["dispatch", a[0]]));
                return Err(fail("FxFail: dispatch error (expected)"));
            }
            "FxLatch" => {
                self.w.add(json!(["dispatch", a[0]]));
                let l = self.w.latch(&key_of(&a[1]));
                let mut open = l.open.lock().unwrap();
                while !*open {
                    open = l.cv.wait(open).unwrap();
                }
            }
            "FxSwitchOff" => {
                self.w.add(json!(["dispatch", a[0]]));
                env.dispatcher().set_switch(false);
            }
            _ => self.w.add(json!(["dispatch", a[0]])),
        }
        Ok(())
    }

    fn finish(&mut self, env: &Env, a: &[Value]) -> Result<()> {
        jitter();
        let now = || json!(env.now().unwrap_or(0.0));
        match self.kind {
            "FxThen" => {
                self.w.add(json!(["finish", a[0]]));
                env.enqueue(items(&a[1..]));
            }
            "FxId" => self.w.add(json!(["id", a[0], env.id()])),
            "FxFinishFail" => {
                env.enqueue(items(&a[1..]));
                self.w.add(json!(["finish", a[0]]));
                return Err(fail("FxFinishFail: finish error (expected)"));
            }
            "FxSim" => {
                self.w.add(json!(["finish", a[0], now()]));
                env.enqueue(items(&a[2..]));
            }
            "FxSimCancel" => {
                self.w.add(json!(["finish", a[0], now()]));
                env.dispatcher()
                    .cancel(a[2].as_u64().unwrap_or(u64::MAX) as u32);
            }
            "FxSimFinishFail" => {
                self.w.add(json!(["finish", a[0], now()]));
                return Err(fail("FxSimFinishFail: finish error (expected)"));
            }
            _ => self.w.add(json!(["finish", a[0]])),
        }
        Ok(())
    }

    // sim events quote synchronously: no delay here
    fn quote(&mut self, _env: &Env, a: &[Value]) -> Result<f64> {
        a.get(1)
            .and_then(Value::as_f64)
            .ok_or_else(|| fail("no duration"))
    }
}

struct FxRec {
    w: Arc<World>,
    kind: &'static str,
    wake: bool,
    actual: Option<f64>,
}

impl RecordingEvent for FxRec {
    fn quote(&mut self, _env: &Env, a: &[Value]) -> Result<f64> {
        match self.kind {
            "FxRecPing" => Ok(1.0),
            _ => a
                .get(1)
                .and_then(Value::as_f64)
                .ok_or_else(|| fail("no duration")),
        }
    }

    fn run_outcome(&mut self, env: &Env, a: &[Value]) -> Result<Value> {
        match self.kind {
            "FxRec" => {
                jitter();
                self.wake = a[3].as_bool().unwrap_or(true);
                self.actual = a.get(4).and_then(Value::as_f64);
                Ok(a[2].clone())
            }
            "FxRecPing" => {
                jitter();
                Ok(json!("PONG"))
            }
            "FxRecFail" => {
                jitter();
                Err(fail("FxRecFail: run_outcome error (expected)"))
            }
            "FxRecWall" => {
                jitter();
                self.wake = a[2].as_bool().unwrap_or(true);
                Ok(a[1].clone())
            }
            "FxRecWallWait" => {
                self.w.add(json!(["dispatch", a[0]]));
                env.wait_preempt(None);
                jitter();
                Ok(json!("STOPPED"))
            }
            k => Err(fail(&format!("unknown recording fixture {k}"))),
        }
    }

    fn wake(&self) -> bool {
        self.wake
    }

    fn actual_duration(&self) -> Option<f64> {
        self.actual
    }

    fn on_preempt(&mut self, _env: &Env) -> Option<Notes> {
        if self.kind != "FxRecWallWait" {
            return None;
        }
        self.wake = false;
        json!({"note": "stopped"}).as_object().cloned()
    }
}

fn register_fixtures(d: &Dispatcher, w: &Arc<World>) {
    for kind in [
        "FxLog",
        "FxThen",
        "FxId",
        "FxFail",
        "FxLatch",
        "FxSwitchOff",
        "FxFinishFail",
        "FxSim",
        "FxSimCancel",
        "FxSimFinishFail",
    ] {
        let w = w.clone();
        d.register(kind, move || Fx { w: w.clone(), kind });
    }
    for kind in [
        "FxRec",
        "FxRecPing",
        "FxRecFail",
        "FxRecWall",
        "FxRecWallWait",
    ] {
        let w = w.clone();
        d.register_recording(kind, move || FxRec {
            w: w.clone(),
            kind,
            wake: true,
            actual: None,
        });
    }
}

fn make_dispatcher(kind: &str) -> Dispatcher {
    let b = Dispatcher::builder("fx").logger(loggers::discard());
    match kind {
        "queue" => b.build(),
        "cs" => b.cs().build(),
        "sim" => b.sim().build(),
        "sim-recording" => b.sim_recording().build(),
        "wall-recording" => b.wall_recording().build(),
        other => panic!("unknown dispatch {other}"),
    }
}

// -- expectations ---------------------------------------------------------

fn show(v: &Value) -> String {
    v.to_string()
}

fn index_of(trace: &[Value], e: &Value) -> Option<usize> {
    trace.iter().position(|t| same(t, e))
}

fn check_trace(trace: &[Value], exp: &Value) -> Option<String> {
    let t = Value::Array(trace.to_vec());
    if let Some(want) = exp.get("equals") {
        if !same(&t, want) {
            return Some(format!(
                "trace != expected\n  got:  {}\n  want: {}",
                show(&t),
                show(want)
            ));
        }
    }
    for e in exp
        .get("contains")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if index_of(trace, e).is_none() {
            return Some(format!("trace missing {} (trace: {})", show(e), show(&t)));
        }
    }
    for e in exp
        .get("absent")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if index_of(trace, e).is_some() {
            return Some(format!("trace has {} (trace: {})", show(e), show(&t)));
        }
    }
    for pair in exp
        .get("order")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let (x, y) = (&pair[0], &pair[1]);
        match (index_of(trace, x), index_of(trace, y)) {
            (Some(a), Some(b)) if a < b => {}
            _ => {
                return Some(format!(
                    "order {} < {} violated (trace: {})",
                    show(x),
                    show(y),
                    show(&t)
                ))
            }
        }
    }
    if let Some(n) = exp.get("length").and_then(Value::as_u64) {
        if trace.len() as u64 != n {
            return Some(format!(
                "trace length {} != {n} (trace: {})",
                trace.len(),
                show(&t)
            ));
        }
    }
    None
}

fn check_records(records: &[Value], exp: &Value) -> Option<String> {
    let empty = vec![];
    let want = exp
        .get("equals")
        .and_then(Value::as_array)
        .unwrap_or(&empty);
    if records.len() != want.len() {
        return Some(format!(
            "{} records, want {}: {}",
            records.len(),
            want.len(),
            show(&json!(records))
        ));
    }
    for (i, (r, w)) in records.iter().zip(want).enumerate() {
        for (k, v) in w.as_object().unwrap() {
            match k.as_str() {
                "$present" => {
                    for f in v.as_array().unwrap() {
                        if r.get(f.as_str().unwrap()).is_none() {
                            return Some(format!("record {i} lacks {f}: {}", show(r)));
                        }
                    }
                }
                "$absent" => {
                    for f in v.as_array().unwrap() {
                        if r.get(f.as_str().unwrap()).is_some() {
                            return Some(format!("record {i} has {f}: {}", show(r)));
                        }
                    }
                }
                _ => {
                    let got = r.get(k).cloned().unwrap_or(Value::Null);
                    if r.get(k).is_none() || !same(&got, v) {
                        return Some(format!(
                            "record {i} {k} = {}, want {}: {}",
                            show(&got),
                            show(v),
                            show(r)
                        ));
                    }
                }
            }
        }
    }
    None
}

// -- dispatch scenarios --------------------------------------------------

fn run_dispatch(sc: &Value) -> Option<String> {
    let w = Arc::new(World::default());
    let d = make_dispatcher(sc["dispatch"].as_str().unwrap());
    register_fixtures(&d, &w);
    let records = || d.recordings().map(|r| r.snapshot()).unwrap_or_default();
    let signature = || {
        (
            d.queue_len(),
            w.snapshot().len(),
            records().len(),
            d.live_events(),
            d.scheduled_events(),
        )
    };
    let settle = || -> Option<String> {
        let deadline = Instant::now() + Duration::from_secs(5);
        let (mut last, mut stable) = (signature(), 0);
        while Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
            let sig = signature();
            stable = if sig == last { stable + 1 } else { 0 };
            last = sig;
            if stable >= 15 && d.queue_len() == 0 {
                return None;
            }
        }
        Some(format!(
            "did not settle: queue, trace, records, live, scheduled = {last:?}"
        ))
    };
    let step = |st: &Value| -> Option<String> {
        jitter();
        match st["op"].as_str().unwrap() {
            "inject" => d.enqueue(
                st["items"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|i| i.as_array().unwrap().clone()),
            ),
            "settle" => return settle(),
            "release_latch" => w.open(&key_of(&st["key"])),
            "switch" => d.set_switch(st["on"].as_bool().unwrap()),
            "clear_cs_waits" => d.clear_cs_waits(st.get("key").and_then(Value::as_str)),
            "cancel" => {
                d.cancel(st["event_id"].as_u64().unwrap() as u32);
            }
            "expect" => {
                if let Some(t) = st.get("trace") {
                    if let Some(e) = check_trace(&w.snapshot(), t) {
                        return Some(e);
                    }
                }
                if let Some(r) = st.get("records") {
                    return check_records(&records(), r);
                }
            }
            op => return Some(format!("unknown op {op}")),
        }
        None
    };
    d.start();
    let mut err = None;
    for st in sc["steps"].as_array().unwrap() {
        err = step(st);
        if err.is_some() {
            break;
        }
    }
    // teardown
    w.open_all();
    d.clear_cs_waits(None);
    for id in d.running_recordings() {
        d.cancel(id);
    }
    d.stop();
    let deadline = Instant::now() + Duration::from_secs(2);
    while !d.is_stopped() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    if err.is_none() && !d.is_stopped() {
        err = Some("dispatcher did not stop".into());
    }
    err
}

// -- composite semaphore unit scenarios ------------------------------------

#[derive(Default)]
struct Waiter {
    done: Mutex<Option<std::result::Result<Value, String>>>,
    cv: Condvar,
}

impl Waiter {
    fn wait(&self, t: Duration) -> Option<std::result::Result<Value, String>> {
        let deadline = Instant::now() + t;
        let mut d = self.done.lock().unwrap();
        while d.is_none() {
            let now = Instant::now();
            if now >= deadline {
                return None;
            }
            d = self.cv.wait_timeout(d, deadline - now).unwrap().0;
        }
        d.clone()
    }
}

fn run_unit(sc: &Value) -> Option<String> {
    let keys: Vec<String> = sc["keys"]
        .as_array()
        .unwrap()
        .iter()
        .map(|k| k.as_str().unwrap().into())
        .collect();
    let cs = Arc::new(eventdispatch::CompositeSemaphore::new(keys));
    let mut waiters: HashMap<String, Arc<Waiter>> = HashMap::new();

    fn op(
        st: &Value,
        cs: &Arc<eventdispatch::CompositeSemaphore>,
        waiters: &mut HashMap<String, Arc<Waiter>>,
    ) -> Option<String> {
        match st["op"].as_str().unwrap() {
            "acquire" => {
                let id = st["id"].as_str().unwrap().to_string();
                let w = Arc::new(Waiter::default());
                let registered = Arc::new((Mutex::new(false), Condvar::new()));
                {
                    let (cs, w, registered, id) =
                        (cs.clone(), w.clone(), registered.clone(), id.clone());
                    std::thread::spawn(move || {
                        let r = cs.acquire(&id, || {
                            *registered.0.lock().unwrap() = true;
                            registered.1.notify_all();
                        });
                        *w.done.lock().unwrap() = Some(r.map_err(|e| e.to_string()));
                        w.cv.notify_all();
                        registered.1.notify_all();
                    });
                }
                let deadline = Instant::now() + Duration::from_secs(5);
                {
                    let mut r = registered.0.lock().unwrap();
                    while !*r && w.done.lock().unwrap().is_none() && Instant::now() < deadline {
                        r = registered
                            .1
                            .wait_timeout(r, Duration::from_millis(10))
                            .unwrap()
                            .0;
                    }
                }
                let failed = matches!(*w.done.lock().unwrap(), Some(Err(_)));
                if st.get("expect_error").and_then(Value::as_bool) == Some(true) {
                    return (!failed).then(|| format!("acquire {id} should fail"));
                }
                if failed {
                    return Some(format!("acquire {id} failed"));
                }
                if !*registered.0.lock().unwrap() {
                    return Some(format!("acquire {id} did not register"));
                }
                waiters.insert(id, w);
            }
            "release" => cs.release(st["key"].as_str().unwrap(), st.get("status").cloned()),
            "add_left" => cs.add_left(st["key"].as_str().unwrap()),
            "clear_left" => cs.clear_left(st["key"].as_str().unwrap()),
            "forget" => {
                waiters.remove(st["id"].as_str().unwrap());
            }
            "repeat" => {
                for _ in 0..st["n"].as_u64().unwrap() {
                    for s in st["steps"].as_array().unwrap() {
                        if let Some(e) = op(s, cs, waiters) {
                            return Some(e);
                        }
                    }
                }
            }
            "expect" => {
                for id in st
                    .get("released")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    let id = id.as_str().unwrap();
                    let Some(Ok(status)) = waiters[id].wait(Duration::from_millis(200)) else {
                        return Some(format!("{id} not released"));
                    };
                    if let Some(want) = st.get("status") {
                        if !same(&status, want) {
                            return Some(format!("{id} status {status}, want {want}"));
                        }
                    }
                }
                for id in st
                    .get("waiting")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    let id = id.as_str().unwrap();
                    if waiters[id].wait(Duration::from_millis(20)).is_some() {
                        return Some(format!("{id} released early"));
                    }
                }
            }
            other => return Some(format!("unknown op {other}")),
        }
        None
    }

    let mut err = None;
    for st in sc["steps"].as_array().unwrap() {
        err = op(st, &cs, &mut waiters);
        if err.is_some() {
            break;
        }
    }
    cs.release_all(Value::Null); // unblock anything left waiting
    err
}

// -- main ---------------------------------------------------------------

fn scenario_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for e in std::fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        if p.is_dir() {
            scenario_files(&p, out);
        } else if p.extension().is_some_and(|x| x == "json") {
            out.push(p);
        }
    }
}

#[test]
fn conformance() {
    let env = |k: &str| std::env::var(k).ok();
    let spec = env("ED_SPEC")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("spec"));
    let stress: u32 = env("ED_STRESS").and_then(|s| s.parse().ok()).unwrap_or(0);
    let seed = env("ED_SEED").unwrap_or_else(|| "1".into());
    let max_delay: u64 = env("ED_MAXDELAY").and_then(|s| s.parse().ok()).unwrap_or(5);
    let only = env("ED_ONLY").unwrap_or_default();
    let verbose = env("ED_VERBOSE").is_some();

    let root = spec.join("conformance").join("scenarios");
    assert!(
        root.is_dir(),
        "no spec at {} (git submodule update --init)",
        root.display()
    );
    let mut files = Vec::new();
    scenario_files(&root, &mut files);
    let mut scenarios: Vec<Value> = files
        .iter()
        .map(|f| serde_json::from_str(&std::fs::read_to_string(f).unwrap()).unwrap())
        .collect();
    scenarios.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));

    *STRESS.lock().unwrap() = (stress, max_delay);
    if stress > 0 {
        handoff::set_hook(Some(Arc::new(|_| jitter())));
    }
    let (mut passed, mut skipped, mut expected) = (0, 0, 0);
    let mut failures = Vec::new();
    for sc in &scenarios {
        let id = sc["id"].as_str().unwrap();
        if !id.starts_with(&only) {
            continue;
        }
        if !IMPLEMENTED.contains(&sc["profile"].as_str().unwrap_or("")) {
            skipped += 1;
            continue;
        }
        let divergent = sc.get("divergences").and_then(|d| d.get(ME)).is_some();
        let mut err = None;
        for rep in 0..stress.max(1) {
            *RNG.lock().unwrap() = fnv(&format!("{seed}:{id}:{rep}"));
            err = if sc.get("unit").and_then(Value::as_str) == Some("composite_semaphore") {
                run_unit(sc)
            } else {
                run_dispatch(sc)
            };
            if let Some(e) = &err {
                if stress > 0 {
                    err = Some(format!("rep {rep} (seed {seed}): {e}"));
                }
                break;
            }
        }
        match (divergent, err) {
            (true, Some(_)) => {
                expected += 1;
                println!("xfail {id}");
            }
            (true, None) => failures.push(format!(
                "{id}: listed as a divergence but passes; remove the entry"
            )),
            (false, Some(e)) => {
                println!("FAIL  {id}");
                failures.push(format!("{id}: {e}"));
            }
            (false, None) => {
                passed += 1;
                if verbose {
                    println!("ok    {id}");
                }
            }
        }
    }
    handoff::set_hook(None);
    println!(
        "\nrust: {passed} passed, {} failed, {expected} expected failures, {skipped} skipped (profile not claimed){}",
        failures.len(),
        if stress > 0 { format!("; stress {stress} reps, seed {seed}") } else { String::new() }
    );
    assert!(failures.is_empty(), "\n{}", failures.join("\n\n"));
}
