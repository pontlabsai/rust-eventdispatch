# eventdispatch (Rust)

Rust implementation of [eventdispatch](https://github.com/pontlabsai/eventdispatch-spec):
work runs as **Events**, each constructed from a serialized queue item,
dispatched on its own thread, and finished. Only an event's `finish`
decides what is dispatched next.

**eventdispatch spec v0.3: base, sim, recording.** Crate versions 0.3.x
implement spec 0.3.

Threads and channels from the standard library: no async runtime, so it
works in any program, async or not. The one dependency is `serde_json`,
because queue items are JSON values.

## Install

1. **Package:** [`eventdispatch` on crates.io](https://crates.io/crates/eventdispatch) (Rust 1.70+).
2. **Install:** `cargo add eventdispatch`.
3. **Use:** `use eventdispatch::{item, Dispatcher, Env, Event, Result, Value};`.
4. **Other languages:** [Python](https://github.com/pontlabsai/python-eventdispatch) · [ROS 2](https://github.com/pontlabsai/ros2_eventdispatch) · [Go](https://github.com/pontlabsai/go-eventdispatch) · [Kotlin](https://github.com/pontlabsai/kotlin-eventdispatch) · [TypeScript](https://github.com/pontlabsai/typescript-eventdispatch); all follow the [spec](https://github.com/pontlabsai/eventdispatch-spec).

## Example

```rust
use std::sync::mpsc;
use eventdispatch::{item, Dispatcher, Env, Event, Result, Value};

// Greet prints, then hands off to the next event.
struct Greet;
impl Event for Greet {
    fn dispatch(&mut self, _env: &Env, args: &[Value]) -> Result<()> {
        println!("hello, {}", args[0].as_str().unwrap_or_default());
        Ok(())
    }
    fn finish(&mut self, env: &Env, args: &[Value]) -> Result<()> {
        env.enqueue([item!("Bye", args[0])]);
        Ok(())
    }
}

struct Bye(mpsc::SyncSender<String>);
impl Event for Bye {
    fn dispatch(&mut self, _env: &Env, _args: &[Value]) -> Result<()> {
        Ok(())
    }
    fn finish(&mut self, _env: &Env, args: &[Value]) -> Result<()> {
        self.0.send(format!("bye, {}", args[0].as_str().unwrap_or_default()))?;
        Ok(())
    }
}

let (tx, rx) = mpsc::sync_channel(1);
let d = Dispatcher::builder("main").cs().build();
d.register("Greet", || Greet);
d.register("Bye", move || Bye(tx.clone()));
d.start();

// waits for a round of "a" and "b", then runs Greet
d.enqueue([item!("CSWait", "a,b", "main", "Greet", "world")]);
d.enqueue([item!("CSRelease", "a,b", 0, 0)]);

assert_eq!(rx.recv().unwrap(), "bye, world");
d.stop();
d.join();
```

## Concepts

1. **Item**: `Vec<Value>` of `[name, arg1, ...]` (JSON values); `item!(name, args...)` builds one.
2. **Event**: `dispatch(env, args)` does the work on the event's own thread;
   `finish(env, args)` runs when it returns and enqueues what is next.
   An error or panic in `dispatch` releases the event without `finish`;
   one in `finish` is logged and the dispatcher carries on.
3. **Dispatcher**: `Dispatcher::new(name)` or `Dispatcher::builder(name)`; then `register`,
   `start`, `enqueue`, `stop`, `join`. While `set_switch(false)` is in effect, items are dropped.
4. **CS** (`.cs()`): `CSWait` holds a pending item until every one of its
   lefts has been released by `CSRelease`. `clear_cs_waits(None)` releases
   waits without their pending items.
5. **Clockless**: nothing in the base profile waits on a timer.

## Sim clock

`.sim()` runs events on a simulated clock that moves only when an event
completes. An event's `quote` returns its duration; its `finish` runs at
completion time, in completion-time order with ties in quote order, so a
run is deterministic.

```rust
use std::sync::{Arc, Mutex};
use eventdispatch::{item, Dispatcher, Env, Event, Result, Value};

struct Move(Arc<Mutex<Vec<String>>>);
impl Event for Move {
    fn dispatch(&mut self, _: &Env, _: &[Value]) -> Result<()> { Ok(()) }
    fn quote(&mut self, _: &Env, args: &[Value]) -> Result<f64> {
        Ok(args[1].as_f64().unwrap())
    }
    fn finish(&mut self, env: &Env, args: &[Value]) -> Result<()> {
        self.0.lock().unwrap().push(format!("{}@{}", args[0].as_str().unwrap(), env.now().unwrap()));
        Ok(())
    }
}

let seen = Arc::new(Mutex::new(Vec::new()));
let sim = Dispatcher::builder("sim").sim().build();
let s = seen.clone();
sim.register("Move", move || Move(s.clone()));
sim.start();
sim.enqueue([item!("Move", "a", 3), item!("Move", "b", 1)]);
while sim.queue_len() + sim.scheduled_events() + sim.live_events() > 0 || seen.lock().unwrap().len() < 2 {
    std::thread::sleep(std::time::Duration::from_millis(1));
}
assert_eq!(*seen.lock().unwrap(), ["b@1", "a@3"]);
sim.stop();
```

`cancel(event_id)` removes a scheduled completion. `.step_world(f)` attaches
an engine that steps its world before each completion.

## Recording

Implement `RecordingEvent` and register it with `register_recording`:
`quote` returns the duration, `run_outcome` does the work and returns the
outcome, and `wake` marks records that need attention. Build the
dispatcher with `.sim_recording()` or `.wall_recording()`; a record per
completion is written to `recordings()`, and `take()` returns everything
buffered. On the wall clock, `cancel(event_id)` asks the event to stop
(`env.wait_preempt`, `env.preempt_requested`), and its PREEMPTED record is
written when it returns.

## Tests

The spec is a git submodule at `spec/`:

```bash
git submodule update --init
cargo test                                                    # unit, conformance, README examples
ED_STRESS=10 ED_SEED=1 cargo test --release --test conformance -- --nocapture
```

`handoff::set_hook` is the seam the stress mode uses: the hook runs wherever
work moves between threads, and random delays there must never change an
outcome.

## License

Apache-2.0
