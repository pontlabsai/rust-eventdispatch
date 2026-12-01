# eventdispatch (Rust)

Rust implementation of [eventdispatch](https://github.com/pontlabsai/eventdispatch-spec):
work runs as **Events**, each constructed from a serialized queue item,
dispatched on its own thread, and finished. Only an event's `finish`
decides what is dispatched next.

**eventdispatch spec v0.3: base, sim, recording.** Crate versions 0.3.x
implement spec 0.3. Threads from the standard library, no async runtime;
queue items are JSON values (`serde_json`, the one dependency).

## Install

1. **Package:** [`eventdispatch` on crates.io](https://crates.io/crates/eventdispatch) (Rust 1.70+).
2. **Install:** `cargo add eventdispatch`.
3. **Use:** `use eventdispatch::{bind, item, Blackboard, Event, EventType, Trunk, TrunkExt, CSBQCVED};`.
4. **Other languages:** [Python](https://github.com/pontlabsai/python-eventdispatch) · [ROS 2](https://github.com/pontlabsai/ros2_eventdispatch) · [Go](https://github.com/pontlabsai/go-eventdispatch) · [Kotlin](https://github.com/pontlabsai/kotlin-eventdispatch) · [TypeScript](https://github.com/pontlabsai/typescript-eventdispatch) · [C++](https://github.com/pontlabsai/cpp-eventdispatch); all follow the [spec](https://github.com/pontlabsai/eventdispatch-spec).

## The trunk

The same chain, names and hooks as python-eventdispatch
([spec: trunk](https://github.com/pontlabsai/eventdispatch-spec/blob/main/spec/trunk.md)):

| Level | Extends | Adds |
|---|---|---|
| `EventDispatch` | | dispatch / finish, event ids, the dispatch switch |
| `BlackboardQueueCVED` | `EventDispatch` | `<name>_queue` and the drain loop, `run` |
| `CSBQCVED` | `BlackboardQueueCVED` | CSWait / CSRelease and the CS gate |
| `SimClockCSBQCVED` | `CSBQCVED` | the simulated clock |
| `SimClockRecordingDispatch` | `SimClockCSBQCVED` | records, on the sim clock |
| `WallClockRecordingDispatch` | `CSBQCVED` | records, on the wall clock |

Every level implements the `Trunk` trait, whose methods are the
reference's hooks: `dispatch`, `dispatch_finish`, `reserve_event_id`,
`idle`, `prior_cb`, `drain`, `do_dispatch`, `post_cb`, `after_drain`,
`step_world`, `cancel`, `now`. Rust has no inheritance, so each level holds
the level it extends, and a hook it does not define goes to that level.
Build a level, or your own branch of one, with `bind`.

## Example

```rust
use std::sync::{mpsc, Arc, Mutex};
use eventdispatch::{bind, item, Blackboard, Event, EventType, Result, Trunk, TrunkExt, Value, CSBQCVED};

// Greet logs, then hands off to Bye.
struct Greet(u32);
impl EventType for Greet {
    fn new(event_id: u32, _blackboard: Arc<Blackboard>) -> Self { Greet(event_id) }
}
impl Event for Greet {
    fn get_id(&self) -> u32 { self.0 }
    fn dispatch(&mut self, _ed: &dyn Trunk, args: &[Value]) -> Result<Option<f64>> {
        println!("hello, {}", args[0].as_str().unwrap_or_default());
        Ok(None)
    }
    fn finish(&mut self, ed: &dyn Trunk, args: &[Value]) -> Result<()> {
        ed.enqueue([item!("Bye", args[0])]);
        Ok(())
    }
}

// Bye reports to whoever left a channel on the blackboard.
struct Bye(u32);
impl EventType for Bye {
    fn new(event_id: u32, _blackboard: Arc<Blackboard>) -> Self { Bye(event_id) }
}
impl Event for Bye {
    fn get_id(&self) -> u32 { self.0 }
    fn dispatch(&mut self, _: &dyn Trunk, _: &[Value]) -> Result<Option<f64>> { Ok(None) }
    fn finish(&mut self, ed: &dyn Trunk, args: &[Value]) -> Result<()> {
        let tx = ed.blackboard().get::<Mutex<mpsc::Sender<String>>>("done").unwrap();
        tx.lock().unwrap().send(format!("bye, {}", args[0].as_str().unwrap_or_default()))?;
        Ok(())
    }
}

let bb = Blackboard::new();
bb.register::<Greet>("Greet");                 // the blackboard is the registry
bb.register::<Bye>("Bye");
let (tx, rx) = mpsc::channel::<String>();
bb.set("done", Mutex::new(tx));

let ed = bind(CSBQCVED::new(bb.clone(), "main"));
let running = ed.start();                      // run() on a thread

// waits for a round of "a" and "b", then runs Greet
ed.enqueue([item!("CSWait", "a,b", "main", "Greet", "world")]);
ed.enqueue([item!("CSRelease", "a,b", 0, 0)]);

assert_eq!(rx.recv().unwrap(), "bye, world");
ed.stop();
running.join().unwrap();
```

## A branch

Extend any level by holding it and overriding hooks; the level's own
version is `self.base().hook(...)`, the reference's `super()`:

```rust
use std::any::Any;
use std::sync::atomic::{AtomicUsize, Ordering};
use eventdispatch::{bind, Blackboard, Item, Trunk, CSBQCVED};

/// A CS dispatch that counts its drain cycles.
struct Counted {
    inner: CSBQCVED,
    cycles: AtomicUsize,
}

impl Trunk for Counted {
    fn base(&self) -> &dyn Trunk { &self.inner }
    fn as_any(&self) -> &dyn Any { self }

    fn post_cb(&self, blackboard: &Blackboard, queue: &mut Vec<Item>) {
        self.cycles.fetch_add(1, Ordering::SeqCst);
        self.base().post_cb(blackboard, queue) // super().post_cb(...)
    }
}

let ed = bind(Counted { inner: CSBQCVED::new(Blackboard::new(), "main"), cycles: AtomicUsize::new(0) });
assert!(ed.cs_state().is_some()); // everything else is CSBQCVED's
```

## Sim clock

`SimClockCSBQCVED` runs events on a simulated clock that moves only when an
event completes. On it, an event's `dispatch` returns its duration
(`Some(d)`) and `finish` runs at completion time, in completion-time order
with ties in quote order, so a run is deterministic. A branch that steps
an engine overrides `step_world(from, to)` (and `engine_attached`).

## Recording

Implement `RecordingEvent` too (`run_outcome`, `on_preempt`, `wake`,
`actual_duration`, `preempt`), with `as_recording` returning `Some(self)`
and `deserialize` set to `recording_deserialize`. `SimClockRecordingDispatch`
and `WallClockRecordingDispatch` write a record per completion to the
`recordings` key on the blackboard (a `RecordingLog`).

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
