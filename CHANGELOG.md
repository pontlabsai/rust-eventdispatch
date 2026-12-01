# Changelog

## 0.3.3

First release. Implements eventdispatch spec 0.3.3: base (core, queue, cs),
sim and recording, on the trunk.

- The trunk, with python-eventdispatch's names: `EventDispatch`,
  `BlackboardQueueCVED`, `CSBQCVED`, `SimClockCSBQCVED`,
  `SimClockRecordingDispatch`, `WallClockRecordingDispatch`. Every level
  implements `Trunk`, whose methods are the reference's hooks; a branch
  holds a level and overrides hooks; `bind` builds either.
- The reference's event interface: `EventType::new(event_id, blackboard)`
  and `deserialize(ed, blackboard, tokens)`; `Event::get_id`, `dispatch`
  (returning the duration on the sim clock) and `finish`.
- The blackboard is the registry and holds `<name>_queue`, `<name>_cv`,
  `<name>_hb` and `<name>_dispatch`; `run(blackboard)` is the drain loop.
- Each event runs on its own thread; standard library only, no async
  runtime. Queue items are `serde_json::Value` lists; `item!` builds one.
- Passes all 58 conformance scenarios of the claimed profiles, including
  the trunk branches, also under stress.
