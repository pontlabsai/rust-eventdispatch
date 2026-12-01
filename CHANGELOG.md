# Changelog

## 0.3.0

First release. Implements eventdispatch spec 0.3: base (core, queue, cs),
sim and recording.

- Each event runs on its own thread; standard library only, no async runtime.
- Queue items are `serde_json::Value` lists; `item!` builds one.
- Passes all 52 conformance scenarios of the claimed profiles, including
  under stress.
