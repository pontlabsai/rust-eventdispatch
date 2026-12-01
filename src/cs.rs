//! The CS level (spec trunk.md#csbqcved, cs.md): `CSBQCVED`, `CSWait`,
//! `CSRelease`.

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use serde_json::{json, Value};

use crate::event::{handoff, Blackboard, Event, EventType, Item, Level, Result};
use crate::semaphore::CompositeSemaphore;
use crate::trunk::{queue_do_dispatch, BlackboardQueueCVED, Trunk, TrunkExt};

/// The status a cleared CS wait is released with; its CSWait enqueues nothing (spec cs.md#clear).
pub const CLEARED_STATUS: i64 = -1;

/// The blackboard key of the CS state (the reference's `volatile`).
pub const VOLATILE_KEY: &str = "volatile";

/// Normalizes a lefts string: split on `,`, deduplicated, sorted (spec cs.md#lefts).
/// Returns the lefts and the identifier.
pub fn parse_lefts(s: &str) -> (Vec<String>, String) {
    let mut lefts: Vec<String> = s.split(',').map(str::to_string).collect();
    lefts.sort();
    lefts.dedup();
    let identifier = lefts.join(",");
    (lefts, identifier)
}

#[derive(Default)]
struct Inner {
    registry: HashMap<String, Arc<CompositeSemaphore>>, // left -> semaphore (cs_registry)
    users: HashMap<usize, usize>,                       // CSWaits using each semaphore (by address)
    ids: HashSet<String>,                               // identifiers of live CSWaits (cs_set)
    pending: HashMap<String, usize>, // dispatched CSWaits not yet waiting (cs_pending)
}

/// The CS registry, kept on the blackboard under [`VOLATILE_KEY`] and
/// shared by every CS dispatch on that blackboard.
#[derive(Default)]
pub struct CsState {
    inner: Mutex<Inner>,
    changed: Condvar, // cs_cv
}

impl CsState {
    /// Counts one CSWait on `identifier` as waiting (or as never going to), and wakes the gate.
    fn registered(&self, identifier: &str) {
        let mut g = self.inner.lock().unwrap();
        match g.pending.get_mut(identifier) {
            Some(n) if *n > 1 => *n -= 1,
            Some(_) => {
                g.pending.remove(identifier);
            }
            None => {}
        }
        drop(g);
        self.changed.notify_all();
    }

    /// The CS partition (the reference's `_dispatch_cs_waits`): takes the
    /// queue's CSWaits out, rejects overlapping ones, and dispatches the
    /// rest on the threaded vehicle (the queue level's `do_dispatch`,
    /// never an override). Returns the accepted identifiers.
    pub fn dispatch_cs_waits(
        &self,
        this: &dyn Trunk,
        blackboard: &Blackboard,
        queue: &mut Vec<Item>,
    ) -> Vec<String> {
        let mut accepted: Vec<(Item, String)> = Vec::new();
        let mut rest = Vec::new();
        {
            let mut g = self.inner.lock().unwrap();
            let mut claimed: HashSet<String> = HashSet::new();
            let mut batch_ids: HashSet<String> = HashSet::new();
            for it in std::mem::take(queue) {
                if it.first().and_then(Value::as_str) != Some("CSWait") {
                    rest.push(it);
                    continue;
                }
                let Some(raw) = it.get(1).and_then(Value::as_str) else {
                    this.core().log(
                        Level::Warn,
                        &format!("malformed CSWait {}", Value::Array(it.clone())),
                    );
                    continue;
                };
                let (lefts, identifier) = parse_lefts(raw);
                if g.ids.contains(&identifier) || batch_ids.contains(&identifier) {
                    // exactly the same lefts: joins
                } else if lefts
                    .iter()
                    .any(|l| g.registry.contains_key(l) || claimed.contains(l))
                {
                    this.core().log(
                        Level::Warn,
                        &format!("left overlap caught, rejecting CSWait {identifier}"),
                    );
                    continue;
                } else {
                    claimed.extend(lefts.iter().cloned());
                    batch_ids.insert(identifier.clone());
                }
                accepted.push((it, identifier));
            }
            for (_, id) in &accepted {
                *g.pending.entry(id.clone()).or_insert(0) += 1;
            }
        }
        *queue = rest;
        let mut ids = Vec::new();
        for (it, id) in accepted {
            if let Err(e) = queue_do_dispatch(this, blackboard, &it) {
                this.core().log(
                    Level::Warn,
                    &format!("failed dispatch {}: {e}", Value::Array(it)),
                );
                self.registered(&id); // never started: it will never register
            }
            ids.push(id);
        }
        ids
    }

    /// Whether any of these identifiers has a CSWait not yet waiting.
    pub fn outstanding(&self, ids: &[String]) -> bool {
        let g = self.inner.lock().unwrap();
        ids.iter()
            .any(|id| g.pending.get(id).copied().unwrap_or(0) > 0)
    }

    /// Blocks until none of these identifiers has a CSWait not yet waiting.
    pub(crate) fn wait_registered(&self, ids: &[String]) {
        let mut g = self.inner.lock().unwrap();
        while ids
            .iter()
            .any(|id| g.pending.get(id).copied().unwrap_or(0) > 0)
        {
            g = self.changed.wait(g).unwrap();
        }
    }

    /// Waits for a registration, or `timeout`.
    pub(crate) fn wait_changed(&self, timeout: Duration) {
        let g = self.inner.lock().unwrap();
        let _ = self.changed.wait_timeout(g, timeout).unwrap();
    }

    /// Releases waiting CSWaits with [`CLEARED_STATUS`]: all, or those on left `key`'s semaphore.
    pub fn clear(&self, key: Option<&str>) {
        let sems: Vec<Arc<CompositeSemaphore>> = {
            let g = self.inner.lock().unwrap();
            let mut seen = HashSet::new();
            g.registry
                .iter()
                .filter(|(left, _)| key.map_or(true, |k| k == left.as_str()))
                .filter(|(_, s)| seen.insert(Arc::as_ptr(s)))
                .map(|(_, s)| s.clone())
                .collect()
        };
        for s in sems {
            s.release_all(json!(CLEARED_STATUS));
        }
    }

    /// The composite semaphore registered for `left`, if any.
    pub fn semaphore(&self, left: &str) -> Option<Arc<CompositeSemaphore>> {
        self.inner.lock().unwrap().registry.get(left).cloned()
    }
}

// ---------------------------------------------------------------------------
// CSBQCVED

/// The CS level (spec trunk.md#csbqcved): the reference's
/// `CSBQCVED(blackboard, name)`. Registers `CSWait` and `CSRelease` on the
/// blackboard if they are not there.
pub struct CSBQCVED {
    queue: BlackboardQueueCVED,
    cs: Arc<CsState>,
}

impl CSBQCVED {
    pub fn new(blackboard: Arc<Blackboard>, name: &str) -> Self {
        let cs = blackboard.get_or_insert(VOLATILE_KEY, CsState::default);
        if !blackboard.contains("CSWait") {
            blackboard.register::<CSWait>("CSWait");
        }
        if !blackboard.contains("CSRelease") {
            blackboard.register::<CSRelease>("CSRelease");
        }
        CSBQCVED {
            queue: BlackboardQueueCVED::new(blackboard, name),
            cs,
        }
    }
}

impl Trunk for CSBQCVED {
    fn base(&self) -> &dyn Trunk {
        &self.queue
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn cs_state(&self) -> Option<Arc<CsState>> {
        Some(self.cs.clone())
    }

    /// The CS gate: this cycle's CSWaits dispatch first, and the rest of the
    /// queue waits until every accepted one is waiting on its semaphore.
    fn prior_cb(&self, blackboard: &Blackboard, queue: &mut Vec<Item>) -> bool {
        handoff::at("gate");
        let ids = self
            .cs
            .dispatch_cs_waits(&*self.core().this(), blackboard, queue);
        handoff::at("gate.wait");
        self.cs.wait_registered(&ids);
        handoff::at("gate.open");
        true
    }

    fn clear_cs_waits(&self, _: &Blackboard, key: Option<&str>) {
        self.cs.clear(key);
    }
}

// ---------------------------------------------------------------------------
// CSWait and CSRelease

fn cs_of(ed: &dyn Trunk) -> Result<Arc<CsState>> {
    ed.cs_state()
        .ok_or_else(|| "this dispatch has no CS (a CSBQCVED level)".into())
}

/// Holds a pending item until every one of its lefts has been released
/// (spec cs.md#cswait). Item: `["CSWait", lefts, requester, <pending item...>]`.
pub struct CSWait {
    event_id: u32,
    lefts: Vec<String>,
    identifier: String,
    sem: Option<Arc<CompositeSemaphore>>,
    status: Option<Value>,
    cleaned: bool,
}

impl EventType for CSWait {
    fn new(event_id: u32, _: Arc<Blackboard>) -> Self {
        CSWait {
            event_id,
            lefts: Vec::new(),
            identifier: String::new(),
            sem: None,
            status: None,
            cleaned: false,
        }
    }
}

impl CSWait {
    fn wait(
        &mut self,
        ed: &dyn Trunk,
        args: &[Value],
        s: &CsState,
        signal: &dyn Fn(),
    ) -> Result<()> {
        if args.len() < 2 {
            return Err("CSWait: want lefts, requester, pending item".into());
        }
        let requester = match &args[1] {
            Value::String(r) => r.clone(),
            other => other.to_string(),
        };
        // join or create, in one step; take a share until cleanup
        let sem = {
            let mut g = s.inner.lock().unwrap();
            let joined = if g.ids.contains(&self.identifier) {
                g.registry.get(&self.lefts[0]).cloned()
            } else {
                None
            };
            let sem = joined.unwrap_or_else(|| {
                let sem = Arc::new(CompositeSemaphore::new(self.lefts.iter().cloned()));
                g.ids.insert(self.identifier.clone());
                for l in &self.lefts {
                    g.registry.insert(l.clone(), sem.clone());
                }
                sem
            });
            *g.users.entry(Arc::as_ptr(&sem) as usize).or_insert(0) += 1;
            sem
        };
        self.sem = Some(sem.clone());
        match sem.acquire(&requester, signal) {
            Ok(status) => {
                self.status = Some(status);
                Ok(())
            }
            Err(e) => {
                self.cleanup(ed);
                Err(e.into())
            }
        }
    }

    /// Gives back this CSWait's share (once); the last user removes the registration.
    fn cleanup(&mut self, ed: &dyn Trunk) {
        if self.cleaned {
            return;
        }
        let Some(sem) = self.sem.clone() else { return };
        self.cleaned = true;
        handoff::at("cswait.cleanup");
        let Ok(s) = cs_of(ed) else { return };
        let mut g = s.inner.lock().unwrap();
        let key = Arc::as_ptr(&sem) as usize;
        let users = g.users.get_mut(&key).map(|n| {
            *n -= 1;
            *n
        });
        if users.unwrap_or(0) > 0 {
            return; // a later CSWait still uses it
        }
        g.users.remove(&key);
        let owned = g
            .registry
            .get(&self.lefts[0])
            .is_some_and(|r| Arc::ptr_eq(r, &sem));
        for l in &self.lefts {
            if g.registry.get(l).is_some_and(|r| Arc::ptr_eq(r, &sem)) {
                g.registry.remove(l);
            }
        }
        if owned {
            g.ids.remove(&self.identifier);
        }
    }
}

impl Event for CSWait {
    fn get_id(&self) -> u32 {
        self.event_id
    }

    fn dispatch(&mut self, ed: &dyn Trunk, args: &[Value]) -> Result<Option<f64>> {
        let s = cs_of(ed)?;
        if let Some(raw) = args.first().and_then(Value::as_str) {
            (self.lefts, self.identifier) = parse_lefts(raw);
        }
        let signalled = std::cell::Cell::new(false);
        let ident = self.identifier.clone();
        let signal = || {
            if !signalled.replace(true) {
                s.registered(&ident);
                if let Some(q) = ed.queue_level() {
                    q.notify();
                }
            }
        };
        let res = if self.lefts.is_empty() {
            Err("CSWait: lefts is not a string".into())
        } else {
            self.wait(ed, args, &s, &signal)
        };
        signal(); // however dispatch ends, the gate must not wait for it
        res.map(|_| None)
    }

    fn finish(&mut self, ed: &dyn Trunk, args: &[Value]) -> Result<()> {
        self.cleanup(ed);
        if self.status.as_ref().and_then(Value::as_i64) == Some(CLEARED_STATUS) {
            return Ok(());
        }
        ed.enqueue([args[2..].to_vec()]);
        Ok(())
    }
}

/// Releases lefts (spec cs.md#csrelease). Item: `["CSRelease", lefts, <unused>, status]`.
pub struct CSRelease {
    event_id: u32,
}

impl EventType for CSRelease {
    fn new(event_id: u32, _: Arc<Blackboard>) -> Self {
        CSRelease { event_id }
    }
}

impl Event for CSRelease {
    fn get_id(&self) -> u32 {
        self.event_id
    }

    fn dispatch(&mut self, ed: &dyn Trunk, args: &[Value]) -> Result<Option<f64>> {
        let s = cs_of(ed)?;
        if args.len() != 3 {
            return Err(format!("CSRelease: want 3 arguments, got {}", args.len()).into());
        }
        let raw = args[0].as_str().ok_or("CSRelease: lefts is not a string")?;
        let status = &args[2];
        if !(status.is_i64() || status.is_u64()) {
            return Err(format!("CSRelease: status {status} is not an integer").into());
        }
        handoff::at("semaphore.release");
        let (lefts, _) = parse_lefts(raw);
        let g = s.inner.lock().unwrap();
        for l in &lefts {
            if let Some(sem) = g.registry.get(l) {
                sem.release_now(l, Some(status.clone()));
            }
        }
        Ok(None)
    }

    fn finish(&mut self, _: &dyn Trunk, _: &[Value]) -> Result<()> {
        Ok(())
    }
}
