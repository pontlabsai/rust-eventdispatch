//! CSWait and CSRelease (spec cs.md), and the CS gate (spec queue.md#cs-gate).

use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Condvar, Mutex};

use serde_json::{json, Value};

use crate::dispatcher::Dispatcher;
use crate::event::{handoff, Env, Event, Item, Result};
use crate::semaphore::CompositeSemaphore;

/// The status a cleared CS wait is released with; its CSWait enqueues nothing (spec cs.md#clear).
pub const CLEARED_STATUS: i64 = -1;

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
    registry: HashMap<String, Arc<CompositeSemaphore>>, // left -> semaphore
    users: HashMap<usize, usize>,                       // CSWaits using each semaphore (by address)
    ids: HashSet<String>,                               // identifiers of live CSWaits
    pending: HashMap<String, usize>,                    // dispatched CSWaits not yet waiting
}

/// A dispatcher's CS registry.
#[derive(Default)]
pub(crate) struct CsState {
    inner: Mutex<Inner>,
    changed: Condvar,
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

    /// Takes the batch's CSWaits out, rejects overlapping ones and
    /// dispatches the rest. Returns the accepted identifiers and the
    /// remaining items.
    pub(crate) fn dispatch_waits(
        &self,
        d: &Dispatcher,
        batch: Vec<Item>,
    ) -> (Vec<String>, Vec<Item>) {
        let mut accepted: Vec<(Item, String)> = Vec::new();
        let mut rest = Vec::new();
        {
            let mut g = self.inner.lock().unwrap();
            let mut claimed: HashSet<String> = HashSet::new(); // lefts of CSWaits accepted in this batch
            let mut batch_ids: HashSet<String> = HashSet::new(); // their identifiers
            for it in batch {
                if it.first().and_then(Value::as_str) != Some("CSWait") {
                    rest.push(it);
                    continue;
                }
                let Some(raw) = it.get(1).and_then(Value::as_str) else {
                    d.warn(&format!("malformed CSWait {}", Value::Array(it.clone())));
                    continue;
                };
                let (lefts, identifier) = parse_lefts(raw);
                if g.ids.contains(&identifier) || batch_ids.contains(&identifier) {
                    // exactly the same lefts: joins
                } else if lefts
                    .iter()
                    .any(|l| g.registry.contains_key(l) || claimed.contains(l))
                {
                    d.warn(&format!(
                        "CSWait {identifier} overlaps a live CSWait, rejected"
                    ));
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
        let mut expected = Vec::new();
        for (it, id) in accepted {
            if !d.dispatch_item(it) {
                self.registered(&id); // never started: never waits
            }
            expected.push(id);
        }
        (expected, rest)
    }

    /// Whether any of these identifiers has a CSWait not yet waiting.
    pub(crate) fn outstanding(&self, expected: &[String]) -> bool {
        let g = self.inner.lock().unwrap();
        expected
            .iter()
            .any(|id| g.pending.get(id).copied().unwrap_or(0) > 0)
    }

    /// The gate: dispatch the CSWaits, then wait until every accepted one is waiting.
    pub(crate) fn gate(&self, d: &Dispatcher, batch: Vec<Item>) -> Vec<Item> {
        handoff::at("gate");
        let (expected, rest) = self.dispatch_waits(d, batch);
        handoff::at("gate.wait");
        // judged by pending counts, never by registration, which cleanup empties
        let mut g = self.inner.lock().unwrap();
        while expected
            .iter()
            .any(|id| g.pending.get(id).copied().unwrap_or(0) > 0)
        {
            g = self.changed.wait(g).unwrap();
        }
        drop(g);
        handoff::at("gate.open");
        rest
    }

    /// Releases waiting CSWaits with [`CLEARED_STATUS`]: all, or those on left `key`'s semaphore.
    pub(crate) fn clear(&self, key: Option<&str>) {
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

    pub(crate) fn semaphore(&self, left: &str) -> Option<Arc<CompositeSemaphore>> {
        self.inner.lock().unwrap().registry.get(left).cloned()
    }
}

fn cs_of(env: &Env) -> Result<Arc<CsState>> {
    env.dispatcher()
        .cs_state()
        .ok_or_else(|| "this dispatcher has no CS (build it with .cs())".into())
}

/// Holds a pending item until every one of its lefts has been released
/// (spec cs.md#cswait). Item: `["CSWait", lefts, requester, <pending item...>]`.
#[derive(Default)]
pub(crate) struct CSWait {
    lefts: Vec<String>,
    identifier: String,
    sem: Option<Arc<CompositeSemaphore>>,
    status: Option<Value>,
    cleaned: bool,
}

impl CSWait {
    fn wait(&mut self, env: &Env, args: &[Value], s: &CsState, signal: &dyn Fn()) -> Result<()> {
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
                self.cleanup(env);
                Err(e.into())
            }
        }
    }

    /// Gives back this CSWait's share (once); the last user removes the registration.
    fn cleanup(&mut self, env: &Env) {
        if self.cleaned {
            return;
        }
        let Some(sem) = self.sem.clone() else { return };
        self.cleaned = true;
        handoff::at("cswait.cleanup");
        let Ok(s) = cs_of(env) else { return };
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
    fn dispatch(&mut self, env: &Env, args: &[Value]) -> Result<()> {
        let s = cs_of(env)?;
        if let Some(raw) = args.first().and_then(Value::as_str) {
            (self.lefts, self.identifier) = parse_lefts(raw);
        }
        let signalled = Cell::new(false);
        let d = env.dispatcher().clone();
        let ident = self.identifier.clone();
        let signal = || {
            if !signalled.replace(true) {
                s.registered(&ident);
                d.wake();
            }
        };
        let res = if self.lefts.is_empty() {
            Err("CSWait: lefts is not a string".into())
        } else {
            self.wait(env, args, &s, &signal)
        };
        signal(); // however dispatch ends, the gate must not wait for it
        res
    }

    fn finish(&mut self, env: &Env, args: &[Value]) -> Result<()> {
        self.cleanup(env);
        if self.status.as_ref().and_then(Value::as_i64) == Some(CLEARED_STATUS) {
            return Ok(());
        }
        env.enqueue([args[2..].to_vec()]);
        Ok(())
    }
}

/// Releases lefts (spec cs.md#csrelease). Item: `["CSRelease", lefts, <unused>, status]`.
pub(crate) struct CSRelease;

impl Event for CSRelease {
    fn dispatch(&mut self, env: &Env, args: &[Value]) -> Result<()> {
        let s = cs_of(env)?;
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
        Ok(())
    }

    fn finish(&mut self, _env: &Env, _args: &[Value]) -> Result<()> {
        Ok(())
    }
}
