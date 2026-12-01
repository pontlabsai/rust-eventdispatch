//! The composite semaphore (spec cs.md#composite-semaphore).

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Condvar, Mutex};

use serde_json::{json, Value};

use crate::event::handoff;

/// The round counter wraps here (spec cs.md#rounds).
pub const ROLLOVER: u32 = 100;

/// Returned by [`CompositeSemaphore::acquire`] when the right is already waiting.
#[derive(Debug)]
pub struct RightWaitingError(pub String);

impl fmt::Display for RightWaitingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "right is already waiting: {}", self.0)
    }
}

impl std::error::Error for RightWaitingError {}

#[derive(Default)]
struct Right {
    status: Mutex<Option<Value>>,
    cv: Condvar,
}

impl Right {
    fn resolve(&self, status: Value) {
        let mut s = self.status.lock().unwrap();
        if s.is_none() {
            *s = Some(status);
            self.cv.notify_all();
        }
    }

    fn wait(&self) -> Value {
        let mut s = self.status.lock().unwrap();
        loop {
            if let Some(v) = s.as_ref() {
                return v.clone();
            }
            s = self.cv.wait(s).unwrap();
        }
    }
}

struct State {
    counters: HashMap<String, u32>,
    tick: u32,
    key_count: usize,
    in_round: bool,
    rights: HashMap<String, Arc<Right>>,
}

/// Releases every waiting right once each of its lefts has been released
/// in the current round.
///
/// The cut point: a right that acquires before a round completes is
/// released by it; one that acquires after waits for the next round.
/// Released rights are forgotten, so an identifier may acquire again.
pub struct CompositeSemaphore {
    st: Mutex<State>,
    round_done: Condvar,
}

impl CompositeSemaphore {
    pub fn new<I, S>(lefts: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let counters: HashMap<String, u32> = lefts.into_iter().map(|l| (l.into(), 0)).collect();
        let key_count = counters.len();
        CompositeSemaphore {
            st: Mutex::new(State {
                counters,
                tick: 1,
                key_count,
                in_round: false,
                rights: HashMap::new(),
            }),
            round_done: Condvar::new(),
        }
    }

    /// Advances k's counter to this round; false if already released this round.
    fn tick_left(st: &mut State, k: &str) -> bool {
        let tick = st.tick;
        let v = st.counters.get_mut(k).expect("tick_left on a left");
        if tick > *v {
            *v += 1;
            true
        } else if tick < *v {
            *v = 0; // the round counter wrapped
            true
        } else {
            false
        }
    }

    /// Releases left `k` for the current round. If that completes the
    /// round, every waiting right is released with `status` (1 if none)
    /// and a new round begins. A key that is not a left does nothing.
    pub fn release(&self, k: &str, status: Option<Value>) {
        handoff::at("semaphore.release");
        self.release_now(k, status);
    }

    pub(crate) fn release_now(&self, k: &str, status: Option<Value>) {
        let taken = {
            let mut st = self.st.lock().unwrap();
            if !st.counters.contains_key(k) || !Self::tick_left(&mut st, k) {
                return;
            }
            st.in_round = true;
            if st.key_count > 0 {
                st.key_count -= 1;
            }
            if st.key_count > 0 {
                return;
            }
            // take exactly the rights waiting now, in O(1)
            let taken = std::mem::take(&mut st.rights);
            st.tick = (st.tick + 1) % ROLLOVER;
            st.key_count = st.counters.len();
            st.in_round = false;
            taken
        };
        self.round_done.notify_all();
        let status = match status {
            None | Some(Value::Null) => json!(1),
            Some(v) => v,
        };
        for r in taken.values() {
            r.resolve(status.clone());
        }
    }

    /// Registers the right `id` and blocks until a round releases it,
    /// returning the round's status. `on_registered` runs once the right is
    /// waiting: a round that completes after it releases this right.
    pub fn acquire(
        &self,
        id: &str,
        on_registered: impl FnOnce(),
    ) -> Result<Value, RightWaitingError> {
        handoff::at("semaphore.acquire");
        let right = {
            let mut st = self.st.lock().unwrap();
            if st.rights.contains_key(id) {
                return Err(RightWaitingError(id.to_string()));
            }
            let r = Arc::new(Right::default());
            st.rights.insert(id.to_string(), r.clone());
            r
        };
        on_registered();
        Ok(right.wait())
    }

    /// Whether the right `id` is waiting.
    pub fn waiting(&self, id: &str) -> bool {
        self.st.lock().unwrap().rights.contains_key(id)
    }

    /// Releases every waiting right with `status`, without a round (clearing CS waits).
    pub fn release_all(&self, status: Value) {
        let taken = std::mem::take(&mut self.st.lock().unwrap().rights);
        for r in taken.values() {
            r.resolve(status.clone());
        }
    }

    /// Adds a left; if a round is in progress, blocks until it ends.
    pub fn add_left(&self, k: &str) {
        let mut st = self.between_rounds();
        if !st.counters.contains_key(k) {
            let start = (st.tick + ROLLOVER - 1) % ROLLOVER;
            st.counters.insert(k.to_string(), start);
            st.key_count += 1;
        }
    }

    /// Removes a left (a key that is not a left does nothing); blocks for a round in progress.
    pub fn clear_left(&self, k: &str) {
        let mut st = self.between_rounds();
        if st.counters.remove(k).is_some() {
            st.key_count -= 1;
        }
    }

    fn between_rounds(&self) -> std::sync::MutexGuard<'_, State> {
        let mut st = self.st.lock().unwrap();
        while st.in_round {
            st = self.round_done.wait(st).unwrap();
        }
        st
    }
}
