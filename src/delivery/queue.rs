//! A bounded queue of Events, the one every subscription and every link to
//! another node is fed through: the publisher offers and never waits, the
//! drain waits for the first Event and wakes on its arrival.
//!
//! A full queue refuses the Event and counts it, paused or not. Paused, it
//! keeps queuing up to its capacity and hands nothing over until it is let
//! go of. Closed, it takes nothing more and wakes whoever waits.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use observe::PauseState;
use xcore::wake::{Held, Watched};

use crate::delivery::hub::Delivery;
use xevent::Event;

/// One bounded queue.
#[derive(Debug)]
pub(crate) struct Queue {
    capacity: usize,
    /// Its writers change it in one statement each, so it is taken whether
    /// or not a thread panicked holding it (`xcore::wake::Watched`).
    state: Watched<State>,
}

/// What the queue holds and has done.
#[derive(Debug, Default)]
pub(crate) struct State {
    pub(crate) events: VecDeque<Arc<Event>>,
    /// Refused since the drain before, handed over at the next.
    pub(crate) refused: u64,
    pub(crate) closed: bool,
    /// Held by an operator: queuing goes on, handing over does not.
    pub(crate) pause: PauseState,
    /// Handed over since the queue was made.
    pub(crate) delivered: u64,
    /// Refused since the queue was made.
    pub(crate) missed: u64,
    /// Told something changed that a drain hands over with no Event: the
    /// members of the cluster not heard.
    pub(crate) told: bool,
}

impl Queue {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            state: Watched::default(),
        }
    }

    pub(crate) const fn capacity(&self) -> usize {
        self.capacity
    }

    /// Queue `event` unless the queue is closed or full; a full queue
    /// counts the refusal.
    pub(crate) fn offer(&self, event: &Arc<Event>) -> bool {
        let mut state = self.state();
        if state.closed {
            return false;
        }
        if state.events.len() >= self.capacity {
            state.refused = state.refused.saturating_add(1);
            state.missed = state.missed.saturating_add(1);
            return false;
        }
        state.events.push_back(Arc::clone(event));
        drop(state);
        self.state.notify_one();
        true
    }

    /// Count `count` Events refused elsewhere for this queue — on the way
    /// to it from another node — as a full queue counts its own. The count
    /// is what that node says, so each total stops at the most it holds.
    pub(crate) fn refused_elsewhere(&self, count: u64) {
        let mut state = self.state();
        state.refused = state.refused.saturating_add(count);
        state.missed = state.missed.saturating_add(count);
        drop(state);
        self.state.notify_one();
    }

    /// Wake the drain to hand over what changed, Event or not.
    pub(crate) fn tell(&self) {
        self.state().told = true;
        self.state.notify_all();
    }

    /// Up to `max` Events, waiting up to `timeout` for the first. Paused,
    /// nothing is handed over: the wait lasts until it is resumed, closed
    /// or out of time, and what queued stays queued.
    pub(crate) fn take(&self, timeout: Duration, max: usize) -> Delivery {
        let (mut state, _) = self.state().wait_timeout_while(timeout, |state| {
            !state.closed
                && (state.pause == PauseState::Paused
                    || (state.events.is_empty() && state.refused == 0 && !state.told))
        });
        if state.pause == PauseState::Paused {
            return Delivery::default();
        }
        let count = state.events.len().min(max.max(1));
        state.delivered += count as u64;

        Delivery {
            events: state.events.drain(..count).collect(),
            refused: std::mem::take(&mut state.refused),
            unheard: Vec::new(),
            unheard_changed: std::mem::take(&mut state.told),
        }
    }

    /// Hold delivery, or let go of it; whether that changed anything.
    pub(crate) fn hold(&self, pause: PauseState) -> bool {
        let mut state = self.state();
        let changed = state.pause != pause;
        state.pause = pause;
        drop(state);
        self.state.notify_all();
        changed
    }

    /// Stop taking Events and wake anyone waiting.
    pub(crate) fn close(&self) {
        self.state().closed = true;
        self.state.notify_all();
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.state().closed
    }

    /// What the queue holds and has done, read under its lock.
    pub(crate) fn state(&self) -> Held<'_, State> {
        self.state.lock()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Another node says how many Events it refused for this queue.
    #[test]
    fn a_missed_count_past_what_a_count_holds_stops_at_the_most() {
        let queue = Queue::new(1);
        queue.refused_elsewhere(u64::MAX - 1);
        queue.refused_elsewhere(u64::MAX - 1);
        assert_eq!(queue.state().missed, u64::MAX);
        assert_eq!(queue.take(Duration::ZERO, 1).refused, u64::MAX);
        queue.refused_elsewhere(1);
        assert_eq!(queue.state().missed, u64::MAX);
    }
}
