//! Over the wire, at least once: a subscription's Events carried to a
//! remote Party as [`WireEvent`]s, through one of Xmip's own transports,
//! each attempt judged by the resilience guards (ADR-0065 clause 3).
//!
//! An Event leaves the forwarder's keeping only when the wire acknowledged
//! it. When the guards give up on one, it and every Event after it stay,
//! in order, for the next pump: a remote subscriber may see an Event twice
//! and never misses one while this process runs. The transport is a
//! [`Wire`]: the HTTP, Kafka and AMQP transports each implement it, answer
//! the rules of their protocol's binding ([`Wire::rules`]) — so an Event
//! is written by the rules of the wire that carries it, never another's —
//! carry the [`xevent::binding::Carried`] those rules wrote where their
//! protocol puts it, and present the identity the Send side configured
//! for the subscriber's Party (ADR-0019 clause 3). Every carried Event
//! and every give-up is audited in the subscriber's audit.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use resilience::{Guard, Guarded, execute};
use xcore::{Failure, PartyId, Severity};
use xevent::binding::Mode;
use xevent::wire::{Wire, WireEvent};
use xevent::{Event, EventError};

use crate::delivery::audit_trail::record;
use crate::delivery::hub::EventSubscription;

/// What one pump did.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Pumped {
    /// Events the wire acknowledged.
    pub carried: usize,
    /// Events still kept for the next pump.
    pub pending: usize,
    /// Why the guards gave up, when they did.
    pub gave_up: Option<String>,
}

/// A subscription forwarded over a wire.
pub struct Forwarder<W: Wire> {
    subscription: EventSubscription,
    mode: Mode,
    wire: W,
    pending: VecDeque<Arc<Event>>,
}

impl<W: Wire> fmt::Debug for Forwarder<W> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Forwarder")
            .field("subscription", &self.subscription)
            .field("mode", &self.mode)
            .field("pending", &self.pending.len())
            .finish_non_exhaustive()
    }
}

/// Why the guards gave up on an Event, said as the pump reports it.
#[derive(Debug)]
enum GaveUp {
    /// The wire's binding rules would not write it.
    Unwritten(EventError),
    /// A guard refused the attempt, in its words.
    Refused(String),
    /// A guard asked for the fallback, which a forwarder has none of.
    Fallback,
    /// The wire failed the last attempt the guards allowed.
    Failed(Failure),
}

impl fmt::Display for GaveUp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unwritten(refused) => fmt::Display::fmt(refused, f),
            Self::Refused(reason) => f.write_str(reason),
            Self::Fallback => f.write_str("a guard asked for the fallback"),
            // Its words alone: the pump reports why, not whether to retry.
            Self::Failed(failure) => f.write_str(&failure.message),
        }
    }
}

impl std::error::Error for GaveUp {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Unwritten(refused) => Some(refused),
            Self::Failed(failure) => Some(failure),
            Self::Refused(_) | Self::Fallback => None,
        }
    }
}

impl<W: Wire> Forwarder<W> {
    /// `subscription` forwarded over `wire` in `mode`, by the wire's own
    /// binding rules.
    #[must_use]
    pub const fn new(subscription: EventSubscription, mode: Mode, wire: W) -> Self {
        Self {
            subscription,
            mode,
            wire,
            pending: VecDeque::new(),
        }
    }

    /// Take what arrived within `timeout`, then carry every kept Event,
    /// oldest first, each under `guards`, until one is given up on.
    pub fn pump(&mut self, timeout: Duration, guards: &[&dyn Guard]) -> Pumped {
        self.pending
            .extend(self.subscription.next(timeout, usize::MAX).events);
        let party = self.subscription.subscriber().party();
        let mut carried = Vec::new();
        let mut gave_up = None;

        while let Some(event) = self.pending.front() {
            match self.attempt(party, event, guards) {
                Ok(()) => {
                    carried.push(event.id.to_string());
                    self.pending.pop_front();
                }
                Err(reason) => {
                    gave_up = Some(reason.to_string());
                    break;
                }
            }
        }

        self.audit(&carried, gave_up.as_deref());
        Pumped {
            carried: carried.len(),
            pending: self.pending.len(),
            gave_up,
        }
    }

    /// The wire, as the forwarder holds it.
    #[must_use]
    pub const fn wire(&self) -> &W {
        &self.wire
    }

    /// One Event, written by the wire's binding rules and carried under
    /// the guards.
    fn attempt(&self, party: PartyId, event: &Event, guards: &[&dyn Guard]) -> Result<(), GaveUp> {
        let carried = self
            .wire
            .rules()
            .write(&WireEvent::from_event(event), self.mode)
            .map_err(GaveUp::Unwritten)?;

        match execute(guards, || self.wire.carry(party, &carried)) {
            Ok(Guarded::Done(())) => Ok(()),
            Ok(Guarded::Refused(reason)) => Err(GaveUp::Refused(reason)),
            Ok(Guarded::Fallback) => Err(GaveUp::Fallback),
            Err(failure) => Err(GaveUp::Failed(failure)),
        }
    }

    /// What this pump carried and why it stopped, in the subscriber's
    /// audit.
    fn audit(&self, carried: &[String], gave_up: Option<&str>) {
        let subscriber = self.subscription.subscriber();
        let party = subscriber.party().to_string();
        if !carried.is_empty() {
            let properties = BTreeMap::from([
                ("party".to_string(), party.clone()),
                ("count".to_string(), carried.len().to_string()),
                ("events".to_string(), carried.join(" ")),
            ]);
            let said = format!("{} Events carried", carried.len());
            record(
                subscriber,
                "event.forward",
                Severity::Information,
                &said,
                properties,
            );
        }
        if let Some(reason) = gave_up {
            let properties = BTreeMap::from([
                ("party".to_string(), party),
                ("pending".to_string(), self.pending.len().to_string()),
            ]);
            let said = format!("given up for now, kept for the next attempt: {reason}");
            record(
                subscriber,
                "event.forward",
                Severity::Warning,
                &said,
                properties,
            );
        }
    }
}
