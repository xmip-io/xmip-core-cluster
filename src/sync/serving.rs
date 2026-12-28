//! The answering side: a node's sync listener (ADR-0067), where every
//! other member of the cluster that has subscribers opens one link and
//! hears this node's own Events that its subscriptions' filters match.
//!
//! Every connection is mutual TLS through Xmip's own TLS (ADR-0063): the
//! peer presents a certificate reaching the cluster's anchors, so it is a
//! node of the cluster, and it is authorized as one; the Parties behind it
//! were authorized where they subscribed. The protocol is agreed in the
//! handshake as [`ALPN`], so a client that speaks something else is refused
//! before it says anything. A connection is two threads, no async runtime:
//! one reads what the peer wants and hands it to the hub's tap, one writes
//! what the tap says to write as it is raised (`sync::link::Tap`).
//!
//! **It is bounded** as every listener of Xmip's own parts is
//! (`net::accepting`, `tls::bounded`): at most `[tuning] sync_connections`
//! at once, `sync_handshakes` of them in their handshake, a connection past
//! either closed as it is accepted and the first of a run of them told to
//! the node's audit; a handshake done within `sync_handshake` in all,
//! however it is read; and a failed accept asked again after a pause. Until
//! 2026-12-02 each connection had a thread before its peer was known, its
//! handshake bounded read by read, and a failed accept was asked again at
//! once (the outside review of 2026-11-28, on unbounded accepts; ADR-0031, amendment
//! 2026-12-02).

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;
use xcore::lock::Locked;

use super::SyncError;
use super::link::{self, ALPN, Tap};
use crate::delivery::audit_trail::noted;
use crate::delivery::hub::Hub;
use audit::program_audit::ProgramAudit;
use net::accepting::{Accepting, Counts, Door, Limits, Refused, Shuts, Taken};
use net::reads::{Cuts, Reads};
use net::watched::Watched;
use xcore::told::{joined, said as thrown_said};
use xcore::{Clock, Severity};

use crate::Timing;

/// How many Events one write carries at most.
const BATCH: usize = 256;

/// How long a stop waits on its own wake-up connection.
const WAKE: Duration = Duration::from_secs(1);

/// The threads serving connections, so a stop can wait for each.
type Served = Arc<Mutex<Vec<JoinHandle<()>>>>;

/// What a sync listener serves: the hub whose own Events it answers with,
/// what the node presents and trusts, its bounds, its audit and the Clock
/// it tells time by.
pub(super) type Serves<'a> = (
    &'a Hub,
    &'a tls::Identity,
    &'a Timing,
    &'a ProgramAudit,
    &'a Arc<dyn Clock>,
);

/// What every connection shares, and what the listener takes at once.
struct Serve {
    hub: Hub,
    config: Arc<tls::ServerConfig>,
    timing: Timing,
    stopping: AtomicBool,
    /// What ends every link's reads as it stops.
    cuts: Cuts,
    audit: ProgramAudit,
    clock: Arc<dyn Clock>,
    counts: Counts,
}

/// The sync listener, serving until it is stopped.
pub(super) struct Serving {
    shuts: Shuts,
    serve: Arc<Serve>,
    accepting: Option<Accepting<()>>,
    served: Served,
}

impl Serving {
    /// Serve the hub's own Events to every node connecting to `listener`
    /// with a certificate reaching the identity's anchors.
    pub(super) fn start(given: Serves<'_>, listener: TcpListener) -> Result<Self, SyncError> {
        let (hub, identity, timing, audit, clock) = given;
        let config = tls::alpn::selecting(identity.server()?, &[ALPN]);
        let (door, shuts) = Door::of(listener)?;
        let serve = Arc::new(Serve {
            hub: hub.clone(),
            config: Arc::new(config),
            timing: *timing,
            stopping: AtomicBool::new(false),
            cuts: Cuts::default(),
            audit: audit.clone(),
            clock: Arc::clone(clock),
            counts: Counts::new(Limits {
                connections: timing.connections,
                handshakes: timing.handshakes,
                handshake_within: timing.handshake,
            }),
        });
        let served: Served = Arc::default();
        let accepting = {
            let (serve, served) = (Arc::clone(&serve), Arc::clone(&served));
            net::accepting::started("xmip-event-accept", move || {
                accept(&door, &serve, &served);
            })?
        };
        Ok(Self {
            shuts,
            serve,
            accepting: Some(accepting),
            served,
        })
    }

    pub(super) const fn address(&self) -> SocketAddr {
        self.shuts.address()
    }

    /// Stop: nothing accepted after, every link's reads ended
    /// (`net::reads`), every thread finished.
    ///
    /// # Errors
    /// The accepting thread panicked: what it said. A link's thread that
    /// panicked is told as it is joined, one of many.
    pub(super) fn stop(&mut self) -> Result<(), SyncError> {
        self.end();
        // Its door is shut until the accept has heard (`net::accepting`).
        let accepted = self.accepting.take().map_or(Ok(()), |accepting| {
            net::accepting::woken(accepting, WAKE, || self.shuts.shut(WAKE))
                .map_err(|thrown| SyncError::Panicked("the sync listener", thrown_said(&*thrown)))
        });
        let served = std::mem::take(&mut *self.served.locked());
        for thread in served {
            joined(thread, "a sync link's thread").unwrap_or_default();
        }
        accepted
    }

    /// The listener told it stops and every link's reads ended, nothing
    /// waited for: [`Serving::stop`] follows.
    fn end(&self) {
        self.serve.stopping.store(true, Ordering::SeqCst);
        self.serve.cuts.end();
    }
}

impl Drop for Serving {
    /// Asks only: a listener not stopped ([`Serving::stop`]) is told to
    /// stop, its links' reads ended and its door shut once; its
    /// threads end on their own.
    fn drop(&mut self) {
        self.serve.cuts.end();
        if !self.serve.stopping.swap(true, Ordering::SeqCst)
            && self.accepting.is_some()
            && !self.shuts.shut(WAKE)
        {
            xcore::told::told::<(), _>(
                Err("its door could not be shut"),
                "the sync listener, dropped unstopped",
            );
        }
    }
}

/// Each connection accepted answered on a thread of its own, within the
/// listener's counts: one past them closed as it is accepted.
fn accept(door: &Door, serve: &Arc<Serve>, served: &Served) {
    net::accepting::each(
        // bounded: a sync listener waits as long as its node runs; a stop wakes it
        || door.accept(),
        || serve.stopping.load(Ordering::SeqCst),
        |(connection, peer)| {
            let taken = match serve.counts.take() {
                Ok(taken) => taken,
                Err(refusal) => return refused(serve, peer, refusal),
            };
            let serve = Arc::clone(serve);
            let Ok(thread) = std::thread::Builder::new()
                .name("xmip-event-link".to_string())
                .spawn(move || answer(connection, peer, taken, &serve))
            else {
                return;
            };
            let mut served = served.locked();
            served.retain(|thread| !thread.is_finished());
            served.push(thread);
        },
    );
}

/// A connection from `peer` closed for going past a bound, told to the
/// audit where it is the first since one was taken.
fn refused(serve: &Serve, peer: SocketAddr, refused: Refused) {
    if refused.first {
        let Refused { bound, most, .. } = refused;
        let message = format!(
            "refused: the sync listener takes {most} {bound} at once ([tuning] sync_{bound}); \
             every connection past them is closed until one ends"
        );
        said(serve, peer, Severity::Warning, &message);
    }
}

/// One link: the handshake, finished within `taken`'s deadline in all and
/// counted until it has, then what the peer wants read on this thread and
/// what it wants written on another, until either side ends; the link
/// counted until it ends.
fn answer(connection: TcpStream, peer: SocketAddr, taken: Taken, serve: &Arc<Serve>) {
    let Taken {
        connection: _counted,
        handshake,
        within,
    } = taken;
    let timing = serve.timing;
    let reads = match Reads::of(&connection) {
        Ok(reads) => reads,
        Err(error) => return said(serve, peer, Severity::Warning, &format!("refused: {error}")),
    };
    serve.cuts.take(&reads);
    let split = connection
        .set_nodelay(true)
        .map_err(|error| error.to_string())
        .and_then(|()| tls::server(connection, Arc::clone(&serve.config)).map_err(|e| e.message))
        .and_then(|mut guarded| {
            tls::bounded::handshaken(&mut guarded, within, &reads)
                .map_err(|unanswered| tls::TlsError::from(unanswered).message)?;
            drop(handshake);
            let written = guarded.sock.set_write_timeout(Some(timing.write));
            written.map_err(|error| error.to_string())?;
            tls::duplex::split(guarded).map_err(|e| e.message)
        })
        .and_then(|split| {
            // The peer may ask nothing for as long as it likes.
            let unbounded = split.reading.socket().set_read_timeout(None);
            unbounded.map(|()| split).map_err(|error| error.to_string())
        });
    let split = match split {
        Ok(split) if split.agreed.as_deref() == Some(ALPN) => split,
        Ok(_) => {
            return said(
                serve,
                peer,
                Severity::Warning,
                "refused: not the Event link",
            );
        }
        Err(reason) => {
            return said(
                serve,
                peer,
                Severity::Warning,
                &format!("refused: {reason}"),
            );
        }
    };
    said(serve, peer, Severity::Information, "a node listens");

    let tap = serve.hub.tap();
    let out = Arc::new(Mutex::new(split.writing));
    let writing = {
        let (tap, out, ending) = (Arc::clone(&tap), Arc::clone(&out), reads.cut());
        std::thread::Builder::new()
            .name("xmip-event-link-write".to_string())
            .spawn(move || {
                let reason = carry(&tap, &out, timing.beat);
                ending.end();
                out.locked().close();
                reason
            })
    };
    let reason = match writing {
        Ok(writing) => {
            let mut watched = Watched::new(split.reading, reads, || serve.clock.monotonic_nanos());
            let heard = listen(&tap, &out, &mut watched);
            serve.hub.untap(&tap);
            let wrote = joined(writing, "a sync link's writing thread").unwrap_or_default();
            if wrote.is_empty() { heard } else { wrote }
        }
        Err(error) => error.to_string(),
    };
    serve.hub.untap(&tap);
    said(
        serve,
        peer,
        Severity::Information,
        &format!("ended: {reason}"),
    );
}

/// Read what the peer asks until it, or this side, ends, and answer it;
/// why it ended.
fn listen<W: Write>(tap: &Tap, out: &Mutex<W>, reading: &mut impl Read) -> String {
    let mut bytes = Vec::new();
    loop {
        match link::receive(reading) {
            Ok(Some(frame)) => {
                let answered = tap
                    .asked(frame)
                    .and_then(|answer| link::send(&mut *out.locked(), &[answer], &mut bytes));
                if let Err(reason) = answered {
                    return reason.to_string();
                }
            }
            Ok(None) => return "the node closed the link".to_string(),
            Err(reason) => return reason.to_string(),
        }
    }
}

/// Write what the tap says to write, as it is queued; a beat at least every
/// `beat`. Empty when the tap was closed, else why the write failed.
fn carry<W: Write>(tap: &Tap, out: &Mutex<W>, beat: Duration) -> String {
    let mut bytes = Vec::new();
    while let Some(frames) = tap.next(beat, BATCH) {
        let sent = link::send(&mut *out.locked(), &frames, &mut bytes);
        if let Err(reason) = sent {
            return reason.to_string();
        }
    }
    String::new()
}

/// One record of the link in the node's audit.
fn said(serve: &Serve, peer: SocketAddr, severity: Severity, message: &str) {
    let properties = BTreeMap::from([("peer".to_string(), peer.to_string())]);
    noted(&serve.audit, "event.link", severity, message, properties);
}
