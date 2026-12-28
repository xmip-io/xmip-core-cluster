//! The asking side: one link from this node to one other member of the
//! cluster, held for as long as the member is followed, carrying this
//! node's subscriptions' filters down so only what they match crosses —
//! nothing, while there are none — and handing what crosses to the hub,
//! which decides what it means (`sync::link`).
//!
//! The link is held even while nothing is asked: a subscription then costs
//! one round trip to every member, never a connect and a TLS handshake
//! each, and a member that is down is known to be before anybody asks.
//! What an idle link costs is one connection and a beat each
//! `[tuning] sync_beat`.
//!
//! The link is made over Xmip's mutual TLS (ADR-0063), presenting this
//! node's certificate: the node it reaches authorizes a node, and the
//! Parties were authorized here, where they subscribed. A member that
//! cannot be reached is tried again, sooner first and then less often, on
//! this link's own thread, so no other member waits for it; meanwhile it
//! is unheard, and said to be (the hub's, and the node's audit).

use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use xcore::lock::Locked;

use super::SyncError;
use super::link::{self, ALPN};
use crate::delivery::audit_trail::noted;
use crate::delivery::hub::Hub;
use audit::program_audit::ProgramAudit;
use net::reads::{Cuts, Reads};
use net::watched::Watched;
use xcore::told::{joined, said as thrown_said};
use xcore::wake::Revision;
use xcore::{Clock, Severity};

use crate::{Member, Timing};

/// What follows a member: this node's hub, this node, what the link
/// presents, the node's audit, and the Clock the member's silence is
/// counted on.
pub(super) type Following<'a> = (
    &'a Hub,
    &'a str,
    &'a Arc<tls::ClientConfig>,
    &'a ProgramAudit,
    &'a Arc<dyn Clock>,
);

/// One member's link, on its own thread.
pub(super) struct Upstream {
    hub: Hub,
    pub(super) link: u64,
    /// The member, by its scope.
    node: String,
    signal: Arc<Revision>,
    stopping: Arc<AtomicBool>,
    saying: Arc<Mutex<()>>,
    cuts: Arc<Cuts>,
    connecting: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

/// What a link's thread holds.
struct Ask {
    hub: Hub,
    /// This node, which does not hear the member when it is down.
    by: String,
    link: u64,
    member: Member,
    /// Where the member's sync listener answers: `host:port`.
    address: String,
    host: String,
    config: Arc<tls::ClientConfig>,
    timing: Timing,
    signal: Arc<Revision>,
    stopping: Arc<AtomicBool>,
    /// Held as the link says its member unheard, and as it is told to end:
    /// one told to end says nothing of its member any more.
    saying: Arc<Mutex<()>>,
    /// What ends its link's reads, the handshake's among them.
    cuts: Arc<Cuts>,
    /// In a connect, which nothing can cut short: set before the end is
    /// looked at, as the end is set before this is.
    connecting: Arc<AtomicBool>,
    audit: ProgramAudit,
    /// What the member's silence is counted on.
    clock: Arc<dyn Clock>,
}

/// How one attempt at the link ended.
enum Ended {
    /// It was never made, for this.
    NotMade(SyncError),
    /// It was made and broke, or this side ended it.
    Ended(String),
}

impl Upstream {
    /// Follow `member` from the hub, presenting what the configuration
    /// presents, by `timing`.
    pub(super) fn start(
        following: Following<'_>,
        member: Member,
        timing: Timing,
    ) -> Result<Self, SyncError> {
        let (hub, by, config, audit, clock) = following;
        let address = member.address.clone().ok_or(SyncError::NoListener)?;
        let Some((host, _)) = address.rsplit_once(':') else {
            return Err(SyncError::NoPort(address));
        };
        let host = host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_string();
        let signal = Arc::new(Revision::default());
        hub.watch(&signal);
        let stopping = Arc::new(AtomicBool::new(false));
        let saying = Arc::<Mutex<()>>::default();
        let node = member.node.clone();
        let cuts = Arc::<Cuts>::default();
        let connecting = Arc::new(AtomicBool::new(false));
        let link = hub.link_joined();
        let ask = Ask {
            hub: hub.clone(),
            by: by.to_string(),
            link,
            member,
            address,
            host,
            config: Arc::clone(config),
            timing,
            signal: Arc::clone(&signal),
            stopping: Arc::clone(&stopping),
            saying: Arc::clone(&saying),
            cuts: Arc::clone(&cuts),
            connecting: Arc::clone(&connecting),
            audit: audit.clone(),
            clock: Arc::clone(clock),
        };
        let thread = std::thread::Builder::new()
            .name("xmip-event-upstream".to_string())
            .spawn(move || ask.run())
            .map_err(|error| {
                hub.link_left(link);
                SyncError::System(error)
            })?;
        Ok(Self {
            hub: hub.clone(),
            link,
            node,
            signal,
            stopping,
            saying,
            cuts,
            connecting,
            thread: Some(thread),
        })
    }

    /// No longer follow the member: the link told to end, and the member no
    /// longer missing, before this returns — so what a new link to it says
    /// stands. Waits for nothing but the hub; the link's thread is waited
    /// for by [`Upstream::stop`].
    pub(super) fn unfollow(&self) {
        self.end();
        // A member that left is not missing.
        #[expect(
            clippy::let_underscore_must_use,
            reason = "a member no longer followed is heard whether or not it was unheard"
        )]
        let _ = self.hub.heard(&self.node);
    }

    /// End the link and its thread; once it returns, the link has left the
    /// hub, as a drop leaves it. A thread in a connect to a member that
    /// does not answer — which on Windows waits out its whole bound even
    /// when refused — is not waited for: it ends when the connect does, and
    /// does nothing more.
    ///
    /// # Errors
    /// The link's thread panicked: what it said.
    pub(super) fn stop(mut self) -> Result<(), SyncError> {
        self.end();
        match self.thread.take() {
            Some(thread) if !self.connecting.load(Ordering::SeqCst) => thread
                .join()
                .map_err(|thrown| SyncError::Panicked("a member's link", thrown_said(&*thrown))),
            _ => Ok(()),
        }
    }

    /// The link's thread asked to end, and the link's reads ended.
    fn end(&self) {
        let saying = self.saying.locked();
        self.stopping.store(true, Ordering::SeqCst);
        drop(saying);
        self.cuts.end();
        self.signal.raise();
    }
}

impl Drop for Upstream {
    /// Asks only: the link's thread told to end, and the link gone from the
    /// hub. A thread not stopped ([`Upstream::stop`]) ends on its own.
    fn drop(&mut self) {
        self.end();
        self.hub.link_left(self.link);
    }
}

impl Ask {
    fn run(&self) {
        let mut retry = self.timing.retry;
        while !self.stopping.load(Ordering::SeqCst) {
            let seen = self.signal.now();
            match self.link() {
                Ended::NotMade(reason) => {
                    self.unheard(&reason.to_string());
                    self.signal.wait(seen, retry);
                    retry = (retry * 2).min(self.timing.retry_most);
                }
                Ended::Ended(reason) => {
                    retry = self.timing.retry;
                    if !self.stopping.load(Ordering::SeqCst) {
                        self.unheard(&reason);
                        self.signal.wait(self.signal.now(), self.timing.retry);
                    }
                }
            }
        }
    }

    /// Make the link, carry the filters, and hand on what crosses, until
    /// it breaks or the member is no longer followed.
    fn link(&self) -> Ended {
        let timing = self.timing;
        let unfollowed = || Ended::Ended("this node stopped following it".to_string());
        self.connecting.store(true, Ordering::SeqCst);
        if self.stopping.load(Ordering::SeqCst) {
            return unfollowed();
        }
        let connected = net::connect(self.address.as_str(), Some(timing.connect));
        self.connecting.store(false, Ordering::SeqCst);
        let made = connected
            .map_err(SyncError::from)
            .and_then(|tcp| self.handshaken(tcp));
        if self.stopping.load(Ordering::SeqCst) {
            return unfollowed();
        }
        let (split, reads) = match made {
            Ok(made) if made.0.agreed.as_deref() == Some(ALPN) => made,
            Ok(_) => return Ended::NotMade(SyncError::NotAgreed),
            Err(reason) => return Ended::NotMade(reason),
        };
        self.hub.link_made(self.link);
        let closing = reads.cut();
        let broke: Arc<Mutex<Option<String>>> = Arc::default();
        let reading = {
            let broke = Arc::clone(&broke);
            let (hub, signal) = (self.hub.clone(), Arc::clone(&self.signal));
            let (link, node, audit) = (self.link, self.member.node.clone(), self.audit.clone());
            let (reading, now) = (split.reading, xcore::clock::reading(&self.clock));
            std::thread::Builder::new()
                .name("xmip-event-upstream-read".to_string())
                .spawn(move || {
                    let mut watched = Watched::new(reading, reads, now);
                    watched.silence = Some(timing.silence);
                    let reason = hear(&hub, link, &node, &audit, &mut watched);
                    *broke.locked() = Some(reason);
                    signal.raise();
                })
        };
        let reading = match reading {
            Ok(reading) => reading,
            Err(error) => {
                return Ended::NotMade(SyncError::Unstarted("the link's reading thread", error));
            }
        };

        let mut out = split.writing;
        let mut asked = None;
        let mut bytes = Vec::new();
        let reason = loop {
            let seen = self.signal.now();
            if self.stopping.load(Ordering::SeqCst) {
                break "this node stopped following it".to_string();
            }
            let broken = broke.locked().take();
            if let Some(reason) = broken {
                break reason;
            }
            let (generation, wants) = self.hub.asked();
            if asked != Some(generation) {
                if let Err(reason) = link::send(&mut out, &[wants], &mut bytes) {
                    break reason.to_string();
                }
                asked = Some(generation);
            }
            self.signal.wait(seen, timing.beat);
        };
        closing.end();
        out.close();
        joined(reading, "a member's link, reading").unwrap_or_default();
        Ended::Ended(reason)
    }

    /// The handshake on `tcp`, its reads the stop's to end from here on, and
    /// each after it waiting for the member within its silence.
    fn handshaken(&self, tcp: TcpStream) -> Result<(tls::duplex::MadeSplit, Reads), SyncError> {
        let timing = self.timing;
        tcp.set_nodelay(true)
            .and_then(|()| tcp.set_read_timeout(Some(timing.handshake)))
            .and_then(|()| tcp.set_write_timeout(Some(timing.write)))?;
        let reads = Reads::of(&tcp)?;
        self.cuts.take(&reads);
        let handshake = || {
            let guarded = tls::client_with(&self.host, tcp, Arc::clone(&self.config))?;
            tls::duplex::split(guarded)
        };
        let split = reads
            .waited(handshake)
            .ok_or_else(|| std::io::Error::from(ErrorKind::ConnectionAborted))??;
        let silent_after = net::watched::timeout(timing.silence);
        let socket = split.reading.socket();
        socket.set_read_timeout(Some(silent_after))?;
        Ok((split, reads))
    }

    /// The member is not heard, for `reason`: said once, when it stops
    /// being heard, and never once the link was told to end.
    fn unheard(&self, reason: &str) {
        self.hub.link_unreachable(self.link);
        let saying = self.saying.locked();
        let first = !self.stopping.load(Ordering::SeqCst)
            && self.hub.not_heard(&self.by, &self.member.node, reason);
        drop(saying);
        if first {
            said(
                &self.audit,
                &self.member.node,
                Severity::Warning,
                &format!("unheard: {reason}"),
            );
        }
    }
}

/// Read what the member sends until the link ends, each frame handed to
/// the hub (`Hub::answered`). Why it ended.
fn hear(
    hub: &Hub,
    link: u64,
    node: &str,
    audit: &ProgramAudit,
    reading: &mut impl std::io::Read,
) -> String {
    loop {
        match link::receive(reading) {
            Ok(Some(frame)) => match hub.answered(link, node, frame) {
                Ok(true) => said(audit, node, Severity::Information, "heard again"),
                Ok(false) => {}
                Err(reason) => return reason.to_string(),
            },
            Ok(None) => return "the node closed the link".to_string(),
            Err(reason) => return reason.to_string(),
        }
    }
}

/// One record of the link in the node's audit.
fn said(audit: &ProgramAudit, node: &str, severity: Severity, message: &str) {
    let properties = BTreeMap::from([("node".to_string(), node.to_string())]);
    noted(audit, "event.link", severity, message, properties);
}
