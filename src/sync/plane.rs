//! A node's part in the sync plane: its sync listener serving the other
//! members (`serving.rs`), its link to each of them (`upstream.rs`), and
//! the following of who they are.

use std::collections::BTreeMap;
use std::fmt;
use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use xcore::lock::Locked;

use audit::program_audit::ProgramAudit;
use xcore::told::{said as thrown_said, told};
use xcore::wake::Revision;
use xcore::{Clock, Severity};

use super::SyncError;
use super::link::ALPN;
use super::serving::Serving;
use super::upstream::Upstream;
use crate::delivery::audit_trail::noted;
use crate::delivery::hub::Hub;
use crate::{ClusterError, Member, Membership, Timing};

/// How a node takes part in the sync plane.
pub struct Joining {
    /// This node: `xmip:///<cluster>/node/<name>`.
    pub node: String,
    /// Its sync listener, bound.
    pub listener: TcpListener,
    /// What it presents to the other nodes, and the anchors their
    /// certificates must reach.
    pub identity: tls::Identity,
    pub membership: Arc<dyn Membership>,
    /// Every bound the plane runs by: the node's `[tuning]`.
    pub timing: Timing,
    /// Where the links are audited: the node's own audit.
    pub audit: ProgramAudit,
    /// What the plane tells time by: a member's silence is counted on its
    /// monotonic reading (ADR-0068, amendment 2026-11-15).
    pub clock: Arc<dyn Clock>,
}

/// What the plane is joined as and with, its identity's secret apart.
impl fmt::Debug for Joining {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Joining")
            .field("node", &self.node)
            .field("listener", &self.listener)
            .field("timing", &self.timing)
            .finish_non_exhaustive()
    }
}

/// A node's part in the sync plane: its sync listener answering the other
/// members, and its links to them.
pub struct Plane {
    address: SocketAddr,
    serving: Serving,
    following: Arc<Follow>,
    thread: Option<JoinHandle<()>>,
}

impl fmt::Debug for Plane {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Plane")
            .field("address", &self.address)
            .field("node", &self.following.node)
            .field("following", &self.thread.is_some())
            .finish_non_exhaustive()
    }
}

/// What the following thread holds.
struct Follow {
    hub: Hub,
    node: String,
    membership: Arc<dyn Membership>,
    config: Arc<tls::ClientConfig>,
    timing: Timing,
    audit: ProgramAudit,
    clock: Arc<dyn Clock>,
    signal: Revision,
    stopping: AtomicBool,
    upstreams: Mutex<BTreeMap<String, (Member, Upstream)>>,
}

impl Plane {
    /// `hub`'s node joins the sync plane: its own Events are served on the
    /// sync listener, and it follows the members.
    ///
    /// # Errors
    /// The identity makes no TLS configuration, or a thread did not start.
    pub fn join(hub: &Hub, joining: Joining) -> Result<Self, ClusterError> {
        let refused = |reason: String| ClusterError::new(format!("joining the cluster: {reason}"));
        let client = joining.identity.client().map_err(|e| refused(e.message))?;
        let config = Arc::new(tls::alpn::offering(client, &[ALPN]));
        let served = (
            hub,
            &joining.identity,
            &joining.timing,
            &joining.audit,
            &joining.clock,
        );
        let serving = Serving::start(served, joining.listener)
            .map_err(|failed| refused(failed.to_string()))?;
        let following = Arc::new(Follow {
            hub: hub.clone(),
            node: joining.node,
            membership: joining.membership,
            config,
            timing: joining.timing,
            audit: joining.audit,
            clock: joining.clock,
            signal: Revision::default(),
            stopping: AtomicBool::new(false),
            upstreams: Mutex::new(BTreeMap::new()),
        });
        let thread = {
            let following = Arc::clone(&following);
            std::thread::Builder::new()
                .name("xmip-event-cluster".to_string())
                .spawn(move || following.run())
                .map_err(|error| refused(error.to_string()))?
        };
        Ok(Self {
            address: serving.address(),
            serving,
            following,
            thread: Some(thread),
        })
    }

    /// Where its sync listener answers.
    #[must_use]
    pub const fn address(&self) -> SocketAddr {
        self.address
    }

    /// Read the members again now, on this thread: what a node calls when
    /// the cluster's record says they changed. When it returns, every
    /// member is linked or said to be unheard, and a subscribe made after
    /// waits one round trip.
    pub fn follow(&self) {
        self.following.read();
    }

    /// The members followed now, this node apart.
    #[must_use]
    pub fn members(&self) -> Vec<Member> {
        self.following
            .upstreams
            .locked()
            .values()
            .map(|(member, _)| member.clone())
            .collect()
    }

    /// Leave: every link ended, the sync listener closed, every thread
    /// finished but one still in a connect, which ends with it.
    ///
    /// # Errors
    /// A thread of the plane panicked, in words: what it said. Everything
    /// else is stopped all the same, and a second such thread is told.
    pub fn stop(mut self) -> Result<(), ClusterError> {
        self.end();
        // The links others made end beside those this node made, not after.
        let served = self.serving.stop();
        let followed = self.thread.take().map_or(Ok(()), |thread| {
            thread.join().map_err(|thrown| {
                SyncError::Panicked("the following of the members", thrown_said(&*thrown))
            })
        });
        let stopped = match followed {
            Ok(()) => served,
            Err(failed) => {
                told(served, "the sync listener, stopped after the following");
                Err(failed)
            }
        };
        stopped.map_err(|failed| ClusterError::new(format!("leaving the cluster: {failed}")))
    }

    /// The following thread asked to end, and its links with it.
    fn end(&self) {
        self.following.stopping.store(true, Ordering::SeqCst);
        self.following.signal.raise();
    }
}

impl Drop for Plane {
    /// Asks only: the following thread told to end, which stops every
    /// link as it does, and the sync listener told to stop. A plane not
    /// stopped ([`Plane::stop`]) ends its threads on their own.
    fn drop(&mut self) {
        self.end();
    }
}

impl Follow {
    fn run(&self) {
        loop {
            let seen = self.signal.now();
            if self.stopping.load(Ordering::SeqCst) {
                break;
            }
            self.read();
            self.signal.wait(seen, self.timing.follow);
        }
        let upstreams = std::mem::take(&mut *self.upstreams.locked());
        for (_, upstream) in upstreams.values() {
            upstream.unfollow();
        }
        for (_, upstream) in upstreams.into_values() {
            told(
                upstream.stop(),
                "a member's link, stopped as the plane left",
            );
        }
    }

    /// Read the members and follow them.
    fn read(&self) {
        match self.membership.members() {
            Ok(members) => self.reconcile(members),
            Err(error) => self.said(
                Severity::Warning,
                &format!("the members could not be read, those known are kept: {error}"),
            ),
        }
    }

    /// A link to every other member, and none to a node that left or moved
    /// its sync listener.
    fn reconcile(&self, members: Vec<Member>) {
        let wanted: BTreeMap<String, Member> = members
            .into_iter()
            .filter(|member| member.node != self.node)
            .map(|member| (member.node.clone(), member))
            .collect();
        let mut upstreams = self.upstreams.locked();
        let gone: Vec<String> = upstreams
            .iter()
            .filter(|(node, (member, _))| {
                wanted.get(*node).map(|wanted| &wanted.address) != Some(&member.address)
            })
            .map(|(node, _)| node.clone())
            .collect();
        // Told to end under the lock, so a link that ends erases its member's
        // unheard entry before a new link to that member can say it; its
        // thread, which may be in a handshake, waited for once the lock is
        // let go of.
        let mut leaving = Vec::with_capacity(gone.len());
        // What is said of each, audited once the lock is let go of.
        let mut said = Vec::new();
        for node in gone {
            if let Some((_, upstream)) = upstreams.remove(&node) {
                upstream.unfollow();
                leaving.push(upstream);
            }
            said.push((Severity::Information, format!("{node} left, or moved")));
        }
        for (node, member) in wanted {
            if upstreams.contains_key(&node) {
                continue;
            }
            let following = (
                &self.hub,
                self.node.as_str(),
                &self.config,
                &self.audit,
                &self.clock,
            );
            match Upstream::start(following, member.clone(), self.timing) {
                Ok(upstream) => {
                    upstreams.insert(node.clone(), (member, upstream));
                    said.push((Severity::Information, format!("{node} followed")));
                }
                Err(reason) => {
                    #[expect(
                        clippy::let_underscore_must_use,
                        reason = "the audit says it at every reading, unheard before or not"
                    )]
                    let _ = self.hub.not_heard(&self.node, &node, &reason.to_string());
                    let why = format!("{node} cannot be followed: {reason}");
                    said.push((Severity::Warning, why));
                }
            }
        }
        // Every member followed is linked, or said unheard, before this
        // ends: the links this reading started, and those another reading
        // started that are still being made — the following thread and
        // `Plane::follow` read at once, and either may start a link.
        let held: Vec<u64> = upstreams
            .values()
            .map(|(_, upstream)| upstream.link)
            .collect();
        drop(upstreams);
        for (severity, message) in said {
            self.said(severity, &message);
        }
        for upstream in leaving {
            told(upstream.stop(), "a member's link, stopped as it left");
        }
        self.hub
            .links_made(&held, self.timing.connect + self.timing.handshake);
    }

    fn said(&self, severity: Severity, message: &str) {
        let properties = BTreeMap::from([("node".to_string(), self.node.clone())]);
        noted(&self.audit, "event.cluster", severity, message, properties);
    }
}
