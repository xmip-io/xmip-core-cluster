//! A test cluster: one authority, a certificate per node issued by it for
//! `localhost`, a roster of members a test changes as nodes join and leave,
//! and a node — a hub joined to the cluster on a sync listener of its own.
//! The cluster and its nodes are named by the test cluster's `cluster.xmip`,
//! through configure's fixture, as every test run is.

#![expect(
    dead_code,
    reason = "shared by three test crates, each using what it needs of it"
)]

use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use audit::program_audit::ProgramAudit;
use audit_file::FileSink;
use audit_file::temporary::Folder;
use identity_party::authorize::PartyPolicy;
use node::{Capability, Stage};
use xcore::clock::Stepped;
use xcore::lock::Locked;
use xcore::{Clock, PartyId};
use xevent::Event;
use xevent::filter::Filter;
use xevent::outcome::Outcome;
use xmip_core_cluster::delivery::hub::{EventSubscription, Hub};
use xmip_core_cluster::delivery::subscriber::fixture;
use xmip_core_cluster::sync::{Joining, Plane};
use xmip_core_cluster::{ClusterError, Member, Membership, Timing};

/// The test cluster, read once: a node's scope is asked for on every raise.
fn test_cluster() -> &'static configure::fixture::TestCluster {
    static CLUSTER: std::sync::LazyLock<configure::fixture::TestCluster> =
        std::sync::LazyLock::new(configure::fixture::test_cluster);
    &CLUSTER
}

/// The scope of the cluster every test node is in.
#[must_use]
pub(crate) fn cluster() -> String {
    test_cluster().scope()
}

/// The name of the test cluster's node at `place`.
#[must_use]
pub(crate) fn name(place: usize) -> String {
    test_cluster().node(place).name.clone()
}

/// A node's scope in the cluster.
#[must_use]
pub(crate) fn node(name: &str) -> String {
    format!("{}/node/{name}", cluster())
}

/// The cluster's authority, as PEM, and what issues with it.
pub(crate) struct Authority {
    issuer: rcgen::CertifiedIssuer<'static, rcgen::KeyPair>,
}

impl Authority {
    #[must_use]
    pub(crate) fn new() -> Self {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("params");
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let key = rcgen::KeyPair::generate().expect("a key");
        let issuer = rcgen::CertifiedIssuer::self_signed(params, key).expect("self-signed");
        Self { issuer }
    }

    /// A node's certificate, its key and the anchors, as PEM.
    #[must_use]
    pub(crate) fn issue(&self) -> (String, String, String) {
        let key = rcgen::KeyPair::generate().expect("a key");
        let params =
            rcgen::CertificateParams::new(vec!["localhost".to_string(), "127.0.0.1".to_string()])
                .expect("params");
        let leaf = params.signed_by(&key, &self.issuer).expect("issued");
        (leaf.pem(), key.serialize_pem(), self.issuer.pem())
    }

    /// A node's identity, as the link presents and checks it.
    #[must_use]
    pub(crate) fn identity(&self) -> tls::Identity {
        let (certificate, key, anchors) = self.issue();
        tls::Identity::from_pem(certificate.as_bytes(), key.as_bytes(), anchors.as_bytes())
            .expect("an identity")
    }
}

/// The members, as the cluster's record holds them; a test changes it.
#[derive(Default)]
pub(crate) struct Roster(pub Mutex<Vec<Member>>);

impl Roster {
    pub(crate) fn add(&self, member: Member) {
        let mut members = self.0.locked();
        members.retain(|held| held.node != member.node);
        members.push(member);
    }

    pub(crate) fn remove(&self, node: &str) {
        self.0.locked().retain(|held| held.node != node);
    }
}

impl Membership for Roster {
    fn members(&self) -> Result<Vec<Member>, ClusterError> {
        Ok(self.0.locked().clone())
    }
}

/// A node of the test cluster: its hub, joined.
pub(crate) struct TestNode {
    pub name: String,
    pub hub: Hub,
    pub plane: Option<Plane>,
    pub audit: ProgramAudit,
    /// What its plane tells time by: a member's silence passes only as the
    /// test steps it.
    pub clock: Arc<Stepped>,
    /// The Parties its hub's policy allows: those that subscribed here.
    allowed: Mutex<PartyPolicy>,
    /// Where its audit is written: the last field, so it is removed after
    /// everything that writes in it, once audit's keeper kept what they
    /// handed it.
    folder: Folder,
}

impl TestNode {
    /// Node `name` joins, on a sync listener of its own, and is added to
    /// `roster`.
    #[must_use]
    pub(crate) fn join(name: &str, authority: &Authority, roster: &Arc<Roster>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a sync listener");
        Self::join_on(name, listener, authority, roster)
    }

    /// As [`Self::join`], on `listener`.
    #[must_use]
    pub(crate) fn join_on(
        name: &str,
        listener: TcpListener,
        authority: &Authority,
        roster: &Arc<Roster>,
    ) -> Self {
        let port = listener.local_addr().expect("address").port();
        let membership: Arc<dyn Membership> = Arc::<Roster>::clone(roster);
        let joined = Self::join_with(name, listener, authority.identity(), membership);
        roster.add(Member {
            node: node(name),
            address: Some(format!("127.0.0.1:{port}")),
            capability: Capability::none(),
            operate: None,
            storage_place: None,
            stopped: None,
        });
        joined
    }

    /// Node `name` joins on `listener`, presenting `identity`, its
    /// members kept by `membership`.
    #[must_use]
    pub(crate) fn join_with(
        name: &str,
        listener: TcpListener,
        identity: tls::Identity,
        membership: Arc<dyn Membership>,
    ) -> Self {
        let clock = Arc::new(Stepped::default());
        let timed = (Timing::default(), Arc::clone(&clock) as Arc<dyn Clock>);
        Self::joined(name, listener, (identity, membership), (timed, clock))
    }

    /// As [`Self::join_timed`] by the default timing, its plane told the
    /// time by `clock`.
    #[must_use]
    pub(crate) fn join_clocked(
        name: &str,
        authority: &Authority,
        roster: &Arc<Roster>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a sync listener");
        let membership: Arc<dyn Membership> = Arc::<Roster>::clone(roster);
        let timed = ((Timing::default(), clock), Arc::default());
        Self::joined(name, listener, (authority.identity(), membership), timed)
    }

    /// Node `name` joins on a sync listener of its own by `timing`,
    /// following `roster`'s members and none of them itself, so nothing
    /// links to it but a test.
    #[must_use]
    pub(crate) fn join_timed(
        name: &str,
        authority: &Authority,
        roster: &Arc<Roster>,
        timing: Timing,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a sync listener");
        let membership: Arc<dyn Membership> = Arc::<Roster>::clone(roster);
        let clock = Arc::new(Stepped::default());
        let timed = (timing, Arc::clone(&clock) as Arc<dyn Clock>);
        let identity = authority.identity();
        Self::joined(name, listener, (identity, membership), (timed, clock))
    }

    fn joined(
        name: &str,
        listener: TcpListener,
        (identity, membership): (tls::Identity, Arc<dyn Membership>),
        ((timing, told), clock): ((Timing, Arc<dyn Clock>), Arc<Stepped>),
    ) -> Self {
        let hub = Hub::new(Vec::new());
        let folder = Folder::new(&format!("cluster-sync-{name}"));
        let audit = ProgramAudit::new("xmip-core-cluster tests", Some(FileSink::new(&*folder)));
        let plane = Plane::join(
            &hub,
            Joining {
                node: node(name),
                listener,
                identity,
                membership,
                timing,
                audit: audit.clone(),
                clock: told,
            },
        )
        .expect("joined");
        Self {
            name: name.to_string(),
            hub,
            plane: Some(plane),
            audit,
            clock,
            allowed: Mutex::new(PartyPolicy::new()),
            folder,
        }
    }

    /// Every node of the cluster reads the members again.
    pub(crate) fn follow(nodes: &[&Self]) {
        for each in nodes {
            if let Some(plane) = &each.plane {
                plane.follow();
            }
        }
    }

    /// A subscription on this node, as Party `party`, to `filter`.
    #[must_use]
    pub(crate) fn subscribe(&self, party: u128, filter: Filter) -> EventSubscription {
        let mut allowed = self.allowed.lock().expect("allowed");
        *allowed = allowed.clone().allow(PartyId::new(party));
        self.hub.authorize_by(vec![Arc::new(allowed.clone())]);
        drop(allowed);
        let subscriber =
            fixture::subscriber(&fixture::party(PartyId::new(party)), self.audit.clone());
        self.hub.subscribe(subscriber, filter, 0).expect("allowed")
    }

    /// An Event raised on this node.
    pub(crate) fn raise(&self, outcome: Outcome) -> Event {
        let event = Event::completed(
            Stage::Receive,
            outcome,
            format!("{}/ReceiveLocation/orders", node(&self.name)),
        );
        #[expect(
            clippy::let_underscore_must_use,
            reason = "how many took it here is no matter: a test counts what each subscriber heard"
        )]
        let _ = self.hub.publish(event.clone());
        event
    }

    /// Leave the cluster: every link ended and every thread of its plane
    /// finished.
    pub(crate) fn leave(&mut self) {
        if let Some(plane) = self.plane.take() {
            plane
                .stop()
                .expect("the plane stopped, no thread of it panicking");
        }
    }
}

impl Drop for TestNode {
    /// A node still joined leaves as the test ends, before its audit's
    /// folder is removed; a thread of it that panicked is told.
    fn drop(&mut self) {
        if let Some(plane) = self.plane.take() {
            xcore::told::told(plane.stop(), "a test node's plane");
        }
    }
}

/// A member that takes the Event link and says nothing on it, presenting an
/// identity `authority` issued: where it listens. Its thread reads what the
/// node asks, answers nothing, and ends with the link.
#[must_use]
pub(crate) fn silent_member(authority: &Authority) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a sync listener");
    let address = listener.local_addr().expect("its address").to_string();
    let server = authority.identity().server().expect("a server");
    let config = Arc::new(tls::alpn::selecting(
        server,
        &[xmip_core_cluster::sync::link::ALPN],
    ));
    std::thread::spawn(move || {
        // bounded: the node links before its follow returns; a failed test ends its process
        let (connection, _) = listener.accept().expect("the link");
        connection
            .set_read_timeout(Some(Duration::from_secs(10)))
            .expect("bounded");
        let mut guarded = tls::server(connection, config).expect("tls");
        let mut buffer = [0u8; 4096];
        while matches!(std::io::Read::read(&mut guarded, &mut buffer), Ok(read) if read > 0) {}
    });
    address
}

/// What `subscription` is handed within `within`, until `count` arrived.
#[must_use]
pub(crate) fn drained(
    subscription: &EventSubscription,
    count: usize,
    within: Duration,
) -> Vec<Event> {
    let deadline = Instant::now() + within;
    let mut heard = Vec::new();
    while heard.len() < count {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            break;
        }
        heard.extend(
            subscription
                .next(left, usize::MAX)
                .events
                .iter()
                .map(|event| event.as_ref().clone()),
        );
    }
    heard
}

/// Wait up to `within` for `done`.
pub(crate) fn until(within: Duration, mut done: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + within;
    while Instant::now() < deadline {
        if done() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    done()
}

/// Every failure, beneath the cluster.
#[must_use]
pub(crate) fn failures() -> Filter {
    Filter::everything()
        .ending(Outcome::Failure)
        .beneath(cluster())
}
