//! Any node is the cluster's door (ADR-0065, amendment 2026-10-02): a
//! subscriber on any node hears the matching Events of every node, once
//! each, and nothing its filter refuses crosses; a node that goes down is
//! said to be unheard and is heard again when it is back; a node that
//! joins is followed. Two and three nodes in this process, each its own
//! hub on its own sync listener, over Xmip's mutual TLS; and a sync
//! listener held to its counts against peers that hold it up.
#![expect(
    clippy::expect_used,
    reason = "a test's helper: a failed expect is the test failing"
)]

#[path = "sync/test_cluster.rs"]
mod test_cluster;

use std::collections::BTreeSet;
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use net::fixture::holding::{Dribbling, closed, silent};
use node::Capability;
use test_cluster::{
    Authority, Roster, TestNode, drained, failures, name, node, silent_member, until,
};
use xcore::lock::Locked;
use xcore::{Clock, SystemClock};
use xevent::filter::Filter;
use xevent::outcome::Outcome;
use xmip_core_cluster::{Member, Timing};

const WITHIN: Duration = Duration::from_secs(5);

#[test]
fn a_subscriber_on_either_of_two_nodes_hears_both_once_each() {
    let (authority, roster) = (Authority::new(), Arc::new(Roster::default()));
    let one = TestNode::join(&name(0), &authority, &roster);
    let two = TestNode::join(&name(1), &authority, &roster);
    TestNode::follow(&[&one, &two]);

    let on_one = one.subscribe(1, failures());
    let on_two = two.subscribe(2, failures());
    let raised = [
        one.raise(Outcome::Failure),
        two.raise(Outcome::Failure),
        two.raise(Outcome::Failure),
    ];

    for subscription in [&on_one, &on_two] {
        let heard = drained(subscription, 3, WITHIN);
        let ids: BTreeSet<_> = heard.iter().map(|event| event.id).collect();
        assert_eq!(heard.len(), 3, "{heard:?}");
        assert_eq!(ids, raised.iter().map(|event| event.id).collect());
        assert!(
            drained(subscription, 1, Duration::from_millis(50)).is_empty(),
            "no duplicate"
        );
    }
}

#[test]
fn three_nodes_each_subscriber_hears_every_node_and_nothing_twice() {
    let (authority, roster) = (Authority::new(), Arc::new(Roster::default()));
    let nodes: Vec<TestNode> = (0..3)
        .map(|place| TestNode::join(&name(place), &authority, &roster))
        .collect();
    TestNode::follow(&nodes.iter().collect::<Vec<_>>());

    let subscriptions: Vec<_> = nodes
        .iter()
        .enumerate()
        .map(|(at, each)| each.subscribe(at as u128 + 1, failures()))
        .collect();
    let raised: Vec<_> = nodes
        .iter()
        .map(|each| each.raise(Outcome::Failure))
        .collect();

    for subscription in &subscriptions {
        let heard = drained(subscription, 3, WITHIN);
        let scopes: BTreeSet<_> = heard.iter().map(|event| event.scope.clone()).collect();
        assert_eq!(heard.len(), 3, "{heard:?}");
        assert_eq!(scopes.len(), 3, "one from each node: {scopes:?}");
        assert!(heard.iter().all(|event| raised.contains(event)));
        assert!(
            drained(subscription, 1, Duration::from_millis(50)).is_empty(),
            "no duplicate"
        );
    }
}

#[test]
fn what_no_filter_wants_never_crosses() {
    let (authority, roster) = (Authority::new(), Arc::new(Roster::default()));
    let one = TestNode::join(&name(0), &authority, &roster);
    let two = TestNode::join(&name(1), &authority, &roster);
    TestNode::follow(&[&one, &two]);

    let on_one = one.subscribe(1, failures());
    // A subscriber on the second node itself sees what it raises, so it is
    // raised.
    let on_two = two.subscribe(2, Filter::everything());
    two.raise(Outcome::Success);
    two.raise(Outcome::Failure);

    assert_eq!(drained(&on_two, 2, WITHIN).len(), 2);
    let heard = drained(&on_one, 2, Duration::from_millis(200));
    assert_eq!(heard.len(), 1, "only the failure crossed: {heard:?}");
    assert_eq!(heard[0].outcome, Outcome::Failure);
    // What crossed is what the link carried: the success never left the second.
    assert_eq!(one.hub.unheard(), Vec::new());
}

#[test]
fn a_node_down_is_unheard_and_heard_again_when_it_is_back() {
    let (authority, roster) = (Authority::new(), Arc::new(Roster::default()));
    let one = TestNode::join(&name(0), &authority, &roster);
    let mut two = TestNode::join(&name(1), &authority, &roster);
    let three = TestNode::join(&name(2), &authority, &roster);
    TestNode::follow(&[&one, &two, &three]);
    let on_one = one.subscribe(1, failures());
    let address = roster
        .0
        .lock()
        .expect("roster")
        .iter()
        .find(|member| member.node == node(&name(1)))
        .expect("the second node")
        .address
        .clone()
        .expect("its sync listener");

    two.leave();
    // The subscriber itself is told, with no Event: its drain wakes.
    let told = on_one.next(WITHIN, 1);
    assert!(told.events.is_empty() && told.unheard_changed, "{told:?}");
    assert_eq!(told.unheard.len(), 1, "{told:?}");
    assert_eq!(told.unheard[0].node, node(&name(1)));
    assert_eq!(told.unheard[0].by, node(&name(0)));
    assert!(
        told.unheard[0]
            .said()
            .starts_with(&format!("not hearing {} since ", node(&name(1))))
    );
    // The third is heard throughout: a node down blocks no other.
    three.raise(Outcome::Failure);
    assert_eq!(drained(&on_one, 1, WITHIN).len(), 1);

    let port = address.rsplit_once(':').expect("port").1;
    let listener = TcpListener::bind(format!("127.0.0.1:{port}")).expect("the same port");
    let back = TestNode::join_on(&name(1), listener, &authority, &roster);
    assert!(
        until(WITHIN, || one.hub.unheard().is_empty()),
        "the second is heard again: {:?}",
        one.hub.unheard()
    );
    // Told again, with no one unheard.
    let told = on_one.next(WITHIN, 1);
    assert!(told.unheard_changed && told.unheard.is_empty(), "{told:?}");
    back.raise(Outcome::Failure);
    let heard = drained(&on_one, 1, WITHIN);
    assert_eq!(heard.len(), 1);
    assert_eq!(
        heard[0].scope,
        format!("{}/ReceiveLocation/orders", node(&name(1)))
    );
}

#[test]
fn a_member_naming_no_sync_listener_is_unheard_and_said_why() {
    let (authority, roster) = (Authority::new(), Arc::new(Roster::default()));
    let one = TestNode::join(&name(0), &authority, &roster);
    roster.add(Member {
        node: node(&name(1)),
        address: None,
        capability: Capability::none(),
        operate: None,
        storage_place: None,
        stopped: None,
    });
    TestNode::follow(&[&one]);
    let unheard = one.hub.unheard();
    assert_eq!(unheard.len(), 1, "{unheard:?}");
    assert_eq!(unheard[0].node, node(&name(1)));
    assert!(
        unheard[0].said().contains("it names no sync listener"),
        "{}",
        unheard[0].said()
    );
}

#[test]
fn a_member_silent_for_its_silence_on_the_nodes_clock_is_unheard() {
    let (authority, roster) = (Authority::new(), Arc::new(Roster::default()));
    // Short, so the socket looks at the clock again and again while it stands.
    let silence = Duration::from_millis(20);
    let timing = Timing {
        silence,
        ..Timing::default()
    };
    let one = TestNode::join_timed(&name(0), &authority, &roster, timing);
    roster.add(Member {
        node: node(&name(1)),
        address: Some(silent_member(&authority)),
        capability: Capability::none(),
        operate: None,
        storage_place: None,
        stopped: None,
    });
    TestNode::follow(&[&one]);
    // Linked, and heard while the node's clock stands, though it beats not
    // for many times its silence by the operating system's.
    assert!(!until(silence * 10, || !one.hub.unheard().is_empty()));

    // Stepped past its silence, as often as it is looked at, since the
    // link's reading thread may begin its watch after the first.
    assert!(until(WITHIN, || {
        one.clock.pass(silence);
        !one.hub.unheard().is_empty()
    }));
    let unheard = one.hub.unheard();
    assert_eq!(unheard[0].node, node(&name(1)));
    assert!(
        unheard[0].said().contains("silent"),
        "{}",
        unheard[0].said()
    );
}

#[test]
fn a_node_that_joins_is_followed_and_one_that_leaves_is_not_missing() {
    let (authority, roster) = (Authority::new(), Arc::new(Roster::default()));
    let one = TestNode::join(&name(0), &authority, &roster);
    let on_one = one.subscribe(1, failures());

    let two = TestNode::join(&name(1), &authority, &roster);
    TestNode::follow(&[&one, &two]);
    assert!(until(WITHIN, || one
        .plane
        .as_ref()
        .is_some_and(|plane| plane.members().len() == 1)));
    // The follow made the link; a subscribe made now returns once it
    // carries its filter, and the one made before is carried as well.
    let again = one.subscribe(3, failures());
    two.raise(Outcome::Failure);
    assert_eq!(drained(&on_one, 1, WITHIN).len(), 1);
    assert_eq!(drained(&again, 1, WITHIN).len(), 1);

    roster.remove(&node(&name(1)));
    TestNode::follow(&[&one]);
    assert!(until(WITHIN, || one
        .plane
        .as_ref()
        .is_some_and(|plane| plane.members().is_empty())));
    assert!(
        one.hub.unheard().is_empty(),
        "a member that left is not missing"
    );
}

/// A Clock that holds the thread reading a link the first time it asks once
/// armed, until told to go on, or, untold, once `WITHIN` passed.
struct Holding {
    armed: AtomicBool,
    held: SyncSender<()>,
    go: Mutex<Receiver<()>>,
    told: AtomicBool,
}

impl Clock for Holding {
    fn unix_timestamp_nanos(&self) -> i128 {
        SystemClock.unix_timestamp_nanos()
    }

    fn monotonic_nanos(&self) -> i128 {
        let reading = std::thread::current().name() == Some("xmip-event-upstream-read");
        if reading && self.armed.swap(false, Ordering::SeqCst) {
            self.held.send(()).expect("the test listens");
            let told = self.go.locked().recv_timeout(WITHIN).is_ok();
            self.told.store(told, Ordering::SeqCst);
        }
        SystemClock.monotonic_nanos()
    }
}

#[test]
fn a_link_slow_to_end_holds_up_nobody_who_asks_for_the_members() {
    let (authority, roster) = (Authority::new(), Arc::new(Roster::default()));
    let one = TestNode::join(&name(0), &authority, &roster);
    let ((held, holding), (go, let_go)) = (sync_channel(1), sync_channel(1));
    let clock = Arc::new(Holding {
        armed: AtomicBool::new(false),
        held,
        go: Mutex::new(let_go),
        told: AtomicBool::new(false),
    });
    let told = Arc::<Holding>::clone(&clock);
    let two = TestNode::join_clocked(&name(1), &authority, &roster, told);
    let plane = two.plane.as_ref().expect("joined");
    plane.follow();
    let _heard = two.subscribe(2, failures());
    assert_eq!(plane.members().len(), 1);

    // The link's reading held in what the next Event wakes, so the link
    // cannot end; and its member gone meanwhile.
    clock.armed.store(true, Ordering::SeqCst);
    one.raise(Outcome::Failure);
    holding.recv_timeout(WITHIN).expect("the link reads");
    roster.remove(&node(&name(0)));
    std::thread::scope(|scope| {
        let followed = scope.spawn(|| plane.follow());
        assert!(until(WITHIN, || plane.members().is_empty()), "it left");
        go.send(()).expect("told");
        followed.join().expect("followed");
    });
    assert!(
        clock.told.load(Ordering::SeqCst),
        "told while its link ended"
    );
}

#[test]
fn a_link_is_not_an_event_subscription_an_operator_lists_or_acts_on() {
    let (authority, roster) = (Authority::new(), Arc::new(Roster::default()));
    let one = TestNode::join(&name(0), &authority, &roster);
    let two = TestNode::join(&name(1), &authority, &roster);
    TestNode::follow(&[&one, &two]);
    let on_one = one.subscribe(1, failures());
    two.raise(Outcome::Failure);
    assert_eq!(drained(&on_one, 1, WITHIN).len(), 1);

    // The second serves the first's link, and lists none of it.
    assert_eq!(two.hub.standing(&node(&name(1))), Vec::new());
    assert_eq!(two.hub.subscriptions(), 0);
    let listed = one.hub.standing(&node(&name(0)));
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].delivered, 1);
}

/// The sync listener held to its counts and its handshake's deadline in
/// all (`[tuning] sync_connections`, `sync_handshakes`, `sync_handshake`;
/// `net::fixture::holding`): a connection past either count is closed as it
/// is accepted, and a peer dribbling its hello a byte at a time is cut when
/// one saying nothing is.
#[test]
fn the_sync_listener_closes_a_connection_past_its_counts_and_cuts_a_dribbled_handshake() {
    let authority = Authority::new();
    let (short, within) = (Duration::from_millis(200), Duration::from_millis(800));
    let timing = Timing {
        connections: 2,
        handshake: within,
        ..Timing::default()
    };
    let one = TestNode::join_timed(&name(0), &authority, &Arc::default(), timing);
    let at = one.plane.as_ref().expect("joined").address();
    // Before the connects: the listener's deadline runs from each accept.
    let began = Instant::now();
    let mut slow = Dribbling::to(at, WITHIN);
    let mut quiet = silent(at, short);
    let mut third = silent(at, WITHIN);
    assert!(closed(&mut third), "the third connection is closed");
    assert!(!closed(&mut quiet), "the silent one taken is held");
    assert!(
        closed(&mut slow.tcp),
        "the slow one is cut, though it never stops"
    );
    let cut = began.elapsed();
    assert!(
        cut >= within && cut < within * 4,
        "cut after {cut:?}, the deadline {within:?}"
    );

    let timing = Timing {
        handshakes: 1,
        ..Timing::default()
    };
    let two = TestNode::join_timed(&name(1), &authority, &Arc::default(), timing);
    let at = two.plane.as_ref().expect("joined").address();
    let mut first = silent(at, short);
    let mut second = silent(at, WITHIN);
    assert!(closed(&mut second), "the second handshake is refused");
    assert!(!closed(&mut first), "the first is held");
}
