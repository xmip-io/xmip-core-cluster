//! A node leaving the sync plane ends its links within a millisecond beyond
//! the threads its stop wakes, the fastest of five, beside a plain wake
//! measured in the same rounds (open problem 342): each link reading for
//! its member's next frame, a beat a second away. Until 2026-12-28 each
//! read looked every 50 ms at whether its side was ending, and a stop
//! waited out what was left of it. Held by its wall clock alone
//! (`xcore::latency::woke_beside_a_plain_wake`): the member it leaves, in
//! the same process, answers its going with handshakes of its own.

use std::sync::Arc;
use std::time::{Duration, Instant};

use xcore::latency::{PlainWake, spread, woke_beside_a_plain_wake};

use xevent::outcome::Outcome;

use super::test_cluster::{Authority, Roster, TestNode, failures, name, node};

/// How many stops are timed.
const STOPS: usize = 25;

/// The wakes a stop makes, each thread's to end and the stopping thread's as
/// it joins it: the one following the members, the accepting one, the two of
/// the link the other member made, and the two of the link this node made.
const WOKEN: u32 = 12;

/// An Event raised on `from` and heard on `to`: the link `to` made to
/// `from` is up at both ends. One followed is up at the end that made it,
/// and `from` may still be verifying the certificate it presented, which a
/// stop waits out.
fn crossed(from: &TestNode, to: &TestNode, party: u128) {
    let heard = to.subscribe(party, failures());
    for _ in 0..50 {
        from.raise(Outcome::Failure);
        if !heard.next(Duration::from_millis(100), 1).events.is_empty() {
            return;
        }
    }
    panic!("no Event crossed");
}

#[test]
fn a_node_leaves_the_sync_plane_within_a_millisecond_beyond_its_wakes() {
    const WHAT: &str = "a node leaving the sync plane";
    let (authority, roster) = (Authority::new(), Arc::new(Roster::default()));
    let one = TestNode::join(&name(0), &authority, &roster);
    let plain = PlainWake::start();
    let (mut took, mut woke) = (Vec::new(), Vec::new());
    for _ in 0..STOPS {
        let mut two = TestNode::join(&name(1), &authority, &roster);
        TestNode::follow(&[&one, &two]);
        crossed(&one, &two, 1);
        crossed(&two, &one, 2);
        let began = Instant::now();
        two.leave();
        took.push(began.elapsed());
        woke.push(plain.round().0);
        roster.remove(&node(&name(1)));
        TestNode::follow(&[&one]);
    }
    let took = spread(WHAT, took).fastest_of_five;
    let usual = spread("a plain wake beside it", woke).fastest_of_five;
    woke_beside_a_plain_wake(WHAT, took, usual, WOKEN);
}
