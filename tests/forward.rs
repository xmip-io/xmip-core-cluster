//! At least once over the wire: an Event the wire failed is kept, in
//! order, until it is acknowledged; the retry guard decides each attempt;
//! what was carried and what was given up on is audited.

use std::fs;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use audit::keeper::settle;
use audit::program_audit::ProgramAudit;
use audit_file::FileSink;
use audit_file::temporary::Folder;
use identity_party::authorize::PartyPolicy;
use node::Stage;
use resilience::Guard;
use retry::Retry;
use xcore::lock::Locked;
use xcore::{Failure, PartyId};
use xevent::Event;
use xevent::binding::{Carried, Mode, Rules};
use xevent::filter::Filter;
use xevent::outcome::Outcome;
use xevent::wire::Wire;
use xmip_core_cluster::delivery::forward::Forwarder;
use xmip_core_cluster::delivery::hub::Hub;
use xmip_core_cluster::delivery::subscriber::fixture;

/// A far end that refuses the first `refusing` attempts, then keeps what
/// it is given and the Party it was carried to.
struct FarEnd {
    refusing: Mutex<u32>,
    kept: Mutex<Vec<(PartyId, Carried)>>,
}

/// The far end's binding: a prefix, and every other rule the default.
struct Plain;

impl Rules for Plain {
    fn prefix(&self) -> &'static str {
        "ev-"
    }
}

/// The far end as the forwarder holds it, the test holding it too.
struct Shared(Arc<FarEnd>);

impl Wire for Shared {
    fn rules(&self) -> &dyn Rules {
        &Plain
    }

    fn carry(&self, party: PartyId, carried: &Carried) -> Result<(), Failure> {
        let mut refusing = self.0.refusing.locked();
        if *refusing > 0 {
            *refusing -= 1;
            return Err(Failure::retryable("the far end is busy"));
        }
        drop(refusing);
        self.0.kept.locked().push((party, carried.clone()));
        Ok(())
    }
}

#[test]
fn an_event_is_kept_until_the_wire_takes_it_and_arrives_in_order() {
    let at = Folder::new("cluster-forward");
    let party = PartyId::new(9);
    let hub = Hub::new(vec![Arc::new(PartyPolicy::new().allow(party))]);
    let subscriber = fixture::subscriber(
        &fixture::party(party),
        ProgramAudit::new("xmip-core-event tests", Some(FileSink::new(&*at))),
    );
    let subscription = hub
        .subscribe(subscriber, Filter::everything(), 0)
        .expect("allowed");
    let far = Arc::new(FarEnd {
        refusing: Mutex::new(3),
        kept: Mutex::new(Vec::new()),
    });
    let mut forwarder = Forwarder::new(subscription, Mode::Binary, Shared(Arc::clone(&far)));
    let scope = format!(
        "{}/SendPort/b",
        configure::fixture::test_cluster().node_scope(0)
    );
    let first = Event::completed(Stage::Send, Outcome::Failure, scope.as_str());
    let second = Event::completed(Stage::Send, Outcome::Success, scope);
    assert_eq!(
        hub.publish(first.clone()),
        1,
        "the one subscription took it"
    );
    assert_eq!(
        hub.publish(second.clone()),
        1,
        "the one subscription took it"
    );

    let twice = Retry::new(2, Duration::ZERO);
    let guards: [&dyn Guard; 1] = [&twice];
    let gave_up = forwarder.pump(Duration::from_millis(50), &guards);

    assert_eq!(gave_up.carried, 0, "two attempts, both refused");
    assert_eq!(gave_up.pending, 2, "both kept, in order");
    assert_eq!(gave_up.gave_up.as_deref(), Some("the far end is busy"));

    let carried = forwarder.pump(Duration::ZERO, &guards);

    assert_eq!(carried.carried, 2);
    assert_eq!(carried.pending, 0);
    let ids: Vec<String> = far
        .kept
        .lock()
        .expect("kept")
        .iter()
        .map(|(to, carried)| {
            assert_eq!(*to, party, "carried to the subscriber's Party");
            let wire_event = Plain.read(carried).expect("a WireEvent");
            wire_event.id
        })
        .collect();
    assert_eq!(ids, [first.id.to_string(), second.id.to_string()]);
    settle();
    let audit = fs::read_to_string(at.join(audit::audit_store::FILE_NAME)).expect("audited");
    assert!(audit.contains("given up for now"), "{audit}");
    assert!(audit.contains("2 Events carried"), "{audit}");
}
