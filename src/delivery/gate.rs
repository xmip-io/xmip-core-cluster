//! Who may subscribe to a hub: the authorization gate it asks, once, at
//! every subscribe (ADR-0065 clause 4, and its amendment of 2026-09-26: no
//! subscriber is admitted for its place). A subscriber is the Party its
//! proven caller resolves to, never one it names, and is authorized as that
//! Party (ADR-0019, amendment 2026-11-11).
//!
//! The gate is one thing: the policies the hub is handed — those the
//! program hosting the hub builds from the authorize capability
//! ([`Hub::authorize_by`]); no node hands its own as it starts yet (open
//! problem 67). Who may subscribe is a policy and nothing beside it;
//! nothing configured is a refusal, as at every gate.

use std::sync::{Arc, RwLock};
use xcore::lock::ReadWriteLocked;

use identity::authorize::Authorizer;

use crate::delivery::hub::Hub;

/// The policies a hub's subscribers are authorized by, as a subscribe reads
/// them: one pointer to clone. Replaced whole, never changed in place, so it
/// is taken by `ReadWriteLocked` (rust-style.md section 7c).
pub(crate) struct Gate(RwLock<Policies>);

/// Every policy, shared and never changed.
pub(crate) type Policies = Arc<[Arc<dyn Authorizer>]>;

impl Gate {
    pub(crate) fn new(policies: Vec<Arc<dyn Authorizer>>) -> Self {
        Self(RwLock::new(Arc::from(policies)))
    }

    /// The policies now.
    pub(crate) fn policies(&self) -> Policies {
        Arc::clone(&self.0.read_locked())
    }
}

impl Hub {
    /// Authorize every subscriber by `policies` from now on, replacing what
    /// the hub was handed before: what a node starting hands the process's
    /// hub, and what a program hosting a hub of its own hands it.
    pub fn authorize_by(&self, policies: Vec<Arc<dyn Authorizer>>) {
        *self.inner.gate.0.write_locked() = Arc::from(policies);
    }
}

#[cfg(test)]
mod tests {
    use audit::program_audit::ProgramAudit;
    use audit_file::FileSink;
    use audit_file::temporary::Folder;
    use identity_party::authorize::PartyPolicy;
    use std::assert_matches;
    use std::path::Path;
    use xcore::PartyId;

    use super::*;
    use crate::delivery::subscriber::{Subscriber, fixture};
    use xevent::filter::Filter;

    fn subscriber(party: u128, at: &Path) -> Subscriber {
        fixture::subscriber(
            &fixture::party(PartyId::new(party)),
            ProgramAudit::new("xmip-core-event tests", Some(FileSink::new(at))),
        )
    }

    #[test]
    fn a_subscriber_in_this_process_is_refused_until_a_policy_allows_its_party() {
        let at = Folder::new("cluster-gate");
        let hub = Hub::new(Vec::new());
        let refused = hub.subscribe(subscriber(7, &at), Filter::everything(), 0);
        assert_matches!(refused, Err(_), "being here admits nobody");

        hub.authorize_by(vec![Arc::new(PartyPolicy::new().allow(PartyId::new(7)))]);
        assert_matches!(
            hub.subscribe(subscriber(7, &at), Filter::everything(), 0),
            Ok(_)
        );
        assert_matches!(
            hub.subscribe(subscriber(8, &at), Filter::everything(), 0),
            Err(_),
            "another Party in the same process is not allowed by it"
        );
    }
}
