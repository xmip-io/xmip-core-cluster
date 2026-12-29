//! What an operator does to an Event subscription: pause it, resume it,
//! remove it (ADR-0065, amendment 2026-09-29).
//!
//! The acts are the Event subscription type's (`xmip-core-action`;
//! ADR-0052, amendment 2026-12-09): an action belongs to the type of an
//! object, and the type implements the trait that declares its actions.
//! Every surface names one by its typed identifier. [`Hub::act`] is the one
//! place an act on an Event subscription is applied: paused, a subscription
//! keeps queuing up to its capacity and hands nothing over; resumed, it
//! hands over what queued; removed, it is closed and gone. Every act is
//! recorded in the subscriber's own audit, with who took it, and an act on
//! a subscription that is not there is refused in words. Who may act at all
//! is the surface's to decide by role; the hub applies what reaches it.

use action::{Act, EVENT_SUBSCRIPTION};
use observe::PauseState;
use xcore::Severity;

use crate::delivery::audit_trail::{described, record};
use crate::delivery::hub::Hub;
use xevent::EventError;

impl Hub {
    /// Apply `act` to the subscription numbered `id`, by `who`, and say what
    /// came of it. Audited in the subscriber's audit.
    ///
    /// # Errors
    /// REFUSED, in words, when no subscription of that number is held here:
    /// it was removed, or never made.
    pub fn act(&self, id: u64, act: Act, who: &str) -> Result<String, EventError> {
        let Some(slot) = self.slot(id) else {
            return Err(EventError::new(format!(
                "REFUSED: no subscription {id} is held here; it was removed, or never made"
            )));
        };
        let said = match act {
            Act::Pause if slot.queue.hold(PauseState::Paused) => format!(
                "subscription {id} paused by {who}; it keeps queuing up to its capacity \
                 and hands nothing over until it is resumed"
            ),
            Act::Pause => format!("subscription {id} was already paused"),
            Act::Resume if slot.queue.hold(PauseState::Active) => {
                format!("subscription {id} resumed by {who}; what queued is handed over")
            }
            Act::Resume => format!("subscription {id} was not paused"),
            Act::Remove => {
                slot.queue.close();
                self.forget(id);
                format!("subscription {id} removed by {who}")
            }
            // No act an Event subscription takes: refused in its type's words.
            Act::Replay | Act::Dismiss | Act::Debug | Act::Activate | Act::Deactivate => {
                return Err(EventError::new(
                    EVENT_SUBSCRIPTION.takes(act).err().unwrap_or_default(),
                ));
            }
        };

        let mut about = described(&slot.subscriber, &slot.filter);
        about.insert("subscription".to_string(), id.to_string());
        about.insert("by".to_string(), who.to_string());
        record(
            &slot.subscriber,
            &EVENT_SUBSCRIPTION.audit(act),
            Severity::Information,
            &said,
            about,
        );
        Ok(said)
    }
}
