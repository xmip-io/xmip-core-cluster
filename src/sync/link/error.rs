//! What the Event link could not read, write or answer, as its own
//! functions say it: each kind keeps its cause (rust-style.md section 7c),
//! and is said in the words the node's audit records when the link ends.

use std::{error, fmt, io};

use xevent::EventError;

/// Why a frame of the Event link could not be read, written or answered.
#[derive(Debug)]
#[non_exhaustive]
pub enum LinkError {
    /// The connection failed while a frame was read.
    Read(net::NetError),
    /// The connection failed while frames were written.
    Write(io::Error),
    /// A frame that is not one, or an Event the wire form refuses.
    Frame(EventError),
    /// The answering node asked what only an asking node asks.
    Asked,
    /// The asking node said what only an answering node says.
    Answered,
}

impl fmt::Display for LinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read(failed) => fmt::Display::fmt(failed, f),
            Self::Write(failed) => fmt::Display::fmt(failed, f),
            Self::Frame(failed) => fmt::Display::fmt(failed, f),
            Self::Asked => f.write_str("the node asked what only an asking node asks"),
            Self::Answered => f.write_str("the node said what only an answering node says"),
        }
    }
}

impl error::Error for LinkError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Read(failed) => Some(failed),
            Self::Write(failed) => Some(failed),
            Self::Frame(failed) => Some(failed),
            Self::Asked | Self::Answered => None,
        }
    }
}

impl From<net::NetError> for LinkError {
    fn from(failed: net::NetError) -> Self {
        Self::Read(failed)
    }
}

impl From<io::Error> for LinkError {
    fn from(failed: io::Error) -> Self {
        Self::Write(failed)
    }
}

impl From<EventError> for LinkError {
    fn from(failed: EventError) -> Self {
        Self::Frame(failed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::assert_matches;

    #[test]
    fn each_kind_is_said_as_the_audit_records_it_and_keeps_its_cause() {
        let broke = LinkError::from(io::Error::other("broken pipe"));
        assert_eq!(broke.to_string(), "broken pipe");
        assert_matches!(error::Error::source(&broke), Some(_));
        let frame = LinkError::from(EventError::new("an empty frame on the Event link"));
        assert_eq!(frame.to_string(), "an empty frame on the Event link");
        assert_eq!(
            LinkError::Asked.to_string(),
            "the node asked what only an asking node asks"
        );
        assert_matches!(error::Error::source(&LinkError::Answered), None);
    }
}
