//! What the sync plane could not do, as its own functions say it: each kind
//! keeps its cause (rust-style.md section 7c), and is said in the words the
//! node's audit records, where a link that could not be made or broke is
//! said unheard for it.

use std::{error, fmt, io};

/// Why the sync plane could not serve, follow, link or stop.
#[derive(Debug)]
pub(crate) enum SyncError {
    /// Xmip's TLS refused the identity, the handshake or the connection.
    Tls(tls::TlsError),
    /// A connect to a member failed.
    Connect(net::NetError),
    /// The operating system refused a socket's setting or a thread.
    System(io::Error),
    /// A member names no sync listener.
    NoListener,
    /// Where a member's sync listener answers, as it is named, has no port.
    NoPort(String),
    /// The member answered, and did not agree the Event link in the
    /// handshake.
    NotAgreed,
    /// A thread of the plane did not start: which, and why.
    Unstarted(&'static str, io::Error),
    /// A thread of the plane panicked: which, and what it said.
    Panicked(&'static str, String),
}

impl fmt::Display for SyncError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tls(failed) => fmt::Display::fmt(failed, f),
            Self::Connect(failed) => fmt::Display::fmt(failed, f),
            Self::System(failed) => fmt::Display::fmt(failed, f),
            Self::NoListener => f.write_str("it names no sync listener"),
            Self::NoPort(address) => write!(f, "'{address}' names no port"),
            Self::NotAgreed => f.write_str("the node did not agree the Event link"),
            Self::Unstarted(thread, _) => write!(f, "{thread} did not start"),
            Self::Panicked(thread, said) => write!(f, "{thread} panicked: {said}"),
        }
    }
}

impl error::Error for SyncError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Tls(failed) => Some(failed),
            Self::Connect(failed) => Some(failed),
            Self::System(failed) | Self::Unstarted(_, failed) => Some(failed),
            Self::NoListener | Self::NoPort(_) | Self::NotAgreed | Self::Panicked(..) => None,
        }
    }
}

impl From<tls::TlsError> for SyncError {
    fn from(failed: tls::TlsError) -> Self {
        Self::Tls(failed)
    }
}

impl From<net::NetError> for SyncError {
    fn from(failed: net::NetError) -> Self {
        Self::Connect(failed)
    }
}

impl From<io::Error> for SyncError {
    fn from(failed: io::Error) -> Self {
        Self::System(failed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::assert_matches;

    #[test]
    fn each_kind_is_said_as_the_audit_records_it_and_keeps_its_cause() {
        let refused = SyncError::from(io::Error::other("refused"));
        assert_eq!(refused.to_string(), "refused");
        assert_matches!(error::Error::source(&refused), Some(_));
        assert_eq!(
            SyncError::NoListener.to_string(),
            "it names no sync listener"
        );
        assert_eq!(
            SyncError::NoPort("localhost".to_string()).to_string(),
            "'localhost' names no port"
        );
        let unstarted = SyncError::Unstarted("the link's reading thread", io::Error::other("no"));
        assert_eq!(
            unstarted.to_string(),
            "the link's reading thread did not start"
        );
        assert_matches!(error::Error::source(&unstarted), Some(_));
        let panicked = SyncError::Panicked("a link's thread", "a defect".to_string());
        assert_eq!(panicked.to_string(), "a link's thread panicked: a defect");
        assert_matches!(error::Error::source(&panicked), None);
    }
}
