use std::{error, fmt};
use tonic::{Code, Status};

/// Errors distinguish a remote gRPC status from local configuration and decoding failures.
#[derive(Debug)]
pub enum Error {
    Rpc(Box<Status>),
    Configuration(&'static str),
    Transport(tonic::transport::Error),
    Json(serde_json::Error),
    Protocol(&'static str),
    InvalidArgument(&'static str),
    Closed,
    DeadlineExceeded,
    SnapshotTooLarge { limit: usize },
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rpc(status) => status.fmt(f),
            Self::Configuration(why) => write!(f, "invalid Agent Board configuration: {why}"),
            Self::Transport(error) => {
                write!(f, "invalid Agent Board transport configuration: {error}")
            }
            Self::Json(error) => write!(f, "invalid Agent Board JSON: {error}"),
            Self::Protocol(why) => write!(f, "invalid Agent Board response: {why}"),
            Self::InvalidArgument(why) => write!(f, "invalid Agent Board request: {why}"),
            Self::Closed => f.write_str("Agent Board is closed"),
            Self::DeadlineExceeded => f.write_str("Agent Board deadline exceeded"),
            Self::SnapshotTooLarge { limit } => {
                write!(f, "full Run snapshot exceeds the {limit} byte limit")
            }
        }
    }
}

impl error::Error for Error {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Rpc(status) => Some(status.as_ref()),
            Self::Transport(error) => Some(error),
            Self::Json(error) => Some(error),
            _ => None,
        }
    }
}

impl From<tonic::transport::Error> for Error {
    fn from(error: tonic::transport::Error) -> Self {
        Self::Transport(error)
    }
}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Self::Json(error)
    }
}

impl From<Status> for Error {
    fn from(status: Status) -> Self {
        // Tonic reports its local deadline as Cancelled, with a typed cause.
        // Do not reinterpret a remote Cancelled status, which has no cause.
        let mut source = error::Error::source(&status);
        while let Some(cause) = source {
            if cause.is::<tonic::TimeoutExpired>() {
                return Self::DeadlineExceeded;
            }
            source = cause.source();
        }
        Self::Rpc(Box::new(status))
    }
}

impl Error {
    /// The original gRPC status, including its details and metadata, if one was returned.
    pub fn status(&self) -> Option<&Status> {
        match self {
            Self::Rpc(status) => Some(status),
            _ => None,
        }
    }

    pub fn code(&self) -> Option<Code> {
        self.status().map(Status::code)
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

pub(crate) fn required<T>(value: Option<T>, field: &'static str) -> Result<T> {
    value.ok_or(Error::Protocol(field))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_transport_deadline_does_not_mask_remote_cancelled() {
        let timeout = tonic::TimeoutExpired(());
        let expected_message = timeout.to_string();
        assert!(matches!(
            Error::from(Status::from_error(Box::new(timeout))),
            Error::DeadlineExceeded
        ));
        let remote = Error::from(Status::cancelled(&expected_message));
        assert_eq!(remote.code(), Some(Code::Cancelled));
        assert_eq!(remote.status().unwrap().message(), expected_message);
    }
}
