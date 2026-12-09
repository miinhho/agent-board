use std::time::Duration;

use crate::{Error, Result};

/// Seconds since the Unix epoch and the fractional nanoseconds, with no loss of precision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timestamp {
    pub seconds: i64,
    pub nanos: i32,
}

impl From<prost_types::Timestamp> for Timestamp {
    fn from(value: prost_types::Timestamp) -> Self {
        Self {
            seconds: value.seconds,
            nanos: value.nanos,
        }
    }
}

impl From<Timestamp> for prost_types::Timestamp {
    fn from(value: Timestamp) -> Self {
        Self {
            seconds: value.seconds,
            nanos: value.nanos,
        }
    }
}

pub(crate) fn encode_duration(value: Duration) -> Result<prost_types::Duration> {
    // Well-known Duration's documented maximum, not the width of the wire field.
    const MAX_SECONDS: u64 = 315_576_000_000;
    if value.as_secs() > MAX_SECONDS {
        return Err(Error::InvalidArgument(
            "duration is outside the supported range",
        ));
    }
    Ok(prost_types::Duration {
        seconds: value.as_secs() as i64,
        nanos: value.subsec_nanos() as i32,
    })
}

pub(crate) fn decode_duration(value: prost_types::Duration) -> Result<Duration> {
    let seconds = u64::try_from(value.seconds).ok();
    let nanos = u32::try_from(value.nanos)
        .ok()
        .filter(|&nanos| nanos < 1_000_000_000);
    match (seconds, nanos) {
        (Some(seconds), Some(nanos)) => Ok(Duration::new(seconds, nanos)),
        _ => Err(Error::Protocol("invalid duration")),
    }
}
