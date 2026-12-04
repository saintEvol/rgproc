use std::time::Duration;

/// How long the client waits, and how long it pauses between attempts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientTimings {
    /// How long one request waits for one node.
    pub attempt_timeout: Duration,
    /// How long one logical request keeps trying nodes and leaders.
    pub operation_timeout: Duration,
    /// The pause before the next attempt.
    pub retry_pause: Duration,
}

/// How much earlier than the time of an attempt a connection is given up on, so that
/// its timeout is told from the timeout of the request.
const CONNECT_LEAD: Duration = Duration::from_millis(50);

impl ClientTimings {
    /// How long a connection, the handshake included, may take: the time of an
    /// attempt less a lead, and never less than half of it.
    ///
    /// A connection that is not made in time means nothing was sent, which the caller
    /// has to know. The timeout of the request as a whole says nothing of that: by
    /// then the request may be on its way. The two are told apart by which timer ran
    /// out, and the timer of the request starts first, the moment the request is
    /// made, while the connector starts its own when it is first polled, a moment
    /// later. Were the two given the same time, the request would always be cut by
    /// its own timer, and a node that cannot be reached would pass for one that may
    /// have taken the request. That holds for an attempt that gets the whole time of
    /// one, which the exchange makes after its first. The first may be cut short by
    /// the time left: cut to no more than the time a connection is given, it is
    /// classed as one that may have been sent.
    pub(crate) fn connect_timeout(&self) -> Duration {
        self.attempt_timeout
            .saturating_sub(CONNECT_LEAD)
            .max(self.attempt_timeout / 2)
    }
}

impl Default for ClientTimings {
    fn default() -> Self {
        Self {
            attempt_timeout: Duration::from_secs(2),
            operation_timeout: Duration::from_secs(10),
            retry_pause: Duration::from_millis(50),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::ClientTimings;

    #[test]
    fn a_connection_is_given_a_little_less_time_than_the_attempt() {
        let timings = ClientTimings::default();
        assert_eq!(
            timings.connect_timeout(),
            Duration::from_millis(1950),
            "fifty milliseconds less than the attempt"
        );

        // A short attempt keeps half of its time for the connection at least.
        let timings = ClientTimings {
            attempt_timeout: Duration::from_millis(80),
            ..ClientTimings::default()
        };
        assert_eq!(timings.connect_timeout(), Duration::from_millis(40));
        let timings = ClientTimings {
            attempt_timeout: Duration::from_millis(10),
            ..ClientTimings::default()
        };
        assert_eq!(timings.connect_timeout(), Duration::from_millis(5));
    }
}
