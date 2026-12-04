use std::fmt;
use std::time::Duration;

use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;
use serde::ser::SerializeStruct;

use crate::server::state_machine::InvalidLeasePolicy;

/// The lease timings of one cluster, fixed when the cluster is configured.
///
/// The leader observes a session for `observe_window` after each applied `Open` or
/// effective renew before it proposes to reclaim the session. A client renews every
/// fifth of the window and stops admitting work three fifths after the first send of its
/// last confirmed renew, which leaves room for timeouts, scheduling and clock drift.
///
/// A policy is valid as it is built, and as it is read back: a window shorter than
/// [`Self::MIN_WINDOW`] is refused on both ways. The policy is fixed with the history of
/// the cluster, so one that cannot work could never be put right.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeasePolicy {
    observe_window: Duration,
}

impl LeasePolicy {
    /// A window of at least one second, so that the derived intervals are never zero.
    pub const MIN_WINDOW: Duration = Duration::from_secs(1);

    pub fn new(observe_window: Duration) -> Result<Self, InvalidLeasePolicy> {
        if observe_window < Self::MIN_WINDOW {
            return Err(InvalidLeasePolicy);
        }
        Ok(Self { observe_window })
    }

    /// How long the leader observes a session after each applied `Open` or effective
    /// renew.
    pub fn observe_window(&self) -> Duration {
        self.observe_window
    }

    /// How often a client renews.
    pub fn renew_interval(&self) -> Duration {
        self.observe_window / 5
    }

    /// How long a client keeps admitting work after the first send of its last
    /// confirmed renew.
    pub fn admission_window(&self) -> Duration {
        self.observe_window / 5 * 3
    }
}

impl fmt::Display for LeasePolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "observe window {:?}", self.observe_window)
    }
}

impl Serialize for LeasePolicy {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut said = serializer.serialize_struct("LeasePolicy", 1)?;
        said.serialize_field("observe_window", &self.observe_window)?;
        said.end()
    }
}

impl<'de> Deserialize<'de> for LeasePolicy {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // The shape of a policy as it travels and as it is kept.
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Said {
            observe_window: Duration,
        }
        let said = Said::deserialize(deserializer)?;
        Self::new(said.observe_window).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::LeasePolicy;

    #[test]
    fn a_window_too_short_is_refused_as_it_is_built_and_as_it_is_read() {
        assert!(LeasePolicy::new(Duration::ZERO).is_err());
        assert!(LeasePolicy::new(Duration::from_millis(999)).is_err());
        // What travels and what is kept is JSON: read back, it is checked the same.
        let too_short = r#"{"observe_window":{"secs":0,"nanos":500000000}}"#;
        let read: Result<LeasePolicy, _> = serde_json::from_str(too_short);
        let refused = read.expect_err("a window of half a second cannot work");
        assert!(
            refused.to_string().contains("shorter than one second"),
            "{refused}"
        );

        let said = r#"{"observe_window":{"secs":15,"nanos":0}}"#;
        let policy: LeasePolicy =
            serde_json::from_str(said).expect("a window of fifteen seconds works");
        assert_eq!(policy, LeasePolicy::new(Duration::from_secs(15)).unwrap());
        assert_eq!(
            serde_json::to_string(&policy).unwrap(),
            r#"{"observe_window":{"secs":15,"nanos":0}}"#
        );
    }
}
