//! How long, in a row, every attempt of the command in flight was refused before
//! the log.

use std::time::Duration;

use tokio::time::Instant;

/// The time a command a node may have taken was refused before the log, in a row.
///
/// It counts only while the command is in flight: a renew parks it, and the time
/// of the renew is no refusal. Any other outcome of the command ends the row, and
/// the next refusal starts one of its own.
#[derive(Debug, Default)]
pub(crate) struct Refusals {
    /// What the refusals of the row before the last park came to.
    before_the_park: Duration,
    /// Since when the attempts are refused, since the row began or the command
    /// started again after a park.
    since: Option<Instant>,
}

impl Refusals {
    /// An attempt of the command was refused before the log. Whether the refusals of
    /// the row came to `budget` in a row, this one included.
    pub(crate) fn refused(&mut self, budget: Duration) -> bool {
        let since = *self.since.get_or_insert_with(Instant::now);
        self.before_the_park.saturating_add(since.elapsed()) >= budget
    }

    /// The command parks for a renew: the time until it starts again is no refusal.
    pub(crate) fn parked(&mut self) {
        if let Some(since) = self.since.take() {
            self.before_the_park += since.elapsed();
        }
    }

    /// An outcome of the command that is no refusal before the log: the row is over,
    /// and its time is kept no more.
    pub(crate) fn ended(&mut self) {
        self.before_the_park = Duration::ZERO;
        self.since = None;
    }

    /// A row that came to `lasted` before the last park, for a test of the driver.
    #[cfg(test)]
    pub(crate) fn already(lasted: Duration) -> Self {
        Self {
            before_the_park: lasted,
            since: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn going(&self) -> bool {
        self.since.is_some()
    }

    #[cfg(test)]
    pub(crate) fn stood(&self) -> Duration {
        self.before_the_park
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::Refusals;

    #[tokio::test(start_paused = true)]
    async fn refusals_count_only_while_the_command_is_in_flight() {
        let mut refusals = Refusals::default();
        let budget = Duration::from_secs(10);

        // Three seconds of refusals, then the renew parks the command for two.
        assert!(!refusals.refused(budget));
        tokio::time::advance(Duration::from_secs(3)).await;
        refusals.parked();
        tokio::time::advance(Duration::from_secs(2)).await;

        // The command starts again. Its refusals add to those before the park, and
        // the park is not counted: six more seconds are not a budget yet, seven are.
        assert!(!refusals.refused(budget));
        tokio::time::advance(Duration::from_secs(6)).await;
        assert!(!refusals.refused(budget));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(refusals.refused(budget));

        // A budget already spent before the park is over at the first refusal after it.
        let mut refusals = Refusals::default();
        assert!(!refusals.refused(budget));
        tokio::time::advance(Duration::from_secs(10)).await;
        refusals.parked();
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(refusals.refused(budget));
    }

    #[tokio::test(start_paused = true)]
    async fn an_outcome_that_is_no_refusal_ends_the_row() {
        let mut refusals = Refusals::default();
        let budget = Duration::from_secs(10);

        // Six seconds of refusals, a renew, and one more second of them: seven of the
        // row. Then an outcome that is no refusal: the row is over, and its time with
        // it, what stood before the renew included.
        assert!(!refusals.refused(budget));
        tokio::time::advance(Duration::from_secs(6)).await;
        refusals.parked();
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(!refusals.refused(budget));
        tokio::time::advance(Duration::from_secs(1)).await;
        refusals.ended();
        tokio::time::advance(Duration::from_secs(5)).await;
        assert!(!refusals.refused(budget));
        tokio::time::advance(Duration::from_secs(5)).await;
        assert!(!refusals.refused(budget));
        tokio::time::advance(Duration::from_secs(5)).await;
        assert!(refusals.refused(budget));
    }
}
