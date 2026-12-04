//! How many times the holder asked to drain the session, kept apart from what the
//! driver received: a drain on its way to the driver must keep the gate as it is.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use tokio::sync::Notify;

use crate::registration::drain_intent::DrainIntent;

/// The drains the holder asked for, received by the driver or not.
///
/// A holder that asks to drain closes the gate before it hands the command to the
/// driver. In between, on a runtime of several threads, the driver may be about to
/// open the gate again because an earlier drain came to nothing. So the holder counts
/// the ask first of all, and the driver reads the count where it decides, under the
/// lock of the gate: a drain asked for that it did not receive keeps the gate closed
/// until the drain arrives, and that one decides.
///
/// An ask that is given up before it is handed over is taken back, and the driver is
/// told: nothing is left to decide for it, and a gate left draining for it opens
/// again, unless a drain is still to be decided or the session was drained.
#[derive(Debug, Clone, Default)]
pub(crate) struct DrainIntents {
    asked: Arc<AtomicUsize>,
    taken_back: Arc<Notify>,
}

impl DrainIntents {
    /// Note that the holder asks to drain. The intent is handed over with the command,
    /// or taken back when it is dropped without one.
    pub(crate) fn ask(&self) -> DrainIntent<'_> {
        self.asked.fetch_add(1, Ordering::Release);
        DrainIntent::new(self)
    }

    pub(crate) fn taken_back(&self) {
        self.asked.fetch_sub(1, Ordering::Release);
        self.taken_back.notify_one();
    }

    /// Whether the driver received every drain asked for, `received` of them so far.
    pub(crate) fn settled(&self, received: usize) -> bool {
        self.asked.load(Ordering::Acquire) == received
    }

    /// Resolve once an ask was taken back, or at once if one was since the driver last
    /// looked.
    pub(crate) async fn notified(&self) {
        self.taken_back.notified().await;
    }
}

#[cfg(test)]
mod tests {
    use super::DrainIntents;

    #[test]
    fn a_drain_on_its_way_is_not_settled_and_one_taken_back_is() {
        let intents = DrainIntents::default();
        assert!(intents.settled(0));

        // Asked for and handed over: settled once the driver received it, and not before.
        let mut asked = intents.ask();
        assert!(!intents.settled(0));
        asked.handed_over();
        drop(asked);
        assert!(!intents.settled(0));
        assert!(intents.settled(1));

        // Asked for and then given up before it was handed over: it never was.
        drop(intents.ask());
        assert!(intents.settled(1));
        assert!(!intents.settled(0));
    }

    #[tokio::test]
    async fn a_taken_back_ask_is_told_to_whoever_waits_for_it_and_to_whoever_looks_later() {
        let intents = DrainIntents::default();
        let waiting = tokio::spawn({
            let intents = intents.clone();
            async move { intents.notified().await }
        });
        tokio::task::yield_now().await;
        drop(intents.ask());
        tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
            .await
            .expect("the driver is told of the ask taken back")
            .unwrap();

        // The driver looks at the gate only as it waits. An ask taken back while it
        // was busy is told to it when it waits next, and not only then.
        drop(intents.ask());
        tokio::time::timeout(std::time::Duration::from_secs(1), intents.notified())
            .await
            .expect("a tell that came while nobody waited is not lost");
    }
}
