//! What the driver keeps of the drains of one session: those the holder asked for,
//! those it received, and what became of them.

use crate::registration::drain_intents::DrainIntents;

/// The drains of one session, as the driver keeps them.
#[derive(Debug)]
pub(crate) struct Drains {
    /// The drains the holder asked for, received or not. See [`DrainIntents`].
    asked: DrainIntents,
    /// How many of those the driver received so far.
    received: usize,
    /// Whether the directory drained the session. From then on it takes no new work,
    /// whatever becomes of a later drain: the directory keeps a drained session
    /// drained.
    applied: bool,
    /// Whether a drain was answered with what is no answer to one. Whether the session
    /// is drained is not known then, and the session takes no new work until it is:
    /// a later drain that no node takes, or that a caller gives up, says nothing of
    /// that, and only the directory refusing a drain for good does.
    undecided: bool,
}

impl Drains {
    pub(crate) fn new(asked: DrainIntents) -> Self {
        Self {
            asked,
            received: 0,
            applied: false,
            undecided: false,
        }
    }

    /// The driver received a drain the holder asked for.
    pub(crate) fn received(&mut self) {
        self.received += 1;
    }

    /// The directory drained the session.
    pub(crate) fn applied(&mut self) {
        self.applied = true;
    }

    /// A drain was answered with what is no answer to one: whether the session is
    /// drained is not known.
    pub(crate) fn undecided(&mut self) {
        self.undecided = true;
    }

    /// The directory refused a drain for good. The session is not drained, whatever an
    /// earlier answer left open: the directory keeps a drained session drained, so it
    /// refuses none of a session that is.
    pub(crate) fn refused(&mut self) {
        self.undecided = false;
    }

    /// A drain came to nothing, no node taking it or the directory refusing it.
    /// Whether the session may admit work again: not once the directory drained it,
    /// not while whether it did is not known, and not while another drain waits to be
    /// sent, since whichever way that one comes out the gate is no one's to open now.
    pub(crate) fn came_to_nothing(&self, another_waits: bool) -> bool {
        !self.applied && !self.undecided && !another_waits
    }

    /// Whether the driver received every drain the holder asked for. Asked where the
    /// gate is decided, under its lock, so that a drain asked for on another thread
    /// just before is seen, or closes the gate itself just after.
    pub(crate) fn all_received(&self) -> bool {
        self.asked.settled(self.received)
    }

    /// A drain the holder asked for was given up before it was handed over, `pending`
    /// saying whether another is in flight or waits to be sent. Whether the gate kept
    /// draining for the one given up may open again: not once the directory drained the
    /// session, not while whether it did is not known, not while another drain is
    /// still to be decided, and only once every drain asked for was received, or given
    /// up too. Asked under the lock of the gate, as [`Drains::all_received`] is.
    pub(crate) fn given_up(&self, pending: bool) -> bool {
        !self.applied && !self.undecided && !pending && self.asked.settled(self.received)
    }

    /// Resolve once a drain the holder asked for was given up before it was handed
    /// over. See [`DrainIntents`].
    pub(crate) async fn taken_back(&self) {
        self.asked.notified().await;
    }
}

#[cfg(test)]
mod tests {
    use super::Drains;
    use crate::registration::DrainIntents;

    #[test]
    fn a_drain_on_its_way_or_a_drained_session_keeps_the_gate_closed() {
        let mut drains = Drains::new(DrainIntents::default());

        // Nothing was asked: a drain that came to nothing opens the gate again.
        assert!(drains.all_received());
        assert!(drains.came_to_nothing(false));

        // Asked for and not received yet, it keeps the gate; received, it no longer does.
        let mut asked = drains_asked(&drains);
        assert!(!drains.all_received());
        asked.handed_over();
        drop(asked);
        drains.received();
        assert!(drains.all_received());

        // Another drain waiting to be sent keeps the gate, and so does a session the
        // directory drained, for good.
        assert!(!drains.came_to_nothing(true));
        drains.applied();
        assert!(!drains.came_to_nothing(false));
    }

    #[test]
    fn a_drain_given_up_keeps_the_gate_only_for_what_is_left_to_decide() {
        let mut drains = Drains::new(DrainIntents::default());

        // A drain asked for and then given up before it was handed over never was: a
        // gate kept draining for it opens again, as long as no other drain is in flight
        // or waits to be sent.
        drop(drains_asked(&drains));
        assert!(drains.given_up(false));
        assert!(!drains.given_up(true));

        // One asked for that was handed over keeps the gate, in flight or not, until the
        // driver received it; then it is that drain that decides, not the one given up.
        let mut asked = drains_asked(&drains);
        drop(drains_asked(&drains));
        assert!(!drains.given_up(false));
        asked.handed_over();
        drop(asked);
        assert!(!drains.given_up(false));
        drains.received();
        assert!(drains.given_up(false));
        assert!(!drains.given_up(true));

        // A session the directory drained never opens again, whatever is left.
        drains.applied();
        assert!(!drains.given_up(false));
    }

    #[test]
    fn a_drain_answered_with_no_answer_keeps_the_gate_until_the_directory_refuses_one() {
        let mut drains = Drains::new(DrainIntents::default());

        // A node answered a drain with what is no answer to one. Whether the session is
        // drained is not known: a later drain that comes to nothing, or that a caller
        // gives up, opens nothing.
        drains.undecided();
        assert!(!drains.came_to_nothing(false));
        drop(drains_asked(&drains));
        assert!(!drains.given_up(false));

        // The directory refuses a drain for good: the session is not drained, and the
        // gate opens again as it does after any drain that came to nothing.
        drains.refused();
        assert!(drains.came_to_nothing(false));
        assert!(drains.given_up(false));

        // One drain applied ends the question for good.
        drains.undecided();
        drains.applied();
        drains.refused();
        assert!(!drains.came_to_nothing(false));
        assert!(!drains.given_up(false));
    }

    fn drains_asked(drains: &Drains) -> crate::registration::drain_intent::DrainIntent<'_> {
        drains.asked.ask()
    }
}
