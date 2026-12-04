use kameo::Actor;
use kameo::RemoteActor;
use kameo::actor::ActorRef;
use kameo::error::Infallible;

/// An actor of another type than the one the slot holds.
#[derive(RemoteActor)]
#[remote_actor(id = "test.mistyped")]
pub(crate) struct Mistyped;

impl Actor for Mistyped {
    type Args = ();
    type Error = Infallible;

    async fn on_start((): Self::Args, _actor_ref: ActorRef<Self>) -> Result<Self, Infallible> {
        Ok(Mistyped)
    }
}
