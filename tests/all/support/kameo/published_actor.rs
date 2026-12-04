use kameo::Actor;
use kameo::RemoteActor;
use kameo::actor::ActorRef;
use kameo::error::Infallible;

/// The actor a test publishes behind a slot.
#[derive(RemoteActor)]
#[remote_actor(id = "test.published")]
pub(crate) struct PublishedActor;

impl Actor for PublishedActor {
    type Args = ();
    type Error = Infallible;

    async fn on_start((): Self::Args, _actor_ref: ActorRef<Self>) -> Result<Self, Infallible> {
        Ok(PublishedActor)
    }
}
