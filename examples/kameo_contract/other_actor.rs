use kameo::RemoteActor;
use kameo::actor::ActorRef;
use kameo::error::Infallible;

/// An actor of another type than the service, for showing that a call cannot resolve
/// to the wrong type.
#[derive(RemoteActor)]
#[remote_actor(id = "rgproc.example.other")]
pub struct OtherActor;

impl kameo::Actor for OtherActor {
    type Args = ();
    type Error = Infallible;

    async fn on_start((): Self::Args, _actor_ref: ActorRef<Self>) -> Result<Self, Infallible> {
        Ok(OtherActor)
    }
}
