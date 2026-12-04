use crate::cache::AttachError;
use crate::cache::DatasetId;
use crate::cache::channel::DATA_PROTOCOL;
use crate::cache::channel::DataAddress;
use crate::client::ClientError;
use crate::client::DirectoryClient;
use crate::endpoint::EndpointSpec;
use crate::protocol::Authority;
use crate::registration::Registration;
use crate::resource::ResourceName;
use crate::server::state_machine::Rejection;

/// A data endpoint published for one activation under this registration.
#[derive(Debug, Clone)]
pub(crate) struct Published {
    registration: Registration,
    names: Vec<ResourceName>,
    endpoint: EndpointSpec,
}

impl Published {
    pub(super) fn new(
        registration: Registration,
        names: Vec<ResourceName>,
        endpoint: EndpointSpec,
    ) -> Self {
        Self {
            registration,
            names,
            endpoint,
        }
    }

    pub(super) async fn publish(
        &self,
        directory: &DirectoryClient,
        dataset: &DatasetId,
    ) -> Result<(), AttachError> {
        let names = self.names.iter().cloned().map(|name| (name, None));
        match self
            .registration
            .publish_endpoint(names, self.endpoint.clone())
            .await
        {
            Ok(_) => return Ok(()),
            Err(ClientError::Rejected(Rejection::StaleTarget { .. })) => {}
            Err(error) => return Err(AttachError::Publish(error.to_string())),
        }

        // There is only one running host for this dataset under the local
        // registration. Its predecessor may still be withdrawing the old slot.
        // Resolve those slots, then replace only the observed cache activations.
        let mut names = Vec::with_capacity(self.names.len());
        for name in &self.names {
            let view = directory
                .inspect_name(name)
                .await
                .map_err(|error| AttachError::Publish(error.to_string()))?;
            if view.authority != Authority::Confirmed {
                return Err(AttachError::Publish(
                    "could not confirm the previous data endpoint".to_owned(),
                ));
            }
            let previous = view
                .view
                .names
                .iter()
                .flat_map(|name| &name.members)
                .find(|member| member.session == self.registration.session())
                .and_then(|member| {
                    member
                        .endpoints
                        .iter()
                        .find(|spec| spec.slot == self.endpoint.slot)
                });
            if let Some(previous) = previous
                && (previous.description.protocol.as_str() != DATA_PROTOCOL
                    || !DataAddress::parse(previous.description.address.as_str())
                        .is_ok_and(|address| &address.dataset == dataset))
            {
                return Err(AttachError::Publish(format!(
                    "the data slot of {name} belongs to another service"
                )));
            }
            names.push((name.clone(), previous.map(|spec| spec.endpoint_id)));
        }
        self.registration
            .publish_endpoint(names, self.endpoint.clone())
            .await
            .map(|_| ())
            .map_err(|error| AttachError::Publish(error.to_string()))
    }

    pub(crate) async fn withdraw(&self) {
        let result = self
            .registration
            .withdraw_endpoint(
                &self.names,
                self.endpoint.slot.clone(),
                self.endpoint.endpoint_id,
            )
            .await;
        if let Err(error) = result {
            tracing::debug!(%error, "could not withdraw the data endpoint");
        }
    }
}
