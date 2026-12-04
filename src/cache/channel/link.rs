use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;

use futures::StreamExt;
use reqwest::Client as HttpClient;
use reqwest::StatusCode;

use crate::cache::DatasetId;
use crate::cache::channel::MAX_MESSAGE_BYTES;
use crate::cache::channel::broken::Broken;
use crate::cache::channel::data_reply::DataReply;
use crate::cache::channel::data_request::DataRequest;
use crate::cache::channel::holder::Holder;
use crate::cache::purpose::Purpose;
use crate::cache::traffic_counters::TrafficCounters;

/// How long one request on the data channel may take. A request that waits for a
/// change waits for less than half of it.
const CALL_TIMEOUT: Duration = Duration::from_secs(10);

/// The way to one host, as a caller resolved it.
pub(crate) struct Link {
    pub(crate) dataset: DatasetId,
    pub(crate) holder: Holder,
    /// Where the data service of the host listens, as `host:port`.
    service: String,
    http: HttpClient,
    traffic: Arc<TrafficCounters>,
}

impl Link {
    pub(crate) fn new(
        dataset: DatasetId,
        holder: Holder,
        service: String,
        http: HttpClient,
        traffic: Arc<TrafficCounters>,
    ) -> Self {
        Self {
            dataset,
            holder,
            service,
            http,
            traffic,
        }
    }

    /// Where the data service of the host listens, as `host:port`.
    pub(crate) fn service(&self) -> &str {
        &self.service
    }

    /// Send one request, and take its reply.
    pub(crate) async fn send(
        &self,
        purpose: Purpose,
        request: impl FnOnce(&DatasetId, &Holder) -> DataRequest,
    ) -> Result<DataReply, Broken> {
        let request = request(&self.dataset, &self.holder);
        let body = rmp_serde::to_vec_named(&request)
            .map_err(|error| Broken::Transport(error.to_string()))?;
        // A host takes no body larger than the channel carries. Sending it would only
        // cost a connection, which is then closed.
        if body.len() > purpose.request_bytes() {
            return Err(Broken::TooLarge);
        }
        self.traffic.count(purpose);
        let url = format!("https://{}{}", self.service, purpose.path());
        let response = self
            .http
            .post(&url)
            .header(reqwest::header::CONTENT_TYPE, "application/msgpack")
            .body(body)
            .timeout(CALL_TIMEOUT)
            .send()
            .await
            .map_err(|error| {
                if error.is_connect() {
                    Broken::Unreachable(error.to_string())
                } else {
                    Broken::Transport(error.to_string())
                }
            })?;
        let status = response.status();
        let body = take_body(response).await?;
        if status != StatusCode::OK {
            // The first of what the host said: a refusal is short, and a body that is
            // not one is not repeated whole.
            let text = String::from_utf8_lossy(&body);
            let said = text
                .char_indices()
                .nth(512)
                .map_or(text.len(), |(at, _)| at);
            return Err(Broken::Transport(format!(
                "the data service answered {status}: {}",
                &text[..said]
            )));
        }
        rmp_serde::from_slice(&body).map_err(|error| Broken::Transport(error.to_string()))
    }
}

/// Take the body of a reply. A host takes no request larger than the channel carries,
/// and a reply that is larger anyway is not taken in whole to say so.
async fn take_body(response: reqwest::Response) -> Result<Bytes, Broken> {
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(next) = stream.next().await {
        let next = next.map_err(|error| Broken::Transport(error.to_string()))?;
        if body.len() + next.len() > MAX_MESSAGE_BYTES {
            return Err(Broken::Transport(
                "the reply of the host is larger than the data channel carries".to_owned(),
            ));
        }
        body.extend_from_slice(&next);
    }
    Ok(Bytes::from(body))
}
