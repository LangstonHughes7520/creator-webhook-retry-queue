use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event_type", rename_all = "snake_case")]
pub enum CreatorEvent {
    DigitalAssetReady { delivery_id: String, download_url: String },
    SubscriberUpdated { subscriber_id: String, status: String },
    ContentProcessed { content_id: String, state: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebhookDelivery {
    pub delivery_id: String,
    pub destination: String,
    pub event: CreatorEvent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryDecision {
    Acknowledge,
    Retry,
}

pub fn decision_for_status(status: StatusCode) -> DeliveryDecision {
    if status.is_success() || (status.is_client_error() && status != StatusCode::TOO_MANY_REQUESTS) {
        DeliveryDecision::Acknowledge
    } else {
        DeliveryDecision::Retry
    }
}

#[derive(Debug, Error)]
pub enum DeliveryError {
    #[error("webhook transport: {0}")]
    Transport(#[from] reqwest::Error),
}

pub async fn deliver(http: &Client, delivery: &WebhookDelivery) -> Result<DeliveryDecision, DeliveryError> {
    let response = http
        .post(&delivery.destination)
        .header("Idempotency-Key", &delivery.delivery_id)
        .json(&delivery.event)
        .send()
        .await?;
    Ok(decision_for_status(response.status()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retries_throttled_and_server_responses_but_closes_permanent_rejections() {
        assert_eq!(decision_for_status(StatusCode::TOO_MANY_REQUESTS), DeliveryDecision::Retry);
        assert_eq!(decision_for_status(StatusCode::SERVICE_UNAVAILABLE), DeliveryDecision::Retry);
        assert_eq!(decision_for_status(StatusCode::UNPROCESSABLE_ENTITY), DeliveryDecision::Acknowledge);
        assert_eq!(decision_for_status(StatusCode::NO_CONTENT), DeliveryDecision::Acknowledge);
    }
}

