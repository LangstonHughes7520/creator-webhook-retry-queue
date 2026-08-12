use creator_webhook_queue::{
    infrai_queue::InfraiQueue,
    queue_worker::{deliver, DeliveryDecision, WebhookDelivery},
};
use reqwest::Client;
use thiserror::Error;

#[derive(Debug, Error)]
enum WorkerError {
    #[error(transparent)]
    Queue(#[from] creator_webhook_queue::infrai_queue::InfraiError),
    #[error(transparent)]
    Delivery(#[from] creator_webhook_queue::queue_worker::DeliveryError),
}

#[tokio::main]
async fn main() -> Result<(), WorkerError> {
    let queue = InfraiQueue::from_env()?;
    let http = Client::new();
    let messages = queue.consume::<WebhookDelivery>(10, 60).await?;

    for message in messages {
        match deliver(&http, &message.payload).await? {
            DeliveryDecision::Acknowledge => {
                queue.ack(&message.message_id).await?;
                println!("acknowledged {}", message.payload.delivery_id);
            }
            DeliveryDecision::Retry => {
                println!("retry scheduled {}", message.payload.delivery_id);
            }
        }
    }
    Ok(())
}

