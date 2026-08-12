use creator_webhook_queue::{
    infrai_queue::InfraiQueue,
    queue_worker::{CreatorEvent, WebhookDelivery},
};

#[tokio::main]
async fn main() -> Result<(), creator_webhook_queue::infrai_queue::InfraiError> {
    let delivery = WebhookDelivery {
        delivery_id: "delivery-asset-1042".into(),
        destination: "https://example.com/webhooks/creator-events".into(),
        event: CreatorEvent::DigitalAssetReady {
            delivery_id: "asset-order-1042".into(),
            download_url: "https://cdn.example.com/downloads/asset-1042".into(),
        },
    };
    let queue = InfraiQueue::from_env()?;
    queue.publish(&delivery, &delivery.delivery_id).await?;
    println!("queued {}", delivery.delivery_id);
    Ok(())
}

