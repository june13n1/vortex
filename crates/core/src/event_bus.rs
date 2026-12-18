use async_trait::async_trait;
use tokio::sync::broadcast;

use crate::error::EventBusError;
use crate::models::DomainEvent;
use crate::traits::{EventBus, EventSubscription};

/// Broadcast-backed [`EventBus`] implementation using a bounded `tokio::sync::broadcast` channel.
#[derive(Debug, Clone)]
pub struct BroadcastEventBus {
    sender: broadcast::Sender<DomainEvent>,
}

impl BroadcastEventBus {
    /// Creates a new [`BroadcastEventBus`] with the given bounded channel capacity.
    ///
    /// A capacity of `0` is clamped to `1` to prevent channel creation panics.
    pub fn new(capacity: usize) -> Self {
        let (sender, _) = broadcast::channel(capacity.max(1));
        Self { sender }
    }

    /// Returns the number of active subscribers currently listening to the bus.
    pub fn receiver_count(&self) -> usize {
        self.sender.receiver_count()
    }
}

#[async_trait]
impl EventBus for BroadcastEventBus {
    async fn publish(&self, event: DomainEvent) -> Result<(), EventBusError> {
        // Having zero active subscribers is normal for a broadcast bus.
        let _ = self.sender.send(event);
        Ok(())
    }

    async fn subscribe(&self) -> Result<Box<dyn EventSubscription>, EventBusError> {
        let receiver = self.sender.subscribe();
        Ok(Box::new(BroadcastEventSubscription { receiver }))
    }
}

/// Subscription handle receiving [`DomainEvent`] notifications from [`BroadcastEventBus`].
#[derive(Debug)]
pub struct BroadcastEventSubscription {
    receiver: broadcast::Receiver<DomainEvent>,
}

#[async_trait]
impl EventSubscription for BroadcastEventSubscription {
    async fn recv(&mut self) -> Result<DomainEvent, EventBusError> {
        match self.receiver.recv().await {
            Ok(event) => Ok(event),
            Err(broadcast::error::RecvError::Closed) => Err(EventBusError::Closed),
            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                Err(EventBusError::Lagged(skipped))
            }
        }
    }
}
