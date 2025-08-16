use anyhow::Result;
use async_trait::async_trait;
use bytes::Bytes;

/// Represents a single message pulled from a broker.
#[derive(Clone, Debug)]
pub struct InputMessage {
    pub topic: String,                 // The topic from which the message was received.
    pub key: Option<Bytes>,            // An optional key associated with the message.
    pub payload: Bytes,                // The actual data of the message.
    pub timestamp_millis: Option<i64>, // The timestamp of the message in milliseconds.
}

/// A trait for producing messages to a broker.
#[async_trait]
pub trait Producer: Send + Sync {
    /// Produces a message to the specified topic.
    ///
    /// # Arguments
    /// * `topic` - The topic to which the message will be sent.
    /// * `key` - An optional key for the message.
    /// * `payload` - The data to be sent.
    async fn produce(&self, topic: &str, key: Option<&[u8]>, payload: &[u8]) -> Result<()>;
}

/// A trait for consuming messages from a broker.
#[async_trait]
pub trait Consumer: Send + Sync {
    /// Polls for a new message from the broker.
    ///
    /// # Returns
    /// An optional `InputMessage` if a message is available.
    async fn poll(&self) -> Result<Option<InputMessage>>;
}

/// A factory trait for creating `Producer` instances.
#[async_trait]
pub trait ProducerFactory: Send + Sync {
    /// Creates a new `Producer` instance.
    async fn create(&self) -> Result<std::sync::Arc<dyn Producer>>;
}

/// A factory trait for creating `Consumer` instances.
#[async_trait]
pub trait ConsumerFactory: Send + Sync {
    /// Creates a new `Consumer` instance for the specified topics.
    ///
    /// # Arguments
    /// * `topics` - A list of topics to subscribe to.
    async fn create(&self, topics: &[String]) -> Result<Box<dyn Consumer>>;
}

//#[cfg(any(test, feature = "test-utils"))]
pub mod fake {
    use super::*;
    use parking_lot::Mutex;
    use std::{
        collections::{HashMap, VecDeque},
        sync::Arc,
        time::Duration,
    };
    use tokio::time::sleep;

    /// An in-memory broker for testing purposes.
    #[derive(Clone)]
    pub struct InMemoryBroker {
        inner: Arc<Mutex<HashMap<String, VecDeque<InputMessage>>>>,
    }
    impl InMemoryBroker {
        /// Creates a new `InMemoryBroker` instance.
        pub fn new() -> Self {
            Self {
                inner: Arc::new(Mutex::new(HashMap::new())),
            }
        }

        /// Pushes a message to the specified topic.
        pub fn push(&self, topic: &str, payload: impl Into<Bytes>) {
            let mut m = self.inner.lock();
            m.entry(topic.to_string())
                .or_default()
                .push_back(InputMessage {
                    topic: topic.to_string(),
                    key: None,
                    payload: payload.into(),
                    timestamp_millis: None,
                });
        }

        /// Pops a message from the specified topic.
        pub fn pop(&self, topic: &str) -> Option<InputMessage> {
            self.inner.lock().get_mut(topic).and_then(|q| q.pop_front())
        }
    }

    /// A fake producer for testing purposes.
    pub struct FakeProducer {
        broker: InMemoryBroker,
    }
    #[async_trait]
    impl Producer for FakeProducer {
        async fn produce(
            &self,
            topic: &str,
            _key: Option<&[u8]>,
            payload: &[u8],
        ) -> anyhow::Result<()> {
            self.broker.push(topic, Bytes::copy_from_slice(payload));
            Ok(())
        }
    }

    /// A fake consumer for testing purposes.
    pub struct FakeConsumer {
        broker: InMemoryBroker,
        topics: Vec<String>,
    }
    #[async_trait]
    impl Consumer for FakeConsumer {
        async fn poll(&self) -> anyhow::Result<Option<InputMessage>> {
            for t in &self.topics {
                if let Some(msg) = self.broker.pop(t) {
                    return Ok(Some(msg));
                }
            }
            sleep(Duration::from_millis(10)).await;
            Ok(None)
        }
    }

    /// A factory for creating fake producers.
    pub struct FakeProducerFactory {
        pub broker: InMemoryBroker,
    }

    /// A factory for creating fake consumers.
    pub struct FakeConsumerFactory {
        pub broker: InMemoryBroker,
    }

    #[async_trait]
    impl ProducerFactory for FakeProducerFactory {
        async fn create(&self) -> anyhow::Result<Arc<dyn Producer>> {
            Ok(Arc::new(FakeProducer {
                broker: self.broker.clone(),
            }))
        }
    }

    #[async_trait]
    impl ConsumerFactory for FakeConsumerFactory {
        async fn create(&self, topics: &[String]) -> anyhow::Result<Box<dyn Consumer>> {
            Ok(Box::new(FakeConsumer {
                broker: self.broker.clone(),
                topics: topics.to_vec(),
            }))
        }
    }
}
