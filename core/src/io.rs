use anyhow::Result;
use async_trait::async_trait;
use bytes::Bytes;

/// A single message pulled from a broker.
#[derive(Clone, Debug)]
pub struct InputMessage {
    pub topic: String,
    pub key: Option<Bytes>,
    pub payload: Bytes,
    pub timestamp_millis: Option<i64>,
}

#[async_trait]
pub trait Producer: Send + Sync {
    async fn produce(&self, topic: &str, key: Option<&[u8]>, payload: &[u8]) -> Result<()>;
}
#[async_trait]
pub trait Consumer: Send + Sync {
    async fn poll(&self) -> Result<Option<InputMessage>>;
}

#[async_trait]
pub trait ProducerFactory: Send + Sync {
    async fn create(&self) -> Result<std::sync::Arc<dyn Producer>>;
}
#[async_trait]
pub trait ConsumerFactory: Send + Sync {
    async fn create(&self, topics: &[String]) -> Result<Box<dyn Consumer>>;
}

#[cfg(test)]
pub mod fake {
    use super::*;
    use parking_lot::Mutex;
    use std::{
        collections::{HashMap, VecDeque},
        sync::Arc,
        time::Duration,
    };
    use tokio::time::sleep;

    #[derive(Clone)]
    pub struct InMemoryBroker {
        inner: Arc<Mutex<HashMap<String, VecDeque<InputMessage>>>>,
    }
    impl InMemoryBroker {
        pub fn new() -> Self {
            Self {
                inner: Arc::new(Mutex::new(HashMap::new())),
            }
        }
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
        pub fn pop(&self, topic: &str) -> Option<InputMessage> {
            self.inner.lock().get_mut(topic).and_then(|q| q.pop_front())
        }
    }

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

    pub struct FakeProducerFactory {
        pub broker: InMemoryBroker,
    }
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
