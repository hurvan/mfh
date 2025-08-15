use std::{collections::HashMap, sync::Arc, time::Duration};

use anyhow::{Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use mfh_core::io::{Consumer, ConsumerFactory, InputMessage, Producer, ProducerFactory};
use rdkafka::{
    consumer::{Consumer as KafkaConsumerTrait, StreamConsumer},
    producer::{FutureProducer, FutureRecord},
    util::Timeout,
    ClientConfig, Message,
};

/// A Kafka producer for sending messages to Kafka topics.
pub struct KafkaProducer {
    inner: FutureProducer, // The underlying Kafka producer instance.
}

#[async_trait]
impl Producer for KafkaProducer {
    /// Produces a message to a Kafka topic.
    ///
    /// # Arguments
    /// * `topic` - The Kafka topic to send the message to.
    /// * `key` - An optional key for the message.
    /// * `payload` - The message payload.
    async fn produce(&self, topic: &str, key: Option<&[u8]>, payload: &[u8]) -> Result<()> {
        let record: FutureRecord<'_, [u8], [u8]> = FutureRecord::to(topic)
            .key(key.unwrap_or(&[]))
            .payload(payload);
        self.inner
            .send(record, Timeout::After(Duration::from_secs(10)))
            .await
            .map(|_| ())
            .map_err(|(e, _)| e.into())
    }
}

/// A Kafka consumer for receiving messages from Kafka topics.
pub struct KafkaConsumer {
    _topics: Vec<String>,  // The list of topics the consumer is subscribed to.
    inner: StreamConsumer, // The underlying Kafka consumer instance.
}

#[async_trait]
impl Consumer for KafkaConsumer {
    /// Polls for a new message from the Kafka topics.
    ///
    /// # Returns
    /// An optional `InputMessage` if a message is available.
    async fn poll(&self) -> Result<Option<InputMessage>> {
        match self.inner.recv().await {
            Err(e) => Err(anyhow::anyhow!(e)),
            Ok(m) => {
                let payload = m.payload().map(Bytes::copy_from_slice).unwrap_or_default();
                let topic = m.topic().to_string();
                let key = m.key().map(|k| Bytes::copy_from_slice(k));
                let ts = m.timestamp().to_millis();
                Ok(Some(InputMessage {
                    topic,
                    key,
                    payload,
                    timestamp_millis: ts,
                }))
            }
        }
    }
}

/// A factory for creating Kafka producers.
pub struct KafkaProducerFactory {
    client_config: HashMap<String, String>, // Configuration for the Kafka producer.
}

/// A factory for creating Kafka consumers.
pub struct KafkaConsumerFactory {
    client_config: HashMap<String, String>, // Configuration for the Kafka consumer.
}

impl KafkaProducerFactory {
    /// Creates a new `KafkaProducerFactory` from environment variables.
    pub fn from_env() -> Result<Self> {
        let mut cfg = HashMap::new();
        cfg.insert(
            "bootstrap.servers".into(),
            std::env::var("KAFKA_BOOTSTRAP_SERVERS").unwrap_or_else(|_| "localhost:9092".into()),
        );
        cfg.insert(
            "message.max.bytes".into(),
            std::env::var("MESSAGE_MAX_BYTES").unwrap_or_else(|_| "104857600".into()),
        );
        Ok(Self { client_config: cfg })
    }
}

impl KafkaConsumerFactory {
    /// Creates a new `KafkaConsumerFactory` from environment variables.
    pub fn from_env() -> Result<Self> {
        let mut cfg = HashMap::new();
        cfg.insert(
            "bootstrap.servers".into(),
            std::env::var("KAFKA_BOOTSTRAP_SERVERS").unwrap_or_else(|_| "localhost:9092".into()),
        );
        cfg.insert(
            "group.id".into(),
            std::env::var("KAFKA_GROUP_ID").unwrap_or_else(|_| "histogrammer".into()),
        );
        cfg.insert("enable.auto.commit".into(), "true".into());
        cfg.insert("auto.offset.reset".into(), "latest".into());
        Ok(Self { client_config: cfg })
    }
}

#[async_trait]
impl ProducerFactory for KafkaProducerFactory {
    /// Creates a new Kafka producer instance.
    async fn create(&self) -> Result<Arc<dyn Producer>> {
        let mut cc = ClientConfig::new();
        for (k, v) in &self.client_config {
            cc.set(k, v);
        }
        let prod = cc.create()?;
        Ok(Arc::new(KafkaProducer { inner: prod }))
    }
}

#[async_trait]
impl ConsumerFactory for KafkaConsumerFactory {
    /// Creates a new Kafka consumer instance for the specified topics.
    ///
    /// # Arguments
    /// * `topics` - A list of topics to subscribe to.
    async fn create(&self, topics: &[String]) -> Result<Box<dyn Consumer>> {
        let mut cc = ClientConfig::new();
        for (k, v) in &self.client_config {
            cc.set(k, v);
        }
        let consumer: StreamConsumer = cc.create().context("create consumer")?;
        consumer.subscribe(&topics.iter().map(|t| t.as_str()).collect::<Vec<&str>>())?;
        Ok(Box::new(KafkaConsumer {
            _topics: topics.to_vec(),
            inner: consumer,
        }))
    }
}
