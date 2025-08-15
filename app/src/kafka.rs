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

pub struct KafkaProducer {
    inner: FutureProducer,
}

#[async_trait]
impl Producer for KafkaProducer {
    async fn produce(&self, topic: &str, key: Option<&[u8]>, payload: &[u8]) -> Result<()> {
        let record: FutureRecord<'_, [u8], [u8]> =
            FutureRecord::to(topic).key(key.unwrap_or(&[])).payload(payload);
        self.inner
            .send(record, Timeout::After(Duration::from_secs(10)))
            .await
            .map(|_| ())
            .map_err(|(e, _)| e.into())
    }
}

pub struct KafkaConsumer {
    _topics: Vec<String>,
    inner: StreamConsumer,
}

#[async_trait]
impl Consumer for KafkaConsumer {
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

pub struct KafkaProducerFactory {
    client_config: HashMap<String, String>,
}
pub struct KafkaConsumerFactory {
    client_config: HashMap<String, String>,
}

impl KafkaProducerFactory {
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
    async fn create(&self, topics: &[String]) -> Result<Box<dyn Consumer>> {
        let mut cc = ClientConfig::new();
        for (k, v) in &self.client_config {
            cc.set(k, v);
        }
        let consumer: StreamConsumer = cc.create().context("create consumer")?;
        consumer.subscribe(
            &topics
                .iter()
                .map(|t| t.as_str())
                .collect::<Vec<&str>>(),
        )?;
        Ok(Box::new(KafkaConsumer {
            _topics: topics.to_vec(),
            inner: consumer,
        }))
    }
}
