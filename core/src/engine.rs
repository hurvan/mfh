use std::sync::Arc;

use crate::{
    config::{ConfigCommand, RuntimeConfig},
    io::{ConsumerFactory, InputMessage, Producer, ProducerFactory},
    processor::{Processor, ProcessorCommand},
};
use anyhow::Result;
use serde_json::Value;
use tokio::{select, sync::watch, task::JoinHandle};

pub struct Engine {
    consumer_factory: Arc<dyn ConsumerFactory>, // Factory for creating Kafka consumers.
    producer_factory: Arc<dyn ProducerFactory>, // Factory for creating Kafka producers.
    processor: Arc<dyn Processor>,              // The core processing logic.
    initial_cfg: RuntimeConfig,                 // Initial runtime configuration.
}

impl Engine {
    /// Creates a new `Engine` instance.
    ///
    /// # Arguments
    /// * `consumer_factory` - Factory for creating consumers.
    /// * `producer_factory` - Factory for creating producers.
    /// * `processor` - The core processing logic.
    /// * `initial_cfg` - Initial runtime configuration.
    pub fn new(
        consumer_factory: Arc<dyn ConsumerFactory>,
        producer_factory: Arc<dyn ProducerFactory>,
        processor: Arc<dyn Processor>,
        initial_cfg: RuntimeConfig,
    ) -> Self {
        Self {
            consumer_factory,
            producer_factory,
            processor,
            initial_cfg,
        }
    }

    /// Starts the engine by spawning configuration and data processing loops.
    ///
    /// # Returns
    /// A future that resolves when the engine stops running.
    pub async fn run(self) -> Result<impl std::future::Future<Output = ()>> {
        let prod = self.producer_factory.create().await?;
        let (topic_tx, topic_rx) = watch::channel(self.initial_cfg.input_topic.clone());

        let config_task = self
            .spawn_config_loop(prod.clone(), topic_tx.clone(), self.initial_cfg.clone())
            .await?;
        let data_task = self
            .spawn_data_loop(prod.clone(), topic_rx, self.initial_cfg.clone())
            .await?;

        Ok(async move {
            let _ = tokio::join!(config_task, data_task);
        })
    }

    /// Spawns a task to handle configuration updates.
    ///
    /// # Arguments
    /// * `prod` - The Kafka producer instance.
    /// * `topic_tx` - A channel to update the input topic.
    /// * `cfg` - The runtime configuration.
    async fn spawn_config_loop(
        &self,
        prod: Arc<dyn Producer>,
        topic_tx: watch::Sender<String>,
        cfg: RuntimeConfig,
    ) -> Result<JoinHandle<()>> {
        let consumer = self
            .consumer_factory
            .create(&[cfg.config_topic.clone()])
            .await?;

        let status_topic = cfg.status_topic.clone();
        let processor = self.processor.clone();

        let h = tokio::spawn(async move {
            loop {
                match consumer.poll().await {
                    Err(e) => {
                        tracing::warn!("Config consumer error: {e:?}");
                    }
                    Ok(None) => {}
                    Ok(Some(m)) => {
                        if let Err(e) =
                            handle_config_message(&processor, &prod, &status_topic, &topic_tx, m)
                                .await
                        {
                            tracing::warn!("Config message failed: {e:?}");
                        }
                    }
                }
            }
        });
        Ok(h)
    }

    /// Spawns a task to handle data processing.
    ///
    /// # Arguments
    /// * `prod` - The Kafka producer instance.
    /// * `topic_rx` - A channel to receive updates for the input topic.
    /// * `cfg` - The runtime configuration.
    async fn spawn_data_loop(
        &self,
        prod: Arc<dyn Producer>,
        mut topic_rx: watch::Receiver<String>,
        cfg: RuntimeConfig,
    ) -> Result<JoinHandle<()>> {
        let mut current_topic = topic_rx.borrow().clone();
        let output_topic = cfg.output_topic.clone();
        let processor = self.processor.clone();
        let consumer_factory = self.consumer_factory.clone();

        let mut consumer = consumer_factory
            .create(&[current_topic.clone()])
            .await
            .expect("create consumer");

        let h = tokio::spawn(async move {
            loop {
                select! {
                    changed = topic_rx.changed() => {
                        if changed.is_ok() {
                            current_topic = topic_rx.borrow().clone();
                            tracing::info!("Switching input topic to {}", current_topic);
                            consumer = consumer_factory.create(&[current_topic.clone()])
                                .await
                                .expect("recreate consumer");
                        }
                    }
                    polled = consumer.poll() => {
                        match polled {
                            Err(e) => tracing::warn!("Data consumer error: {e:?}"),
                            Ok(None) => {},
                            Ok(Some(m)) => {
                                if let Err(e) = handle_data_message(&processor, &prod, &output_topic, m).await {
                                    tracing::warn!("Data message failed: {e:?}");
                                }
                            }
                        }
                    }
                }
            }
        });
        Ok(h)
    }
}

/// Handles configuration messages received from the Kafka topic.
///
/// # Arguments
/// * `processor` - The core processing logic.
/// * `prod` - The Kafka producer instance.
/// * `status_topic` - The topic to send status updates to.
/// * `topic_tx` - A channel to update the input topic.
/// * `m` - The received input message.
async fn handle_config_message(
    processor: &Arc<dyn crate::processor::Processor>,
    prod: &Arc<dyn Producer>,
    status_topic: &str,
    topic_tx: &watch::Sender<String>,
    m: InputMessage,
) -> Result<()> {
    let val: Value = serde_json::from_slice(&m.payload)?;
    let cmd: crate::config::ConfigCommand = serde_json::from_value(val.clone())?;

    match cmd {
        ConfigCommand::GetConfig => {
            if let Some(reply) = processor
                .handle_command(ProcessorCommand::GetConfig)
                .await?
            {
                prod.produce(status_topic, None, &reply).await?;
            }
        }
        ConfigCommand::ResetAccumulators => {
            let _ = processor
                .handle_command(ProcessorCommand::ResetAccumulators)
                .await?;
        }
        ConfigCommand::Set { config } => {
            if let Some(reply) = processor
                .handle_command(ProcessorCommand::SetConfig(serde_json::to_value(
                    config.clone(),
                )?))
                .await?
            {
                prod.produce(status_topic, None, &reply).await?;
            }
            if let Some(new_topic) = config.input_topic {
                let _ = topic_tx.send(new_topic);
            }
        }
    }
    Ok(())
}

/// Handles data messages received from the Kafka topic.
///
/// # Arguments
/// * `processor` - The core processing logic.
/// * `prod` - The Kafka producer instance.
/// * `output_topic` - The topic to send processed data to.
/// * `m` - The received input message.
async fn handle_data_message(
    processor: &Arc<dyn crate::processor::Processor>,
    prod: &Arc<dyn Producer>,
    output_topic: &str,
    m: InputMessage,
) -> Result<()> {
    if let Some(out) = processor.handle_data(&m.payload).await? {
        prod.produce(output_topic, None, &out.bytes).await?;
    }
    Ok(())
}
