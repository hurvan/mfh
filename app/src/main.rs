use anyhow::Result;
use mfh_core::{
    config::RuntimeConfig,
    engine::Engine,
    io::{ConsumerFactory, ProducerFactory},
    processor::histogram::HistogramProcessor,
    processor::Processor,
};
use std::sync::Arc;
use tokio::signal;
use tracing_subscriber::{fmt, EnvFilter};

mod kafka;
use kafka::{KafkaConsumerFactory, KafkaProducerFactory};


#[tokio::main]
async fn main() -> Result<()> {
    fmt().with_env_filter(EnvFilter::from_default_env()).init();

    tracing::info!("app starting up");

    let initial_cfg = RuntimeConfig::default();

    // Processor
    let processor = Arc::new(HistogramProcessor::new(initial_cfg.clone())) as Arc<dyn Processor>;

    // Real Kafka factories
    let producer_factory =
        Arc::new(KafkaProducerFactory::from_env()?) as Arc<dyn ProducerFactory>;
    let consumer_factory =
        Arc::new(KafkaConsumerFactory::from_env()?) as Arc<dyn ConsumerFactory>;

    // Engine
    let engine = Engine::new(consumer_factory, producer_factory, processor, initial_cfg);

    // Run and wait for Ctrl+C
    let shutdown = engine.run().await?;
    tokio::select! {
        _ = signal::ctrl_c() => {
            tracing::info!("Ctrl+C received, shutting down");
        }
        _ = shutdown => {}
    }

    Ok(())
}
