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

/// The main entry point of the application.
/// This function initializes the logging system, sets up the processing engine, and waits for shutdown signals.
#[tokio::main]
async fn main() -> Result<()> {
    // Initialize the logging system with environment-based filtering.
    fmt().with_env_filter(EnvFilter::from_default_env()).init();

    tracing::info!("app starting up");

    // Load the initial runtime configuration.
    let initial_cfg = RuntimeConfig::default();

    // Create the histogram processor with the initial configuration.
    let processor = Arc::new(HistogramProcessor::new(initial_cfg.clone())) as Arc<dyn Processor>;

    // Set up Kafka producer and consumer factories using environment variables.
    let producer_factory = Arc::new(KafkaProducerFactory::from_env()?) as Arc<dyn ProducerFactory>;
    let consumer_factory = Arc::new(KafkaConsumerFactory::from_env()?) as Arc<dyn ConsumerFactory>;

    // Create the processing engine with the configured components.
    let engine = Engine::new(consumer_factory, producer_factory, processor, initial_cfg);

    // Run the engine and wait for a shutdown signal (e.g., Ctrl+C).
    let shutdown = engine.run().await?;
    tokio::select! {
        _ = signal::ctrl_c() => {
            tracing::info!("Ctrl+C received, shutting down");
        }
        _ = shutdown => {}
    }

    Ok(())
}
