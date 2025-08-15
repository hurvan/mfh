use anyhow::Result;
use async_trait::async_trait;
use bytes::Bytes;

pub mod histogram;

/// Represents the output of a processing operation.
/// Contains the processed data as a byte array.
#[derive(Debug, Clone)]
pub struct Output {
    pub bytes: Bytes, // The processed data in binary format.
}

/// Commands that can be sent to a processor.
/// These commands allow dynamic configuration and control of the processor.
#[derive(Debug, Clone)]
pub enum ProcessorCommand {
    /// Update the processor's configuration.
    SetConfig(serde_json::Value),
    /// Retrieve the current configuration of the processor.
    GetConfig,
    /// Reset all accumulators in the processor.
    ResetAccumulators,
}

/// A trait that defines the behavior of a data processor.
/// Processors handle incoming data and commands asynchronously.
#[async_trait]
pub trait Processor: Send + Sync {
    /// Handles incoming data for processing.
    ///
    /// # Arguments
    /// * `data` - A byte slice containing the data to be processed.
    ///
    /// # Returns
    /// An optional `Output` containing the processed data.
    async fn handle_data(&self, data: &[u8]) -> Result<Option<Output>>;

    /// Handles a command sent to the processor.
    ///
    /// # Arguments
    /// * `cmd` - The command to be handled.
    ///
    /// # Returns
    /// An optional byte array containing the result of the command.
    async fn handle_command(&self, cmd: ProcessorCommand) -> Result<Option<Bytes>>;
}
