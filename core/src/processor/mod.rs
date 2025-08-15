use anyhow::Result;
use async_trait::async_trait;
use bytes::Bytes;

pub mod histogram;

#[derive(Debug, Clone)]
pub struct Output {
    pub bytes: Bytes,
}

#[derive(Debug, Clone)]
pub enum ProcessorCommand {
    SetConfig(serde_json::Value),
    GetConfig,
    ResetAccumulators,
}

#[async_trait]
pub trait Processor: Send + Sync {
    async fn handle_data(&self, data: &[u8]) -> Result<Option<Output>>;
    async fn handle_command(&self, cmd: ProcessorCommand) -> Result<Option<Bytes>>;
}
