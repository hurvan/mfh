# MFH - Multiframe-Histogrammer Service

## Overview
The MFH service is a Rust-based application designed for real-time processing of flatbuffer messages from Kafka. It is highly configurable, testable, and extensible, making it suitable for a variety of live-stream data processing tasks. The primary use case is to process `ev44` flatbuffer messages, aggregate and histogram the data, and publish the results as `da00` flatbuffer messages.

## Features
- **Real-time Kafka Integration**: Consumes and produces messages on Kafka topics.
- **Histogramming**: Processes `ev44` messages to generate histograms.
- **Configurable**: Supports runtime configuration via JSON-encoded messages.
- **Extensible**: Designed to support additional processing types in the future.
- **Testable**: Built with dependency injection and factories for easy unit and integration testing.

## Architecture
The service is divided into three main components:

1. **Kafka Communication**:
   - Handles consuming and producing messages.
   - Agnostic to data formats and flatbuffer schemas.

2. **Processing Engine**:
   - Decoupled from Kafka communication.
   - Processes incoming messages and applies the configured logic (e.g., histogramming).

3. **Configuration Management**:
   - Receives and applies runtime configuration updates via a dedicated Kafka topic.

### Data Flow
1. **Input**: Messages are consumed from `topic_1` (data) and `topic_2` (commands).
2. **Processing**: Data messages are processed based on the current configuration.
3. **Output**: Results are published to `topic_3`.

## Getting Started

### Prerequisites
- Rust (edition 2021)
- Kafka
- FlatBuffers

### Installation
1. Clone the repository:
   ```bash
   git clone <repository-url>
   cd mfh
   ```
2. Build the project:
   ```bash
   cargo build
   ```
3. Run tests:
   ```bash
   cargo test
   ```

### Configuration
The service is configured via JSON-encoded messages sent to `topic_2`. Example configuration:
```json
{
  "type": "set",
  "config": {
    "input_topic": "topic_1",
    "output_topic": "topic_3",
    "source_name": "detector_1",
    "n_bins": 100,
    "tof_min_ns": 0.0,
    "tof_max_ns": 1000.0,
    "shape_rows": 32,
    "shape_cols": 32,
    "flush_every_messages": 14
  }
}
```

### Running the Service
Start the service:
```bash
cargo run --bin app
```

## Extending the Service
To add new processing logic, follow these steps:

1. **Create a New Processor**:
   - Implement the `Processor` trait in `core/src/processor`.
   - Example:
     ```rust
     pub struct NewProcessor;

     #[async_trait]
     impl Processor for NewProcessor {
         async fn handle_data(&self, data: &[u8]) -> Result<Option<Output>> {
             // Add your processing logic here.
         }

         async fn handle_command(&self, cmd: ProcessorCommand) -> Result<Option<Bytes>> {
             // Handle configuration commands here.
         }
     }
     ```

2. **Update the Main Application**:
   - Modify `app/src/main.rs` to use the new processor:
     ```rust
     let processor = Arc::new(NewProcessor::new()) as Arc<dyn Processor>;
     ```

3. **Test the New Processor**:
   - Add unit tests in `core/tests`.
   - Use the `FakeProducerFactory` and `FakeConsumerFactory` for integration tests.

## Testing
The service is designed to be highly testable:
- **Unit Tests**: Test individual components in isolation.
- **Integration Tests**: Use fake Kafka producers and consumers to simulate end-to-end workflows.

Run all tests:
```bash
cargo test
```

## Future Work
- Add support for additional flatbuffer schemas.
- Implement new processing types (e.g., ML-based filtering).
- Enhance configuration options.

## Contributing
Contributions are welcome! Please submit a pull request or open an issue to discuss your ideas.

## License
This project is licensed under the MIT License. See the `LICENSE` file for details.
