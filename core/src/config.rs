use serde::{Deserialize, Serialize};

/// Commands for configuring the runtime behavior of the system.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ConfigCommand {
    /// Set a new configuration.
    Set { config: RuntimeConfigPatch },
    /// Retrieve the current configuration.
    GetConfig,
    /// Reset all accumulators.
    ResetAccumulators,
}

/// Represents the runtime configuration of the system.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeConfig {
    pub input_topic: String,  // The topic for incoming data.
    pub config_topic: String, // The topic for configuration commands.
    pub status_topic: String, // The topic for status updates.
    pub output_topic: String, // The topic for outgoing data.

    pub source_name: String, // The name of the data source.

    pub n_bins: usize,     // Number of bins for histogramming.
    pub tof_min_ns: f64,   // Minimum time-of-flight value (in nanoseconds).
    pub tof_max_ns: f64,   // Maximum time-of-flight value (in nanoseconds).
    pub shape_rows: usize, // Number of rows for 2D histograms.
    pub shape_cols: usize, // Number of columns for 2D histograms.

    pub flush_every_messages: usize, // Number of messages to process before flushing.
}

impl Default for RuntimeConfig {
    /// Provides a default runtime configuration.
    fn default() -> Self {
        Self {
            input_topic: std::env::var("INPUT_TOPIC").unwrap_or_else(|_| "data_topic".into()),
            config_topic: std::env::var("CONFIG_TOPIC").unwrap_or_else(|_| "config_topic".into()),
            status_topic: std::env::var("STATUS_TOPIC").unwrap_or_else(|_| "status_topic".into()),
            output_topic: std::env::var("OUTPUT_TOPIC").unwrap_or_else(|_| "output_topic".into()),
            source_name: String::new(),
            n_bins: 1000,
            tof_min_ns: 0.0,
            tof_max_ns: 71.0e6,
            shape_rows: 0,
            shape_cols: 0,
            flush_every_messages: 14,
        }
    }
}

/// Represents a patch for updating the runtime configuration.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RuntimeConfigPatch {
    pub input_topic: Option<String>,         // Optional new input topic.
    pub source_name: Option<String>,         // Optional new source name.
    pub n_bins: Option<usize>,               // Optional new number of bins.
    pub tof_min_ns: Option<f64>,             // Optional new minimum ToF value.
    pub tof_max_ns: Option<f64>,             // Optional new maximum ToF value.
    pub shape_rows: Option<usize>,           // Optional new number of rows for 2D histograms.
    pub shape_cols: Option<usize>,           // Optional new number of columns for 2D histograms.
    pub flush_every_messages: Option<usize>, // Optional new flush threshold.
    pub output_topic: Option<String>,        // Optional new output topic.
}

impl RuntimeConfig {
    /// Applies a patch to the current configuration.
    ///
    /// # Arguments
    /// * `p` - The patch to apply.
    pub fn apply_patch(&mut self, p: RuntimeConfigPatch) {
        macro_rules! setif {
            ($field:ident) => {
                if let Some(v) = p.$field {
                    self.$field = v;
                }
            };
        }
        setif!(input_topic);
        setif!(source_name);
        setif!(n_bins);
        setif!(tof_min_ns);
        setif!(tof_max_ns);
        setif!(shape_rows);
        setif!(shape_cols);
        setif!(flush_every_messages);
        setif!(output_topic);
    }
}
