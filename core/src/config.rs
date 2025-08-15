use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ConfigCommand {
    Set { config: RuntimeConfigPatch },
    GetConfig,
    ResetAccumulators,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeConfig {
    pub input_topic: String,
    pub config_topic: String,
    pub status_topic: String,
    pub output_topic: String,

    pub source_name: String,

    pub n_bins: usize,
    pub tof_min_ns: f64,
    pub tof_max_ns: f64,
    pub shape_rows: usize,
    pub shape_cols: usize,

    pub flush_every_messages: usize,
}
impl Default for RuntimeConfig {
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

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RuntimeConfigPatch {
    pub input_topic: Option<String>,
    pub source_name: Option<String>,
    pub n_bins: Option<usize>,
    pub tof_min_ns: Option<f64>,
    pub tof_max_ns: Option<f64>,
    pub shape_rows: Option<usize>,
    pub shape_cols: Option<usize>,
    pub flush_every_messages: Option<usize>,
    pub output_topic: Option<String>,
}

impl RuntimeConfig {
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
