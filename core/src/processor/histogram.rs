use std::sync::atomic::{AtomicUsize, Ordering};

use super::{Output, Processor};
use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::RwLock;

use crate::config::{RuntimeConfig, RuntimeConfigPatch};
use bytemuck;

use schemas::{da00 as fb_da00, ev44 as fb_ev44};

struct Accumulators {
    counts: Vec<u64>,
    rows: usize,
    cols: usize,
    n_bins: usize,
    tof_min_ns: f64,
    tof_max_ns: f64,
}

impl Accumulators {
    fn new(rows: usize, cols: usize, n_bins: usize, tof_min_ns: f64, tof_max_ns: f64) -> Self {
        let len = if rows == 0 && cols == 0 {
            n_bins
        } else {
            rows * cols * n_bins
        };
        Self {
            counts: vec![0; len],
            rows,
            cols,
            n_bins,
            tof_min_ns,
            tof_max_ns,
        }
    }

    #[inline]
    fn bin_index(&self, tof_ns: f64) -> Option<usize> {
        if tof_ns < self.tof_min_ns || tof_ns >= self.tof_max_ns {
            return None;
        }
        let frac = (tof_ns - self.tof_min_ns) / (self.tof_max_ns - self.tof_min_ns);
        let idx = (frac * self.n_bins as f64).floor() as isize;
        if idx < 0 || idx as usize >= self.n_bins {
            None
        } else {
            Some(idx as usize)
        }
    }

    #[inline]
    fn off_0d(&self, b: usize) -> usize {
        b
    }
    #[inline]
    fn off_2d(&self, y: usize, x: usize, b: usize) -> usize {
        (y * self.cols + x) * self.n_bins + b
    }

    fn touch_0d(&mut self, tof_ns: f64) {
        if let Some(b) = self.bin_index(tof_ns) {
            let ix = self.off_0d(b);
            self.counts[ix] += 1;
        }
    }
    fn touch_2d(&mut self, y: usize, x: usize, tof_ns: f64) {
        if let Some(b) = self.bin_index(tof_ns) {
            if y < self.rows && x < self.cols {
                let ix = self.off_2d(y, x, b);
                self.counts[ix] += 1;
            }
        }
    }

    fn edges(&self) -> Vec<f64> {
        let mut v = Vec::with_capacity(self.n_bins + 1);
        let step = (self.tof_max_ns - self.tof_min_ns) / self.n_bins as f64;
        for i in 0..=self.n_bins {
            v.push(self.tof_min_ns + i as f64 * step);
        }
        v
    }

    fn clear(&mut self) {
        for c in &mut self.counts {
            *c = 0;
        }
    }
}

pub struct HistogramProcessor {
    cfg: RwLock<RuntimeConfig>,
    acc: RwLock<Accumulators>,
    inflight_count: AtomicUsize,
}

impl HistogramProcessor {
    pub fn new(cfg: RuntimeConfig) -> Self {
        let acc = Accumulators::new(
            cfg.shape_rows,
            cfg.shape_cols,
            cfg.n_bins,
            cfg.tof_min_ns,
            cfg.tof_max_ns,
        );
        Self {
            cfg: RwLock::new(cfg),
            acc: RwLock::new(acc),
            inflight_count: AtomicUsize::new(0),
        }
    }

    fn apply_patch(&self, patch: RuntimeConfigPatch) {
        let mut cfg = self.cfg.write();
        cfg.apply_patch(patch.clone());
        let mut acc = self.acc.write();
        *acc = Accumulators::new(
            cfg.shape_rows,
            cfg.shape_cols,
            cfg.n_bins,
            cfg.tof_min_ns,
            cfg.tof_max_ns,
        );
        self.inflight_count.store(0, Ordering::SeqCst);
    }

    fn build_da00(&self, cfg: &RuntimeConfig, acc: &Accumulators, pulse_ts_ns: i64)
    -> Result<Vec<u8>>
{
    let mut builder = flatbuffers::FlatBufferBuilder::with_capacity(1024);

    // counts -> bytes
    let counts_bytes: &[u8] = bytemuck::cast_slice(&acc.counts);
    let counts_data = builder.create_vector(counts_bytes);

    let shape_vec = if cfg.shape_rows == 0 && cfg.shape_cols == 0 {
        builder.create_vector(&[acc.n_bins as i64])
    } else {
        builder.create_vector(&[acc.rows as i64, acc.cols as i64, acc.n_bins as i64])
    };

    let ax_tof = builder.create_string("tof");
    let axes_vec = if cfg.shape_rows == 0 && cfg.shape_cols == 0 {
        builder.create_vector(&[ax_tof])
    } else {
        let ax_y = builder.create_string("y");
        let ax_x = builder.create_string("x");
        builder.create_vector(&[ax_y, ax_x, ax_tof])
    };

    let name_counts = builder.create_string("counts");
    let unit_counts = builder.create_string("counts");
    let counts_var = fb_da00::da00_Variable::create(
        &mut builder,
        &fb_da00::da00_VariableArgs {
            name: Some(name_counts),
            unit: Some(unit_counts),
            label: None,
            source: None,
            data_type: fb_da00::da00_dtype::uint64,
            axes: Some(axes_vec),
            shape: Some(shape_vec),
            data: Some(counts_data),
        },
    );

    let edges: Vec<f64> = acc.edges();
    let edges_bytes: &[u8] = bytemuck::cast_slice(&edges);
    let edges_data = builder.create_vector(edges_bytes);
    let edges_shape = builder.create_vector(&[edges.len() as i64]);
    let edges_name = builder.create_string("tof_edges");
    let edges_unit = builder.create_string("ns");
    let edges_axes = builder.create_vector(&[ax_tof]);
    let edges_var = fb_da00::da00_Variable::create(
        &mut builder,
        &fb_da00::da00_VariableArgs {
            name: Some(edges_name),
            unit: Some(edges_unit),
            label: None,
            source: None,
            data_type: fb_da00::da00_dtype::float64,
            axes: Some(edges_axes),
            shape: Some(edges_shape),
            data: Some(edges_data),
        },
    );

    let data_vec = builder.create_vector(&[counts_var, edges_var]);
    let src = builder.create_string(&cfg.source_name);
    let da = fb_da00::da00_DataArray::create(
        &mut builder,
        &fb_da00::da00_DataArrayArgs {
            source_name: Some(src),
            timestamp: pulse_ts_ns,
            data: Some(data_vec),
        },
    );
    builder.finish(da, Some("da00"));
    Ok(builder.finished_data().to_vec())
}

}

#[async_trait]
impl Processor for HistogramProcessor {
    async fn handle_data(&self, data: &[u8]) -> Result<Option<Output>> {
        let msg = flatbuffers::root::<fb_ev44::Event44Message>(data).context("decode ev44")?;

        tracing::debug!("ev44 message received");

        // `source_name` is required in the schema -> generated accessor returns `&str`.
        let cfg = self.cfg.read().clone();
        if !cfg.source_name.is_empty() {
            let src = msg.source_name();
            if src != cfg.source_name {
                return Ok(None);
            }
        }

        // `reference_time` is required -> generated accessor returns the vector directly.
        let rt = msg.reference_time();
        if rt.len() != 1 {
            bail!("ev44.reference_time must be length 1 (got {})", rt.len());
        }
        let pulse_ts_ns = rt.get(0);

        // `time_of_flight` optional (but required for events). Keep the check.
        let tof = msg
            .time_of_flight()
            .ok_or_else(|| anyhow::anyhow!("time_of_flight missing"))?;
        let pix = msg.pixel_id();

        let mut acc = self.acc.write();
        if cfg.shape_rows == 0 && cfg.shape_cols == 0 {
            for i in 0..tof.len() {
                let t_ns = tof.get(i) as f64;
                acc.touch_0d(t_ns);
            }
        } else {
            let pix = pix.ok_or_else(|| anyhow::anyhow!("pixel_id required for 2D shape"))?;
            if pix.len() != tof.len() {
                bail!(
                    "pixel_id len ({}) != time_of_flight len ({})",
                    pix.len(),
                    tof.len()
                );
            }
            let max_id = (acc.rows * acc.cols) as i32;
            for i in 0..tof.len() {
                let t_ns = tof.get(i) as f64;
                let pid = pix.get(i);
                if pid >= 0 && pid < max_id as i32 {
                    let p = pid as usize;
                    let y = p / acc.cols;
                    let x = p % acc.cols;
                    acc.touch_2d(y, x, t_ns);
                }
            }
        }

    let n = self.inflight_count.fetch_add(1, Ordering::SeqCst) + 1;
    if n >= cfg.flush_every_messages {
        let out = self.build_da00(&cfg, &acc, pulse_ts_ns)?;
        acc.clear();
        self.inflight_count.store(0, Ordering::SeqCst);
        tracing::debug!("flushing {} messages", n);
        return Ok(Some(Output { bytes: Bytes::from(out) }));
    }

        Ok(None)
    }

    async fn handle_command(&self, cmd: super::ProcessorCommand) -> Result<Option<Bytes>> {
        match cmd {
            super::ProcessorCommand::GetConfig => {
                let cfg = self.cfg.read().clone();
                let j = serde_json::to_vec(&cfg)?;
                Ok(Some(Bytes::from(j)))
            }
            super::ProcessorCommand::ResetAccumulators => {
                self.acc.write().clear();
                self.inflight_count.store(0, Ordering::SeqCst);
                Ok(None)
            }
            super::ProcessorCommand::SetConfig(val) => {
                let patch: crate::config::RuntimeConfigPatch =
                    serde_json::from_value(val).context("bad config patch json")?;
                self.apply_patch(patch);
                let cfg = self.cfg.read().clone();
                let j = serde_json::to_vec(&cfg)?;
                Ok(Some(Bytes::from(j)))
            }
        }
    }
}
