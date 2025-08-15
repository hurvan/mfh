use std::sync::atomic::{AtomicUsize, Ordering};

use super::{Output, Processor};
use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::RwLock;

use crate::config::{RuntimeConfig, RuntimeConfigPatch};
use bytemuck;

use schemas::{da00 as fb_da00, ev44 as fb_ev44};

/// A struct to manage histogram accumulations.
/// This struct is responsible for binning and counting events based on their time-of-flight (ToF) values.
struct Accumulators {
    counts: Vec<u64>, // Stores the counts for each bin.
    rows: usize,      // Number of rows in the 2D histogram (0 for 0D histograms).
    cols: usize,      // Number of columns in the 2D histogram (0 for 0D histograms).
    n_bins: usize,    // Number of bins for the ToF axis.
    tof_min_ns: f64,  // Minimum ToF value (in nanoseconds).
    tof_max_ns: f64,  // Maximum ToF value (in nanoseconds).
}

impl Accumulators {
    /// Creates a new `Accumulators` instance.
    ///
    /// # Arguments
    /// * `rows` - Number of rows for 2D histograms (0 for 0D histograms).
    /// * `cols` - Number of columns for 2D histograms (0 for 0D histograms).
    /// * `n_bins` - Number of bins for the ToF axis.
    /// * `tof_min_ns` - Minimum ToF value (in nanoseconds).
    /// * `tof_max_ns` - Maximum ToF value (in nanoseconds).
    fn new(rows: usize, cols: usize, n_bins: usize, tof_min_ns: f64, tof_max_ns: f64) -> Self {
        let len = if rows == 0 && cols == 0 {
            n_bins // For 0D histograms, the length is just the number of bins.
        } else {
            rows * cols * n_bins // For 2D histograms, the length is rows * cols * bins.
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

    /// Calculates the bin index for a given ToF value.
    /// Returns `None` if the ToF value is outside the valid range.
    #[inline]
    fn bin_index(&self, tof_ns: f64) -> Option<usize> {
        if tof_ns < self.tof_min_ns || tof_ns >= self.tof_max_ns {
            return None; // ToF is out of range.
        }
        let frac = (tof_ns - self.tof_min_ns) / (self.tof_max_ns - self.tof_min_ns);
        let idx = (frac * self.n_bins as f64).floor() as isize;
        if idx < 0 || idx as usize >= self.n_bins {
            None // Index is invalid.
        } else {
            Some(idx as usize) // Valid index.
        }
    }

    /// Calculates the offset for a 0D histogram bin.
    #[inline]
    fn off_0d(&self, b: usize) -> usize {
        b
    }

    /// Calculates the offset for a 2D histogram bin.
    #[inline]
    fn off_2d(&self, y: usize, x: usize, b: usize) -> usize {
        b * (self.rows * self.cols) + (y * self.cols + x)
    }

    /// Increments the count for a 0D histogram bin based on the ToF value.
    fn touch_0d(&mut self, tof_ns: f64) {
        if let Some(b) = self.bin_index(tof_ns) {
            let ix = self.off_0d(b);
            self.counts[ix] += 1;
        }
    }

    /// Increments the count for a 2D histogram bin based on the ToF value and pixel coordinates.
    fn touch_2d(&mut self, y: usize, x: usize, tof_ns: f64) {
        if let Some(b) = self.bin_index(tof_ns) {
            if y < self.rows && x < self.cols {
                let ix = self.off_2d(y, x, b);
                self.counts[ix] += 1;
            }
        }
    }

    /// Generates the edges of the ToF bins as a vector of `f64` values.
    fn edges(&self) -> Vec<f64> {
        let mut v = Vec::with_capacity(self.n_bins + 1);
        let step = (self.tof_max_ns - self.tof_min_ns) / self.n_bins as f64;
        for i in 0..=self.n_bins {
            v.push(self.tof_min_ns + i as f64 * step);
        }
        v
    }

    /// Generates the edges of the ToF bins as a vector of `i64` values.
    fn edges_i64(&self) -> Vec<i64> {
        let n = self.n_bins as i64;
        let low = self.tof_min_ns as i64;
        let high = self.tof_max_ns as i64;
        (0..=n).map(|i| low + (i * (high - low)) / n).collect()
    }

    /// Clears all counts in the histogram.
    fn clear(&mut self) {
        for c in &mut self.counts {
            *c = 0;
        }
    }
}

pub struct HistogramProcessor {
    cfg: RwLock<RuntimeConfig>,
    acc: RwLock<Accumulators>,
    frame_totals: RwLock<Vec<i64>>,
    reference_times_ns: RwLock<Vec<u64>>,
    inflight_count: AtomicUsize,
}

impl HistogramProcessor {
    /// Creates a new `HistogramProcessor` instance.
    ///
    /// # Arguments
    /// * `cfg` - The initial runtime configuration.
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
            frame_totals: RwLock::new(Vec::new()),
            reference_times_ns: RwLock::new(Vec::new()),
            inflight_count: AtomicUsize::new(0),
        }
    }

    /// Applies a configuration patch to the processor.
    /// This function updates the runtime configuration and resets the accumulators.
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
        self.frame_totals.write().clear();
        self.reference_times_ns.write().clear();
    }

    /// Builds a DA00 (Data Array 00) binary message from the current histogram state.
    ///
    /// # Arguments
    /// * `cfg` - The current runtime configuration.
    /// * `acc` - The current accumulator state.
    /// * `reference_times_ns` - The current reference times (in nanoseconds).
    /// * `frame_totals` - The current frame totals.
    ///
    /// # Returns
    /// Returns a binary vector containing the DA00 message.
    fn build_da00(
        &self,
        cfg: &RuntimeConfig,
        acc: &Accumulators,
        reference_times_ns: &[u64],
        frame_totals: &[i64],
    ) -> Result<Vec<u8>> {
        let mut builder = flatbuffers::FlatBufferBuilder::with_capacity(4096);

        // ---- Precompute common strings ----
        let s_src = builder.create_string(&cfg.source_name);
        let s_signal = builder.create_string("signal");
        let s_counts_unit = builder.create_string("counts");
        let s_frame_time = builder.create_string("frame_time");
        let s_nsec = builder.create_string("nsec");
        let s_x = builder.create_string("x");
        let s_y = builder.create_string("y");
        let s_ref_time = builder.create_string("reference_time");
        let s_frame_total = builder.create_string("frame_total");

        // ---- SIGNAL payload (int64) ----
        let signal_bytes: &[u8] = bytemuck::cast_slice(&acc.counts);
        let signal_data = builder.create_vector(signal_bytes);

        // Shapes / axes labels
        let (shape_vec, axes_vec, mut extra_axes_vars) = if acc.rows == 0 && acc.cols == 0 {
            let shp = builder.create_vector(&[acc.n_bins as i64]);
            let axs = builder.create_vector(&[s_frame_time]);
            (shp, axs, Vec::new())
        } else {
            // shape [N, Y, X], axes ["frame_time","y","x"]
            let shp = builder.create_vector(&[acc.n_bins as i64, acc.rows as i64, acc.cols as i64]);
            let axs = builder.create_vector(&[s_frame_time, s_y, s_x]);

            // x axis var
            let x_vals: Vec<i64> = (0..acc.cols as i64).collect();
            let x_bytes: &[u8] = bytemuck::cast_slice(&x_vals);
            let x_data = builder.create_vector(x_bytes);
            let x_shape = builder.create_vector(&[acc.cols as i64]);
            let x_axes = builder.create_vector(&[s_x]);
            let x_unit = builder.create_string("pixel");
            let x_var = fb_da00::da00_Variable::create(
                &mut builder,
                &fb_da00::da00_VariableArgs {
                    name: Some(s_x),
                    unit: Some(x_unit),
                    label: None,
                    source: Some(s_src),
                    data_type: fb_da00::da00_dtype::int64,
                    axes: Some(x_axes),
                    shape: Some(x_shape),
                    data: Some(x_data),
                },
            );

            // y axis var
            let y_vals: Vec<i64> = (0..acc.rows as i64).collect();
            let y_bytes: &[u8] = bytemuck::cast_slice(&y_vals);
            let y_data = builder.create_vector(y_bytes);
            let y_shape = builder.create_vector(&[acc.rows as i64]);
            let y_axes = builder.create_vector(&[s_y]);
            let y_unit = builder.create_string("pixel");
            let y_var = fb_da00::da00_Variable::create(
                &mut builder,
                &fb_da00::da00_VariableArgs {
                    name: Some(s_y),
                    unit: Some(y_unit),
                    label: None,
                    source: Some(s_src),
                    data_type: fb_da00::da00_dtype::int64,
                    axes: Some(y_axes),
                    shape: Some(y_shape),
                    data: Some(y_data),
                },
            );

            (shp, axs, vec![y_var, x_var]) // order to match Python: y, then x
        };

        // signal var
        let signal_var = fb_da00::da00_Variable::create(
            &mut builder,
            &fb_da00::da00_VariableArgs {
                name: Some(s_signal),
                unit: Some(s_counts_unit),
                label: None,
                source: Some(s_src),
                data_type: fb_da00::da00_dtype::int64, // Python uses int64
                axes: Some(axes_vec),
                shape: Some(shape_vec),
                data: Some(signal_data),
            },
        );

        // frame_time (edges, int64)
        let edges: Vec<i64> = acc.edges_i64();
        let edges_bytes: &[u8] = bytemuck::cast_slice(&edges);
        let edges_data = builder.create_vector(edges_bytes);
        let edges_shape = builder.create_vector(&[edges.len() as i64]);
        let edges_axes = builder.create_vector(&[s_frame_time]);
        let frame_time_var = fb_da00::da00_Variable::create(
            &mut builder,
            &fb_da00::da00_VariableArgs {
                name: Some(s_frame_time),
                unit: Some(s_nsec),
                label: None,
                source: Some(s_src),
                data_type: fb_da00::da00_dtype::int64,
                axes: Some(edges_axes),
                shape: Some(edges_shape),
                data: Some(edges_data),
            },
        );

        // reference_time (uint64)
        let rt_bytes: &[u8] = bytemuck::cast_slice(reference_times_ns);
        let rt_data = builder.create_vector(rt_bytes);
        let rt_shape = builder.create_vector(&[reference_times_ns.len() as i64]);
        let rt_axes = builder.create_vector(&[s_ref_time]);
        let rt_var = fb_da00::da00_Variable::create(
            &mut builder,
            &fb_da00::da00_VariableArgs {
                name: Some(s_ref_time),
                unit: Some(s_nsec),
                label: None,
                source: Some(s_src),
                data_type: fb_da00::da00_dtype::uint64,
                axes: Some(rt_axes),
                shape: Some(rt_shape),
                data: Some(rt_data),
            },
        );

        // frame_total (int64)
        let ft_bytes: &[u8] = bytemuck::cast_slice(frame_totals);
        let ft_data = builder.create_vector(ft_bytes);
        let ft_shape = builder.create_vector(&[frame_totals.len() as i64]);
        let ft_axes = builder.create_vector(&[s_ref_time]);
        let ft_var = fb_da00::da00_Variable::create(
            &mut builder,
            &fb_da00::da00_VariableArgs {
                name: Some(s_frame_total),
                unit: Some(s_counts_unit),
                label: None,
                source: Some(s_src),
                data_type: fb_da00::da00_dtype::int64,
                axes: Some(ft_axes),
                shape: Some(ft_shape),
                data: Some(ft_data),
            },
        );

        // Order to match Python:
        // 0D: [signal, frame_time, reference_time, frame_total]
        // 2D: [signal, frame_time, y, x, reference_time, frame_total]
        let mut vars = vec![signal_var, frame_time_var];
        vars.extend(extra_axes_vars);
        vars.push(rt_var);
        vars.push(ft_var);

        let data_vec = builder.create_vector(&vars);

        // timestamp = latest reference_time
        let ts = reference_times_ns.iter().copied().max().unwrap_or(0) as i64;

        let da = fb_da00::da00_DataArray::create(
            &mut builder,
            &fb_da00::da00_DataArrayArgs {
                source_name: Some(s_src),
                timestamp: ts,
                data: Some(data_vec),
            },
        );
        builder.finish(da, Some("da00"));
        Ok(builder.finished_data().to_vec())
    }
}

#[async_trait]
impl Processor for HistogramProcessor {
    /// Handles incoming event data.
    /// This function processes the event data, updates the histogram accumulators, and triggers
    /// the generation of output messages when enough data has been received.
    ///
    /// # Arguments
    /// * `data` - A byte slice containing the event data.
    ///
    /// # Returns
    /// Returns an optional `Output` containing the generated message bytes.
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

        let mut added_this_frame: i64 = 0;
        let mut acc = self.acc.write();
        if cfg.shape_rows == 0 && cfg.shape_cols == 0 {
            for i in 0..tof.len() {
                let t_ns = tof.get(i) as f64;
                if acc.bin_index(t_ns).is_some() {
                    acc.touch_0d(t_ns);
                    added_this_frame += 1;
                }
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
                let pid = pix.get(i) - 1; // <-- 1-based -> 0-based
                if pid >= 0 && pid < max_id {
                    let p = pid as usize;
                    let y = p / acc.cols;
                    let x = p % acc.cols;
                    if acc.bin_index(t_ns).is_some() {
                        acc.touch_2d(y, x, t_ns);
                        added_this_frame += 1;
                    }
                }
            }
        }

        self.frame_totals.write().push(added_this_frame);
        self.reference_times_ns.write().push(pulse_ts_ns as u64);

        let n = self.inflight_count.fetch_add(1, Ordering::SeqCst) + 1;
        if n >= cfg.flush_every_messages {
            let rts = self.reference_times_ns.read().clone();
            let fts = self.frame_totals.read().clone();

            // build while we still hold the counts write lock (no inner locks)
            let out = self.build_da00(&cfg, &acc, &rts, &fts)?;

            // clear all state for the next batch
            acc.clear();
            self.inflight_count.store(0, Ordering::SeqCst);
            self.frame_totals.write().clear();
            self.reference_times_ns.write().clear();

            tracing::debug!("flushing {} messages", n);
            return Ok(Some(Output {
                bytes: Bytes::from(out),
            }));
        }

        Ok(None)
    }

    /// Handles incoming commands for the processor.
    /// This function processes configuration requests and resets for the processor.
    ///
    /// # Arguments
    /// * `cmd` - The command to process.
    ///
    /// # Returns
    /// Returns an optional byte vector containing the response to the command.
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
