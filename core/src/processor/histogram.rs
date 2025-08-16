use std::mem;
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
    // -------- Hot data used while counting --------
    counts: Vec<u64>, // Stores the counts for each bin (exported as int64 bytes for compatibility).

    // Shape information
    rows: usize,   // Number of rows in the 2D histogram (0 for 0D histograms).
    cols: usize,   // Number of columns in the 2D histogram (0 for 0D histograms).
    n_bins: usize, // Number of bins for the ToF axis.
    pixels: usize, // Convenience: rows * cols (0 for 0D).

    // -------- Precomputed binning parameters (for speed & determinism) --------
    // We use *integer* binning: fast, branch-light, and consistent with integer edges below.
    tof_min_i64: i64, // Minimum ToF value, as an integer number of ns.
    tof_max_i64: i64, // Maximum ToF value, as an integer number of ns (exclusive upper bound for binning).
    width_u64: u64, // Range width = (tof_max_i64 - tof_min_i64) as u64; guaranteed >= 1 to avoid div-by-zero.

    // -------- Prebuilt axes for FlatBuffers (these don't change between flushes) --------
    edges_i64_cached: Vec<i64>, // ToF bin edges (length n_bins + 1).
    x_vals_i64: Vec<i64>,       // 0..cols-1 (empty for 0D).
    y_vals_i64: Vec<i64>,       // 0..rows-1 (empty for 0D).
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
        // Compute overall size of the counts buffer.
        // For 0D histograms, the length is just the number of bins.
        // For 2D histograms, the length is rows * cols * bins.
        let pixels = rows.saturating_mul(cols);
        let len = if pixels == 0 { n_bins } else { pixels * n_bins };

        // Precompute integer binning parameters once, so the hot loop doesn't do per-event divisions
        // or float math. We clamp width to at least 1 to avoid division-by-zero.
        let tof_min_i64 = tof_min_ns as i64;
        let tof_max_i64 = tof_max_ns as i64;
        let width_i64 = (tof_max_i64 - tof_min_i64).max(1); // >= 1
        let width_u64 = width_i64 as u64;

        // Prebuild axes arrays used when we serialize to FlatBuffers. These are constant for a given config,
        // and building them once saves work at every flush.
        let x_vals_i64 = if pixels == 0 {
            Vec::new()
        } else {
            (0..cols as i64).collect()
        };
        let y_vals_i64 = if pixels == 0 {
            Vec::new()
        } else {
            (0..rows as i64).collect()
        };

        // Precompute integer edges to match the integer binning math.
        // Edges length is n_bins + 1, spanning [tof_min, tof_max] with integer steps.
        let n_i64 = n_bins as i64;
        let edges_i64_cached = (0..=n_i64)
            .map(|i| tof_min_i64 + (i * (tof_max_i64 - tof_min_i64)) / n_i64)
            .collect();

        Self {
            counts: vec![0; len],
            rows,
            cols,
            n_bins,
            pixels,
            tof_min_i64,
            tof_max_i64,
            width_u64,
            edges_i64_cached,
            x_vals_i64,
            y_vals_i64,
        }
    }

    /// Calculates the offset for a 0D histogram bin (bin-major layout).
    #[inline(always)]
    fn off_0d(&self, b: usize) -> usize {
        // In 0D, there is only the bin dimension.
        b
    }

    /// Calculates the offset for a 2D histogram bin given linear pixel index and bin b (bin-major).
    /// This avoids doing the y/x math (division and modulo) per event.
    #[inline(always)]
    fn off_bin_pixel(&self, b: usize, p_linear: usize) -> usize {
        b * self.pixels + p_linear
    }

    /// Clears all counts in the histogram (fast fill).
    fn clear(&mut self) {
        // More concise and typically faster than a manual for-loop.
        self.counts.fill(0);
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

        // Rebuild accumulators with the new configuration.
        let mut acc = self.acc.write();
        *acc = Accumulators::new(
            cfg.shape_rows,
            cfg.shape_cols,
            cfg.n_bins,
            cfg.tof_min_ns,
            cfg.tof_max_ns,
        );

        // Reset batch state.
        self.inflight_count.store(0, Ordering::Relaxed);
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
        // Heuristically size the FlatBufferBuilder to avoid internal reallocations.
        // Payload dominates, so start with size of the signal array plus a small overhead.
        let signal_bytes_len = acc.counts.len() * std::mem::size_of::<u64>();
        let mut builder =
            flatbuffers::FlatBufferBuilder::with_capacity(signal_bytes_len + 8 * 1024);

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

        // ---- SIGNAL payload (int64 on the wire for compatibility with Python) ----
        // NOTE: counts are u64 here, but are *reinterpreted* as int64 bytes when serialized.
        // If counts could exceed i64::MAX, consider exporting as uint64 in the schema instead.
        let signal_bytes: &[u8] = bytemuck::cast_slice(&acc.counts);
        let signal_data = builder.create_vector(signal_bytes);

        // Shapes / axes labels (we keep prior layout and ordering for compatibility):
        // 0D: shape [N], axes ["frame_time"]
        // 2D: shape [N, Y, X], axes ["frame_time", "y", "x"]
        let (shape_vec, axes_vec, extra_axes_vars) = if acc.rows == 0 && acc.cols == 0 {
            let shp = builder.create_vector(&[acc.n_bins as i64]);
            let axs = builder.create_vector(&[s_frame_time]);
            (shp, axs, Vec::new())
        } else {
            // shape [N, Y, X], axes ["frame_time","y","x"]
            let shp = builder.create_vector(&[acc.n_bins as i64, acc.rows as i64, acc.cols as i64]);
            let axs = builder.create_vector(&[s_frame_time, s_y, s_x]);

            // x axis var (use cached values)
            let x_bytes: &[u8] = bytemuck::cast_slice(&acc.x_vals_i64);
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

            // y axis var (use cached values)
            let y_bytes: &[u8] = bytemuck::cast_slice(&acc.y_vals_i64);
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

            // Keep order to match Python: y, then x
            (shp, axs, vec![y_var, x_var])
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

        // frame_time (edges, int64) — use cached edges; avoid rebuilding on every flush.
        let edges_bytes: &[u8] = bytemuck::cast_slice(&acc.edges_i64_cached);
        let edges_data = builder.create_vector(edges_bytes);
        let edges_shape = builder.create_vector(&[acc.edges_i64_cached.len() as i64]);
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
        // Decode the Event44 message from flatbuffers.
        let msg = flatbuffers::root::<fb_ev44::Event44Message>(data).context("decode ev44")?;

        tracing::debug!("ev44 message received");

        // Snapshot the config once at the beginning of handling this message.
        // Reading it once avoids holding a write lock and makes our behavior consistent
        // for the duration of this call (even if another task updates the config).
        let cfg = self.cfg.read().clone();

        // `source_name` is required in the schema -> generated accessor returns `&str`.
        // If the config has a non-empty source_name, we drop messages that don't match.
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

        // We'll keep track of how many events were added to the histogram for this *single* frame/message.
        let mut added_this_frame: i64 = 0;

        // ---- HOT PATH: bin and increment counts ----
        //
        // We take a write lock on the accumulator *once* and keep the inner loop as tight
        // as possible (integer math, no per-event division/modulo for y/x).
        let mut acc = self.acc.write();

        // Common precomputed binning parameters pulled once out of the struct for clarity.
        let min = acc.tof_min_i64;
        let width = acc.width_u64;
        let nb_u64 = acc.n_bins as u64;

        if cfg.shape_rows == 0 && cfg.shape_cols == 0 {
            // 0D histogram (no pixels): counts layout is [bin]
            for i in 0..tof.len() {
                // Convert the flatbuffer value to i64 once.
                let t = tof.get(i) as i64;

                // Range check (inclusive lower bound, exclusive upper bound).
                if t >= min {
                    let dt = (t - min) as u64;
                    if dt < width {
                        // Integer bin: (dt * n_bins) / width gives 0..=n_bins-1
                        let b = (dt * nb_u64 / width) as usize;

                        // 0D offset is simply the bin index.
                        let ix = acc.off_0d(b);
                        // Safe indexing; this is the hottest operation, but remains quite cheap.
                        acc.counts[ix] += 1;
                        added_this_frame += 1;
                    }
                }
            }
        } else {
            // 2D histogram (has pixels): layout is [bin][pixel] for compatibility with previous code.
            let pix = pix.ok_or_else(|| anyhow::anyhow!("pixel_id required for 2D shape"))?;
            if pix.len() != tof.len() {
                bail!(
                    "pixel_id len ({}) != time_of_flight len ({})",
                    pix.len(),
                    tof.len()
                );
            }

            // The valid linear pixel range is [0, pixels)
            let max_p = acc.pixels as i32; // used for range check against pid0

            for i in 0..tof.len() {
                // Convert once per event
                let pid0 = pix.get(i) - 1; // <-- incoming pixels are 1-based -> convert to 0-based
                if pid0 >= 0 && pid0 < max_p {
                    let p_linear = pid0 as usize; // 0..pixels-1
                    let t = tof.get(i) as i64;

                    // ToF range check and binning
                    if t >= min {
                        let dt = (t - min) as u64;
                        if dt < width {
                            let b = (dt * nb_u64 / width) as usize;

                            // Compute offset using linear pixel index (no y/x division/modulo).
                            let ix = acc.off_bin_pixel(b, p_linear);
                            acc.counts[ix] += 1;
                            added_this_frame += 1;
                        }
                    }
                }
            }
        }

        // Record summary information for this frame/message for diagnostics/metadata.
        self.frame_totals.write().push(added_this_frame);
        self.reference_times_ns.write().push(pulse_ts_ns as u64);

        // Count how many messages we've accumulated toward a flush.
        // Relaxed is sufficient because locks protect the actual data, and we only need a counter here.
        let prev = self.inflight_count.fetch_add(1, Ordering::Relaxed);
        let n = prev + 1;

        // If this is the *first* message in a batch, reserve space to avoid vector growth during the batch.
        if n == 1 {
            self.frame_totals
                .write()
                .reserve(cfg.flush_every_messages.saturating_sub(1));
            self.reference_times_ns
                .write()
                .reserve(cfg.flush_every_messages.saturating_sub(1));
        }

        // Time to flush? Build the DA00 while we still hold the counts write lock,
        // and atomically take the side vectors to avoid clones.
        if n >= cfg.flush_every_messages {
            // Move (take) the vectors out so we don't clone. This also clears them for the next batch.
            let rts = mem::take(&mut *self.reference_times_ns.write());
            let fts = mem::take(&mut *self.frame_totals.write());

            // Build the output message. We still hold `acc`'s write lock so counts are stable.
            let out = self.build_da00(&cfg, &acc, &rts, &fts)?;

            // Clear all state for the next batch.
            acc.clear();
            self.inflight_count.store(0, Ordering::Relaxed);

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
                // Clearing just the counts isn't enough; also reset the batch meta so partial old
                // frame totals/reference times cannot leak into the next flush.
                {
                    let mut acc = self.acc.write();
                    acc.clear();
                }
                self.frame_totals.write().clear();
                self.reference_times_ns.write().clear();
                self.inflight_count.store(0, Ordering::Relaxed);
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
