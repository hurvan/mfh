// examples/bench_hist.rs
//
// Simple micro-benchmark for HistogramProcessor.
// It pushes a synthetic EV44 payload in a tight loop and measures:
//  - iterations (messages) per second
//  - flushes per second
//  - MiB/s for input (EV44) and output (DA00)
//  - expansion/reduction factor = (DA00 bytes) / (EV44 bytes committed)
//
// "Committed" input bytes = flushes * FLUSH_EVERY * msg_size (excludes the tail that hasn't flushed yet)

use std::sync::Arc;
use std::time::{Duration, Instant};

use flatbuffers::FlatBufferBuilder;
use tokio::time::sleep;

use mfh_core::config::RuntimeConfig;
use mfh_core::processor::histogram::HistogramProcessor;
use mfh_core::processor::Processor;

// ---------------------- MAIN CONFIG ----------------------

// Number of events per message
const N_EVENTS: usize = 7_000_000;

// Pick the shape: set 0D or 2D.
const SHAPE_ROWS: usize = 32; // 0 -> 0D; else 2D rows
const SHAPE_COLS: usize = 32; // 0 for 0D
                              // ToF bins and range
const N_BINS: usize = 10_000;
const TOF_MIN_NS: f64 = 0.0;
const TOF_MAX_NS: f64 = 10_000.0;
// Flush batch size
const FLUSH_EVERY: usize = 14;
// Benchmark duration
const DURATION_SECS: u64 = 5;

// --------------------------------------------------------

#[tokio::main(flavor = "current_thread")]
async fn main() {
    // Build runtime config
    let mut cfg = RuntimeConfig::default();
    cfg.source_name = "bench_source".into();
    cfg.n_bins = N_BINS;
    cfg.tof_min_ns = TOF_MIN_NS;
    cfg.tof_max_ns = TOF_MAX_NS;
    cfg.shape_rows = SHAPE_ROWS;
    cfg.shape_cols = SHAPE_COLS;
    cfg.flush_every_messages = FLUSH_EVERY;

    // Build a synthetic EV44 message we will reuse for every iteration.
    // tof values: 0..N_EVENTS
    let tof: Vec<i32> = (0..N_EVENTS as i32).collect();

    // pixel ids: wrap around rows*cols, 1-based (ignored in 0D)
    let npix = (SHAPE_ROWS * SHAPE_COLS) as i32;

    let (ev44_bytes, events_per_msg) = if SHAPE_ROWS == 0 && SHAPE_COLS == 0 {
        let pix: Vec<i32> = (0..N_EVENTS as i32).collect();
        (make_ev44(1, "bench_source", &tof, &pix), tof.len())
    } else {
        let pix: Vec<i32> = (0..N_EVENTS as i32).map(|i| (i % npix) + 1).collect();
        (make_ev44(1, "bench_source", &tof, &pix), tof.len())
    };

    let msg_size = ev44_bytes.len() as u64;
    println!(
        "Config: {}D, rows={}, cols={}, bins={}, flush_every={}, msg_size={} bytes (~{:.2} MiB), events/msg={}",
        if SHAPE_ROWS == 0 && SHAPE_COLS == 0 { "0" } else { "2" },
        SHAPE_ROWS,
        SHAPE_COLS,
        N_BINS,
        FLUSH_EVERY,
        msg_size,
        msg_size as f64 / (1024.0 * 1024.0),
        events_per_msg
    );

    let proc = Arc::new(HistogramProcessor::new(cfg)) as Arc<dyn Processor>;

    // Warm-up: give allocator a moment
    for _ in 0..100 {
        let _ = proc.handle_data(&ev44_bytes).await.unwrap();
    }
    sleep(Duration::from_millis(50)).await;

    // Benchmark loop
    let start = Instant::now();
    let deadline = start + Duration::from_secs(DURATION_SECS);

    let mut iters: u64 = 0;
    let mut flushes: u64 = 0;

    // --- output accounting ---
    let mut out_bytes_total: u64 = 0;
    let mut out_min_bytes: u64 = u64::MAX;
    let mut out_max_bytes: u64 = 0;

    while Instant::now() < deadline {
        if let Some(out) = proc.handle_data(&ev44_bytes).await.unwrap() {
            let sz = out.bytes.len() as u64;
            out_bytes_total += sz;
            if sz < out_min_bytes {
                out_min_bytes = sz;
            }
            if sz > out_max_bytes {
                out_max_bytes = sz;
            }
            flushes += 1;
        }
        iters += 1;

        // Optional: occasionally yield to keep timers responsive in current_thread runtime
        if iters % 10_000 == 0 {
            tokio::task::yield_now().await;
        }
    }

    // If you want “exact flush batches”, you could drain here — but we leave functionality as-is.

    let dt = start.elapsed().as_secs_f64();

    // Input bytes:
    // 1) All input bytes we actually fed:
    let bytes_pushed = iters * msg_size;
    // 2) Committed bytes associated with completed flushes:
    let bytes_committed = flushes * (FLUSH_EVERY as u64) * msg_size;

    // Output bytes (actual DA00 total we produced)
    let bytes_out = out_bytes_total;

    let mib = 1024.0 * 1024.0;
    let pushed_mibs = bytes_pushed as f64 / mib;
    let committed_mibs = bytes_committed as f64 / mib;
    let out_mibs = bytes_out as f64 / mib;

    // Derived rates
    let msgs_per_sec = iters as f64 / dt;
    let flushes_per_sec = flushes as f64 / dt;
    let in_mibs_per_sec_pushed = pushed_mibs / dt;
    let in_mibs_per_sec_committed = committed_mibs / dt;
    let out_mibs_per_sec = out_mibs / dt;

    println!("--- Results ({} s) ---", DURATION_SECS);
    println!("iterations (messages): {iters}");
    println!("flushes:               {flushes}");
    println!("msgs/sec:              {:.2}", msgs_per_sec);
    println!("flushes/sec:           {:.2}", flushes_per_sec);

    println!();
    println!("--- Data IN (EV44) ---");
    println!("MiB/sec (pushed):      {:.2}", in_mibs_per_sec_pushed);
    println!("MiB/sec (committed):   {:.2}", in_mibs_per_sec_committed);
    println!("avg msg size:          {:.2} MiB", msg_size as f64 / mib);

    println!();
    println!("--- Data OUT (DA00) ---");
    println!("MiB/sec (actual):      {:.2}", out_mibs_per_sec);
    if flushes > 0 {
        let avg_out = (bytes_out as f64 / flushes as f64) / mib;
        let min_out = (out_min_bytes as f64) / mib;
        let max_out = (out_max_bytes as f64) / mib;
        println!("avg DA00 size:         {:.2} MiB", avg_out);
        println!("min/max DA00 size:     {:.2} / {:.2} MiB", min_out, max_out);
    } else {
        println!("avg/min/max DA00 size: n/a (no flushes)");
    }

    println!();
    println!("--- Ratios ---");
    if bytes_committed > 0 {
        let expansion_vs_committed = (bytes_out as f64) / (bytes_committed as f64);
        println!(
            "OUT / IN_committed:    {:.3}x ({})",
            expansion_vs_committed,
            if expansion_vs_committed >= 1.0 {
                "expansion"
            } else {
                "reduction"
            }
        );
    } else {
        println!("OUT / IN_committed:    n/a (no committed input)");
    }

    if bytes_pushed > 0 {
        let expansion_vs_pushed = (bytes_out as f64) / (bytes_pushed as f64);
        println!("OUT / IN_pushed:       {:.3}x", expansion_vs_pushed);
    }

    if bytes_pushed != bytes_committed {
        let tail = bytes_pushed as i128 - bytes_committed as i128;
        println!();
        println!("(tail pending, not yet flushed): {} bytes", tail);
    }
}

/// Build a minimal EV44 message:
///   source_name matches cfg.source_name
///   reference_time = [ts_ns]
///   reference_time_index = [0]
///   time_of_flight as provided
///   pixel_id as provided (0D path ignores it)
fn make_ev44(ts_ns: i64, source: &str, tof_vals: &[i32], pixel_ids: &[i32]) -> Vec<u8> {
    let mut b = FlatBufferBuilder::new();
    let rt = b.create_vector(&[ts_ns]);
    let rti = b.create_vector(&[0_i32]);
    let tof = b.create_vector(tof_vals);
    let pix = b.create_vector(pixel_ids);
    let src = b.create_string(source);
    let ev = schemas::ev44::Event44Message::create(
        &mut b,
        &schemas::ev44::Event44MessageArgs {
            source_name: Some(src),
            message_id: 1,
            reference_time: Some(rt),
            reference_time_index: Some(rti),
            time_of_flight: Some(tof),
            pixel_id: Some(pix),
        },
    );
    b.finish(ev, Some("ev44"));
    b.finished_data().to_vec()
}
