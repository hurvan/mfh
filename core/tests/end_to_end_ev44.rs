use std::sync::Arc;

use flatbuffers::FlatBufferBuilder;
use tokio::time::{sleep, Duration};

use mfh_core::config::RuntimeConfig;
use mfh_core::engine::Engine;
use mfh_core::io::fake::{FakeConsumerFactory, FakeProducerFactory, InMemoryBroker};
use mfh_core::processor::histogram::HistogramProcessor;
use mfh_core::processor::Processor;
use schemas::{da00, ev44};

/// Build a minimal EV44 message (0D path):
///   source_name matches cfg.source_name
///   reference_time = [ts_ns]
///   reference_time_index = [0]
///   time_of_flight as provided
fn make_ev44(ts_ns: i64, source: &str, tof_vals: &[i32], pixel_ids: &[i32]) -> Vec<u8> {
    let mut b = FlatBufferBuilder::new();
    let rt = b.create_vector(&[ts_ns]);
    let rti = b.create_vector(&[0_i32]);
    let tof = b.create_vector(tof_vals);
    let pix = b.create_vector(pixel_ids);
    let src = b.create_string(source);
    let ev = ev44::Event44Message::create(
        &mut b,
        &ev44::Event44MessageArgs {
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

/// Read a FlatBuffers Vector<u8> containing little-endian i64s.
fn read_i64_le(bytes: &[u8]) -> Vec<i64> {
    assert!(
        bytes.len() % 8 == 0,
        "i64 payload length must be multiple of 8"
    );
    bytes
        .chunks_exact(8)
        .map(|c| i64::from_le_bytes(c.try_into().unwrap()))
        .collect()
}

/// Read a FlatBuffers Vector<u8> containing little-endian i32s.
fn read_i32_le(bytes: &[u8]) -> Vec<i32> {
    assert!(
        bytes.len() % 4 == 0,
        "i32 payload length must be multiple of 4"
    );
    bytes
        .chunks_exact(4)
        .map(|c| i32::from_le_bytes(c.try_into().unwrap()))
        .collect()
}

/// Read a FlatBuffers Vector<u8> containing little-endian u64s.
fn read_u64_le(bytes: &[u8]) -> Vec<u64> {
    assert!(
        bytes.len() % 8 == 0,
        "u64 payload length must be multiple of 8"
    );
    bytes
        .chunks_exact(8)
        .map(|c| u64::from_le_bytes(c.try_into().unwrap()))
        .collect()
}

fn reshape_to_3d(signal: Vec<i32>, depth: usize, rows: usize, cols: usize) -> Vec<Vec<Vec<i32>>> {
    assert_eq!(
        signal.len(),
        depth * rows * cols,
        "Invalid dimensions for reshaping"
    );

    signal
        .chunks(rows * cols) // Split into depth slices
        .map(|layer| {
            layer
                .chunks(cols) // Split each depth slice into rows
                .map(|row| row.to_vec()) // Convert each row into a vector
                .collect()
        })
        .collect()
}

#[tokio::test]
async fn end_to_end_flushes_14_messages_and_emits_correct_da00() {
    // ---- Wiring: in-memory broker + engine ----
    let broker = InMemoryBroker::new();
    let prodf = Arc::new(FakeProducerFactory {
        broker: broker.clone(),
    }) as Arc<dyn mfh_core::io::ProducerFactory>;
    let conf = Arc::new(FakeConsumerFactory {
        broker: broker.clone(),
    }) as Arc<dyn mfh_core::io::ConsumerFactory>;

    // 0D histogram: 5 bins over [0,5), flush after 14 frames.
    let mut cfg = RuntimeConfig::default();
    cfg.input_topic = "topic_in".into();
    cfg.config_topic = "topic_cfg".into();
    cfg.status_topic = "topic_status".into();
    cfg.output_topic = "topic_out".into();
    cfg.source_name = "some_source".into();
    cfg.n_bins = 5;
    cfg.tof_min_ns = 0.0;
    cfg.tof_max_ns = 5.0; // edges will be [0,1,2,3,4,5], upper edge exclusive for binning
    cfg.shape_rows = 0;
    cfg.shape_cols = 0;
    cfg.flush_every_messages = 14;

    let proc = Arc::new(HistogramProcessor::new(cfg.clone())) as Arc<dyn Processor>;
    let engine = Engine::new(conf, prodf, proc, cfg.clone());
    let runner = engine.run().await.expect("engine.run");
    tokio::spawn(runner);

    // ---- Produce 14 EV44 messages, each with hits at ToF {0,1,2,3,4} ----
    for i in 1..=14 {
        let ts = (i as i64) * 1_000_000_000; // 1e9, 2e9, ..., 14e9
        let bytes = make_ev44(ts, "some_source", &[0, 1, 2, 3, 4], &[0, 1, 2, 3, 4]);
        broker.push("topic_in", bytes);
    }

    // Allow the pipeline to process & flush.
    sleep(Duration::from_millis(150)).await;

    // ---- One DA00 message should be emitted ----
    let out = broker.pop("topic_out").expect("expected one da00 message");
    let da = flatbuffers::root::<da00::da00_DataArray>(&out.payload).expect("decode da00");

    // Accessors: source_name() -> &str, data() -> Vector<Variable>
    assert_eq!(da.source_name(), "some_source");
    assert_eq!(da.timestamp(), 14_000_000_000i64); // latest reference_time

    // Collect variables by name
    let data = da.data();
    let mut signal = None;
    let mut frame_time = None;
    let mut reference_time = None;
    let mut frame_total = None;

    for i in 0..data.len() {
        let v = data.get(i);
        match v.name() {
            "signal" => signal = Some(v),
            "frame_time" => frame_time = Some(v),
            "reference_time" => reference_time = Some(v),
            "frame_total" => frame_total = Some(v),
            other => panic!("unexpected variable in DA00: {}", other),
        }
    }

    let signal = signal.expect("signal");
    let frame_time = frame_time.expect("frame_time");
    let reference_time = reference_time.expect("reference_time");
    let frame_total = frame_total.expect("frame_total");

    // Shapes
    {
        let shp = signal.shape();
        assert_eq!(shp.len(), 1);
        assert_eq!(shp.get(0), 5, "signal shape should be [5]");
    }
    {
        let shp = frame_time.shape();
        assert_eq!(shp.len(), 1);
        assert_eq!(shp.get(0), 6, "frame_time shape should be [6] (edges)");
    }
    {
        let shp = reference_time.shape();
        assert_eq!(shp.len(), 1);
        assert_eq!(shp.get(0), 14, "reference_time length");
    }
    {
        let shp = frame_total.shape();
        assert_eq!(shp.len(), 1);
        assert_eq!(shp.get(0), 14, "frame_total length");
    }

    // Payloads (read as little-endian 32-bit integers)
    // signal: int32[5] == [14,14,14,14,14]
    {
        let raw = signal.data();
        let vals: Vec<i32> = read_i32_le(raw.bytes());
        assert_eq!(vals, vec![14, 14, 14, 14, 14]);
    }

    // frame_time (edges): int64[6] == [0,1,2,3,4,5]
    {
        let raw = frame_time.data();
        let edges: Vec<i64> = read_i64_le(raw.bytes());
        assert_eq!(edges, vec![0, 1, 2, 3, 4, 5]);
    }

    // reference_time: uint64[14] == [1e9, 2e9, ..., 14e9]
    {
        let raw = reference_time.data();
        let rts: Vec<u64> = read_u64_le(raw.bytes());
        let expected: Vec<u64> = (1u64..=14u64).map(|i| i * 1_000_000_000u64).collect();
        assert_eq!(rts, expected);
    }

    // frame_total: int64[14] == [5,5,...,5] (5 events per frame)
    {
        let raw = frame_total.data();
        let totals: Vec<i64> = read_i64_le(raw.bytes());
        assert_eq!(totals, vec![5i64; 14]);
    }
}

#[tokio::test]
async fn end_to_end_shaped_data_flushes_14_messages_and_emits_correct_da00() {
    use std::sync::Arc;
    use tokio::time::{sleep, Duration};

    // ---- Wiring: in-memory broker + engine ----
    let broker = InMemoryBroker::new();
    let prodf = Arc::new(FakeProducerFactory {
        broker: broker.clone(),
    }) as Arc<dyn mfh_core::io::ProducerFactory>;
    let conf = Arc::new(FakeConsumerFactory {
        broker: broker.clone(),
    }) as Arc<dyn mfh_core::io::ConsumerFactory>;

    // 2D histogram: y=3, x=5, 5 ToF bins, flush after 14 frames.
    let mut cfg = RuntimeConfig::default();
    cfg.input_topic = "topic_in".into();
    cfg.config_topic = "topic_cfg".into();
    cfg.status_topic = "topic_status".into();
    cfg.output_topic = "topic_out".into();
    cfg.source_name = "some_source".into();
    cfg.n_bins = 5;
    cfg.tof_min_ns = 0.0;
    cfg.tof_max_ns = 5.0; // edges [0,1,2,3,4,5)
    cfg.shape_rows = 3; // y
    cfg.shape_cols = 5; // x
    cfg.flush_every_messages = 14;

    let proc = Arc::new(HistogramProcessor::new(cfg.clone())) as Arc<dyn Processor>;
    let engine = Engine::new(conf, prodf, proc, cfg.clone());
    let runner = engine.run().await.expect("engine.run");
    tokio::spawn(runner);

    // Pixel IDs are 1-based row-major (per Python): 3x5 grid -> ids 1..15.
    // We hit 5 pixels (UL, UR, LL, LR, center) at tof bins 0..4 respectively.
    let pids = [1, 5, 11, 15, 8]; // UL(1), UR(5), LL(11), LR(15), center(8)

    // ---- Produce 14 EV44 messages ----
    for i in 1..=14 {
        let ts = (i as i64) * 1_000_000_000; // 1e9..14e9
        let bytes = make_ev44(ts, "some_source", &[0, 1, 2, 3, 4], &pids);
        broker.push("topic_in", bytes);
    }

    // Allow the pipeline to process & flush.
    sleep(Duration::from_millis(150)).await;

    // ---- One DA00 message should be emitted ----
    let out = broker.pop("topic_out").expect("expected one da00 message");
    let da = flatbuffers::root::<da00::da00_DataArray>(&out.payload).expect("decode da00");

    assert_eq!(da.source_name(), "some_source");
    assert_eq!(da.timestamp(), 14_000_000_000i64);

    // Collect variables by name
    let data = da.data();
    let mut signal = None;
    let mut frame_time = None;
    let mut x_axis = None;
    let mut y_axis = None;
    let mut reference_time = None;
    let mut frame_total = None;

    for i in 0..data.len() {
        let v = data.get(i);
        match v.name() {
            "signal" => signal = Some(v),
            "frame_time" => frame_time = Some(v),
            "x" => x_axis = Some(v),
            "y" => y_axis = Some(v),
            "reference_time" => reference_time = Some(v),
            "frame_total" => frame_total = Some(v),
            other => panic!("unexpected variable in DA00: {}", other),
        }
    }

    let signal = signal.expect("signal");
    let frame_time = frame_time.expect("frame_time");
    let x_axis = x_axis.expect("x");
    let y_axis = y_axis.expect("y");
    let reference_time = reference_time.expect("reference_time");
    let frame_total = frame_total.expect("frame_total");

    // Shapes
    {
        let shp = signal.shape();
        assert_eq!(shp.len(), 3);
        assert_eq!(shp.get(0), 5, "bins (frame_time) dim");
        assert_eq!(shp.get(1), 3, "y dim");
        assert_eq!(shp.get(2), 5, "x dim");
    }
    {
        let shp = frame_time.shape();
        assert_eq!(shp.len(), 1);
        assert_eq!(shp.get(0), 6, "frame_time edges length");
    }
    {
        let shp = x_axis.shape();
        assert_eq!(shp.len(), 1);
        assert_eq!(shp.get(0), 5);
    }
    {
        let shp = y_axis.shape();
        assert_eq!(shp.len(), 1);
        assert_eq!(shp.get(0), 3);
    }
    {
        let shp = reference_time.shape();
        assert_eq!(shp.len(), 1);
        assert_eq!(shp.get(0), 14);
    }
    {
        let shp = frame_total.shape();
        assert_eq!(shp.len(), 1);
        assert_eq!(shp.get(0), 14);
    }

    // Payloads
    // frame_time (edges)
    {
        let edges = read_i64_le(frame_time.data().bytes());
        assert_eq!(edges, vec![0, 1, 2, 3, 4, 5]);
    }
    // x and y axes
    {
        let xs = read_i64_le(x_axis.data().bytes());
        let ys = read_i64_le(y_axis.data().bytes());
        assert_eq!(xs, vec![0, 1, 2, 3, 4]);
        assert_eq!(ys, vec![0, 1, 2]);
    }
    // reference_time and frame_total
    {
        let rts = read_u64_le(reference_time.data().bytes());
        let expected_rts: Vec<u64> = (1u64..=14u64).map(|i| i * 1_000_000_000u64).collect();
        assert_eq!(rts, expected_rts);

        let totals = read_i64_le(frame_total.data().bytes());
        assert_eq!(totals, vec![5i64; 14]); // 5 events per frame
    }

    // signal: int32 flattened in [bin, y, x] order. Reshape to (5,3,5).
    let flat_signal: Vec<i32> = read_i32_le(signal.data().bytes());
    assert_eq!(flat_signal.len(), (5 * 3 * 5) as usize);
    let s3 = reshape_to_3d(flat_signal, 5, 3, 5);

    // Expected pattern: each of the five bins has a single pixel hit, count=14
    // bin 0 -> pid 1 -> (y=0,x=0)
    // bin 1 -> pid 5 -> (y=0,x=4)
    // bin 2 -> pid 11 -> (y=2,x=0)
    // bin 3 -> pid 15 -> (y=2,x=4)
    // bin 4 -> pid 8  -> (y=1,x=2)
    for b in 0..5 {
        for y in 0..3 {
            for x in 0..5 {
                let want = match (b, y, x) {
                    (0, 0, 0) => 14,
                    (1, 0, 4) => 14,
                    (2, 2, 0) => 14,
                    (3, 2, 4) => 14,
                    (4, 1, 2) => 14,
                    _ => 0,
                };
                assert_eq!(s3[b][y][x], want, "bin={}, y={}, x={} incorrect", b, y, x);
            }
        }
    }
}
