use core::config::RuntimeConfig;
use core::processor::histogram::HistogramProcessor;
use core::processor::Processor;
use flatbuffers::FlatBufferBuilder;
use schemas::{da00, ev44};

#[tokio::test]
async fn test_0d_histogram_and_flush() {
    // Build a tiny ev44 message with 3 events at known ToF.
    let mut b = FlatBufferBuilder::new();
    let rt = b.create_vector(&[123_i64]);
    let rti = b.create_vector(&[0_i32]);
    let tof = b.create_vector(&[10_i32, 20_i32, 999_i32]);
    let src = b.create_string("det-0");
    let ev = ev44::Event44Message::create(
        &mut b,
        &ev44::Event44MessageArgs {
            source_name: Some(src),
            message_id: 1,
            reference_time: Some(rt),
            reference_time_index: Some(rti),
            time_of_flight: Some(tof),
            pixel_id: None,
        },
    );
    b.finish(ev, Some("ev44"));
    let bytes = b.finished_data().to_vec();

    let mut cfg = RuntimeConfig::default();
    cfg.source_name = "det-0".into();
    cfg.n_bins = 10;
    cfg.tof_min_ns = 0.0;
    cfg.tof_max_ns = 1000.0;
    cfg.shape_rows = 0;
    cfg.shape_cols = 0;
    cfg.flush_every_messages = 1;

    let proc = HistogramProcessor::new(cfg);

    let out = proc.handle_data(&bytes).await.unwrap().unwrap();
    let da = flatbuffers::root::<da00::da00_DataArray>(&out.bytes).unwrap();
    let data = da.data().unwrap();
    let counts = data.get(0);
    let counts_shape = counts.shape().unwrap();
    assert_eq!(counts_shape.len(), 1);
    assert_eq!(counts_shape.get(0), 10);

    let raw = counts.data().unwrap();
    let u64s: Vec<u64> = bytemuck::cast_slice(raw.bytes()).to_vec();
    let sum: u64 = u64s.iter().sum();
    assert_eq!(sum, 3);
}

#[tokio::test]
async fn test_2d_histogram_binning() {
    let mut b = FlatBufferBuilder::new();
    let rt = b.create_vector(&[77_i64]);
    let rti = b.create_vector(&[0_i32]);
    let tof = b.create_vector(&[100_i32, 100_i32, 100_i32, 100_i32]);
    let pix = b.create_vector(&[0_i32, 1_i32, 2_i32, 3_i32]);
    let src = b.create_string("det-xy");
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
    let bytes = b.finished_data().to_vec();

    let mut cfg = RuntimeConfig::default();
    cfg.source_name = "det-xy".into();
    cfg.n_bins = 10;
    cfg.tof_min_ns = 0.0;
    cfg.tof_max_ns = 1000.0;
    cfg.shape_rows = 2;
    cfg.shape_cols = 2;
    cfg.flush_every_messages = 1;

    let proc = HistogramProcessor::new(cfg);
    let out = proc.handle_data(&bytes).await.unwrap().unwrap();
    let da = flatbuffers::root::<da00::da00_DataArray>(&out.bytes).unwrap();
    let counts = da.data().unwrap().get(0);
    let shape = counts.shape().unwrap();
    assert_eq!(shape.get(0), 2);
    assert_eq!(shape.get(1), 2);
    assert_eq!(shape.get(2), 10);

    let raw = counts.data().unwrap();
    let u64s: Vec<u64> = bytemuck::cast_slice(raw.bytes()).to_vec();
    assert_eq!(u64s.iter().sum::<u64>(), 4);
}
