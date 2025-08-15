use core::config::RuntimeConfig;
use core::engine::Engine;
use core::io::fake::{FakeConsumerFactory, FakeProducerFactory, InMemoryBroker};
use core::processor::histogram::HistogramProcessor;
use core::processor::Processor;
use flatbuffers::FlatBufferBuilder;
use schemas::{da00, ev44};
use std::sync::Arc;

#[tokio::test]
async fn full_pipeline_flushes_after_n_messages() {
    let broker = InMemoryBroker::new();
    let prodf = Arc::new(FakeProducerFactory {
        broker: broker.clone(),
    }) as Arc<dyn core::io::ProducerFactory>;
    let conf = Arc::new(FakeConsumerFactory {
        broker: broker.clone(),
    }) as Arc<dyn core::io::ConsumerFactory>;

    let mut cfg = RuntimeConfig::default();
    cfg.input_topic = "topic_1".into();
    cfg.config_topic = "topic_2".into();
    cfg.status_topic = "topic_2.status".into();
    cfg.output_topic = "topic_3".into();
    cfg.source_name = "det-A".into();
    cfg.n_bins = 4;
    cfg.tof_min_ns = 0.0;
    cfg.tof_max_ns = 400.0;
    cfg.shape_rows = 0;
    cfg.shape_cols = 0;
    cfg.flush_every_messages = 2;

    let proc = Arc::new(HistogramProcessor::new(cfg.clone())) as Arc<dyn Processor>;
    let engine = Engine::new(conf, prodf, proc, cfg.clone());
    let runner = engine.run().await.unwrap();
    tokio::spawn(runner);

    let mk_ev44 = |tof_vals: &[i32]| -> Vec<u8> {
        let mut b = FlatBufferBuilder::new();
        let rt = b.create_vector(&[999_i64]);
        let rti = b.create_vector(&[0_i32]);
        let tof = b.create_vector(tof_vals);
        let src = b.create_string("det-A");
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
        b.finished_data().to_vec()
    };

    broker.push("topic_1", mk_ev44(&[10, 20, 30]));
    broker.push("topic_1", mk_ev44(&[110, 120, 130]));

    tokio::time::sleep(std::time::Duration::from_millis(150)).await;

    let out = broker.pop("topic_3").expect("da00 out");
    let da = flatbuffers::root::<da00::da00_DataArray>(&out.payload).unwrap();
    assert_eq!(da.source_name().unwrap(), "det-A");
}
