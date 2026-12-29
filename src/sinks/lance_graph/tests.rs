use futures::StreamExt;
use lance_graph_contract::pg_row::{AbsentAs, LaneEncoding, PgType};
use lance_graph_intake::{ColumnConfig, ShapeConfig, SourceProfile, Table};
use lance_graph_sink::VectorRoute;
use lance_graph_vector::output_profile;
use lance_graph_vrl::Recipe;
use vector_lib::{
    event::{BatchNotifier, BatchStatus},
    extra_context::ExtraContext,
    lookup::event_path,
};

use super::{LanceGraphConfig, Tap};
use crate::{
    config::Config,
    event::{Event, LogEvent},
    test_util::{
        mock::{basic_sink, basic_source},
        test_generate_config, trace_init,
    },
    topology::RunningTopology,
};

#[test]
fn generate_config() {
    test_generate_config::<LanceGraphConfig>();
}

/// A table with one number per event.
fn tap() -> Tap {
    let number = ColumnConfig {
        ty: Some(PgType::Int4),
        encoding: Some(LaneEncoding::Signed),
        absent: Some(AbsentAs::Null),
    };
    let mut config = ShapeConfig {
        key: Some("seq".into()),
        ..ShapeConfig::default()
    };
    config.columns.insert("seq".into(), number.clone());
    config.columns.insert("n".into(), number);
    let source =
        SourceProfile::new(0x2B0A_0F11, &[("seq", "test:seq"), ("n", "test:n")], config).unwrap();
    let empty = Table::from_rows_in("numbers", &source, &["seq", "n"], &[]).unwrap();
    let witness = empty.witness();
    let class = lance_graph_dt64::view_class(witness.binding.class());
    let recipe = Recipe::compile(".n = .properties.n.value", witness.view, class).unwrap();
    let output = output_profile(&recipe, &source, 0x2B0A_0F12).unwrap();
    Tap::new(VectorRoute::new("lab", &output, "v1").unwrap())
}

fn event(id: &str, n: i64) -> Event {
    let mut log = LogEvent::default();
    log.insert(event_path!("lg", "event_id"), id);
    log.insert(event_path!("lg", "schema_rev"), "v1");
    log.insert(event_path!("n"), n);
    log.into()
}

/// One stream feeds the table and another sink, as it does with `OpenObserve` behind it.
#[tokio::test]
async fn the_table_fills_beside_another_sink() {
    trace_init();
    let (mut input, source) = basic_source();
    let (other, other_sink) = basic_sink(10);
    let mut config = Config::builder();
    config.add_source("in", source);
    config.add_sink("table", &["in"], LanceGraphConfig::default());
    config.add_sink("other", &["in"], other_sink);
    let tap = tap();
    let context = ExtraContext::single_value(tap.clone());
    let (topology, _crash) =
        RunningTopology::start_init_validated(config.build().unwrap(), context)
            .await
            .unwrap();

    for (id, n) in [("a", 1), ("b", 2), ("a", 1)] {
        input.send_event(event(id, n)).await.unwrap();
    }
    drop(input);
    topology.stop().await;

    assert_eq!(tap.with(|route| route.table().len()), 2);
    assert_eq!(other.collect::<Vec<_>>().await.len(), 3);
}

#[tokio::test]
async fn a_refused_event_is_reported_to_its_source() {
    trace_init();
    let (mut input, source) = basic_source();
    let mut config = Config::builder();
    config.add_source("in", source);
    let sink = LanceGraphConfig {
        acknowledgements: true.into(),
    };
    config.add_sink("table", &["in"], sink);
    let tap = tap();
    let context = ExtraContext::single_value(tap.clone());
    let (topology, _crash) =
        RunningTopology::start_init_validated(config.build().unwrap(), context)
            .await
            .unwrap();

    let (batch, taken) = BatchNotifier::new_with_receiver();
    input
        .send_event(event("a", 1).with_batch_notifier(&batch))
        .await
        .unwrap();
    drop(batch);
    assert_eq!(taken.await, BatchStatus::Delivered);

    let (batch, refused) = BatchNotifier::new_with_receiver();
    input
        .send_event(event("b", i64::MAX).with_batch_notifier(&batch))
        .await
        .unwrap();
    drop(batch);
    assert_eq!(refused.await, BatchStatus::Rejected);

    drop(input);
    topology.stop().await;
    assert_eq!(tap.with(|route| route.table().len()), 1);
}

#[tokio::test]
async fn without_a_table_the_sink_does_not_start() {
    trace_init();
    let mut config = Config::builder();
    config.add_source("in", basic_source().1);
    config.add_sink("table", &["in"], LanceGraphConfig::default());
    let started =
        RunningTopology::start_init_validated(config.build().unwrap(), ExtraContext::default());
    assert!(started.await.is_none());
}
