//! `OpenTelemetry` logs through VRL into a lance-graph table, live and read back from stored Parquet.

use std::{collections::BTreeSet, fs::File, path::Path, sync::Arc};

use arrow::{
    array::{ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray},
    datatypes::{DataType, Field, Schema},
};
use bytes::Bytes;
use futures::{StreamExt, stream};
use lance_graph_contract::pg_row::{AbsentAs, LaneEncoding, PgType};
use lance_graph_intake::{ColumnConfig, ShapeConfig, SourceProfile, Table};
use lance_graph_sink::{
    Back, BackError, LanceGraphSink, Landed, Refusal, Stored, Tap, VectorRoute,
};
use lance_graph_vector::{output_profile, vector_remap};
use lance_graph_vrl::{Datum, Recipe, Witness};
use opentelemetry_proto::proto::{
    common::v1::{AnyValue, KeyValue, any_value::Value as Any},
    logs::v1::{LogRecord, ResourceLogs, ScopeLogs},
};
use parquet::arrow::ArrowWriter;
use vector_core::{
    config::LogNamespace,
    event::{BatchNotifier, BatchStatus, Event, EventArray, LogEvent, ObjectMap, Value},
    sink::StreamSink,
};
use vrl::{
    compiler::{TargetValue, TimeZone, runtime::Runtime},
    event_path,
    value::Secrets,
};

const REV: &str = "m365.silver.v1";
/// Each output field and the sign-in field it holds.
const FIELDS: [(&str, &str); 6] = [
    ("upn", "actor_upn"),
    ("ip", "client_ip"),
    ("outcome", "outcome"),
    ("code", "error_code"),
    ("interactive", "is_interactive"),
    ("at", "event_time_s"),
];

fn column(ty: PgType, encoding: LaneEncoding) -> ColumnConfig {
    ColumnConfig {
        ty: Some(ty),
        encoding: Some(encoding),
        absent: Some(AbsentAs::Null),
    }
}

fn recipe(source: impl Fn(&(&str, &str)) -> String, table: &Table) -> Recipe {
    let program: String = FIELDS
        .iter()
        .map(|f| format!(".{} = .properties.{}.value", f.0, source(f)))
        .collect::<Vec<_>>()
        .join("\n");
    let witness = table.witness();
    let class = lance_graph_dt64::view_class(witness.binding.class());
    Recipe::compile(&program, witness.view, class).unwrap()
}

/// The table for sign-ins, and the recipe that declares it.
fn signins() -> (VectorRoute, Recipe) {
    let mut config = ShapeConfig {
        key: Some("seq".into()),
        ..ShapeConfig::default()
    };
    config
        .columns
        .insert("seq".into(), column(PgType::Int4, LaneEncoding::Signed));
    let mut iris = vec![("seq", "m365:signin/seq".to_owned())];
    for (_, field) in FIELDS {
        let declared = match field {
            "error_code" => column(PgType::Int4, LaneEncoding::Signed),
            "event_time_s" => column(PgType::Int8, LaneEncoding::Unsigned),
            "is_interactive" => column(PgType::Bool, LaneEncoding::Bool),
            _ => column(PgType::Text, LaneEncoding::TextCode),
        };
        config.columns.insert(field.into(), declared);
        iris.push((field, format!("m365:signin/{field}")));
    }
    let iris: Vec<_> = iris.iter().map(|(f, iri)| (*f, iri.as_str())).collect();
    let source = SourceProfile::new(0x2B0A_0F01, &iris, config).unwrap();
    let labels: Vec<_> = source.fields().map(|(label, _)| label).collect();
    let empty = Table::from_rows_in("signins", &source, &labels, &[]).unwrap();
    let recipe = recipe(|f| f.1.to_owned(), &empty);
    let output: Arc<SourceProfile> = output_profile(&recipe, &source, 0x2B0A_0F02).unwrap();
    (VectorRoute::new("lab", &output, REV).unwrap(), recipe)
}

fn tap() -> Tap {
    Tap::new(signins().0)
}

/// The table's rows as text, without the arrival order.
fn rows(tap: &Tap) -> BTreeSet<String> {
    tap.with(|route| {
        let table = route.table();
        let w = table.witness();
        let witness = Witness {
            binding: w.binding,
            store: w.store,
            view: w.view,
            frames: w.frames,
            source: w.source,
        };
        let all = recipe(|f| f.0.to_owned(), table)
            .materialize_rows(&witness)
            .unwrap();
        let cell = |row, col, name: &str| match all.get(row, col) {
            _ if !all.present(row, col) => format!("{name}=absent"),
            Datum::U32(key) if ["upn", "ip", "outcome"].contains(&name) => {
                format!("{name}={}", table.code_key(name, key).unwrap())
            }
            datum => format!("{name}={datum:?}"),
        };
        let out: BTreeSet<String> = (0..all.len())
            .map(|row| {
                let names = all.names().iter().enumerate();
                let cells: Vec<_> = names.map(|(c, n)| cell(row, c, n.as_ref())).collect();
                cells.join(" ")
            })
            .collect();
        assert_eq!(
            out.len(),
            all.len(),
            "the test's rows differ from each other"
        );
        out
    })
}

/// Sign-in `n`: every third has no address, every fourth failed.
struct Signin {
    id: String,
    upn: String,
    ip: Option<String>,
    failed: bool,
    interactive: bool,
    at: i64,
}

fn signin(n: i64) -> Signin {
    Signin {
        id: format!("signin-{n}"),
        upn: format!("user{}@lab.example", n % 7),
        ip: (n % 3 != 0).then(|| format!("192.0.2.{n}")),
        failed: n % 4 == 0,
        interactive: n % 2 == 0,
        at: 1_796_000_000 + n,
    }
}

/// The sign-ins as an `OpenTelemetry` exporter sends them, after Vector's own conversion.
fn otlp(range: std::ops::Range<i64>) -> Vec<LogEvent> {
    let record = |n| {
        let s = signin(n);
        let mut attributes = vec![
            ("event.id", Any::StringValue(s.id)),
            ("user.name", Any::StringValue(s.upn)),
            ("interactive", Any::BoolValue(s.interactive)),
            ("status", Any::IntValue(if s.failed { 50126 } else { 0 })),
            ("time", Any::IntValue(s.at)),
        ];
        if let Some(ip) = s.ip {
            attributes.push(("client.address", Any::StringValue(ip)));
        }
        LogRecord {
            attributes: attributes
                .into_iter()
                .map(|(key, value)| KeyValue {
                    key: key.into(),
                    value: Some(AnyValue { value: Some(value) }),
                })
                .collect(),
            ..LogRecord::default()
        }
    };
    let logs = ResourceLogs {
        scope_logs: vec![ScopeLogs {
            log_records: range.map(record).collect(),
            ..ScopeLogs::default()
        }],
        ..ResourceLogs::default()
    };
    logs.into_event_iter(LogNamespace::Legacy)
        .map(Event::into_log)
        .collect()
}

/// What a `remap` transform does before the sink.
fn remap(logs: Vec<LogEvent>) -> EventArray {
    let program = format!(
        r#"
        .lg = {{ "event_id": .attributes."event.id", "schema_rev": "{REV}" }}
        .upn = .attributes."user.name"
        .ip = .attributes."client.address"
        .code = .attributes.status
        .outcome = if .code == 0 {{ "success" }} else {{ "failure" }}
        .interactive = .attributes.interactive
        .at = .attributes.time
        "#
    );
    let program = vector_remap(&program, &signins().1);
    let program = vrl::compiler::compile(&program, &vector_vrl_functions::all())
        .expect("the program compiles")
        .program;
    let run = |log: LogEvent| {
        let mut target = TargetValue {
            value: log.value().clone(),
            metadata: Value::Object(ObjectMap::default()),
            secrets: Secrets::default(),
        };
        Runtime::default()
            .resolve(&mut target, &program, &TimeZone::default())
            .expect("the program runs");
        LogEvent::from(target.value)
    };
    EventArray::Logs(logs.into_iter().map(run).collect())
}

fn live(range: std::ops::Range<i64>) -> EventArray {
    remap(otlp(range))
}

fn appended(appended: usize, duplicates: usize) -> Landed {
    Landed {
        appended,
        duplicates,
        refused: vec![],
    }
}

/// The columns under the names `OpenObserve` stores them.
fn stored() -> Stored {
    Stored {
        event_id: "lg_event_id".into(),
        schema_rev: "lg_schema_rev".into(),
        fields: FIELDS.map(|(f, c)| (f.into(), c.into())).to_vec(),
        only: Some(("source_profile".into(), "entra_signin".into())),
    }
}

fn parquet(columns: Vec<(&str, ArrayRef)>) -> Bytes {
    let fields: Vec<_> = columns
        .iter()
        .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
        .collect();
    let arrays = columns.into_iter().map(|(_, array)| array).collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
    let mut file = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    file.into()
}

/// The sign-ins as a stored file, followed by one row of another kind.
fn columns(range: std::ops::Range<i64>) -> Vec<(&'static str, ArrayRef)> {
    let s: Vec<_> = range.map(signin).collect();
    let text = |f: &dyn Fn(&Signin) -> Option<String>| -> ArrayRef {
        Arc::new(s.iter().map(f).chain([None]).collect::<StringArray>())
    };
    let int = |f: &dyn Fn(&Signin) -> i64| -> ArrayRef {
        Arc::new(
            s.iter()
                .map(|s| Some(f(s)))
                .chain([None])
                .collect::<Int64Array>(),
        )
    };
    let kinds = s.iter().map(|_| "entra_signin").chain(["entra_audit"]);
    let outcome = |s: &Signin| Some(if s.failed { "failure" } else { "success" }.into());
    vec![
        (
            "source_profile",
            Arc::new(StringArray::from_iter_values(kinds)),
        ),
        ("lg_event_id", text(&|s| Some(s.id.clone()))),
        ("lg_schema_rev", text(&|_| Some(REV.into()))),
        ("actor_upn", text(&|s| Some(s.upn.clone()))),
        ("client_ip", text(&|s| s.ip.clone())),
        ("outcome", text(&outcome)),
        ("error_code", int(&|s| if s.failed { 50126 } else { 0 })),
        ("event_time_s", int(&|s| s.at)),
        (
            "is_interactive",
            Arc::new(
                s.iter()
                    .map(|s| Some(s.interactive))
                    .chain([None])
                    .collect::<BooleanArray>(),
            ),
        ),
        ("_timestamp", int(&|s| s.at * 1_000_000)),
    ]
}

#[test]
fn opentelemetry_events_become_rows() {
    let tap = tap();
    assert_eq!(tap.land(&mut live(0..12)), appended(12, 0));
    let rows = rows(&tap);
    assert_eq!(rows.len(), 12);
    let first = rows
        .iter()
        .find(|r| r.contains("user0@") && r.contains("50126"));
    let first = first.expect("sign-in 0 failed");
    assert!(
        first.contains("ip=absent") && first.contains("outcome=failure"),
        "{first}"
    );
}

#[test]
fn live_and_stored_rows_meet_in_either_order() {
    let reference = tap();
    reference.land(&mut live(0..60));
    let back = |tap: &Tap| tap.backread(parquet(columns(0..40)), &stored()).unwrap();

    let live_first = tap();
    assert_eq!(live_first.land(&mut live(20..60)), appended(40, 0));
    let read = back(&live_first);
    assert_eq!((read.appended, read.duplicates, read.skipped), (20, 20, 1));
    assert_eq!(rows(&live_first), rows(&reference));

    let stored_first = tap();
    assert_eq!(back(&stored_first).appended, 40);
    assert_eq!(stored_first.land(&mut live(20..60)), appended(20, 20));
    assert_eq!(rows(&stored_first), rows(&reference));

    // Reading the same file again changes nothing.
    let again = back(&stored_first);
    assert_eq!((again.appended, again.duplicates), (0, 40));
    assert_eq!(rows(&stored_first), rows(&reference));
}

/// 300 made-up sign-ins that Vector sent to `OpenObserve` and `OpenObserve` wrote as Parquet.
#[test]
fn a_file_written_by_openobserve_is_read() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/openobserve_signins.parquet");
    let read = |tap: &Tap| tap.backread(File::open(&path).unwrap(), &stored()).unwrap();
    let tap = tap();
    let first = Back {
        appended: 300,
        ..Back::default()
    };
    let second = Back {
        duplicates: 300,
        ..Back::default()
    };
    assert_eq!(read(&tap), first);
    assert_eq!(read(&tap), second);
    assert_eq!(tap.with(|route| route.table().len()), 300);
}

#[test]
fn a_bad_event_costs_only_itself() {
    let mut events = live(0..5);
    let EventArray::Logs(logs) = &mut events else {
        unreachable!()
    };
    logs[2].insert(event_path!("at"), 1.5);
    let mut receivers = Vec::new();
    for log in logs.iter_mut() {
        let (batch, receiver) = BatchNotifier::new_with_receiver();
        *log = std::mem::take(log).with_batch_notifier(&batch);
        receivers.push(receiver);
    }
    let tap = tap();
    let landed = tap.land(&mut events);
    assert_eq!((landed.appended, landed.duplicates), (4, 0));
    let field = "at".to_owned();
    assert_eq!(
        landed.refused,
        [(2, Refusal::NotScalar { event: 1, field })]
    );
    let statuses: Vec<_> = receivers
        .iter_mut()
        .map(|r| r.try_recv().unwrap())
        .collect();
    let (ok, bad) = (BatchStatus::Delivered, BatchStatus::Rejected);
    assert_eq!(statuses, [ok, ok, bad, ok, ok]);
}

#[tokio::test]
async fn the_sink_fills_the_table_the_host_reads() {
    let tap = tap();
    let sink = Box::new(LanceGraphSink::new(tap.clone()));
    let input = stream::iter([live(0..10), live(5..15)]).boxed();
    sink.run(input).await.unwrap();
    assert_eq!(rows(&tap).len(), 15);
}

#[test]
fn a_file_that_does_not_fit_is_refused() {
    let without = |name: &str| {
        let mut all = columns(0..3);
        all.retain(|(n, _)| *n != name);
        all
    };
    let tap = tap();
    let error = |columns| tap.backread(parquet(columns), &stored()).unwrap_err();

    assert!(
        matches!(error(without("lg_event_id")), BackError::Missing { column } if column == "lg_event_id")
    );
    assert!(matches!(
        error(without("source_profile")),
        BackError::Missing { .. }
    ));

    let mut float = without("error_code");
    float.push(("error_code", Arc::new(Float64Array::from(vec![0.5; 4]))));
    assert!(matches!(
        error(float),
        BackError::Kind {
            kind: DataType::Float64,
            ..
        }
    ));

    let mut no_id = without("lg_event_id");
    no_id.push((
        "lg_event_id",
        Arc::new(StringArray::from(vec![None::<&str>; 4])),
    ));
    assert!(matches!(error(no_id), BackError::NoEventId));

    let mut other = without("lg_schema_rev");
    other.push(("lg_schema_rev", Arc::new(StringArray::from(vec!["v2"; 4]))));
    let refusal = error(other);
    assert!(matches!(
        refusal,
        BackError::Refused {
            refusal: Refusal::SchemaRev { event: 1, .. }
        }
    ));

    let not_parquet = tap.backread(Bytes::from_static(b"not parquet"), &stored());
    assert!(matches!(not_parquet, Err(BackError::Parquet { .. })));
    assert_eq!(rows(&tap).len(), 0);

    // A field without a column is absent, not an error.
    let read = tap
        .backread(parquet(without("client_ip")), &stored())
        .unwrap();
    assert_eq!(read.appended, 3);
    assert!(rows(&tap).iter().all(|row| row.contains("ip=absent")));
}
