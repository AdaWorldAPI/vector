use async_trait::async_trait;
use futures::{StreamExt, stream::BoxStream};
use lance_graph_vector::{Ack, Refusal, VectorRoute};
use vector_common::internal_event::{
    ByteSize, BytesSent, ComponentEventsDropped, CountByteSize, EventsSent,
    InternalEventHandle as _, Output, Protocol, UNINTENTIONAL, emit, register,
};
use vector_core::{
    EstimatedJsonEncodedSizeOf,
    event::{EventArray, EventStatus, Finalizable, LogEvent},
    sink::StreamSink,
};

use crate::Tap;

/// What became of one array of events.
#[derive(Debug, Default, PartialEq)]
pub struct Landed {
    /// Events that became rows.
    pub appended: usize,
    /// Events the table already held.
    pub duplicates: usize,
    /// Events lance-graph refused, by their position in the array, and why.
    pub refused: Vec<(usize, Refusal)>,
}

impl Tap {
    /// Hands `events` to lance-graph and marks each one delivered or rejected.
    ///
    /// The array goes over in one batch. If lance-graph refuses it, its events go over one by one, so
    /// that a bad event costs only itself.
    pub fn land(&self, events: &mut EventArray) -> Landed {
        let landed = match events {
            EventArray::Logs(logs) => self.with(|route| land_logs(route, logs)),
            // The sink's input is logs only.
            EventArray::Metrics(_) | EventArray::Traces(_) => return Landed::default(),
        };
        let EventArray::Logs(logs) = events else {
            return landed;
        };
        let mut refused = landed.refused.iter().map(|(at, _)| *at).peekable();
        for (at, log) in logs.iter_mut().enumerate() {
            let status = if refused.next_if_eq(&at).is_some() {
                EventStatus::Rejected
            } else {
                EventStatus::Delivered
            };
            log.take_finalizers().update_status(status);
        }
        landed
    }
}

fn land_logs(route: &mut VectorRoute, logs: &[LogEvent]) -> Landed {
    let values: Vec<_> = logs.iter().map(LogEvent::value).collect();
    let mut landed = Landed::default();
    if let Ack::Committed {
        appended,
        duplicates,
    } = route.receive_values(&values)
    {
        landed.appended = appended;
        landed.duplicates = duplicates;
        return landed;
    }
    for (at, value) in values.into_iter().enumerate() {
        match route.receive_values(&[value]) {
            Ack::Committed {
                appended,
                duplicates,
            } => {
                landed.appended += appended;
                landed.duplicates += duplicates;
            }
            Ack::Refused(why) => landed.refused.push((at, why)),
        }
    }
    landed
}

/// The refusal in words, without anything from the event itself.
const fn reason(why: &Refusal) -> &'static str {
    match why {
        Refusal::NotAnObject { .. } => "lance-graph: the event is not an object.",
        Refusal::MissingEventId { .. } => "lance-graph: the event has no .lg.event_id.",
        Refusal::SchemaRev { .. } => "lance-graph: the event has another schema revision.",
        Refusal::UnknownField { .. } => {
            "lance-graph: the event has a field the table does not have."
        }
        Refusal::NotScalar { .. } => "lance-graph: a field is nested, a float or not UTF-8.",
        Refusal::Intake(_) => "lance-graph: a value does not fit its column.",
    }
}

/// The live path as a Vector sink.
pub struct LanceGraphSink {
    tap: Tap,
}

impl LanceGraphSink {
    /// A sink that lands every event in `tap`.
    #[must_use]
    pub fn new(tap: Tap) -> Self {
        Self { tap }
    }
}

#[async_trait]
impl StreamSink<EventArray> for LanceGraphSink {
    async fn run(self: Box<Self>, mut input: BoxStream<'_, EventArray>) -> Result<(), ()> {
        let events_sent = register(EventsSent::from(Output(None)));
        let bytes_sent = register(BytesSent::from(Protocol("memory".into())));
        while let Some(mut events) = input.next().await {
            let landed = self.tap.land(&mut events);
            let mut size = events.estimated_json_encoded_size_of();
            if let EventArray::Logs(logs) = &events {
                for (at, why) in &landed.refused {
                    size = size - logs[*at].estimated_json_encoded_size_of();
                    emit(ComponentEventsDropped::<UNINTENTIONAL> {
                        count: 1,
                        reason: reason(why),
                    });
                }
            }
            events_sent.emit(CountByteSize(landed.appended + landed.duplicates, size));
            bytes_sent.emit(ByteSize(size.get()));
        }
        Ok(())
    }
}
