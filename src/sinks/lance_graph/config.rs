use futures::{FutureExt, future};
use lance_graph_sink::{LanceGraphSink, Tap};
use vector_lib::configurable::configurable_component;

use crate::{
    config::{
        AcknowledgementsConfig, GenerateConfig, Input, SinkConfig, SinkContext, ValidatedSink,
    },
    sinks::{Healthcheck, VectorSink},
};

/// Configuration for the `lance_graph` sink.
#[configurable_component(sink(
    "lance_graph",
    "Hand log events to a lance-graph table in the same process."
))]
#[derive(Clone, Debug, Default)]
#[serde(deny_unknown_fields, default)]
pub struct LanceGraphConfig {
    #[serde(
        default,
        deserialize_with = "crate::serde::bool_or_struct",
        skip_serializing_if = "crate::serde::is_default"
    )]
    pub acknowledgements: AcknowledgementsConfig,
}

#[async_trait::async_trait]
#[typetag::serde(name = "lance_graph")]
impl SinkConfig for LanceGraphConfig {
    fn input(&self) -> Input {
        Input::log()
    }

    fn acknowledgements(&self) -> &AcknowledgementsConfig {
        &self.acknowledgements
    }
}

#[async_trait::async_trait]
impl ValidatedSink for LanceGraphConfig {
    type Validated = ();

    fn validate(&self) -> crate::Result<()> {
        Ok(())
    }

    async fn build(
        &self,
        _validated: &(),
        cx: SinkContext,
    ) -> crate::Result<(VectorSink, Healthcheck)> {
        let tap = cx.extra_context.get::<Tap>().ok_or(
            "no lance-graph table: the program that runs Vector must put a `Tap` into its `ExtraContext`",
        )?;
        let sink = LanceGraphSink::new(tap.clone());
        Ok((VectorSink::from_streamsink(sink), future::ok(()).boxed()))
    }
}

impl GenerateConfig for LanceGraphConfig {
    fn generate_config() -> serde_json::Value {
        serde_json::to_value(Self::default()).unwrap()
    }
}
