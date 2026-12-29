# lance-graph-sink

Vector's side of the in-process link to [lance-graph](https://github.com/AdaWorldAPI/lance-graph). Vector sits between its OpenTelemetry source and OpenObserve; this crate lets lance-graph read the same events.

| Path | Call | What it reads |
|---|---|---|
| Live | `Tap::land`, or the `lance_graph` sink | Vector's events, in memory. Nothing is serialized. |
| Back | `Tap::backread` | Parquet files OpenObserve has already written |

Both fill one lance-graph table. An event is known by its `.lg.event_id`, so one that arrives on both paths is one row, whichever comes first.

## Use

The table belongs to lance-graph, so the program that runs Vector as a library builds it and passes it in:

```rust,ignore
let tap = Tap::new(route); // a lance_graph_vector::VectorRoute
let context = ExtraContext::single_value(tap.clone());
// Start Vector with `context`; read through `tap.with(|route| route.table())`.
```

```yaml
transforms:
  silver:
    type: remap
    inputs: [otel.logs]
    file: silver.vrl # flat fields, .lg.event_id and .lg.schema_rev
sinks:
  lance_graph:
    type: lance_graph
    inputs: [silver]
  openobserve:
    type: http
    inputs: [silver]
    # ...
```

Build Vector with the feature `sinks-lance_graph`. It is off by default. The `vector` binary alone has no table to offer, so there the sink refuses to start.

## Limits

- The table and its event ids are in memory. After a restart, read OpenObserve's files back first.
- OpenObserve writes Parquet with a delay (`ZO_MAX_FILE_RETENTION_TIME`, 600 seconds by default). `Tap::backread` does not see newer rows, and it does not look for files: the caller opens them.
- A field must be text, a whole number or a boolean. A nested value or a float is refused, with its event.
- Logs only.

## Licences

This crate is MPL-2.0 like Vector, and lance-graph is Apache-2.0. OpenObserve is AGPL-3.0: nothing of it is linked or copied here. Its Parquet files are read with the Apache Arrow crates.

`tests/data/openobserve_signins.parquet` holds 300 made-up sign-ins that OpenObserve stored in a local test.
