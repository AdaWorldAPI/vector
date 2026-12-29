//! The `lance_graph` sink: events into a lance-graph table in the same process.
//!
//! The table comes from the program that runs Vector as a library, as a [`Tap`] in its
//! `ExtraContext`. The `vector` binary on its own has none, so the sink refuses to start there.

mod config;

pub use config::LanceGraphConfig;
pub use lance_graph_sink::Tap;

#[cfg(test)]
mod tests;
