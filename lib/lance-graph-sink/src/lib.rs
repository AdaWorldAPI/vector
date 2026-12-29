//! Vector's side of the in-process link to lance-graph.
//!
//! A [`Tap`] holds one lance-graph table (a [`VectorRoute`]). Two paths fill it, and a reader in the
//! same process asks it:
//!
//! - live: [`Tap::land`] hands over the events a sink receives. lance-graph reads each
//!   `LogEvent::value()` where Vector holds it. Nothing is serialized.
//! - back: [`Tap::backread`] reads rows that `OpenObserve` has already stored, from its Parquet files.
//!
//! Both identify an event by its id, so an event that arrives on both paths is one row, whichever
//! comes first. The table and its schema belong to lance-graph: the host program builds the route and
//! passes the tap to Vector, see [`Tap::new`].
//!
//! No `OpenObserve` code is used here. Its Parquet files are read with the Apache Arrow crates.

#![deny(missing_docs)]

mod back;
mod live;

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

pub use back::{Back, BackError, Backread, Stored};
pub use lance_graph_vector::{Ack, Refusal, VectorRoute};
pub use live::{LanceGraphSink, Landed};

/// One lance-graph table, shared by the live path, the backread and its readers.
///
/// Clones share the table.
#[derive(Clone)]
pub struct Tap(Arc<Mutex<VectorRoute>>);

impl Tap {
    /// Shares `route`. The host puts the tap into Vector's `ExtraContext`, where the `lance_graph`
    /// sink finds it, and keeps a clone for reading.
    #[must_use]
    pub fn new(route: VectorRoute) -> Self {
        Self(Arc::new(Mutex::new(route)))
    }

    /// Runs `f` on the table. The live path waits meanwhile.
    pub fn with<T>(&self, f: impl FnOnce(&mut VectorRoute) -> T) -> T {
        f(&mut self.lock())
    }

    fn lock(&self) -> MutexGuard<'_, VectorRoute> {
        // A batch is appended whole or not at all, so a panic elsewhere leaves no half batch behind.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
