use arrow::{
    array::{Array, ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch, StringArray},
    compute::cast,
    datatypes::{DataType, Int64Type},
    error::ArrowError,
};
use lance_graph_vector::{Ack, Cell, Event, Refusal, VectorRoute};
use parquet::{
    arrow::{ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder},
    errors::ParquetError,
    file::reader::ChunkReader,
};
use snafu::{ResultExt, Snafu};

use crate::Tap;

/// Rows handed to lance-graph at a time. The table is free for the live path in between.
const BATCH: usize = 1024;

/// How the table's fields are named in a stored file.
///
/// `OpenObserve` flattens names, so `.lg.event_id` is stored as `lg_event_id`.
#[derive(Clone, Debug)]
pub struct Stored {
    /// The column with the event id.
    pub event_id: String,
    /// The column with the schema revision.
    pub schema_rev: String,
    /// Each field of the table and the column it is stored in.
    pub fields: Vec<(String, String)>,
    /// Read only the rows whose column (first) holds this text (second), for a stream that carries
    /// more than one kind of event.
    pub only: Option<(String, String)>,
}

/// What became of the rows of one file.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Back {
    /// Rows that were new to the table.
    pub appended: usize,
    /// Rows the table already held, from the live path or from another file.
    pub duplicates: usize,
    /// Rows left out by [`Stored::only`].
    pub skipped: usize,
}

/// Why a file was not read to its end. Batches read before that stay in the table; reading the file
/// again does not repeat them.
#[derive(Debug, Snafu)]
pub enum BackError {
    /// The file is not a readable Parquet file.
    #[snafu(display("cannot read the Parquet file: {source}"))]
    Parquet {
        /// The reader's error.
        source: ParquetError,
    },
    /// A batch could not be decoded.
    #[snafu(display("cannot decode a batch: {source}"))]
    Decode {
        /// The decoder's error.
        source: ArrowError,
    },
    /// The file has no such column, and the column cannot be absent.
    #[snafu(display("the file has no column {column}"))]
    Missing {
        /// The column's name.
        column: String,
    },
    /// The column holds something a table does not take, a float for example.
    #[snafu(display("column {column} holds {kind}, which a table does not take"))]
    Kind {
        /// The column's name.
        column: String,
        /// The type it is stored as.
        kind: DataType,
    },
    /// A row without an event id.
    #[snafu(display("a row has no event id"))]
    NoEventId,
    /// lance-graph refused a batch. Nothing of that batch was appended.
    #[snafu(display("lance-graph refused a batch: {refusal:?}"))]
    Refused {
        /// The reason; its event number counts within the batch.
        refusal: Refusal,
    },
}

/// Result of [`Tap::backread`].
pub type Backread = Result<Back, BackError>;

impl Tap {
    /// Reads the rows of one stored Parquet file into the table.
    ///
    /// Rows the table already holds are counted, not appended. A field the file has no column for is
    /// absent on its rows. The call blocks; inside an async program, run it on a blocking thread.
    ///
    /// # Errors
    ///
    /// See [`BackError`].
    pub fn backread<R: ChunkReader + 'static>(&self, file: R, stored: &Stored) -> Backread {
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).context(ParquetSnafu)?;
        let names = [&stored.event_id, &stored.schema_rev]
            .into_iter()
            .chain(stored.fields.iter().map(|(_, column)| column))
            .chain(stored.only.iter().map(|(column, _)| column))
            .map(String::as_str);
        let wanted = ProjectionMask::columns(builder.parquet_schema(), names);
        let batches = builder
            .with_projection(wanted)
            .with_batch_size(BATCH)
            .build()
            .context(ParquetSnafu)?;
        let mut back = Back::default();
        for batch in batches {
            let batch = Batch::new(&batch.context(DecodeSnafu)?, stored)?;
            let read = self.with(|route| batch.land(route))?;
            back.appended += read.appended;
            back.duplicates += read.duplicates;
            back.skipped += read.skipped;
        }
        Ok(back)
    }
}

enum Column {
    Text(StringArray),
    Int(Int64Array),
    Bool(BooleanArray),
    Absent,
}

impl Column {
    fn new(name: &str, array: &ArrayRef) -> Result<Self, BackError> {
        use DataType as D;
        let to = |kind: &DataType| cast(array, kind).context(DecodeSnafu);
        Ok(match array.data_type() {
            D::Utf8 | D::LargeUtf8 | D::Utf8View => Self::Text(to(&D::Utf8)?.as_string().clone()),
            D::Int8 | D::Int16 | D::Int32 | D::Int64 | D::UInt8 | D::UInt16 | D::UInt32 => {
                Self::Int(to(&D::Int64)?.as_primitive::<Int64Type>().clone())
            }
            D::Boolean => Self::Bool(array.as_boolean().clone()),
            D::Null => Self::Absent,
            kind => {
                return Err(BackError::Kind {
                    column: name.to_owned(),
                    kind: kind.clone(),
                });
            }
        })
    }

    fn cell(&self, row: usize) -> Cell<'_> {
        match self {
            Self::Text(a) if a.is_valid(row) => Cell::Text(a.value(row)),
            Self::Int(a) if a.is_valid(row) => Cell::Int(a.value(row)),
            Self::Bool(a) if a.is_valid(row) => Cell::Bool(a.value(row)),
            _ => Cell::Absent,
        }
    }

    fn text(&self, row: usize) -> Option<&str> {
        match self.cell(row) {
            Cell::Text(text) => Some(text),
            _ => None,
        }
    }
}

struct Batch<'a> {
    rows: usize,
    event_id: Column,
    schema_rev: Column,
    fields: Vec<(&'a str, Column)>,
    only: Option<(Column, &'a str)>,
}

impl<'a> Batch<'a> {
    fn new(batch: &RecordBatch, stored: &'a Stored) -> Result<Self, BackError> {
        let need = |name: &str| match batch.column_by_name(name) {
            Some(array) => Column::new(name, array),
            None => MissingSnafu { column: name }.fail(),
        };
        let mut fields = Vec::with_capacity(stored.fields.len());
        for (field, name) in &stored.fields {
            if let Some(array) = batch.column_by_name(name) {
                fields.push((field.as_str(), Column::new(name, array)?));
            }
        }
        Ok(Self {
            rows: batch.num_rows(),
            event_id: need(&stored.event_id)?,
            schema_rev: need(&stored.schema_rev)?,
            fields,
            only: match &stored.only {
                Some((name, text)) => Some((need(name)?, text)),
                None => None,
            },
        })
    }

    fn land(&self, route: &mut VectorRoute) -> Backread {
        let mut events = Vec::with_capacity(self.rows);
        for row in 0..self.rows {
            if let Some((column, text)) = &self.only
                && column.text(row) != Some(*text)
            {
                continue;
            }
            events.push(Event {
                event_id: self.event_id.text(row).ok_or(BackError::NoEventId)?,
                schema_rev: self.schema_rev.text(row),
                fields: self.fields.iter().map(|(f, c)| (*f, c.cell(row))).collect(),
            });
        }
        match route.receive_events(&events) {
            Ack::Committed {
                appended,
                duplicates,
            } => Ok(Back {
                appended,
                duplicates,
                skipped: self.rows - events.len(),
            }),
            Ack::Refused(refusal) => Err(BackError::Refused { refusal }),
        }
    }
}
