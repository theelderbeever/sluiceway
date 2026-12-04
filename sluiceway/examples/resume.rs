//! Resume a pipeline from a durable checkpoint.
//!
//! The source loads its last committed checkpoint when it is constructed and saves each committed
//! checkpoint through a `CheckpointStore`. Run the example more than once: each run continues after
//! the last committed position until the end is reached. Delete the printed checkpoint file to
//! start over.
//!
//! ```sh
//! cargo run -p sluiceway --example resume --features io
//! ```

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::print_stdout)]

use std::{convert::Infallible, time::Duration};

use futures_core::Stream;
use futures_util::stream;
use serde::{Deserialize, Serialize};
use sluiceway::{
    Batch, BatchPolicy, Checkpoint, CheckpointStore, Pipeline, Record, Sink, Source,
    io::FileCheckpoint,
};

/// The last position delivered by every sink. Serde makes it storable by any adapter.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct Cursor(u64);

impl Checkpoint<u64> for Cursor {
    fn start_epoch(position: &u64) -> Self {
        Self(*position)
    }

    fn include_position(&mut self, position: &u64) {
        self.0 = *position;
    }
}

/// Records emitted per run, so repeated runs visibly resume.
const PER_RUN: usize = 4;

/// Emits up to [`PER_RUN`] numbers from `start..end`, where `start` comes from the stored
/// checkpoint.
struct Numbers<S> {
    start: u64,
    end: u64,
    store: S,
}

impl<S: CheckpointStore<Cursor>> Numbers<S> {
    /// Resume after the last committed position, or start from zero.
    async fn resume(store: S, end: u64) -> Result<Self, S::Error> {
        let start = match store.load().await? {
            Some(Cursor(position)) => position + 1,
            None => 0,
        };
        Ok(Self { start, end, store })
    }
}

impl<S: CheckpointStore<Cursor>> Source for Numbers<S> {
    type Payload = u64;
    type Position = u64;
    type Checkpoint = Cursor;
    type Error = S::Error;

    fn stream(
        &self,
    ) -> impl Stream<Item = Result<Record<Self::Payload, Self::Position>, Self::Error>> + Send + '_
    {
        stream::iter(
            (self.start..self.end)
                .take(PER_RUN)
                .map(|number| Ok(Record::new(number, number))),
        )
    }

    /// Persist progress only after the pipeline reports it as delivered.
    async fn commit(&self, checkpoint: Self::Checkpoint) -> Result<(), Self::Error> {
        self.store.save(&checkpoint).await?;
        println!("committed through source position {}", checkpoint.0);
        Ok(())
    }
}

struct PrintBatch;

impl Sink<Batch<u64, u64>> for PrintBatch {
    type Error = Infallible;

    async fn deliver(&self, batch: Batch<u64, u64>) -> Result<(), Self::Error> {
        for record in batch {
            println!("position {}: {}", record.position(), record.payload);
        }
        Ok(())
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::temp_dir().join("sluiceway-examples/resume.json");
    println!("checkpoint file: {}", path.display());

    let source = Numbers::resume(FileCheckpoint::new(&path)?, 10).await?;
    if source.start >= source.end {
        println!("nothing left to process; delete the checkpoint file to start over");
        return Ok(());
    }

    Pipeline::source(source)
        .transform(|_position: &u64, number| async move { Ok::<_, Infallible>(number * number) })
        .sink(PrintBatch)
        .batched(BatchPolicy::try_new(2, Duration::from_secs(1))?)
        .run()
        .await?;

    Ok(())
}
