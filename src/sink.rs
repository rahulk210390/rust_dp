//! Stage 4: output. `Sink` is the extension point: implement it for Kafka,
//! ClickHouse, Postgres (COPY), S3/Parquet, etc. Batches arrive already
//! grouped, so sinks can use bulk writes.

use crate::model::WindowResult;
use anyhow::Result;
use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use std::thread::JoinHandle;
use tracing::error;

pub trait Sink: Send + 'static {
    fn write_batch(&mut self, batch: &[WindowResult]) -> Result<()>;
    fn flush(&mut self) -> Result<()>;
}

/// Newline-delimited JSON to a file (append) or stdout (`-`).
pub struct JsonlSink {
    w: BufWriter<Box<dyn Write + Send>>,
}

impl JsonlSink {
    pub fn open(path: &str) -> Result<Self> {
        let inner: Box<dyn Write + Send> = if path == "-" {
            Box::new(std::io::stdout())
        } else {
            Box::new(OpenOptions::new().create(true).append(true).open(path)?)
        };
        Ok(Self {
            w: BufWriter::with_capacity(1 << 20, inner),
        })
    }
}

impl Sink for JsonlSink {
    fn write_batch(&mut self, batch: &[WindowResult]) -> Result<()> {
        for r in batch {
            serde_json::to_writer(&mut self.w, r)?;
            self.w.write_all(b"\n")?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        Ok(self.w.flush()?)
    }
}

/// Runs the sink on its own thread so slow output never blocks aggregation
/// directly; the bounded channel in front of it provides backpressure.
pub fn spawn(mut sink: impl Sink, rx: flume::Receiver<Vec<WindowResult>>) -> JoinHandle<()> {
    std::thread::Builder::new()
        .name("sink".into())
        .spawn(move || {
            while let Ok(batch) = rx.recv() {
                if let Err(e) = sink.write_batch(&batch) {
                    error!(error = %e, "sink write failed");
                }
                // Flush once the queue is drained: low latency when idle,
                // large buffered writes when busy.
                if rx.is_empty()
                    && let Err(e) = sink.flush()
                {
                    error!(error = %e, "sink flush failed");
                }
            }
            let _ = sink.flush();
        })
        .expect("spawn sink thread")
}
