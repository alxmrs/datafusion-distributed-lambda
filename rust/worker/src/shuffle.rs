//! A shuffle's rows, on their way between two stages. Each task of the first
//! stage, a producer, splits its rows by hash into partitions, and each task
//! of the second, a consumer, reads its own partitions from every producer.
//!
//! A producer writes one blob: its partitions, each an Arrow IPC stream, one
//! after another. A consumer's partitions are consecutive, so it reads them
//! from a producer's blob as one range of bytes. A small blob is returned in
//! the task's output and passed on by the client. A larger one goes to an
//! object store, such as S3, and only its URL and its partitions' lengths go
//! through the client.
//!
//! In a consumer, DFD's `NetworkShuffleExec` reads its producers through a
//! [`WorkerChannel`], DFD's interface to its workers. [`ShuffleChannel`]
//! implements it over the blobs, so DFD decides which partitions are read,
//! and merges them in order if they're sorted.

use crate::external;
use arrow::ipc::CompressionType;
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow_select::dictionary::garbage_collect_any_dictionary;
use async_trait::async_trait;
use base64::prelude::*;
use bytes::Bytes;
use datafusion::arrow::array::{ArrayRef, AsArray, RecordBatch, RecordBatchOptions};
use datafusion::common::runtime::JoinSet;
use datafusion::common::{
    DataFusionError, Result, internal_datafusion_err, internal_err, plan_err,
};
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use datafusion_distributed::{
    ChannelResolver, CoordinatorToWorkerMsg, ExecuteTaskRequest, GetWorkerInfoRequest,
    GetWorkerInfoResponse, SetPlanRequest, WorkerChannel, WorkerToCoordinatorMsg,
};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use http::HeaderMap;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::Cursor;
use std::ops::Range;
use std::sync::Arc;
use tokio::sync::{OnceCell, Semaphore};
use url::Url;
use uuid::Uuid;

/// The blobs a task reads at once. A Lambda's S3 throughput stops growing at
/// about 16 parallel reads (Starling, section 3.3: arxiv.org/abs/1911.11727).
const MAX_READS: usize = 16;

/// How a producer's rows are to reach its consumers.
#[derive(Clone, Deserialize, Serialize)]
pub struct ShuffleWrite {
    /// The start of the URL a blob is written to, or `None` to return every
    /// blob in its task's output.
    pub location: Option<String>,
    /// The largest blob returned in its task's output, rather than written
    /// to `location`.
    pub inline_bytes: usize,
    /// `lz4`, `zstd` or `none`, as DFD's `distributed.compression`.
    pub compression: String,
}

/// A producer's blob.
#[derive(Clone, Deserialize, Serialize)]
pub struct Shuffled {
    /// Each partition's bytes, in order. An empty partition has none.
    lengths: Vec<usize>,
    data: Data,
}

#[derive(Clone, Deserialize, Serialize)]
enum Data {
    /// The bytes themselves, in base64.
    Inline(String),
    /// The URL of the object holding them.
    Object(String),
}

/// One consumer's share of a producer's blob.
#[derive(Clone, Deserialize, Serialize)]
pub struct ShuffleSlice {
    /// The first of its partitions, as the producer numbers them.
    first: usize,
    /// Each of its partitions' bytes.
    lengths: Vec<usize>,
    /// Where they start in `data`.
    start: usize,
    data: Data,
}

impl Shuffled {
    /// The object holding the blob, if it isn't inline.
    pub fn object(&self) -> Option<&str> {
        match &self.data {
            Data::Inline(_) => None,
            Data::Object(url) => Some(url),
        }
    }

    /// The share of a consumer that reads `partitions`, holding no other
    /// consumer's rows.
    pub fn slice(&self, partitions: Range<usize>) -> Result<ShuffleSlice> {
        let Some(lengths) = self.lengths.get(partitions.clone()) else {
            return internal_err!("partitions {partitions:?} of {}", self.lengths.len());
        };
        let start: usize = self.lengths[..partitions.start].iter().sum();
        let len: usize = lengths.iter().sum();
        let (start, data) = match &self.data {
            Data::Object(url) => (start, Data::Object(url.clone())),
            Data::Inline(blob) => {
                let blob = BASE64_STANDARD.decode(blob).map_err(external)?;
                let share = blob.get(start..start + len).ok_or_else(|| {
                    internal_datafusion_err!("a blob shorter than its partitions")
                })?;
                (0, Data::Inline(BASE64_STANDARD.encode(share)))
            }
        };
        Ok(ShuffleSlice {
            first: partitions.start,
            lengths: lengths.to_vec(),
            start,
            data,
        })
    }
}

impl ShuffleSlice {
    /// Each partition's rows. The bytes are read once, when a partition is
    /// first polled, holding one of `reads`' permits meanwhile.
    pub fn streams(
        self,
        runtime: &Arc<RuntimeEnv>,
        reads: &Arc<Semaphore>,
    ) -> Vec<BoxStream<'static, Result<RecordBatch>>> {
        let mut end = 0;
        let ranges: Vec<_> = self
            .lengths
            .iter()
            .map(|len| {
                end += len;
                end - len..end
            })
            .collect();
        let slice = Arc::new(self);
        let bytes = Arc::new(OnceCell::new());
        ranges
            .into_iter()
            .map(|range| {
                if range.is_empty() {
                    return stream::empty().boxed();
                }
                let (slice, bytes) = (Arc::clone(&slice), Arc::clone(&bytes));
                let (runtime, reads) = (Arc::clone(runtime), Arc::clone(reads));
                stream::once(async move {
                    let bytes: &Bytes = bytes
                        .get_or_try_init(|| slice.read(&runtime, &reads))
                        .await?;
                    let batches = StreamReader::try_new(Cursor::new(bytes.slice(range)), None)?;
                    Ok::<_, DataFusionError>(stream::iter(batches.map(|batch| Ok(batch?))))
                })
                .try_flatten()
                .boxed()
            })
            .collect()
    }

    async fn read(&self, runtime: &RuntimeEnv, reads: &Semaphore) -> Result<Bytes> {
        let len: usize = self.lengths.iter().sum();
        let bytes = match &self.data {
            Data::Inline(share) => BASE64_STANDARD.decode(share).map_err(external)?.into(),
            Data::Object(url) => {
                let _permit = reads.acquire().await.map_err(external)?;
                let (store, path) = locate(runtime, url)?;
                let (start, end) = (self.start as u64, (self.start + len) as u64);
                store.get_range(&path, start..end).await?
            }
        };
        if bytes.len() != len {
            return internal_err!("{} of {len} bytes of a shuffle", bytes.len());
        }
        Ok(bytes)
    }
}

/// Reads for a task, or for the client.
pub fn reads() -> Arc<Semaphore> {
    Arc::new(Semaphore::new(MAX_READS))
}

/// Deletes the objects at `urls`.
pub async fn delete(runtime: &RuntimeEnv, urls: Vec<String>) -> Result<()> {
    let Some(url) = urls.first() else {
        return Ok(());
    };
    let (store, _) = locate(runtime, url)?;
    let paths: Vec<_> = urls
        .iter()
        .map(|url| Ok(locate(runtime, url)?.1))
        .collect::<Result<_>>()?;
    store
        .delete_stream(stream::iter(paths.into_iter().map(Ok)).boxed())
        .try_for_each(|_| async { Ok(()) })
        .await?;
    Ok(())
}

fn locate(runtime: &RuntimeEnv, url: &str) -> Result<(Arc<dyn ObjectStore>, Path)> {
    let url = Url::parse(url).map_err(external)?;
    let store = runtime.object_store_registry.get_store(&url)?;
    let path = Path::from_url_path(url.path()).map_err(external)?;
    Ok((store, path))
}

/// Runs `plan`, a producer's, and puts its blob where `to` says.
pub(crate) async fn write(
    plan: &Arc<dyn ExecutionPlan>,
    ctx: Arc<TaskContext>,
    to: &ShuffleWrite,
) -> Result<Shuffled> {
    let compression = match to.compression.as_str() {
        "lz4" => Some(CompressionType::LZ4_FRAME),
        "zstd" => Some(CompressionType::ZSTD),
        "none" => None,
        other => return plan_err!("distributed.compression is {other}, not lz4, zstd or none"),
    };
    let options = IpcWriteOptions::default().try_with_compression(compression)?;
    let count = plan.output_partitioning().partition_count();
    // All at once, as a repartition buffers whichever aren't being read.
    let mut running: JoinSet<Result<(usize, Bytes)>> = JoinSet::new();
    for partition in 0..count {
        let rows = plan.execute(partition, Arc::clone(&ctx))?;
        let options = options.clone();
        running.spawn(async move { Ok((partition, encode(rows, options).await?)) });
    }
    let mut partitions = vec![Bytes::new(); count];
    while let Some(done) = running.join_next().await {
        let (partition, bytes) = done.map_err(external)??;
        partitions[partition] = bytes;
    }
    let lengths: Vec<_> = partitions.iter().map(Bytes::len).collect();
    let data = match &to.location {
        Some(location) if lengths.iter().sum::<usize>() > to.inline_bytes => {
            // Another attempt at this task may order its rows, so its bytes,
            // differently. Under a name of its own, it can't replace the
            // object that these lengths describe.
            let url = format!("{location}-{}.arrow", Uuid::new_v4());
            let (store, path) = locate(&ctx.runtime_env(), &url)?;
            store.put(&path, partitions.into_iter().collect()).await?;
            Data::Object(url)
        }
        _ => Data::Inline(BASE64_STANDARD.encode(partitions.concat())),
    };
    Ok(Shuffled { lengths, data })
}

/// `rows` as an Arrow IPC stream, or nothing if there are none.
async fn encode(mut rows: SendableRecordBatchStream, options: IpcWriteOptions) -> Result<Bytes> {
    let mut writer = None;
    while let Some(batch) = rows.try_next().await? {
        if batch.num_rows() == 0 {
            continue;
        }
        let batch = compact(batch)?;
        let writer = match &mut writer {
            Some(writer) => writer,
            None => writer.insert(StreamWriter::try_new_with_options(
                Vec::new(),
                &batch.schema(),
                options.clone(),
            )?),
        };
        writer.write(&batch)?;
    }
    match writer {
        Some(mut writer) => {
            writer.finish()?;
            Ok(writer.into_inner()?.into())
        }
        None => Ok(Bytes::new()),
    }
}

/// `batch` without the values no row refers to. Views and dictionaries keep
/// all the values of the batch their rows were taken from, and IPC would
/// write them all, in every partition. DFD's workers do the same.
fn compact(batch: RecordBatch) -> Result<RecordBatch> {
    let (schema, columns, rows) = batch.into_parts();
    let columns = columns
        .into_iter()
        .map(|column| -> Result<ArrayRef> {
            Ok(if let Some(dictionary) = column.as_any_dictionary_opt() {
                garbage_collect_any_dictionary(dictionary)?
            } else if let Some(view) = column.as_string_view_opt() {
                Arc::new(view.gc())
            } else if let Some(view) = column.as_binary_view_opt() {
                Arc::new(view.gc())
            } else {
                column
            })
        })
        .collect::<Result<_>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(
        schema, columns, &options,
    )?)
}

/// A task's channel to the producers it reads, over their blobs. It only
/// reads: no worker is behind it.
#[derive(Clone)]
pub(crate) struct ShuffleChannel {
    /// Each stage's slices for this task, by producer.
    stages: Arc<HashMap<usize, Vec<ShuffleSlice>>>,
    reads: Arc<Semaphore>,
}

impl ShuffleChannel {
    pub(crate) fn new(stages: HashMap<usize, Vec<ShuffleSlice>>) -> Self {
        Self {
            stages: Arc::new(stages),
            reads: reads(),
        }
    }
}

#[async_trait]
impl ChannelResolver for ShuffleChannel {
    async fn get_worker_client_for_url(&self, _: &Url) -> Result<Box<dyn WorkerChannel>> {
        Ok(Box::new(self.clone()))
    }
}

#[async_trait]
impl WorkerChannel for ShuffleChannel {
    async fn coordinator_channel(
        &mut self,
        _: HeaderMap,
        _: SetPlanRequest,
        _: BoxStream<'static, CoordinatorToWorkerMsg>,
        _: ExecutionPlanMetricsSet,
        _: &Arc<TaskContext>,
    ) -> Result<BoxStream<'static, Result<WorkerToCoordinatorMsg>>> {
        internal_err!("a plan sent from a task")
    }

    async fn execute_task(
        &mut self,
        _: HeaderMap,
        request: ExecuteTaskRequest,
        _: ExecutionPlanMetricsSet,
        ctx: &Arc<TaskContext>,
    ) -> Result<Vec<BoxStream<'static, Result<RecordBatch>>>> {
        let key = request.task_key;
        let wanted = request.target_partition_start..request.target_partition_end;
        let slice = self
            .stages
            .get(&key.stage_id)
            .and_then(|producers| producers.get(key.task_number));
        match slice {
            // The client chose the slice. DFD choosing otherwise would read
            // other partitions' rows as these.
            Some(slice) if (slice.first..slice.first + slice.lengths.len()) == wanted => {
                Ok(slice.clone().streams(&ctx.runtime_env(), &self.reads))
            }
            _ => internal_err!(
                "partitions {wanted:?} of task {} of stage {}, which this task wasn't given",
                key.task_number,
                key.stage_id
            ),
        }
    }

    async fn get_worker_info(&mut self, _: GetWorkerInfoRequest) -> Result<GetWorkerInfoResponse> {
        internal_err!("no worker behind a shuffle")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringViewArray};
    use datafusion::datasource::memory::MemorySourceConfig;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_plan::Partitioning;
    use datafusion::physical_plan::repartition::RepartitionExec;
    use object_store::memory::InMemory;

    const PARTITIONS: usize = 8;
    /// One consumer's, of the eight.
    const SHARE: Range<usize> = 2..6;

    /// Rows of three keys, so most partitions are empty.
    fn producer() -> Result<Arc<dyn ExecutionPlan>> {
        let keys = Int64Array::from_iter_values((0..3000).map(|i| i % 3));
        let names = (0..3000).map(|i| format!("a name too long to inline {i}"));
        let batch = RecordBatch::try_from_iter([
            ("key", Arc::new(keys) as ArrayRef),
            ("name", Arc::new(StringViewArray::from_iter_values(names))),
        ])?;
        let schema = batch.schema();
        let rows = MemorySourceConfig::try_new_exec(&[vec![batch]], Arc::clone(&schema), None)?;
        let hash = Partitioning::Hash(vec![col("key", &schema)?], PARTITIONS);
        Ok(Arc::new(RepartitionExec::try_new(rows, hash)?))
    }

    fn context() -> Arc<TaskContext> {
        let ctx = Arc::new(TaskContext::default());
        let url = Url::parse("memory://shuffle").unwrap();
        ctx.runtime_env()
            .register_object_store(&url, Arc::new(InMemory::new()));
        ctx
    }

    async fn written(ctx: &Arc<TaskContext>, inline_bytes: usize) -> Result<Shuffled> {
        let to = ShuffleWrite {
            location: Some("memory://shuffle/task-0".to_string()),
            inline_bytes,
            compression: "lz4".to_string(),
        };
        write(&producer()?, Arc::clone(ctx), &to).await
    }

    /// A consumer gets the rows of its own partitions, each in its own, by
    /// way of the client or an object store.
    #[tokio::test]
    async fn a_slice_reads_its_partitions() -> Result<()> {
        let ctx = context();
        let plan = producer()?;
        let mut want = vec![];
        for partition in SHARE {
            let rows = plan.execute(partition, Arc::clone(&ctx))?;
            want.push(rows.try_collect::<Vec<_>>().await?);
        }
        assert!(want.iter().any(|rows| !rows.is_empty()));

        for (inline_bytes, by_object) in [(usize::MAX, false), (0, true)] {
            let shuffled = written(&ctx, inline_bytes).await?;
            assert_eq!(shuffled.object().is_some(), by_object);
            let mut got = vec![];
            for rows in shuffled.slice(SHARE)?.streams(&ctx.runtime_env(), &reads()) {
                got.push(rows.try_collect::<Vec<_>>().await?);
            }
            assert_eq!(got, want);
        }
        Ok(())
    }

    /// A task that map-lambda runs twice leaves both attempts' objects whole.
    #[tokio::test]
    async fn attempts_write_different_objects() -> Result<()> {
        let ctx = context();
        let (first, second) = (written(&ctx, 0).await?, written(&ctx, 0).await?);
        assert_ne!(first.object(), second.object());
        Ok(())
    }
}
