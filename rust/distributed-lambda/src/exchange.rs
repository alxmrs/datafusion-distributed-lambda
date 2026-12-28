//! DFD's transport and router, run on a [`Backend`]: DFD routes every task
//! here, which never dials a worker. It keeps each task's plan, and runs a
//! stage when the head reads it, first running the stages it reads. A
//! combine stage, the reduction-tree rule's `PartialReduce` over a leaf
//! stage, runs with that leaf as one `map_combine` call: the leaf's tasks
//! as workers, the combine stage's as combining dispatchers. Any other
//! stage is one `map_unordered` call. Once a stage has run, each of its
//! tasks' metrics go back on its coordinator channel, as a worker's would. A
//! query's plans and outputs are dropped when DFD closes its coordinator
//! channels, as the query ends.
//!
//! A stage's outputs pass through here to the stage that reads them, but for
//! a shuffle's larger ones. Those go by an object store, as
//! [`worker::shuffle`] describes, and are deleted once they've been read.

use crate::{
    Backend, MapLambdaConfig, Ran, StageCall, StageCalls, epoch_seconds, external, groups,
};
use async_trait::async_trait;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{Result, internal_datafusion_err, internal_err};
use datafusion::execution::TaskContext;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, Partitioning};
use datafusion_distributed::{
    BroadcastExec, ChannelResolver, ChildrenIsolatorUnionExec, CoordinatorToWorkerMsg,
    DistributedConfig, ExecuteTaskRequest, GetWorkerInfoRequest, GetWorkerInfoResponse,
    MaybeEncoded, NetworkBoundaryExt, NetworkBroadcastExec, NetworkShuffleExec, RouteTaskEvent,
    RouteTaskEventResponse, RouteTaskHandler, SetPlanRequest, Stage, TaskMetrics, WorkerChannel,
    WorkerToCoordinatorMsg,
};
use datafusion_distributed_lambda_worker::shuffle::{self, ShuffleWrite, Shuffled};
use datafusion_distributed_lambda_worker::{self as worker, Input, Output, Task};
use futures::channel::mpsc::{UnboundedSender, unbounded};
use futures::future::BoxFuture;
use futures::stream::{self, BoxStream};
use futures::{FutureExt, StreamExt};
use http::HeaderMap;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::sync::{OnceCell, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use url::Url;
use uuid::Uuid;

/// How long a query that has returned its rows waits for its shuffles'
/// objects to be deleted.
const DELETION_TIMEOUT: Duration = Duration::from_secs(30);

/// Every task routed to a URL of its own, and no worker behind any of them.
#[derive(Clone)]
pub(crate) struct Exchange(Arc<Inner>);

struct Inner {
    backend: Arc<dyn Backend>,
    queries: Mutex<HashMap<Uuid, Query>>,
    /// Shared by every read of a shuffle that the client makes itself, for a
    /// plan's head.
    reads: Arc<Semaphore>,
}

#[derive(Default)]
struct Query {
    stages: HashMap<usize, Arc<StageRun>>,
    open_channels: usize,
    /// Of the objects of shuffles that have been read.
    deletions: Vec<JoinHandle<()>>,
}

#[derive(Default)]
struct StageRun {
    plans: Mutex<Vec<Option<Arc<dyn ExecutionPlan>>>>,
    /// Each task's coordinator channel, until its metrics are sent.
    reports: Mutex<Vec<Option<UnboundedSender<TaskMetrics>>>>,
    /// Run once, however many tasks read it.
    outputs: OnceCell<Arc<Vec<Output>>>,
    /// The objects holding its shuffled rows, until they're deleted.
    objects: Mutex<Vec<String>>,
    /// Where to find them.
    runtime: OnceLock<Arc<RuntimeEnv>>,
}

/// A network boundary's read of another stage.
struct Read {
    stage: usize,
    kind: ReadKind,
    /// The boundary's partitions in each consumer task.
    partitions: usize,
    /// The reading task's index and count as the boundary sees them, which a
    /// union's child differs in, or `None` in a task not running it.
    consumer: Option<(usize, usize)>,
}

#[derive(PartialEq)]
enum ReadKind {
    Coalesce,
    Shuffle,
    Broadcast,
}

impl Exchange {
    pub(crate) fn new(backend: Arc<dyn Backend>) -> Self {
        Self(Arc::new(Inner {
            backend,
            queries: Mutex::default(),
            reads: shuffle::reads(),
        }))
    }

    fn set_plan(&self, request: SetPlanRequest) -> Result<Arc<StageRun>> {
        let MaybeEncoded::Decoded(plan) = request.plan else {
            return internal_err!("an encoded plan from the coordinator");
        };
        let key = request.task_key;
        let stage = {
            let mut queries = self.0.queries.lock().unwrap();
            let query = queries.entry(key.query_id).or_default();
            query.open_channels += 1;
            Arc::clone(query.stages.entry(key.stage_id).or_default())
        };
        let mut plans = stage.plans.lock().unwrap();
        plans.resize(request.task_count, None);
        plans[key.task_number] = Some(plan);
        drop(plans);
        Ok(stage)
    }

    /// Sends each of `stage`'s tasks its metrics, in task order, and ends its
    /// coordinator channel. DFD takes a channel ended without metrics as a
    /// task that recorded none.
    fn report(&self, query: Uuid, stage: usize, metrics: Vec<Option<TaskMetrics>>) -> Result<()> {
        let run = self.stage(query, stage)?;
        let mut reports = run.reports.lock().unwrap();
        for (tx, metrics) in reports.drain(..).zip(metrics) {
            if let (Some(tx), Some(metrics)) = (tx, metrics) {
                // The coordinator may have gone, its query cancelled.
                let _ = tx.unbounded_send(metrics);
            }
        }
        Ok(())
    }

    /// Closes one of `query`'s coordinator channels. The last also deletes
    /// any objects its shuffles have left, and waits for all its deletions.
    async fn close_channel(&self, query: Uuid) {
        let ended = {
            let mut queries = self.0.queries.lock().unwrap();
            let Some(q) = queries.get_mut(&query) else {
                return;
            };
            q.open_channels -= 1;
            if q.open_channels > 0 {
                return;
            }
            queries.remove(&query)
        };
        let Some(mut ended) = ended else {
            return;
        };
        let left = ended.stages.values().filter_map(|run| run.delete_objects());
        ended.deletions.extend(left);
        let deletions = futures::future::join_all(ended.deletions);
        if timeout(DELETION_TIMEOUT, deletions).await.is_err() {
            log::warn!("still deleting query {query}'s shuffles after {DELETION_TIMEOUT:?}");
        }
    }

    /// Starts deleting the objects of `query`'s `stage`, all of them read.
    fn delete_objects(&self, query: Uuid, stage: usize) {
        let mut queries = self.0.queries.lock().unwrap();
        if let Some(q) = queries.get_mut(&query) {
            let deletion = q.stages.get(&stage).and_then(|run| run.delete_objects());
            q.deletions.extend(deletion);
        }
    }

    fn stage(&self, query: Uuid, stage: usize) -> Result<Arc<StageRun>> {
        let queries = self.0.queries.lock().unwrap();
        match queries.get(&query).and_then(|q| q.stages.get(&stage)) {
            Some(run) => Ok(Arc::clone(run)),
            None => internal_err!("stage {stage} of query {query} was never routed"),
        }
    }

    fn plans(&self, query: Uuid, stage: usize) -> Result<Vec<Arc<dyn ExecutionPlan>>> {
        let plans = self.stage(query, stage)?.plans.lock().unwrap().clone();
        plans
            .into_iter()
            .enumerate()
            .map(|(task, plan)| {
                plan.ok_or_else(|| {
                    internal_datafusion_err!("task {task} of stage {stage} was never routed")
                })
            })
            .collect()
    }

    fn outputs(
        &self,
        query: Uuid,
        stage: usize,
        ctx: Arc<TaskContext>,
    ) -> BoxFuture<'static, Result<Arc<Vec<Output>>>> {
        let this = self.clone();
        async move {
            let run = this.stage(query, stage)?;
            let outputs = run.outputs.get_or_try_init(|| this.run(query, stage, ctx));
            Ok(Arc::clone(outputs.await?))
        }
        .boxed()
    }

    async fn run(
        &self,
        query: Uuid,
        stage: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<Arc<Vec<Output>>> {
        let cfg = ctx.session_config();
        let Some(options) = cfg.options().extensions.get::<MapLambdaConfig>().cloned() else {
            return internal_err!("no map_lambda options");
        };
        let calls = cfg.get_extension::<StageCalls>();
        let plans = self.plans(query, stage)?;
        if let Some(leaf) = self.combined_leaf(query, &plans[0])? {
            let leaf_plans = self.plans(query, leaf)?;
            let leaf_tasks = leaf_plans.len();
            let leaves = leaf_plans
                .into_iter()
                .enumerate()
                .map(|(number, plan)| {
                    let plan = worker::encode_plan(cfg, plan)?;
                    Ok(Task {
                        plan,
                        inputs: vec![],
                        number,
                        count: leaf_tasks,
                        shuffle: None,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let combine = worker::encode_plan(cfg, Arc::clone(&plans[0]))?;
            let start = epoch_seconds();
            let ran = self
                .0
                .backend
                .map_combine(leaves, combine, plans.len(), options, calls.is_some())
                .await?;
            let states = record(calls.as_deref(), stage, Some(leaf), leaf_tasks, start, ran);
            let mut leaf_metrics = vec![None; leaf_tasks];
            for state in &states {
                for (task, metrics) in &state.leaves {
                    if let Some(slot) = leaf_metrics.get_mut(*task) {
                        *slot = Some(metrics.to_task_metrics()?);
                    }
                }
            }
            self.report(query, leaf, leaf_metrics)?;
            self.report(query, stage, task_metrics(&states)?)?;
            return Ok(Arc::new(states));
        }
        let shuffles = is_shuffled(&plans[0]);
        let mut tasks = Vec::with_capacity(plans.len());
        for (index, plan) in plans.iter().enumerate() {
            let inputs = self.inputs(query, plan, index, plans.len(), &ctx).await?;
            let plan = worker::encode_plan(cfg, one_copy(plan)?)?;
            tasks.push(Task {
                plan,
                inputs,
                number: index,
                count: plans.len(),
                shuffle: match shuffles {
                    true => Some(shuffle_write(&ctx, query, stage, index, plans.len())?),
                    false => None,
                },
            });
        }
        let count = tasks.len();
        let start = epoch_seconds();
        let ran = self.0.backend.map(tasks, options, calls.is_some()).await?;
        let outputs = record(calls.as_deref(), stage, None, count, start, ran);
        let run = self.stage(query, stage)?;
        let _ = run.runtime.set(ctx.runtime_env());
        *run.objects.lock().unwrap() = outputs
            .iter()
            .filter_map(|o| Some(o.shuffled.as_ref()?.object()?.to_string()))
            .collect();
        // Nothing else reads the stages this one did. Any it leaves, as when
        // a query fails, are deleted as the query ends.
        for read in reads(&plans[0], 0, plans.len())? {
            self.delete_objects(query, read.stage);
        }
        self.report(query, stage, task_metrics(&outputs)?)?;
        Ok(Arc::new(outputs))
    }

    /// The leaf stage `plan` reduces, if it is a combine stage's: a
    /// `PartialReduce` reading, through a coalesce, one stage that reads
    /// none.
    fn combined_leaf(&self, query: Uuid, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<usize>> {
        let reduces = plan
            .downcast_ref::<AggregateExec>()
            .is_some_and(|a| *a.mode() == AggregateMode::PartialReduce);
        match (reduces, &reads(plan, 0, 1)?[..]) {
            (true, [read])
                if read.kind == ReadKind::Coalesce
                    && reads(&self.plans(query, read.stage)?[0], 0, 1)?.is_empty() =>
            {
                Ok(Some(read.stage))
            }
            _ => Ok(None),
        }
    }

    /// The inputs of task `index` of `tasks`, for each network boundary in
    /// `plan`.
    async fn inputs(
        &self,
        query: Uuid,
        plan: &Arc<dyn ExecutionPlan>,
        index: usize,
        tasks: usize,
        ctx: &Arc<TaskContext>,
    ) -> Result<Vec<Input>> {
        let mut inputs = Vec::new();
        for read in reads(plan, index, tasks)? {
            let Some((index, tasks)) = read.consumer else {
                inputs.push(Input::Partitions(vec![Vec::new(); read.partitions]));
                continue;
            };
            let producers = self.outputs(query, read.stage, Arc::clone(ctx)).await?;
            let mut partitions: Vec<Vec<String>> = match read.kind {
                // Consumer task `index` owns this run of each producer's
                // hash partitions.
                ReadKind::Shuffle => {
                    let run = index * read.partitions..(index + 1) * read.partitions;
                    let slices = producers
                        .iter()
                        .map(|o| shuffled(o)?.slice(run.clone()))
                        .collect::<Result<_>>()?;
                    inputs.push(Input::Shuffle(slices));
                    continue;
                }
                // Every consumer task the same, the copy `one_copy` made.
                ReadKind::Broadcast => (0..read.partitions)
                    .map(|p| producers.iter().map(|o| partition(o, p)).collect())
                    .collect::<Result<_>>()?,
                // And of a coalesce, every partition of its group of
                // producers.
                ReadKind::Coalesce => groups(producers.iter().collect(), tasks)
                    .swap_remove(index)
                    .into_iter()
                    .flat_map(|o| o.partitions.iter().map(|p| vec![p.clone()]))
                    .collect(),
            };
            if partitions.len() > read.partitions {
                return internal_err!("{} partitions for {}", partitions.len(), read.partitions);
            }
            partitions.resize(read.partitions, Vec::new());
            inputs.push(Input::Partitions(partitions));
        }
        Ok(inputs)
    }
}

impl StageRun {
    /// Starts deleting its objects, if it has any. It can't know of some,
    /// such as those of a task that failed, which a lifecycle rule on the
    /// bucket is to delete.
    fn delete_objects(&self) -> Option<JoinHandle<()>> {
        let objects = std::mem::take(&mut *self.objects.lock().unwrap());
        if objects.is_empty() {
            return None;
        }
        let runtime = Arc::clone(self.runtime.get()?);
        Some(tokio::spawn(async move {
            let count = objects.len();
            if let Err(e) = shuffle::delete(&runtime, objects).await {
                log::warn!("couldn't delete all of a shuffle's {count} objects: {e}");
            }
        }))
    }
}

/// Whether the tasks running `plan` split their rows by hash, for a shuffle.
fn is_shuffled(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.downcast_ref::<RepartitionExec>()
        .is_some_and(|r| matches!(r.partitioning(), Partitioning::Hash(..)))
}

/// How task `index` of `tasks` is to pass its rows on.
fn shuffle_write(
    ctx: &TaskContext,
    query: Uuid,
    stage: usize,
    index: usize,
    tasks: usize,
) -> Result<ShuffleWrite> {
    let extensions = &ctx.session_config().options().extensions;
    let (Some(d_cfg), Some(options)) = (
        extensions.get::<DistributedConfig>(),
        extensions.get::<MapLambdaConfig>(),
    ) else {
        return internal_err!("a session not set up with_map_lambda_planner");
    };
    Ok(ShuffleWrite {
        location: options.shuffle_location.as_ref().map(|location| {
            let location = location.trim_end_matches('/');
            format!("{location}/{query}/stage-{stage}/task-{index}")
        }),
        inline_bytes: options.shuffle_inline_bytes / tasks,
        compression: d_cfg.compression.clone(),
    })
}

fn shuffled(output: &Output) -> Result<&Shuffled> {
    match &output.shuffled {
        Some(shuffled) => Ok(shuffled),
        None => internal_err!("a shuffle of a task that didn't write one"),
    }
}

/// `ran`'s outputs, its records kept in `calls` if the session collects them.
fn record(
    calls: Option<&StageCalls>,
    stage: usize,
    leaf_stage: Option<usize>,
    tasks: usize,
    start: f64,
    ran: Ran,
) -> Vec<Output> {
    if let Some(calls) = calls {
        calls.push(StageCall {
            stage,
            leaf_stage,
            tasks,
            start,
            end: epoch_seconds(),
            invocations: ran.invocations,
            dispatchers: ran.dispatchers,
            requests: ran.requests,
        });
    }
    ran.outputs
}

/// `plan` broadcasting one copy of its partitions, rather than one for each
/// consumer task, as each is sent the same copy. The node is kept, so the
/// task's metrics line up with its plan's nodes.
fn one_copy(plan: &Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    match plan.downcast_ref::<BroadcastExec>() {
        Some(broadcast) => Ok(Arc::new(BroadcastExec::new(
            Arc::clone(broadcast.input()),
            1,
        ))),
        None => Ok(Arc::clone(plan)),
    }
}

fn task_metrics(outputs: &[Output]) -> Result<Vec<Option<TaskMetrics>>> {
    outputs
        .iter()
        .map(|output| output.metrics.to_task_metrics().map(Some))
        .collect()
}

fn partition(output: &Output, p: usize) -> Result<String> {
    match output.partitions.get(p) {
        Some(partition) => Ok(partition.clone()),
        None => internal_err!("no partition {p}"),
    }
}

/// What task `index` of `count` running `plan` reads from other stages, in
/// pre-order.
fn reads(plan: &Arc<dyn ExecutionPlan>, index: usize, count: usize) -> Result<Vec<Read>> {
    let mut reads = Vec::new();
    collect_reads(plan, Some((index, count)), &mut reads)?;
    Ok(reads)
}

fn collect_reads(
    node: &Arc<dyn ExecutionPlan>,
    consumer: Option<(usize, usize)>,
    reads: &mut Vec<Read>,
) -> Result<()> {
    if let Some(boundary) = node.as_network_boundary() {
        let Stage::Remote(stage) = boundary.input_stage() else {
            return internal_err!("a local stage once routed");
        };
        reads.push(Read {
            stage: stage.num,
            kind: if node.is::<NetworkShuffleExec>() {
                ReadKind::Shuffle
            } else if node.is::<NetworkBroadcastExec>() {
                ReadKind::Broadcast
            } else {
                ReadKind::Coalesce
            },
            partitions: node.output_partitioning().partition_count(),
            consumer,
        });
    }
    let union = node.downcast_ref::<ChildrenIsolatorUnionExec>();
    for (i, child) in node.children().into_iter().enumerate() {
        let consumer = match union {
            Some(union) => consumer.and_then(|(index, _)| {
                union
                    .children_in_task(index)
                    .iter()
                    .find(|(c, _)| *c == i)
                    .map(|(_, d)| (d.task_index, d.task_count))
            }),
            None => consumer,
        };
        collect_reads(child, consumer, reads)?;
    }
    Ok(())
}

#[async_trait]
impl RouteTaskHandler for Exchange {
    async fn handle(&self, ev: RouteTaskEvent<'_>) -> Option<Result<RouteTaskEventResponse>> {
        let key = ev.task_key;
        let url = format!(
            "map-lambda://{}/stage-{}/task-{}",
            key.query_id, key.stage_id, key.task_number
        );
        Some(match Url::parse(&url) {
            Ok(url) => ev.dialer.dial(url).await,
            Err(e) => Err(external(e)),
        })
    }
}

#[async_trait]
impl ChannelResolver for Exchange {
    async fn get_worker_client_for_url(&self, _: &Url) -> Result<Box<dyn WorkerChannel>> {
        Ok(Box::new(self.clone()))
    }
}

#[async_trait]
impl WorkerChannel for Exchange {
    async fn coordinator_channel(
        &mut self,
        _: HeaderMap,
        set_plan_request: SetPlanRequest,
        from_coordinator: BoxStream<'static, CoordinatorToWorkerMsg>,
        _: ExecutionPlanMetricsSet,
        _: &Arc<TaskContext>,
    ) -> Result<BoxStream<'static, Result<WorkerToCoordinatorMsg>>> {
        let key = set_plan_request.task_key;
        let task_count = set_plan_request.task_count;
        let run = self.set_plan(set_plan_request)?;
        let (tx, rx) = unbounded();
        {
            let mut reports = run.reports.lock().unwrap();
            reports.resize_with(task_count, || None);
            reports[key.task_number] = Some(tx);
        }
        let this = self.clone();
        let closed = tokio::spawn(async move {
            from_coordinator.for_each(|_| async {}).await;
            this.close_channel(key.query_id).await;
        });
        // A query's result ends only once its tasks' streams have. So this
        // one ends after its channel is closed, and a client that exits when
        // it has its result has deleted its shuffles' objects.
        let closed = stream::once(closed).filter_map(|_| async { None });
        Ok(rx
            .map(|metrics| Ok(WorkerToCoordinatorMsg::TaskMetrics(metrics)))
            .chain(closed)
            .boxed())
    }

    async fn execute_task(
        &mut self,
        _: HeaderMap,
        request: ExecuteTaskRequest,
        _: ExecutionPlanMetricsSet,
        task_ctx: &Arc<TaskContext>,
    ) -> Result<Vec<BoxStream<'static, Result<RecordBatch>>>> {
        let key = request.task_key;
        let outputs = self
            .outputs(key.query_id, key.stage_id, Arc::clone(task_ctx))
            .await?;
        let Some(output) = outputs.get(key.task_number) else {
            return internal_err!("no output from task {}", key.task_number);
        };
        let partitions = request.target_partition_start..request.target_partition_end;
        if let Some(shuffled) = &output.shuffled {
            let slice = shuffled.slice(partitions)?;
            return Ok(slice.streams(&task_ctx.runtime_env(), &self.0.reads));
        }
        partitions
            .map(|p| {
                // A combine task with no leaves to reduce has no state.
                let batches = match output.partitions.get(p) {
                    Some(partition) => worker::decode_batches(partition)?,
                    None => vec![],
                };
                Ok(stream::iter(batches.into_iter().map(Ok)).boxed())
            })
            .collect()
    }

    async fn get_worker_info(&mut self, _: GetWorkerInfoRequest) -> Result<GetWorkerInfoResponse> {
        Ok(GetWorkerInfoResponse {
            version: String::new(),
        })
    }
}
