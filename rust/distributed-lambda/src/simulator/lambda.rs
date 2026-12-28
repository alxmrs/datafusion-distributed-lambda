//! The simulated Lambda: dispatchers and workers, behind the interface that
//! map-lambda's client invokes AWS through.

use datafusion::common::Result;
use datafusion::prelude::SessionContext;
use datafusion_distributed_lambda_worker::partial_reduce::PartialReduce;
use datafusion_distributed_lambda_worker::{self as worker, DefaultWorkerSession, Task};
use fastrand::Rng;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, stream};
use map_lambda_client::{Chunks, Error, Invoker};
use map_lambda_combiner::Combiner;
use map_lambda_protocol::{Combine, Combined, Completed, DispatcherStats, Frame, Output, Request};
use serde_json::value::{RawValue, to_raw_value};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::JoinSet;

/// Lambda's limit on a request, and on a response that isn't streamed.
const MAX_PAYLOAD: usize = 6 * 1024 * 1024;

const TASKS_AT_ONCE: usize = 4;

/// How often a request goes wrong, from 0 for never to 1 for always.
#[derive(Clone, Copy, Debug)]
pub(super) struct Faults {
    /// A worker's request, or its response, is lost, and the dispatcher
    /// sends the request again. The last attempt it may make is never lost.
    pub(super) lost: f64,
    /// A worker fails, which a dispatcher reports rather than retries.
    pub(super) crash: f64,
}

pub(super) struct Lambda(Arc<Inner>);

struct Inner {
    seed: u64,
    faults: Faults,
    /// The workers' session.
    ctx: SessionContext,
    calls: AtomicU64,
    crashed: AtomicBool,
    /// Workers still running after their dispatcher gave up on them.
    late: Mutex<JoinSet<()>>,
}

/// What becomes of one attempt at a task.
enum Fate {
    Answers,
    /// Lost on its way to the worker, which never runs.
    RequestLost,
    /// Lost on its way back from the worker, which has run.
    ResponseLost,
    /// Given up on while the worker still runs, so that it finishes beside,
    /// or after, the attempt that replaces it.
    Late,
    Crashes,
}

impl Lambda {
    pub(super) fn new(seed: u64, faults: Faults) -> Result<Self> {
        Ok(Self(Arc::new(Inner {
            seed,
            faults,
            ctx: worker::context::<DefaultWorkerSession>()?,
            calls: AtomicU64::new(0),
            crashed: AtomicBool::new(false),
            late: Mutex::default(),
        })))
    }

    /// Whether any worker has failed.
    pub(super) fn crashed(&self) -> bool {
        self.0.crashed.load(Ordering::Relaxed)
    }

    /// Waits for every worker to finish, such as those whose query is over.
    pub(super) async fn settle(&self) {
        let late = std::mem::take(&mut *self.0.late.lock().unwrap());
        late.join_all().await;
    }
}

impl Invoker for Lambda {
    fn invoke_streaming<'a>(
        &'a self,
        function_name: &'a str,
        payload: Vec<u8>,
    ) -> BoxFuture<'a, Result<Chunks, Error>> {
        let inner = Arc::clone(&self.0);
        async move {
            if payload.len() > MAX_PAYLOAD {
                return Err(Error::InvokeFailed("RequestTooLargeException".into()));
            }
            let request: Request = serde_json::from_slice(&payload).unwrap();
            let combines = function_name.ends_with("-dispatcher-partial-reduce");
            assert_eq!(combines, request.combine.is_some(), "{function_name}");
            let call = inner.calls.fetch_add(1, Ordering::Relaxed);
            let frames = inner.dispatch(call, request).await;
            Ok(stream::iter(frames.into_iter().map(Ok)).boxed())
        }
        .boxed()
    }

    fn invoke_detached<'a>(
        &'a self,
        function_name: &'a str,
        _: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), Error>> {
        panic!("{function_name} invoked without waiting for it");
    }
}

impl Inner {
    /// A dispatcher's response: a line of JSON for each frame, a report of
    /// some finished tasks, in the order they finished.
    async fn dispatch(self: &Arc<Self>, call: u64, mut request: Request) -> Vec<Vec<u8>> {
        let mut rng = Rng::with_seed(self.seed ^ (call + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let (dispatched, retries) = (request.inputs.len(), request.retries);
        let mut inputs: Vec<_> = request
            .inputs
            .drain(..)
            .enumerate()
            .map(|(index, input)| (index, input, rng.fork()))
            .collect();
        rng.shuffle(&mut inputs);
        let mut finished: Vec<_> = stream::iter(inputs)
            .map(|(index, mut input, rng)| {
                // As a worker is sent it, with the task under a key.
                let input = input.take().to_string();
                async move { (index, self.invoke(input, retries, rng).await) }
            })
            .buffer_unordered(TASKS_AT_ONCE)
            .collect()
            .await;
        rng.shuffle(&mut finished);

        let failure = finished.iter().find_map(|(_, r)| r.as_ref().err().cloned());
        let outputs: Vec<_> = finished
            .into_iter()
            .filter_map(|(index, r)| {
                Some(Output {
                    index,
                    value: r.ok()?,
                })
            })
            .collect();
        let mut frames = vec![Completed::default()];
        match request.combine {
            Some(combine) if failure.is_none() => {
                let succeeded = outputs.len();
                let (states, first_error) = match combined(combine, outputs).await {
                    Ok(state) => (vec![state], None),
                    Err(e) => (vec![], Some(e.to_string())),
                };
                frames.push(Completed {
                    succeeded,
                    states,
                    first_error,
                    ..Completed::default()
                });
            }
            _ => {
                for output in outputs {
                    frames.push(Completed {
                        succeeded: 1,
                        outputs: vec![output],
                        ..Completed::default()
                    });
                }
                frames.push(Completed {
                    first_error: failure,
                    ..Completed::default()
                });
            }
        }
        let summary = DispatcherStats {
            req_id: format!("dispatcher-{call}"),
            dispatched,
            retried: 0,
            retry_wait_ms: 0.0,
            cold: Some(false),
            connections: 1,
            elapsed_ms: 0.0,
        };
        frames
            .into_iter()
            .map(Frame::Completed)
            .chain([Frame::Summary(Box::new(summary))])
            .map(|frame| [serde_json::to_vec(&frame).unwrap(), b"\n".to_vec()].concat())
            .collect()
    }

    /// One task's output, or why it failed, after as many attempts as its
    /// seed picks, up to `retries` more than one.
    async fn invoke(
        self: &Arc<Self>,
        input: String,
        retries: usize,
        mut rng: Rng,
    ) -> Result<Box<RawValue>, String> {
        for attempt in 0..=retries {
            match self.fate(&mut rng, attempt == retries) {
                Fate::Answers => return self.work(&input).await,
                Fate::RequestLost => {}
                Fate::ResponseLost => {
                    self.work(&input).await?;
                }
                Fate::Late => {
                    let (this, input) = (Arc::clone(self), input.clone());
                    let wait = Duration::from_millis(rng.u64(0..50));
                    self.late.lock().unwrap().spawn(async move {
                        tokio::time::sleep(wait).await;
                        // No one is waiting for its answer, or its failure.
                        let _ = this.work(&input).await;
                    });
                }
                Fate::Crashes => {
                    self.crashed.store(true, Ordering::Relaxed);
                    return Err("simulated crash".into());
                }
            }
        }
        unreachable!("the last attempt is never lost")
    }

    fn fate(&self, rng: &mut Rng, last: bool) -> Fate {
        if rng.f64() < self.faults.crash {
            return Fate::Crashes;
        }
        if last || rng.f64() >= self.faults.lost {
            return Fate::Answers;
        }
        match rng.u8(0..3) {
            0 => Fate::RequestLost,
            1 => Fate::ResponseLost,
            _ => Fate::Late,
        }
    }

    /// The `stage` Lambda, run on a request's JSON and giving its response's.
    async fn work(&self, input: &str) -> Result<Box<RawValue>, String> {
        if input.len() > MAX_PAYLOAD {
            return Err("RequestTooLargeException".into());
        }
        let task: Task = serde_json::from_str(input).map_err(|e| e.to_string())?;
        let output = worker::run_task(&self.ctx, &task)
            .await
            .map_err(|e| e.to_string())?;
        let output = to_raw_value(&output).map_err(|e| e.to_string())?;
        if output.get().len() > MAX_PAYLOAD {
            return Err("Function.ResponseSizeTooLarge".into());
        }
        Ok(output)
    }
}

/// `outputs` merged, in the order they finished, by the combiner that the
/// deployed dispatcher runs.
async fn combined(
    combine: Combine,
    outputs: Vec<Output>,
) -> Result<Combined, map_lambda_combiner::Error> {
    // The combiner blocks on its runtime, so can't be run by one of its own
    // threads.
    tokio::task::spawn_blocking(move || {
        let mut combiner = PartialReduce::<DefaultWorkerSession>::new(combine.config)?;
        let mut indexes = vec![];
        for output in outputs {
            indexes.push(output.index);
            combiner.combine(serde_json::from_str(output.value.get())?)?;
        }
        let state = combiner.into_state()?;
        let state = state.map(|s| to_raw_value(&s)).transpose()?;
        Ok(Combined { indexes, state })
    })
    .await?
}
