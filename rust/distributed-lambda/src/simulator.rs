//! A simulator of AWS Lambda, and random queries to run on it.
//!
//! On AWS, map-lambda's client sends a stage's tasks to a dispatcher, a
//! Lambda that invokes one worker Lambda for each task and streams their
//! outputs back. Any of those requests can be lost, repeated or refused.
//! [`lambda::Lambda`] stands in for the dispatchers and the workers, and goes
//! wrong in the same ways, as often as a test asks it to. Everything on the
//! client's side of it is the code that runs on AWS, which the in-process
//! planner in [`crate::testing`] goes around.
//!
//! Each test case comes from a seed, a number that picks its tables, query,
//! settings and faults. A failure names its seed. From `rust/`, this runs one
//! seed again, or more seeds than usual:
//!
//! ```text
//! SIMULATOR_SEED=17 cargo test -p datafusion-distributed-lambda --lib simulator
//! SIMULATOR_SEEDS=5000 cargo test -p datafusion-distributed-lambda --lib simulator
//! ```
//!
//! A seed always picks the same case. The order that concurrent tasks finish
//! in isn't part of it, so a failure that depends on that order may need the
//! seed run a few times.

mod cases;
mod lambda;

use cases::Case;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result};
use datafusion::physical_plan::{Distribution, ExecutionPlan, ExecutionPlanProperties};
use datafusion_distributed::test_utils::property_based::compare_result_set;
use datafusion_distributed::{DistributedExec, DistributedLeafExec, NetworkBoundaryExt};
use futures::{StreamExt, stream};
use lambda::{Faults, Lambda};
use std::ops::Range;
use std::sync::Arc;

const SEEDS_AT_ONCE: usize = 4;

#[derive(Debug, PartialEq)]
enum Outcome {
    /// While it was planned, as one this project can't run.
    Refused,
    /// Not run, as [`has_known_bug`] says its answer would be wrong.
    KnownBug,
    Matched,
    Failed,
}

/// Runs `seed`'s query on a Lambda with `faults`. An answer other than
/// single-node DataFusion's is an error.
async fn run(seed: u64, faults: Faults) -> Result<Outcome, String> {
    let case = Case::new(seed).map_err(|e| format!("making the case: {e}"))?;
    run_case(case, seed, faults).await
}

async fn run_case(case: Case, seed: u64, faults: Faults) -> Result<Outcome, String> {
    let lambda = Arc::new(Lambda::new(seed, faults).map_err(|e| e.to_string())?);
    let outcome = async {
        let ctx = case.session(Arc::clone(&lambda)).await?;
        let plan = match ctx.sql(&case.sql).await?.create_physical_plan().await {
            Err(DataFusionError::NotImplemented(_)) => return Ok((Outcome::Refused, None)),
            plan => plan?,
        };
        if has_known_bug(&plan)? {
            return Ok((Outcome::KnownBug, None));
        }
        Ok(
            match datafusion::physical_plan::collect(plan, ctx.task_ctx()).await {
                Ok(got) => (Outcome::Matched, Some(got)),
                Err(_) if lambda.crashed() => (Outcome::Failed, None),
                Err(e) => return Err(e),
            },
        )
    }
    .await
    .map_err(|e: DataFusionError| format!("{case}\nfailed: {e}"))?;
    lambda.settle().await;
    if let (outcome, Some(got)) = outcome {
        let want = case.single_node().await.map_err(|e| e.to_string())?;
        let text = |rows: &[RecordBatch]| pretty_format_batches(rows).unwrap().to_string();
        let same_order = !case.ordered || text(&got) == text(&want);
        // Ignores the rows' order.
        compare_result_set(&Ok(got), &Ok(want)).map_err(|e| format!("{case}\nwrong: {e}"))?;
        if !same_order {
            return Err(format!("{case}\nwrong: the right rows, out of order"));
        }
        return Ok(outcome);
    }
    Ok(outcome.0)
}

/// Whether `plan` has either of two bugs that random queries often meet, and
/// that would hide others. Remove each check once its bug is fixed:
///
/// - DFD splits a scan between tasks below an operator that needs all of its
///   rows, or all of a group's, in one task. Each task then returns a top-N or
///   an aggregate of its own share.
/// - The client reads only the first of its last operator's partitions, and
///   fails if there are more. `count(DISTINCT ...)` with `GROUP BY` has more.
fn has_known_bug(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    plan.exists(|node| {
        if node.is::<DistributedExec>() {
            let last = node.children()[0];
            return Ok(last.output_partitioning().partition_count() > 1);
        }
        let needs = node.input_distribution_requirements().into_per_child();
        for (child, needs) in node.children().into_iter().zip(needs) {
            if !matches!(needs, Distribution::UnspecifiedDistribution) && reads_split_scan(child)? {
                return Ok(true);
            }
        }
        Ok(false)
    })
}

/// Whether `node` reads a share of a scan, from within its own stage.
fn reads_split_scan(node: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    let mut split = false;
    node.apply(|node| {
        if node.is_network_boundary() {
            return Ok(TreeNodeRecursion::Jump);
        }
        split |= node
            .downcast_ref::<DistributedLeafExec>()
            .is_some_and(|leaf| leaf.variants().len() > 1);
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(split)
}

/// The seeds the environment asks for, or `default` of them.
fn seeds(default: u64) -> Range<u64> {
    let var = |name| std::env::var(name).ok().map(|n| n.parse().unwrap());
    match (var("SIMULATOR_SEED"), var("SIMULATOR_SEEDS")) {
        (Some(seed), _) => seed..seed + 1,
        (None, count) => 0..count.unwrap_or(default),
    }
}

/// Every seed's outcome, or a panic naming those whose answers were wrong.
async fn run_all(seeds: Range<u64>, faults: Faults) -> Vec<Outcome> {
    let results: Vec<_> = stream::iter(seeds)
        .map(|seed| async move {
            let ran = tokio::spawn(run(seed, faults)).await;
            (seed, ran.unwrap_or_else(|e| Err(e.to_string())))
        })
        .buffered(SEEDS_AT_ONCE)
        .collect()
        .await;
    let mut outcomes = vec![];
    let mut wrong = vec![];
    for (seed, result) in results {
        match result {
            Ok(outcome) => outcomes.push(outcome),
            Err(why) => wrong.push(format!("seed {seed}: {why}")),
        }
    }
    let count = |outcome| outcomes.iter().filter(|o| **o == outcome).count();
    println!(
        "{} matched, {} refused, {} with a known bug, {} failed, {} wrong",
        count(Outcome::Matched),
        count(Outcome::Refused),
        count(Outcome::KnownBug),
        count(Outcome::Failed),
        wrong.len()
    );
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
    outcomes
}

/// Requests lost before or after their task ran, repeated, and answered out
/// of order are map-lambda's to hide: a query still returns the right rows.
#[tokio::test(flavor = "multi_thread")]
async fn retried_requests_dont_change_the_answer() {
    let faults = Faults {
        lost: 0.3,
        crash: 0.0,
    };
    let seeds = seeds(200);
    let several = seeds.end - seeds.start > 1;
    let outcomes = run_all(seeds, faults).await;
    // Or the test would pass by refusing everything.
    let matched = outcomes.iter().filter(|o| **o == Outcome::Matched).count();
    assert!(!several || matched * 4 > outcomes.len(), "too few ran");
}

/// A task that fails, which map-lambda doesn't retry, fails its query. The
/// query doesn't return the rows of the tasks that succeeded.
#[tokio::test(flavor = "multi_thread")]
async fn a_crash_is_an_error_not_a_wrong_answer() {
    let faults = Faults {
        lost: 0.0,
        crash: 0.1,
    };
    run_all(seeds(100), faults).await;
}

/// Random cases are too small for a dispatcher to merge its groups more than
/// once.
#[tokio::test(flavor = "multi_thread")]
async fn a_dispatcher_merges_as_its_tasks_finish() {
    let faults = Faults {
        lost: 0.0,
        crash: 0.0,
    };
    let case = Case::of_many_groups().unwrap();
    assert_eq!(run_case(case, 0, faults).await, Ok(Outcome::Matched));
}
