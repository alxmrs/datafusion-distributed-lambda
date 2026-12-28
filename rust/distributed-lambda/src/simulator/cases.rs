//! Random test cases: tables, a query over them, and a session's settings.

use super::lambda::Lambda;
use crate::planner::with_planner;
use crate::{MapLambdaExt, OnLambda, register_tables};
use datafusion::arrow::array::{
    ArrayRef, Date32Array, Decimal128Array, Int64Array, RecordBatch, StringArray,
};
use datafusion::common::Result;
use datafusion::execution::SessionStateBuilder;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_distributed::DistributedExt;
use fastrand::Rng;
use map_lambda_client::Invoker;
use std::collections::HashMap;
use std::fmt;
use std::fs::{File, create_dir};
use std::path::Path;
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use url::Url;

const TABLES: [&str; 3] = ["a", "b", "c"];

/// Without floats, whose sums depend on the order they're added in.
const COLUMNS: [&str; 5] = ["k", "g", "v", "s", "d"];

pub(super) struct Case {
    pub(super) sql: String,
    /// Whether `sql` says what order its rows are in.
    pub(super) ordered: bool,
    settings: Settings,
    data: TempDir,
}

#[derive(Debug)]
struct Settings {
    tasks: usize,
    dispatchers: usize,
    target_partitions: usize,
    batch_size: usize,
    /// Without them, DFD can't tell which tables are small, so shuffles both
    /// sides of a join rather than broadcasting one.
    statistics: bool,
}

impl fmt::Display for Case {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}\n{:?}", self.sql, self.settings)
    }
}

impl Case {
    pub(super) fn new(seed: u64) -> Result<Self> {
        let mut rng = Rng::with_seed(seed);
        let data = tempfile::tempdir()?;
        for table in TABLES {
            write_table(&mut rng, &data.path().join(table))?;
        }
        let (sql, ordered) = query(&mut rng);
        Ok(Self {
            sql,
            ordered,
            settings: Settings {
                tasks: rng.usize(1..=9),
                dispatchers: rng.usize(2..=4),
                target_partitions: rng.usize(1..=4),
                batch_size: *rng.choice(&[3, 100, 8192]).unwrap(),
                statistics: rng.u8(0..4) > 0,
            },
            data,
        })
    }

    /// An aggregate of more groups than a combining dispatcher holds before
    /// it merges those it has, 65,536, with more to come after.
    pub(super) fn of_many_groups() -> Result<Self> {
        let mut rng = Rng::with_seed(0);
        let data = tempfile::tempdir()?;
        for table in TABLES {
            create_dir(data.path().join(table))?;
            for file in 0..6 {
                // Only the first is read.
                let rows = if table == TABLES[0] { 30_000 } else { 1 };
                let rows = rows_of(&mut rng, rows, 1000, 0.0)?;
                write_file(&data.path().join(format!("{table}/{file}.parquet")), &rows)?;
            }
        }
        Ok(Self {
            sql: "SELECT v, count(*), min(s) FROM a GROUP BY v".to_string(),
            ordered: false,
            settings: Settings {
                tasks: 6,
                dispatchers: 2,
                target_partitions: 2,
                batch_size: 8192,
                statistics: true,
            },
            data,
        })
    }

    /// A session set up as a user's is, but for `lambda` in place of AWS.
    pub(super) async fn session(&self, lambda: Arc<Lambda>) -> Result<SessionContext> {
        let settings = &self.settings;
        let mut config = SessionConfig::new()
            .with_target_partitions(settings.target_partitions)
            .with_batch_size(settings.batch_size);
        config.options_mut().execution.collect_statistics = settings.statistics;
        let builder = SessionStateBuilder::new()
            .with_default_features()
            .with_config(config);
        let invoker: Arc<dyn Invoker> = lambda;
        let backend = OnLambda {
            invokers: Arc::new(Mutex::new(HashMap::from([(None, invoker)]))),
        };
        let state = with_planner(builder, Arc::new(backend))
            .with_distributed_max_tasks_per_stage(settings.tasks)?
            .with_map_lambda_dispatchers(settings.dispatchers)?
            .build();
        self.registered(SessionContext::from(state)).await
    }

    /// What DataFusion returns without DFD or Lambda.
    pub(super) async fn single_node(&self) -> Result<Vec<RecordBatch>> {
        let ctx = self.registered(SessionContext::new()).await?;
        ctx.sql(&self.sql).await?.collect().await
    }

    async fn registered(&self, ctx: SessionContext) -> Result<SessionContext> {
        let data = Url::from_directory_path(self.data.path()).unwrap();
        register_tables(&ctx, &data, &TABLES.map(String::from)).await?;
        Ok(ctx)
    }
}

/// A few files of a few row groups, some of them empty.
fn write_table(rng: &mut Rng, dir: &Path) -> Result<()> {
    create_dir(dir)?;
    // Few keys make large groups, and joins of many rows to many.
    let keys = *rng.choice(&[1, 10, 1000]).unwrap();
    let nulls = *rng.choice(&[0.0, 0.1, 0.9]).unwrap();
    for file in 0..rng.usize(1..=4) {
        let rows = *rng.choice(&[0, 1, 50, 300]).unwrap();
        let batch = rows_of(rng, rows, keys, nulls)?;
        write_file(&dir.join(format!("{file}.parquet")), &batch)?;
    }
    Ok(())
}

fn write_file(path: &Path, rows: &RecordBatch) -> Result<()> {
    let mut writer = ArrowWriter::try_new(File::create(path)?, rows.schema(), None)?;
    let row_group = rows.num_rows().div_ceil(3).max(1);
    for start in (0..rows.num_rows()).step_by(row_group) {
        writer.write(&rows.slice(start, row_group.min(rows.num_rows() - start)))?;
        writer.flush()?;
    }
    writer.close()?;
    Ok(())
}

fn rows_of(rng: &mut Rng, rows: usize, keys: i64, nulls: f64) -> Result<RecordBatch> {
    let mut ints = |below: i64| -> Vec<Option<i64>> {
        (0..rows)
            .map(|_| (rng.f64() >= nulls).then(|| rng.i64(0..below)))
            .collect()
    };
    // Half of the keys are 0, so one task of a shuffle has most of the rows.
    let k = ints(keys * 2)
        .into_iter()
        .map(|k| k.map(|k| if k < keys { 0 } else { k - keys }));
    let k = Int64Array::from_iter(k);
    let g = Int64Array::from(ints(4));
    let v = Decimal128Array::from_iter(ints(1_000_000).into_iter().map(|v| v.map(i128::from)))
        .with_precision_and_scale(12, 2)?;
    // Long enough that Arrow's string views don't hold them inline.
    let s = ints(20)
        .into_iter()
        .map(|s| s.map(|s| format!("{}-{s}", "string".repeat(s as usize % 4))));
    let s = StringArray::from_iter(s);
    let d = Date32Array::from_iter(ints(30).into_iter().map(|d| d.map(|d| d as i32)));
    let columns: [ArrayRef; 5] = [
        Arc::new(k),
        Arc::new(g),
        Arc::new(v),
        Arc::new(s),
        Arc::new(d),
    ];
    Ok(RecordBatch::try_from_iter_with_nullable(
        COLUMNS.into_iter().zip(columns).map(|(n, c)| (n, c, true)),
    )?)
}

/// A query with one right answer, and whether its rows' order is part of it.
fn query(rng: &mut Rng) -> (String, bool) {
    let rows = relation(rng, 2);
    let sql = match rng.u8(0..4) {
        0 => format!("SELECT * FROM {rows} t"),
        // Ordered by every column, so that the same rows are always the top.
        1 => {
            let limit = rng.usize(0..40);
            let sql = format!("SELECT * FROM {rows} t ORDER BY k, g, v, s, d LIMIT {limit}");
            return (sql, true);
        }
        2 => format!("SELECT {} FROM {rows} t", aggregates(rng)),
        _ => {
            let by = rng.choose_multiple(["k", "g", "s", "d"], rng.clone().usize(1..=3));
            let by = by.join(", ");
            format!(
                "SELECT {by}, {} FROM {rows} t GROUP BY {by}",
                aggregates(rng)
            )
        }
    };
    (sql, false)
}

fn aggregates(rng: &mut Rng) -> String {
    let all = [
        "count(*)",
        "count(k)",
        "sum(v)",
        "min(s)",
        "max(d)",
        "avg(v)",
        "count(DISTINCT g)",
    ];
    let count = rng.usize(1..=3);
    rng.choose_multiple(all, count).join(", ")
}

/// Rows with [`COLUMNS`], from joins and unions nested up to `depth` deep.
fn relation(rng: &mut Rng, depth: usize) -> String {
    match rng.u8(0..if depth == 0 { 1 } else { 5 }) {
        0 => {
            let table = rng.choice(TABLES).unwrap();
            let filter = rng.choice(["", " WHERE g < 2", " WHERE k > 0", " WHERE s IS NULL"]);
            format!("(SELECT * FROM {table}{})", filter.unwrap())
        }
        1 => {
            let (l, r) = (relation(rng, depth - 1), relation(rng, depth - 1));
            format!("(SELECT * FROM {l} UNION ALL SELECT * FROM {r})")
        }
        // Its top rows are gathered from every task that has some, for the
        // stage that reads them.
        2 => {
            let (rows, limit) = (relation(rng, depth - 1), rng.usize(0..40));
            format!("(SELECT * FROM {rows} t ORDER BY k, g, v, s, d LIMIT {limit})")
        }
        _ => {
            // On two columns, so that joining a few keys stays small.
            let (l, r) = (relation(rng, depth - 1), relation(rng, depth - 1));
            let on = "l.k = r.k AND l.d = r.d";
            let kinds = ["INNER", "LEFT", "RIGHT", "FULL", "LEFT SEMI", "LEFT ANTI"];
            let kind = *rng.choice(&kinds).unwrap();
            let columns = match kind {
                "LEFT SEMI" | "LEFT ANTI" => "l.*",
                "RIGHT" => "r.k, r.g, l.v, l.s, r.d",
                _ => "l.k, r.g, r.v, l.s, l.d",
            };
            format!("(SELECT {columns} FROM {l} l {kind} JOIN {r} r ON {on})")
        }
    }
}
