//! Code that runs once per environment, after a deploy: data fixes, backfills, seeding new
//! settings. Each operation runs once, in name order, inline or on the queue, and an
//! `operations` table records what already ran.
//!
//! A take on timokoerber/laravel-one-time-operations. Rust has no operation files to discover,
//! so the app lists its operations in code.

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use laravel::config::{Config, Env};
use laravel::console::{Console, clap};
use laravel::container::Registrar;
use laravel::foundation::ServiceProvider;
use laravel::model::{create, model};
use laravel::queue::{Attempt, Queueable, job};
use laravel::time::Timestamp;

type Run = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = laravel::Result<()>> + Send>> + Send + Sync>;

/// Code that runs once. The name is unique and sets the order: prefix it with a date
/// (`2026_12_12_120000_backfill_slugs`) like a migration.
#[derive(Clone)]
pub struct Operation {
    pub name: String,
    /// Runs inline in `operations:process`; otherwise it's dispatched as a job, as in PHP.
    pub sync: bool,
    /// Queue of the job, default `ONE_TIME_OPERATIONS_QUEUE`.
    pub queue: Option<String>,
    /// `operations:process --tag=x` runs only the operations tagged `x`.
    pub tag: Option<String>,
    run: Run,
}

impl fmt::Debug for Operation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Operation")
            .field("name", &self.name)
            .field("sync", &self.sync)
            .field("queue", &self.queue)
            .field("tag", &self.tag)
            .finish_non_exhaustive()
    }
}

impl Operation {
    /// `Operation::new("2026_12_12_backfill", async || { ...; Ok(()) })`.
    pub fn new<F, Fut>(name: impl Into<String>, run: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = laravel::Result<()>> + Send + 'static,
    {
        Self {
            name: name.into(),
            sync: false,
            queue: None,
            tag: None,
            run: Arc::new(move || Box::pin(run())),
        }
    }

    /// Run it inline instead of queueing it.
    #[must_use]
    pub const fn sync(mut self) -> Self {
        self.sync = true;
        self
    }

    #[must_use]
    pub fn on_queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = Some(queue.into());
        self
    }

    #[must_use]
    pub fn tag(mut self, tag: impl Into<String>) -> Self {
        self.tag = Some(tag.into());
        self
    }

    /// Runs the operation's code now, without recording it.
    ///
    /// # Errors
    ///
    /// The operation's own error.
    pub async fn run(&self) -> laravel::Result<()> {
        (self.run)().await
    }
}

/// `operations.dispatched` values.
pub const ASYNC: &str = "async";
pub const SYNC: &str = "sync";

/// A row of the `operations` table: an operation that ran (or was queued).
#[model(table = "operations")]
pub struct Record {
    pub id: i64,
    pub name: String,
    pub dispatched: String,
    pub processed_at: Option<Timestamp>,
}

/// The app's operations and where async ones are queued.
#[derive(Debug, Clone, Default)]
pub struct OperationsConfig {
    pub operations: Vec<Operation>,
    /// `ONE_TIME_OPERATIONS_QUEUE_CONNECTION`, default the app's.
    pub connection: Option<String>,
    /// `ONE_TIME_OPERATIONS_QUEUE`, default the connection's.
    pub queue: Option<String>,
}

fn config() -> OperationsConfig {
    laravel::config::config()
        .section::<OperationsConfig>()
        .clone()
}

/// The operation named `name`.
#[must_use]
pub fn operation(name: &str) -> Option<Operation> {
    config().operations.into_iter().find(|o| o.name == name)
}

/// The status of an operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// Listed, never ran.
    Pending,
    /// Listed and ran.
    Processed,
    /// Ran, no longer listed.
    Disposed,
}

impl Status {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Processed => "processed",
            Self::Disposed => "disposed",
        }
    }
}

/// An operation with its status and, once it ran, its last record.
#[derive(Debug, Clone)]
pub struct State {
    pub name: String,
    pub status: Status,
    pub record: Option<Record>,
}

/// Every operation, listed or disposed, by name.
///
/// # Errors
///
/// Fails when the query fails.
pub async fn states() -> laravel::Result<Vec<State>> {
    let mut last: BTreeMap<String, Record> = BTreeMap::new();
    for record in Record::query().order_by(Record::id).get().await? {
        last.insert(record.name.clone(), record);
    }
    let listed = config().operations;
    let mut states: Vec<State> = listed
        .iter()
        .map(|op| {
            let record = last.get(&op.name).cloned();
            State {
                name: op.name.clone(),
                status: if record.is_some() {
                    Status::Processed
                } else {
                    Status::Pending
                },
                record,
            }
        })
        .collect();
    states.extend(
        last.into_iter()
            .filter(|(name, _)| !listed.iter().any(|op| &op.name == name))
            .map(|(name, record)| State {
                name,
                status: Status::Disposed,
                record: Some(record),
            }),
    );
    states.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(states)
}

/// What [`process`] runs and how.
#[derive(Debug, Clone, Default)]
pub struct Options {
    /// Run only this operation, even if it already ran.
    pub name: Option<String>,
    /// Run only pending operations with one of these tags.
    pub tags: Vec<String>,
    /// Run every operation inline.
    pub sync: bool,
    /// Queue every operation.
    pub r#async: bool,
    /// Run without recording: the operations stay pending.
    pub test: bool,
}

/// Runs the pending operations in name order (or `options.name`) and returns the names it ran or
/// queued. An inline operation is recorded after it succeeds, so a failed one stays pending; a
/// queued one is recorded when it's dispatched, as in PHP. It stops at the first error.
///
/// # Errors
///
/// An unknown `options.name`, an operation's error, or a database or queue failure. The names
/// done before the error are lost with it: the records tell what ran.
pub async fn process(options: &Options) -> laravel::Result<Vec<String>> {
    let config = config();
    let run: Vec<Operation> = match &options.name {
        Some(name) => vec![
            operation(name)
                .ok_or_else(|| laravel::Error::msg(format!("unknown one-time operation {name}")))?,
        ],
        None => {
            let pending: Vec<String> = states()
                .await?
                .into_iter()
                .filter(|s| s.status == Status::Pending)
                .map(|s| s.name)
                .collect();
            let mut ops: Vec<Operation> = config
                .operations
                .iter()
                .filter(|op| pending.contains(&op.name))
                .filter(|op| {
                    options.tags.is_empty()
                        || op.tag.as_ref().is_some_and(|t| options.tags.contains(t))
                })
                .cloned()
                .collect();
            ops.sort_by(|a, b| a.name.cmp(&b.name));
            ops
        }
    };
    let mut done = Vec::new();
    for op in run {
        let sync = (op.sync || options.sync) && !options.r#async;
        if sync {
            op.run()
                .await
                .map_err(|e| laravel::Error::msg(format!("{}: {e}", op.name)))?;
        }
        if !options.test {
            create!(Record {
                name: op.name.clone(),
                dispatched: if sync { SYNC } else { ASYNC },
                processed_at: Some(Timestamp::now()),
            })
            .await?;
        }
        if !sync {
            let mut pending = laravel::queue::dispatch(ProcessOperationJob {
                name: op.name.clone(),
            });
            if let Some(connection) = &config.connection {
                pending = pending.on_connection(connection.clone());
            }
            if let Some(queue) = op.queue.as_ref().or(config.queue.as_ref()) {
                pending = pending.on_queue(queue.clone());
            }
            pending.await?;
        }
        done.push(op.name);
    }
    Ok(done)
}

/// Runs a queued operation.
#[derive(Queueable)]
pub struct ProcessOperationJob {
    pub name: String,
}

#[job(name = "one-time-operations.process")]
impl ProcessOperationJob {
    async fn handle(self, attempt: &Attempt) -> laravel::Result<()> {
        let Some(op) = operation(&self.name) else {
            attempt.fail(laravel::Error::msg(format!(
                "unknown one-time operation {}",
                self.name
            )));
            return Ok(());
        };
        op.run().await
    }
}

/// `operations:process [name] [--sync] [--async] [--test] [--tag=a,b]`.
#[derive(clap::Parser)]
#[command(
    name = "operations:process",
    about = "Run the pending one-time operations"
)]
pub struct ProcessCommand {
    /// Run only this operation, even if it already ran.
    name: Option<String>,
    /// Run every operation inline.
    #[arg(long, conflicts_with = "async")]
    sync: bool,
    /// Queue every operation.
    #[arg(long = "async")]
    r#async: bool,
    /// Run without recording the operations.
    #[arg(long)]
    test: bool,
    /// Run only the operations with these comma-separated tags.
    #[arg(long, value_delimiter = ',')]
    tag: Vec<String>,
}

#[laravel::console::command]
impl ProcessCommand {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let done = process(&Options {
            name: self.name,
            tags: self.tag,
            sync: self.sync,
            r#async: self.r#async,
            test: self.test,
        })
        .await?;
        if done.is_empty() {
            console.info("No operations to process.");
        }
        for name in done {
            console.info(format!("Processed {name}"));
        }
        Ok(())
    }
}

/// `operations:show [pending|processed|disposed...]`.
#[derive(clap::Parser)]
#[command(
    name = "operations:show",
    about = "List the one-time operations and their status"
)]
pub struct ShowCommand {
    /// Show only pending, processed or disposed operations.
    status: Vec<String>,
}

#[laravel::console::command]
impl ShowCommand {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        let rows: Vec<State> = states()
            .await?
            .into_iter()
            .filter(|s| {
                self.status.is_empty() || self.status.iter().any(|x| x == s.status.as_str())
            })
            .collect();
        if rows.is_empty() {
            console.info("No operations found.");
        }
        for s in rows {
            let (dispatched, at) = s.record.map_or((String::new(), String::new()), |r| {
                (
                    r.dispatched,
                    r.processed_at.map(|t| t.to_string()).unwrap_or_default(),
                )
            });
            console.info(format!(
                "{} | {} | {dispatched} | {at}",
                s.name,
                s.status.as_str()
            ));
        }
        Ok(())
    }
}

/// Registers the `operations` migration, `operations:process` and `operations:show`.
#[derive(Default)]
pub struct OneTimeOperationsServiceProvider {
    operations: Vec<Operation>,
}

impl OneTimeOperationsServiceProvider {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds an operation.
    ///
    /// # Panics
    ///
    /// Panics when another operation has the same name.
    #[must_use]
    pub fn operation(mut self, operation: Operation) -> Self {
        assert!(
            !self.operations.iter().any(|o| o.name == operation.name),
            "one-time operation {} is listed twice",
            operation.name
        );
        self.operations.push(operation);
        self
    }
}

impl ServiceProvider for OneTimeOperationsServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.set(OperationsConfig {
            operations: self.operations.clone(),
            connection: env.get("ONE_TIME_OPERATIONS_QUEUE_CONNECTION"),
            queue: env.get("ONE_TIME_OPERATIONS_QUEUE"),
        });
    }

    fn register(&self, app: &mut Registrar) {
        app.migrations().add(migrations());
        app.commands().add::<ProcessCommand>();
        app.commands().add::<ShowCommand>();
    }
}

laravel::db::migrations!(fn migrations = "database/migrations");
