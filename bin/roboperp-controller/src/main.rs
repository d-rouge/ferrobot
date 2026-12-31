#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::todo,
    clippy::unimplemented,
    clippy::indexing_slicing
)]

//! `roboperp-controller`: configuration, wiring and lifecycle.
//!
//! ```text
//! roboperp-controller migrate
//! roboperp-controller --state-dir DIR [--bot PATH] [--listen ADDR]
//!     [--max-lighter-bots N] [--max-hyperliquid-bots N] [--hyperliquid-testnet-url URL]
//!     [--backtest-dir DIR] [--backtest-jobs N] [--backtest-memory-mib N]
//! roboperp-controller backtests --backtest-dir DIR [--bot PATH]
//!     [--backtest-jobs N] [--backtest-memory-mib N]
//! ```
//!
//! The last form only runs backtests from the queue: no bots, no API and no
//! token. Start the controller with `--backtest-jobs 0` to leave them to it.

use roboperp_controller::api::{router, MIN_TOKEN_LENGTH};
use roboperp_controller::backtests::{runner::Runner, Backtests};
use roboperp_controller::exchange::Exchange;
use roboperp_controller::launch::{Catalog, Config, Source, Timing};
use roboperp_controller::store::{migrate, Store};
use roboperp_controller::supervisor::Supervisor;
use secrecy::{ExposeSecret, SecretString};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;
use std::{env, fs};
use tokio::net::TcpListener;
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::watch;
use tokio::task::JoinHandle;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Bots cost far more REST requests than connections: at a common candle close
/// each one asks for two or three histories, and Lighter allows 60 requests a
/// minute and 50 connections from one address.
const DEFAULT_LIGHTER_BOTS: usize = 10;
const MAX_LIGHTER_BOTS: usize = 50;
/// Hyperliquid allows a request weight of 1,200 a minute from one address. A bot
/// at rest spends about 150, and an entry 300 at once.
const DEFAULT_HYPERLIQUID_BOTS: usize = 3;
const MAX_HYPERLIQUID_BOTS: usize = 4;
/// Backtests of the same worker that run together. Bots need the rest.
const MAX_BACKTEST_JOBS: usize = 2;
const DEFAULT_BACKTEST_MEMORY_MIB: u64 = 1024;
/// How often an idle worker looks at the queue.
const QUEUE_POLL: Duration = Duration::from_secs(2);

/// Read a one-line secret from `NAME` or from the file in `NAME_FILE`.
fn secret(name: &str) -> Result<SecretString> {
    let value = match (env::var(name), env::var_os(format!("{name}_FILE"))) {
        (Ok(_), Some(_)) => return Err(format!("set only one of {name} and {name}_FILE").into()),
        (Ok(value), None) => value,
        (_, Some(path)) => {
            fs::read_to_string(path).map_err(|_| format!("could not read {name}_FILE"))?
        }
        _ => return Err(format!("{name} or {name}_FILE is required").into()),
    };
    let value = value.trim();
    if value.is_empty() || value.contains(['\r', '\n']) {
        return Err(format!("{name} must be a single nonempty line").into());
    }
    Ok(SecretString::new(value.to_owned()))
}

/// Like `secret`, for one that may be absent.
fn optional_secret(name: &str) -> Result<Option<SecretString>> {
    let set = |name: &str| env::var_os(name).is_some();
    if set(name) || set(&format!("{name}_FILE")) {
        return secret(name).map(Some);
    }
    Ok(None)
}

/// Both secrets of the exchange bots, or neither: paper needs none.
fn exchange(options: &Options, state_dir: &Path) -> Result<Option<Exchange>> {
    let key = optional_secret("ROBOPER_CONTROLLER_KEY")?;
    let database = optional_secret("ROBOPER_BOT_DATABASE_URL")?;
    match (key, database) {
        (Some(key), Some(database)) => Ok(Some(Exchange::new(
            &key,
            database,
            options.hyperliquid_url.clone(),
            options.max_hyperliquid_bots,
            state_dir,
        )?)),
        (None, None) => Ok(None),
        _ => Err("set both ROBOPER_CONTROLLER_KEY and ROBOPER_BOT_DATABASE_URL, or neither".into()),
    }
}

struct Options {
    listen: String,
    state_dir: Option<PathBuf>,
    program: PathBuf,
    max_lighter_bots: usize,
    max_hyperliquid_bots: usize,
    hyperliquid_url: Option<String>,
    backtest_dir: Option<PathBuf>,
    backtest_jobs: usize,
    backtest_memory_mib: u64,
}

fn options(args: &[String]) -> Result<Options> {
    let mut listen = "127.0.0.1:8090".to_owned();
    let mut state_dir = None;
    let mut program = env::current_exe()?.with_file_name("roboperp-bot");
    let mut max_lighter_bots = DEFAULT_LIGHTER_BOTS;
    let mut max_hyperliquid_bots = DEFAULT_HYPERLIQUID_BOTS;
    let mut hyperliquid_url = None;
    let mut backtest_dir = None;
    let mut backtest_jobs = 1;
    let mut backtest_memory_mib = DEFAULT_BACKTEST_MEMORY_MIB;
    let mut args = args.iter();
    while let Some(flag) = args.next() {
        let value = args.next().ok_or_else(|| format!("{flag} needs a value"))?;
        match flag.as_str() {
            "--listen" => listen.clone_from(value),
            "--state-dir" => state_dir = Some(PathBuf::from(value)),
            "--bot" => program = PathBuf::from(value),
            "--max-lighter-bots" => max_lighter_bots = value.parse()?,
            "--max-hyperliquid-bots" => max_hyperliquid_bots = value.parse()?,
            "--hyperliquid-testnet-url" => hyperliquid_url = Some(value.clone()),
            "--backtest-dir" => backtest_dir = Some(PathBuf::from(value)),
            "--backtest-jobs" => backtest_jobs = value.parse()?,
            "--backtest-memory-mib" => backtest_memory_mib = value.parse()?,
            _ => return Err(format!("unknown option {flag}").into()),
        }
    }
    if !(1..=MAX_HYPERLIQUID_BOTS).contains(&max_hyperliquid_bots) {
        let range = format!("between 1 and {MAX_HYPERLIQUID_BOTS}");
        return Err(format!("--max-hyperliquid-bots must be {range}").into());
    }
    if !(1..=MAX_LIGHTER_BOTS).contains(&max_lighter_bots) {
        return Err(format!("--max-lighter-bots must be between 1 and {MAX_LIGHTER_BOTS}").into());
    }
    if backtest_jobs > MAX_BACKTEST_JOBS {
        return Err(format!("--backtest-jobs must be at most {MAX_BACKTEST_JOBS}").into());
    }
    // Bots run in their own directory, so relative paths would break.
    let program = std::path::absolute(program)?;
    if !program.is_file() {
        return Err(format!("no bot executable at {}", program.display()).into());
    }
    let absolute = |dir: Option<PathBuf>| dir.map(std::path::absolute).transpose();
    Ok(Options {
        listen,
        state_dir: absolute(state_dir)?,
        program,
        max_lighter_bots,
        max_hyperliquid_bots,
        hyperliquid_url,
        backtest_dir: absolute(backtest_dir)?,
        backtest_jobs,
        backtest_memory_mib,
    })
}

/// A second controller would launch every bot twice.
fn lock(state_dir: &Path) -> Result<fs::File> {
    fs::create_dir_all(state_dir)?;
    let file = fs::File::create(state_dir.join("controller.lock"))?;
    file.try_lock()
        .map_err(|error| format!("the state directory is in use: {error}"))?;
    Ok(file)
}

async fn store() -> Result<Store> {
    let database = secret("ROBOPER_CONTROLLER_DATABASE_URL")?;
    let store = Store::new(database.expose_secret())?;
    store.check_schema().await?;
    Ok(store)
}

/// Resolves when the process is asked to end.
fn ending() -> Result<impl Future<Output = ()>> {
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    })
}

struct Workers {
    stop: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl Workers {
    fn start(backtests: &Arc<Backtests>, options: &Options, dir: &Path) -> Self {
        let (stop, stopped) = watch::channel(false);
        let program = options.program.clone();
        let runner = Arc::new(Runner::new(program, dir, options.backtest_memory_mib));
        let tasks = (0..options.backtest_jobs)
            .map(|_| {
                let work = backtests
                    .clone()
                    .work(runner.clone(), QUEUE_POLL, stopped.clone());
                tokio::spawn(work)
            })
            .collect();
        Self { stop, tasks }
    }

    /// Return the running jobs to the queue.
    async fn stop(self) {
        self.stop.send_replace(true);
        for task in self.tasks {
            let _ = task.await;
        }
    }
}

/// Only take jobs from the queue. Bots and their keys stay elsewhere.
async fn work(options: Options) -> Result<()> {
    let dir = options
        .backtest_dir
        .clone()
        .ok_or("--backtest-dir is required")?;
    if options.state_dir.is_some() || options.backtest_jobs == 0 {
        return Err("`backtests` takes no --state-dir and needs a job to run".into());
    }
    let store = store().await?;
    let ending = ending()?;
    let backtests = Backtests::new(store, Catalog::new(Source::Lighter));
    let workers = Workers::start(&backtests, &options, &dir);
    eprintln!("backtest worker ready, {} at a time", options.backtest_jobs);
    ending.await;
    workers.stop().await;
    Ok(())
}

async fn serve(options: Options) -> Result<()> {
    let token = secret("ROBOPER_CONTROLLER_TOKEN")?;
    if token.expose_secret().len() < MIN_TOKEN_LENGTH {
        return Err(format!(
            "ROBOPER_CONTROLLER_TOKEN needs {MIN_TOKEN_LENGTH} characters or more"
        )
        .into());
    }
    let state_dir = options.state_dir.clone().ok_or("--state-dir is required")?;
    let exchange = exchange(&options, &state_dir)?;
    let _lock = lock(&state_dir)?;
    let store = store().await?;
    if let Some(exchange) = &exchange {
        exchange.check(&store).await?;
    }
    // Subscribed before the first launch, so a signal always stops the bots.
    let ending = ending()?;
    let listener = TcpListener::bind(&options.listen).await?;
    let backtests = Backtests::new(store.clone(), Catalog::new(Source::Lighter));
    // Not a valid bot ID, so it never meets the directory of a bot.
    let backtest_dir = options
        .backtest_dir
        .clone()
        .unwrap_or_else(|| state_dir.join("backtests"));
    let workers = Workers::start(&backtests, &options, &backtest_dir);
    let config = Config {
        program: options.program,
        state_dir,
        max_lighter_bots: options.max_lighter_bots,
        timing: Timing::default(),
        catalog: Catalog::new(Source::Lighter),
        exchange,
    };
    let supervisor = Supervisor::new(config, store);
    let restored = supervisor
        .restore()
        .await
        .map_err(|error| format!("read the saved bots: {error:?}"))?;
    eprintln!(
        "controller listening on {}, {restored} bots to restore",
        listener.local_addr()?
    );
    let auditing = supervisor.clone();
    let audits = tokio::spawn(async move { auditing.audit_daily().await });
    let app = router(supervisor.clone(), backtests, token.expose_secret());
    let served = axum::serve(listener, app)
        .with_graceful_shutdown(ending)
        .await;
    audits.abort();
    tokio::join!(workers.stop(), supervisor.shutdown());
    Ok(served?)
}

fn run() -> Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    if args.first().map(String::as_str) == Some("migrate") {
        let uri = secret("ROBOPER_DATABASE_MIGRATION_URL")?;
        // The controller reads the tables of the bots, which own their schema.
        let bot = env::current_exe()?.with_file_name("roboperp-bot");
        if !std::process::Command::new(bot)
            .arg("migrate")
            .status()?
            .success()
        {
            return Err("the schema of the bots was not updated".into());
        }
        runtime.block_on(migrate(uri.expose_secret()))?;
        eprintln!("controller schema is up to date");
        return Ok(());
    }
    if let Some(("backtests", rest)) = args.split_first().map(|(name, rest)| (name.as_str(), rest))
    {
        return runtime.block_on(work(options(rest)?));
    }
    runtime.block_on(serve(options(&args)?))
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("controller failed: {error}");
            ExitCode::FAILURE
        }
    }
}
