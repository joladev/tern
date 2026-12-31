mod applier;
mod feed;
mod http;
mod refresh;
mod replica;
mod score;
mod sources;
mod syslog;
mod telemetry;
mod triggers;

use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use clap::{Args, Parser, Subcommand, ValueEnum};
use jiff::SignedDuration;
use store::Store;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;
use types::{Did, Input};

use applier::Applier;
use feed::Feed;
use refresh::Refresh;
use sources::Source;
use sources::appview::Appview;
use sources::slingshot::{SlingshotIdentity, SlingshotProfile};
use telemetry::Exporter;
use triggers::backfill::Backfill;
use triggers::jetstream::Jetstream;
use triggers::labeler::Labeler;
use triggers::stale::Stale;

use crate::http::{HttpState, MetricsState};
use crate::replica::Replica;

#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const APPLY_QUEUE_SIZE: usize = 1024;
const JETSTREAM_QUEUE_SIZE: usize = 10_000;
const REPLICA_QUEUE_SIZE: usize = 10_000;
const LABELER_QUEUE_SIZE: usize = 1_000;
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const HTTP_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Parser)]
#[command(about)]
struct Cli {
    #[arg(long, env = "TERN_DATA_DIR", default_value = "/data")]
    data_dir: PathBuf,
    #[arg(long, env = "TERN_LOG_FORMAT", value_enum, default_value_t = LogFormat::Text)]
    log_format: LogFormat,
    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, ValueEnum)]
enum LogFormat {
    Text,
    Json,
}

#[derive(Subcommand)]
enum Command {
    Serve(Box<ServeArgs>),
    Rebuild,
    Snapshot,
    Health {
        #[arg(long, env = "TERN_BIND", default_value = "0.0.0.0:3000")]
        bind: SocketAddr,
    },
}

#[derive(Args)]
struct ServeArgs {
    #[arg(long, env = "TERN_BIND", default_value = "0.0.0.0:3000")]
    bind: SocketAddr,
    #[arg(long, env = "TERN_METRICS_BIND", default_value = "0.0.0.0:9000")]
    metrics_bind: SocketAddr,
    #[arg(
        long,
        env = "TERN_JETSTREAM_URL",
        default_value = "wss://jetstream.us-east.bsky.network"
    )]
    jetstream_url: String,
    #[arg(
        long,
        env = "TERN_SLINGSHOT_URL",
        default_value = "https://slingshot.cove.town"
    )]
    slingshot_url: String,
    #[arg(
        long,
        env = "TERN_SLINGSHOT_CONCURRENCY",
        default_value_t = 64,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    slingshot_concurrency: u64,
    #[arg(
        long,
        env = "TERN_USER_AGENT",
        default_value = "tern (https://tangled.org/jola.dev/tern)"
    )]
    user_agent: String,
    #[arg(long, env = "TERN_BACKFILL")]
    backfill: bool,
    #[arg(
        long,
        env = "TERN_HUBBLE_URL",
        default_value = "https://hubble.microcosm.blue"
    )]
    hubble_url: String,
    #[arg(
        long,
        env = "TERN_APPVIEW_URL",
        default_value = "https://public.api.bsky.app"
    )]
    appview_url: String,
    #[arg(long, env = "TERN_RELAY_URL", default_value = "https://bsky.network")]
    relay_url: String,
    #[arg(
        long,
        env = "TERN_APPVIEW_CONCURRENCY",
        default_value_t = 16,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    appview_concurrency: u64,
    #[arg(long, env = "TERN_REFRESH_AFTER", default_value = "168h")]
    refresh_after: SignedDuration,
    #[arg(
        long,
        env = "TERN_LABELERS",
        value_delimiter = ',',
        default_value = "did:plc:ar7c4by46qjdydhdevvrndac"
    )]
    labelers: Vec<Did>,
    #[arg(long, env = "TERN_PLC_URL", default_value = "https://plc.directory")]
    plc_url: String,
    #[arg(long, env = "TERN_PRIMARY_URL", default_value = None)]
    primary_url: Option<String>,
    #[arg(long, env = "TERN_SYSLOG_DESTINATION", default_value = None)]
    syslog_destination: Option<String>,
    #[arg(long, env = "TERN_SYSLOG_SOURCE_ID", default_value = None)]
    syslog_source_id: Option<String>,
    #[arg(long, env = "TERN_SYSLOG_TOKEN", default_value = None)]
    syslog_token: Option<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    init_logging(cli.log_format);
    match cli.command {
        Command::Serve(args) => serve(&cli.data_dir, *args).await,
        Command::Rebuild => rebuild(&cli.data_dir),
        Command::Snapshot => snapshot(),
        Command::Health { bind } => health(bind).await,
    }
}

fn init_logging(format: LogFormat) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let logs = tracing_subscriber::fmt().with_env_filter(filter);
    match format {
        LogFormat::Text => logs.init(),
        LogFormat::Json => logs.json().flatten_event(true).init(),
    }
}

async fn serve(data_dir: &Path, args: ServeArgs) -> anyhow::Result<()> {
    let store = open_store(data_dir)?;
    let (reader, index) = open_index(data_dir)?;
    let exporter = Arc::new(Exporter::install()?);
    let listener = tokio::net::TcpListener::bind(args.bind)
        .await
        .with_context(|| format!("failed to bind {}", args.bind))?;
    let metrics_listener = tokio::net::TcpListener::bind(args.metrics_bind)
        .await
        .with_context(|| format!("failed to bind {}", args.metrics_bind))?;

    tracing::info!(
        bind = %args.bind,
        metrics_bind = %args.metrics_bind,
        "listening"
    );

    let cancel = CancellationToken::new();
    let metrics_state = MetricsState {
        exporter,
        reader: reader.clone(),
        store: Arc::clone(&store),
    };
    let metrics_server = axum::serve(metrics_listener, http::metrics_router(metrics_state))
        .with_graceful_shutdown(cancel.clone().cancelled_owned());
    let shutdown = cancel.clone().cancelled_owned();

    let syslog = if let Some(syslog_destination) = args.syslog_destination.clone() {
        let sender = crate::syslog::Syslog::connect(
            &syslog_destination,
            args.syslog_source_id.clone(),
            args.syslog_token.clone(),
        )
        .await?;
        Some(Arc::new(sender))
    } else {
        None
    };

    let state = HttpState {
        reader,
        store: Arc::clone(&store),
        syslog,
    };
    let server = axum::serve(listener, http::router(state)).with_graceful_shutdown(shutdown);

    let (apply_queue, inbox) = mpsc::channel(APPLY_QUEUE_SIZE);
    let applier = Applier::new(Arc::clone(&store), index);

    let mut tasks = JoinSet::new();

    spawn_until_drained(&mut tasks, &cancel, applier.run(inbox));
    spawn_until_cancelled(&mut tasks, &cancel, async move {
        server.await.context("the HTTP server failed")
    });
    spawn_until_cancelled(&mut tasks, &cancel, async move {
        metrics_server.await.context("the metrics server failed")
    });

    if args.primary_url.is_some() {
        spawn_replica_tasks(&mut tasks, &cancel, &store, args, apply_queue)?;
    } else {
        spawn_primary_tasks(&mut tasks, &cancel, &store, args, apply_queue)?;
    }

    tokio::select! {
        result = shutdown_signal() => result?,
        () = cancel.cancelled() => {}
    }
    cancel.cancel();

    let mut first_error = None;
    while let Some(result) = tasks.join_next().await {
        if let Err(err) = result.context("a task panicked")? {
            first_error.get_or_insert(err);
        }
    }

    first_error.map_or(Ok(()), Err)
}

fn rebuild(data_dir: &Path) -> anyhow::Result<()> {
    let store = open_store(data_dir)?;
    let (_reader, index) = open_index(data_dir)?;
    Applier::new(store, index).rebuild()
}

fn snapshot() -> anyhow::Result<()> {
    for path in store::snapshots::write_missing()? {
        tracing::info!(path = %path.display(), "wrote a snapshot file");
    }
    Ok(())
}

async fn health(bind: SocketAddr) -> anyhow::Result<()> {
    let url = format!("http://{}/xrpc/_health", reachable(bind));
    let response = reqwest::Client::new()
        .get(url)
        .timeout(HTTP_TIMEOUT)
        .send()
        .await?;
    response.error_for_status()?;
    Ok(())
}

fn reachable(bind: SocketAddr) -> SocketAddr {
    if !bind.ip().is_unspecified() {
        return bind;
    }
    let loopback = match bind {
        SocketAddr::V4(_) => IpAddr::V4(Ipv4Addr::LOCALHOST),
        SocketAddr::V6(_) => IpAddr::V6(Ipv6Addr::LOCALHOST),
    };
    SocketAddr::new(loopback, bind.port())
}

fn open_store(data_dir: &Path) -> anyhow::Result<Arc<Store>> {
    let store = Store::open(&data_dir.join("store")).context("failed to open the account store")?;
    Ok(Arc::new(store))
}

fn open_index(data_dir: &Path) -> anyhow::Result<(search::Reader, search::Writer)> {
    search::open(&data_dir.join("index")).context("failed to open the search index")
}

fn spawn_primary_tasks(
    tasks: &mut JoinSet<anyhow::Result<()>>,
    cancel: &CancellationToken,
    store: &Arc<Store>,
    args: ServeArgs,
    apply_queue: mpsc::Sender<Vec<Input>>,
) -> anyhow::Result<()> {
    let cursor = store.jetstream_position()?;
    tracing::info!(?cursor, "starting");
    let http_client = reqwest::Client::builder()
        .user_agent(&args.user_agent)
        .connect_timeout(HTTP_CONNECT_TIMEOUT)
        .timeout(HTTP_TIMEOUT)
        .build()
        .context("failed to create the HTTP client")?;

    let slingshot = slingshot::Client::new(&args.user_agent, args.slingshot_url)?;
    let appview = appview::Client::new(&args.user_agent, args.appview_url)?;
    let relay = relay::Client::new(&args.user_agent, args.relay_url)?;
    let slingshot_concurrency = args.slingshot_concurrency as usize;
    let sources: Vec<Box<dyn Source>> = vec![
        Box::new(SlingshotIdentity {
            client: slingshot.clone(),
            concurrency: slingshot_concurrency,
        }),
        Box::new(SlingshotProfile {
            client: slingshot,
            concurrency: slingshot_concurrency,
        }),
        Box::new(Appview {
            appview_client: appview,
            concurrency: args.appview_concurrency as usize,
            relay_client: relay,
        }),
    ];

    let mut labelers = Vec::new();
    for did in args.labelers {
        let cursor = store.labeler_position(&did)?.unwrap_or(0);
        let subscription = labeler::subscribe(
            http_client.clone(),
            args.plc_url.clone(),
            did.clone(),
            cursor,
            LABELER_QUEUE_SIZE,
        );
        labelers.push(Labeler {
            labeler: did,
            subscription,
            store: Arc::clone(store),
        });
    }
    let backfill = Backfill {
        hubble: hubble::Client::new(http_client, args.hubble_url),
        store: Arc::clone(store),
        enabled: args.backfill,
    };
    let jetstream = Jetstream {
        subscription: jetstream::subscribe(args.jetstream_url, cursor, JETSTREAM_QUEUE_SIZE),
        store: Arc::clone(store),
    };
    let stale = Stale {
        store: Arc::clone(store),
        stale_after: args.refresh_after,
    };
    let refresh = Refresh {
        store: Arc::clone(store),
        sources,
        batches: apply_queue.clone(),
    };
    let feed = Feed {
        store: Arc::clone(store),
        batches: apply_queue.clone(),
    };

    spawn_finite(tasks, cancel, backfill.run());
    spawn_until_cancelled(tasks, cancel, jetstream.run());
    spawn_until_cancelled(tasks, cancel, stale.run());
    spawn_until_cancelled(tasks, cancel, refresh.run());
    spawn_until_cancelled(tasks, cancel, feed.run());
    for labeler in labelers {
        spawn_until_cancelled(tasks, cancel, labeler.run());
    }

    Ok(())
}

fn spawn_replica_tasks(
    tasks: &mut JoinSet<anyhow::Result<()>>,
    cancel: &CancellationToken,
    store: &Arc<Store>,
    args: ServeArgs,
    apply_queue: mpsc::Sender<Vec<Input>>,
) -> anyhow::Result<()> {
    let position = store.replication_log_position();
    let primary_url = args.primary_url.context("primary URL not set")?;

    let subscription = replication::subscribe(primary_url, position, REPLICA_QUEUE_SIZE);
    let replica = Replica {
        subscription,
        changes: apply_queue.clone(),
    };

    spawn_until_cancelled(tasks, cancel, replica.run());

    Ok(())
}

fn spawn_until_cancelled(
    tasks: &mut JoinSet<anyhow::Result<()>>,
    cancel: &CancellationToken,
    task: impl Future<Output = anyhow::Result<()>> + Send + 'static,
) {
    let cancel = cancel.clone();
    tasks.spawn(async move {
        let _stop_others = cancel.clone().drop_guard();
        cancel.run_until_cancelled(task).await.unwrap_or(Ok(()))
    });
}

fn spawn_finite(
    tasks: &mut JoinSet<anyhow::Result<()>>,
    cancel: &CancellationToken,
    task: impl Future<Output = anyhow::Result<()>> + Send + 'static,
) {
    let cancel = cancel.clone();
    tasks.spawn(async move {
        let result = cancel.run_until_cancelled(task).await.unwrap_or(Ok(()));
        if result.is_err() {
            cancel.cancel();
        }
        result
    });
}

fn spawn_until_drained(
    tasks: &mut JoinSet<anyhow::Result<()>>,
    cancel: &CancellationToken,
    task: impl Future<Output = anyhow::Result<()>> + Send + 'static,
) {
    let cancel = cancel.clone();
    tasks.spawn(async move {
        let _stop_others = cancel.drop_guard();
        task.await
    });
}

async fn shutdown_signal() -> anyhow::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut terminate = signal(SignalKind::terminate()).context("failed to listen for SIGTERM")?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => {
            result.context("failed to listen for Ctrl-C")
        }
        _ = terminate.recv() => Ok(()),
    }
}
