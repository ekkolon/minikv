//! Command-line entry point for the coordinator and offline maintenance.

use clap::Parser;
use minikv_core::{
    AppState, KeyLock, build_volume_client, rebalance_all, rebuild_all,
    storage::{leveldb, sqlite::SqliteStore},
};
use minikv_server::{
    Error,
    cli::{Cli, Command, CommonArgs, validate_common, validate_server},
    cluster::Cluster,
    http::{build_router, cluster_router},
};
use std::{io::Write, net::SocketAddr, process::ExitCode, sync::Arc};
use tracing::info;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse().command).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("minikv: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run(command: Command) -> Result<(), Error> {
    let verbose = matches!(&command, Command::Server(args) if args.verbose);
    let filter = if verbose {
        EnvFilter::new("debug")
    } else {
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"))
    };
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .compact()
        .init();

    match command {
        Command::PrintNginxConfig => {
            std::io::stdout().write_all(include_bytes!("../assets/nginx-volume.conf"))?;
        }
        Command::Server(args) => {
            validate_server(&args)?;
            if args.cluster.etcd.is_empty() {
                serve(*args, None).await?;
            } else {
                let owner = tokio::select! {
                    cluster = Cluster::acquire(&args.cluster, args.common.db.clone()) => cluster?,
                    () = shutdown() => return Ok(()),
                };
                tokio::select! {
                    result = owner.maintain() => result?,
                    result = serve(*args, Some(&owner)) => result?,
                }
            }
        }
        Command::MigrateLeveldb {
            common,
            source,
            expected_keys,
        } => {
            let state = open(common)?;
            let source = leveldb::Source::acquire(&source)?;
            migrate(&state, &source, expected_keys).await?;
        }
        Command::SalvageLegacy { common, inventory } => {
            minikv_core::rebuild::salvage_with_inventory(
                Arc::new(open(common)?),
                inventory.as_deref(),
            )
            .await?
        }
        Command::Rebuild(args) => rebuild_all(Arc::new(open(args)?)).await?,
        Command::Rebalance(args) => rebalance_all(Arc::new(open(args)?)).await?,
    }
    Ok(())
}

// Only the directory lock owner may publish the frontend socket. Bind and
// chmod it privately, then replace a stale socket from the previous process.
#[cfg(unix)]
fn bind_socket(path: &std::path::Path) -> std::io::Result<tokio::net::UnixListener> {
    use std::os::unix::fs::{FileTypeExt, PermissionsExt};
    use std::{fs, io};
    if let Ok(existing) = path.symlink_metadata()
        && !existing.file_type().is_socket()
    {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "expected a Unix socket",
        ));
    }
    let parent = path.parent().ok_or(io::ErrorKind::InvalidInput)?;
    let dir = tempfile::tempdir_in(parent)?;
    let pending = dir.path().join("socket");
    let listener = tokio::net::UnixListener::bind(&pending)?;
    fs::set_permissions(&pending, fs::Permissions::from_mode(0o660))?;
    fs::rename(pending, path)?;
    Ok(listener)
}

// Do not bind a listener or open upload state until the exclusive lock is held.
// Only lock contention is transient. A damaged store must fail startup.
async fn wait_for_store(path: &std::path::Path) -> Result<SqliteStore, Error> {
    let mut waiting = false;
    loop {
        match SqliteStore::open(path) {
            Ok(store) => return Ok(store),
            Err(minikv_core::Error::Busy) => {
                if !waiting {
                    info!("standby waiting for coordinator lock");
                    waiting = true;
                }
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
            Err(error) => return Err(error.into()),
        }
    }
}

async fn shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = terminate.recv() => {},
                _ = tokio::signal::ctrl_c() => {},
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

fn open(args: CommonArgs) -> Result<AppState, Error> {
    validate_common(&args)?;
    let db = SqliteStore::open(&args.db)?;
    configured(args, Arc::new(db))
}

fn configured(
    args: CommonArgs,
    db: Arc<dyn minikv_core::MetadataStore>,
) -> Result<AppState, Error> {
    Ok(AppState {
        db,
        key_lock: KeyLock::new(),
        volumes: args.volumes,
        vol_rewrite: Default::default(),
        fallback: None,
        replicas: args.replicas,
        subvolumes: args.subvolumes,
        protect: false,
        checksum: false,
        accel_redirect: false,
        vol_timeout: args.voltimeout,
        http_client: build_volume_client()?,
    })
}

async fn migrate(state: &AppState, source: &leveldb::Source, expected: usize) -> Result<(), Error> {
    minikv_core::rebuild::require_unjournaled(state).await?;
    state.db.begin_restore()?;
    source.import(state.db.as_ref(), expected)?;
    minikv_core::rebuild::checkpoint(state).await?;
    state.db.finish_restore(1)?;
    Ok(())
}

async fn wait_for_source(path: &std::path::Path, wait: bool) -> Result<leveldb::Source, Error> {
    loop {
        match leveldb::Source::acquire(path) {
            Err(minikv_core::Error::Busy) if wait => {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
            result => return Ok(result?),
        }
    }
}

async fn serve(
    args: minikv_server::cli::ServerArgs,
    cluster: Option<&Cluster>,
) -> Result<(), Error> {
    // Retain the source lock for the entire lifetime of the upgraded process.
    let (mut state, _legacy_lock) = if let Some(cluster) = cluster {
        (configured(args.common, cluster.store())?, None)
    } else {
        let db = if args.wait_for_lock {
            tokio::select! {
                store = wait_for_store(&args.common.db) => store?,
                () = shutdown() => return Ok(()),
            }
        } else {
            SqliteStore::open(&args.common.db)?
        };
        let new = db.is_new()?;
        let state = configured(args.common, Arc::new(db))?;
        if let Some(path) = &args.upgrade_from_leveldb {
            if !new {
                return Err(minikv_core::Error::NonEmptyDatabase.into());
            }
            let source = tokio::select! {
                result = wait_for_source(path, args.wait_for_lock) => result?,
                () = shutdown() => return Ok(()),
            };
            let expected = args.expected_keys.ok_or_else(|| {
                minikv_core::Error::Configuration("missing expected key count".into())
            })?;
            migrate(&state, &source, expected).await?;
            (state, Some(source))
        } else {
            if new {
                minikv_core::rebuild::require_empty_volumes(&state).await?;
            }
            (state, None)
        }
    };
    state.vol_rewrite = state
        .volumes
        .iter()
        .cloned()
        .zip(args.public_volumes.unwrap_or_default())
        .collect();
    state.fallback = args.fallback;
    state.protect = args.protect;
    state.checksum = args.checksum;
    state.accel_redirect = args.accel_redirect;
    let router = if let Some(owner) = cluster {
        owner
            .initialize(&state, &args.cluster, args.upload_budget)
            .await?;
        cluster_router(Arc::new(state), owner.clone(), args.upload_budget)
    } else {
        build_router(Arc::new(state), args.upload_budget)?
    };
    #[cfg(unix)]
    if let Some(socket) = args.socket {
        let listener = bind_socket(&socket)?;
        info!(path = %socket.display(), "listening");
        axum::serve(listener, router)
            .with_graceful_shutdown(shutdown())
            .await?;
        return Ok(());
    }
    let listener =
        tokio::net::TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], args.port))).await?;
    info!(addr = %listener.local_addr()?, "listening");
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown())
        .await?;

    Ok(())
}
