//! Command-line entry point for the coordinator and offline maintenance.

use clap::Parser;
use minikv_core::{
    AppState, KeyLock, build_volume_client, rebalance_all, rebuild_all,
    storage::leveldb::LevelDbStore,
};
use minikv_server::{
    Error,
    cli::{Cli, Command, CommonArgs, validate_common, validate_server},
    http::build_router,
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
            std::io::stdout().write_all(include_bytes!("../../../nginx/nginx-volume.conf"))?;
        }
        Command::Server(args) => {
            validate_server(&args)?;
            let mut state = open(args.common)?;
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
            let listener =
                tokio::net::TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], args.port))).await?;
            info!(addr = %listener.local_addr()?, "listening");
            axum::serve(listener, build_router(Arc::new(state)))
                .with_graceful_shutdown(shutdown())
                .await?;
        }
        Command::Rebuild(args) => rebuild_all(Arc::new(open(args)?)).await?,
        Command::Rebalance(args) => rebalance_all(Arc::new(open(args)?)).await?,
    }
    Ok(())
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
    Ok(AppState {
        db: Arc::new(LevelDbStore::open(&args.db)?),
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
