//! minikv entry point.
//!
//! Parses the CLI, initializes structured logging, opens LevelDB,
//! assembles `AppState`, then dispatches to:
//! - `server`    → axum HTTP listener
//! - `rebuild`   → DB reconstruction from volume servers
//! - `rebalance` → key migration to ideal volumes

use minikv_core::storage;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use clap::Parser;
use dashmap::DashMap;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

use minikv_core::locking::KeyLock;
use minikv_core::rebalance::rebalance_all;
use minikv_core::rebuild::rebuild_all;
use minikv_core::replication::build_volume_client;
use minikv_core::state::AppState;
use minikv_server::cli::{Cli, Command, CommonArgs, validate_common};
use storage::leveldb::LevelDbStore;

#[tokio::main]
async fn main() {
    let cli = Cli::parse();

    match cli.command {
        Command::PrintNginxConfig => {
            todo!("This is not implemented yet")
        }
        Command::Server(args) => {
            init_logging(args.verbose);
            validate_common(&args.common);

            info!(
                port = args.port,
                volumes = ?args.common.volumes,
                replicas = args.common.replicas,
                subvolumes = args.common.subvolumes,
                protect = args.protect,
                checksum = args.checksum,
                accel_redirect = args.accel_redirect,
                "starting minikv server"
            );

            let db = open_db(&args.common);

            let vol_rewrite = args
                .public_volumes
                .unwrap_or_default()
                .into_iter()
                .zip(args.common.volumes.iter().cloned())
                .map(|(public, internal)| (internal, public))
                .collect();

            let state = Arc::new(AppState {
                db: Arc::new(db),
                key_lock: KeyLock::new(),
                upload_ids: DashMap::new(),
                volumes: args.common.volumes,
                vol_rewrite,
                fallback: args.fallback,
                replicas: args.common.replicas,
                subvolumes: args.common.subvolumes,
                protect: args.protect,
                checksum: args.checksum,
                accel_redirect: args.accel_redirect,
                vol_timeout: args.common.voltimeout,
                http_client: build_volume_client(),
            });

            let router = minikv_server::http::build_router(Arc::clone(&state));
            let addr = SocketAddr::from(([0, 0, 0, 0], args.port));
            let listener = tokio::net::TcpListener::bind(addr)
                .await
                .unwrap_or_else(|e| {
                    error!(?e, addr = %addr, "failed to bind");
                    std::process::exit(1);
                });

            info!(addr = %addr, "listening");
            axum::serve(listener, router).await.unwrap_or_else(|e| {
                error!(?e, "server error");
                std::process::exit(1);
            });
        }

        Command::Rebuild(args) => {
            init_logging(false);
            validate_common(&args);

            info!(volumes = ?args.volumes, "starting rebuild");

            let db = open_db(&args);
            let state = Arc::new(AppState {
                db: Arc::new(db),
                key_lock: KeyLock::new(),
                upload_ids: DashMap::new(),
                volumes: args.volumes,
                vol_rewrite: HashMap::new(),
                fallback: None,
                replicas: args.replicas,
                subvolumes: args.subvolumes,
                protect: false,
                checksum: false,
                accel_redirect: false,
                vol_timeout: args.voltimeout,
                http_client: build_volume_client(),
            });

            rebuild_all(state).await;
        }

        Command::Rebalance(args) => {
            init_logging(false);
            validate_common(&args);

            info!(volumes = ?args.volumes, "starting rebalance");

            let db = open_db(&args);
            let state = Arc::new(AppState {
                db: Arc::new(db),
                key_lock: KeyLock::new(),
                upload_ids: DashMap::new(),
                volumes: args.volumes,
                vol_rewrite: HashMap::new(),
                fallback: None,
                replicas: args.replicas,
                subvolumes: args.subvolumes,
                protect: false,
                checksum: false,
                accel_redirect: false,
                vol_timeout: args.voltimeout,
                http_client: build_volume_client(),
            });

            rebalance_all(state).await;
        }
    }
}

/// Open LevelDB or exit with a clear error message.
fn open_db(args: &CommonArgs) -> LevelDbStore {
    LevelDbStore::open(&args.db).unwrap_or_else(|e| {
        eprintln!("error: failed to open LevelDB at {:?}: {e}", args.db);
        std::process::exit(1);
    })
}

/// Initialise `tracing_subscriber` with structured output.
fn init_logging(verbose: bool) {
    let filter = if verbose {
        EnvFilter::new("debug")
    } else {
        EnvFilter::from_default_env().add_directive("info".parse().unwrap())
    };

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true)
        .compact()
        .init();
}

// /// Emit the nginx volume server configuration to stdout.
// fn print_nginx_config() {
//     println!("{}", include_str!("../config/nginx-volume.conf"));
// }
