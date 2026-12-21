//! CLI definition for `minikv`.
//!
//! # Subcommands
//! - `server`              run the HTTP metadata coordinator
//! - `rebuild`             recover SQLite metadata from volumes
//! - `rebalance`           move all keys to their ideal volume set

use std::path::PathBuf;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};

#[derive(Parser, Debug)]
#[command(
    name = "minikv",
    version,
    about = "Distributed object storage coordinator",
    long_about = None,
)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand, Debug)]
pub enum Command {
    /// Run the HTTP metadata coordinator server.
    Server(Box<ServerArgs>),

    /// Import an offline LevelDB backup and replicate its metadata.
    MigrateLeveldb {
        #[command(flatten)]
        common: CommonArgs,
        /// Directory containing an offline LevelDB copy.
        #[arg(long)]
        source: PathBuf,
        /// Independent count of live and hidden records combined.
        #[arg(long)]
        expected_keys: usize,
    },

    /// Recover pre-journal bodies. Keys stay hidden unless the inventory marks them live.
    SalvageLegacy {
        #[command(flatten)]
        common: CommonArgs,
        /// Trusted JSON Lines file with key, state and optional content_type and blake3.
        #[arg(long)]
        inventory: Option<PathBuf>,
    },

    /// Recover metadata from the replicated journal into a fresh directory.
    ///
    /// Use an empty destination. Discard partial output if recovery fails.
    Rebuild(CommonArgs),

    /// Rebalance all keys to their ideal volume set.
    Rebalance(CommonArgs),

    /// Print the nginx volume server configuration to stdout.
    PrintNginxConfig,
}

/// Arguments shared by server, rebuild, and rebalance.
#[derive(Args, Debug, Clone)]
pub struct CommonArgs {
    /// Local SQLite directory, or private scratch space with --etcd.
    #[arg(long, env = "MINIKV_DB", required = true)]
    pub db: PathBuf,

    /// Comma-separated list of volume server addresses (host:port).
    #[arg(long, env = "MINIKV_VOLUMES", required = true, value_delimiter = ',')]
    pub volumes: Vec<String>,

    /// Number of replicas to maintain per object.
    #[arg(long, env = "MINIKV_REPLICAS", default_value = "3")]
    pub replicas: usize,

    /// Number of sub-volume shards per volume server.
    /// Use 1 to disable sub-volume path components.
    #[arg(long, env = "MINIKV_SUBVOLUMES", default_value = "10")]
    pub subvolumes: usize,

    /// Timeout for HEAD probes to volume servers (e.g. "1s", "500ms").
    #[arg(long, env = "MINIKV_VOLTIMEOUT", default_value = "1s", value_parser = parse_duration)]
    pub voltimeout: Duration,
}

/// Additional arguments for the `server` subcommand.
#[derive(Args, Debug)]
pub struct ServerArgs {
    #[command(flatten)]
    pub common: CommonArgs,

    #[command(flatten)]
    pub cluster: crate::cluster::Options,

    /// Import a legacy installation before listening. Requires a separate --db.
    #[arg(long, requires = "expected_keys", conflicts_with = "etcd")]
    pub upgrade_from_leveldb: Option<PathBuf>,

    /// Independent count of live and unlinked keys for a LevelDB cutover.
    #[arg(long, requires = "upgrade_from_leveldb")]
    pub expected_keys: Option<usize>,

    /// Total staging budget for multipart uploads, in bytes (default 32 GiB).
    #[arg(long, env="MINIKV_UPLOAD_BUDGET", default_value_t=32_i64*1024*1024*1024, value_parser=clap::value_parser!(i64).range(1024..))]
    pub upload_budget: i64,

    /// Wait for the active coordinator to release the local directory lock.
    #[arg(long, env = "MINIKV_WAIT_FOR_LOCK")]
    pub wait_for_lock: bool,

    /// Serve over a Unix socket in a dedicated directory shared with the frontend.
    #[cfg(unix)]
    #[arg(long, env = "MINIKV_SOCKET", conflicts_with = "port")]
    pub socket: Option<PathBuf>,

    /// Port to listen on.
    #[arg(long, env = "MINIKV_PORT", default_value = "3000")]
    pub port: u16,

    /// Fallback for absent metadata in 302 mode. Hidden objects never use it.
    #[arg(long, env = "MINIKV_FALLBACK")]
    pub fallback: Option<String>,

    /// Public-facing addresses for each volume server, used in Location
    /// redirect headers returned to clients.
    ///
    /// Must be the same length as --volumes and in the same order.
    /// Each entry is the externally-reachable host:port for the corresponding
    /// --volumes entry.
    ///
    /// Example:
    ///   --volumes=volume1:8080,volume2:8080,volume3:8080
    ///   --public-volumes=localhost:8001,localhost:8002,localhost:8003
    ///
    /// When omitted, --volumes addresses are used as-is in Location headers
    /// (correct for bare-metal deployments where internal == external).
    #[arg(
        long,
        env = "MINIKV_PUBLIC_VOLUMES",
        value_delimiter = ',',
        requires = "volumes"
    )]
    pub public_volumes: Option<Vec<String>>,

    /// Require UNLINK (soft-delete) before a hard DELETE is allowed.
    #[arg(long, env = "MINIKV_PROTECT", default_value = "false")]
    pub protect: bool,

    /// Compute and store a BLAKE3 checksum for every uploaded object.
    #[arg(long, env = "MINIKV_CHECKSUM", default_value = "true", action = clap::ArgAction::Set, num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    pub checksum: bool,

    /// Enable X-Accel-Redirect mode for GET/HEAD responses.
    ///
    /// Requires a frontend with an internal location for trusted volumes.
    /// See `nginx/nginx-frontend.conf` for the Docker Compose example.
    #[arg(long, env = "MINIKV_ACCEL_REDIRECT", default_value = "false")]
    pub accel_redirect: bool,

    /// Enable verbose structured logging.
    #[arg(short, long, env = "MINIKV_VERBOSE", default_value = "false")]
    pub verbose: bool,
}

/// Parse a human-friendly duration string such as "1s" or "500ms".
fn parse_duration(s: &str) -> Result<Duration, String> {
    if let Some(ms) = s.strip_suffix("ms") {
        ms.parse::<u64>()
            .map(Duration::from_millis)
            .map_err(|e| e.to_string())
    } else if let Some(secs) = s.strip_suffix('s') {
        secs.parse::<u64>()
            .map(Duration::from_secs)
            .map_err(|e| e.to_string())
    } else {
        // Fall back: treat as integer milliseconds.
        s.parse::<u64>()
            .map(Duration::from_millis)
            .map_err(|_| format!("invalid duration '{s}'. Use '1s' or '500ms'"))
    }
}

/// Check the topology and timeouts before opening a database.
pub fn validate_common(args: &CommonArgs) -> Result<(), minikv_core::Error> {
    if args.voltimeout.is_zero() {
        return Err(minikv_core::Error::Configuration(
            "volume timeout must be positive".into(),
        ));
    }
    minikv_core::volumes::validate_placement(&args.volumes, args.replicas, args.subvolumes)
}

/// Validate public addresses and prevent arbitrary fallback hosts in internal redirects.
pub fn validate_server(args: &ServerArgs) -> Result<(), minikv_core::Error> {
    use minikv_core::{Error, volumes::valid_authority};
    validate_common(&args.common)?;
    if !args.cluster.etcd.is_empty() {
        #[cfg(unix)]
        if args.socket.is_some() {
            return Err(Error::Configuration("cluster mode requires TCP".into()));
        }
        if args.wait_for_lock {
            return Err(Error::Configuration(
                "cluster mode uses an etcd lease".into(),
            ));
        }
    }
    if let Some(public) = &args.public_volumes
        && (public.len() != args.common.volumes.len() || !public.iter().all(|v| valid_authority(v)))
    {
        return Err(Error::Configuration(
            "supply one public host per volume".into(),
        ));
    }
    if let Some(host) = &args.fallback
        && (args.accel_redirect || !valid_authority(host))
    {
        return Err(Error::Configuration(
            "fallback requires a valid host and 302 mode".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_duration_seconds() {
        assert_eq!(parse_duration("1s").unwrap(), Duration::from_secs(1));
        assert_eq!(parse_duration("30s").unwrap(), Duration::from_secs(30));
    }

    #[test]
    fn parse_duration_millis() {
        assert_eq!(parse_duration("500ms").unwrap(), Duration::from_millis(500));
    }

    #[test]
    fn parse_duration_invalid() {
        assert!(parse_duration("1h").is_err());
    }
}

#[cfg(test)]
mod validation {
    use super::*;

    fn server(args: &[&str]) -> ServerArgs {
        let cli = Cli::try_parse_from(
            ["minikv", "server", "--db", "unused", "--volumes", "a,b,c"]
                .into_iter()
                .chain(args.iter().copied()),
        )
        .unwrap();
        let Command::Server(server) = cli.command else {
            unreachable!()
        };
        *server
    }

    #[test]
    fn checksum_can_be_disabled() {
        assert!(server(&[]).checksum);
        assert!(server(&["--checksum"]).checksum);
        assert!(!server(&["--checksum=false"]).checksum);
    }

    #[test]
    fn rejects_invalid_topologies_before_opening_storage() {
        for arg in [
            "--public-volumes=a,b",
            "--subvolumes=257",
            "--voltimeout=0s",
            "--fallback=invalid/host",
        ] {
            assert!(validate_server(&server(&[arg])).is_err());
        }
        let mut config = server(&[]);
        config.common.volumes = vec!["a".into(), "A:80".into(), "c".into()];
        assert!(validate_server(&config).is_err());
    }
}
