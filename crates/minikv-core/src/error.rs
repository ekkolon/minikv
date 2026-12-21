/// Unified error type for minikv.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("local storage error: {0}")]
    Io(#[from] std::io::Error),
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("integrity check failed: {0}")]
    Integrity(&'static str),
    #[error("recovery metadata error: {0}")]
    Manifest(#[from] serde_json::Error),
    #[error("invalid configuration: {0}")]
    Configuration(String),
    #[error("metadata worker failed: {0}")]
    Worker(#[from] tokio::task::JoinError),
    #[error("object does not exist")]
    NotFound,
    #[error("operation forbidden for this object")]
    Forbidden,
    #[error("object is being modified")]
    Busy,
    #[error("coordinator lease lost or etcd quorum unavailable")]
    Quorum,
    #[error("no usable replica")]
    Unavailable,
    #[error("volume response exceeds the size limit")]
    TooLarge,
    #[error("invalid volume entry or object path")]
    InvalidPath,
    #[error("recovery and migration require an empty database")]
    NonEmptyDatabase,
    #[error("rebalance failed for {0} keys")]
    RebalanceFailed(usize),
    /// Errors from the rusty-leveldb storage engine.
    #[error("LevelDB error: {0}")]
    LevelDb(String),

    /// Malformed record bytes that cannot be decoded.
    #[error("Record decode error: {0}")]
    RecordDecode(String),

    /// A HARD-deleted record was passed to `Record::encode`, which is forbidden.
    #[error("Cannot encode a HARD-deleted record into the database")]
    HardDeleteEncode,

    /// Errors from the reqwest HTTP client used to talk to volume servers.
    #[error("HTTP client error: {0}")]
    HttpClient(#[from] reqwest::Error),

    /// A remote volume server returned an unexpected HTTP status code.
    #[error("Remote volume returned {status} for {url}")]
    RemoteStatus { status: u16, url: String },

    /// Rebuild encountered a volume that returned malformed autoindex JSON.
    #[error("Autoindex JSON parse error for {url}: {source}")]
    AutoindexParse {
        url: String,
        source: serde_json::Error,
    },
}

impl From<rusty_leveldb::Status> for Error {
    fn from(s: rusty_leveldb::Status) -> Self {
        Error::LevelDb(s.to_string())
    }
}
