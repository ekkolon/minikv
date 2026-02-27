/// Unified error type for minikv.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Errors from the rusty-leveldb storage engine.
    #[error("LevelDB error: {0}")]
    LevelDb(String),

    /// Malformed record bytes that cannot be decoded.
    #[error("Record decode error: {0}")]
    RecordDecode(String),

    /// A HARD-deleted record was passed to `Record::encode`, which is forbidden.
    #[error("Cannot encode a HARD-deleted record into the database")]
    HardDeleteEncode,
}

impl From<rusty_leveldb::Status> for Error {
    fn from(s: rusty_leveldb::Status) -> Self {
        Error::LevelDb(s.to_string())
    }
}
