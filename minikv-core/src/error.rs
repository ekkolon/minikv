/// Unified error type for minikv.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Errors from the rusty-leveldb storage engine.
    #[error("LevelDB error: {0}")]
    LevelDb(String),
}

impl From<rusty_leveldb::Status> for Error {
    fn from(s: rusty_leveldb::Status) -> Self {
        Error::LevelDb(s.to_string())
    }
}
