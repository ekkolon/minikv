/// Unified error type for minikv.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Listener and command output errors.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// XML deserialization errors for S3-style API bodies.
    #[error("XML parse error: {0}")]
    XmlParse(String),

    /// Storage or replication error.
    #[error(transparent)]
    Core(#[from] minikv_core::Error),
}
