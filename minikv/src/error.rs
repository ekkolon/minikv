/// Unified error type for minikv.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// Standard I/O errors (temp file handling for multipart uploads).
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// XML deserialization errors for S3-compatible API bodies.
    #[error("XML parse error: {0}")]
    XmlParse(String),

    /// Minikv core library error
    #[error(transparent)]
    Core(#[from] minikv_core::Error),
}
